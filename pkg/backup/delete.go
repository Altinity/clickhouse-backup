package backup

import (
	"context"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Altinity/clickhouse-backup/v2/pkg/common"
	"github.com/Altinity/clickhouse-backup/v2/pkg/pidlock"

	"github.com/Altinity/clickhouse-backup/v2/pkg/clickhouse"
	"github.com/Altinity/clickhouse-backup/v2/pkg/config"
	"github.com/Altinity/clickhouse-backup/v2/pkg/custom"
	"github.com/Altinity/clickhouse-backup/v2/pkg/metadata"
	"github.com/Altinity/clickhouse-backup/v2/pkg/status"
	"github.com/Altinity/clickhouse-backup/v2/pkg/storage"
	"github.com/Altinity/clickhouse-backup/v2/pkg/storage/object_disk"
	"github.com/Altinity/clickhouse-backup/v2/pkg/utils"

	"github.com/eapache/go-resiliency/retrier"
	"github.com/pkg/errors"
	"github.com/rs/zerolog/log"
	"golang.org/x/sync/errgroup"
)

// Clean - removed all data in shadow folder
// Clean unfreezes the shadow uuids recorded in <backup_name>/freezes.tmp of every local backup which is not
// processed by a live clickhouse-backup process, `olderThan` > 0 additionally removes unrecorded shadow/*
// directories (orphans of versions before freezes.tmp or manual FREEZE) not modified for that long,
// `all` restores the historical behavior and wipes the whole shadow/ on every disk,
// see https://github.com/Altinity/clickhouse-backup/issues/1563
func (b *Backuper) Clean(commandId int, all bool, olderThan time.Duration) error {
	ctx, cancel, err := status.Current.GetContextWithCancel(commandId)
	if err != nil {
		return errors.Wrap(err, "status.Current.GetContextWithCancel")
	}
	ctx, cancel = context.WithCancel(ctx)
	defer cancel()
	if err := b.ch.Connect(); err != nil {
		return errors.Wrap(err, "can't connect to clickhouse")
	}
	defer b.ch.Close()

	disks, err := b.ch.GetDisks(ctx, true)
	if err != nil {
		return errors.Wrap(err, "b.ch.GetDisks")
	}
	if all {
		for _, disk := range disks {
			if disk.IsBackup {
				continue
			}
			shadowDir := path.Join(disk.Path, "shadow")
			if b.DryRun {
				log.Info().Msgf("dry-run: would remove everything in '%s' except %s", shadowDir, shadowIncrementFile)
				continue
			}
			if err := b.cleanDir(shadowDir, shadowIncrementFile); err != nil {
				return errors.Wrapf(err, "can't clean '%s'", shadowDir)
			}
			log.Info().Msg(shadowDir)
		}
		return nil
	}
	localBackups, disks, err := b.GetLocalBackups(ctx, disks)
	if err != nil {
		return errors.Wrap(err, "b.GetLocalBackups")
	}
	inProgress := false
	for _, backup := range localBackups {
		inUse, freezesErr := b.cleanBackupFreezes(ctx, backup.BackupName, disks)
		if freezesErr != nil {
			return errors.Wrapf(freezesErr, "b.cleanBackupFreezes %s", backup.BackupName)
		}
		inProgress = inProgress || inUse
	}
	if olderThan <= 0 {
		return nil
	}
	if inProgress {
		log.Warn().Msg("skip --older-than cleanup, another clickhouse-backup process is in progress and its shadow directories can't be distinguished from orphans")
		return nil
	}
	for _, disk := range disks {
		if disk.IsBackup {
			continue
		}
		shadowDir := path.Join(disk.Path, "shadow")
		entries, readErr := os.ReadDir(shadowDir)
		if readErr != nil {
			if os.IsNotExist(readErr) {
				continue
			}
			return errors.Wrapf(readErr, "os.ReadDir %s", shadowDir)
		}
		for _, entry := range entries {
			if !entry.IsDir() {
				continue
			}
			info, infoErr := entry.Info()
			if infoErr != nil {
				return errors.Wrapf(infoErr, "os.Stat %s", path.Join(shadowDir, entry.Name()))
			}
			if time.Since(info.ModTime()) < olderThan {
				continue
			}
			if err = b.unfreezeShadow(ctx, entry.Name(), freezeRecord{}, disks); err != nil {
				return err
			}
		}
	}
	return nil
}

// shadowIncrementFile - FREEZE counter of ClickHouse inside the shadow directory, ClickHouse recreates it when it is missing,
// concurrent FREEZE queries on a fresh shadow directory can leave it empty, then every next FREEZE fails with code 32
// "File .../shadow/increment.txt is empty. You must fill it manually" (CounterInFile race)
const shadowIncrementFile = "increment.txt"

// cleanDir removes everything inside dirName except the keep entries
func (b *Backuper) cleanDir(dirName string, keep ...string) error {
	items, err := os.ReadDir(dirName)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return errors.Wrap(err, "os.ReadDir")
	}
	for _, item := range items {
		if slices.Contains(keep, item.Name()) {
			continue
		}
		if err = os.RemoveAll(path.Join(dirName, item.Name())); err != nil {
			return errors.Wrap(err, "os.RemoveAll")
		}
	}
	return nil
}

// Delete - remove local or remote backup
func (b *Backuper) Delete(backupType, backupName string, force bool, commandId int) error {
	if pidCheckErr := pidlock.CheckAndCreatePidFile(backupName, "delete"); pidCheckErr != nil {
		return pidCheckErr
	}
	defer pidlock.RemovePidFile(backupName)

	ctx, cancel, err := status.Current.GetContextWithCancel(commandId)
	if err != nil {
		return errors.Wrap(err, "status.Current.GetContextWithCancel")
	}
	ctx, cancel = context.WithCancel(ctx)
	defer cancel()

	switch backupType {
	case "local":
		return b.RemoveBackupLocalOnCluster(ctx, backupName, force)
	case "remote":
		return b.RemoveBackupRemote(ctx, backupName, force)
	default:
		return errors.New("unknown backup type")
	}
}

// RemoveBackupLocalOnCluster removes the local backup and, on the initiator node of an embedded ON CLUSTER backup, the local
// copies of the other nodes too. `delete remote` is not propagated because the remote destination is shared and one call
// removes everything, https://github.com/Altinity/clickhouse-backup/issues/928
func (b *Backuper) RemoveBackupLocalOnCluster(ctx context.Context, backupName string, force bool) error {
	clusterName, err := b.localBackupEmbeddedCluster(ctx, backupName)
	if err != nil {
		return err
	}
	if err = b.RemoveBackupLocal(ctx, backupName, nil, force); err != nil {
		return err
	}
	if clusterName != "" && b.embeddedClusterInitiator(true) {
		return b.deleteLocalOnEmbeddedClusterWorkers(ctx, backupName)
	}
	return nil
}

// localBackupEmbeddedCluster returns the `cluster=<name>` tag of a local backup, "" when the backup is not found or not tagged
func (b *Backuper) localBackupEmbeddedCluster(ctx context.Context, backupName string) (string, error) {
	if err := b.ch.Connect(); err != nil {
		return "", errors.Wrap(err, "can't connect to clickhouse")
	}
	defer b.ch.Close()
	localBackups, _, err := b.GetLocalBackups(ctx, nil)
	if err != nil {
		return "", errors.Wrap(err, "b.GetLocalBackups")
	}
	for _, localBackup := range localBackups {
		if localBackup.BackupName == utils.CleanBackupNameRE.ReplaceAllString(backupName, "") {
			return localBackup.EmbeddedCluster(), nil
		}
	}
	return "", nil
}

// backupChainLink - `required_backup` link of one backup, allows to check incremental chains
// dependencies for both local (LocalBackup) and remote (storage.Backup) backup lists
type backupChainLink struct {
	backupName     string
	requiredBackup string
}

// findDependentBackups - return names of backups which reference backupName via `required_backup`,
// removing such a backup breaks the incremental chain: descendants stay unrestorable, and for object disks
// their `required` parts blobs are deleted together with the <object_disk_path>/<backup_name> prefix,
// see https://github.com/Altinity/clickhouse-backup/issues/1493
func findDependentBackups(backupName string, links []backupChainLink) []string {
	dependentBackups := make([]string, 0)
	for _, link := range links {
		if link.backupName != backupName && link.requiredBackup == backupName {
			dependentBackups = append(dependentBackups, link.backupName)
		}
	}
	sort.Strings(dependentBackups)
	return dependentBackups
}

func localBackupsChainLinks(backupList []LocalBackup) []backupChainLink {
	links := make([]backupChainLink, len(backupList))
	for i := range backupList {
		links[i] = backupChainLink{backupName: backupList[i].BackupName, requiredBackup: backupList[i].RequiredBackup}
	}
	return links
}

func remoteBackupsChainLinks(backupList []storage.Backup) []backupChainLink {
	links := make([]backupChainLink, len(backupList))
	for i := range backupList {
		links[i] = backupChainLink{backupName: backupList[i].BackupName, requiredBackup: backupList[i].RequiredBackup}
	}
	return links
}

func (b *Backuper) RemoveOldBackupsLocal(ctx context.Context, keepLastBackup bool, disks []clickhouse.Disk) error {
	keep := b.cfg.General.BackupsToKeepLocal
	if keep == 0 {
		return nil
	}
	// fix https://github.com/Altinity/clickhouse-backup/issues/698
	if keep < 0 {
		keep = 0
		if keepLastBackup {
			keep = 1
		}
	}

	backupList, disks, err := b.GetLocalBackups(ctx, disks)
	if err != nil {
		return errors.Wrap(err, "b.GetLocalBackups")
	}
	backupsToDelete := GetBackupsToDeleteLocal(backupList, keep)
	for _, backup := range backupsToDelete {
		// retention deletes backups by `backups_to_keep_local` position, `required_backup` links are not checked, same as before #1493
		if deleteErr := b.RemoveBackupLocal(ctx, backup.BackupName, disks, true); deleteErr != nil {
			return errors.Wrap(deleteErr, "b.RemoveBackupLocal")
		}
	}
	return nil
}

// RemoveBackupLocal - delete backupName from local disks, when force is false and some other local backup
// requires backupName via `required_backup`, the backup is kept and an error is returned, see https://github.com/Altinity/clickhouse-backup/issues/1493
func (b *Backuper) RemoveBackupLocal(ctx context.Context, backupName string, disks []clickhouse.Disk, force bool) error {
	var err error
	start := time.Now()
	backupName = utils.CleanBackupNameRE.ReplaceAllString(backupName, "")
	if err = b.ch.Connect(); err != nil {
		return errors.Wrap(err, "can't connect to clickhouse")
	}
	defer b.ch.Close()
	if disks == nil {
		disks, err = b.ch.GetDisks(ctx, true)
		if err != nil {
			return errors.Wrap(err, "b.ch.GetDisks")
		}
	}
	backupList, disks, err := b.GetLocalBackups(ctx, disks)
	if err != nil {
		return errors.Wrap(err, "b.GetLocalBackups")
	}
	hasObjectDisks := b.hasObjectDisksLocal(backupList, backupName, disks)
	var backup *LocalBackup
	for _, item := range backupList {
		if item.BackupName == backupName {
			backup = &item
			break
		}
	}
	if backup == nil {
		return errors.Errorf("'%s' is not found on local storage", backupName)
	}
	if b.DryRun {
		// dependent backups are reported instead of the `--force` error, a dry-run never breaks a chain
		b.setDryRunResult(newDeleteDryRunReport(&backup.BackupMetadata, findDependentBackups(backupName, localBackupsChainLinks(backupList))))
		return nil
	}
	if !force {
		if dependentBackups := findDependentBackups(backupName, localBackupsChainLinks(backupList)); len(dependentBackups) > 0 {
			return errors.Errorf(
				"'%s' is required by local backup(s) %s, deleting it breaks the incremental backups chain, delete the dependent backup(s) first or use `--force`",
				backupName, strings.Join(dependentBackups, ", "),
			)
		}
	}
	b.isEmbedded = strings.Contains(backup.Tags, "embedded")
	if hasObjectDisks || (b.isEmbedded && b.cfg.ClickHouse.EmbeddedBackupDisk == "") {
		bd, err := storage.NewBackupDestination(ctx, b.cfg, b.ch, backupName)
		if err != nil {
			return errors.Wrap(err, "storage.NewBackupDestination")
		}
		err = bd.Connect(ctx)
		if err != nil {
			return errors.Wrap(err, "can't connect to remote storage")
		}
		defer func() {
			if err := bd.Close(ctx); err != nil {
				log.Warn().Msgf("can't close BackupDestination error: %v", err)
			}
		}()
		b.dst = bd
	}
	err = b.cleanEmbeddedAndObjectDiskLocalIfSameRemoteNotPresent(ctx, backupName, disks, *backup, hasObjectDisks)
	if err != nil {
		return errors.Wrap(err, "cleanEmbeddedAndObjectDiskLocalIfSameRemoteNotPresent")
	}
	// unfreeze the shadow of a `create` killed before UNFREEZE, see https://github.com/Altinity/clickhouse-backup/issues/1563
	if _, freezesErr := b.cleanBackupFreezes(ctx, backupName, disks); freezesErr != nil {
		log.Warn().Msgf("b.cleanBackupFreezes error: %v", freezesErr)
	}
	for _, disk := range disks {
		backupPath := path.Join(disk.Path, "backup", backupName)
		if disk.IsBackup {
			backupPath = path.Join(disk.Path, backupName)
		}
		log.Info().Msgf("remove '%s'", backupPath)
		if err = os.RemoveAll(backupPath); err != nil {
			return errors.Wrap(err, "os.RemoveAll backupPath")
		}
	}
	log.Info().Str("operation", "delete").
		Str("location", "local").
		Str("backup", backupName).
		Str("duration", utils.HumanizeDuration(time.Since(start))).
		Msg("done")
	return nil
}

// removeTableLocal removes the local shadow data of a single table from every regular disk of a local backup,
// <disk.Path>/backup/<backupName>/shadow/<dbAndTableDir>, same layout as getLocalBackupDataPathForTable,
// remote storage and object disk copies are not touched
func (b *Backuper) removeTableLocal(backupName string, dbAndTableDir string, disks []clickhouse.Disk) error {
	for _, disk := range disks {
		if disk.IsBackup {
			continue
		}
		tableShadowPath := path.Join(disk.Path, "backup", backupName, "shadow", dbAndTableDir)
		if err := os.RemoveAll(tableShadowPath); err != nil && !os.IsNotExist(err) {
			return errors.Wrapf(err, "os.RemoveAll %s", tableShadowPath)
		}
	}
	return nil
}

func (b *Backuper) cleanEmbeddedAndObjectDiskLocalIfSameRemoteNotPresent(ctx context.Context, backupName string, disks []clickhouse.Disk, backup LocalBackup, hasObjectDisks bool) error {
	skip, err := b.skipIfTheSameRemoteBackupPresent(ctx, backup.BackupName, backup.Tags)
	log.Debug().Str("backupName", backup.BackupName).Str("tags", backup.Tags).Msgf("b.skipIfTheSameRemoteBackupPresent return skip=%v", skip)
	if err != nil {
		return errors.Wrap(err, "b.skipIfTheSameRemoteBackupPresent")
	}
	// a worker node of an embedded ON CLUSTER backup never owns the shared remote destination, https://github.com/Altinity/clickhouse-backup/issues/928
	if !skip && !b.EmbeddedOnClusterWorker && (hasObjectDisks || (b.isEmbedded && b.cfg.ClickHouse.EmbeddedBackupDisk == "")) {
		startTime := time.Now()
		if deletedKeys, deleteErr := b.cleanBackupObjectDisks(ctx, backupName); deleteErr != nil {
			log.Warn().Msgf("b.cleanBackupObjectDisks return error: %v", deleteErr)
			return err
		} else {
			log.Info().Str("backup", backupName).Str("duration", utils.HumanizeDuration(time.Since(startTime))).Msgf("cleanBackupObjectDisks deleted %d keys", deletedKeys)
		}
	}
	if !skip && (b.isEmbedded && b.cfg.ClickHouse.EmbeddedBackupDisk != "") {
		if err = b.cleanLocalEmbedded(ctx, backup, disks); err != nil {
			log.Warn().Msgf("b.cleanLocalEmbedded return error: %v", err)
			return err
		}
	}
	return nil
}

func (b *Backuper) hasObjectDisksLocal(backupList []LocalBackup, backupName string, disks []clickhouse.Disk) bool {
	for _, backup := range backupList {
		if backup.BackupName == backupName && !b.isEmbedded {
			for _, disk := range disks {
				// plain/plain_rewritable disks never have a local backup directory, but their data
				// objects are copied to object_disk_path during create and require cleanup;
				// object_disk_path is resolvable only for remote storages with object disk support
				if !disk.IsBackup && b.isDiskPlain(disk) && backup.IsPlainDisk(disk.Name) &&
					b.cfg.General.RemoteStorage != "custom" && b.cfg.General.RemoteStorage != "none" {
					log.Debug().Msgf("hasObjectDisksLocal: found plain disk %s", disk.Name)
					return true
				}
				if !disk.IsBackup && (b.isDiskTypeObject(disk.Type) || b.isDiskTypeEncryptedObject(disk, disks)) {
					backupExists, err := os.ReadDir(path.Join(disk.Path, "backup", backup.BackupName))
					if err == nil && len(backupExists) > 0 {
						log.Debug().Msgf("hasObjectDisksLocal: found object disk %s", disk.Name)
						return true
					}
				}
			}
		}
	}
	return false
}

// shouldCleanEmbeddedFile excludes clickhouse-backup's records, but keeps
// native data files such as serialization.json: on object disks those files
// contain pointers to remote objects just like the other native backup files.
func shouldCleanEmbeddedFile(relativePath string) bool {
	// S3 Walk can return names with a leading slash after removing its prefix.
	relativePath = strings.TrimLeft(filepath.ToSlash(relativePath), "/")
	if relativePath == storage.ManifestFileName {
		return false
	}
	// Access rules, server configuration and named collections are copied as
	// ordinary files or archives, not as object-disk pointers.
	for _, directory := range []string{"access", "configs", "named_collections"} {
		if strings.HasPrefix(relativePath, directory+"/") {
			return false
		}
		for _, extension := range config.ArchiveExtensions {
			if relativePath == directory+"."+extension {
				return false
			}
		}
	}
	if !strings.HasSuffix(relativePath, ".json") {
		return true
	}
	// ON CLUSTER backups put each replica's files under shards/N/replicas/M/.
	parts := strings.SplitN(relativePath, "/", 6)
	if len(parts) == 6 && parts[0] == "shards" && parts[2] == "replicas" {
		relativePath = parts[4] + "/" + parts[5]
	}
	// Local native payloads use data/; uploaded payloads use shadow/.
	return strings.HasPrefix(relativePath, "data/") || strings.HasPrefix(relativePath, "shadow/")
}

func (b *Backuper) cleanLocalEmbedded(ctx context.Context, backup LocalBackup, disks []clickhouse.Disk) error {
	for _, disk := range disks {
		if disk.Name == b.cfg.ClickHouse.EmbeddedBackupDisk && disk.Type != "local" {
			if err := object_disk.InitCredentialsAndConnections(ctx, b.ch, b.cfg, disk.Name); err != nil {
				return errors.Wrap(err, "object_disk.InitCredentialsAndConnections")
			}
			backupPath := path.Join(disk.Path, backup.BackupName)
			if err := filepath.Walk(backupPath, func(filePath string, info fs.FileInfo, err error) error {
				if err != nil {
					return err
				}
				relativePath, err := filepath.Rel(backupPath, filePath)
				if err != nil {
					return errors.Wrap(err, "filepath.Rel backupPath")
				}
				if !info.IsDir() && shouldCleanEmbeddedFile(relativePath) && !strings.HasPrefix(filePath, path.Join(backupPath, "access")) {
					log.Debug().Msgf("object_disk.ReadMetadataFromFile(%s)", filePath)
					meta, err := object_disk.ReadMetadataFromFile(filePath)
					if err != nil {
						return errors.Wrap(err, "object_disk.ReadMetadataFromFile")
					}
					for _, o := range meta.StorageObjects {
						err = object_disk.DeleteFile(ctx, b.cfg.ClickHouse.EmbeddedBackupDisk, o.ObjectPath)
						if err != nil {
							return errors.Wrap(err, "object_disk.DeleteFile")
						}
					}
				}
				return nil
			}); err != nil {
				return errors.Wrap(err, "filepath.Walk backupPath")
			}
		}
	}
	return nil
}

func (b *Backuper) skipIfTheSameRemoteBackupPresent(ctx context.Context, backupName, tags string) (bool, error) {
	if b.cfg.General.RemoteStorage != "custom" && b.cfg.General.RemoteStorage != "none" {
		if remoteList, err := b.GetRemoteBackups(ctx, true); err != nil {
			return true, errors.Wrap(err, "b.GetRemoteBackups")
		} else {
			for _, remoteBackup := range remoteList {
				if remoteBackup.BackupName == backupName {
					if tags == "" || strings.Contains(remoteBackup.Tags, tags) {
						return true, nil
					}
				}
			}
		}
	}
	return false, nil
}

// RemoveBackupRemote - delete backupName from remote storage, when some other remote backup requires backupName
// via `required_backup`, the behavior depends on `general.rebase_during_delete`: when enabled every dependent backup is
// rebased first (so the chain stays restorable), otherwise the backup is kept and an error is returned unless force is set,
// see https://github.com/Altinity/clickhouse-backup/issues/1493
func (b *Backuper) RemoveBackupRemote(ctx context.Context, backupName string, force bool) error {
	backupName = utils.CleanBackupNameRE.ReplaceAllString(backupName, "")
	if backupName == "" {
		return errors.New("backup name is empty, refuse to delete the whole remote path")
	}
	start := time.Now()
	if b.cfg.General.RemoteStorage == "none" {
		err := errors.New("aborted: RemoteStorage set to \"none\"")
		log.Error().Msg(err.Error())
		return err
	}
	if b.cfg.General.RemoteStorage == "custom" {
		return custom.DeleteRemote(ctx, b.cfg, backupName)
	}
	if err := b.ch.Connect(); err != nil {
		return errors.Wrap(err, "can't connect to clickhouse")
	}
	defer b.ch.Close()

	bd, err := storage.NewBackupDestination(ctx, b.cfg, b.ch, "")
	if err != nil {
		return errors.Wrap(err, "storage.NewBackupDestination")
	}
	err = bd.Connect(ctx)
	if err != nil {
		return errors.Wrap(err, "can't connect to remote storage")
	}
	defer func() {
		if err := bd.Close(ctx); err != nil {
			log.Warn().Msgf("can't close BackupDestination error: %v", err)
		}
	}()

	b.dst = bd

	if b.DryRun {
		return b.dryRunRemoveBackupRemote(ctx, backupName)
	}

	if err = b.processDependentRemoteBackups(ctx, backupName, force); err != nil {
		return err
	}

	backupList, err := bd.BackupList(ctx, true, backupName)
	if err != nil {
		return errors.Wrap(err, "bd.BackupList")
	}
	for _, backup := range backupList {
		if backup.BackupName == backupName {
			err = b.cleanEmbeddedAndObjectDiskRemoteIfSameLocalNotPresent(ctx, backup)
			if err != nil {
				return errors.Wrap(err, "cleanEmbeddedAndObjectDiskRemoteIfSameLocalNotPresent")
			}

			if err = bd.RemoveBackupRemote(ctx, backup, b.cfg, b); err != nil {
				log.Warn().Msgf("bd.RemoveBackup return error: %v", err)
				return errors.Wrap(err, "bd.RemoveBackupRemote")
			}
			log.Info().Fields(map[string]interface{}{
				"backup":    backupName,
				"location":  "remote",
				"operation": "delete",
				"duration":  utils.HumanizeDuration(time.Since(start)),
			}).Msg("done")
			return nil
		}
	}
	return errors.Errorf("'%s' is not found on remote storage", backupName)
}

// processDependentRemoteBackups - handle `required_backup` links which point to backupName before it will be deleted,
// requires connected b.dst; `force` skips the whole check and keeps the legacy chain-breaking behavior
func (b *Backuper) processDependentRemoteBackups(ctx context.Context, backupName string, force bool) error {
	if force {
		return nil
	}
	// RemoveBackupRemote reads metadata only for backupName via the BackupList fast path,
	// while `required_backup` links which reference it live in the metadata of the other backups
	backupList, err := b.dst.BackupList(ctx, true, "")
	if err != nil {
		return errors.Wrap(err, "bd.BackupList")
	}
	dependentBackups := findDependentBackups(backupName, remoteBackupsChainLinks(backupList))
	if len(dependentBackups) == 0 {
		return nil
	}
	if !b.cfg.General.RebaseDuringDelete {
		return errors.Errorf(
			"'%s' is required by remote backup(s) %s, deleting it breaks the incremental backups chain, delete the dependent backup(s) first, run `rebase` for them, set `general.rebase_during_delete: true` or use `--force`",
			backupName, strings.Join(dependentBackups, ", "),
		)
	}
	for _, dependentBackup := range dependentBackups {
		log.Info().Fields(map[string]interface{}{
			"operation":       "delete",
			"backup":          dependentBackup,
			"required_backup": backupName,
		}).Msg("rebase dependent backup before delete")
		if rebaseErr := b.rebaseBackup(ctx, dependentBackup); rebaseErr != nil {
			return errors.Wrapf(rebaseErr, "can't rebase %s which requires %s, %s is not deleted", dependentBackup, backupName, backupName)
		}
	}
	return nil
}

// newDeleteDryRunReport - describe what `delete` would remove, issues/1012
func newDeleteDryRunReport(backupMetadata *metadata.BackupMetadata, dependentBackups []string) *DryRunReport {
	return &DryRunReport{
		Command:              "delete",
		BackupName:           backupMetadata.BackupName,
		TableCount:           len(backupMetadata.Tables),
		DataSize:             backupMetadata.DataSize,
		CompressedSize:       backupMetadata.CompressedSize,
		ObjectDiskSize:       backupMetadata.ObjectDiskSize,
		MetadataSize:         backupMetadata.MetadataSize,
		RBACSize:             backupMetadata.RBACSize,
		ConfigSize:           backupMetadata.ConfigSize,
		NamedCollectionsSize: backupMetadata.NamedCollectionsSize,
		TotalSize:            backupMetadata.GetFullSize(),
		DependentBackups:     dependentBackups,
	}
}

// dryRunRemoveBackupRemote - report what `delete remote` would remove, requires connected b.dst,
// the full BackupList is needed because `required_backup` links live in the metadata of the other backups
func (b *Backuper) dryRunRemoveBackupRemote(ctx context.Context, backupName string) error {
	backupList, err := b.dst.BackupList(ctx, true, "")
	if err != nil {
		return errors.Wrap(err, "bd.BackupList")
	}
	for i := range backupList {
		if backupList[i].BackupName != backupName {
			continue
		}
		b.setDryRunResult(newDeleteDryRunReport(&backupList[i].BackupMetadata, findDependentBackups(backupName, remoteBackupsChainLinks(backupList))))
		return nil
	}
	return errors.Errorf("'%s' is not found on remote storage", backupName)
}

func (b *Backuper) cleanEmbeddedAndObjectDiskRemoteIfSameLocalNotPresent(ctx context.Context, backup storage.Backup) error {
	// local variable, b.isEmbedded belongs to the current command, retention inside `upload` walks other backups
	isEmbedded := strings.Contains(backup.Tags, "embedded")
	var skip bool
	var err error
	if skip, err = b.skipIfSameLocalBackupPresent(ctx, backup.BackupName, backup.Tags); err != nil {
		return errors.Wrap(err, "b.skipIfSameLocalBackupPresent")
	}
	log.Debug().Str("backupName", backup.BackupName).Str("tags", backup.Tags).Msgf("b.skipIfSameLocalBackupPresent return skip=%v", skip)
	if !skip {
		if isEmbedded && b.cfg.ClickHouse.EmbeddedBackupDisk != "" {
			if err = b.cleanRemoteEmbedded(ctx, backup); err != nil {
				log.Warn().Msgf("b.cleanRemoteEmbedded return error: %v", err)
				return err
			}
			return nil
		}
		if b.hasObjectDisksRemote(backup) || (isEmbedded && b.cfg.ClickHouse.EmbeddedBackupDisk == "") {
			startTime := time.Now()
			if deletedKeys, deleteErr := b.cleanBackupObjectDisks(ctx, backup.BackupName); deleteErr != nil {
				log.Warn().Msgf("b.cleanBackupObjectDisks return error: %v", deleteErr)
			} else {
				log.Info().Str("backup", backup.BackupName).Str("duration", utils.HumanizeDuration(time.Since(startTime))).Msgf("cleanBackupObjectDisks deleted %d keys", deletedKeys)
			}
			return nil
		}
	}
	return nil
}

func (b *Backuper) hasObjectDisksRemote(backup storage.Backup) bool {
	for _, diskType := range backup.DiskTypes {
		if b.isDiskTypeObject(diskType) {
			return true
		}
	}
	return false
}

func (b *Backuper) cleanRemoteEmbedded(ctx context.Context, backup storage.Backup) error {
	// Native backups made on local disks contain ordinary files, not object pointers.
	if backup.DiskTypes[b.cfg.ClickHouse.EmbeddedBackupDisk] == "local" {
		return nil
	}
	if err := object_disk.InitCredentialsAndConnections(ctx, b.ch, b.cfg, b.cfg.ClickHouse.EmbeddedBackupDisk); err != nil {
		return errors.Wrap(err, "object_disk.InitCredentialsAndConnections")
	}
	return b.dst.Walk(ctx, backup.BackupName+"/", true, func(ctx context.Context, f storage.RemoteFile) error {
		if !shouldCleanEmbeddedFile(f.Name()) {
			return nil
		}
		remotePath := path.Join(backup.BackupName, f.Name())
		if extension, compressed := config.ArchiveExtensions[backup.DataFormat]; compressed && strings.HasSuffix(f.Name(), "."+extension) {
			return b.dst.WalkCompressedStream(ctx, remotePath, func(ctx context.Context, name string, content io.Reader) error {
				// Every file inside a native data archive is an object-disk pointer,
				// including serialization.json. WalkCompressedStream closes each entry.
				return b.cleanEmbeddedObjectsFromReader(ctx, io.NopCloser(content), name)
			})
		}
		r, err := b.dst.GetFileReader(ctx, remotePath)
		if err != nil {
			return errors.Wrap(err, "b.dst.GetFileReader")
		}
		return b.cleanEmbeddedObjectsFromReader(ctx, r, f.Name())
	})
}

func (b *Backuper) cleanEmbeddedObjectsFromReader(ctx context.Context, reader io.ReadCloser, name string) error {
	log.Debug().Msgf("object_disk.ReadMetadataFromReader(%s)", name)
	// ReadMetadataFromReader closes the reader on both success and failure.
	meta, err := object_disk.ReadMetadataFromReader(reader, name)
	if err != nil {
		return errors.Wrapf(err, "object_disk.ReadMetadataFromReader(%s)", name)
	}
	for _, object := range meta.StorageObjects {
		if err = object_disk.DeleteFile(ctx, b.cfg.ClickHouse.EmbeddedBackupDisk, object.ObjectPath); err != nil {
			return errors.Wrap(err, "object_disk.DeleteFile")
		}
	}
	return nil
}

// cleanBackupObjectDisks - recursive delete <object_disks_path>/<backupName>
func (b *Backuper) cleanBackupObjectDisks(ctx context.Context, backupName string) (uint, error) {
	objectDiskPath, err := b.getObjectDiskPath()
	if err != nil {
		return 0, errors.Wrap(err, "b.getObjectDiskPath")
	}

	// Check if storage supports batch deletion
	if batchDeleter, ok := b.dst.RemoteStorage.(storage.BatchDeleter); ok {
		batchSize := b.cfg.General.DeleteBatchSize

		log.Info().Msgf("cleanBackupObjectDisks: starting batch deletion for object disk backup %s using %s (batch_size=%d)", backupName, b.dst.Kind(), batchSize)
		retry := retrier.New(retrier.ExponentialBackoff(b.cfg.General.RetriesOnFailure, common.AddRandomJitter(b.cfg.General.RetriesDuration, b.cfg.General.RetriesJitter)), b)

		// Process deletion in batches to avoid loading all keys in memory
		var keysToDelete []string
		var totalDeleted uint
		walkErr := b.dst.WalkAbsolute(ctx, path.Join(objectDiskPath, backupName), true, func(ctx context.Context, f storage.RemoteFile) error {
			// Azure: filter out empty objects (existing logic)
			if b.dst.Kind() == "azblob" {
				if f.Size() == 0 && f.LastModified().IsZero() {
					return nil
				}
			}
			keysToDelete = append(keysToDelete, path.Join(backupName, f.Name()))

			// When we've collected enough keys, delete them as a batch
			if len(keysToDelete) >= batchSize {
				deleteErr := retry.RunCtx(ctx, func(ctx context.Context) error {
					return batchDeleter.DeleteKeysFromObjectDiskBackupBatch(ctx, keysToDelete)
				})
				if deleteErr != nil {
					return deleteErr
				}
				totalDeleted += uint(len(keysToDelete))
				log.Debug().Msgf("cleanBackupObjectDisks: deleted batch of %d keys (total: %d)", len(keysToDelete), totalDeleted)
				keysToDelete = keysToDelete[:0] // Reset slice but keep capacity
			}
			return nil
		})
		if walkErr != nil {
			return totalDeleted, walkErr
		}

		// Delete remaining keys
		if len(keysToDelete) > 0 {
			deleteErr := retry.RunCtx(ctx, func(ctx context.Context) error {
				return batchDeleter.DeleteKeysFromObjectDiskBackupBatch(ctx, keysToDelete)
			})
			if deleteErr != nil {
				return totalDeleted, deleteErr
			}
			totalDeleted += uint(len(keysToDelete))
		}

		log.Info().Msgf("cleanBackupObjectDisks: batch deleted %d files from object disk backup %s", totalDeleted, backupName)
		return totalDeleted, nil
	}

	// Fallback: one-by-one deletion (streaming — no in-memory accumulation).
	// FTP/SFTP do not implement BatchDeleter (they have DeleteKeysFromObjectDiskBackup
	// without the "Batch" suffix required by the interface), so they always hit this path.
	log.Warn().Msgf("cleanBackupObjectDisks: %s does not implement BatchDeleter, falling back to streaming one-by-one deletion", b.dst.Kind())
	deletedKeys := uint(0)
	_ = b.dst.WalkAbsolute(ctx, path.Join(objectDiskPath, backupName), true, func(ctx context.Context, f storage.RemoteFile) error {
		if f.Name() == "" || f.Name() == "." {
			return nil
		}
		key := path.Join(backupName, f.Name())
		// Use DeleteFileFromObjectDiskBackup which constructs the correct absolute
		// path via Config.ObjectDiskPath.  For directories this triggers recursive
		// deletion (SFTP DeleteDirectory / FTP RemoveDirRecur) which may remove
		// entries that the in-progress walker hasn't visited yet, causing the
		// walker to later fail with "file does not exist".  That's harmless — the
		// data is already deleted — so we discard the walk error below.
		if err := b.dst.DeleteFileFromObjectDiskBackup(ctx, key); err != nil {
			log.Debug().Err(err).Str("key", key).Msg("cleanBackupObjectDisks: delete failed")
		} else {
			deletedKeys++
		}
		return nil
	})
	// Walk error is expected when RemoveDirRecur/DeleteDirectory removed children
	// that the walker hadn't stepped to yet.  Data is already gone — no need to fail.
	if deletedKeys > 0 {
		_ = b.dst.DeleteFileFromObjectDiskBackup(ctx, backupName)
	}
	return deletedKeys, nil
}

func (b *Backuper) skipIfSameLocalBackupPresent(ctx context.Context, backupName, tags string) (bool, error) {
	if localList, _, err := b.GetLocalBackups(ctx, nil); err != nil {
		return true, errors.Wrap(err, "b.GetLocalBackups")
	} else {
		for _, localBackup := range localList {
			if localBackup.BackupName == backupName && strings.Contains(localBackup.Tags, tags) {
				return true, nil
			}
		}
	}
	return false, nil
}

func (b *Backuper) CleanLocalBroken(commandId int) error {
	ctx, cancel, err := status.Current.GetContextWithCancel(commandId)
	if err != nil {
		return errors.Wrap(err, "status.Current.GetContextWithCancel")
	}
	ctx, cancel = context.WithCancel(ctx)
	defer cancel()

	localBackups, _, err := b.GetLocalBackups(ctx, nil)
	if err != nil {
		return errors.Wrap(err, "b.GetLocalBackups")
	}
	for _, backup := range localBackups {
		if backup.Broken != "" {
			if err = b.RemoveBackupLocal(ctx, backup.BackupName, nil, true); err != nil {
				return errors.Wrap(err, "b.RemoveBackupLocal")
			}
		}
	}
	return nil
}

func (b *Backuper) CleanRemoteBroken(commandId int, includeGlobs []string) error {
	ctx, cancel, err := status.Current.GetContextWithCancel(commandId)
	if err != nil {
		return errors.Wrap(err, "status.Current.GetContextWithCancel")
	}
	ctx, cancel = context.WithCancel(ctx)
	defer cancel()

	for _, g := range includeGlobs {
		if _, err := path.Match(g, ""); err != nil {
			return errors.Wrapf(err, "invalid include-glob %q", g)
		}
	}

	remoteBackups, err := b.GetRemoteBackups(ctx, true)
	if err != nil {
		return errors.Wrap(err, "b.GetRemoteBackups")
	}
	for _, backup := range remoteBackups {
		if backup.Broken == "" {
			continue
		}
		if len(includeGlobs) > 0 {
			matched := false
			for _, g := range includeGlobs {
				if ok, _ := path.Match(g, backup.BackupName); ok {
					matched = true
					break
				}
			}
			if !matched {
				continue
			}
		}
		if err = b.RemoveBackupRemote(ctx, backup.BackupName, true); err != nil {
			return errors.Wrap(err, "b.RemoveBackupRemote")
		}
	}
	return nil
}

// CleanBrokenRetention walks remote `path` and `object_disks_path` top-level entries
// and removes everything that is NOT present in the live BackupList and NOT matched by excludeGlobs.
// Uses BatchDeleter with retry and parallel batch deletion for object_disks_path orphans.
// When commit=false, only logs orphans without deleting (dry-run mode).
// When includeGlobs is non-empty, only orphans matching at least one includeGlob are considered.
// excludeGlobs and includeGlobs follow path.Match syntax (e.g. "prod-*", "snapshot-2026-??-*").
func (b *Backuper) CleanBrokenRetention(commandId int, includeGlobs, excludeGlobs []string, commit bool) error {
	ctx, cancel, err := status.Current.GetContextWithCancel(commandId)
	if err != nil {
		return errors.Wrap(err, "status.Current.GetContextWithCancel")
	}
	ctx, cancel = context.WithCancel(ctx)
	defer cancel()

	if b.cfg.General.RemoteStorage == "none" {
		return errors.New("aborted: RemoteStorage set to \"none\"")
	}
	if b.cfg.General.RemoteStorage == "custom" {
		return errors.New("aborted: clean_broken_retention does not support custom remote storage")
	}
	for _, g := range excludeGlobs {
		if _, err := path.Match(g, ""); err != nil {
			return errors.Wrapf(err, "invalid exclude-glob %q", g)
		}
	}
	for _, g := range includeGlobs {
		if _, err := path.Match(g, ""); err != nil {
			return errors.Wrapf(err, "invalid include-glob %q", g)
		}
	}
	if err := b.ch.Connect(); err != nil {
		return errors.Wrap(err, "can't connect to clickhouse")
	}
	defer b.ch.Close()

	bd, err := storage.NewBackupDestination(ctx, b.cfg, b.ch, "")
	if err != nil {
		return errors.Wrap(err, "storage.NewBackupDestination")
	}
	if err = bd.Connect(ctx); err != nil {
		return errors.Wrap(err, "can't connect to remote storage")
	}
	defer func() {
		if closeErr := bd.Close(ctx); closeErr != nil {
			log.Warn().Msgf("can't close BackupDestination error: %v", closeErr)
		}
	}()
	b.dst = bd

	// parseMetadata=true forces a metadata.json stat for every top-level entry.
	// Broken backups (e.g. upload still in progress) are still kept — they are
	// known backups and not orphans.
	backupList, err := bd.BackupList(ctx, true, "")
	if err != nil {
		return errors.Wrap(err, "bd.BackupList")
	}
	keepNames := make(map[string]struct{}, len(backupList))
	liveCount, brokenCount := 0, 0
	for _, backup := range backupList {
		keepNames[backup.BackupName] = struct{}{}
		if backup.Broken == "" {
			liveCount++
			continue
		}
		brokenCount++
		log.Info().Str("backup", backup.BackupName).Str("reason", backup.Broken).Msg("clean_broken_retention: broken backup is listed in remote metadata, kept (not an orphan); remove it explicitly with `delete remote`")
	}
	isKept := func(name string) bool {
		// Live backups are always preserved.
		if _, ok := keepNames[name]; ok {
			return true
		}
		// If --include is specified, only consider names matching at least one includeGlob.
		if len(includeGlobs) > 0 {
			matched := false
			for _, g := range includeGlobs {
				if ok, _ := path.Match(g, name); ok {
					matched = true
					break
				}
			}
			if !matched {
				return true
			}
		}
		// --exclude globs preserve matched entries from deletion.
		for _, g := range excludeGlobs {
			if ok, _ := path.Match(g, name); ok {
				return true
			}
		}
		return false
	}

	mode := "dry-run"
	if commit {
		mode = "commit"
	}
	log.Info().Msgf("clean_broken_retention: mode=%s, remote list has %d backups (%d live + %d broken, all kept), %d include-globs, %d exclude-globs", mode, len(backupList), liveCount, brokenCount, len(includeGlobs), len(excludeGlobs))

	objectDiskPath, err := b.getObjectDiskPath()
	if err != nil {
		return errors.Wrap(err, "b.getObjectDiskPath")
	}
	if objectDiskPath != "" {
		objectDiskPath, err = b.ch.ApplyMacros(ctx, objectDiskPath)
		if err != nil {
			return errors.Wrap(err, "ApplyMacros object_disk_path")
		}
	}

	topObjName := ""
	if objectDiskPath != "" {
		topObjName = path.Base(objectDiskPath)
	}

	backupPath, err := b.getBackupPath()
	if err != nil {
		return errors.Wrap(err, "b.getBackupPath")
	}
	backupPath, err = b.ch.ApplyMacros(ctx, backupPath)
	if err != nil {
		return errors.Wrap(err, "ApplyMacros path")
	}

	orphansInPath, err := b.findOrphanTopLevelNames(ctx, bd, backupPath, isKept)
	if err != nil {
		return errors.Wrap(err, "scan path orphans")
	}

	if topObjName != "" {
		filtered := make([]string, 0, len(orphansInPath))
		for _, name := range orphansInPath {
			if name != topObjName {
				filtered = append(filtered, name)
			}
		}
		orphansInPath = filtered
	}

	for _, name := range orphansInPath {
		if !commit {
			log.Info().Str("orphan", name).Str("location", "path").Msg("clean_broken_retention: would delete")
			continue
		}
		log.Info().Str("orphan", name).Str("location", "path").Msg("clean_broken_retention: deleting")
		if err := bd.RemoveBackupRemote(ctx, storage.Backup{BackupMetadata: metadata.BackupMetadata{BackupName: name}}, b.cfg, b); err != nil {
			return errors.Wrapf(err, "bd.RemoveBackupRemote orphan %s", name)
		}
	}

	if objectDiskPath == "" {
		log.Info().Msgf("clean_broken_retention: done, mode=%s, path orphans=%d, object_disks_path: not configured", mode, len(orphansInPath))
		return nil
	}

	orphansInObj, err := b.findOrphanTopLevelNames(ctx, bd, objectDiskPath, isKept)
	if err != nil {
		return errors.Wrap(err, "scan object_disks_path orphans")
	}
	totalObj := len(orphansInObj)
	if totalObj == 0 {
		log.Info().Msgf("clean_broken_retention: done, mode=%s, path orphans=%d, object_disks_path orphans=0", mode, len(orphansInPath))
		return nil
	}

	if !commit {
		for _, name := range orphansInObj {
			log.Info().Str("orphan", name).Str("location", "object_disks_path").Msg("clean_broken_retention: would delete")
		}
		log.Info().Msgf("clean_broken_retention: done, mode=%s, path orphans=%d, object_disks_path orphans=%d", mode, len(orphansInPath), totalObj)
		return nil
	}

	parallel := int(b.cfg.General.UploadConcurrency)
	if parallel < 1 {
		parallel = 4
	}

	log.Info().Msgf("clean_broken_retention: deleting %d object_disks_path orphans, concurrency=%d", totalObj, parallel)
	eg, egCtx := errgroup.WithContext(ctx)
	eg.SetLimit(parallel)

	var doneCount atomic.Int64
	var failCount atomic.Int64
	startTime := time.Now()
	logTicker := time.NewTicker(30 * time.Second)
	defer logTicker.Stop()

	done := make(chan struct{})
	defer func() { <-done }()
	go func() {
		defer close(done)
		for {
			select {
			case <-egCtx.Done():
				return
			case <-logTicker.C:
				d := doneCount.Load()
				f := failCount.Load()
				log.Info().Msgf("clean_broken_retention: progress [%d/%d] done=%d fail=%d elapsed=%s",
					d+f, totalObj, d, f, utils.HumanizeDuration(time.Since(startTime)))
			}
		}
	}()

	for _, name := range orphansInObj {
		orphan := name
		eg.Go(func() error {
			select {
			case <-egCtx.Done():
				return egCtx.Err()
			default:
			}
			start := time.Now()
			deletedKeys, deleteErr := b.cleanBackupObjectDisks(egCtx, orphan)
			if deleteErr != nil {
				failCount.Add(1)
				log.Warn().Err(deleteErr).Str("orphan", orphan).Msg("clean_broken_retention: deletion failed")
				// Don't abort the whole group — log and continue with other orphans
				return nil
			}
			doneCount.Add(1)
			d := doneCount.Load()
			f := failCount.Load()
			log.Info().
				Str("orphan", orphan).
				Uint("deleted_keys", deletedKeys).
				Str("duration", utils.HumanizeDuration(time.Since(start))).
				Msgf("clean_broken_retention: [%d/%d] done fail=%d", d+f, totalObj, f)
			return nil
		})
	}
	_ = eg.Wait() // errors are handled inside the goroutines (non-fatal)

	elapsed := time.Since(startTime)
	d := doneCount.Load()
	f := failCount.Load()
	log.Info().Msgf("clean_broken_retention: done, mode=%s, path orphans=%d, object_disks_path orphans=%d/%d (done=%d fail=%d) elapsed=%s",
		mode, len(orphansInPath), d, totalObj, d, f, utils.HumanizeDuration(elapsed))
	if f > 0 {
		return fmt.Errorf("clean_broken_retention: %d of %d object_disks_path orphans failed to delete", f, totalObj)
	}
	return nil
}

// findOrphanTopLevelNames lists top-level entries under rootPath (absolute when rootPath != "/")
// and returns names that are not kept by isKept. Top-level only: any names containing "/" are skipped.
func (b *Backuper) findOrphanTopLevelNames(ctx context.Context, bd *storage.BackupDestination, rootPath string, isKept func(string) bool) ([]string, error) {
	seen := make(map[string]struct{})
	walkFn := func(_ context.Context, f storage.RemoteFile) error {
		// Walk("/", false) emits names that may have a leading "/" (S3) and/or trailing "/" (CommonPrefix).
		name := strings.Trim(f.Name(), "/")
		if name == "" || strings.Contains(name, "/") {
			return nil
		}
		// Skip hidden/dotfile entries — clickhouse-backup never produces names starting with ".".
		// Protects system dirs like /root/.ssh on filesystem-backed remotes (SFTP/FTP).
		if strings.HasPrefix(name, ".") {
			return nil
		}
		if isKept(name) {
			return nil
		}
		seen[name] = struct{}{}
		return nil
	}
	var err error
	if rootPath == "/" || rootPath == "" {
		err = bd.Walk(ctx, "/", false, walkFn)
	} else {
		err = bd.WalkAbsolute(ctx, rootPath, false, walkFn)
	}
	if err != nil {
		return nil, errors.Wrapf(err, "walk %q", rootPath)
	}
	out := make([]string, 0, len(seen))
	for n := range seen {
		out = append(out, n)
	}
	return out, nil
}

// collectRequiredBackupChain walks the `required_backup` ancestor chain starting from requiredBackupName.
// Complete local backups are resolved without remote calls; partial or missing ancestors are resolved
// via remote metadata when b.dst is available. Cycles, self-references, and remote read errors stop
// traversal cleanly while preserving already-discovered ancestors.
func (b *Backuper) collectRequiredBackupChain(ctx context.Context, currentBackupName, requiredBackupName string, localByName map[string]LocalBackup) map[string]struct{} {
	chain := make(map[string]struct{})
	visited := map[string]struct{}{
		currentBackupName: {},
	}
	for next := requiredBackupName; next != ""; {
		if _, seen := visited[next]; seen {
			break
		}
		visited[next] = struct{}{}
		chain[next] = struct{}{}

		if local, ok := localByName[next]; ok && local.Broken == "" {
			next = local.RequiredBackup
			continue
		}
		if b.dst == nil {
			break
		}
		remoteMeta, err := b.ReadBackupMetadataRemote(ctx, next)
		if err != nil {
			log.Warn().Str("backup", currentBackupName).Str("required_backup", next).Err(err).Msg("cleanPartialRequiredBackup: can't read remote metadata for required backup chain")
			break
		}
		next = remoteMeta.RequiredBackup
	}
	return chain
}

// selectPartialRequiredBackups returns local backup names that belong to currentBackupName's
// `required_backup` chain, lack local metadata.json (staging directories), and are not locked
// by another live local clickhouse-backup process.
func (b *Backuper) selectPartialRequiredBackups(ctx context.Context, localBackups []LocalBackup, currentBackupName, requiredBackupName string) []string {
	if requiredBackupName == "" {
		return nil
	}
	hasPartial := false
	for _, localBackup := range localBackups {
		if localBackup.BackupName != currentBackupName && localBackup.Broken == brokenMetadataNotFound {
			hasPartial = true
			break
		}
	}
	if !hasPartial {
		return nil
	}
	localByName := make(map[string]LocalBackup, len(localBackups))
	for _, localBackup := range localBackups {
		localByName[localBackup.BackupName] = localBackup
	}
	requiredChain := b.collectRequiredBackupChain(ctx, currentBackupName, requiredBackupName, localByName)
	var targets []string
	for _, localBackup := range localBackups {
		if _, inChain := requiredChain[localBackup.BackupName]; !inChain {
			continue
		}
		if localBackup.Broken != brokenMetadataNotFound {
			continue
		}
		if pidlock.IsRunning(localBackup.BackupName) {
			log.Warn().Str("backup", localBackup.BackupName).Msg("cleanPartialRequiredBackup: skip, another clickhouse-backup process still works on this backup")
			continue
		}
		targets = append(targets, localBackup.BackupName)
	}
	return targets
}

func (b *Backuper) cleanPartialRequiredBackup(ctx context.Context, disks []clickhouse.Disk, currentBackupName, requiredBackupName string) error {
	if requiredBackupName == "" {
		return nil
	}
	localBackups, _, err := b.GetLocalBackups(ctx, disks)
	if err != nil {
		return errors.Wrap(err, "CleanPartialRequiredBackups -> GetLocalBackups cleaning error")
	}
	targets := b.selectPartialRequiredBackups(ctx, localBackups, currentBackupName, requiredBackupName)
	if len(targets) == 0 {
		return nil
	}
	prevDst := b.dst
	defer func() {
		b.dst = prevDst
	}()
	for _, name := range targets {
		if err = b.RemoveBackupLocal(ctx, name, disks, true); err != nil {
			return errors.Wrapf(err, "CleanPartialRequiredBackups %s -> RemoveBackupLocal cleaning error", name)
		}
		b.dst = prevDst
		log.Info().Msgf("CleanPartialRequiredBackups %s deleted", name)
	}
	return nil
}
