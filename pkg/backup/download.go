package backup

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"

	"github.com/Altinity/clickhouse-backup/v2/pkg/clickhouse"
	"github.com/Altinity/clickhouse-backup/v2/pkg/common"
	"github.com/Altinity/clickhouse-backup/v2/pkg/config"
	"github.com/Altinity/clickhouse-backup/v2/pkg/custom"
	"github.com/Altinity/clickhouse-backup/v2/pkg/filesystemhelper"
	"github.com/Altinity/clickhouse-backup/v2/pkg/metadata"
	"github.com/Altinity/clickhouse-backup/v2/pkg/partition"
	"github.com/Altinity/clickhouse-backup/v2/pkg/pidlock"
	"github.com/Altinity/clickhouse-backup/v2/pkg/resumable"
	"github.com/Altinity/clickhouse-backup/v2/pkg/status"
	"github.com/Altinity/clickhouse-backup/v2/pkg/storage"
	"github.com/Altinity/clickhouse-backup/v2/pkg/utils"
	"github.com/eapache/go-resiliency/retrier"
	"github.com/pkg/errors"
	"github.com/rs/zerolog"

	"github.com/rs/zerolog/log"
)

var (
	ErrBackupIsAlreadyExists = errors.New("backup is already exists")
)

// resumeExistingBackup checks that the local backup left by an interrupted run carries the resumable state of the
// same command: "download" for Download, "download_restore_streaming" for restore_remote --streaming
func (b *Backuper) resumeExistingBackup(backupName, command string) error {
	stateFile := command + ".state2"
	_, checkDownloadErr := os.Stat(path.Join(b.DefaultDataPath, "backup", backupName, stateFile))
	if errors.Is(checkDownloadErr, os.ErrNotExist) {
		// wrap ErrBackupIsAlreadyExists so RestoreFromRemote keeps reusing an already complete local backup (issue #625),
		// while a standalone `download --resume` surfaces the guidance below instead of a bare "backup is already exists"
		return fmt.Errorf("%w: local backup '%s' exists but resumable state '%s' is missing, so it is unknown which parts are complete and resuming on top of partial data risks silent corruption; run `clickhouse-backup delete local %s` and retry the download, or investigate why the resumable state was lost", ErrBackupIsAlreadyExists, backupName, stateFile, backupName)
	}
	log.Warn().Msgf("%s already exists will try to resume download", backupName)
	return nil
}

// removeExtractLeftovers removes the storage.ExtractTempDirPrefix directories which a killed download (SIGKILL, OOM)
// left in the local backup, the deferred cleanup in DownloadCompressedStream can't run then. The directories are
// created directly in the extraction target: shadow/<db>/<table>/<disk> per disk, access, configs, named_collections,
// and <db>/<table> under the data dir of an embedded backup. Walking is depth limited to skip the part contents.
func (b *Backuper) removeExtractLeftovers(backupName string) error {
	roots := make(map[string]int)
	for _, diskPath := range b.DiskToPathMap {
		roots[path.Join(diskPath, "backup", backupName)] = 5
		if b.isEmbedded {
			roots[path.Join(diskPath, backupName, b.embeddedClusterPrefix, "data")] = 3
		}
	}
	for root, maxDepth := range roots {
		walkErr := filepath.WalkDir(root, func(filePath string, d os.DirEntry, err error) error {
			if err != nil {
				if os.IsNotExist(err) {
					return nil
				}
				return err
			}
			if !d.IsDir() || filePath == root {
				return nil
			}
			if strings.HasPrefix(d.Name(), storage.ExtractTempDirPrefix) {
				log.Warn().Msgf("remove %s, left by an interrupted download", filePath)
				if err = os.RemoveAll(filePath); err != nil {
					return err
				}
				return filepath.SkipDir
			}
			if strings.Count(strings.TrimPrefix(filePath, root+string(filepath.Separator)), string(filepath.Separator))+1 >= maxDepth {
				return filepath.SkipDir
			}
			return nil
		})
		if walkErr != nil {
			return errors.Wrapf(walkErr, "can't remove %s* leftovers in %s", storage.ExtractTempDirPrefix, root)
		}
	}
	return nil
}

func (b *Backuper) Download(backupName string, tablePattern string, partitions []string, schemaOnly, rbacOnly, configsOnly, namedCollectionsOnly, resume bool, hardlinkExistsFiles bool, backupVersion string, commandId int) error {
	if pidCheckErr := pidlock.CheckAndCreatePidFile(backupName, "download"); pidCheckErr != nil {
		return errors.Wrap(pidCheckErr, "CheckAndCreatePidFile")
	}
	defer pidlock.RemovePidFile(backupName)

	ctx, cancel, err := status.Current.GetContextWithCancel(commandId)
	if err != nil {
		return errors.Wrap(err, "GetContextWithCancel")
	}
	defer cancel()
	backupName = utils.CleanBackupName(backupName)

	if err := b.ch.Connect(); err != nil {
		return errors.Wrap(err, "can't connect to clickhouse")
	}
	defer b.ch.Close()

	if b.cfg.General.RemoteStorage == "none" {
		return errors.New("general->remote_storage shall not be \"none\" for download, change you config or use REMOTE_STORAGE environment variable")
	}
	if b.cfg.General.DownloadConcurrency == 0 {
		return errors.New("`download_concurrency` shall be more than zero")
	}
	if b.DiskLimit == 0 {
		b.DiskLimit = b.cfg.General.DownloadDiskLimit
	}
	if b.DiskLimit < 0 || b.DiskLimit > 100 {
		return errors.Errorf("--disk-limit shall be between 1 and 100 percent, got %d", b.DiskLimit)
	}
	if err := b.validateEmbeddedOnClusterWorker(); err != nil {
		return err
	}
	b.adjustResumeFlag(resume)

	if backupName == "" {
		remoteBackups, listErr := b.CollectRemoteBackups(ctx, "all")
		if listErr != nil {
			log.Warn().Msgf("CollectRemoteBackups return error: %v", listErr)
		}
		_ = b.PrintBackup(remoteBackups, "text")
		return errors.New("select backup for download")
	}
	localBackups, disks, err := b.GetLocalBackups(ctx, nil)
	if err != nil {
		return errors.Wrap(err, "GetLocalBackups")
	}
	b.DefaultDataPath, err = b.ch.GetDefaultPath(disks)
	if err != nil {
		return errors.Wrap(err, "GetDefaultPath")
	}
	isResumeExists := false
	for i := range localBackups {
		if backupName == localBackups[i].BackupName {
			if strings.Contains(localBackups[i].Tags, "embedded") || b.cfg.General.RemoteStorage == "custom" {
				return ErrBackupIsAlreadyExists
			}
			if !b.resume {
				return ErrBackupIsAlreadyExists
			}
			if resumeErr := b.resumeExistingBackup(backupName, "download"); resumeErr != nil {
				return resumeErr
			}
			isResumeExists = true
		}
	}
	startDownload := time.Now()
	if b.cfg.General.RemoteStorage == "custom" {
		return custom.Download(ctx, b, b.cfg, backupName, tablePattern, partitions, schemaOnly)
	}
	if err := b.initDisksPathsAndBackupDestination(ctx, disks, ""); err != nil {
		return errors.Wrap(err, "initDisksPathsAndBackupDestination")
	}
	defer func() {
		if err := b.dst.Close(ctx); err != nil {
			log.Warn().Msgf("can't close BackupDestination error: %v", err)
		}
	}()

	remoteBackup, backupManifest, tablesForDownload, err := b.downloadRemoteBackupInfo(ctx, backupName, tablePattern, disks, isResumeExists, schemaOnly, rbacOnly, configsOnly, namedCollectionsOnly, hardlinkExistsFiles)
	if err != nil {
		return err
	}
	defer backupManifest.Close()
	isEmbeddedBackup := b.setEmbeddedBackupDataPathByTags(remoteBackup.Tags, disks)
	if !schemaOnly && !rbacOnly && !configsOnly && !namedCollectionsOnly {
		if err := b.checkDisksConsistency(disks, isEmbeddedBackup); err != nil {
			return err
		}
	}

	// report what would be downloaded before the first side effect, no local directories, no table
	// metadata files, no resumable state, https://github.com/Altinity/clickhouse-backup/issues/1012
	if b.DryRun {
		return b.dryRunDownload(ctx, remoteBackup, disks, tablesForDownload, tablePattern, partitions, schemaOnly, rbacOnly, configsOnly, namedCollectionsOnly, hardlinkExistsFiles)
	}
	// the backup has no metadata.json until downloadEpilogue, https://github.com/Altinity/clickhouse-backup/issues/1634
	unlockBackupDir, err := lockBackupDir(b.DefaultDataPath, backupName)
	if err != nil {
		return errors.Wrap(err, "lockBackupDir")
	}
	defer unlockBackupDir()

	// RESTORE of a native incremental backup reads unchanged files from `base_backup=Disk(...)`, there is no per-part
	// download for embedded backups, so the whole base shall be on embedded_backup_disk, https://github.com/Altinity/clickhouse-backup/issues/1735
	isEmbeddedOnDisk := isEmbeddedBackup && b.cfg.ClickHouse.EmbeddedBackupDisk != ""
	if !schemaOnly && (!b.cfg.General.DownloadByPart || isEmbeddedOnDisk) && remoteBackup.RequiredBackup != "" {
		// The recursive Download reuses this *Backuper and its initDisksPathsAndBackupDestination
		// overwrites b.dst, then closes it via the child's deferred Close on return. Save and
		// restore our own BackupDestination so the parent keeps using its still-open b.dst for
		// the rest of the download, otherwise GCS/FTP/SFTP fail with use-after-close while
		// S3/Azure only mask it because their Close is a no-op. See issue #1384.
		parentDst := b.dst
		err := b.Download(remoteBackup.RequiredBackup, tablePattern, partitions, schemaOnly, rbacOnly, configsOnly, namedCollectionsOnly, b.resume, hardlinkExistsFiles, backupVersion, commandId)
		b.dst = parentDst
		if err != nil && !errors.Is(err, ErrBackupIsAlreadyExists) {
			return errors.Wrap(err, "download RequiredBackup")
		}
		// the recursive Download closes b.ch via its deferred Close as well
		if err = b.ch.Connect(); err != nil {
			return errors.Wrap(err, "can't reconnect to clickhouse after download RequiredBackup")
		}
	}

	dataSize := uint64(0)
	doDownloadData := !schemaOnly && !rbacOnly && !configsOnly && !namedCollectionsOnly
	prologue, err := b.downloadTablesMetadata(ctx, backupName, "download", tablePattern, partitions, remoteBackup, tablesForDownload, disks, schemaOnly, resume, hardlinkExistsFiles, isResumeExists, doDownloadData)
	if err != nil {
		return err
	}
	if b.resume {
		defer b.resumableState.Close()
	}
	if b.localPartIndex != nil {
		defer func() {
			b.localPartIndex = nil
		}()
	}
	tableMetadataAfterDownload := prologue.tableMetadataAfterDownload
	tablesForDownload = prologue.tablesForDownload
	metadataSize := prologue.metadataSize

	if doDownloadData {
		// one transfer budget shared by all tables of this Download; the RequiredBackup Download runs
		// sequentially before this point, so budgets never stack
		if b.downloadTransferSem == nil {
			if n := b.downloadTransferConcurrency(); n > 0 {
				b.downloadTransferSem = semaphore.NewWeighted(int64(n))
				b.downloadPartLimit = n
				b.dst.SetFileTransfers(b.cfg.General.FileTransferConcurrency, b.downloadTransferSem)
				defer func() {
					b.dst.SetFileTransfers(0, nil)
					b.downloadTransferSem = nil
					b.downloadPartLimit = 0
				}()
			}
		}
		log.Debug().Str("backupName", backupName).Msgf("prepare table DATA concurrent semaphore with concurrency=%d len(tableMetadataAfterDownload)=%d download_transfer_concurrency=%d download_table_order=%s", b.cfg.General.DownloadConcurrency, len(tableMetadataAfterDownload), b.downloadPartLimit, b.cfg.General.DownloadTableOrder)
		dataGroup, dataCtx := errgroup.WithContext(ctx)
		dataGroup.SetLimit(int(b.cfg.General.DownloadConcurrency))

		for _, i := range downloadTableOrder(tableMetadataAfterDownload, b.cfg.General.DownloadTableOrder) {
			idx := i
			dataGroup.Go(func() error {
				start := time.Now()
				log.Info().Fields(map[string]interface{}{
					"backup_name": backupName,
					"table":       fmt.Sprintf("%s.%s", tableMetadataAfterDownload[idx].Database, tableMetadataAfterDownload[idx].Table),
					"progress":    fmt.Sprintf("%d/%d", idx+1, len(tableMetadataAfterDownload)),
					"version":     backupVersion,
				}).Msg("download table start")
				var downloadDataErr error
				var downloadDataSize uint64
				downloadDataSize, downloadDataErr = b.downloadTableData(dataCtx, remoteBackup.BackupMetadata, *tableMetadataAfterDownload[idx], disks, hardlinkExistsFiles, backupManifest)
				if downloadDataErr != nil {
					return errors.Wrap(downloadDataErr, "downloadTableData")
				}
				atomic.AddUint64(&dataSize, downloadDataSize)
				tableMetadataAfterDownload[idx].TotalBytes = downloadDataSize
				log.Info().Fields(map[string]interface{}{
					"backup_name": backupName,
					"table":       fmt.Sprintf("%s.%s", tableMetadataAfterDownload[idx].Database, tableMetadataAfterDownload[idx].Table),
					"progress":    fmt.Sprintf("%d/%d", idx+1, len(tableMetadataAfterDownload)),
					"duration":    utils.HumanizeDuration(time.Since(start)),
					"size":        utils.FormatBytes(tableMetadataAfterDownload[idx].TotalBytes),
					"version":     backupVersion,
				}).Msg("download table finish")
				return nil
			})
		}
		if err := dataGroup.Wait(); err != nil {
			return errors.Wrap(err, "one of Download go-routine return error")
		}
	}
	return b.downloadEpilogue(ctx, backupName, remoteBackup, tablesForDownload, disks, dataSize, metadataSize, doDownloadData, rbacOnly, configsOnly, namedCollectionsOnly, backupVersion, startDownload)
}

// downloadRemoteBackupInfo looks up the backup on remote storage, downloads its file manifest, checks emptiness
// and disk usage and resolves the table list matching tablePattern, the caller is responsible for closing the manifest
func (b *Backuper) downloadRemoteBackupInfo(ctx context.Context, backupName, tablePattern string, disks []clickhouse.Disk, isResumeExists, schemaOnly, rbacOnly, configsOnly, namedCollectionsOnly, hardlinkExistsFiles bool) (storage.Backup, *storage.ManifestReader, []metadata.TableTitle, error) {
	remoteBackups, err := b.dst.BackupList(ctx, true, backupName)
	if err != nil {
		return storage.Backup{}, nil, nil, errors.Wrap(err, "BackupList")
	}
	found := false
	var remoteBackup storage.Backup
	for _, r := range remoteBackups {
		if backupName == r.BackupName {
			remoteBackup = r
			found = true
			break
		}
	}
	if !found {
		return storage.Backup{}, nil, nil, errors.Errorf("'%s' is not found on remote storage", backupName)
	}
	if remoteBackup.DataFormat == storage.CloudBackupDataFormat {
		return storage.Backup{}, nil, nil, errors.Errorf("'%s' has ClickHouse Cloud / native BACKUP layout (.backup without metadata.json), it can't be downloaded, use `restore_remote %s` or `restore_cloud`", backupName, backupName)
	}
	// Download file manifest for Walk-free restore (falls back gracefully if not present)
	backupManifest := b.dst.DownloadManifest(ctx, backupName)

	if len(remoteBackup.Tables) == 0 && remoteBackup.RBACSize == 0 && remoteBackup.ConfigSize == 0 && remoteBackup.NamedCollectionsSize == 0 && !b.cfg.General.AllowEmptyBackups {
		backupManifest.Close()
		return storage.Backup{}, nil, nil, errors.Errorf("'%s' is empty backup", backupName)
	}
	// if using hardlink then disable this check, if not use then check disk size
	if !hardlinkExistsFiles && !schemaOnly && !rbacOnly && !configsOnly {
		// https://github.com/Altinity/clickhouse-backup/issues/878
		if freeSizeErr := b.CheckDisksUsage(remoteBackup, disks, isResumeExists, tablePattern); freeSizeErr != nil {
			backupManifest.Close()
			return storage.Backup{}, nil, nil, errors.Wrap(freeSizeErr, "CheckDisksUsage")
		}
	}
	tablesForDownload := parseTablePatternForDownload(remoteBackup.Tables, tablePattern)
	return remoteBackup, backupManifest, tablesForDownload, nil
}

// downloadTablesMetadataResult holds what the download data loop and downloadEpilogue need
type downloadTablesMetadataResult struct {
	tableMetadataAfterDownload ListOfTables
	// tablesForDownload is extended with missed .inner. tables
	tablesForDownload []metadata.TableTitle
	metadataSize      uint64
}

// downloadTablesMetadata creates the local backup dir and resumable state, downloads table metadata files,
// re-balances/filters parts by existing disks, builds the hardlink index and checks free space,
// on success the caller is responsible for closing b.resumableState and resetting b.localPartIndex,
// command is the resumable state name: "download" for Download, "download_restore_streaming" for restore_remote --streaming
func (b *Backuper) downloadTablesMetadata(ctx context.Context, backupName, command, tablePattern string, partitions []string, remoteBackup storage.Backup, tablesForDownload []metadata.TableTitle, disks []clickhouse.Disk, schemaOnly, resume, hardlinkExistsFiles, isResumeExists, doDownloadData bool) (*downloadTablesMetadataResult, error) {
	var err error
	metadataSize := uint64(0)
	b.isEmbedded = strings.Contains(remoteBackup.Tags, "embedded")
	if b.isEmbedded {
		if err = b.resolveEmbeddedClusterShardReplica(ctx); err != nil {
			return nil, errors.Wrap(err, "resolveEmbeddedClusterShardReplica")
		}
		b.applyEmbeddedClusterLayout(&remoteBackup.BackupMetadata)
	}
	localBackupDir := path.Join(b.DefaultDataPath, "backup", backupName)
	if b.isEmbedded {
		// will ignore partitions cause can't manipulate .backup
		partitions = make([]string, 0)
		localBackupDir = path.Join(b.EmbeddedBackupDataPath, backupName)
	}
	// runs under the backup pid lock before any download goroutine starts, so no extraction is in flight
	if err = b.removeExtractLeftovers(backupName); err != nil {
		return nil, err
	}
	err = os.MkdirAll(localBackupDir, 0750)
	if err != nil && !resume {
		return nil, errors.Wrap(err, "MkdirAll localBackupDir")
	}
	if b.resume {
		params := map[string]interface{}{
			"configHash":   resumableConfigHash(b.cfg, command),
			"tablePattern": tablePattern,
			"partitions":   partitions,
			"schemaOnly":   schemaOnly,
		}
		// ResumeOperationsAfterRestart passes the mappings back to restore_remote --streaming
		if command == "download_restore_streaming" {
			params["databaseMapping"] = restoreMappingParam(b.cfg.General.RestoreDatabaseMapping)
			params["tableMapping"] = restoreMappingParam(b.cfg.General.RestoreTableMapping)
		}
		b.resumableState = resumable.NewState(b.GetStateDir(), backupName, command, params)
	}

	log.Debug().Str("backup", backupName).Msgf("prepare table METADATA concurrent semaphore with concurrency=%d len(tablesForDownload)=%d", b.cfg.General.DownloadConcurrency, len(tablesForDownload))
	tableMetadataAfterDownload := make(ListOfTables, len(tablesForDownload))
	if doDownloadData || schemaOnly {
		metadataGroup, metadataCtx := errgroup.WithContext(ctx)
		metadataGroup.SetLimit(int(b.cfg.General.DownloadConcurrency))
		for i, t := range tablesForDownload {
			metadataLogger := log.With().Str("table_metadata", fmt.Sprintf("%s.%s", t.Database, t.Table)).Logger()
			idx := i
			tableTitle := t
			metadataGroup.Go(func() error {
				downloadedMetadata, size, downloadMetadataErr := b.downloadTableMetadata(metadataCtx, backupName, disks, tableTitle, schemaOnly, partitions, b.resume, metadataLogger)
				if downloadMetadataErr != nil {
					return errors.Wrap(downloadMetadataErr, "downloadTableMetadata")
				}
				tableMetadataAfterDownload[idx] = downloadedMetadata
				atomic.AddUint64(&metadataSize, size)
				return nil
			})
		}
		if err := metadataGroup.Wait(); err != nil {
			return nil, errors.Wrap(err, "one of Download Metadata go-routine return error")
		}
	}
	// download, missed .inner. tables, https://github.com/Altinity/clickhouse-backup/issues/765
	var missedInnerTableErr error
	tableMetadataAfterDownload, tablesForDownload, metadataSize, missedInnerTableErr = b.downloadMissedInnerTablesMetadata(ctx, backupName, metadataSize, tablesForDownload, tableMetadataAfterDownload, disks, schemaOnly, partitions)
	if missedInnerTableErr != nil {
		return nil, errors.Wrap(missedInnerTableErr, "b.downloadMissedInnerTablesMetadata error")
	}

	if doDownloadData {
		if reBalanceErr := b.reBalanceTablesMetadataIfDiskNotExists(tableMetadataAfterDownload, disks, remoteBackup); reBalanceErr != nil {
			return nil, errors.Wrap(reBalanceErr, "reBalanceTablesMetadataIfDiskNotExists")
		}
		b.filterPartsAndFilesByDisk(tableMetadataAfterDownload, disks)
		if hardlinkExistsFiles {
			// index local backups once instead of globbing them per part, both the free space
			// probe below and downloadTableData reuse it, the RequiredBackup downloaded by the
			// recursive call above is already on disk and gets indexed too,
			// https://github.com/Altinity/clickhouse-backup/issues/1457
			indexedLocalBackups, _, localBackupsErr := b.GetLocalBackups(ctx, disks)
			if localBackupsErr != nil {
				log.Warn().Err(localBackupsErr).Msg("can't list local backups to index hardlink candidates, will fallback to glob")
			} else {
				b.localPartIndex = b.buildLocalPartIndex(indexedLocalBackups, disks)
			}
		}
		// https://github.com/Altinity/clickhouse-backup/issues/1268
		// precise check after table metadata is downloaded and filtered by --tables and --partitions,
		// counts only parts which really will be downloaded (hardlinkable parts are free)
		if !b.isEmbedded {
			if freeSpaceErr := b.checkFreeSpaceForDownload(ctx, remoteBackup, tableMetadataAfterDownload, disks, hardlinkExistsFiles, isResumeExists); freeSpaceErr != nil {
				if !isResumeExists {
					// only table metadata and the resumable state were written so far, remove them, otherwise the
					// next run of the same command resumes and the refusal degrades to a warning,
					// https://github.com/Altinity/clickhouse-backup/issues/1458
					b.removeRefusedDownload(backupName, disks)
				}
				return nil, errors.Wrap(freeSpaceErr, "checkFreeSpaceForDownload")
			}
		}
	}
	return &downloadTablesMetadataResult{
		tableMetadataAfterDownload: tableMetadataAfterDownload,
		tablesForDownload:          tablesForDownload,
		metadataSize:               metadataSize,
	}, nil
}

// downloadEpilogue downloads rbac/configs/named collections and the embedded .backup file, saves local
// backup-level metadata.json, chowns backup disks and cleans partially downloaded required backup
func (b *Backuper) downloadEpilogue(ctx context.Context, backupName string, remoteBackup storage.Backup, tablesForDownload []metadata.TableTitle, disks []clickhouse.Disk, dataSize, metadataSize uint64, doDownloadData, rbacOnly, configsOnly, namedCollectionsOnly bool, backupVersion string, startDownload time.Time) error {
	var rbacSize, configSize, namedCollectionsSize uint64
	var err error
	// rbac, configs, named collections and .backup are downloaded by the initiator node of an embedded ON CLUSTER
	// restore only, a worker downloads its own shards/N/replicas/M part, https://github.com/Altinity/clickhouse-backup/issues/928
	if !b.EmbeddedOnClusterWorker {
		rbacSize, configSize, namedCollectionsSize, err = b.downloadBackupRelatedData(ctx, remoteBackup, rbacOnly, configsOnly, namedCollectionsOnly)
		if err != nil {
			return err
		}
	}

	if doDownloadData && !b.EmbeddedOnClusterWorker && b.isEmbedded && b.cfg.ClickHouse.EmbeddedBackupDisk != "" && tablesForDownload != nil && len(tablesForDownload) > 0 {
		localClickHouseBackupFile := path.Join(b.EmbeddedBackupDataPath, backupName, ".backup")
		remoteClickHouseBackupFile := path.Join(backupName, ".backup")
		localEmbeddedMetadataSize := int64(0)
		if localEmbeddedMetadataSize, err = b.downloadSingleBackupFile(ctx, remoteClickHouseBackupFile, localClickHouseBackupFile, disks); err != nil {
			return errors.Wrap(err, "downloadSingleBackupFile for embedded backup")
		}
		metadataSize += uint64(localEmbeddedMetadataSize)
	}

	backupMetadata, err := b.saveLocalBackupMetadata(backupName, remoteBackup.BackupMetadata, tablesForDownload, dataSize, metadataSize, rbacSize, configSize, namedCollectionsSize, backupVersion)
	if err != nil {
		return err
	}
	for _, disk := range disks {
		// a regular backup writes nothing to embedded_backup_disk, https://github.com/Altinity/clickhouse-backup/issues/1653
		if b.isEmbedded && disk.IsBackup {
			if err = filesystemhelper.Chown(path.Join(disk.Path, backupName), b.ch, disks, true); err != nil {
				return errors.Wrap(err, "Chown backup disk")
			}
		}
	}

	//clean partially downloaded requiredBackup
	if remoteBackup.RequiredBackup != "" {
		if err = b.cleanPartialRequiredBackup(ctx, disks, remoteBackup.BackupName); err != nil {
			return errors.Wrap(err, "cleanPartialRequiredBackup")
		}
	}

	log.Info().Fields(map[string]interface{}{
		"backup":           backupName,
		"operation":        "download",
		"duration":         utils.HumanizeDuration(time.Since(startDownload)),
		"download_size":    utils.FormatBytes(dataSize + metadataSize + rbacSize + configSize + namedCollectionsSize),
		"object_disk_size": utils.FormatBytes(backupMetadata.ObjectDiskSize),
		"version":          backupVersion,
	}).Msg("done")
	if skipped := b.skippedMissingParts.Load(); skipped > 0 {
		log.Error().Msgf("%d data parts were missing on remote storage and skipped because allow_missing_files_on_download=true, local backup %s is partial", skipped, backupName)
	}

	return nil
}

// downloadBackupRelatedData downloads rbac, configs and named collections directories, each one when explicitly
// requested or when none of the *Only flags is set, returns their sizes
func (b *Backuper) downloadBackupRelatedData(ctx context.Context, remoteBackup storage.Backup, rbacOnly, configsOnly, namedCollectionsOnly bool) (rbacSize, configSize, namedCollectionsSize uint64, err error) {
	if rbacOnly || rbacOnly == configsOnly == namedCollectionsOnly == false {
		rbacSize, err = b.downloadRBACData(ctx, remoteBackup)
		if err != nil {
			return 0, 0, 0, errors.Wrap(err, "download RBAC error")
		}
	}

	if configsOnly || rbacOnly == configsOnly == namedCollectionsOnly == false {
		configSize, err = b.downloadConfigData(ctx, remoteBackup)
		if err != nil {
			return 0, 0, 0, errors.Wrap(err, "download CONFIGS error")
		}
	}

	if namedCollectionsOnly || rbacOnly == configsOnly == namedCollectionsOnly == false {
		namedCollectionsSize, err = b.downloadNamedCollectionsData(ctx, remoteBackup)
		if err != nil {
			return 0, 0, 0, errors.Wrap(err, "download NAMED COLLECTIONS error")
		}
	}
	return rbacSize, configSize, namedCollectionsSize, nil
}

// saveLocalBackupMetadata writes local backup-level metadata.json derived from remote backup metadata
// with the downloaded tables list and local sizes, returns the saved metadata
func (b *Backuper) saveLocalBackupMetadata(backupName string, backupMetadata metadata.BackupMetadata, tables []metadata.TableTitle, dataSize, metadataSize, rbacSize, configSize, namedCollectionsSize uint64, backupVersion string) (metadata.BackupMetadata, error) {
	backupMetadata.Tables = tables
	backupMetadata.CompressedSize = 0
	backupMetadata.DataFormat = ""
	backupMetadata.DataSize = dataSize
	backupMetadata.MetadataSize = metadataSize
	backupMetadata.ConfigSize = configSize
	backupMetadata.RBACSize = rbacSize
	backupMetadata.NamedCollectionsSize = namedCollectionsSize
	backupMetadata.ClickhouseBackupVersion = backupVersion
	backupMetafileLocalPath := path.Join(b.DefaultDataPath, "backup", backupName, "metadata.json")
	if b.isEmbedded && b.cfg.ClickHouse.EmbeddedBackupDisk != "" {
		backupMetafileLocalPath = path.Join(b.EmbeddedBackupDataPath, backupName, "metadata.json")
	}
	if err := backupMetadata.Save(backupMetafileLocalPath); err != nil {
		return backupMetadata, errors.Wrap(err, "save backup metadata")
	}
	return backupMetadata, nil
}

func (b *Backuper) reBalanceTablesMetadataIfDiskNotExists(tableMetadataAfterDownload ListOfTables, disks []clickhouse.Disk, remoteBackup storage.Backup) error {
	var disksByStoragePolicyAndType map[string]map[string][]clickhouse.Disk
	assignedParts := map[string]int{}
	filterDisksByTypeAndStoragePolicies := func(disk string, diskTypeKey string, disks []clickhouse.Disk, remoteBackup storage.Backup, t metadata.TableMetadata) (string, []clickhouse.Disk, error) {
		_, ok := remoteBackup.DiskTypes[disk]
		if !ok {
			return "", nil, errors.Errorf("disk: %s not found in disk_types section %#v in %s/metadata.json", disk, remoteBackup.DiskTypes, remoteBackup.BackupName)
		}
		storagePolicy := b.ch.ExtractStoragePolicy(t.Query)
		if len(disksByStoragePolicyAndType) == 0 {
			disksByStoragePolicyAndType = b.splitDisksByTypeAndStoragePolicy(disks)
		}
		if _, isTypeExists := disksByStoragePolicyAndType[diskTypeKey]; !isTypeExists {
			return "", nil, errors.Errorf("disk: %s, diskType: %s not found in system.disks, check `SELECT * FROM system.disks` and `SELECT * FROM system.storage_policies` on the destination server", disk, diskTypeKey)
		}
		filteredDisks, isPolicyExists := disksByStoragePolicyAndType[diskTypeKey][storagePolicy]
		if !isPolicyExists || len(filteredDisks) == 0 {
			return "", nil, errors.Errorf("storagePolicy: %s with diskType: %s not found in system.disks, check `SELECT * FROM system.storage_policies` and `SELECT * FROM system.disks` on the destination server", storagePolicy, diskTypeKey)
		}
		return storagePolicy, filteredDisks, nil
	}

	updateDiskFreeSize := func(downloadDisk, diskTypeKey, storagePolicy string, newFreeSpace uint64) {
		for dIdx := range disksByStoragePolicyAndType[diskTypeKey][storagePolicy] {
			if disksByStoragePolicyAndType[diskTypeKey][storagePolicy][dIdx].Name == downloadDisk {
				disksByStoragePolicyAndType[diskTypeKey][storagePolicy][dIdx].FreeSpace = newFreeSpace
			}
		}
	}

	for i, t := range tableMetadataAfterDownload {
		if t == nil || t.TotalBytes == 0 {
			continue
		}
		// a `SETTINGS disk = disk(...)` disk is registered by clickhouse-server together with the table during
		// schema restore, it can't exist locally yet and it can't be replaced by another disk, so parts are
		// downloaded to the path recorded in the backup, https://github.com/Altinity/clickhouse-backup/issues/943
		if clickhouse.HasCustomDisk(t.Query) {
			log.Debug().Msgf("table `%s`.`%s` declares `disk = disk(...)`, skip re-balance", t.Database, t.Table)
			if err := b.registerCustomDiskPaths(t, disks, remoteBackup); err != nil {
				return err
			}
			continue
		}
		isRebalanced := false
		totalFiles := 0
		for disk := range t.Files {
			totalFiles += len(t.Files[disk])
		}
		totalParts := 0
		for disk := range t.Parts {
			totalParts += len(t.Parts[disk])
		}
		if totalFiles == 0 && totalParts == 0 {
			continue
		}
		partSize := t.TotalBytes / uint64(totalParts)
		//re-balance parts
		for disk := range t.Parts {
			// force_rebalance allows rebalancing even when the disk exists (e.g. "default"),
			// enabling distribution across JBOD disks under the same storage policy
			if _, diskExists := b.DiskToPathMap[disk]; (!diskExists || b.cfg.ClickHouse.ForceRebalance) && disk != b.cfg.ClickHouse.EmbeddedBackupDisk {
				diskType := remoteBackup.DiskTypes[disk]
				// encrypted parts are ciphertext, they can be placed only on an encrypted disk and vice versa
				diskTypeKey := rebalanceDiskTypeKey(diskType, remoteBackup.DiskEncrypted[disk])
				storagePolicy, filteredDisks, err := filterDisksByTypeAndStoragePolicies(disk, diskTypeKey, disks, remoteBackup, *t)
				if err != nil {
					return errors.Wrap(err, "filterDisksByTypeAndStoragePolicies")
				}
				rebalancedDisks := common.EmptyMap{}
				for j := range t.Parts[disk] {
					// When resuming, keep the RebalancedDisk from the previous run
					// to avoid mismatch between metadata and already-downloaded files
					if t.Parts[disk][j].RebalancedDisk != "" {
						existingDisk := t.Parts[disk][j].RebalancedDisk
						rebalancedDisks[existingDisk] = struct{}{}
						assignedParts[existingDisk]++
						isRebalanced = true
						// Rebuild RebalancedFiles map for already-rebalanced parts
						if t.Files != nil && len(t.Files[disk]) > 0 {
							for _, fileName := range t.Files[disk] {
								if strings.HasPrefix(fileName, disk+"_"+t.Parts[disk][j].Name+".") {
									if tableMetadataAfterDownload[i].RebalancedFiles == nil {
										tableMetadataAfterDownload[i].RebalancedFiles = map[string]string{}
									}
									tableMetadataAfterDownload[i].RebalancedFiles[fileName] = existingDisk
								}
							}
						}
						continue
					}
					isObjectDisk, downloadDisk, newFreeSpace, reBalanceErr := b.getDownloadDiskForNonExistsDisk(diskType, filteredDisks, partSize, assignedParts)
					if reBalanceErr != nil {
						return errors.Wrap(reBalanceErr, "getDownloadDiskForNonExistsDisk")
					}
					rebalancedDisks[downloadDisk] = struct{}{}
					tableMetadataAfterDownload[i].Parts[disk][j].RebalancedDisk = downloadDisk
					isRebalanced = true
					if !isObjectDisk {
						updateDiskFreeSize(downloadDisk, diskTypeKey, storagePolicy, newFreeSpace)
					}
					//re-balance file depend on part
					if len(t.Files) > 0 {
						// `required` parts were uploaded with the base backup, so in an incremental backup
						// a disk which carries only such parts legitimately has no `files` entry,
						// https://github.com/Altinity/clickhouse-backup/issues/1034
						if len(t.Files[disk]) == 0 && !t.Parts[disk][j].Required {
							return errors.Errorf("table: `%s`.`%s` part.Name: %s, part.RebalancedDisk: %s, non empty `files` can't find disk: %s", t.Database, t.Table, t.Parts[disk][j].Name, t.Parts[disk][j].RebalancedDisk, disk)
						}
						for _, fileName := range t.Files[disk] {
							if strings.HasPrefix(fileName, disk+"_"+t.Parts[disk][j].Name+".") {
								if tableMetadataAfterDownload[i].RebalancedFiles == nil {
									tableMetadataAfterDownload[i].RebalancedFiles = map[string]string{}
								}
								tableMetadataAfterDownload[i].RebalancedFiles[fileName] = downloadDisk
							}
						}
					}
				}
				rebalancedDisksStr := strings.TrimPrefix(
					strings.Replace(fmt.Sprintf("%v", rebalancedDisks), ":{}", "", -1), "map",
				)
				log.Warn().Msgf("table '%s.%s' require disk '%s' that not found in system.disks, you can add nonexistent disks to `disk_mapping` in `clickhouse` config section, data will download to %v", t.Database, t.Table, disk, rebalancedDisksStr)
			}
		}
		if isRebalanced {
			if _, saveErr := t.Save(t.LocalFile, false); saveErr != nil {
				return errors.Wrap(saveErr, "save rebalanced table metadata")
			}
		}
	}

	return nil
}

// readRequiredTableMetadata returns the table metadata of a required backup exactly as it is stored
// on remote storage, without any filter by partitions. A local copy under backup/<name>/metadata could be
// narrowed by an earlier `download --partitions`, by allow_missing_files_on_download or by disk rebalancing,
// so it describes what is present locally and can't be used to resolve which backup of the required sequence
// physically holds a part, see https://github.com/Altinity/clickhouse-backup/issues/1045
func (b *Backuper) readRequiredTableMetadata(ctx context.Context, backupName string, tableTitle metadata.TableTitle) (*metadata.TableMetadata, error) {
	var tm *metadata.TableMetadata
	metadataNotFound := false
	retry := retrier.New(retrier.ExponentialBackoff(b.cfg.General.RetriesOnFailure, common.AddRandomJitter(b.cfg.General.RetriesDuration, b.cfg.General.RetriesJitter)), b)
	err := retry.RunCtx(ctx, func(ctx context.Context) error {
		var readErr error
		tm, _, readErr = b.readRemoteTableMetadata(ctx, backupName, tableTitle)
		// a missing metadata file is permanent, don't burn the exponential backoff on it
		if readErr != nil && storage.IsNotFoundErr(readErr) {
			metadataNotFound = true
			return nil
		}
		return readErr
	})
	if metadataNotFound {
		remoteMetadataFile := path.Join(backupName, "metadata", common.TablePathEncode(tableTitle.Database), fmt.Sprintf("%s.json", common.TablePathEncode(tableTitle.Table)))
		return nil, errors.Errorf("remote metadata file %s not found on remote storage, backup is broken", remoteMetadataFile)
	}
	if err != nil {
		return nil, err
	}
	return tm, nil
}

// requiredMetadataCache memoizes the remote metadata of the required backups chain during one table operation,
// otherwise each inherited part re-reads the metadata of every backup of the chain, safe for concurrent use
type requiredMetadataCache struct {
	mu      sync.Mutex
	entries map[requiredMetadataKey]*requiredMetadataEntry
}

type requiredMetadataKey struct {
	backupName string
	tableTitle metadata.TableTitle
}

type requiredMetadataEntry struct {
	once   sync.Once
	backup *metadata.BackupMetadata
	table  *metadata.TableMetadata
	err    error
}

func newRequiredMetadataCache() *requiredMetadataCache {
	return &requiredMetadataCache{entries: map[requiredMetadataKey]*requiredMetadataEntry{}}
}

// readRequiredMetadataCached returns ReadBackupMetadataRemote and readRequiredTableMetadata results, each pair is read once per cache
func (b *Backuper) readRequiredMetadataCached(ctx context.Context, cache *requiredMetadataCache, backupName string, tableTitle metadata.TableTitle) (*metadata.BackupMetadata, *metadata.TableMetadata, error) {
	key := requiredMetadataKey{backupName: backupName, tableTitle: tableTitle}
	cache.mu.Lock()
	entry, exists := cache.entries[key]
	if !exists {
		entry = &requiredMetadataEntry{}
		cache.entries[key] = entry
	}
	cache.mu.Unlock()
	entry.once.Do(func() {
		if entry.backup, entry.err = b.ReadBackupMetadataRemote(ctx, backupName); entry.err != nil {
			entry.err = errors.Wrap(entry.err, "ReadBackupMetadataRemote")
			return
		}
		if entry.table, entry.err = b.readRequiredTableMetadata(ctx, entry.backup.BackupName, tableTitle); entry.err != nil {
			entry.err = errors.Wrap(entry.err, "readRequiredTableMetadata")
		}
	})
	return entry.backup, entry.table, entry.err
}

func (b *Backuper) downloadTableMetadata(ctx context.Context, backupName string, disks []clickhouse.Disk, tableTitle metadata.TableTitle, schemaOnly bool, partitions []string, resume bool, logger zerolog.Logger) (*metadata.TableMetadata, uint64, error) {
	start := time.Now()
	size := uint64(0)
	metadataFiles := map[string]string{}
	localBackupDir := path.Join(b.DefaultDataPath, "backup", backupName)
	partitionsIdMap := make(map[metadata.TableTitle]common.EmptyMap)
	if b.isEmbedded && b.cfg.ClickHouse.EmbeddedBackupDisk != "" {
		localBackupDir = path.Join(b.EmbeddedBackupDataPath, backupName)
		remoteSqlPrefix := path.Join(backupName, b.embeddedClusterPrefix, "metadata", common.TablePathEncode(tableTitle.Database), common.TablePathEncode(tableTitle.Table))
		metadataFiles[fmt.Sprintf("%s.sql", remoteSqlPrefix)] = path.Join(b.EmbeddedBackupDataPath, backupName, b.embeddedClusterPrefix, "metadata", common.TablePathEncode(tableTitle.Database), fmt.Sprintf("%s.sql", common.TablePathEncode(tableTitle.Table)))
	}
	// per table .json lives next to the .sql of this node for embedded ON CLUSTER backups, see issues/928
	metadataFiles[remoteTableMetadataJSON(backupName, b.embeddedClusterFilesPrefix, tableTitle.Database, tableTitle.Table)] = path.Join(localBackupDir, b.embeddedClusterFilesPrefix, "metadata", common.TablePathEncode(tableTitle.Database), fmt.Sprintf("%s.json", common.TablePathEncode(tableTitle.Table)))
	var tableMetadata metadata.TableMetadata
	for remoteMetadataFile, localMetadataFile := range metadataFiles {
		if resume {
			isProcessed, processedSize, resumeErr := b.resumableState.IsAlreadyProcessed(localMetadataFile)
			if resumeErr != nil {
				return nil, 0, errors.Wrap(resumeErr, "resumableState.IsAlreadyProcessed")
			}
			if isProcessed && strings.HasSuffix(localMetadataFile, ".json") {
				tmBody, err := os.ReadFile(localMetadataFile)
				if err != nil {
					return nil, 0, errors.Wrap(err, "ReadFile localMetadataFile")
				}
				if err = json.Unmarshal(tmBody, &tableMetadata); err != nil {
					return nil, 0, errors.Wrap(err, "Unmarshal tableMetadata")
				}
				partitionsIdMap, _, err = partition.ConvertPartitionsToIdsMapAndNamesList(ctx, b.ch, nil, ListOfTables{&tableMetadata}, partitions)
				if err != nil {
					return nil, 0, err
				}
				filterPartsAndFilesByPartitionsFilter(tableMetadata, partitionsIdMap[metadata.TableTitle{Database: tableMetadata.Database, Table: tableMetadata.Table}])
				tableMetadata.LocalFile = localMetadataFile
			}
			if isProcessed {
				size += uint64(processedSize)
				continue
			}
		}
		var tmBody []byte
		metadataNotFound := false
		retry := retrier.New(retrier.ExponentialBackoff(b.cfg.General.RetriesOnFailure, common.AddRandomJitter(b.cfg.General.RetriesDuration, b.cfg.General.RetriesJitter)), b)
		err := retry.RunCtx(ctx, func(ctx context.Context) error {
			tmReader, err := b.dst.GetFileReader(ctx, remoteMetadataFile)
			if err != nil {
				if storage.IsNotFoundErr(err) {
					metadataNotFound = true
					return nil
				}
				return errors.Wrapf(err, "can't GetFileReader(%s) error", remoteMetadataFile)
			}
			tmBody, err = io.ReadAll(tmReader)
			if err != nil {
				return errors.Wrapf(err, "can't io.ReadAll(%s) error", remoteMetadataFile)
			}
			err = tmReader.Close()
			if err != nil {
				return errors.Wrapf(err, "can't Close(%s) error", remoteMetadataFile)
			}
			return nil
		})
		// Missing metadata is permanent: a 404 will never become available, so we
		// detect it inside the retry closure and break out without burning the
		// exponential backoff. A missing table .json means the backup is broken,
		// so fail fast with a clear error. The optional .sql (incremental/embedded
		// metadata) may legitimately be absent, so it is still skipped.
		if metadataNotFound {
			if strings.HasSuffix(localMetadataFile, ".json") {
				return nil, 0, errors.Errorf("remote metadata file %s not found on remote storage, backup is broken", remoteMetadataFile)
			}
			logger.Warn().Str("remoteMetadataFile", remoteMetadataFile).Msg("metadata file not found on remote, skipping")
			continue
		}
		// sql file could be not present in incremental backup
		if err != nil && strings.HasSuffix(localMetadataFile, ".sql") {
			log.Warn().Str("localMetadataFile", localMetadataFile).Err(err).Send()
			continue
		}
		if err != nil {
			return nil, 0, err
		}

		if err = os.MkdirAll(path.Dir(localMetadataFile), 0755); err != nil {
			return nil, 0, errors.Wrap(err, "MkdirAll metadata dir")
		}
		var written int64
		if strings.HasSuffix(localMetadataFile, ".sql") {
			if err = os.WriteFile(localMetadataFile, tmBody, 0640); err != nil {
				return nil, 0, errors.Wrap(err, "WriteFile localMetadataFile")
			}
			if err = filesystemhelper.Chown(localMetadataFile, b.ch, disks, false); err != nil {
				return nil, 0, errors.Wrap(err, "Chown localMetadataFile")
			}
			written = int64(len(tmBody))
			size += uint64(len(tmBody))
		} else {
			if err = json.Unmarshal(tmBody, &tableMetadata); err != nil {
				return nil, 0, errors.Wrapf(err, "can't json.Unmarshal(%s) error", remoteMetadataFile)
			}
			if b.shouldSkipByTableEngine(tableMetadata) || b.shouldSkipByTableName(fmt.Sprintf("%s.%s", tableMetadata.Database, tableMetadata.Table)) {
				return nil, 0, nil
			}
			partitionsIdMap, _, err = partition.ConvertPartitionsToIdsMapAndNamesList(ctx, b.ch, nil, ListOfTables{&tableMetadata}, partitions)
			if err != nil {
				return nil, 0, err
			}
			filterPartsAndFilesByPartitionsFilter(tableMetadata, partitionsIdMap[metadata.TableTitle{Database: tableMetadata.Database, Table: tableMetadata.Table}])
			// save metadata
			jsonSize := uint64(0)
			jsonSize, err = tableMetadata.Save(localMetadataFile, schemaOnly)
			if err != nil {
				return nil, 0, errors.Wrap(err, "save tableMetadata")
			}
			written = int64(jsonSize)
			size += jsonSize
			tableMetadata.LocalFile = localMetadataFile
		}
		if resume {
			if err = b.resumableState.AppendToState(localMetadataFile, written); err != nil {
				return nil, 0, errors.Wrap(err, "resumableState.AppendToState")
			}
		}
	}
	logger.Info().Fields(map[string]string{
		"operation": "download_metadata",
		"backup":    backupName,
		"duration":  utils.HumanizeDuration(time.Since(start)),
		"size":      utils.FormatBytes(size),
	}).Msg("done")
	return &tableMetadata, size, nil
}

// downloadMissedInnerTablesMetadata - download, missed .inner. tables if materialized view query not contains `TO db.table` clause, https://github.com/Altinity/clickhouse-backup/issues/765
// @todo think about parallel download if sequentially will slow
func (b *Backuper) downloadMissedInnerTablesMetadata(ctx context.Context, backupName string, metadataSize uint64, tablesForDownload []metadata.TableTitle, tableMetadataAfterDownload ListOfTables, disks []clickhouse.Disk, schemaOnly bool, partitions []string) (ListOfTables, []metadata.TableTitle, uint64, error) {
	if b.isEmbedded {
		return tableMetadataAfterDownload, tablesForDownload, metadataSize, nil
	}
	for _, t := range tableMetadataAfterDownload {
		if t == nil {
			continue
		}
		if strings.HasPrefix(t.Query, "ATTACH MATERIALIZED") || strings.HasPrefix(t.Query, "CREATE MATERIALIZED") {
			if strings.Contains(t.Query, " TO ") && !strings.Contains(t.Query, " TO INNER UUID") {
				continue
			}
			var innerTableName string
			if matches := uuidRE.FindStringSubmatch(t.Query); len(matches) > 0 {
				innerTableName = fmt.Sprintf(".inner_id.%s", matches[1])
			} else {
				innerTableName = fmt.Sprintf(".inner.%s", t.Table)
			}
			innerTableExists := false
			for _, existsTable := range tablesForDownload {
				if existsTable.Table == innerTableName && existsTable.Database == t.Database {
					innerTableExists = true
					break
				}
			}
			if !innerTableExists {
				innerTableTitle := metadata.TableTitle{Database: t.Database, Table: innerTableName}
				metadataLogger := log.With().Str("missed_inner_metadata", fmt.Sprintf("%s.%s", innerTableTitle.Database, innerTableTitle.Table)).Logger()
				innerTableMetadata, size, err := b.downloadTableMetadata(ctx, backupName, disks, innerTableTitle, schemaOnly, partitions, b.resume, metadataLogger)
				if err != nil {
					return tableMetadataAfterDownload, tablesForDownload, metadataSize, errors.Wrap(err, "downloadTableMetadata for inner table")
				}
				metadataSize += size
				tablesForDownload = append(tablesForDownload, innerTableTitle)
				tableMetadataAfterDownload = append(tableMetadataAfterDownload, innerTableMetadata)
			}
		}
	}
	return tableMetadataAfterDownload, tablesForDownload, metadataSize, nil
}

func (b *Backuper) downloadRBACData(ctx context.Context, remoteBackup storage.Backup) (uint64, error) {
	return b.downloadBackupRelatedDir(ctx, remoteBackup, "access")
}

func (b *Backuper) downloadConfigData(ctx context.Context, remoteBackup storage.Backup) (uint64, error) {
	return b.downloadBackupRelatedDir(ctx, remoteBackup, "configs")
}

func (b *Backuper) downloadNamedCollectionsData(ctx context.Context, remoteBackup storage.Backup) (uint64, error) {
	return b.downloadBackupRelatedDir(ctx, remoteBackup, "named_collections")
}

func (b *Backuper) downloadBackupRelatedDir(ctx context.Context, remoteBackup storage.Backup, prefix string) (uint64, error) {
	localDir := path.Join(b.DefaultDataPath, "backup", remoteBackup.BackupName, prefix)

	if remoteBackup.DataFormat != DirectoryFormat {
		prefix = fmt.Sprintf("%s.%s", prefix, config.ArchiveExtensions[remoteBackup.DataFormat])
	}
	remoteSource := path.Join(remoteBackup.BackupName, prefix)

	if b.resume {
		isProcessed, processedSize, resumeErr := b.resumableState.IsAlreadyProcessed(remoteSource)
		if resumeErr != nil {
			return 0, errors.Wrap(resumeErr, "resumableState.IsAlreadyProcessed")
		}
		if isProcessed {
			return uint64(processedSize), nil
		}
	}
	var downloadErr error
	downloadedBytes := int64(0)
	if remoteBackup.DataFormat == DirectoryFormat {
		if downloadedBytes, downloadErr = b.dst.DownloadPath(ctx, remoteSource, localDir, b.cfg.General.RetriesOnFailure, b.cfg.General.RetriesDuration, b.cfg.General.RetriesJitter, b, b.cfg.General.DownloadMaxBytesPerSecond); downloadErr != nil {
			//SFTP can't walk on non exists paths and return error
			if !strings.Contains(downloadErr.Error(), "not exist") {
				return 0, errors.Wrap(downloadErr, "DownloadPath")
			}
		}
		if _, err := os.Stat(localDir); err != nil && os.IsNotExist(err) {
			return 0, nil
		}
		if b.resume {
			if err := b.resumableState.AppendToState(remoteSource, downloadedBytes); err != nil {
				return 0, errors.Wrap(err, "resumableState.AppendToState")
			}
		}
		log.Debug().Str("remoteSource", remoteSource).Str("operation", "downloadBackupRelatedDir").Msg("done")
		return uint64(downloadedBytes), nil
	}
	remoteFileInfo, err := b.dst.StatFile(ctx, remoteSource)
	if err != nil {
		log.Debug().Msgf("%s not exists on remote storage, skip download", remoteSource)
		return 0, nil
	}
	retry := retrier.New(retrier.ExponentialBackoff(b.cfg.General.RetriesOnFailure, common.AddRandomJitter(b.cfg.General.RetriesDuration, b.cfg.General.RetriesJitter)), b)
	err = retry.RunCtx(ctx, func(ctx context.Context) error {
		downloadedBytes, downloadErr = b.dst.DownloadCompressedStream(ctx, remoteSource, localDir, b.cfg.General.DownloadMaxBytesPerSecond)
		return downloadErr
	})
	if err != nil {
		return 0, errors.Wrap(err, "DownloadCompressedStream")
	}
	if b.resume {
		if err := b.resumableState.AppendToState(remoteSource, remoteFileInfo.Size()); err != nil {
			return 0, errors.Wrap(err, "resumableState.AppendToState")
		}
	}
	log.Debug().Str("remoteSource", remoteSource).Str("operation", "downloadBackupRelatedDir").Msg("done")
	return uint64(remoteFileInfo.Size()), nil
}

// missingParts collects data parts whose files are missing on remote storage and were skipped
// because of allow_missing_files_on_download, so they can be dropped from the local table metadata
// after all download goroutines finish, see https://github.com/Altinity/clickhouse-backup/issues/1456
type missingParts struct {
	mu    sync.Mutex
	parts map[string]map[string]bool // disk -> part names
	files map[string]map[string]bool // disk -> archive file names
}

func (m *missingParts) addPart(disk, partName string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.parts == nil {
		m.parts = map[string]map[string]bool{}
	}
	if m.parts[disk] == nil {
		m.parts[disk] = map[string]bool{}
	}
	m.parts[disk][partName] = true
}

// addFile records an archive from table.Files, which is keyed by the original disk even when the part is rebalanced
func (m *missingParts) addFile(disk, archiveFile string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.files == nil {
		m.files = map[string]map[string]bool{}
	}
	if m.files[disk] == nil {
		m.files[disk] = map[string]bool{}
	}
	m.files[disk][archiveFile] = true
}

// apply removes the collected parts and archive files from table, returns true when table changed
func (m *missingParts) apply(table *metadata.TableMetadata) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	changed := false
	for disk, names := range m.parts {
		kept := make([]metadata.Part, 0, len(table.Parts[disk]))
		for _, part := range table.Parts[disk] {
			if !names[part.Name] {
				kept = append(kept, part)
			}
		}
		if len(kept) != len(table.Parts[disk]) {
			table.Parts[disk] = kept
			changed = true
		}
	}
	for disk, names := range m.files {
		kept := make([]string, 0, len(table.Files[disk]))
		for _, f := range table.Files[disk] {
			if !names[f] {
				kept = append(kept, f)
			}
		}
		if len(kept) != len(table.Files[disk]) {
			table.Files[disk] = kept
			changed = true
		}
	}
	return changed
}

// skipMissingPart logs and records a part whose data is missing on remote storage when allow_missing_files_on_download is set,
// returns false when the error must be propagated instead
func (b *Backuper) skipMissingPart(err error, missing *missingParts, table metadata.TableMetadata, disk, partName, remoteFile string) bool {
	if !b.cfg.General.AllowMissingFilesOnDownload || !storage.IsNotFoundErr(err) {
		return false
	}
	log.Error().Err(err).Msgf("%s.%s part %s on disk %s is missing on remote storage (%s), skip it because allow_missing_files_on_download=true, backup will be partial", table.Database, table.Table, partName, disk, remoteFile)
	missing.addPart(disk, partName)
	b.skippedMissingParts.Add(1)
	return true
}

func (b *Backuper) downloadTableData(ctx context.Context, remoteBackup metadata.BackupMetadata, table metadata.TableMetadata, disks []clickhouse.Disk, hardlinkExistsFiles bool, manifest *storage.ManifestReader) (uint64, error) {
	dbAndTableDir := path.Join(common.TablePathEncode(table.Database), common.TablePathEncode(table.Table))
	dataGroup, dataCtx := errgroup.WithContext(ctx)
	dataGroup.SetLimit(b.downloadPartGroupLimit())
	downloadedSize := uint64(0)
	var isRebalancedAfterHardLinks atomic.Bool
	missing := &missingParts{}

	// one system.parts read per table replaces one per part, built before the part goroutines start
	// and read-only afterwards, https://github.com/Altinity/clickhouse-backup/issues/1457
	var livePartsByHash map[string][]livePartRow
	if hardlinkExistsFiles {
		var hashErr error
		if livePartsByHash, hashErr = b.fetchLivePartsByHash(ctx, table); hashErr != nil {
			log.Warn().Err(hashErr).Msgf("can't snapshot system.parts by hash_of_all_files for %s.%s, will read system.parts per part", table.Database, table.Table)
			livePartsByHash = nil
		}
	}

	if remoteBackup.DataFormat != DirectoryFormat {
		capacity := 0
		downloadOffset := make(map[string]int)
		for disk := range table.Files {
			capacity += len(table.Files[disk])
			downloadOffset[disk] = 0
		}
		log.Debug().Msgf("start %s.%s with concurrency=%d len(table.Files[...])=%d", table.Database, table.Table, b.cfg.General.DownloadConcurrency, capacity)
		for common.SumMapValuesInt(downloadOffset) < capacity {
			for disk := range table.Files {
				if downloadOffset[disk] >= len(table.Files[disk]) {
					continue
				}
				archiveFile := table.Files[disk][downloadOffset[disk]]
				capturedDisk := disk
				isRebalanced := false
				if capturedDisk, isRebalanced = table.RebalancedFiles[archiveFile]; !isRebalanced {
					capturedDisk = disk
				}
				capturedParts := table.Parts[capturedDisk]
				tableLocalDir := b.getLocalBackupDataPathForTable(remoteBackup.BackupName, capturedDisk, dbAndTableDir)
				downloadOffset[disk] += 1
				tableRemoteFile := path.Join(remoteBackup.BackupName, b.embeddedClusterFilesPrefix, "shadow", common.TablePathEncode(table.Database), common.TablePathEncode(table.Table), archiveFile)
				dataGroup.Go(func() error {
					release, slotErr := acquireTransferSlot(dataCtx, b.downloadTransferSem)
					if slotErr != nil {
						return slotErr
					}
					defer release()
					log.Debug().Msgf("start download %s", tableRemoteFile)
					if b.resume {
						isProcessed, downloadedFileSize, resumeErr := b.resumableState.IsAlreadyProcessed(tableRemoteFile)
						if resumeErr != nil {
							return errors.Wrap(resumeErr, "resumableState.IsAlreadyProcessed")
						}
						if isProcessed {
							atomic.AddUint64(&downloadedSize, uint64(downloadedFileSize))
							return nil
						}
					}
					if hardlinkExistsFiles {
						ext := "." + config.ArchiveExtensions[remoteBackup.DataFormat]
						// Archive files are named with the original disk prefix (e.g. "default_part1.tar.gz"),
						// not the rebalanced disk name, so use `disk` for the trim
						partName := strings.TrimPrefix(strings.TrimSuffix(archiveFile, ext), disk+"_")
						var foundPart *metadata.Part
						var idx int
						for i, part := range capturedParts {
							if part.Name == partName {
								foundPart = &part
								idx = i
								break
							}
						}
						if foundPart != nil {
							found, size, err := b.hardlinkIfLocalPartExistsAndChecksumEqual(remoteBackup.BackupName, table, foundPart, disks, capturedDisk, dbAndTableDir, livePartsByHash)
							if err != nil {
								return errors.Wrap(err, "hardlinkIfLocalPartExistsAndChecksumEqual")
							}
							if found {
								if foundPart.RebalancedDisk != "" && foundPart.RebalancedDisk != capturedDisk {
									table.Parts[capturedDisk][idx] = *foundPart
									isRebalancedAfterHardLinks.Store(true)
								}
								atomic.AddUint64(&downloadedSize, uint64(size))
								if b.resume {
									if err := b.resumableState.AppendToState(tableRemoteFile, size); err != nil {
										return errors.Wrap(err, "resumableState.AppendToState")
									}
								}
								return nil
							}

						}
						if foundPart == nil {
							// continue here can be dangerous, we just not download this part
							log.Warn().Msgf("part %s not found in metadata for archive %s on disk %s, this part will be downloaded", partName, archiveFile, disk)
						}
					}
					retry := retrier.New(retrier.ExponentialBackoff(b.cfg.General.RetriesOnFailure, common.AddRandomJitter(b.cfg.General.RetriesDuration, b.cfg.General.RetriesJitter)), b)
					var downloadedBytes int64
					var downloadErr error
					err := retry.RunCtx(dataCtx, func(dataCtx context.Context) error {
						downloadedBytes, downloadErr = b.dst.DownloadCompressedStream(dataCtx, tableRemoteFile, tableLocalDir, b.cfg.General.DownloadMaxBytesPerSecond)
						return errWithContext(dataCtx, downloadErr)
					})
					if err != nil {
						if b.cfg.General.AllowMissingFilesOnDownload && storage.IsNotFoundErr(err) {
							// with upload_by_part=true each archive holds exactly one part named <disk>_<part>.<ext>,
							// otherwise the archive is a size-based bundle of many parts and can't be skipped one by one
							partName := strings.TrimPrefix(strings.TrimSuffix(archiveFile, "."+config.ArchiveExtensions[remoteBackup.DataFormat]), disk+"_")
							for _, part := range capturedParts {
								if part.Name == partName && b.skipMissingPart(err, missing, table, capturedDisk, partName, tableRemoteFile) {
									missing.addFile(disk, archiveFile)
									return nil
								}
							}
							return errors.Wrapf(err, "%s is missing on remote storage and contains several parts (upload_by_part=false), can't skip it even with allow_missing_files_on_download=true", tableRemoteFile)
						}
						return errors.Wrap(err, "DownloadCompressedStream")
					}
					atomic.AddUint64(&downloadedSize, uint64(downloadedBytes))
					if b.resume {
						if err := b.resumableState.AppendToState(tableRemoteFile, downloadedBytes); err != nil {
							return errors.Wrap(err, "resumableState.AppendToState")
						}
					}
					log.Debug().Msgf("finish download %s", tableRemoteFile)
					return nil
				})
			}
		}
	} else {
		capacity := 0
		for disk := range table.Parts {
			capacity += len(table.Parts[disk])
		}
		log.Debug().Msgf("start %s.%s with concurrency=%d len(table.Parts[...])=%d", table.Database, table.Table, b.cfg.General.DownloadConcurrency, capacity)

		for disk, parts := range table.Parts {
			// plain/plain_rewritable disk parts have no files under backup shadow,
			// their data objects live in object_disk_path and are copied during restore
			if remoteBackup.IsPlainDisk(disk) {
				continue
			}
			tableRemotePath := path.Join(remoteBackup.BackupName, b.embeddedClusterFilesPrefix, "shadow", dbAndTableDir, disk)
			diskPath, diskExists := b.DiskToPathMap[disk]
			tableLocalPath := path.Join(diskPath, "backup", remoteBackup.BackupName, "shadow", dbAndTableDir, disk)
			if b.isEmbedded {
				tableLocalPath = path.Join(diskPath, remoteBackup.BackupName, b.embeddedClusterPrefix, "data", dbAndTableDir)
			}
			for i, part := range parts {
				if part.Required {
					continue
				}
				// When RebalancedDisk is set, always use it to determine the local path,
				// even if the original disk exists — this ensures data lands on the
				// rebalanced target disk instead of the original one
				if part.RebalancedDisk != "" {
					diskPath, diskExists = b.DiskToPathMap[part.RebalancedDisk]
					if !diskExists {
						return 0, errors.Errorf("downloadTableData: table: `%s`.`%s`, disk: %s, part.Name: %s, part.RebalancedDisk: %s not rebalanced", table.Table, table.Database, disk, part.Name, part.RebalancedDisk)
					}
					tableLocalPath = path.Join(diskPath, "backup", remoteBackup.BackupName, "shadow", dbAndTableDir, part.RebalancedDisk)
					if b.isEmbedded {
						tableLocalPath = path.Join(diskPath, remoteBackup.BackupName, b.embeddedClusterPrefix, "data", dbAndTableDir)
					}
				} else if !diskExists {
					return 0, errors.Errorf("downloadTableData: table: `%s`.`%s`, disk: %s, part.Name: %s not found and not rebalanced", table.Table, table.Database, disk, part.Name)
				}
				partRemotePath := path.Join(tableRemotePath, part.Name)
				partLocalPath := path.Join(tableLocalPath, part.Name)
				capturedPart := part
				capturedDisk := disk
				idx := i
				dataGroup.Go(func() error {
					release, slotErr := acquireTransferSlot(dataCtx, b.downloadTransferSem)
					if slotErr != nil {
						return slotErr
					}
					defer release()
					log.Debug().Msgf("start %s -> %s", partRemotePath, partLocalPath)
					if b.resume {
						isProcesses, pathSize, resumeErr := b.resumableState.IsAlreadyProcessed(partRemotePath)
						if resumeErr != nil {
							return errors.Wrap(resumeErr, "resumableState.IsAlreadyProcessed")
						}
						atomic.AddUint64(&downloadedSize, uint64(pathSize))
						if isProcesses {
							return nil
						}
					}
					if hardlinkExistsFiles {
						found, size, err := b.hardlinkIfLocalPartExistsAndChecksumEqual(remoteBackup.BackupName, table, &capturedPart, disks, capturedDisk, dbAndTableDir, livePartsByHash)
						if err != nil {
							return errors.Wrap(err, "hardlinkIfLocalPartExistsAndChecksumEqual")
						}
						if found {
							if capturedPart.RebalancedDisk != "" && capturedPart.RebalancedDisk != capturedDisk {
								table.Parts[capturedDisk][idx] = capturedPart
								isRebalancedAfterHardLinks.Store(true)
							}
							atomic.AddUint64(&downloadedSize, uint64(size))
							if b.resume {
								if err := b.resumableState.AppendToState(partRemotePath, size); err != nil {
									return errors.Wrap(err, "resumableState.AppendToState")
								}
							}
							return nil
						}
					}

					// Try manifest-based download to avoid Walk (ListObjectsV2)
					if manifest != nil {
						manifestPrefix := path.Join("shadow", dbAndTableDir, capturedDisk, capturedPart.Name)
						manifestFiles, manifestErr := manifest.FilesUnderPrefix(manifestPrefix)
						if manifestErr != nil {
							log.Warn().Err(manifestErr).Msgf("manifest lookup failed for %s, will fall back to Walk", manifestPrefix)
						}
						if len(manifestFiles) > 0 {
							pathSize, downloadErr := b.dst.DownloadPathWithManifest(dataCtx, partRemotePath, partLocalPath, manifestFiles, b.cfg.General.RetriesOnFailure, b.cfg.General.RetriesDuration, b.cfg.General.RetriesJitter, b, b.cfg.General.DownloadMaxBytesPerSecond)
							if downloadErr != nil {
								if b.skipMissingPart(downloadErr, missing, table, capturedDisk, capturedPart.Name, partRemotePath) {
									return os.RemoveAll(partLocalPath)
								}
								return errors.WithMessage(downloadErr, "DownloadPathWithManifest")
							}
							atomic.AddUint64(&downloadedSize, uint64(pathSize))
							if b.resume {
								if err := b.resumableState.AppendToState(partRemotePath, pathSize); err != nil {
									return errors.Wrap(err, "resumableState.AppendToState")
								}
							}
							log.Debug().Msgf("finish %s -> %s (manifest, %d files)", partRemotePath, partLocalPath, len(manifestFiles))
							return nil
						}
					}
					// Fall back to Walk (ListObjectsV2) when no manifest is available
					pathSize, downloadErr := b.dst.DownloadPath(dataCtx, partRemotePath, partLocalPath, b.cfg.General.RetriesOnFailure, b.cfg.General.RetriesDuration, b.cfg.General.RetriesJitter, b, b.cfg.General.DownloadMaxBytesPerSecond)
					if downloadErr != nil {
						if b.skipMissingPart(downloadErr, missing, table, capturedDisk, capturedPart.Name, partRemotePath) {
							return os.RemoveAll(partLocalPath)
						}
						return errors.Wrap(downloadErr, "DownloadPath")
					}
					atomic.AddUint64(&downloadedSize, uint64(pathSize))
					if b.resume {
						if err := b.resumableState.AppendToState(partRemotePath, pathSize); err != nil {
							return errors.Wrap(err, "resumableState.AppendToState")
						}
					}
					log.Debug().Msgf("finish %s -> %s", partRemotePath, partLocalPath)
					return nil
				})
			}
		}
	}
	if err := dataGroup.Wait(); err != nil {
		return 0, errors.Wrap(err, "one of downloadTableData go-routine return error")
	}
	if missing.apply(&table) || isRebalancedAfterHardLinks.Load() {
		if _, saveErr := table.Save(table.LocalFile, false); saveErr != nil {
			return 0, errors.Wrap(saveErr, "save rebalanced table after hardlinks")
		}
	}
	if !b.isEmbedded && remoteBackup.RequiredBackup != "" {
		diffBytes, err := b.downloadDiffParts(ctx, remoteBackup, table, dbAndTableDir, disks, hardlinkExistsFiles, livePartsByHash)
		if err != nil {
			return 0, errors.Wrap(err, "downloadDiffParts")
		}
		downloadedSize += uint64(diffBytes)
	}

	return downloadedSize, nil
}

func (b *Backuper) hardlinkIfLocalPartExistsAndChecksumEqual(backupName string, table metadata.TableMetadata, part *metadata.Part, disks []clickhouse.Disk, diskName, dbAndTableDir string, livePartsByHash map[string][]livePartRow) (bool, int64, error) {
	diskType := ""
	for _, d := range disks {
		if d.Name == diskName {
			diskType = d.Type

			break
		}
	}
	if diskType == "" {
		return false, 0, errors.Errorf("can't find %s in disks=%v", diskName, disks)
	}
	if _, ok := table.HashOfAllFiles[part.Name]; ok {
		found, size, err := b.hardlinkByHashOfAllFiles(context.Background(), backupName, table, part, disks, diskName, dbAndTableDir, livePartsByHash)
		if err != nil {
			log.Warn().Err(err).Msgf("hardlinkByHashOfAllFiles failed for %s.%s/%s, falling back to CRC64", table.Database, table.Table, part.Name)
		} else if found {
			return true, size, nil
		}
	}
	existingPartPath, localDisk, err := b.findLocalPartWithSameChecksum(table, part, disks, diskType, dbAndTableDir)
	if err != nil || existingPartPath == "" || localDisk == nil {
		return false, 0, err
	}
	partLocalPath := path.Join(b.getLocalBackupDataPathForTable(backupName, localDisk.Name, dbAndTableDir), part.Name)
	log.Info().Msgf("Found existing part %s with matching checksum, creating hardlinks to %s", existingPartPath, partLocalPath)
	if err := b.makePartHardlinks(existingPartPath, partLocalPath); err != nil {
		return false, 0, errors.Wrapf(err, "failed to create hardlinks for %s", existingPartPath)
	}
	if diskName != localDisk.Name {
		part.RebalancedDisk = localDisk.Name
	}
	var partSize int64
	walkErr := filepath.Walk(existingPartPath, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return errors.Wrap(err, "walk existingPartPath")
		}
		if !info.IsDir() {
			partSize += info.Size()
		}
		return nil
	})
	if walkErr != nil {
		return false, 0, errors.Wrapf(walkErr, "failed to calculate size of %s", existingPartPath)
	}
	return true, partSize, nil
}

// findLocalPartWithSameChecksum searches local disks with the same diskType for an existing part
// directory whose CRC64 of checksums.txt matches table metadata, without creating hardlinks or
// mutating part, so it is reusable as a read-only probe for the free space check,
// https://github.com/Altinity/clickhouse-backup/issues/1268
func (b *Backuper) findLocalPartWithSameChecksum(table metadata.TableMetadata, part *metadata.Part, disks []clickhouse.Disk, diskType, dbAndTableDir string) (string, *clickhouse.Disk, error) {
	if _, exists := table.Checksums[part.Name]; !exists {
		return "", nil, nil
	}
	for dIdx := range disks {
		localDisk := &disks[dIdx]
		if localDisk.Type != diskType {
			continue
		}
		if localDisk.IsBackup {
			continue
		}
		var existingPartPaths []string
		p1 := path.Join(localDisk.Path, "data", dbAndTableDir, part.Name)
		if _, err := os.Stat(p1); err == nil {
			existingPartPaths = append(existingPartPaths, p1)
		}
		if len(existingPartPaths) == 0 && table.UUID != "" {
			p2 := path.Join(localDisk.Path, "store", table.UUID[:3], table.UUID, part.Name)
			if _, err := os.Stat(p2); err == nil {
				existingPartPaths = append(existingPartPaths, p2)
			}
		}
		// https://github.com/Altinity/clickhouse-backup/issues/1244
		if len(existingPartPaths) == 0 {
			// a complete index knows every shadow part of every local backup, so a miss is a real miss
			// and the glob can be skipped entirely, https://github.com/Altinity/clickhouse-backup/issues/1457
			if b.localPartIndex != nil && b.localPartIndex.complete {
				existingPartPaths = b.localPartIndex.lookup(table.Database, table.Table, localDisk.Name, part.Name)
			} else {
				globDir, globErr := filepath.Glob(path.Join(localDisk.Path, "backup", "*", "shadow", dbAndTableDir, localDisk.Name, part.Name))
				if globErr != nil {
					return "", nil, errors.Wrap(globErr, "filepath.Glob")
				}
				existingPartPaths = append(existingPartPaths, globDir...)
			}
		}

		for i, existingPartPath := range existingPartPaths {
			checksum, err := common.CalculateChecksum(existingPartPath, "checksums.txt")
			if err != nil {
				log.Warn().Msgf("calculating checksum for %s failed: %v", existingPartPath, err)
				if i < len(existingPartPaths)-1 {
					continue
				}
				return "", nil, nil
			}
			if checksum == table.Checksums[part.Name] {
				return existingPartPath, localDisk, nil
			}
			log.Warn().Msgf("Found existing part %s but checksums do not match. Expected %d, got %d. Will download.", existingPartPath, table.Checksums[part.Name], checksum)
		}
	}
	return "", nil, nil
}

// downloadSizeEstimate is the outcome of walking filtered table metadata and counting only the parts
// which really would be downloaded, see computeDownloadSizeEstimate
type downloadSizeEstimate struct {
	// RequiredSize - bytes which would be allocated on local disks, including ObjectDiskSize
	RequiredSize uint64
	// ObjectDiskSize - subset of RequiredSize which belongs to parts stored on object storage disks
	ObjectDiskSize uint64
	// PartsCount - parts which would be downloaded, including parts with unknown size
	PartsCount int
	// UnknownSizeParts - parts without `size` in metadata (backup created by older clickhouse-backup)
	UnknownSizeParts int
	// LocalSizeByDisk - bytes which would land on each local disk, keyed by local disk name, parts of a
	// disk absent in system.disks are attributed to the local disk with the most free space the same way
	// getDownloadDiskForNonExistsDisk picks it, object storage parts are not counted, see issues/1458
	LocalSizeByDisk map[string]uint64
}

// computeDownloadSizeEstimate walks already filtered table metadata (so --tables and --partitions are
// respected) and sums per-part `size` fields of the parts which really would be downloaded. Parts which
// can be hardlinked from existing local parts (matched by hash_of_all_files via system.parts or by CRC64
// of checksums.txt) are skipped when hardlinkExistsFiles is true, parts already present in the local
// required backup are skipped as well, and sizes of `required` parts are resolved read-only up the diff
// chain, https://github.com/Altinity/clickhouse-backup/issues/1268
func (b *Backuper) computeDownloadSizeEstimate(ctx context.Context, remoteBackup storage.Backup, tables ListOfTables, disks []clickhouse.Disk, hardlinkExistsFiles bool) downloadSizeEstimate {
	estimate := downloadSizeEstimate{LocalSizeByDisk: make(map[string]uint64)}
	requiredSize := uint64(0)
	unknownSizeParts := 0
	diskTypeByName := make(map[string]string, len(disks))
	leastUsedLocalDisk := ""
	leastUsedLocalDiskFree := uint64(0)
	for _, d := range disks {
		diskTypeByName[d.Name] = d.Type
		if d.Type == "local" && !d.IsBackup && (leastUsedLocalDisk == "" || d.FreeSpace > leastUsedLocalDiskFree) {
			leastUsedLocalDisk = d.Name
			leastUsedLocalDiskFree = d.FreeSpace
		}
	}
	var hardlinkableByHash map[metadata.TableTitle]common.EmptyMap
	if hardlinkExistsFiles {
		var hashErr error
		hardlinkableByHash, hashErr = b.findHardlinkablePartsByHash(ctx, tables, disks)
		if hashErr != nil {
			log.Warn().Err(hashErr).Msg("can't lookup hash_of_all_files in system.parts, free space check will not count parts hardlinkable by hash")
		}
	}
	// required parts have size=0 in the current backup metadata, their size lives in the backup
	// of the required chain where the part is not required, resolve it the same way as
	// downloadDiffParts does, the required table metadata is read from remote storage and kept
	// in requiredTableMetadataCache only for the duration of this estimate
	requiredBackupMetadataCache := make(map[string]*metadata.BackupMetadata)
	requiredTableMetadataCache := make(map[string]*metadata.TableMetadata)
	resolveRequiredPartSize := func(requiredBackupName string, title metadata.TableTitle, partName string) (uint64, bool) {
		for requiredBackupName != "" {
			requiredBackupMetadata, exists := requiredBackupMetadataCache[requiredBackupName]
			if !exists {
				m, err := b.ReadBackupMetadataRemote(ctx, requiredBackupName)
				if err != nil {
					log.Warn().Err(err).Msgf("can't read %s metadata to resolve required part %s size", requiredBackupName, partName)
					return 0, false
				}
				requiredBackupMetadataCache[requiredBackupName] = m
				requiredBackupMetadata = m
			}
			tableMetadataCacheKey := path.Join(requiredBackupName, title.Database, title.Table)
			requiredTableMetadata, exists := requiredTableMetadataCache[tableMetadataCacheKey]
			if !exists {
				m, err := b.readRequiredTableMetadata(ctx, requiredBackupName, title)
				if err != nil {
					log.Warn().Err(err).Msgf("can't download %s table metadata to resolve required part %s size", tableMetadataCacheKey, partName)
					return 0, false
				}
				requiredTableMetadataCache[tableMetadataCacheKey] = m
				requiredTableMetadata = m
			}
			var foundPart *metadata.Part
			for _, requiredParts := range requiredTableMetadata.Parts {
				for i := range requiredParts {
					if requiredParts[i].Name == partName {
						foundPart = &requiredParts[i]
						break
					}
				}
				if foundPart != nil {
					break
				}
			}
			if foundPart == nil {
				return 0, false
			}
			if !foundPart.Required {
				return foundPart.Size, foundPart.Size > 0
			}
			requiredBackupName = requiredBackupMetadata.RequiredBackup
		}
		return 0, false
	}
	for _, t := range tables {
		if t == nil || t.MetadataOnly {
			continue
		}
		title := metadata.TableTitle{Database: t.Database, Table: t.Table}
		dbAndTableDir := path.Join(common.TablePathEncode(t.Database), common.TablePathEncode(t.Table))
		byHash := hardlinkableByHash[title]
		for diskName, parts := range t.Parts {
			// parts of an object storage disk keep the object storage size in part.Size, parts of a local
			// disk keep the on-disk size, both are accounted in RequiredSize, the object storage share is
			// tracked separately so `download --dry-run` can report it
			isObjectDisk := b.isDiskTypeObject(remoteBackup.DiskTypes[diskName]) || remoteBackup.IsPlainDisk(diskName)
			localDisk := ""
			if !isObjectDisk {
				if _, diskExists := diskTypeByName[diskName]; diskExists {
					localDisk = diskName
				} else {
					localDisk = leastUsedLocalDisk
				}
			}
			addSize := func(size uint64) {
				requiredSize += size
				if isObjectDisk {
					estimate.ObjectDiskSize += size
				} else if localDisk != "" {
					estimate.LocalSizeByDisk[localDisk] += size
				}
			}
			for i := range parts {
				part := parts[i]
				if hardlinkExistsFiles {
					if _, ok := byHash[part.Name]; ok {
						continue
					}
					if existingPartPath, _, probeErr := b.findLocalPartWithSameChecksum(*t, &part, disks, diskTypeByName[diskName], dbAndTableDir); probeErr == nil && existingPartPath != "" {
						continue
					}
				}
				if !part.Required {
					estimate.PartsCount++
					if part.Size > 0 {
						addSize(part.Size)
					} else {
						unknownSizeParts++
					}
					continue
				}
				// required part already present in the local required backup will be hardlinked
				// by downloadDiffParts without downloading, same path resolution as downloadDiffParts
				activeDisk := diskName
				if part.RebalancedDisk != "" {
					activeDisk = part.RebalancedDisk
				}
				if activeDiskPath, diskExists := b.DiskToPathMap[activeDisk]; diskExists {
					if _, statErr := os.Stat(path.Join(activeDiskPath, "backup", remoteBackup.RequiredBackup, "shadow", dbAndTableDir, activeDisk, part.Name)); statErr == nil {
						continue
					}
				}
				estimate.PartsCount++
				if size, sizeResolved := resolveRequiredPartSize(remoteBackup.RequiredBackup, title, part.Name); sizeResolved {
					addSize(size)
				} else {
					unknownSizeParts++
				}
			}
		}
	}
	estimate.RequiredSize = requiredSize
	estimate.UnknownSizeParts = unknownSizeParts
	return estimate
}

// checkFreeSpaceForDownload - https://github.com/Altinity/clickhouse-backup/issues/1268
// compares the space required by computeDownloadSizeEstimate with the total free space on local disks,
// then applies the per-disk usage limit of --disk-limit when set, https://github.com/Altinity/clickhouse-backup/issues/1458
func (b *Backuper) checkFreeSpaceForDownload(ctx context.Context, remoteBackup storage.Backup, tables ListOfTables, disks []clickhouse.Disk, hardlinkExistsFiles, isResumeExists bool) error {
	estimate := b.computeDownloadSizeEstimate(ctx, remoteBackup, tables, disks, hardlinkExistsFiles)
	requiredSize := estimate.RequiredSize
	unknownSizeParts := estimate.UnknownSizeParts
	if requiredSize == 0 && unknownSizeParts == 0 {
		return nil
	}
	freeSize := uint64(0)
	for _, d := range disks {
		freeSize += d.FreeSpace
	}
	if freeSize <= requiredSize {
		errMsg := fmt.Sprintf("%s requires %s free space to download, but total free space is %s", remoteBackup.BackupName, utils.FormatBytes(requiredSize), utils.FormatBytes(freeSize))
		if !isResumeExists {
			return errors.New(errMsg)
		}
		log.Warn().Msg(errMsg)
		return nil
	}
	if unknownSizeParts > 0 {
		log.Warn().Msgf("%d parts in %s don't contain `size` field in metadata (backup created by older clickhouse-backup version), free space check is not precise: requires at least %s, total free space is %s", unknownSizeParts, remoteBackup.BackupName, utils.FormatBytes(requiredSize), utils.FormatBytes(freeSize))
	}
	return b.checkDiskLimitForDownload(remoteBackup, estimate, disks, isResumeExists)
}

// removeRefusedDownload drops what a download refused by checkFreeSpaceForDownload has already written to the
// local disks (table metadata and the resumable state), so the next run doesn't resume and re-runs the check
func (b *Backuper) removeRefusedDownload(backupName string, disks []clickhouse.Disk) {
	if b.resume && b.resumableState != nil {
		b.resumableState.Close()
	}
	for _, disk := range disks {
		backupPath := path.Join(disk.Path, "backup", backupName)
		if disk.IsBackup {
			backupPath = path.Join(disk.Path, backupName)
		}
		if _, statErr := os.Stat(backupPath); statErr != nil {
			continue
		}
		log.Info().Msgf("remove '%s' left by refused download", backupPath)
		if removeErr := os.RemoveAll(backupPath); removeErr != nil {
			log.Warn().Err(removeErr).Msgf("can't remove '%s'", backupPath)
		}
	}
}

// checkDiskLimitForDownload - https://github.com/Altinity/clickhouse-backup/issues/1458
// refuses the download when (used + downloaded) / total of any local disk would exceed b.DiskLimit percent,
// a download which merely fits into free space can still fill a data disk to 100% and take clickhouse-server down
func (b *Backuper) checkDiskLimitForDownload(remoteBackup storage.Backup, estimate downloadSizeEstimate, disks []clickhouse.Disk, isResumeExists bool) error {
	if b.DiskLimit <= 0 {
		return nil
	}
	// walk in system.disks order so the reported disk is deterministic when several exceed the limit
	for _, d := range disks {
		downloadSize, exists := estimate.LocalSizeByDisk[d.Name]
		if !exists {
			continue
		}
		if d.TotalSpace == 0 {
			log.Warn().Msgf("disk %s doesn't report total_space, --disk-limit=%d is not checked for it", d.Name, b.DiskLimit)
			continue
		}
		used := d.TotalSpace - min(d.FreeSpace, d.TotalSpace)
		projected := float64(used+downloadSize) * 100 / float64(d.TotalSpace)
		if projected > float64(b.DiskLimit) {
			errMsg := fmt.Sprintf("%s download would fill disk %s to %.1f%% which exceeds --disk-limit=%d%%: used %s + download %s of total %s", remoteBackup.BackupName, d.Name, projected, b.DiskLimit, utils.FormatBytes(used), utils.FormatBytes(downloadSize), utils.FormatBytes(d.TotalSpace))
			if !isResumeExists {
				return errors.New(errMsg)
			}
			log.Warn().Msg(errMsg)
		}
	}
	return nil
}

// findHardlinkablePartsByHash returns per-table sets of part names for which an active part with
// identical hash_of_all_files already exists in system.parts on one of the known disks, resolved
// with batched queries instead of one query per part, https://github.com/Altinity/clickhouse-backup/issues/1268
func (b *Backuper) findHardlinkablePartsByHash(ctx context.Context, tables ListOfTables, disks []clickhouse.Disk) (map[metadata.TableTitle]common.EmptyMap, error) {
	result := make(map[metadata.TableTitle]common.EmptyMap)
	type partRef struct {
		title    metadata.TableTitle
		partName string
	}
	partsByHash := make(map[string][]partRef)
	hashes := make([]string, 0)
	for _, t := range tables {
		if t == nil || t.MetadataOnly {
			continue
		}
		title := metadata.TableTitle{Database: t.Database, Table: t.Table}
		for partName, h := range t.HashOfAllFiles {
			h = strings.ToLower(h)
			if _, exists := partsByHash[h]; !exists {
				hashes = append(hashes, h)
			}
			partsByHash[h] = append(partsByHash[h], partRef{title: title, partName: partName})
		}
	}
	if len(hashes) == 0 {
		return result, nil
	}
	// system.parts reports the parts behind a cache disk under either name, see clickhouse.Disk.Aliases
	knownDisks := make(common.EmptyMap, len(disks))
	for _, d := range disks {
		knownDisks[d.Name] = struct{}{}
		for _, alias := range d.Aliases {
			knownDisks[alias] = struct{}{}
		}
	}
	const chunkSize = 1000
	for chunkStart := 0; chunkStart < len(hashes); chunkStart += chunkSize {
		chunk := hashes[chunkStart:min(chunkStart+chunkSize, len(hashes))]
		var rows []struct {
			Hash string `ch:"hash"`
			Disk string `ch:"disk_name"`
		}
		q := fmt.Sprintf("SELECT DISTINCT lower(hash_of_all_files) AS hash, disk_name FROM system.parts WHERE active AND lower(hash_of_all_files) IN (%s)", strings.TrimSuffix(strings.Repeat("?,", len(chunk)), ","))
		args := make([]interface{}, len(chunk))
		for i, h := range chunk {
			args[i] = h
		}
		if err := b.ch.SelectContext(ctx, &rows, q, args...); err != nil {
			return nil, errors.Wrap(err, "SELECT hash_of_all_files FROM system.parts")
		}
		for _, row := range rows {
			if _, diskExists := knownDisks[row.Disk]; !diskExists {
				continue
			}
			for _, ref := range partsByHash[row.Hash] {
				if _, exists := result[ref.title]; !exists {
					result[ref.title] = make(common.EmptyMap)
				}
				result[ref.title][ref.partName] = struct{}{}
			}
		}
	}
	return result, nil
}

// hardlinkByHashOfAllFiles looks up an existing live part whose hash_of_all_files matches the
// expected value from backup metadata, preferring the per-table livePartsByHash snapshot and
// falling back to reading system.parts for this single part. If several candidates exist (e.g.
// copies of the same data under different part names), the one with the smallest Levenshtein
// distance to part.Name wins, see hardlinkFromLiveParts. On success it hardlinks the resolved
// on-disk directory into the backup shadow path.
func (b *Backuper) hardlinkByHashOfAllFiles(ctx context.Context, backupName string, table metadata.TableMetadata, part *metadata.Part, disks []clickhouse.Disk, diskName, dbAndTableDir string, livePartsByHash map[string][]livePartRow) (bool, int64, error) {
	expected, ok := table.HashOfAllFiles[part.Name]
	if !ok {
		return false, 0, nil
	}
	expected = strings.ToLower(expected)
	// the per-table snapshot answers without a query, https://github.com/Altinity/clickhouse-backup/issues/1457
	// it can only go stale by a merge dropping the part after the snapshot was taken, which is
	// detected before the hardlink and repaired by re-reading system.parts for that single part
	if livePartsByHash != nil {
		cachedRows := livePartsByHash[expected]
		if len(cachedRows) == 0 {
			return false, 0, nil
		}
		found, size, err := b.hardlinkFromLiveParts(cachedRows, true, backupName, table, part, disks, diskName, dbAndTableDir)
		if err != nil {
			return false, 0, err
		}
		if found {
			return true, size, nil
		}
		log.Warn().Msgf("system.parts snapshot for %s.%s part %s went stale, re-reading system.parts", table.Database, table.Table, part.Name)
	}
	var rows []livePartRow
	// A part with an identical hash_of_all_files can live under a different
	// table name (e.g. the table was renamed, or the same data was inserted
	// into another table). A matching hash_of_all_files means the part files
	// are byte-identical, so the directory is safe to hardlink regardless of
	// which table currently owns it. See
	// https://github.com/Altinity/clickhouse-backup/issues/1398
	q := "SELECT name, path, disk_name, database, `table`, lower(hash_of_all_files) AS hash FROM system.parts WHERE lower(hash_of_all_files)=? AND active"
	if err := b.ch.SelectContext(ctx, &rows, q, expected); err != nil {
		return false, 0, errors.Wrap(err, "system.parts lookup by hash_of_all_files")
	}
	if len(rows) == 0 {
		return false, 0, nil
	}
	return b.hardlinkFromLiveParts(rows, false, backupName, table, part, disks, diskName, dbAndTableDir)
}

// hardlinkFromLiveParts picks the best candidate among live parts sharing the expected
// hash_of_all_files and hardlinks its directory into the backup shadow path. When tolerateStale is
// set, a candidate which disappeared from disk is reported as not found instead of failing, so the
// caller can re-read system.parts, https://github.com/Altinity/clickhouse-backup/issues/1457
func (b *Backuper) hardlinkFromLiveParts(rows []livePartRow, tolerateStale bool, backupName string, table metadata.TableMetadata, part *metadata.Part, disks []clickhouse.Disk, diskName, dbAndTableDir string) (bool, int64, error) {
	// the snapshot slice is shared by the concurrent part goroutines and the order depends on
	// part.Name, so sort a private copy and keep the snapshot read-only
	candidates := make([]livePartRow, len(rows))
	copy(candidates, rows)
	sort.SliceStable(candidates, func(i, j int) bool {
		// Prefer a candidate from the same table, then the closest part name.
		sameI := candidates[i].Database == table.Database && candidates[i].Table == table.Table
		sameJ := candidates[j].Database == table.Database && candidates[j].Table == table.Table
		if sameI != sameJ {
			return sameI
		}
		di := levenshtein(candidates[i].Name, part.Name)
		dj := levenshtein(candidates[j].Name, part.Name)
		if di != dj {
			return di < dj
		}
		return candidates[i].Name < candidates[j].Name
	})

	localDisk := b.findDiskByName(disks, candidates[0].Disk)
	if localDisk == nil {
		return false, 0, errors.Errorf("disk %q from system.parts not found in disks=%v", candidates[0].Disk, disks)
	}
	srcPath := strings.TrimRight(candidates[0].Path, "/")
	if tolerateStale {
		if _, statErr := os.Stat(srcPath); statErr != nil {
			return false, 0, nil
		}
	}
	partLocalPath := path.Join(b.getLocalBackupDataPathForTable(backupName, localDisk.Name, dbAndTableDir), part.Name)
	log.Info().Msgf("hash_of_all_files match: hardlink %s -> %s (live part %q from %s.%s)", srcPath, partLocalPath, candidates[0].Name, candidates[0].Database, candidates[0].Table)
	if err := b.makePartHardlinks(srcPath, partLocalPath); err != nil {
		if tolerateStale {
			log.Warn().Err(err).Msgf("hardlink from the cached live part %s failed", srcPath)
			return false, 0, nil
		}
		return false, 0, errors.Wrapf(err, "failed to create hardlinks for %s", srcPath)
	}
	if diskName != localDisk.Name {
		part.RebalancedDisk = localDisk.Name
	}
	var partSize int64
	walkErr := filepath.Walk(srcPath, func(_ string, info os.FileInfo, err error) error {
		if err != nil {
			return errors.Wrap(err, "walk srcPath")
		}
		if !info.IsDir() {
			partSize += info.Size()
		}
		return nil
	})
	if walkErr != nil {
		return false, 0, errors.Wrapf(walkErr, "failed to calculate size of %s", srcPath)
	}
	return true, partSize, nil
}

// levenshtein computes the edit distance between two strings.
func levenshtein(a, b string) int {
	ar, br := []rune(a), []rune(b)
	la, lb := len(ar), len(br)
	if la == 0 {
		return lb
	}
	if lb == 0 {
		return la
	}
	prev := make([]int, lb+1)
	curr := make([]int, lb+1)
	for j := 0; j <= lb; j++ {
		prev[j] = j
	}
	for i := 1; i <= la; i++ {
		curr[0] = i
		for j := 1; j <= lb; j++ {
			cost := 1
			if ar[i-1] == br[j-1] {
				cost = 0
			}
			d := prev[j] + 1
			if curr[j-1]+1 < d {
				d = curr[j-1] + 1
			}
			if prev[j-1]+cost < d {
				d = prev[j-1] + cost
			}
			curr[j] = d
		}
		prev, curr = curr, prev
	}
	return prev[lb]
}

func (b *Backuper) downloadDiffParts(ctx context.Context, remoteBackup metadata.BackupMetadata, table metadata.TableMetadata, dbAndTableDir string, disks []clickhouse.Disk, hardlinkExistsFiles bool, livePartsByHash map[string][]livePartRow) (int64, error) {
	log.Debug().
		Str("backup", remoteBackup.BackupName).
		Str("operation", "downloadDiffParts").
		Str("table", fmt.Sprintf("%s.%s", table.Database, table.Table)).
		Msg("start")
	start := time.Now()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	downloadedDiffBytes := int64(0)
	downloadedDiffParts := uint32(0)
	downloadDiffGroup, downloadDiffCtx := errgroup.WithContext(ctx)
	downloadDiffGroup.SetLimit(b.downloadPartGroupLimit())
	missing := &missingParts{}
	diffRemoteFilesCache := map[string]*diffRemoteFileDownload{}
	diffRemoteFilesLock := &sync.Mutex{}
	isRebalancedAfterHardLinks := false
	requiredMetadata := newRequiredMetadataCache()

	requiredBackup, err := b.ReadBackupMetadataRemote(ctx, remoteBackup.RequiredBackup)
	if err != nil {
		return 0, errors.Wrap(err, "ReadBackupMetadataRemote")
	}
	// https://github.com/Altinity/clickhouse-backup/issues/1373
	// tables created after the full backup have no Required parts; skip the
	// required-backup metadata fetch since it will fail with "not found".
	hasRequiredParts := false
	for _, diskParts := range table.Parts {
		for _, part := range diskParts {
			if part.Required {
				hasRequiredParts = true
				break
			}
		}
		if hasRequiredParts {
			break
		}
	}
	var requiredTable *metadata.TableMetadata
	if hasRequiredParts {
		// required parts are hardlinked from the required backup directory, https://github.com/Altinity/clickhouse-backup/issues/1634
		unlockRequiredDir, lockErr := lockBackupDir(b.DefaultDataPath, requiredBackup.BackupName)
		if lockErr != nil {
			return 0, errors.Wrap(lockErr, "lockBackupDir")
		}
		defer unlockRequiredDir()
		requiredTable, err = b.readRequiredTableMetadata(ctx, requiredBackup.BackupName, metadata.TableTitle{Database: table.Database, Table: table.Table})
		if err != nil {
			log.Warn().Msgf("readRequiredTableMetadata %s / %s.%s return error", requiredBackup.BackupName, table.Database, table.Table)
			return 0, errors.Wrap(err, "readRequiredTableMetadata")
		}
	}

	for disk, parts := range table.Parts {
		diskPath, diskExists := b.DiskToPathMap[disk]
		for i, part := range parts {
			// Use per-iteration variable to avoid corrupting the outer loop variable
			activeDisk := disk
			activeDiskPath := diskPath
			if !diskExists && part.RebalancedDisk == "" {
				return 0, errors.Errorf("downloadDiffParts: table: `%s`.`%s`, disk: %s, part.Name: %s, part.RebalancedDisk: `%s` not rebalanced", table.Table, table.Database, disk, part.Name, part.RebalancedDisk)
			}
			if part.RebalancedDisk != "" {
				activeDiskPath, diskExists = b.DiskToPathMap[part.RebalancedDisk]
				if !diskExists {
					return 0, errors.Errorf("downloadDiffParts: table: `%s`.`%s`, disk: %s, part.Name: %s, part.RebalancedDisk: `%s` not rebalanced", table.Table, table.Database, disk, part.Name, part.RebalancedDisk)
				}
				activeDisk = part.RebalancedDisk
				if b.shouldDiskNameSkipByNameOrType(activeDisk, disks) {
					log.Warn().Str("database", table.Database).Str("table", table.Table).Str("rebalancedDisk", part.RebalancedDisk).Msg("skipped")
					continue
				}
			}
			newPath := path.Join(activeDiskPath, "backup", remoteBackup.BackupName, "shadow", dbAndTableDir, activeDisk, part.Name)
			if checkErr := b.checkNewPath(newPath, part); checkErr != nil {
				return 0, errors.Wrap(checkErr, "checkNewPath")
			}
			if !part.Required {
				continue
			}
			// existsPath must point at the active (rebalanced) disk because that's where
			// findDiffFileExist routes the source download for parts with RebalancedDisk set.
			// Using the original disk would yield a missing/relative path and produce a
			// cross-device hardlink later in makePartHardlinks.
			existsPath := path.Join(activeDiskPath, "backup", remoteBackup.RequiredBackup, "shadow", dbAndTableDir, activeDisk, part.Name)
			_, statErr := os.Stat(existsPath)
			if statErr != nil && !os.IsNotExist(statErr) {
				return 0, errors.Wrapf(statErr, "%s stat return error", existsPath)
			}
			if statErr != nil && os.IsNotExist(statErr) {
				//if existPath already processed then expect non-empty newPath
				if b.resume {
					isProcessed, pathDiffBytes, resumeErr := b.resumableState.IsAlreadyProcessed(existsPath)
					if resumeErr != nil {
						return 0, errors.Wrap(resumeErr, "resumableState.IsAlreadyProcessed")
					}
					if isProcessed {
						if newPathDirList, newPathDirErr := os.ReadDir(newPath); newPathDirErr != nil {
							newPathDirErr = errors.Wrapf(newPathDirErr, "os.ReadDir(%s) error", newPath)
							log.Error().Msg(newPathDirErr.Error())
							return 0, newPathDirErr
						} else if len(newPathDirList) == 0 {
							return 0, errors.Errorf("os.ReadDir(%s) unexpected empty", newPath)
						}
						downloadedDiffBytes += pathDiffBytes
						continue
					}
				}
				partForDownload := part
				// diskForDownload follows the active (rebalanced) disk so findDiffBackupFilesRemote
				// computes paths under the same physical disk as existsPath/newPath.
				diskForDownload := activeDisk
				capturedExistsPath := existsPath
				capturedNewPath := newPath
				// capturedDisk is the original map key for table.Parts; do not switch to activeDisk
				// or table.Parts[capturedDisk][idx] would index the wrong slice.
				capturedDisk := disk
				idx := i
				downloadDiffGroup.Go(func() error {
					release, slotErr := acquireTransferSlot(downloadDiffCtx, b.downloadTransferSem)
					if slotErr != nil {
						return slotErr
					}
					defer release()
					if hardlinkExistsFiles {
						found, size, err := b.hardlinkIfLocalPartExistsAndChecksumEqual(remoteBackup.BackupName, table, &partForDownload, disks, capturedDisk, dbAndTableDir, livePartsByHash)
						if err != nil {
							return errors.Wrap(err, "hardlinkIfLocalPartExistsAndChecksumEqual")
						}
						if found {
							if partForDownload.RebalancedDisk != "" && partForDownload.RebalancedDisk != capturedDisk {
								table.Parts[capturedDisk][idx] = partForDownload
								isRebalancedAfterHardLinks = true
							}
							atomic.AddInt64(&downloadedDiffBytes, size)
							atomic.AddUint32(&downloadedDiffParts, 1)
							if b.resume {
								if err := b.resumableState.AppendToState(capturedExistsPath, size); err != nil {
									return errors.Wrap(err, "resumableState.AppendToState")
								}
							}
							return nil
						}
					}
					tableRemoteFiles, findErr := b.findDiffBackupFilesRemote(downloadDiffCtx, remoteBackup, requiredBackup, requiredTable, requiredMetadata, table, disks, diskForDownload, partForDownload)
					if findErr != nil {
						return errors.Wrap(findErr, "findDiffBackupFilesRemote")
					}
					pathDiffBytes := int64(0)
					for tableRemoteFile, tableLocalDir := range tableRemoteFiles {
						// the part may come from a deeper backup of the required chain, its directory is locked until the part is hardlinked
						unlockStagingDir, lockErr := lockBackupDir(b.DefaultDataPath, strings.SplitN(tableRemoteFile, "/", 2)[0])
						if lockErr != nil {
							return errors.Wrap(lockErr, "lockBackupDir")
						}
						defer unlockStagingDir()
						fileDiffBytes, downloadErr := b.downloadDiffRemoteFile(downloadDiffCtx, diffRemoteFilesLock, diffRemoteFilesCache, tableRemoteFile, tableLocalDir)
						if downloadErr != nil {
							if b.skipMissingPart(downloadErr, missing, table, capturedDisk, partForDownload.Name, tableRemoteFile) {
								return nil
							}
							return errors.Wrap(downloadErr, "downloadDiffRemoteFile")
						}
						downloadedPartPath := path.Join(tableLocalDir, partForDownload.Name)
						if downloadedPartPath != capturedExistsPath {
							info, err := os.Stat(downloadedPartPath)
							if err == nil {
								if !info.IsDir() {
									return errors.Errorf("after downloadDiffRemoteFile %s exists but is not directory", downloadedPartPath)
								}
								if err = b.makePartHardlinks(downloadedPartPath, capturedExistsPath); err != nil {
									return errors.Wrapf(err, "can't to add link to rebalanced part %s -> %s error", downloadedPartPath, capturedExistsPath)
								}
							}
							if err != nil && !os.IsNotExist(err) {
								return errors.Wrapf(err, "after downloadDiffRemoteFile os.Stat(%s) return error", downloadedPartPath)
							}
						}
						pathDiffBytes += fileDiffBytes
						atomic.AddInt64(&downloadedDiffBytes, fileDiffBytes)
						atomic.AddUint32(&downloadedDiffParts, 1)
					}
					if err := b.makePartHardlinks(capturedExistsPath, capturedNewPath); err != nil {
						return errors.Wrapf(err, "can't to add link to exists part %s -> %s error", capturedNewPath, capturedExistsPath)
					}
					if b.resume {
						if err := b.resumableState.AppendToState(capturedExistsPath, pathDiffBytes); err != nil {
							return errors.Wrap(err, "resumableState.AppendToState")
						}
					}
					return nil
				})
			} else {
				existsAlreadyProcessed := false
				if b.resume {
					if existsAlreadyProcessed, statErr = b.resumableState.IsAlreadyProcessedBool(existsPath); statErr != nil {
						return 0, errors.Wrap(statErr, "resumableState.IsAlreadyProcessedBool")
					}
				}
				if !b.resume || !existsAlreadyProcessed {
					if statErr = b.makePartHardlinks(existsPath, newPath); statErr != nil {
						return 0, errors.Wrap(statErr, "can't to add exists part")
					}
				}
			}
		}
	}
	if err := downloadDiffGroup.Wait(); err != nil {
		return 0, errors.Wrap(err, "one of downloadDiffParts go-routine return error")
	}
	if missing.apply(&table) || isRebalancedAfterHardLinks {
		if _, saveErr := table.Save(table.LocalFile, false); saveErr != nil {
			return 0, errors.Wrap(saveErr, "save rebalanced table after hardlinks in downloadDiffParts")
		}
	}

	log.Info().
		Str("backup", remoteBackup.BackupName).
		Str("operation", "downloadDiffParts").
		Str("table", fmt.Sprintf("%s.%s", table.Database, table.Table)).
		Str("duration", utils.HumanizeDuration(time.Since(start))).
		Str("diff_parts", strconv.Itoa(int(downloadedDiffParts))).
		Str("diff_bytes", utils.FormatBytes(uint64(downloadedDiffBytes))).
		Msg("done")
	return downloadedDiffBytes, nil
}

type diffRemoteFileDownload struct {
	done chan struct{}
	err  error
}

func (b *Backuper) downloadDiffRemoteFile(ctx context.Context, diffRemoteFilesLock *sync.Mutex, diffRemoteFilesCache map[string]*diffRemoteFileDownload, tableRemoteFile string, tableLocalDir string) (downloadedBytes int64, resultErr error) {
	if b.resume {
		isProcessed, downloadedBytes, resumeErr := b.resumableState.IsAlreadyProcessed(tableRemoteFile)
		if resumeErr != nil {
			return 0, errors.Wrap(resumeErr, "resumableState.IsAlreadyProcessed")
		}
		if isProcessed {
			return downloadedBytes, nil
		}
	}
	diffRemoteFilesLock.Lock()
	download, isCached := diffRemoteFilesCache[tableRemoteFile]
	if isCached {
		diffRemoteFilesLock.Unlock()
		log.Debug().Msgf("wait download begin %s", tableRemoteFile)
		select {
		case <-download.done:
			log.Debug().Msgf("wait download end %s", tableRemoteFile)
			return 0, download.err
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	download = &diffRemoteFileDownload{done: make(chan struct{})}
	diffRemoteFilesCache[tableRemoteFile] = download
	diffRemoteFilesLock.Unlock()
	// Publish the result on every return path, including failed downloads and
	// resume-state writes. Waiters must not mistake a failed download for success.
	defer func() {
		download.err = resultErr
		close(download.done)
	}()
	log.Debug().Msgf("start download from %s", tableRemoteFile)
	if path.Ext(tableRemoteFile) != "" {
		retry := retrier.New(retrier.ExponentialBackoff(b.cfg.General.RetriesOnFailure, common.AddRandomJitter(b.cfg.General.RetriesDuration, b.cfg.General.RetriesJitter)), b)
		err := retry.RunCtx(ctx, func(ctx context.Context) error {
			var downloadErr error
			downloadedBytes, downloadErr = b.dst.DownloadCompressedStream(ctx, tableRemoteFile, tableLocalDir, b.cfg.General.DownloadMaxBytesPerSecond)
			return downloadErr
		})
		if err != nil {
			log.Warn().Msgf("DownloadCompressedStream %s -> %s return error: %v", tableRemoteFile, tableLocalDir, err)
			return 0, errors.Wrap(err, "DownloadCompressedStream")
		}
	} else {
		// remoteFile could be a directory
		if pathSize, err := b.dst.DownloadPath(ctx, tableRemoteFile, tableLocalDir, b.cfg.General.RetriesOnFailure, b.cfg.General.RetriesDuration, b.cfg.General.RetriesJitter, b, b.cfg.General.DownloadMaxBytesPerSecond); err != nil {
			log.Warn().Msgf("DownloadPath %s -> %s return error: %v", tableRemoteFile, tableLocalDir, err)
			return 0, errors.Wrap(err, "DownloadPath")
		} else {
			atomic.AddInt64(&downloadedBytes, pathSize)
		}
	}
	if b.resume {
		if err := b.resumableState.AppendToState(tableRemoteFile, downloadedBytes); err != nil {
			return 0, errors.Wrap(err, "resumableState.AppendToState")
		}
	}
	log.Debug().Str("tableRemoteFile", tableRemoteFile).Msgf("finish download")
	return downloadedBytes, nil
}

func (b *Backuper) checkNewPath(newPath string, part metadata.Part) error {
	info, err := os.Stat(newPath)
	if err != nil && !os.IsNotExist(err) {
		return errors.Wrapf(err, "%s stat return error", newPath)
	}
	if os.IsNotExist(err) && !part.Required {
		return errors.Errorf("%s not found after download backup", newPath)
	}
	if err == nil && !info.IsDir() {
		return errors.Errorf("%s is not directory after download backup", newPath)
	}
	return nil
}

func (b *Backuper) findDiffBackupFilesRemote(ctx context.Context, backup metadata.BackupMetadata, requiredBackup *metadata.BackupMetadata, requiredTable *metadata.TableMetadata, requiredMetadata *requiredMetadataCache, table metadata.TableMetadata, disks []clickhouse.Disk, disk string, part metadata.Part) (map[string]string, error) {
	log.Debug().Fields(map[string]interface{}{"database": table.Database, "table": table.Table, "part": part.Name, "logger": "findDiffBackupFilesRemote"}).Msg("start")
	var err error
	if requiredBackup == nil || requiredTable == nil {
		requiredBackup, requiredTable, err = b.readRequiredMetadataCached(ctx, requiredMetadata, backup.RequiredBackup, metadata.TableTitle{Database: table.Database, Table: table.Table})
		if err != nil {
			log.Warn().Msgf("readRequiredMetadataCached %s / %s.%s return error", backup.RequiredBackup, table.Database, table.Table)
			return nil, err
		}
	}

	// recursive find if part in RequiredBackup also Required
	tableRemoteFiles, found, err := b.findDiffRecursive(ctx, requiredBackup, table, requiredTable, requiredMetadata, disks, part, disk)
	if found {
		return tableRemoteFiles, nil
	}

	found = false
	// try to find part on the same disk
	tableRemoteFiles, err, found = b.findDiffOnePart(ctx, requiredBackup, table, disk, disk, part)
	if found {
		return tableRemoteFiles, nil
	}

	// try to find part on other disks
	for requiredDisk := range requiredBackup.Disks {
		if requiredDisk != disk && !b.isCrossDiskDownloadIncompatible(disks, requiredBackup, requiredDisk, disk) {
			tableRemoteFiles, err, found = b.findDiffOnePart(ctx, requiredBackup, table, disk, requiredDisk, part)
			if found {
				return tableRemoteFiles, nil
			}
		}
	}
	// find one or multiple big files, disk_X.tar files by part.Name
	tableRemoteFiles = make(map[string]string)
	for requiredDisk, requiredParts := range requiredTable.Parts {
		if requiredDisk != disk && b.isCrossDiskDownloadIncompatible(disks, requiredBackup, requiredDisk, disk) {
			continue
		}
		for _, requiredPart := range requiredParts {
			if part.Name == requiredPart.Name {
				localTableDir := path.Join(b.DiskToPathMap[disk], "backup", requiredBackup.BackupName, "shadow", common.TablePathEncode(table.Database), common.TablePathEncode(table.Table), disk)
				for _, remoteFile := range requiredTable.Files[requiredDisk] {
					remoteFile = path.Join(requiredBackup.BackupName, "shadow", common.TablePathEncode(table.Database), common.TablePathEncode(table.Table), remoteFile)
					tableRemoteFiles[remoteFile] = localTableDir
				}
			}
		}
	}
	if len(tableRemoteFiles) > 0 {
		return tableRemoteFiles, nil
	}
	// not found
	return nil, errors.Errorf("%s.%s %s not found on %s and all required backups sequence", table.Database, table.Table, part.Name, requiredBackup.BackupName)
}

// isCrossDiskDownloadIncompatible - a part stored on requiredDisk of the required backup can't be downloaded
// into disk when only one of them is a plain local disk, files differ: object metadata or ciphertext against
// data files, see https://github.com/Altinity/clickhouse-backup/issues/1663. A required disk absent in
// system.disks (rebalance) is described by the required backup disk_types, unknown type is not filtered
func (b *Backuper) isCrossDiskDownloadIncompatible(disks []clickhouse.Disk, requiredBackup *metadata.BackupMetadata, requiredDisk, disk string) bool {
	currentDisk := b.findDiskByName(disks, disk)
	requiredDiskInfo := b.findDiskByName(disks, requiredDisk)
	if requiredDiskInfo == nil && requiredBackup.DiskTypes[requiredDisk] != "" {
		requiredDiskInfo = &clickhouse.Disk{Name: requiredDisk, Type: requiredBackup.DiskTypes[requiredDisk]}
		if requiredBackup.DiskEncrypted[requiredDisk] {
			requiredDiskInfo.IsEncrypted = 1
		}
	}
	if currentDisk == nil || requiredDiskInfo == nil {
		return false
	}
	return isPlainLocalDisk(currentDisk) != isPlainLocalDisk(requiredDiskInfo)
}

func (b *Backuper) findDiffRecursive(ctx context.Context, requiredBackup *metadata.BackupMetadata, table metadata.TableMetadata, requiredTable *metadata.TableMetadata, requiredMetadata *requiredMetadataCache, disks []clickhouse.Disk, part metadata.Part, disk string) (map[string]string, bool, error) {
	log.Debug().Fields(map[string]interface{}{"database": table.Database, "table": table.Table, "part": part.Name, "logger": "findDiffRecursive"}).Msg("start")
	found := false
	for _, requiredParts := range requiredTable.Parts {
		for _, requiredPart := range requiredParts {
			if requiredPart.Name == part.Name {
				found = true
				if requiredPart.Required {
					// pass nil, nil to fetch the next level of the backup chain (requiredBackup.RequiredBackup) via requiredMetadata
					tableRemoteFiles, err := b.findDiffBackupFilesRemote(ctx, *requiredBackup, nil, nil, requiredMetadata, table, disks, disk, part)
					if err != nil {
						found = false
						log.Warn().Msgf("try find %s.%s %s recursive return err: %v", table.Database, table.Table, part.Name, err)
					}
					return tableRemoteFiles, found, err
				}
				break
			}
		}
		if found {
			break
		}
	}
	return nil, false, nil
}

func (b *Backuper) findDiffOnePart(ctx context.Context, requiredBackup *metadata.BackupMetadata, table metadata.TableMetadata, localDisk, remoteDisk string, part metadata.Part) (map[string]string, error, bool) {
	log.Debug().Fields(map[string]interface{}{"database": table.Database, "table": table.Table, "part": part.Name, "logger": "findDiffOnePart"}).Msg("start")
	tableRemoteFiles := make(map[string]string)
	// find same disk and part name archive
	if requiredBackup.DataFormat != DirectoryFormat {
		if tableRemoteFile, tableLocalDir, err := b.findDiffOnePartArchive(ctx, requiredBackup, table, localDisk, remoteDisk, part); err == nil {
			tableRemoteFiles[tableRemoteFile] = tableLocalDir
			return tableRemoteFiles, nil, true
		}
	} else {
		// find same disk and part name directory
		if tableRemoteFile, tableLocalDir, err := b.findDiffOnePartDirectory(ctx, requiredBackup, table, localDisk, remoteDisk, part); err == nil {
			tableRemoteFiles[tableRemoteFile] = tableLocalDir
			return tableRemoteFiles, nil, true
		}
	}
	return nil, nil, false
}

func (b *Backuper) findDiffOnePartDirectory(ctx context.Context, requiredBackup *metadata.BackupMetadata, table metadata.TableMetadata, localDisk, remoteDisk string, part metadata.Part) (string, string, error) {
	log.Debug().Fields(map[string]interface{}{"database": table.Database, "table": table.Table, "part": part.Name, "logger": "findDiffOnePartDirectory"}).Msg("start")
	dbAndTableDir := path.Join(common.TablePathEncode(table.Database), common.TablePathEncode(table.Table))
	tableRemotePath := path.Join(requiredBackup.BackupName, "shadow", dbAndTableDir, remoteDisk, part.Name)
	tableRemoteFile := path.Join(tableRemotePath, "checksums.txt")
	return b.findDiffFileExist(ctx, requiredBackup, tableRemoteFile, tableRemotePath, localDisk, dbAndTableDir, part)
}

func (b *Backuper) findDiffOnePartArchive(ctx context.Context, requiredBackup *metadata.BackupMetadata, table metadata.TableMetadata, localDisk, remoteDisk string, part metadata.Part) (string, string, error) {
	log.Debug().Fields(map[string]interface{}{"database": table.Database, "table": table.Table, "part": part.Name, "logger": "findDiffOnePartArchive"}).Msg("start")
	dbAndTableDir := path.Join(common.TablePathEncode(table.Database), common.TablePathEncode(table.Table))
	remoteExt := config.ArchiveExtensions[requiredBackup.DataFormat]
	tableRemotePath := path.Join(requiredBackup.BackupName, "shadow", dbAndTableDir, fmt.Sprintf("%s_%s.%s", remoteDisk, common.TablePathEncode(part.Name), remoteExt))
	tableRemoteFile := tableRemotePath
	return b.findDiffFileExist(ctx, requiredBackup, tableRemoteFile, tableRemotePath, localDisk, dbAndTableDir, part)
}

func (b *Backuper) findDiffFileExist(ctx context.Context, requiredBackup *metadata.BackupMetadata, tableRemoteFile string, tableRemotePath string, localDisk string, dbAndTableDir string, part metadata.Part) (string, string, error) {
	_, err := b.dst.StatFile(ctx, tableRemoteFile)
	if err != nil {
		log.Debug().Fields(map[string]interface{}{"tableRemoteFile": tableRemoteFile, "tableRemotePath": tableRemotePath, "part": part.Name}).Msg("findDiffFileExist not found")
		return "", "", errors.Wrap(err, "StatFile")
	}
	tableLocalDir, diskExists := b.DiskToPathMap[localDisk]
	// Prioritize RebalancedDisk when set, so incremental diff files also
	// land on the correct rebalanced disk
	if part.RebalancedDisk != "" {
		tableLocalDir, diskExists = b.DiskToPathMap[part.RebalancedDisk]
		if !diskExists {
			return "", "", errors.Errorf("localDisk:%s, part.Name: %s, part.RebalancedDisk: %s is not found in system.disks", localDisk, part.Name, part.RebalancedDisk)
		}
		localDisk = part.RebalancedDisk
	} else if !diskExists {
		return "", "", errors.Errorf("localDisk:%s, part.Name: %s is not found in system.disks and not rebalanced", localDisk, part.Name)
	}

	if path.Ext(tableRemoteFile) == ".txt" {
		tableLocalDir = path.Join(tableLocalDir, "backup", requiredBackup.BackupName, "shadow", dbAndTableDir, localDisk, part.Name)
	} else {
		tableLocalDir = path.Join(tableLocalDir, "backup", requiredBackup.BackupName, "shadow", dbAndTableDir, localDisk)
	}
	log.Debug().Fields(map[string]interface{}{"tableRemoteFile": tableRemoteFile, "tableRemotePath": tableRemotePath, "part": part.Name}).Msg("findDiffFileExist found")
	return tableRemotePath, tableLocalDir, nil
}

func (b *Backuper) ReadBackupMetadataRemote(ctx context.Context, backupName string) (*metadata.BackupMetadata, error) {
	backupList, err := b.dst.BackupList(ctx, true, backupName)
	if err != nil {
		return nil, errors.Wrap(err, "BackupList")
	}
	for _, backup := range backupList {
		if backup.BackupName == backupName {
			// a Broken placeholder contains only BackupName, returning it would produce
			// confusing downstream errors about empty data_format/tables (e.g. a backup
			// being deleted or uploaded by a concurrent process)
			if backup.Broken != "" {
				return nil, errors.Errorf("%s is %s on remote storage", backupName, backup.Broken)
			}
			return &backup.BackupMetadata, nil
		}
	}
	return nil, errors.Errorf("%s not found on remote storage", backupName)
}

func (b *Backuper) makePartHardlinks(exists, new string) error {
	_, err := os.Stat(exists)
	if err != nil {
		return errors.Wrap(err, "Stat exists path")
	}
	if err = os.MkdirAll(new, 0750); err != nil {
		log.Warn().Msgf("MkDirAll(%s) error: %v", new, err)
		return errors.Wrap(err, "MkdirAll new path")
	}
	if walkErr := filepath.Walk(exists, func(fPath string, fInfo os.FileInfo, err error) error {
		if err != nil {
			return errors.Wrap(err, "walk hardlinks path")
		}
		fPath = strings.TrimPrefix(fPath, exists)
		existsF := path.Join(exists, fPath)
		newF := path.Join(new, fPath)
		if fInfo.IsDir() {
			if err = os.MkdirAll(newF, fInfo.Mode()); err != nil {
				log.Warn().Msgf("MkdirAll(%s) error: %v", fPath, err)
				return errors.Wrap(err, "MkdirAll in walk")
			}
			return nil
		}

		err = os.Link(existsF, newF)
		// a concurrent download of the same required part by another process replaces existsF by rename, link of the
		// replaced inode returns ENOENT although existsF exists, link the new inode instead
		for attempt := 0; attempt < 10 && os.IsNotExist(err); attempt++ {
			if _, statErr := os.Stat(existsF); statErr != nil {
				break
			}
			err = os.Link(existsF, newF)
		}
		if err != nil {
			existsFInfo, existsStatErr := os.Stat(existsF)
			newFInfo, newStatErr := os.Stat(newF)
			if existsStatErr != nil || newStatErr != nil {
				log.Warn().Msgf("Link %s -> %s error: %v, existsStatErr: %v newStatErr: %v", existsF, newF, err, existsStatErr, newStatErr)
				return errors.Wrap(err, "Link in walk")
			}
			// the destination already holds another inode of the same part file: a leftover of an
			// earlier download which hardlinked it from a required backup that has been removed
			// (cleanPartialRequiredBackup) and downloaded again since, so the link points at the
			// old inode. The freshly downloaded copy is authoritative, replace the leftover.
			if !os.SameFile(existsFInfo, newFInfo) {
				// link under a temporary name and rename over the leftover, so another process reading
				// this shadow tree never observes a missing file
				tmpF := newF + ".tmp_relink"
				_ = os.Remove(tmpF)
				if err = os.Link(existsF, tmpF); err != nil {
					log.Warn().Msgf("Link %s -> %s error: %v", existsF, tmpF, err)
					return errors.Wrapf(err, "link stale replacement %s", tmpF)
				}
				if err = os.Rename(tmpF, newF); err != nil {
					_ = os.Remove(tmpF)
					log.Warn().Msgf("Rename %s -> %s error: %v", tmpF, newF, err)
					return errors.Wrapf(err, "replace stale hardlink %s", newF)
				}
			}
		}
		if err = os.Chmod(newF, 0640); err != nil {
			return errors.Wrap(err, "Chmod in walk")
		}
		return nil
	}); walkErr != nil {
		log.Warn().Msgf("Link recursively %s -> %s return error: %v", new, exists, walkErr)
		return errors.Wrap(walkErr, "filepath.Walk")
	}
	return nil
}

func (b *Backuper) downloadSingleBackupFile(ctx context.Context, remoteFile string, localFile string, disks []clickhouse.Disk) (int64, error) {
	var size int64
	var isProcessed bool
	if b.resume {
		var resumeErr error
		if isProcessed, size, resumeErr = b.resumableState.IsAlreadyProcessed(remoteFile); resumeErr != nil {
			return 0, errors.Wrap(resumeErr, "resumableState.IsAlreadyProcessed")
		}
		if isProcessed {
			return size, nil
		}
	}
	retry := retrier.New(retrier.ExponentialBackoff(b.cfg.General.RetriesOnFailure, common.AddRandomJitter(b.cfg.General.RetriesDuration, b.cfg.General.RetriesJitter)), b)
	err := retry.RunCtx(ctx, func(ctx context.Context) error {
		remoteReader, err := b.dst.GetFileReader(ctx, remoteFile)
		if err != nil {
			return errors.Wrap(err, "GetFileReader")
		}
		defer func() {
			err = remoteReader.Close()
			if err != nil {
				log.Warn().Msgf("can't close remoteReader %s", remoteFile)
			}
		}()
		localWriter, err := os.OpenFile(localFile, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0640)
		if err != nil {
			return errors.Wrap(err, "OpenFile localWriter")
		}

		defer func() {
			err = localWriter.Close()
			if err != nil {
				log.Warn().Msgf("can't close localWriter %s", localFile)
			}
		}()

		size, err = io.CopyBuffer(localWriter, remoteReader, nil)
		if err != nil {
			return errors.Wrap(err, "CopyBuffer")
		}

		if err = filesystemhelper.Chown(localFile, b.ch, disks, false); err != nil {
			return errors.Wrap(err, "Chown localFile")
		}
		return nil
	})
	if err != nil {
		return 0, errors.Wrap(err, "downloadSingleBackupFile")
	}
	if b.resume {
		if err = b.resumableState.AppendToState(remoteFile, size); err != nil {
			return 0, errors.Wrap(err, "resumableState.AppendToState")
		}
	}
	return size, nil
}

// filterDisksByStoragePolicyAndType - https://github.com/Altinity/clickhouse-backup/issues/561
func (b *Backuper) splitDisksByTypeAndStoragePolicy(disks []clickhouse.Disk) map[string]map[string][]clickhouse.Disk {
	disksByTypeAndPolicy := map[string]map[string][]clickhouse.Disk{}
	for _, d := range disks {
		if !d.IsBackup {
			typeKey := rebalanceDiskTypeKey(d.Type, d.IsEncrypted == 1)
			if _, typeExists := disksByTypeAndPolicy[typeKey]; !typeExists {
				disksByTypeAndPolicy[typeKey] = map[string][]clickhouse.Disk{}
			}
			for _, policy := range d.StoragePolicies {
				if _, policyExists := disksByTypeAndPolicy[typeKey][policy]; !policyExists {
					disksByTypeAndPolicy[typeKey][policy] = []clickhouse.Disk{}
				}
				disksByTypeAndPolicy[typeKey][policy] = append(disksByTypeAndPolicy[typeKey][policy], d)
			}
		}
	}
	return disksByTypeAndPolicy
}

// rebalanceDiskTypeKey - 22.9+ reports the underlying type for an encrypted disk, so an encrypted disk
// is grouped apart from plain disks of the same type, https://github.com/Altinity/clickhouse-backup/issues/1670
func rebalanceDiskTypeKey(diskType string, isEncrypted bool) string {
	if isEncrypted {
		return diskType + " (encrypted)"
	}
	return diskType
}

// getDownloadDiskForNonExistsDisk - https://github.com/Altinity/clickhouse-backup/issues/561
// allow to Restore to new server with different storage policy, different disk count,
// implements `least_used` for normal disk and `random` for Object disks
// local disks whose free space differs from the least used one by less than 1% of total space are treated as
// equally used (JBOD disks on the same filesystem, the difference is statvfs noise from concurrent writes),
// parts are distributed across them round-robin by assignedParts
func (b *Backuper) getDownloadDiskForNonExistsDisk(notExistsDiskType string, filteredDisks []clickhouse.Disk, partSize uint64, assignedParts map[string]int) (bool, string, uint64, error) {
	// random for non-local disks
	if notExistsDiskType != "local" {
		roundRobinIdx := rand.Intn(len(filteredDisks))
		return true, filteredDisks[roundRobinIdx].Name, 0, nil
	}
	// least_used for local
	maxFreeSpace := uint64(0)
	maxTotalSpace := uint64(0)
	for _, d := range filteredDisks {
		if d.FreeSpace > partSize && d.FreeSpace > maxFreeSpace {
			maxFreeSpace = d.FreeSpace
		}
		maxTotalSpace = max(maxTotalSpace, d.TotalSpace)
	}
	if maxFreeSpace == 0 {
		return false, "", 0, errors.Errorf("%s free space, not found in system.disks with `local` type", utils.FormatBytes(partSize))
	}
	tolerance := maxTotalSpace / 100
	leastUsedIdx := -1
	for idx, d := range filteredDisks {
		if d.FreeSpace <= partSize || d.FreeSpace+tolerance < maxFreeSpace {
			continue
		}
		if leastUsedIdx < 0 || assignedParts[d.Name] < assignedParts[filteredDisks[leastUsedIdx].Name] ||
			(assignedParts[d.Name] == assignedParts[filteredDisks[leastUsedIdx].Name] && d.FreeSpace > filteredDisks[leastUsedIdx].FreeSpace) {
			leastUsedIdx = idx
		}
	}
	assignedParts[filteredDisks[leastUsedIdx].Name]++
	return false, filteredDisks[leastUsedIdx].Name, filteredDisks[leastUsedIdx].FreeSpace - partSize, nil
}
