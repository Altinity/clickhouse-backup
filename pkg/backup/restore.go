package backup

import (
	"bufio"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/subtle"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"math/rand"
	"net/url"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Altinity/clickhouse-backup/v2/pkg/pidlock"
	"github.com/Altinity/clickhouse-backup/v2/pkg/resumable"
	"github.com/eapache/go-resiliency/retrier"
	"github.com/pkg/errors"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"

	"github.com/mattn/go-shellwords"
	recursiveCopy "github.com/otiai10/copy"
	"github.com/yargevad/filepathx"
	"golang.org/x/sync/errgroup"
	"golang.org/x/text/cases"
	"golang.org/x/text/language"

	"github.com/Altinity/clickhouse-backup/v2/pkg/clickhouse"
	"github.com/Altinity/clickhouse-backup/v2/pkg/common"
	"github.com/Altinity/clickhouse-backup/v2/pkg/config"
	"github.com/Altinity/clickhouse-backup/v2/pkg/filesystemhelper"
	"github.com/Altinity/clickhouse-backup/v2/pkg/keeper"
	"github.com/Altinity/clickhouse-backup/v2/pkg/metadata"
	"github.com/Altinity/clickhouse-backup/v2/pkg/status"
	"github.com/Altinity/clickhouse-backup/v2/pkg/storage"
	"github.com/Altinity/clickhouse-backup/v2/pkg/storage/object_disk"
	"github.com/Altinity/clickhouse-backup/v2/pkg/utils"
)

// Restore - restore tables matched by tablePattern from backupName
func (b *Backuper) Restore(backupName, tablePattern string, databaseMapping, tableMapping, partitions, skipProjections []string, schemaOnly, dataOnly, dropExists, ignoreDependencies, restoreRBAC, rbacOnly, restoreConfigs, configsOnly, restoreNamedCollections, namedCollectionsOnly, resume, schemaAsAttach, replicatedCopyToDetached, skipEmptyTables bool, backupVersion string, commandId int) error {
	if pidCheckErr := pidlock.CheckAndCreatePidFile(backupName, "restore"); pidCheckErr != nil {
		return errors.Wrap(pidCheckErr, "pidlock.CheckAndCreatePidFile")
	}
	defer pidlock.RemovePidFile(backupName)
	ctx, cancel, err := status.Current.GetContextWithCancel(commandId)
	if err != nil {
		return errors.Wrap(err, "status.GetContextWithCancel")
	}
	ctx, cancel = context.WithCancel(ctx)
	defer cancel()
	startRestore := time.Now()
	backupName = utils.CleanBackupName(backupName)

	if err := b.prepareRestoreMapping(databaseMapping, "database"); err != nil {
		return errors.Wrap(err, "prepareRestoreMapping database")
	}
	if err := b.prepareRestoreMapping(tableMapping, "table"); err != nil {
		return errors.Wrap(err, "prepareRestoreMapping table")
	}

	doRestoreData := (!schemaOnly && !rbacOnly && !configsOnly) || dataOnly
	b.applyRestoreAlways(&restoreRBAC, &restoreConfigs, &restoreNamedCollections)

	if err := b.validateEmbeddedOnClusterWorker(); err != nil {
		return err
	}
	if b.EmbeddedOnClusterWorker {
		// rbac, configs and named collections are restored by the initiator node only, https://github.com/Altinity/clickhouse-backup/issues/928
		if rbacOnly || configsOnly || namedCollectionsOnly {
			return errors.Errorf("--%s restores tables only, --rbac-only, --configs-only and --named-collections-only are executed by the initiator node", embeddedOnClusterWorkerFlag)
		}
		restoreRBAC, restoreConfigs, restoreNamedCollections = false, false, false
	}
	if err := b.ch.Connect(); err != nil {
		return errors.Wrap(err, "can't connect to clickhouse")
	}
	defer b.ch.Close()

	// every node of RESTORE ... ON CLUSTER reads its own shards/N/replicas/M/metadata/*.sql, so the workers fix them
	// before the initiator issues the RESTORE SQL, https://github.com/Altinity/clickhouse-backup/issues/928
	if !b.skipEmbeddedClusterFanOut && !rbacOnly && !configsOnly && !namedCollectionsOnly && b.embeddedClusterInitiator(b.isLocalBackupEmbedded(ctx, backupName)) {
		if err := b.runEmbeddedClusterWorkers(ctx, embeddedClusterRestoreWorkerCommand("restore", backupName, b.embeddedClusterWorkerEnv(), tablePattern, databaseMapping, tableMapping, partitions, schemaOnly, dataOnly, dropExists, ignoreDependencies, schemaAsAttach, skipEmptyTables)); err != nil {
			return errors.Wrap(err, "embedded ON CLUSTER workers")
		}
	}

	prologue, err := b.restorePrologue(ctx, backupName, tablePattern, partitions, skipProjections, schemaOnly, dataOnly, dropExists, ignoreDependencies, restoreRBAC, rbacOnly, restoreConfigs, configsOnly, restoreNamedCollections, namedCollectionsOnly, resume, schemaAsAttach, skipEmptyTables, doRestoreData, false)
	if err != nil {
		return err
	}
	if prologue.closeDst {
		defer func() {
			if err := b.dst.Close(ctx); err != nil {
				log.Warn().Msgf("can't close BackupDestination error: %v", err)
			}
		}()
	}
	if prologue.closeResumableState {
		defer b.resumableState.Close()
	}
	if prologue.done {
		return nil
	}
	version := prologue.version
	disks := prologue.disks
	backupMetadata := prologue.backupMetadata
	metadataPath := prologue.metadataPath
	tablePattern = prologue.tablePattern
	tablesForRestore := prologue.tablesForRestore
	existingTablesSnapshot := prologue.existingTablesSnapshot
	// RestoreData reads all tables by tablePattern from an empty list, https://github.com/Altinity/clickhouse-backup/issues/1181
	allDataSkipped := len(tablesForRestore) > 0 && len(prologue.dataTablesForRestore) == 0
	if (dataOnly || (schemaOnly == dataOnly)) && !allDataSkipped {
		restoreErr := b.RestoreData(ctx, backupName, backupMetadata, dataOnly, metadataPath, tablePattern, partitions, skipProjections, disks, version, replicatedCopyToDetached, prologue.dataTablesForRestore, existingTablesSnapshot)
		// https://github.com/Altinity/clickhouse-backup/issues/1120
		b.finishKafkaKeeperHolds(ctx, tablesForRestore, restoreErr)
		if restoreErr != nil {
			return errors.Wrap(restoreErr, "RestoreData")
		}
	}
	//clean partially downloaded requiredBackup
	if backupMetadata.RequiredBackup != "" {
		if err = b.cleanPartialRequiredBackup(ctx, disks, backupMetadata.BackupName); err != nil {
			return errors.Wrap(err, "cleanPartialRequiredBackup")
		}
	}

	log.Info().Fields(map[string]interface{}{
		"operation": "restore",
		"duration":  utils.HumanizeDuration(time.Since(startRestore)),
		"version":   backupVersion,
	}).Msg("done")
	return nil
}

// restorePrologueResult holds the state produced by restorePrologue which RestoreData and the rest of Restore need
type restorePrologueResult struct {
	// done means the restore is complete (dry-run, rbac/configs/named collections only, empty backup), nothing more to do
	done bool
	// closeDst/closeResumableState tell the caller which resources restorePrologue opened and must be closed
	closeDst            bool
	closeResumableState bool
	version             int
	disks               []clickhouse.Disk
	backupMetadata      metadata.BackupMetadata
	metadataPath        string
	// tablePattern is normalized to "*" when empty
	tablePattern           string
	tablesForRestore       ListOfTables
	existingTablesSnapshot []clickhouse.Table
	// dataTablesForRestore is tablesForRestore without the tables whose data is restored on another node,
	// https://github.com/Altinity/clickhouse-backup/issues/1181
	dataTablesForRestore ListOfTables
}

// objectDiskRestoreReason - why restoring the data of this backup needs a remote destination, "" when it doesn't.
// Object disk parts are copied from the backup prefix of the remote storage, so the destination is required when
// the data lands on an object disk. Both independent causes are reported, neither one hides the other:
//   - the target server already has an object disk, the backup data can be restored onto it,
//   - the backup records an object disk which is missing from `system.disks`. A `SETTINGS disk = disk(...)` disk
//     is registered by clickhouse-server together with the table, so it cannot exist before the schema is restored
//     and the backup metadata is the only way to see it in advance,
//     https://github.com/Altinity/clickhouse-backup/issues/943. An object disk which simply no longer exists on
//     the target is indistinguishable here and is treated the same way.
//
// A local-only restore of a backup without any object disk matches neither cause and never opens a connection.
func (b *Backuper) objectDiskRestoreReason(disks []clickhouse.Disk, backupMetadata metadata.BackupMetadata) string {
	localObjectDisks := make([]string, 0, len(disks))
	for _, d := range disks {
		if b.isDiskTypeObject(d.Type) {
			localObjectDisks = append(localObjectDisks, fmt.Sprintf("%s(%s)", d.Name, d.Type))
		}
	}
	// map iteration order is random, keep the reported disks stable for the same backup
	backupDiskNames := make([]string, 0, len(backupMetadata.DiskTypes))
	for diskName := range backupMetadata.DiskTypes {
		backupDiskNames = append(backupDiskNames, diskName)
	}
	sort.Strings(backupDiskNames)
	missingObjectDisks := make([]string, 0, len(backupDiskNames))
	for _, diskName := range backupDiskNames {
		diskType := backupMetadata.DiskTypes[diskName]
		if b.findDiskByName(disks, diskName) == nil && b.isDiskTypeObject(diskType) {
			missingObjectDisks = append(missingObjectDisks, fmt.Sprintf("%s(%s)", diskName, diskType))
		}
	}
	reasons := make([]string, 0, 2)
	if len(localObjectDisks) > 0 {
		sort.Strings(localObjectDisks)
		reasons = append(reasons, fmt.Sprintf("local object disks in system.disks [%s]", strings.Join(localObjectDisks, ", ")))
	}
	if len(missingObjectDisks) > 0 {
		reasons = append(reasons, fmt.Sprintf("backup object disks missing in system.disks [%s]", strings.Join(missingObjectDisks, ", ")))
	}
	return strings.Join(reasons, "; ")
}

// restorePrologue performs everything Restore does before RestoreData: version and disks checks, backup metadata
// read, rbac/configs/named collections restore, remote destination and resumable state init, table list resolution,
// RestoreSchema, dropExistPartitions and waitForObjectStorageCleanup,
// reuseResumableState=true (restore_remote --streaming) keeps the already open b.resumableState instead of opening `restore.state2`

func (b *Backuper) restorePrologue(ctx context.Context, backupName, tablePattern string, partitions, skipProjections []string, schemaOnly, dataOnly, dropExists, ignoreDependencies, restoreRBAC, rbacOnly, restoreConfigs, configsOnly, restoreNamedCollections, namedCollectionsOnly, resume, schemaAsAttach, skipEmptyTables, doRestoreData, reuseResumableState bool) (result *restorePrologueResult, err error) {
	result = &restorePrologueResult{}
	closeDst, closeResumableState := false, false
	// on error close what was opened here, on success the caller owns b.dst and b.resumableState
	defer func() {
		if err == nil {
			return
		}
		if closeResumableState {
			b.resumableState.Close()
		}
		if closeDst {
			if closeErr := b.dst.Close(ctx); closeErr != nil {
				log.Warn().Msgf("can't close BackupDestination error: %v", closeErr)
			}
		}
	}()
	version, versionErr := b.ch.GetVersion(ctx)
	if versionErr != nil {
		return nil, errors.Wrap(versionErr, "ch.GetVersion")
	}
	if version < 24003000 && skipProjections != nil && len(skipProjections) > 0 {
		return nil, errors.New("backup with skip-projections can restore only in 24.3+")
	}
	// https://github.com/Altinity/clickhouse-backup/issues/868
	if schemaAsAttach && b.cfg.General.RestoreSchemaOnCluster != "" {
		return nil, errors.New("can't apply `--restore-schema-as-attach` and config `retore_schema_on_cluster` together")
	}

	if backupName == "" {
		localBackups, listErr := b.CollectLocalBackups(ctx, "all")
		if listErr != nil {
			log.Warn().Msgf("CollectLocalBackups return error: %v", listErr)
		}
		_ = b.PrintBackup(localBackups, "text")
		return nil, errors.New("select backup for restore")
	}
	disks, err := b.ch.GetDisks(ctx, true)
	if err != nil {
		return nil, errors.Wrap(err, "ch.GetDisks")
	}
	b.DefaultDataPath, err = b.ch.GetDefaultPath(disks)
	if err != nil {
		log.Warn().Msgf("%v", err)
		return nil, ErrUnknownClickhouseDataPath
	}
	//if b.cfg.General.RestoreSchemaOnCluster != "" && version < 22000000 {
	//	if b.cfg.General.RestoreSchemaOnCluster, err = b.ch.ApplyMacros(ctx, b.cfg.General.RestoreSchemaOnCluster); err != nil {
	//		log.Warn().Msgf("%v", err)
	//		return err
	//	}
	//}
	b.adjustResumeFlag(resume)
	backupMetafileLocalPaths := []string{path.Join(b.DefaultDataPath, "backup", backupName, "metadata.json")}
	var backupMetadataBody []byte
	b.EmbeddedBackupDataPath, err = b.ch.GetEmbeddedBackupPath(disks)
	if err == nil && b.EmbeddedBackupDataPath != "" {
		backupMetafileLocalPaths = append(backupMetafileLocalPaths, path.Join(b.EmbeddedBackupDataPath, backupName, "metadata.json"))
	} else if b.cfg.ClickHouse.UseEmbeddedBackupRestore && b.cfg.ClickHouse.EmbeddedBackupDisk == "" {
		b.EmbeddedBackupDataPath = b.DefaultDataPath
	} else if err != nil {
		return nil, errors.Wrap(err, "ch.GetEmbeddedBackupPath")
	}
	// backup could be created with --env CLICKHOUSE_USE_EMBEDDED_BACKUP_RESTORE=1, https://github.com/Altinity/clickhouse-backup/issues/1671
	if !b.cfg.ClickHouse.UseEmbeddedBackupRestore {
		backupMetafileLocalPaths = append(backupMetafileLocalPaths, path.Join(b.embeddedBackupDataPath(disks), backupName, "metadata.json"))
	}
	for _, metadataPath := range backupMetafileLocalPaths {
		backupMetadataBody, err = os.ReadFile(metadataPath)
		if err == nil {
			break
		}
	}
	if err != nil {
		return nil, errors.Wrap(err, "read backup metadata file")
	}
	backupMetadata := metadata.BackupMetadata{}
	if err := json.Unmarshal(backupMetadataBody, &backupMetadata); err != nil {
		return nil, errors.Wrap(err, "unmarshal backup metadata")
	}
	b.isEmbedded = b.setEmbeddedBackupDataPathByTags(backupMetadata.Tags, disks)
	if doRestoreData {
		if err = b.checkDisksConsistency(disks, b.isEmbedded); err != nil {
			return nil, err
		}
	}
	if b.isEmbedded {
		if err = b.resolveEmbeddedClusterShardReplica(ctx); err != nil {
			return nil, errors.Wrap(err, "resolveEmbeddedClusterShardReplica")
		}
		b.applyEmbeddedClusterLayout(&backupMetadata)
	}
	if b.cfg.ClickHouse.SkipRestoreNonShardedReplicatedTables && (b.isEmbedded || b.cfg.ClickHouse.UseEmbeddedBackupRestore) {
		return nil, errors.New("skip_restore_non_sharded_replicated_tables is not supported with embedded BACKUP/RESTORE, see https://github.com/Altinity/clickhouse-backup/issues/1181")
	}

	// report what would be restored before the first side effect, no CREATE/DROP DATABASE, no RBAC,
	// configs and named collections restore, no clickhouse-server restart, no resumable state,
	// https://github.com/Altinity/clickhouse-backup/issues/1012
	if b.DryRun {
		result.done = true
		return result, b.dryRunRestore(ctx, backupName, backupMetadata, disks, tablePattern, partitions, schemaOnly, dataOnly, dropExists, rbacOnly, configsOnly, namedCollectionsOnly, restoreRBAC, restoreConfigs, restoreNamedCollections, skipEmptyTables)
	}

	metadataPath := b.localMetadataDir(path.Join(b.DefaultDataPath, "backup", backupName))
	if b.isEmbedded && b.cfg.ClickHouse.EmbeddedBackupDisk != "" {
		metadataPath = b.localMetadataDir(path.Join(b.EmbeddedBackupDataPath, backupName))
	}
	// resolved before DROP DATABASE, so a missing cluster can't fail the restore after the drop,
	// https://github.com/Altinity/clickhouse-backup/issues/1181
	var skipDataTables map[metadata.TableTitle]struct{}
	if doRestoreData && len(backupMetadata.Tables) > 0 && !rbacOnly && !configsOnly && !namedCollectionsOnly {
		if skipDataTables, err = b.getNonShardedReplicatedTablesSkipDataByPattern(ctx, backupName, metadataPath, tablePattern, dropExists, partitions); err != nil {
			return nil, err
		}
	}

	if (schemaOnly || doRestoreData) && !b.embeddedClusterWorkerSkipsDDL() {
		for _, database := range backupMetadata.Databases {
			targetDB := database.Name
			if !IsInformationSchema(targetDB) {
				if err = b.restoreEmptyDatabase(ctx, targetDB, tablePattern, database, dropExists, schemaOnly, ignoreDependencies, version); err != nil {
					return nil, errors.Wrap(err, "restoreEmptyDatabase")
				}
			}
		}
	}
	if len(backupMetadata.Tables) == 0 {
		// corner cases for https://github.com/Altinity/clickhouse-backup/issues/832
		if !restoreRBAC && !rbacOnly && !restoreConfigs && !configsOnly && !restoreNamedCollections && !namedCollectionsOnly {
			if !b.cfg.General.AllowEmptyBackups {
				err = errors.Errorf("'%s' doesn't contains tables for restore, if you need it, you can setup `allow_empty_backups: true` in `general` config section", backupName)
				log.Error().Msgf("%v", err)
				return nil, err
			}
			log.Warn().Msgf("'%s' doesn't contains tables for restore", backupName)
			result.done = true
			return result, nil
		}
	}
	needRestart := false
	if rbacOnly || restoreRBAC {
		if err := b.restoreRBAC(ctx, backupName, disks, version, dropExists); err != nil {
			return nil, errors.Wrap(err, "restoreRBAC")
		}
		log.Info().Msgf("RBAC successfully restored")
		needRestart = true
	}
	if configsOnly || restoreConfigs {
		if err := b.restoreConfigs(backupName, disks); err != nil {
			return nil, errors.Wrap(err, "restoreConfigs")
		}
		log.Info().Msgf("CONFIGS successfully restored")
		needRestart = true
	}
	if namedCollectionsOnly || restoreNamedCollections {
		if err := b.restoreNamedCollections(backupName); err != nil {
			return nil, errors.Wrap(err, "restoreNamedCollections")
		}
		log.Info().Msgf("NAMED COLLECTIONS successfully restored")
	}

	if needRestart {
		if err := b.restartClickHouse(ctx, backupName); err != nil {
			return nil, errors.Wrap(err, "restartClickHouse")
		}
	}
	if rbacOnly || configsOnly || namedCollectionsOnly {
		result.done = true
		return result, nil
	}
	// rbacOnly, configsOnly and namedCollectionsOnly already returned above, so `--schema` is the only way to
	// reach this point without restoring data, and a schema restore never reads object disk data
	dstReason := ""
	if b.cfg.General.RemoteStorage != "custom" {
		switch {
		case backupMetadata.RequiredBackup != "":
			dstReason = fmt.Sprintf("backup requires %s", backupMetadata.RequiredBackup)
		case b.isEmbedded && b.cfg.ClickHouse.EmbeddedBackupDisk == "":
			dstReason = "embedded backup without `embedded_backup_disk`"
		case doRestoreData:
			dstReason = b.objectDiskRestoreReason(disks, backupMetadata)
		}
	}
	if dstReason != "" {
		if b.dst, err = storage.NewBackupDestination(ctx, b.cfg, b.ch, backupName); err != nil {
			return nil, errors.Wrap(err, "storage.NewBackupDestination")
		}
		log.Info().Msgf("restore opens the %s remote destination, reason: %s", b.dst.Kind(), dstReason)
		if err = b.dst.Connect(ctx); err != nil {
			return nil, errors.Wrapf(err, "BackupDestination for embedded or object disk: can't connect to %s", b.dst.Kind())
		}
		closeDst = true
		if b.resume && !reuseResumableState {
			needClean := "false"
			if dropExists || !dataOnly {
				needClean = fmt.Sprintf("true.%d", rand.Uint64())
			}
			b.resumableState = resumable.NewState(b.GetStateDir(), backupName, "restore", map[string]interface{}{
				"configHash":   resumableConfigHash(b.cfg, "restore"),
				"tablePattern": tablePattern,
				"partitions":   partitions,
				"schemaOnly":   schemaOnly,
				"dataOnly":     dataOnly,
				"dropExists":   dropExists,
				"needClean":    needClean,
				// https://github.com/Altinity/clickhouse-backup/issues/1181
				"skipRestoreNonShardedReplicatedTables": b.cfg.ClickHouse.SkipRestoreNonShardedReplicatedTables,
				// https://github.com/Altinity/clickhouse-backup/issues/1010
				"databaseMapping": restoreMappingParam(b.cfg.General.RestoreDatabaseMapping),
				"tableMapping":    restoreMappingParam(b.cfg.General.RestoreTableMapping),
			})
			closeResumableState = true
		}
	}
	var tablesForRestore ListOfTables
	var partitionsNames map[metadata.TableTitle][]string
	if tablePattern == "" {
		tablePattern = "*"
	}

	tablesForRestore, partitionsNames, err = b.getTablesForRestoreLocal(ctx, backupName, metadataPath, tablePattern, dropExists, partitions)
	if err != nil {
		return nil, errors.Wrap(err, "getTablesForRestoreLocal")
	}

	// Filter tables based on skip-empty-tables and partitions
	// https://github.com/Altinity/clickhouse-backup/issues/1265
	if skipEmptyTables {
		tablesForRestore = b.filterEmptyTables(tablesForRestore)
		if len(tablesForRestore) == 0 {
			log.Info().Msg("all tables are empty, nothing to restore with --skip-empty-tables")
			result.done = true
			return result, nil
		}
	}
	// After partition filtering, skip tables that don't have any selected partitions
	if len(partitions) > 0 {
		tablesForRestore = b.filterTablesWithoutPartitions(tablesForRestore, partitionsNames)
		if len(tablesForRestore) == 0 {
			log.Info().Msg("no tables have matching partitions, nothing to restore")
			result.done = true
			return result, nil
		}
	}

	// https://github.com/Altinity/clickhouse-backup/issues/1181
	dataTablesForRestore := excludeTables(tablesForRestore, skipDataTables)

	// Capture existing tables BEFORE RestoreSchema potentially drops them (with --rm flag)
	// This is needed for determineTablesForObjectDiskKeyRewrite to detect existing object disk tables
	// https://github.com/Altinity/clickhouse-backup/issues/1265
	var existingTablesSnapshot []clickhouse.Table
	if doRestoreData && (dropExists || (schemaOnly == dataOnly)) {
		tmpTablePattern := tablePattern
		if len(b.cfg.General.RestoreDatabaseMapping) > 0 {
			tmpTablePattern = b.changeTablePatternFromRestoreMapping(tmpTablePattern, "database")
		}
		if len(b.cfg.General.RestoreTableMapping) > 0 {
			tmpTablePattern = b.changeTablePatternFromRestoreMapping(tmpTablePattern, "table")
		}
		existingTablesSnapshot, err = b.ch.GetTables(ctx, tmpTablePattern)
		if err != nil {
			return nil, errors.Wrap(err, "ch.GetTables for existing tables snapshot")
		}
	}

	// do not create UDF when use --data, --rbac-only, --configs-only flags, https://github.com/Altinity/clickhouse-backup/issues/697
	// create UDF before tables, DEFAULT expressions and materialized views could use it, https://github.com/Altinity/clickhouse-backup/issues/1636
	if (schemaOnly || (schemaOnly == dataOnly)) && !b.embeddedClusterWorkerSkipsDDL() {
		if err = b.restoreFunctions(ctx, backupMetadata, dropExists); err != nil {
			return nil, errors.Wrap(err, "restoreFunctions")
		}
	}
	if schemaOnly || dropExists || (schemaOnly == dataOnly) {
		// Safety check: prevent accidental data loss when restore_schema_on_cluster is set
		// via config but RESTORE_SCHEMA_ON_CLUSTER env var is empty, and --rm/--drop is not provided.
		// https://github.com/Altinity/clickhouse-backup/issues/1325
		if !dropExists && !b.resume && b.cfg.General.RestoreSchemaOnCluster != "" && os.Getenv("RESTORE_SCHEMA_ON_CLUSTER") == "" && !b.EmbeddedOnClusterWorker {
			if err = b.checkClusterTablesHaveDataBeforeDrop(ctx, tablesForRestore, version); err != nil {
				return nil, errors.Wrap(err, "checkClusterTablesHaveDataBeforeDrop")
			}
		}
		if err = b.RestoreSchema(ctx, backupName, backupMetadata, disks, tablesForRestore, ignoreDependencies, version, schemaAsAttach); err != nil {
			// https://github.com/Altinity/clickhouse-backup/issues/1120
			b.warnKafkaKeeperHeldLocks(backupName, "schema restore failed")
			return nil, errors.Wrap(err, "RestoreSchema")
		}
		// https://github.com/Altinity/clickhouse-backup/issues/1120
		if schemaOnly && !dataOnly {
			b.warnKafkaKeeperHeldLocks(backupName, "schema only restore")
		}
	}
	// https://github.com/Altinity/clickhouse-backup/issues/756
	if dataOnly && !schemaOnly && len(partitions) > 0 {
		// DROP PARTITION of a replicated table is replicated, the skipped tables keep the data restored on another node
		if err = b.dropExistPartitions(ctx, dataTablesForRestore, partitionsNames, partitions, version); err != nil {
			return nil, errors.Wrap(err, "dropExistPartitions")
		}

	}
	if dataOnly || (schemaOnly == dataOnly) {
		if waitErr := b.waitForObjectStorageCleanup(ctx, disks, version); waitErr != nil {
			return nil, errors.Wrap(waitErr, "waitForObjectStorageCleanup")
		}
	}
	result.closeDst = closeDst
	result.closeResumableState = closeResumableState
	result.version = version
	result.disks = disks
	result.backupMetadata = backupMetadata
	result.metadataPath = metadataPath
	result.tablePattern = tablePattern
	result.tablesForRestore = tablesForRestore
	result.dataTablesForRestore = dataTablesForRestore
	result.existingTablesSnapshot = existingTablesSnapshot
	return result, nil
}

func (b *Backuper) getTablesForRestoreLocal(ctx context.Context, backupName string, metadataPath string, tablePattern string, dropTable bool, partitions []string) (ListOfTables, map[metadata.TableTitle][]string, error) {
	var tablesForRestore ListOfTables
	var partitionsNames map[metadata.TableTitle][]string
	info, err := os.Stat(metadataPath)
	// corner cases for https://github.com/Altinity/clickhouse-backup/issues/832
	if err != nil {
		if !b.cfg.General.AllowEmptyBackups {
			return nil, nil, errors.Wrap(err, "stat metadata path")
		}
		if !os.IsNotExist(err) {
			return nil, nil, errors.Wrap(err, "stat metadata path")
		}
		return nil, nil, nil
	}
	if !info.IsDir() {
		return nil, nil, errors.Errorf("%s is not a dir", metadataPath)
	}
	tablesForRestore, partitionsNames, err = b.getTableListByPatternLocal(ctx, metadataPath, tablePattern, dropTable, partitions)
	if err != nil {
		return nil, nil, errors.Wrap(err, "getTableListByPatternLocal")
	}
	// if restore-database-mapping is specified, create database in mapping rules instead of in backup files.
	if len(b.cfg.General.RestoreDatabaseMapping) > 0 {
		err = changeTableQueryToAdjustDatabaseMapping(&tablesForRestore, b.cfg.General.RestoreDatabaseMapping)
		if err != nil {
			return nil, nil, errors.Wrap(err, "changeTableQueryToAdjustDatabaseMapping")
		}
		partitionsNames, err = changePartitionsToAdjustDatabaseMapping(partitionsNames, b.cfg.General.RestoreDatabaseMapping)
		if err != nil {
			return nil, nil, errors.Wrap(err, "changePartitionsToAdjustDatabaseMapping")
		}
	}

	// if restore-table-mapping is specified, create table in mapping rules instead of in backup files.
	// https://github.com/Altinity/clickhouse-backup/issues/937
	if len(b.cfg.General.RestoreTableMapping) > 0 {
		err = changeTableQueryToAdjustTableMapping(&tablesForRestore, b.cfg.General.RestoreTableMapping)
		if err != nil {
			return nil, nil, errors.Wrap(err, "changeTableQueryToAdjustTableMapping")
		}
		partitionsNames, err = changePartitionsToAdjustTableMapping(partitionsNames, b.cfg.General.RestoreTableMapping)
		if err != nil {
			return nil, nil, errors.Wrap(err, "changePartitionsToAdjustTableMapping")
		}
	}

	if len(tablesForRestore) == 0 {
		return nil, nil, errors.Errorf("not found schemas by %s in %s, also check skip_tables and skip_table_engines setting", tablePattern, backupName)
	}
	return tablesForRestore, partitionsNames, nil
}

func (b *Backuper) restartClickHouse(ctx context.Context, backupName string) error {
	log.Warn().Msgf("%s contains `access` or `configs` directory, so we need exec %s", backupName, b.ch.Config.RestartCommand)
	for _, cmd := range strings.Split(b.ch.Config.RestartCommand, ";") {
		cmd = strings.Trim(cmd, " \t\r\n")
		if strings.HasPrefix(cmd, "sql:") {
			cmd = strings.TrimPrefix(cmd, "sql:")
			if err := b.ch.QueryContext(ctx, cmd); err != nil {
				log.Warn().Msgf("restart sql: %s, error: %v", cmd, err)
			}
		}
		if strings.HasPrefix(cmd, "exec:") {
			cmd = strings.TrimPrefix(cmd, "exec:")
			if err := b.executeShellCommandWithTimeout(ctx, cmd); err != nil {
				return errors.Wrap(err, "executeShellCommandWithTimeout")
			}
		}
	}
	b.ch.Close()
	closeCtx, cancel := context.WithTimeout(ctx, 300*time.Second)
	defer cancel()

	// Wait for ClickHouse to fully stop before attempting reconnect
	time.Sleep(5 * time.Second)

breakByReconnect:
	for i := 1; i <= 120; i++ {
		select {
		case <-closeCtx.Done():
			return errors.Errorf("reconnect after '%s' timeout exceeded", b.ch.Config.RestartCommand)
		default:
			if err := b.ch.Connect(); err == nil {
				// Use a short per-query timeout, not the outer closeCtx which may be nearly expired
				selectCtx, selectCancel := context.WithTimeout(ctx, 5*time.Second)
				err = b.ch.QueryContext(selectCtx, "SELECT 1")
				selectCancel()
				if err == nil {
					break breakByReconnect
				}
				b.ch.Close()
				log.Warn().Msgf("reconnect: SELECT 1 failed after connect: %v", err)
			}
			log.Info().Msg("wait 3 seconds")
			time.Sleep(3 * time.Second)
		}
	}
	return nil
}

func (b *Backuper) executeShellCommandWithTimeout(ctx context.Context, cmd string) error {
	shellCmd, err := shellwords.Parse(cmd)
	if err != nil {
		return errors.Wrap(err, "shellwords.Parse")
	}
	shellCtx, shellCancel := context.WithTimeout(ctx, 180*time.Second)
	defer shellCancel()
	log.Info().Msgf("run %s", cmd)
	var out []byte
	if len(shellCmd) > 1 {
		out, err = exec.CommandContext(shellCtx, shellCmd[0], shellCmd[1:]...).CombinedOutput()
	} else {
		out, err = exec.CommandContext(shellCtx, shellCmd[0]).CombinedOutput()
	}
	log.Debug().Msg(string(out))
	if err != nil {
		log.Warn().Msgf("restart exec: %s, error: %v", cmd, err)
	}
	return nil
}

var CreateDatabaseRE = regexp.MustCompile(`(?m)^CREATE DATABASE (\s*)(\S+)(\s*)(.*)`)

func dropDatabaseQuery(targetDB, onCluster string, ignoreDependencies bool, version int, liftSizeLimit bool) string {
	if onCluster != "" {
		onCluster = fmt.Sprintf(" ON CLUSTER '%s'", onCluster)
	}
	// https://github.com/Altinity/clickhouse-backup/issues/651
	var settings []string
	if ignoreDependencies && version >= 21012000 {
		settings = append(settings, "check_table_dependencies=0")
	}
	if liftSizeLimit {
		settings = append(settings, "max_table_size_to_drop=0")
	}
	settingsSQL := ""
	if len(settings) > 0 {
		settingsSQL = "SETTINGS " + strings.Join(settings, ", ")
	}
	syncSQL := ""
	if version > 20011000 {
		syncSQL = "SYNC"
	}
	return fmt.Sprintf("DROP DATABASE IF EXISTS `%s` %s %s %s", targetDB, onCluster, syncSQL, settingsSQL)
}

func (b *Backuper) restoreEmptyDatabase(ctx context.Context, targetDB, tablePattern string, database metadata.DatabasesMeta, dropTable, schemaOnly, ignoreDependencies bool, version int) error {
	// https://github.com/Altinity/clickhouse-backup/issues/583
	// https://github.com/Altinity/clickhouse-backup/issues/663
	if ShallSkipDatabase(b.cfg, targetDB, tablePattern) {
		return nil
	}

	isMapped := false
	if targetDB, isMapped = b.cfg.General.RestoreDatabaseMapping[database.Name]; !isMapped {
		targetDB = database.Name
	}

	// https://github.com/Altinity/clickhouse-backup/issues/514
	// local DROP DATABASE for ENGINE=Replicated removes only current replica, CREATE DATABASE adds it again and the replica
	// recovers from database DDL log concurrently with following DROP/CREATE TABLE, tables are dropped later in dropExistsTables
	// and these DROP TABLE are replicated, https://github.com/Altinity/clickhouse-backup/issues/1611
	if schemaOnly && dropTable && (b.cfg.General.RestoreSchemaOnCluster != "" || !strings.HasPrefix(database.Engine, "Replicated")) {
		if err := b.ch.DropWithoutSizeLimit(ctx, version, b.DefaultDataPath, func(liftSizeLimit bool) string {
			return dropDatabaseQuery(targetDB, b.cfg.General.RestoreSchemaOnCluster, ignoreDependencies, version, liftSizeLimit)
		}); err != nil {
			return errors.Wrap(err, "drop database")
		}

	}
	matches := CreateDatabaseRE.FindAllStringSubmatch(database.Query, -1)
	databaseEngine := ""
	if len(matches) == 1 && len(matches[0]) == 5 {
		databaseEngine = strings.Replace(matches[0][4], database.Name, targetDB, -1)
	}
	substitution := fmt.Sprintf("CREATE DATABASE IF NOT EXISTS ${1}`%s`${3}%s", targetDB, databaseEngine)
	createSQL := CreateDatabaseRE.ReplaceAllString(database.Query, substitution)
	if err := b.ch.CreateDatabaseFromQuery(ctx, createSQL, b.cfg.General.RestoreSchemaOnCluster); err != nil {
		return errors.Wrap(err, "CreateDatabaseFromQuery")
	}
	return nil
}

func (b *Backuper) prepareRestoreMapping(objectMapping []string, objectType string) error {
	if objectType != "database" && objectType != "table" {
		return errors.New("objectType must be one of `database` or `table`")
	}
	for i := 0; i < len(objectMapping); i++ {
		splitByCommas := strings.Split(objectMapping[i], ",")
		for _, m := range splitByCommas {
			splitByColon := strings.Split(m, ":")
			if len(splitByColon) != 2 {
				objectTypeTitleCase := cases.Title(language.Und).String(objectType)
				return errors.Errorf("restore-%s-mapping %s should only have src%s:destination%s format for each map rule", objectType, m, objectTypeTitleCase, objectTypeTitleCase)
			}
			if objectType == "database" {
				b.cfg.General.RestoreDatabaseMapping[splitByColon[0]] = splitByColon[1]
			} else {
				b.cfg.General.RestoreTableMapping[splitByColon[0]] = splitByColon[1]
			}
		}
	}
	return nil
}

// splitUserDirectories - split system.user_directories rows to writable `local_directory` and `replicated` ones,
// look https://github.com/Altinity/clickhouse-backup/issues/881
func (b *Backuper) splitUserDirectories(ctx context.Context) (bool, []clickhouse.UserDirectory) {
	userDirectories, err := b.ch.GetUserDirectories(ctx)
	if err != nil {
		// keep the legacy behavior, when system.user_directories is not readable assume a local directory
		log.Warn().Msgf("can't get system.user_directories, assume `local_directory`, error: %v", err)
		return true, nil
	}
	hasLocal := false
	replicatedUserDirectories := make([]clickhouse.UserDirectory, 0)
	for _, userDirectory := range userDirectories {
		switch userDirectory.Type {
		case "local_directory", "local directory":
			hasLocal = true
		case "replicated":
			replicatedUserDirectories = append(replicatedUserDirectories, userDirectory)
		}
	}
	return hasLocal, replicatedUserDirectories
}

// restoreRBAC - copy backup_name>/rbac folder to access_data_path
func (b *Backuper) restoreRBAC(ctx context.Context, backupName string, disks []clickhouse.Disk, version int, dropExists bool) error {
	accessPath, err := b.ch.GetAccessManagementPath(ctx, nil)
	if err != nil {
		return errors.Wrap(err, "GetAccessManagementPath")
	}
	backupAccessPath := path.Join(b.DefaultDataPath, "backup", backupName, "access")
	if _, statErr := os.Stat(backupAccessPath); os.IsNotExist(statErr) {
		log.Debug().Msgf("backup access path %s doesn't exist, skip RBAC restore", backupAccessPath)
		return nil
	}
	sqlFiles, err := filepath.Glob(path.Join(backupAccessPath, "*.sql"))
	if err != nil {
		return errors.Wrap(err, "glob backup access *.sql")
	}
	jsonLFiles, err := filepath.Glob(path.Join(backupAccessPath, "*.jsonl"))
	if err != nil {
		return errors.Wrap(err, "glob backup access *.jsonl")
	}
	if len(sqlFiles) == 0 && len(jsonLFiles) == 0 {
		log.Debug().Msgf("backup access path %s doesn't contain RBAC objects, skip RBAC restore", backupAccessPath)
		return nil
	}

	// https://github.com/Altinity/clickhouse-backup/issues/881
	hasLocalUserDirectory, replicatedUserDirectories := b.splitUserDirectories(ctx)
	hasReplicatedUserDirectory := len(replicatedUserDirectories) > 0
	if !hasLocalUserDirectory && !hasReplicatedUserDirectory {
		return errors.Errorf(
			"backup %s contains RBAC objects, but system.user_directories doesn't contain writable `local_directory` or `replicated` user directory, RBAC restore is impossible",
			backupName,
		)
	}
	var k *keeper.Keeper
	if hasReplicatedUserDirectory {
		k = &keeper.Keeper{}
		if connErr := k.Connect(ctx, b.ch); connErr != nil {
			return errors.Wrap(connErr, "but can't connect to keeper")
		}
		defer k.Close()
	}

	// https://github.com/Altinity/clickhouse-backup/issues/851
	ignoredSQLFiles, ignoredKeeperUuids, err := b.restoreRBACResolveAllConflicts(ctx, backupName, accessPath, version, k, hasLocalUserDirectory, replicatedUserDirectories, dropExists)
	if err != nil {
		return errors.Wrap(err, "restoreRBACResolveAllConflicts")
	}

	// both local directory and in keeper. Ignore duplicate RBAC objects
	// https://github.com/Altinity/clickhouse-backup/issues/1666
	if hasLocalUserDirectory != hasReplicatedUserDirectory {
		duplicatedSQLFiles, findErr := b.findRBACSQLFilesDuplicatedInKeeperDump(sqlFiles, jsonLFiles)
		if findErr != nil {
			return errors.Wrap(findErr, "findRBACSQLFilesDuplicatedInKeeperDump")
		}
		ignoredSQLFiles = append(ignoredSQLFiles, duplicatedSQLFiles...)
	}

	if hasLocalUserDirectory {
		// https://github.com/Altinity/clickhouse-backup/issues/1013
		skipPatterns := append([]string{"*.jsonl"}, ignoredSQLFiles...)
		if err = b.restoreBackupRelatedDir(backupName, "access", accessPath, disks, skipPatterns); err != nil && !os.IsNotExist(err) {
			return errors.Wrap(err, "restoreBackupRelatedDir for access")
		}
		// backup contains replicated RBAC objects, but target server has no `replicated` user directory,
		// https://github.com/Altinity/clickhouse-backup/issues/881
		if !hasReplicatedUserDirectory {
			for _, jsonLFile := range jsonLFiles {
				converted, convertErr := b.convertKeeperDumpToLocalSQL(jsonLFile, accessPath, ignoredKeeperUuids, disks)
				if convertErr != nil {
					return errors.Wrap(convertErr, "convertKeeperDumpToLocalSQL")
				}
				log.Info().Msgf("converted %d replicated RBAC objects from %s to %s/*.sql", converted, jsonLFile, accessPath)
			}
		}
		markFile := path.Join(accessPath, "need_rebuild_lists.mark")
		log.Info().Msgf("create %s for properly rebuild RBAC after restart clickhouse-server", markFile)
		file, err := os.Create(markFile)
		if err != nil {
			return errors.Wrap(err, "create need_rebuild_lists.mark")
		}
		_ = file.Close()
		_ = filesystemhelper.Chown(markFile, b.ch, disks, false)
		listFilesPattern := path.Join(accessPath, "*.list")
		log.Info().Msgf("remove %s for properly rebuild RBAC after restart clickhouse-server", listFilesPattern)
		if listFiles, err := filepathx.Glob(listFilesPattern); err != nil {
			return errors.Wrap(err, "glob list files")
		} else {
			for _, f := range listFiles {
				if err := os.Remove(f); err != nil {
					return errors.Wrap(err, "remove list file")
				}
			}
		}
	}

	if hasReplicatedUserDirectory {
		if err = b.restoreRBACReplicated(backupName, "access", k, replicatedUserDirectories, ignoredKeeperUuids); err != nil && !os.IsNotExist(err) {
			return errors.Wrap(err, "restoreRBACReplicated")
		}
		// backup contains local RBAC objects, but target server has no `local_directory` user directory,
		// https://github.com/Altinity/clickhouse-backup/issues/881
		if !hasLocalUserDirectory && len(sqlFiles) > 0 {
			replicatedAccessPath, getAccessErr := k.GetReplicatedAccessPath(replicatedUserDirectories[0].Name)
			if getAccessErr != nil {
				return errors.Wrap(getAccessErr, "GetReplicatedAccessPath")
			}
			converted, convertErr := b.convertLocalSQLToKeeper(backupAccessPath, ignoredSQLFiles, k, replicatedAccessPath)
			if convertErr != nil {
				return errors.Wrap(convertErr, "convertLocalSQLToKeeper")
			}
			log.Info().Msgf("converted %d local RBAC *.sql objects from %s to keeper %s", converted, backupAccessPath, replicatedAccessPath)
		}
	}
	return nil
}

// restoreRBACResolveAllConflicts - resolve conflicts between backup and current RBAC objects,
// returns the list of backup access *.sql file names and keeper uuids which shall be ignored during restore,
// look https://github.com/Altinity/clickhouse-backup/issues/1013 for details
func (b *Backuper) restoreRBACResolveAllConflicts(ctx context.Context, backupName string, accessPath string, version int, k *keeper.Keeper, hasLocalUserDirectory bool, replicatedUserDirectories []clickhouse.UserDirectory, dropExists bool) ([]string, map[string]struct{}, error) {
	ignoredSQLFiles := make([]string, 0)
	ignoredKeeperUuids := make(map[string]struct{})
	backupAccessPath := path.Join(b.DefaultDataPath, "backup", backupName, "access")
	if _, statErr := os.Stat(backupAccessPath); os.IsNotExist(statErr) {
		log.Debug().Msgf("backup access path %s doesn't exist, skip RBAC restore", backupAccessPath)
		return ignoredSQLFiles, ignoredKeeperUuids, nil
	}

	walkErr := filepath.Walk(backupAccessPath, func(fPath string, fInfo fs.FileInfo, err error) error {
		if err != nil {
			return errors.Wrap(err, "walk backup access path")
		}
		if fInfo.IsDir() {
			return nil
		}
		if strings.HasSuffix(fPath, ".sql") {
			sql, readErr := os.ReadFile(fPath)
			if readErr != nil {
				return errors.Wrap(readErr, "ReadFile RBAC sql")
			}
			ignore, resolveErr := b.resolveRBACConflictIfExist(ctx, string(sql), accessPath, version, k, hasLocalUserDirectory, replicatedUserDirectories, dropExists)
			if resolveErr != nil {
				return errors.Wrap(resolveErr, "resolveRBACConflictIfExist for sql")
			}
			if ignore {
				ignoredSQLFiles = append(ignoredSQLFiles, filepath.Base(fPath))
			}
			log.Debug().Msgf("%s b.resolveRBACConflictIfExist(%s) no error", fPath, string(sql))
		}
		if strings.HasSuffix(fPath, ".jsonl") {
			walkDumpErr := keeper.WalkDumpFile(fPath, func(data keeper.DumpNode) error {
				if !strings.HasPrefix(data.Path, "uuid/") {
					return nil
				}
				ignore, resolveErr := b.resolveRBACConflictIfExist(ctx, string(data.Value), accessPath, version, k, hasLocalUserDirectory, replicatedUserDirectories, dropExists)
				if resolveErr != nil {
					return errors.Wrap(resolveErr, "resolveRBACConflictIfExist for jsonl")
				}
				if ignore {
					ignoredKeeperUuids[strings.TrimPrefix(data.Path, "uuid/")] = struct{}{}
				}
				log.Debug().Msgf("%s:%s b.resolveRBACConflictIfExist(%s) no error", fPath, data.Path, string(data.Value))
				return nil
			})
			if walkDumpErr != nil {
				return errors.Wrapf(walkDumpErr, "read RBAC jsonl %s", fPath)
			}
		}
		return nil
	})
	if !os.IsNotExist(walkErr) {
		return ignoredSQLFiles, ignoredKeeperUuids, errors.Wrap(walkErr, "walk backup access path")
	}
	return ignoredSQLFiles, ignoredKeeperUuids, nil
}

// resolveRBACConflictIfExist - returns true when the RBAC object from backup already exists
// and shall be ignored during restore (rbac_conflict_resolution: "ignore")
func (b *Backuper) resolveRBACConflictIfExist(ctx context.Context, sql string, accessPath string, version int, k *keeper.Keeper, hasLocalUserDirectory bool, replicatedUserDirectories []clickhouse.UserDirectory, dropExists bool) (bool, error) {
	kind, name, detectErr := b.detectRBACObject(sql)
	if detectErr != nil {
		return false, errors.Wrap(detectErr, "detectRBACObject")
	}
	if isExists, existsRBACType, existsRBACObjectIds := b.isRBACExists(ctx, kind, name, accessPath, version, k, hasLocalUserDirectory, replicatedUserDirectories); isExists {
		log.Warn().Msgf("RBAC object kind=%s, name=%s already present, will %s", kind, name, b.cfg.General.RBACConflictResolution)
		if b.cfg.General.RBACConflictResolution == "recreate" || dropExists {
			if dropErr := b.dropExistsRBAC(ctx, kind, name, accessPath, existsRBACType, existsRBACObjectIds, k); dropErr != nil {
				return false, errors.Wrap(dropErr, "dropExistsRBAC")
			}
			return false, nil
		}
		if b.cfg.General.RBACConflictResolution == "fail" {
			return false, errors.Errorf("RBAC object kind=%s, name=%s already present, fix current RBAC objects to resolve conflicts", kind, name)
		}
		if b.cfg.General.RBACConflictResolution == "ignore" {
			return true, nil
		}
	}
	return false, nil
}

func (b *Backuper) isRBACExists(ctx context.Context, kind string, name string, accessPath string, version int, k *keeper.Keeper, hasLocalUserDirectory bool, replicatedUserDirectories []clickhouse.UserDirectory) (bool, string, []string) {
	//search in sql system.users, system.quotas, system.row_policies, system.roles, system.settings_profiles
	if version > 22004000 {
		var rbacSystemTableNames = map[string]string{
			"ROLE":             "roles",
			"ROW POLICY":       "row_policies",
			"SETTINGS PROFILE": "settings_profiles",
			"QUOTA":            "quotas",
			"USER":             "users",
			"MASKING POLICY":   "masking_policies",
		}
		systemTable, systemTableExists := rbacSystemTableNames[kind]
		if !systemTableExists {
			log.Error().Msgf("unsupported RBAC object kind: %s", kind)
			return false, "", nil
		}
		isRBACExistsSQL := fmt.Sprintf("SELECT toString(id) AS id, name FROM `system`.`%s` WHERE name=? LIMIT 1", systemTable)
		existsRBACRow := make([]clickhouse.RBACObject, 0)
		if err := b.ch.SelectContext(ctx, &existsRBACRow, isRBACExistsSQL, name); err != nil {
			log.Warn().Msgf("RBAC object resolve failed, check SQL GRANTS or <access_management> settings for user which you use to connect to clickhouse-server, kind: %s, name: %s, error: %v", kind, name, err)
			return false, "", nil
		}
		if len(existsRBACRow) != 0 {
			return true, "sql", []string{existsRBACRow[0].Id}
		}
	}

	checkRBACExists := func(sql string) bool {
		existsKind, existsName, detectErr := b.detectRBACObject(sql)
		if detectErr != nil {
			log.Warn().Msgf("isRBACExists error: %v", detectErr)
			return false
		}
		if existsKind == kind && existsName == name {
			return true
		}
		return false
	}

	// search in local user directory, skip when server has no `local_directory` user directory,
	// otherwise dropExistsRBAC will remove files from a directory which clickhouse-server doesn't read,
	// look https://github.com/Altinity/clickhouse-backup/issues/881
	if sqlFiles, globErr := filepath.Glob(path.Join(accessPath, "*.sql")); !hasLocalUserDirectory {
		log.Debug().Msgf("skip search RBAC in %s, no `local_directory` in system.user_directories", accessPath)
	} else if globErr == nil {
		var existsRBACObjectIds []string
		for _, f := range sqlFiles {
			sql, readErr := os.ReadFile(f)
			if readErr != nil {
				log.Warn().Msgf("read %s error: %v", f, readErr)
				continue
			}
			if checkRBACExists(string(sql)) {
				existsRBACObjectIds = append(existsRBACObjectIds, strings.TrimSuffix(filepath.Base(f), filepath.Ext(f)))
			}
		}
		if len(existsRBACObjectIds) > 0 {
			return true, "local", existsRBACObjectIds
		}
	} else {
		log.Warn().Msgf("access/*.sql error: %v", globErr)
	}

	//search in keeper replicated user directory
	if k != nil && len(replicatedUserDirectories) > 0 {
		var existsObjectIds []string
		for _, userDirectory := range replicatedUserDirectories {
			replicatedAccessPath, getAccessErr := k.GetReplicatedAccessPath(userDirectory.Name)
			if getAccessErr != nil {
				log.Warn().Msgf("b.isRBACExists -> k.GetReplicatedAccessPath error: %v", getAccessErr)
				continue
			}
			walkErr := k.Walk(replicatedAccessPath, "uuid", true, func(node keeper.DumpNode) (bool, error) {
				if len(node.Value) == 0 {
					return false, nil
				}
				if checkRBACExists(string(node.Value)) {
					existsObjectId := strings.TrimPrefix(node.Path, path.Join(replicatedAccessPath, "uuid")+"/")
					existsObjectIds = append(existsObjectIds, existsObjectId)
					return true, nil
				}
				return false, nil
			})
			if walkErr != nil {
				log.Warn().Msgf("b.isRBACExists -> k.Walk error: %v", walkErr)
				continue
			}
			if len(existsObjectIds) > 0 {
				return true, userDirectory.Name, existsObjectIds
			}
		}
	}
	return false, "", nil
}

func (b *Backuper) dropExistsRBAC(ctx context.Context, kind string, name string, accessPath string, rbacType string, rbacObjectIds []string, k *keeper.Keeper) error {
	//sql
	if rbacType == "sql" {
		// https://github.com/Altinity/clickhouse-backup/issues/930, policy name from detectRBACObject is already quoted
		if kind != "ROW POLICY" && kind != "MASKING POLICY" {
			name = quoteRBACIdentifier(name)
		}
		dropSQL := fmt.Sprintf("DROP %s IF EXISTS %s", kind, name)
		// a concurrent restore of the same backup writes uuid/<id> and <type>/<name> znodes one by one,
		// `replicated` access storage removes both in one keeper multi and fails with "No node" (code 999)
		// when only uuid/<id> is written yet, retry until the concurrent writer finishes,
		// 23.8..24.2 format it as "Transaction failed: Op #1, path: ..." without the error name,
		// older and newer versions as "Transaction failed (No node): Op #1, path: ...",
		// look https://github.com/Altinity/clickhouse-backup/issues/1048
		const maxDropAttempts = 10
		var err error
		for attempt := 1; attempt <= maxDropAttempts; attempt++ {
			if err = b.ch.QueryContext(ctx, dropSQL); err == nil || !strings.Contains(err.Error(), "code: 999") || !strings.Contains(err.Error(), "Transaction failed") {
				break
			}
			log.Warn().Msgf("%s attempt %d/%d failed, concurrent RBAC writer: %v", dropSQL, attempt, maxDropAttempts, err)
			select {
			case <-ctx.Done():
				return errors.Wrap(ctx.Err(), "drop RBAC object")
			// linear backoff 0.1s..1.0s with +/-50% jitter
			case <-time.After(time.Duration(float64(time.Duration(attempt)*100*time.Millisecond) * (0.5 + rand.Float64()))):
			}
		}
		if err != nil {
			return errors.Wrap(err, "drop RBAC object")
		}
		return nil
	}
	//local
	if rbacType == "local" {
		for _, rbacObjectId := range rbacObjectIds {
			if err := os.Remove(path.Join(accessPath, rbacObjectId+".sql")); err != nil {
				return errors.Wrap(err, "remove RBAC local file")
			}
		}
		return nil
	}
	//keeper
	keeperRBACTypePrefix, isKeeperRBACTypePrefixExists := keeperPrefixesRBAC[kind]
	if !isKeeperRBACTypePrefixExists {
		return errors.Errorf("unsupported RBAC kind: %s", kind)
	}
	// rbacType contains name of keeper user directory
	prefix, err := k.GetReplicatedAccessPath(rbacType)
	if err != nil {
		return errors.Wrap(err, "b.dropExistsRBAC -> k.GetReplicatedAccessPath error")
	}
	deletedNodes := make([]string, len(rbacObjectIds))
	for i := range rbacObjectIds {
		deletedNodes[i] = path.Join(prefix, "uuid", rbacObjectIds[i])
	}
	walkErr := k.Walk(prefix, keeperRBACTypePrefix, true, func(node keeper.DumpNode) (bool, error) {
		for _, rbacObjectId := range rbacObjectIds {
			if string(node.Value) == rbacObjectId {
				deletedNodes = append(deletedNodes, node.Path)
			}
		}
		return false, nil
	})
	if walkErr != nil {
		return errors.Wrapf(walkErr, "b.dropExistsRBAC -> k.Walk(%s/%s) error", prefix, keeperRBACTypePrefix)
	}

	for _, nodePath := range deletedNodes {
		if deleteErr := k.Delete(nodePath); deleteErr != nil {
			return errors.Wrapf(deleteErr, "b.dropExistsRBAC -> k.Delete(%s) error", nodePath)
		}
	}
	return nil
}

func (b *Backuper) detectRBACObject(sql string) (string, string, error) {
	var kind, name string
	var detectErr error

	// Define the map of prefixes and their corresponding kinds.
	prefixes := map[string]string{
		"ATTACH ROLE":             "ROLE",
		"ATTACH ROW POLICY":       "ROW POLICY",
		"ATTACH SETTINGS PROFILE": "SETTINGS PROFILE",
		"ATTACH QUOTA":            "QUOTA",
		"ATTACH USER":             "USER",
		"ATTACH MASKING POLICY":   "MASKING POLICY",
	}

	// Iterate over the prefixes to find a match.
	for prefix, k := range prefixes {
		if strings.HasPrefix(sql, prefix) {
			kind = k
			// Extract the name from the SQL query, back quoted name can contain `;`
			name = strings.TrimSpace(strings.TrimPrefix(sql, prefix))
			break
		}
	}

	// If no match is found, return an error.
	if kind == "" {
		detectErr = errors.Errorf("unable to detect RBAC object kind from SQL query: %s", sql)
		return kind, name, detectErr
	}
	name, rest := cutRBACIdentifier(name)
	// policy name is `<short_name> ON [<database>.]<table>`, the same as system.row_policies.name
	// and keeper name index, look src/Access/Common/RowPolicyDefs.cpp RowPolicyName::toString
	if (kind == "ROW POLICY" || kind == "MASKING POLICY") && name != "" && strings.HasPrefix(rest, " ON ") {
		table, rest := cutRBACIdentifier(strings.TrimPrefix(rest, " ON "))
		name = quoteRBACIdentifier(name) + " ON "
		if strings.HasPrefix(rest, ".") {
			name += quoteRBACIdentifier(table) + "."
			table, _ = cutRBACIdentifier(strings.TrimPrefix(rest, "."))
		}
		if table == "*" {
			name += table
		} else {
			name += quoteRBACIdentifier(table)
		}
	}
	if name == "" {
		detectErr = errors.Errorf("unable to detect RBAC object name from SQL query: %s", sql)
		return kind, name, detectErr
	}
	return kind, name, detectErr
}

// cutRBACIdentifier - cut one identifier from the beginning of sql, returns it unquoted and the rest of sql,
// clickhouse-server writes it with backQuoteIfNeed, look src/IO/WriteHelpers.h writeAnyQuotedString
func cutRBACIdentifier(sql string) (string, string) {
	if !strings.HasPrefix(sql, "`") {
		if end := strings.IndexAny(sql, " .;\n"); end >= 0 {
			return sql[:end], sql[end:]
		}
		return sql, ""
	}
	var identifier strings.Builder
	for i := 1; i < len(sql); i++ {
		switch sql[i] {
		case '`':
			return identifier.String(), sql[i+1:]
		case '\\':
			if i+1 < len(sql) {
				i++
				if unescaped, isExists := rbacUnescapeChars[sql[i]]; isExists {
					identifier.WriteByte(unescaped)
					continue
				}
			}
		}
		identifier.WriteByte(sql[i])
	}
	return identifier.String(), ""
}

var rbacUnescapeChars = map[byte]byte{'b': '\b', 'f': '\f', 'n': '\n', 'r': '\r', 't': '\t', '0': 0}

var rbacBareIdentifierRE = regexp.MustCompile(`^[a-zA-Z_][0-9a-zA-Z_]*$`)

// rbacQuotedKeywords - identifiers which clickhouse-server back quotes, look src/IO/WriteHelpers.cpp writeProbablyQuotedStringImpl
var rbacQuotedKeywords = map[string]struct{}{
	"inf": {}, "infinity": {}, "nan": {}, "true": {}, "false": {}, "null": {}, "distinct": {}, "all": {}, "some": {}, "table": {}, "select": {},
	"cube": {}, "rollup": {}, "recursive": {}, "from": {}, "top": {}, "values": {}, "not": {}, "as": {}, "interval": {}, "strict": {},
}

// quoteRBACIdentifier - same as backQuoteIfNeed in clickhouse-server
func quoteRBACIdentifier(identifier string) string {
	if _, isKeyword := rbacQuotedKeywords[strings.ToLower(identifier)]; rbacBareIdentifierRE.MatchString(identifier) && !isKeyword {
		return identifier
	}
	return "`" + strings.NewReplacer("\\", "\\\\", "`", "\\`", "\b", "\\b", "\f", "\\f", "\n", "\\n", "\r", "\\r", "\t", "\\t", "\x00", "\\0").Replace(identifier) + "`"
}

// @todo think about restore RBAC from replicated to local *.sql
func (b *Backuper) restoreRBACReplicated(backupName string, backupPrefixDir string, k *keeper.Keeper, replicatedUserDirectories []clickhouse.UserDirectory, ignoredKeeperUuids map[string]struct{}) error {
	if k == nil || len(replicatedUserDirectories) == 0 {
		return nil
	}
	srcBackupDir := path.Join(b.DefaultDataPath, "backup", backupName, backupPrefixDir)
	info, err := os.Stat(srcBackupDir)
	if err != nil {
		log.Warn().Msgf("stat: %s error: %v", srcBackupDir, err)
		// keep the not-exist error unwrapped so callers can detect it via os.IsNotExist
		if os.IsNotExist(err) {
			return err
		}
		return errors.Wrap(err, "stat backup dir")
	}

	if !info.IsDir() {
		return errors.Errorf("%s is not a dir", srcBackupDir)
	}
	jsonLFiles, err := filepathx.Glob(path.Join(srcBackupDir, "*.jsonl"))
	if err != nil {
		return errors.Wrap(err, "glob jsonl files")
	}
	if len(jsonLFiles) == 0 {
		return nil
	}
	restoreReplicatedRBACMap := make(map[string]string, len(jsonLFiles))
	for _, jsonLFile := range jsonLFiles {
		for _, userDirectory := range replicatedUserDirectories {
			if strings.HasSuffix(jsonLFile, userDirectory.Name+".jsonl") {
				restoreReplicatedRBACMap[jsonLFile] = userDirectory.Name
			}
		}
		if _, exists := restoreReplicatedRBACMap[jsonLFile]; !exists {
			restoreReplicatedRBACMap[jsonLFile] = replicatedUserDirectories[0].Name
		}
	}
	// skip restore of ignored RBAC objects and correlated `name` -> `uuid` znodes,
	// look https://github.com/Altinity/clickhouse-backup/issues/1013 for details
	skipNode := func(node keeper.DumpNode) bool {
		if len(ignoredKeeperUuids) == 0 {
			return false
		}
		if strings.HasPrefix(node.Path, "uuid/") {
			_, ignore := ignoredKeeperUuids[strings.TrimPrefix(node.Path, "uuid/")]
			return ignore
		}
		_, ignore := ignoredKeeperUuids[string(node.Value)]
		return ignore
	}
	for jsonLFile, userDirectoryName := range restoreReplicatedRBACMap {
		replicatedAccessPath, err := k.GetReplicatedAccessPath(userDirectoryName)
		if err != nil {
			return errors.Wrap(err, "GetReplicatedAccessPath")
		}
		log.Info().Msgf("keeper.Restore(%s) -> %s", jsonLFile, replicatedAccessPath)
		if err := k.Restore(jsonLFile, replicatedAccessPath, skipNode); err != nil {
			return errors.Wrap(err, "keeper.Restore")
		}
	}
	return nil
}

// restoreConfigs - copy backup_name/configs folder to /etc/clickhouse-server/
func (b *Backuper) restoreConfigs(backupName string, disks []clickhouse.Disk) error {
	if err := b.restoreBackupRelatedDir(backupName, "configs", b.ch.Config.ConfigDir, disks, nil); err != nil && os.IsNotExist(err) {
		return nil
	} else if err != nil {
		return errors.Wrap(err, "restoreBackupRelatedDir for configs")
	}
	return nil
}

// applyRestoreAlways - enable rbac, configs and named collections restore via *_restore_always config options
func (b *Backuper) applyRestoreAlways(restoreRBAC, restoreConfigs, restoreNamedCollections *bool) {
	if b.cfg.General.RBACRestoreAlways {
		*restoreRBAC = true
	}
	if b.cfg.General.ConfigRestoreAlways {
		*restoreConfigs = true
	}
	if b.cfg.General.NamedCollectionsRestoreAlways {
		*restoreNamedCollections = true
	}
}

// restoreNamedCollections - restore named collections from backup
func (b *Backuper) restoreNamedCollections(backupName string) error {
	ctx := context.Background()

	// Parse named_collections_storage configuration
	namedCollectionsSettings := map[string]string{
		"type":      "//named_collections_storage/type",
		"path":      "//named_collections_storage/path",
		"key_hex":   "//named_collections_storage/key_hex",
		"algorithm": "//named_collections_storage/algorithm",
	}
	settings, err := b.ch.GetPreprocessedXMLSettings(ctx, namedCollectionsSettings, "config.xml")
	if err != nil {
		return errors.Wrap(err, "failed to get named_collections_storage settings")
	}

	storageType := "local"
	if typeSetting, exists := settings["type"]; exists {
		storageType = typeSetting
	}

	namedCollectionsBackup := path.Join(b.DefaultDataPath, "backup", backupName, "named_collections")
	info, err := os.Stat(namedCollectionsBackup)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return errors.Wrap(err, "failed to stat named_collections path")
	}
	if !info.IsDir() {
		return errors.Errorf("named_collections path is not a directory: %s", namedCollectionsBackup)
	}

	settingsFile := path.Join(namedCollectionsBackup, "settings.json")
	backupSettingsJSON, openErr := os.ReadFile(settingsFile)
	if openErr != nil {
		return errors.Wrap(openErr, "read named_collections settings.json")
	}
	var backupSettings map[string]string
	if unmarshalErr := json.Unmarshal(backupSettingsJSON, &backupSettings); unmarshalErr != nil {
		return errors.Wrap(unmarshalErr, "unmarshal named_collections settings.json")
	}

	// Check compatibility - only 'local' and 'keeper' are supported
	if !strings.Contains(storageType, "local") && !strings.Contains(storageType, "keeper") {
		return errors.Errorf("incompatible named_collections_storage type: %s, shall contains 'local' or 'keeper'", storageType)
	}

	// Restore based on storage type
	jsonlFiles, err := filepath.Glob(path.Join(namedCollectionsBackup, "*.jsonl"))
	if err != nil {
		return errors.Wrap(err, "failed to glob jsonl files")
	}

	sqlFiles, err := filepath.Glob(path.Join(namedCollectionsBackup, "*.sql"))
	if err != nil {
		return errors.Wrap(err, "failed to glob sql files")
	}

	// Check if storage is encrypted
	isEncrypted := false
	keyHex := ""
	if key, exists := settings["key_hex"]; exists && key != "" {
		isEncrypted = true
		keyHex = key
	}

	// Handle JSONL files
	for _, jsonlFile := range jsonlFiles {
		file, openErr := os.Open(jsonlFile)
		if openErr != nil {
			return errors.Wrap(openErr, "open jsonl file")
		}
		reader := bufio.NewReader(file)
		for {
			line, readErr := reader.ReadString('\n')
			if readErr != nil && readErr != io.EOF {
				return errors.Wrapf(readErr, "read error on %s", jsonlFile)
			}
			line = strings.TrimSuffix(line, "\n")
			if line == "" {
				if readErr == io.EOF {
					break
				}
				continue
			}
			var node keeper.DumpNode
			if unmarshalErr := json.Unmarshal([]byte(line), &node); unmarshalErr != nil {
				return errors.Wrapf(unmarshalErr, "failed to unmarshal from %s", jsonlFile)
			}
			var sqlQuery string
			if len(node.Value) == 0 {
				if readErr == io.EOF {
					break
				}
				continue
			}
			if isEncrypted {
				decryptedNode, decryptErr := b.decryptNamedCollectionKeeperJSON(node, keyHex)
				if decryptErr != nil {
					return errors.Wrap(decryptErr, "decryptNamedCollectionKeeperJSON")
				}
				sqlQuery = string(decryptedNode.Value)
			} else {
				sqlQuery = string(node.Value)
			}
			sqlQuery = strings.TrimSpace(sqlQuery)
			if sqlQuery == "" {
				log.Warn().Msgf("Empty SQL content in line from: %s", jsonlFile)
				if readErr == io.EOF {
					break
				}
				continue
			}

			re := regexp.MustCompile(`(?i)CREATE\s+NAMED\s+COLLECTION\s+(?:IF\s+NOT\s+EXISTS\s+)?([^\s(]+)`)
			matches := re.FindStringSubmatch(sqlQuery)
			if len(matches) < 2 {
				return errors.Errorf("could not extract collection name from: %s, %s skipping", jsonlFile, sqlQuery)
			}
			collectionName := matches[1]

			// Drop existing collection first
			dropQuery := fmt.Sprintf("DROP NAMED COLLECTION IF EXISTS %s", collectionName)
			if b.cfg.General.RestoreSchemaOnCluster != "" {
				dropQuery += fmt.Sprintf(" ON CLUSTER '%s'", b.cfg.General.RestoreSchemaOnCluster)
			}
			if err := b.ch.QueryContext(ctx, dropQuery); err != nil {
				return errors.Wrapf(err, "failed to drop named collection %s", collectionName)
			}

			// Create new collection
			if b.cfg.General.RestoreSchemaOnCluster != "" {
				sqlQuery = strings.Replace(sqlQuery, " AS ", fmt.Sprintf(" ON CLUSTER '%s' AS ", b.cfg.General.RestoreSchemaOnCluster), 1)
			}
			if err := b.ch.QueryContext(ctx, sqlQuery); err != nil {
				return errors.Wrapf(err, "failed to create named collection %s", collectionName)
			}

			log.Info().Msgf("Restored SQL named collection from jsonl: %s", collectionName)
			if readErr == io.EOF {
				break
			}
		}
		if err := file.Close(); err != nil {
			log.Warn().Msgf("can't close %s error: %v", jsonlFile, err)
		}
	}

	for _, sqlFile := range sqlFiles {
		// Handle SQL files - execute DROP/CREATE commands
		var sqlContent []byte
		var err error

		if isEncrypted {
			// For encrypted storage, decrypt the SQL file content
			sqlContent, err = b.decryptNamedCollectionFile(sqlFile, keyHex)
			if err != nil {
				return errors.Wrapf(err, "failed to decrypt SQL file %s", sqlFile)
			}
		} else {
			// For non-encrypted storage, read directly
			sqlContent, err = os.ReadFile(sqlFile)
			if err != nil {
				return errors.Wrapf(err, "failed to read SQL file %s", sqlFile)
			}
		}

		sqlQuery := strings.TrimSpace(string(sqlContent))
		if sqlQuery == "" {
			log.Warn().Msgf("Empty SQL content in: %s", sqlFile)
			continue
		}

		// Extract collection name from CREATE NAMED COLLECTION statement
		// Expected format: CREATE NAMED COLLECTION [IF NOT EXISTS] name [ON CLUSTER cluster_name] AS ...
		re := regexp.MustCompile(`(?i)CREATE\s+NAMED\s+COLLECTION\s+(?:IF\s+NOT\s+EXISTS\s+)?([^\s(]+)`)
		matches := re.FindStringSubmatch(sqlQuery)
		if len(matches) < 2 {
			return errors.Errorf("could not extract collection name from: %s, %s", sqlFile, sqlQuery)
		}
		collectionName := matches[1]

		// Drop existing collection first
		dropQuery := fmt.Sprintf("DROP NAMED COLLECTION IF EXISTS %s", collectionName)
		if b.cfg.General.RestoreSchemaOnCluster != "" {
			dropQuery += fmt.Sprintf(" ON CLUSTER '%s'", b.cfg.General.RestoreSchemaOnCluster)
		}
		if err := b.ch.QueryContext(ctx, dropQuery); err != nil {
			return errors.Wrapf(err, "failed to drop named collection %s", collectionName)
		}

		// Create new collection
		if b.cfg.General.RestoreSchemaOnCluster != "" {
			sqlQuery = strings.Replace(sqlQuery, " AS ", fmt.Sprintf(" ON CLUSTER '%s' AS ", b.cfg.General.RestoreSchemaOnCluster), 1)
		}
		if err := b.ch.QueryContext(ctx, sqlQuery); err != nil {
			return errors.Wrapf(err, "failed to create named collection %s", collectionName)
		}

		log.Info().Msgf("Restored SQL named collection: %s", collectionName)
	}

	return nil
}

// decryptNamedCollectionFile decrypts an encrypted named collection SQL file
func (b *Backuper) decryptNamedCollectionFile(filePath, keyHex string) ([]byte, error) {
	data, err := os.ReadFile(filePath)
	if err != nil {
		return nil, errors.Wrap(err, "failed to read encrypted file")
	}
	decryptedData, err := b.decryptNamedCollectionData(data, keyHex)
	if err != nil {
		return nil, errors.Wrapf(err, "%s", filePath)
	}
	return decryptedData, nil
}

// decryptNamedCollectionKeeperJSON decrypts an encrypted named collection keeper value
func (b *Backuper) decryptNamedCollectionKeeperJSON(node keeper.DumpNode, keyHex string) (keeper.DumpNode, error) {
	if len(node.Value) == 0 || len(node.Value) < 3 || !strings.HasPrefix(string(node.Value), "ENC") {
		return node, errors.New("does not have ENC encrypted header")
	}
	decryptedValue, err := b.decryptNamedCollectionData(node.Value, keyHex)
	if err != nil {
		return node, errors.Wrapf(err, "path %s", node.Path)
	}
	node.Value = decryptedValue
	return node, nil
}

// decryptNamedCollectionData decrypts an encrypted named collection data
func (b *Backuper) decryptNamedCollectionData(data []byte, keyHex string) ([]byte, error) {
	// 2. Check header signature
	if len(data) < 3 || string(data[:3]) != "ENC" {
		return nil, errors.New("does not have ENC encrypted header")
	}
	// Data is encrypted; proceed to parse header.
	// Header format (version 2):
	// [0..2]: "ENC"
	// [3..4]: version (2 bytes, little-endian)
	// [5..6]: algorithm ID (UInt16, little-endian: 0=AES-128-CTR, 1=AES-192-CTR, 2=AES-256-CTR)
	// [7..22]: key fingerprint (16 bytes)
	// [23..38]: IV (16 bytes)
	// [39..63]: reserved padding (zeros)

	if len(data) < 64 {
		return nil, errors.New("encrypted data is too short, missing header")
	}
	// 3. Read version
	version := binary.LittleEndian.Uint16(data[3:5])
	// 4. Read algorithm and determine key length
	algID := binary.LittleEndian.Uint16(data[5:7])
	var keyLen int
	switch algID {
	case 0:
		keyLen = 16 // AES-128
	case 1:
		keyLen = 24 // AES-192
	case 2:
		keyLen = 32 // AES-256
	default:
		return nil, errors.Errorf("unknown algorithm ID: %d, expected 0,1,2", algID)
	}

	// 5. Extract IV from header
	iv := data[23:39] // 16 bytes

	// 6. Get the key from config (hex string)
	key, err := hex.DecodeString(keyHex)
	if err != nil {
		return nil, errors.Wrap(err, "invalid key hex")
	}
	if len(key) != keyLen {
		return nil, errors.New("provided key does not match expected length for algorithm")
	}

	// 7. Verify key fingerprint according to header version
	headerFingerprint := data[7:23] // 16 bytes
	switch version {
	case 2:
		// v2: fingerprint = sipHash128Keyed(seed0, seed1, UNHEX(key_hex))
		// seeds are literal: "ChEncryp" and "tedDiskF" in little-endian UInt64
		const seed0 uint64 = 0x4368456E63727970 // 'ChEncryp'
		const seed1 uint64 = 0x7465644469736B46 // 'tedDiskF'
		lo, hi := sipHash128Keyed(seed0, seed1, key)
		var expected [16]byte
		binary.LittleEndian.PutUint64(expected[0:8], lo)
		binary.LittleEndian.PutUint64(expected[8:16], hi)
		if subtle.ConstantTimeCompare(expected[:], headerFingerprint) != 1 {
			return nil, errors.Errorf("key fingerprint (v2) mismatch: expected=%X actual=%X", expected, headerFingerprint)
		}
	case 1:
		// v1: header stores { key_id (low 64), very_small_hash(key) (high 64, low nibble) }
		// very_small_hash(key) = sipHash64(UNHEX(key_hex)) & 0x0F
		low := binary.LittleEndian.Uint64(headerFingerprint[0:8])   // key_id (not used for verification)
		high := binary.LittleEndian.Uint64(headerFingerprint[8:16]) // small hash in low nibble
		_ = low
		computedSmall := sipHash64(0, 0, key) & 0x0F
		if byte(high&0x0F) != byte(computedSmall) {
			return nil, errors.Errorf("key fingerprint (v1) mismatch: expected small_hash=%X actual_high64=%016X", computedSmall, high)
		}
	default:
		return nil, errors.Errorf("unsupported header version: %d", version)
	}

	// 8. Decrypt the ciphertext
	ciphertext := data[64:] // everything after the 64-byte header
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, errors.Wrap(err, "failed to create AES cipher")
	}
	// Use AES in CTR mode with the extracted IV:
	stream := cipher.NewCTR(block, iv)
	plaintext := make([]byte, len(ciphertext))
	stream.XORKeyStream(plaintext, ciphertext)
	return plaintext, nil
}

// ---- SipHash implementations compatible with ClickHouse (2-4 rounds) ----

// sipHash128Keyed computes 128-bit SipHash (2-4) for the given data and 128-bit key (k0,k1).
// It returns (lo, hi) where ClickHouse serializes them as little-endian UInt64 (lo first, hi second).
func sipHash128Keyed(k0, k1 uint64, data []byte) (uint64, uint64) {
	// Initialization as in SipHash spec
	v0 := uint64(0x736f6d6570736575) ^ k0
	v1 := uint64(0x646f72616e646f6d) ^ k1
	v2 := uint64(0x6c7967656e657261) ^ k0
	v3 := uint64(0x7465646279746573) ^ k1

	rotl := func(x uint64, b uint) uint64 { return (x << b) | (x >> (64 - b)) }
	sipRound := func() {
		v0 += v1
		v1 = rotl(v1, 13)
		v1 ^= v0
		v0 = rotl(v0, 32)

		v2 += v3
		v3 = rotl(v3, 16)
		v3 ^= v2

		v0 += v3
		v3 = rotl(v3, 21)
		v3 ^= v0

		v2 += v1
		v1 = rotl(v1, 17)
		v1 ^= v2
		v2 = rotl(v2, 32)
	}

	n := len(data)
	i := 0
	// process 8-byte blocks (little-endian)
	for ; i+8 <= n; i += 8 {
		m := binary.LittleEndian.Uint64(data[i : i+8])
		v3 ^= m
		sipRound()
		sipRound()
		v0 ^= m
	}

	// final block with remaining bytes and length in the top byte (per SipHash)
	var tail [8]byte
	copy(tail[:], data[i:])
	tail[7] = byte(n)
	m := binary.LittleEndian.Uint64(tail[:])
	v3 ^= m
	sipRound()
	sipRound()
	v0 ^= m

	v2 ^= 0xff
	// finalization: 4 rounds
	sipRound()
	sipRound()
	sipRound()
	sipRound()

	lo := v0 ^ v1
	hi := v2 ^ v3
	return lo, hi
}

// sipHash64 computes 64-bit SipHash(2-4) with the given 128-bit key (k0,k1).
// ClickHouse's sipHash64() uses k0=k1=0 by default.
func sipHash64(k0, k1 uint64, data []byte) uint64 {
	v0 := uint64(0x736f6d6570736575) ^ k0
	v1 := uint64(0x646f72616e646f6d) ^ k1
	v2 := uint64(0x6c7967656e657261) ^ k0
	v3 := uint64(0x7465646279746573) ^ k1

	rotl := func(x uint64, b uint) uint64 { return (x << b) | (x >> (64 - b)) }
	sipRound := func() {
		v0 += v1
		v1 = rotl(v1, 13)
		v1 ^= v0
		v0 = rotl(v0, 32)

		v2 += v3
		v3 = rotl(v3, 16)
		v3 ^= v2

		v0 += v3
		v3 = rotl(v3, 21)
		v3 ^= v0

		v2 += v1
		v1 = rotl(v1, 17)
		v1 ^= v2
		v2 = rotl(v2, 32)
	}

	n := len(data)
	i := 0
	for ; i+8 <= n; i += 8 {
		m := binary.LittleEndian.Uint64(data[i : i+8])
		v3 ^= m
		sipRound()
		sipRound()
		v0 ^= m
	}

	var tail [8]byte
	copy(tail[:], data[i:])
	tail[7] = byte(n)
	m := binary.LittleEndian.Uint64(tail[:])
	v3 ^= m
	sipRound()
	sipRound()
	v0 ^= m

	v2 ^= 0xff
	sipRound()
	sipRound()
	sipRound()
	sipRound()
	return v0 ^ v1 ^ v2 ^ v3
}

func (b *Backuper) restoreBackupRelatedDir(backupName, backupPrefixDir, destinationDir string, disks []clickhouse.Disk, skipPatterns []string) error {
	srcBackupDir := path.Join(b.DefaultDataPath, "backup", backupName, backupPrefixDir)
	info, err := os.Stat(srcBackupDir)
	if err != nil {
		log.Warn().Msgf("stat: %s error: %v", srcBackupDir, err)
		// keep the not-exist error unwrapped so callers can detect it via os.IsNotExist
		if os.IsNotExist(err) {
			return err
		}
		return errors.Wrap(err, "stat backup dir")
	}
	existsFiles, _ := os.ReadDir(destinationDir)
	for _, existsF := range existsFiles {
		existsI, _ := existsF.Info()
		log.Debug().Msgf("%s %v %v", path.Join(destinationDir, existsF.Name()), existsI.Size(), existsI.ModTime())
	}
	if !info.IsDir() {
		return errors.Errorf("%s is not a dir", srcBackupDir)
	}
	log.Debug().Msgf("copy %s -> %s", srcBackupDir, destinationDir)
	copyOptions := recursiveCopy.Options{
		OnDirExists: func(src, dst string) recursiveCopy.DirExistsAction {
			return recursiveCopy.Merge
		},
		Skip: func(srcinfo os.FileInfo, src, dst string) (bool, error) {
			for _, pattern := range skipPatterns {
				if matched, matchErr := filepath.Match(pattern, filepath.Base(src)); matchErr != nil || matched {
					return true, matchErr
				}
			}
			return false, nil
		},
	}
	if err := recursiveCopy.Copy(srcBackupDir, destinationDir, copyOptions); err != nil {
		return errors.Wrap(err, "recursiveCopy.Copy")
	}

	files, err := filepathx.Glob(path.Join(destinationDir, "**"))
	if err != nil {
		return errors.Wrap(err, "glob destination dir")
	}
	files = append(files, destinationDir)
	for _, localFile := range files {
		if err := filesystemhelper.Chown(localFile, b.ch, disks, false); err != nil {
			return errors.Wrap(err, "Chown")
		}
	}
	return nil
}

// execute ALTER TABLE db.table DROP PARTITION for corner case when we try to restore backup with the same structure, https://github.com/Altinity/clickhouse-backup/issues/756
func (b *Backuper) dropExistPartitions(ctx context.Context, tablesForRestore ListOfTables, partitionsIdMap map[metadata.TableTitle][]string, partitions []string, version int) error {
	for _, table := range tablesForRestore {
		if !strings.Contains(table.Query, "MergeTree") {
			continue
		}
		partitionsIds, isExists := partitionsIdMap[metadata.TableTitle{Database: table.Database, Table: table.Table}]
		if !isExists {
			return errors.Errorf("`%s`.`%s` doesn't contains %#v partitions", table.Database, table.Table, partitions)
		}
		partitionsSQL := ""
		for i, id := range partitionsIds {
			idSQL := fmt.Sprintf("DROP PARTITION ID '%s'", id)
			if strings.HasPrefix(id, "(") {
				idSQL = fmt.Sprintf("DROP PARTITION %s", id)
			}
			partitionsSQL += idSQL
			if i < len(partitionsIds)-1 {
				partitionsSQL += ", "
			}
		}

		settings := ""
		if version >= 19017000 {
			settings = "SETTINGS mutations_sync=2"
		}
		err := b.ch.QueryContext(ctx, fmt.Sprintf("ALTER TABLE `%s`.`%s` %s %s", table.Database, table.Table, partitionsSQL, settings))
		if err != nil {
			return errors.Wrap(err, "drop partition")
		}
	}
	return nil
}

// RestoreSchema - restore schemas matched by tablePattern from backupName
func (b *Backuper) RestoreSchema(ctx context.Context, backupName string, backupMetadata metadata.BackupMetadata, disks []clickhouse.Disk, tablesForRestore ListOfTables, ignoreDependencies bool, version int, schemaAsAttach bool) error {
	startRestoreSchema := time.Now()
	databaseEnginesForRestore := b.prepareDatabaseEnginesMap(backupMetadata.Databases)
	if !b.embeddedClusterWorkerSkipsDDL() {
		if syncErr := b.syncReplicatedDatabases(ctx, tablesForRestore, databaseEnginesForRestore, version); syncErr != nil {
			return syncErr
		}
		if dropErr := b.dropExistsTables(tablesForRestore, databaseEnginesForRestore, ignoreDependencies, version, schemaAsAttach); dropErr != nil {
			return errors.Wrap(dropErr, "dropExistsTables")
		}
		if syncErr := b.syncReplicatedDatabases(ctx, tablesForRestore, databaseEnginesForRestore, version); syncErr != nil {
			return syncErr
		}
	}
	var restoreErr error
	if b.isEmbedded {
		restoreErr = b.restoreSchemaEmbedded(ctx, backupName, backupMetadata, disks, tablesForRestore, databaseEnginesForRestore, version)
	} else {
		restoreErr = b.restoreSchemaRegular(ctx, tablesForRestore, databaseEnginesForRestore, version, schemaAsAttach)
	}
	if restoreErr != nil {
		return errors.Wrap(restoreErr, "restoreSchema")
	}
	log.Info().Fields(map[string]interface{}{
		"backup":    backupName,
		"operation": "restore_schema",
		"duration":  utils.HumanizeDuration(time.Since(startRestoreSchema)),
	}).Msg("done")
	return nil
}

// syncReplicatedDatabases waits until current replica of each existing ENGINE=Replicated database applies the whole database DDL log,
// DDL on a lagging replica fails with code 529 `Cannot enqueue query on this replica, because it has replication lag`,
// https://github.com/Altinity/clickhouse-backup/issues/1611
func (b *Backuper) syncReplicatedDatabases(ctx context.Context, tablesForRestore ListOfTables, databaseEngines map[string]string, version int) error {
	// SYSTEM SYNC DATABASE REPLICA available since 22.5
	if version < 22005000 {
		return nil
	}
	synced := common.EmptyMap{}
	for _, schema := range tablesForRestore {
		if _, isSynced := synced[schema.Database]; isSynced || !strings.HasPrefix(databaseEngines[schema.Database], "Replicated") {
			continue
		}
		synced[schema.Database] = struct{}{}
		existsEngine, err := b.ch.GetDatabaseEngine(schema.Database)
		if err != nil {
			return errors.Wrapf(err, "syncReplicatedDatabases")
		}
		if existsEngine != "Replicated" {
			continue
		}
		if err = b.ch.QueryContext(ctx, fmt.Sprintf("SYSTEM SYNC DATABASE REPLICA `%s`", schema.Database)); err != nil {
			return errors.Wrapf(err, "syncReplicatedDatabases")
		}
	}
	return nil
}

var UUIDWithMergeTreeRE = regexp.MustCompile(`^(.+)(UUID)(\s+)'([^']+)'(.+)({uuid})(.*)`)

//var emptyReplicatedMergeTreeRE = regexp.MustCompile(`(?m)Replicated(MergeTree|ReplacingMergeTree|SummingMergeTree|AggregatingMergeTree|CollapsingMergeTree|VersionedCollapsingMergeTree|GraphiteMergeTree)\s*\(([^']*)\)(.*)`)

var emptyReplicatedMergeTreeRE = regexp.MustCompile(`(?m)Replicated(MergeTree|ReplacingMergeTree|SummingMergeTree|AggregatingMergeTree|CollapsingMergeTree|VersionedCollapsingMergeTree|GraphiteMergeTree)\s*(\(([^']*)\)|(\w+))(.*)`)

func (b *Backuper) restoreSchemaEmbedded(ctx context.Context, backupName string, backupMetadata metadata.BackupMetadata, disks []clickhouse.Disk, tablesForRestore ListOfTables, databaseEnginesForRestore map[string]string, version int) error {
	var err error
	if tablesForRestore == nil || len(tablesForRestore) == 0 {
		if !b.cfg.General.AllowEmptyBackups {
			return errors.New("no tables for restore")
		}
		log.Warn().Msgf("no tables for restore in embeddded backup %s/metadata.json", backupName)
		return nil
	}
	if b.cfg.ClickHouse.EmbeddedBackupDisk != "" {
		err = b.fixEmbeddedMetadataLocal(ctx, backupName, backupMetadata, disks, version)
	} else {
		if err = b.fixEmbeddedMetadataRemote(ctx, backupName, version); err == nil && !b.EmbeddedOnClusterWorker {
			err = b.updateEmbeddedRemoteManifest(ctx, backupName)
		}
	}
	if err != nil {
		return errors.Wrap(err, "fixEmbeddedMetadata")
	}
	if b.EmbeddedOnClusterWorker {
		// the initiator issues RESTORE ... ON CLUSTER for every node once all workers fixed their metadata
		log.Info().Msgf("--%s: %s metadata fixed, skip RESTORE SQL", embeddedOnClusterWorkerFlag, b.embeddedClusterPrefix)
		return nil
	}
	if err = b.createMappedDatabasesForEmbedded(tablesForRestore, databaseEnginesForRestore, version); err != nil {
		return err
	}
	return b.restoreEmbedded(ctx, backupName, true, false, version, tablesForRestore, nil)
}

// createMappedDatabasesForEmbedded - RESTORE ... AS doesn't create mapped target database which is absent in backup,
// create it like restoreSchemaRegular does, https://github.com/Altinity/clickhouse-backup/issues/1658
func (b *Backuper) createMappedDatabasesForEmbedded(tablesForRestore ListOfTables, databaseEnginesForRestore map[string]string, version int) error {
	isDatabaseCreated := common.EmptyMap{}
	for _, schema := range tablesForRestore {
		if _, isCreated := isDatabaseCreated[schema.Database]; isCreated || schema.OriginalDatabase == "" || schema.OriginalDatabase == schema.Database {
			continue
		}
		var createDbErr error
		if version > 20008000 && databaseEnginesForRestore[schema.Database] != "" {
			createDbErr = b.ch.CreateDatabaseWithEngine(schema.Database, databaseEnginesForRestore[schema.Database], b.cfg.General.RestoreSchemaOnCluster, version)
		} else {
			createDbErr = b.ch.CreateDatabase(schema.Database, b.cfg.General.RestoreSchemaOnCluster)
		}
		if createDbErr != nil {
			return errors.Wrapf(createDbErr, "can't create database '%s'", schema.Database)
		}
		isDatabaseCreated[schema.Database] = struct{}{}
	}
	return nil
}

func (b *Backuper) fixEmbeddedMetadataRemote(ctx context.Context, backupName string, chVersion int) error {
	objectDiskPath, err := b.getObjectDiskPath()
	if err != nil {
		return errors.Wrap(err, "getObjectDiskPath")
	}
	if walkErr := b.dst.WalkAbsolute(ctx, path.Join(objectDiskPath, backupName, b.embeddedClusterPrefix, "metadata"), true, func(ctx context.Context, fInfo storage.RemoteFile) error {
		if err != nil {
			return errors.Wrap(err, "previous walk iteration")
		}
		if !strings.HasSuffix(fInfo.Name(), ".sql") {
			return nil
		}
		var fReader io.ReadCloser
		remoteFilePath := path.Join(objectDiskPath, backupName, b.embeddedClusterPrefix, "metadata", fInfo.Name())
		log.Debug().Msgf("read %s", remoteFilePath)
		fReader, err = b.dst.GetFileReaderAbsolute(ctx, path.Join(objectDiskPath, backupName, b.embeddedClusterPrefix, "metadata", fInfo.Name()))
		if err != nil {
			return errors.Wrap(err, "GetFileReaderAbsolute")
		}
		var sqlBytes []byte
		sqlBytes, err = io.ReadAll(fReader)
		if err != nil {
			return errors.Wrap(err, "ReadAll remote SQL file")
		}
		sqlQuery, sqlMetadataChanged, fixSqlErr := b.fixEmbeddedMetadataSQLQuery(ctx, sqlBytes, remoteFilePath, chVersion)
		if fixSqlErr != nil {
			return errors.Wrap(fixSqlErr, "b.fixEmbeddedMetadataSQLQuery return error")
		}
		log.Debug().Msgf("b.fixEmbeddedMetadataSQLQuery %s changed=%v", remoteFilePath, sqlMetadataChanged)
		if sqlMetadataChanged {
			err = b.dst.PutFileAbsolute(ctx, remoteFilePath, io.NopCloser(strings.NewReader(sqlQuery)), 0)
			if err != nil {
				return errors.Wrap(err, "PutFileAbsolute")
			}
		}
		return nil
	}); walkErr != nil {
		return errors.Wrap(walkErr, "WalkAbsolute embedded metadata remote")
	}
	return nil
}

// fixEmbeddedMetadataLocal fixes metadata of backupName and of every local backup in its RequiredBackup chain, RESTORE of
// a native incremental backup reads `use_base` files, unchanged .sql included, from the base backup,
// https://github.com/Altinity/clickhouse-backup/issues/1735
func (b *Backuper) fixEmbeddedMetadataLocal(ctx context.Context, backupName string, backupMetadata metadata.BackupMetadata, disks []clickhouse.Disk, chVersion int) error {
	visited := map[string]struct{}{}
	for {
		if err := b.fixEmbeddedMetadataLocalBackup(ctx, backupName, backupMetadata, disks, chVersion); err != nil {
			return err
		}
		visited[backupName] = struct{}{}
		if backupMetadata.RequiredBackup == "" {
			return nil
		}
		backupName = backupMetadata.RequiredBackup
		if _, isVisited := visited[backupName]; isVisited {
			return errors.Errorf("fixEmbeddedMetadataLocal: required backup %s is already in the chain", backupName)
		}
		backupMetadataBody, err := os.ReadFile(path.Join(b.EmbeddedBackupDataPath, backupName, "metadata.json"))
		if err != nil {
			return errors.Wrapf(err, "fixEmbeddedMetadataLocal: read metadata.json of required backup %s", backupName)
		}
		backupMetadata = metadata.BackupMetadata{}
		if err = json.Unmarshal(backupMetadataBody, &backupMetadata); err != nil {
			return errors.Wrapf(err, "fixEmbeddedMetadataLocal: unmarshal metadata.json of required backup %s", backupName)
		}
	}
}

func (b *Backuper) fixEmbeddedMetadataLocalBackup(ctx context.Context, backupName string, backupMetadata metadata.BackupMetadata, disks []clickhouse.Disk, chVersion int) error {
	metadataPath := path.Join(b.EmbeddedBackupDataPath, backupName, b.embeddedClusterPrefix, "metadata")
	if _, statErr := os.Stat(metadataPath); os.IsNotExist(statErr) {
		log.Debug().Msgf("fixEmbeddedMetadataLocal: %s not found, skip", metadataPath)
		return nil
	}
	if walkErr := filepath.Walk(metadataPath, func(filePath string, info fs.FileInfo, err error) error {
		if err != nil {
			return errors.Wrap(err, "walk metadata path")
		}
		if !strings.HasSuffix(filePath, ".sql") {
			return nil
		}
		if backupMetadata.DiskTypes[b.cfg.ClickHouse.EmbeddedBackupDisk] == "local" {
			sqlBytes, err := os.ReadFile(filePath)
			if err != nil {
				return errors.WithStack(err)
			}
			sqlQuery, sqlMetadataChanged, fixSqlErr := b.fixEmbeddedMetadataSQLQuery(ctx, sqlBytes, filePath, chVersion)
			if fixSqlErr != nil {
				return errors.Wrap(fixSqlErr, "fixEmbeddedMetadataSQLQuery")
			}
			if sqlMetadataChanged {
				if err = os.WriteFile(filePath, []byte(sqlQuery), 0644); err != nil {
					return errors.Wrap(err, "WriteFile embedded metadata")
				}
				if err = filesystemhelper.Chown(filePath, b.ch, disks, false); err != nil {
					return errors.Wrap(err, "Chown embedded metadata")
				}
			}
			return nil
		}
		sqlMetadata, err := object_disk.ReadMetadataFromFile(filePath)
		if err != nil {
			return errors.WithStack(err)
		}
		sqlBytes, err := object_disk.ReadFileContent(ctx, b.ch, b.cfg, b.cfg.ClickHouse.EmbeddedBackupDisk, filePath)
		if err != nil {
			return errors.WithStack(err)
		}
		sqlQuery, sqlMetadataChanged, fixSqlErr := b.fixEmbeddedMetadataSQLQuery(ctx, sqlBytes, filePath, chVersion)
		if fixSqlErr != nil {
			return errors.WithStack(fixSqlErr)
		}
		if sqlMetadataChanged {
			if err = object_disk.WriteFileContent(ctx, b.ch, b.cfg, b.cfg.ClickHouse.EmbeddedBackupDisk, filePath, []byte(sqlQuery)); err != nil {
				return errors.WithStack(err)
			}
		}
		// the object is shared with the remote backup, which keeps the size before the rewrite in its copy of the
		// metadata file, a backup downloaded after a previous restore has the fixed object with the stale size, and
		// clickhouse-server reads only that many bytes, https://github.com/Altinity/clickhouse-backup/issues/1735
		if sqlMetadataChanged || sqlMetadata.TotalSize != int64(len(sqlQuery)) {
			sqlMetadata.TotalSize = int64(len(sqlQuery))
			sqlMetadata.StorageObjects[0].ObjectSize = sqlMetadata.TotalSize
			//after object_disk.ReadMetadataFile, path is relative, need make it absolute again https://github.com/Altinity/clickhouse-backup/issues/1290
			if sqlMetadata.StorageObjects[0].IsAbsolute {
				dstConnection, ok := object_disk.DisksConnections.Load(b.cfg.ClickHouse.EmbeddedBackupDisk)
				if !ok {
					return errors.Errorf("can't find %s in object_disk.DiskConnections", b.cfg.ClickHouse.EmbeddedBackupDisk)
				}
				if !strings.HasPrefix(sqlMetadata.StorageObjects[0].ObjectPath, dstConnection.GetRemotePath()) {
					objPathParts := strings.Split(sqlMetadata.StorageObjects[0].ObjectPath, "/")
					// 25.10, full path for azblob we will write to container, so path will not contain /, https://github.com/Altinity/clickhouse-backup/issues/1290
					if len(objPathParts) >= 2 {
						sqlMetadata.StorageObjects[0].ObjectPath = dstConnection.GetRemotePath() + "/" + strings.Join(objPathParts[len(objPathParts)-2:], "/")
					}
				}
			}
			if err = object_disk.WriteMetadataToFile(sqlMetadata, filePath); err != nil {
				return errors.WithStack(err)
			}
		}
		return nil
	}); walkErr != nil {
		return errors.Wrap(walkErr, "walk embedded metadata local")
	}
	return nil
}

func (b *Backuper) fixEmbeddedMetadataSQLQuery(ctx context.Context, sqlBytes []byte, filePath string, version int) (string, bool, error) {
	sqlQuery := string(sqlBytes)
	sqlMetadataChanged := false
	filePathParts := strings.Split(filePath, "/")
	if strings.Contains(sqlQuery, "{uuid}") {
		if UUIDWithMergeTreeRE.Match(sqlBytes) && version < 23009000 {
			sqlQuery = UUIDWithMergeTreeRE.ReplaceAllString(sqlQuery, "$1$2$3'$4'$5$4$7")
		} else {
			log.Warn().Msgf("%s contains `{uuid}` macro, will replace to `{database}/{table}` see https://github.com/ClickHouse/ClickHouse/issues/42709 for details", filePath)
			database, err := url.QueryUnescape(filePathParts[len(filePathParts)-2])
			if err != nil {
				return "", false, errors.Wrap(err, "QueryUnescape database")
			}
			table, err := url.QueryUnescape(strings.TrimSuffix(filePathParts[len(filePathParts)-1], ".sql"))
			if err != nil {
				return "", false, errors.Wrap(err, "QueryUnescape table")
			}
			lastIndex := strings.LastIndex(sqlQuery, "{uuid}")
			sqlQuery = sqlQuery[:lastIndex] + strings.Replace(sqlQuery[lastIndex:], "{uuid}", database+"/"+table, 1)
			// create materialized view corner case
			if strings.Contains(sqlQuery, "{uuid}") {
				sqlQuery = UUIDWithMergeTreeRE.ReplaceAllString(sqlQuery, "$1$2$3'$4'$5$4$7")
			}
		}
		sqlMetadataChanged = true
	}
	if emptyReplicatedMergeTreeRE.MatchString(sqlQuery) {
		replicaXMLSettings := map[string]string{"default_replica_path": "//default_replica_path", "default_replica_name": "//default_replica_name"}
		settings, err := b.ch.GetPreprocessedXMLSettings(ctx, replicaXMLSettings, "config.xml")
		if err != nil {
			return "", false, errors.Wrap(err, "GetPreprocessedXMLSettings for replica")
		}
		database, err := url.QueryUnescape(filePathParts[len(filePathParts)-2])
		if err != nil {
			return "", false, errors.Wrap(err, "QueryUnescape database")
		}
		table, err := url.QueryUnescape(strings.TrimSuffix(filePathParts[len(filePathParts)-1], ".sql"))
		if err != nil {
			return "", false, errors.Wrap(err, "QueryUnescape table")
		}
		if len(settings) != 2 {
			settings["default_replica_path"] = "/clickhouse/tables/{database}/{table}/{shard}"
			settings["default_replica_name"] = "{replica}"
			log.Warn().Msgf("can't get %#v from preprocessed_configs/config.xml, will use %#v", replicaXMLSettings, settings)
		}
		settings["default_replica_path"] = strings.Replace(settings["default_replica_path"], "{uuid}", "{database}/{table}", -1)
		log.Warn().Msgf("%s contains `ReplicatedMergeTree()` without parameters, will replace to '%s` and `%s` see https://github.com/ClickHouse/ClickHouse/issues/42709 for details", filePath, settings["default_replica_path"], settings["default_replica_name"])
		matches := emptyReplicatedMergeTreeRE.FindStringSubmatch(sqlQuery)
		substitution := fmt.Sprintf("Replicated$1('%s','%s')$4$5", settings["default_replica_path"], settings["default_replica_name"])
		if matches[3] != "" && matches[4] == "" {
			substitution = fmt.Sprintf("Replicated$1('%s','%s',$3) $5", settings["default_replica_path"], settings["default_replica_name"])
		}
		sqlQuery = emptyReplicatedMergeTreeRE.ReplaceAllString(sqlQuery, substitution)
		sqlQuery = strings.NewReplacer("{database}", database, "{table}", table).Replace(sqlQuery)
		sqlMetadataChanged = true
	}
	// https://github.com/Altinity/clickhouse-backup/issues/1237
	if strings.HasPrefix(sqlQuery, "CREATE MATERIALIZED VIEW") && !strings.Contains(sqlQuery, " EMPTY ") {
		sqlQuery = strings.Replace(sqlQuery, "DEFINER", "EMPTY DEFINER", 1)
		log.Warn().Str("sqlQuery", sqlQuery).Msgf("Query changed, but will not work during restore, look details in https://github.com/Altinity/clickhouse-backup/issues/1237")
		sqlMetadataChanged = true
	}
	return sqlQuery, sqlMetadataChanged, nil
}

func (b *Backuper) restoreSchemaRegular(ctx context.Context, tablesForRestore ListOfTables, databaseEnginesForRestore map[string]string, version int, schemaAsAttach bool) error {
	totalRetries := len(tablesForRestore)
	restoreRetries := 0
	isDatabaseCreated := common.EmptyMap{}
	var restoreErr error
	// connected lazily only when backup contains Kafka tables with keeper offsets, https://github.com/Altinity/clickhouse-backup/issues/1120
	var kafkaKeeper *keeper.Keeper
	kafkaKeeperRestored := make(map[metadata.TableTitle]struct{})
	defer func() {
		if kafkaKeeper != nil {
			kafkaKeeper.Close()
		}
	}()
	innerTables := innerTablesOfViews(tablesForRestore, databaseEnginesForRestore, version)
	for restoreRetries < totalRetries {
		var notRestoredTables ListOfTables
		for _, schema := range tablesForRestore {
			// CREATE of the view makes an empty inner table, the inner table from the backup replaces it right after the view
			if _, isInnerTable := innerTables[metadata.TableTitle{Database: schema.Database, Table: schema.Table}]; isInnerTable {
				continue
			}
			if _, isCreated := isDatabaseCreated[schema.Database]; !isCreated {
				var createDbErr error
				if version > 20008000 && databaseEnginesForRestore[schema.Database] != "" {
					createDbErr = b.ch.CreateDatabaseWithEngine(schema.Database, databaseEnginesForRestore[schema.Database], b.cfg.General.RestoreSchemaOnCluster, version)
				} else {
					createDbErr = b.ch.CreateDatabase(schema.Database, b.cfg.General.RestoreSchemaOnCluster)
				}
				if createDbErr != nil {
					return errors.Wrapf(createDbErr, "can't create database '%s'", schema.Database)
				}
				isDatabaseCreated[schema.Database] = struct{}{}
			}
			//materialized and window views should restore via ATTACH
			b.replaceCreateToAttachForView(schema)
			innerTable, _ := viewInnerTable(schema)
			innerSchema := innerTables[innerTable]
			targetEngine := ""
			// since 26.12 ATTACH with a full definition is rejected for a view with an inner table (ClickHouse#131048)
			if innerSchema != nil {
				// CREATE names the inner table after the engine of the existing database, which can differ from the engine in the backup
				if engineErr := b.ch.SelectSingleRow(ctx, &targetEngine, "SELECT engine FROM system.databases WHERE name=?", schema.Database); engineErr != nil {
					return errors.Wrapf(engineErr, "can't get engine of database '%s'", schema.Database)
				}
				// CREATE inside ENGINE=Replicated database doesn't keep the UUID which binds the view to the inner table
				if strings.HasPrefix(targetEngine, "Replicated") || strings.HasPrefix(innerTable.Table, ".inner.") != (targetEngine == "Ordinary" || targetEngine == "Memory") {
					return errors.Errorf("can't restore materialized view `%s`.`%s`: database engine is %s, not the one in the backup, its inner table would not be `%s`", schema.Database, schema.Table, targetEngine, innerTable.Table)
				}
				schema.Query = strings.Replace(schema.Query, "ATTACH MATERIALIZED VIEW", "CREATE MATERIALIZED VIEW", 1)
				schema.Query = addToInnerUUID(schema.Query, innerSchema.Query)
			}
			// inside ENGINE=Replicated database the initiator generates the table UUID and shares it with other replicas via database DDL log,
			// so {uuid} in ReplicatedMergeTree path is already unique and the replica of dropped table is removed by replicated DROP TABLE,
			// explicit zookeeper_path different from default_replica_path is rejected with code 36, https://github.com/Altinity/clickhouse-backup/issues/1611
			if !strings.HasPrefix(databaseEnginesForRestore[schema.Database], "Replicated") {
				// https://github.com/Altinity/clickhouse-backup/issues/849
				if replicaErr := b.checkReplicaAlreadyExistsAndChangeReplicationPath(ctx, schema, version); replicaErr != nil {
					return replicaErr
				}

				// https://github.com/Altinity/clickhouse-backup/issues/466
				b.replaceUUIDMacroValue(schema)
			}
			// https://github.com/Altinity/clickhouse-backup/issues/1120
			if markKafkaKeeperRestored(kafkaKeeperRestored, schema) {
				if kafkaErr := b.restoreKafkaKeeperOffsets(ctx, schema, databaseEnginesForRestore[schema.Database], version, &kafkaKeeper); kafkaErr != nil {
					return kafkaErr
				}
			}
			restoreErr = b.ch.CreateTable(clickhouse.Table{
				Database: schema.Database,
				Name:     schema.Table,
			}, schema.Query, false, false, b.cfg.General.RestoreSchemaOnCluster, version, b.DefaultDataPath, schemaAsAttach, databaseEnginesForRestore[schema.Database])

			if restoreErr == nil && innerSchema != nil {
				restoreErr = b.replaceViewInnerTable(ctx, schema, innerSchema, targetEngine, version, schemaAsAttach)
			}

			if restoreErr != nil {
				restoreRetries++
				if restoreRetries >= totalRetries {
					return errors.Wrapf(
						restoreErr, "can't create table `%s`.`%s` after %d times, please check your schema dependencies",
						schema.Database, schema.Table, restoreRetries,
					)
				}

				log.Warn().Msgf(
					"can't create table `%s`.`%s`: %v, will try again", schema.Database, schema.Table, restoreErr,
				)
				notRestoredTables = append(notRestoredTables, schema)
			}
		}
		tablesForRestore = notRestoredTables
		if len(tablesForRestore) == 0 {
			break
		}
	}
	return nil
}

// viewInnerTable - name of the inner table which the materialized view has when it is created without `TO db.table`
func viewInnerTable(view *metadata.TableMetadata) (metadata.TableTitle, bool) {
	if !strings.HasPrefix(view.Query, "ATTACH MATERIALIZED VIEW") && !strings.HasPrefix(view.Query, "CREATE MATERIALIZED VIEW") {
		return metadata.TableTitle{}, false
	}
	name := ".inner." + view.Table
	if matches := uuidRE.FindStringSubmatch(view.Query); len(matches) > 0 {
		name = ".inner_id." + matches[1]
	}
	return metadata.TableTitle{Database: view.Database, Table: name}, true
}

// innerTablesOfViews - since 26.12 (ClickHouse#131048) ATTACH with a full definition of a materialized view with an inner table is rejected,
// returns inner tables of such views from tables, ClickHouse#131048 is not backported to 26.3, 26.8 and 26.11.
// Replicated databases are skipped, CREATE there doesn't keep the UUID which binds the view to the inner table
func innerTablesOfViews(tables ListOfTables, databaseEngines map[string]string, version int) map[metadata.TableTitle]*metadata.TableMetadata {
	innerTables := map[metadata.TableTitle]*metadata.TableMetadata{}
	if version < 26012000 {
		return innerTables
	}
	exists := make(map[metadata.TableTitle]*metadata.TableMetadata, len(tables))
	for _, t := range tables {
		exists[metadata.TableTitle{Database: t.Database, Table: t.Table}] = t
	}
	for _, t := range tables {
		innerTable, isView := viewInnerTable(t)
		if inner, found := exists[innerTable]; isView && found && !strings.HasPrefix(databaseEngines[t.Database], "Replicated") {
			innerTables[innerTable] = inner
		}
	}
	return innerTables
}

var viewUUIDRE = regexp.MustCompile(`^((?:ATTACH|CREATE) MATERIALIZED VIEW .+? UUID '[^']+')`)

// addToInnerUUID - CREATE of a view without `TO INNER UUID` gives its inner table a random UUID and binds the view to it,
// the inner table from the backup keeps its UUID, so bind the view to it, refreshable views without APPEND find the inner table by name
func addToInnerUUID(viewQuery, innerQuery string) string {
	if strings.Contains(viewQuery, " TO INNER UUID ") || strings.Contains(viewQuery, " REFRESH ") {
		return viewQuery
	}
	innerUUID := uuidRE.FindStringSubmatch(innerQuery)
	if len(innerUUID) == 0 {
		return viewQuery
	}
	return viewUUIDRE.ReplaceAllString(viewQuery, "$1 TO INNER UUID '"+innerUUID[1]+"'")
}

// replaceViewInnerTable - CREATE of the view made an empty inner table, a replica in ZooKeeper would change the path of the restored one,
// so drop it and restore the inner table from the backup right away, the view has no target in between,
// on failure the view is dropped too, the retry creates both again instead of leaving the view without the inner table
func (b *Backuper) replaceViewInnerTable(ctx context.Context, view, inner *metadata.TableMetadata, databaseEngine string, version int, schemaAsAttach bool) error {
	onCluster := b.cfg.General.RestoreSchemaOnCluster
	err := b.ch.DropOrDetachTable(clickhouse.Table{Database: inner.Database, Name: inner.Table}, "", onCluster, true, version, b.DefaultDataPath, false, databaseEngine)
	if err == nil {
		// https://github.com/Altinity/clickhouse-backup/issues/849
		if err = b.checkReplicaAlreadyExistsAndChangeReplicationPath(ctx, inner, version); err == nil {
			// https://github.com/Altinity/clickhouse-backup/issues/466
			b.replaceUUIDMacroValue(inner)
			err = b.ch.CreateTable(clickhouse.Table{Database: inner.Database, Name: inner.Table}, inner.Query, false, false, onCluster, version, b.DefaultDataPath, schemaAsAttach, databaseEngine)
		}
	}
	if err != nil {
		if dropErr := b.ch.DropOrDetachTable(clickhouse.Table{Database: view.Database, Name: view.Table}, "", onCluster, true, version, b.DefaultDataPath, false, databaseEngine); dropErr != nil {
			return errors.Wrapf(err, "can't restore inner table `%s`.`%s`, can't drop view `%s`.`%s`: %v", inner.Database, inner.Table, view.Database, view.Table, dropErr)
		}
		return errors.Wrapf(err, "can't restore inner table `%s`.`%s`", inner.Database, inner.Table)
	}
	return nil
}

var replicatedParamsRE = regexp.MustCompile(`(Replicated[a-zA-Z]*MergeTree)\('([^']+)'(\s*,\s*)'([^']+)'\)|(Replicated[a-zA-Z]*MergeTree)\(\)`)
var replicatedUuidRE = regexp.MustCompile(` UUID '([^']+)'`)
var toInnerUUIDRE = regexp.MustCompile(` TO INNER UUID '([^']+)'`)

func (b *Backuper) checkReplicaAlreadyExistsAndChangeReplicationPath(ctx context.Context, schema *metadata.TableMetadata, version int) error {
	if matches := replicatedParamsRE.FindAllStringSubmatch(schema.Query, -1); len(matches) > 0 {
		var err error
		if len(matches[0]) < 1 {
			log.Warn().Msgf("can't find Replicated paramaters in %s", schema.Query)
			return nil
		}
		shortSyntax := true
		var engine, replicaPath, replicaName, delimiter string
		if len(matches[0]) == 6 && matches[0][5] == "" {
			shortSyntax = false
			engine = matches[0][1]
			replicaPath = matches[0][2]
			delimiter = matches[0][3]
			replicaName = matches[0][4]
		} else {
			engine = matches[0][4]
			var settingsValues map[string]string
			settingsValues, err = b.ch.GetSettingsValues(ctx, []interface{}{"default_replica_path", "default_replica_name"})
			if err != nil {
				log.Fatal().Stack().Msgf("can't get from `system.settings` -> `default_replica_path`, `default_replica_name` error: %v", err)
			}
			replicaPath = settingsValues["default_replica_path"]
			replicaName = settingsValues["default_replica_name"]
		}
		var resolvedReplicaPath, resolvedReplicaName string
		if resolvedReplicaPath, err = b.ch.ApplyMacros(ctx, replicaPath); err != nil {
			log.Fatal().Stack().Msgf("can't ApplyMacros to %s error: %v", replicaPath, err)
		}
		if resolvedReplicaName, err = b.ch.ApplyMacros(ctx, replicaName); err != nil {
			log.Fatal().Stack().Msgf("can't ApplyMacros to %s error: %v", replicaPath, err)
		}
		// CREATE registers the inner table of a view under TO INNER UUID, not under the view UUID
		uuidRE := replicatedUuidRE
		if strings.HasPrefix(schema.Query, "CREATE MATERIALIZED VIEW") && strings.Contains(schema.Query, " TO INNER UUID ") {
			uuidRE = toInnerUUIDRE
		}
		if matches = uuidRE.FindAllStringSubmatch(schema.Query, 1); len(matches) > 0 {
			resolvedReplicaPath = strings.Replace(resolvedReplicaPath, "{uuid}", matches[0][1], -1)
		}
		if version < 19017000 {
			resolvedReplicaPath = strings.NewReplacer("{database}", schema.Database, "{table}", schema.Table).Replace(resolvedReplicaPath)
		}

		isReplicaPresent := uint64(0)
		fullReplicaPath := path.Join(resolvedReplicaPath, "replicas", resolvedReplicaName)
		if err = b.ch.SelectSingleRow(ctx, &isReplicaPresent, "SELECT count() FROM system.zookeeper WHERE path=?", fullReplicaPath); err != nil {
			log.Warn().Msgf("can't check replica %s in system.zookeeper error: %v", fullReplicaPath, err)
		}
		if isReplicaPresent == 0 {
			// A different local table using this resolved path = a foreign/renamed table occupying it on THIS
			// node, so rebind (https://github.com/Altinity/clickhouse-backup/issues/849). HA-safe: system.replicas
			// is node-local, a real sibling (https://github.com/Altinity/clickhouse-backup/issues/1428) is remote.
			otherTablesWithSameZKPath := ""
			if err = b.ch.SelectSingleRow(ctx, &otherTablesWithSameZKPath, "SELECT arrayStringConcat(groupArray(concat(database,'.',table)),', ') FROM system.replicas WHERE zookeeper_path=? AND concat(database,'::',table)!=?", resolvedReplicaPath, schema.Database+"::"+schema.Table); err != nil {
				log.Warn().Msgf("can't check system.replicas for %s error: %v", resolvedReplicaPath, err)
			}
			if otherTablesWithSameZKPath == "" {
				// No local table here: a remote HA sibling (join, safe default) or async-stale leftovers after
				// DROP. Indistinguishable in ZK, so rebind only when explicitly opted in.
				if !b.cfg.ClickHouse.RebindReplicaPathIfExists {
					return nil
				}
				isTablePathStale := uint64(0)
				if err = b.ch.SelectSingleRow(ctx, &isTablePathStale, "SELECT count() FROM system.zookeeper WHERE path=?", resolvedReplicaPath); err != nil {
					// path does not exist => clean state, nothing to do
					return nil
				}
				if isTablePathStale == 0 {
					return nil
				}
				log.Warn().Msgf("zookeeper path %s still has %d children but replica entry is absent, rebind_replica_path_if_exists=true => will rebind to fresh replica path", resolvedReplicaPath, isTablePathStale)
			} else {
				log.Warn().Msgf("zookeeper path %s is already used by other local table(s) %s in system.replicas, will rebind to fresh replica path", resolvedReplicaPath, otherTablesWithSameZKPath)
			}
		} else if b.cfg.ClickHouse.DropReplicaIfExists {
			// Our own replica entry is still in ZooKeeper, drop it and keep the original replication path from the
			// backup DDL instead of rebinding to default_replica_path, https://github.com/Altinity/clickhouse-backup/issues/1162
			if dropErr := b.dropLeftoverReplica(ctx, schema, version, resolvedReplicaPath, resolvedReplicaName); dropErr != nil {
				return dropErr
			}
			if version < 19017000 {
				schema.Query = strings.NewReplacer("{database}", schema.Database, "{table}", schema.Table).Replace(schema.Query)
			}
			return nil
		} else if _, isNonSharded := b.nonShardedReplicated[metadata.TableTitle{Database: schema.Database, Table: schema.Table}]; isNonSharded {
			// default_replica_path contains {shard}, rebind would turn the table shared by the whole cluster into a sharded one,
			// https://github.com/Altinity/clickhouse-backup/issues/1181
			log.Warn().Msgf("replica %s of non-sharded replicated table `%s`.`%s` already exists in system.zookeeper, skip_restore_non_sharded_replicated_tables=true => keep the original replica path, use drop_replica_if_exists=true to drop the existing replica", fullReplicaPath, schema.Database, schema.Table)
			if version < 19017000 {
				schema.Query = strings.NewReplacer("{database}", schema.Database, "{table}", schema.Table).Replace(schema.Query)
			}
			return nil
		}
		newReplicaPath := b.cfg.ClickHouse.DefaultReplicaPath
		newReplicaName := b.cfg.ClickHouse.DefaultReplicaName
		log.Warn().Msgf("replica %s already exists in system.zookeeper will replace to %s", fullReplicaPath, path.Join(newReplicaPath, "replicas", newReplicaName))
		if shortSyntax {
			schema.Query = strings.Replace(schema.Query, engine+"()", engine+"('"+newReplicaPath+"','"+newReplicaName+"')", 1)
		} else {
			schema.Query = strings.Replace(schema.Query, engine+"('"+replicaPath+"'"+delimiter+"'"+replicaName+"')", engine+"('"+newReplicaPath+"', '"+newReplicaName+"')", 1)
		}
		if version < 19017000 {
			schema.Query = strings.NewReplacer("{database}", schema.Database, "{table}", schema.Table).Replace(schema.Query)
		}
	}
	return nil
}

// dropLeftoverReplica removes our own leftover replica entry from ZooKeeper with
// `SYSTEM DROP REPLICA ... FROM ZKPATH ...`, so the table can be restored with the original replication path
// from the backup DDL, https://github.com/Altinity/clickhouse-backup/issues/1162
// The statement is deliberately executed without ON CLUSTER, replica name and path are already resolved with
// the macros of THIS node and would be wrong on any other node.
func (b *Backuper) dropLeftoverReplica(ctx context.Context, schema *metadata.TableMetadata, version int, resolvedReplicaPath, resolvedReplicaName string) error {
	fullReplicaPath := path.Join(resolvedReplicaPath, "replicas", resolvedReplicaName)
	// SYSTEM DROP REPLICA ... FROM ZKPATH ... is available since ClickHouse 20.4
	if version < 20004000 {
		return fmt.Errorf("drop_replica_if_exists=true, but `SYSTEM DROP REPLICA ... FROM ZKPATH ...` requires ClickHouse >= 20.4, current version %d, replica %s already exists", version, fullReplicaPath)
	}
	// a local table still using this path can't be dropped from ZooKeeper, ClickHouse rejects such DROP REPLICA
	localTablesWithSameZKPath := ""
	if err := b.ch.SelectSingleRow(ctx, &localTablesWithSameZKPath, "SELECT arrayStringConcat(groupArray(concat(database,'.',table)),', ') FROM system.replicas WHERE zookeeper_path=?", resolvedReplicaPath); err != nil {
		return errors.Wrapf(err, "drop_replica_if_exists=true, can't check system.replicas for %s", resolvedReplicaPath)
	}
	if localTablesWithSameZKPath != "" {
		return fmt.Errorf("drop_replica_if_exists=true, but zookeeper path %s is still used by local table(s) %s, drop them first or use rebind_replica_path_if_exists", resolvedReplicaPath, localTablesWithSameZKPath)
	}
	log.Warn().Msgf("replica %s already exists in system.zookeeper, drop_replica_if_exists=true => will drop it and keep the original replica path for `%s`.`%s`", fullReplicaPath, schema.Database, schema.Table)
	if err := b.ch.QueryContext(ctx, fmt.Sprintf("SYSTEM DROP REPLICA '%s' FROM ZKPATH '%s'", resolvedReplicaName, resolvedReplicaPath)); err != nil {
		return errors.Wrapf(err, "drop_replica_if_exists=true, SYSTEM DROP REPLICA '%s' FROM ZKPATH '%s' error", resolvedReplicaName, resolvedReplicaPath)
	}
	return nil
}

func (b *Backuper) replaceUUIDMacroValue(schema *metadata.TableMetadata) {
	if b.cfg.General.RestoreSchemaOnCluster == "" && strings.Contains(schema.Query, "{uuid}") && strings.Contains(schema.Query, "Replicated") {
		if !strings.Contains(schema.Query, "UUID") {
			log.Warn().Msgf("table query doesn't contains UUID, can't guarantee properly restore for ReplicatedMergeTree")
		} else {
			schema.Query = UUIDWithMergeTreeRE.ReplaceAllString(schema.Query, "$1$2$3'$4'$5$4$7")
		}
	}
}

func (b *Backuper) replaceCreateToAttachForView(schema *metadata.TableMetadata) {
	schema.Query = strings.Replace(
		schema.Query, "CREATE MATERIALIZED VIEW", "ATTACH MATERIALIZED VIEW", 1,
	)
	schema.Query = strings.Replace(
		schema.Query, "CREATE WINDOW VIEW", "ATTACH WINDOW VIEW", 1,
	)
	schema.Query = strings.Replace(
		schema.Query, "CREATE LIVE VIEW", "ATTACH LIVE VIEW", 1,
	)
}

// checkClusterTablesHaveDataBeforeDrop returns an error if any of the tables that restore
// would drop ON CLUSTER currently contain rows on any replica. Triggered only when
// restore_schema_on_cluster is set via config, RESTORE_SCHEMA_ON_CLUSTER env var is empty
// and --rm/--drop is not provided. https://github.com/Altinity/clickhouse-backup/issues/1325
func (b *Backuper) checkClusterTablesHaveDataBeforeDrop(ctx context.Context, tablesForRestore ListOfTables, version int) error {
	if len(tablesForRestore) == 0 {
		return nil
	}
	// system.tables.total_rows appeared in ClickHouse 20.4 (commit 2489481a46a, "Add total_rows to the system.tables").
	if version < 20004000 {
		log.Warn().Int("version", version).Msg("checkClusterTablesHaveDataBeforeDrop: skipped, system.tables.total_rows requires ClickHouse >= 20.4")
		return nil
	}
	cluster, err := b.ch.ApplyMacros(ctx, b.cfg.General.RestoreSchemaOnCluster)
	if err != nil {
		return errors.Wrapf(err, "checkClusterTablesHaveDataBeforeDrop: can't apply macros to cluster name '%s'", b.cfg.General.RestoreSchemaOnCluster)
	}
	tableTuples := make([]string, 0, len(tablesForRestore))
	for _, t := range tablesForRestore {
		db := t.Database
		if mapped, ok := b.cfg.General.RestoreDatabaseMapping[db]; ok {
			db = mapped
		}
		tbl := t.Table
		if mapped, ok := b.cfg.General.RestoreTableMapping[tbl]; ok {
			tbl = mapped
		}
		tableTuples = append(tableTuples, fmt.Sprintf("('%s','%s')",
			strings.ReplaceAll(db, "'", "\\'"), strings.ReplaceAll(tbl, "'", "\\'")))
	}
	var nonEmpty []struct {
		Database  string `ch:"database"`
		Name      string `ch:"name"`
		TotalRows uint64 `ch:"total_rows"`
	}
	query := fmt.Sprintf(
		"SELECT database, name, sum(total_rows) AS total_rows FROM clusterAllReplicas('%s', system.tables) "+
			"WHERE (database, name) IN (%s) GROUP BY database, name HAVING total_rows > 0 ORDER BY total_rows DESC LIMIT 10",
		cluster, strings.Join(tableTuples, ","),
	)
	log.Debug().Str("query", query).Msg("checkClusterTablesHaveDataBeforeDrop")
	if err := b.ch.SelectContext(ctx, &nonEmpty, query); err != nil {
		return errors.Wrapf(err, "checkClusterTablesHaveDataBeforeDrop: clusterAllReplicas('%s', system.parts) failed", cluster)
	}
	if len(nonEmpty) == 0 {
		return nil
	}
	names := make([]string, 0, len(nonEmpty))
	for _, r := range nonEmpty {
		names = append(names, fmt.Sprintf("`%s`.`%s` (rows=%d)", r.Database, r.Name, r.TotalRows))
	}
	return errors.Errorf(
		"restore_schema_on_cluster='%s' is set and the following tables contain data across the cluster: %s. "+
			"Restore would drop these tables on every replica. Re-run with --rm (or --drop) to explicitly confirm dropping, "+
			"or set RESTORE_SCHEMA_ON_CLUSTER env var to acknowledge the cluster scope. "+
			"See https://github.com/Altinity/clickhouse-backup/issues/1325",
		cluster, strings.Join(names, ", "),
	)
}

func (b *Backuper) dropExistsTables(tablesForDrop ListOfTables, databaseEngines map[string]string, ignoreDependencies bool, version int, schemaAsAttach bool) error {
	var dropErr error
	dropRetries := 0
	totalRetries := len(tablesForDrop)
	for dropRetries < totalRetries {
		var notDroppedTables ListOfTables
		for i, schema := range tablesForDrop {
			if schema.Query == "" {
				possibleQueries := []string{
					fmt.Sprintf("CREATE DICTIONARY `%s`.`%s`", schema.Database, schema.Table),
					fmt.Sprintf("CREATE MATERIALIZED VIEW `%s`.`%s`", schema.Database, schema.Table),
				}
				if len(schema.Parts) > 0 {
					possibleQueries = append([]string{
						fmt.Sprintf("CREATE TABLE `%s`.`%s`", schema.Database, schema.Table),
					}, possibleQueries...)
				}
				for _, query := range possibleQueries {
					dropErr = b.ch.DropOrDetachTable(clickhouse.Table{
						Database: schema.Database,
						Name:     schema.Table,
					}, query, b.cfg.General.RestoreSchemaOnCluster, ignoreDependencies, version, b.DefaultDataPath, schemaAsAttach, databaseEngines[schema.Database])
					if dropErr == nil {
						tablesForDrop[i].Query = query
						break
					}
				}
			} else {
				dropErr = b.ch.DropOrDetachTable(clickhouse.Table{
					Database: schema.Database,
					Name:     schema.Table,
				}, schema.Query, b.cfg.General.RestoreSchemaOnCluster, ignoreDependencies, version, b.DefaultDataPath, schemaAsAttach, databaseEngines[schema.Database])
			}

			if dropErr != nil {
				dropRetries++
				if dropRetries >= totalRetries {
					return errors.Wrapf(
						dropErr, "can't drop table `%s`.`%s` after %d times, please check your schema dependencies",
						schema.Database, schema.Table, dropRetries,
					)
				}

				log.Warn().Msgf(
					"can't drop table '%s.%s': %v, will try again", schema.Database, schema.Table, dropErr,
				)
				notDroppedTables = append(notDroppedTables, schema)
			}
		}
		tablesForDrop = notDroppedTables
		if len(tablesForDrop) == 0 {
			break
		}
	}
	return nil
}

// RestoreData - restore data for tables matched by tablePattern from backupName
func (b *Backuper) RestoreData(ctx context.Context, backupName string, backupMetadata metadata.BackupMetadata, dataOnly bool, metadataPath, tablePattern string, partitions, skipProjections []string, disks []clickhouse.Disk, version int, replicatedCopyToDetached bool, filteredTables ListOfTables, existingTablesSnapshot []clickhouse.Table) error {
	var err error
	startRestoreData := time.Now()
	diskMap := make(map[string]string, len(disks))
	diskTypes := make(map[string]string, len(disks))
	for _, disk := range disks {
		diskMap[disk.Name] = disk.Path
		diskTypes[disk.Name] = disk.Type
	}
	for diskName := range backupMetadata.DiskTypes {
		if _, exists := diskTypes[diskName]; !exists {
			diskTypes[diskName] = backupMetadata.DiskTypes[diskName]
		}
	}
	var tablesForRestore ListOfTables
	var partitionsNameList map[metadata.TableTitle][]string

	// Use pre-filtered tables if provided (e.g., when --skip-empty-tables was used)
	if filteredTables != nil && len(filteredTables) > 0 {
		tablesForRestore = filteredTables
		// Still need to get partitionsNameList
		_, partitionsNameList, err = b.getTableListByPatternLocal(ctx, metadataPath, tablePattern, false, partitions)
		if err != nil && !os.IsNotExist(err) {
			return errors.Wrap(err, "getTableListByPatternLocal for filtered tables")
		}
	} else {
		tablesForRestore, partitionsNameList, err = b.getTableListByPatternLocal(ctx, metadataPath, tablePattern, false, partitions)
		if err != nil {
			// fix https://github.com/Altinity/clickhouse-backup/issues/832
			if b.cfg.General.AllowEmptyBackups && os.IsNotExist(err) {
				log.Warn().Msgf("b.getTableListByPatternLocal return error: %v", err)
				return nil
			}
			return errors.Wrap(err, "getTableListByPatternLocal")
		}
	}
	if len(tablesForRestore) == 0 {
		if b.cfg.General.AllowEmptyBackups {
			log.Warn().Msgf("not found schemas by %s in %s", tablePattern, backupName)
			return nil
		}
		return errors.Errorf("not found schemas schemas by %s in %s", tablePattern, backupName)
	}
	log.Debug().Msgf("found %d tables with data in backup", len(tablesForRestore))
	if b.isEmbedded {
		err = b.restoreDataEmbedded(ctx, backupName, dataOnly, version, tablesForRestore, partitionsNameList)
	} else {
		// tables declared with `SETTINGS disk = disk(...)` bring their own disk, which exists only after the
		// schema is restored and usually under another generated name,
		// https://github.com/Altinity/clickhouse-backup/issues/943
		if disks, err = b.resolveCustomDiskAliases(ctx, tablesForRestore, backupMetadata.Disks, disks, diskMap, diskTypes); err != nil {
			return errors.Wrap(err, "resolveCustomDiskAliases")
		}
		err = b.restoreDataRegular(ctx, backupName, backupMetadata, tablePattern, tablesForRestore, diskMap, diskTypes, disks, skipProjections, replicatedCopyToDetached, existingTablesSnapshot)
	}
	if err != nil {
		return errors.Wrap(err, "restoreData")
	}
	log.Info().Fields(map[string]interface{}{
		"backup":    backupName,
		"operation": "restore_data",
	}).Str("duration", utils.HumanizeDuration(time.Since(startRestoreData))).Msg("done")
	return nil
}

// waitForObjectStorageCleanup waits for ClickHouse 26.2+ BlobKillerThread to drain the in-memory blob removal queue.
// In 26.2+, DROP TABLE only marks metadata as deleted synchronously; actual blob deletion is always async via BlobKillerThread.
// See: https://gist.github.com/Slach/05a00a72d2fb453bd84cd4b54522f596,
// Tries `SYSTEM WAIT BLOBS CLEANUP` first (available when ClickHouse will release it)
func (b *Backuper) waitForObjectStorageCleanup(ctx context.Context, disks []clickhouse.Disk, version int) error {
	if version < 26003000 {
		return nil
	}
	for _, disk := range disks {
		if b.isDiskTypeObject(disk.Type) {
			log.Warn().Str("disk", disk.Name).Str("type", disk.Type).Msg("ClickHouse >= 26.2: waiting for BlobKillerThread to drain async object storage deletion queue after DROP TABLE, look details https://github.com/ClickHouse/ClickHouse/issues/99996")
			if err := b.ch.QueryContext(ctx, "SYSTEM WAIT BLOBS CLEANUP ?", disk.Name); err != nil {
				if !strings.Contains(err.Error(), "is not an object storage disk") {
					return errors.Wrap(err, fmt.Sprintf("SYSTEM WAIT BLOBS CLEANUP '%s', failed", disk.Name))
				}
			}
		}
	}
	return nil
}

func (b *Backuper) restoreDataEmbedded(ctx context.Context, backupName string, dataOnly bool, version int, tablesForRestore ListOfTables, partitionsNameList map[metadata.TableTitle][]string) error {
	if b.EmbeddedOnClusterWorker {
		log.Info().Msgf("--%s: skip RESTORE SQL, the initiator restores data ON CLUSTER", embeddedOnClusterWorkerFlag)
		return nil
	}
	return b.restoreEmbedded(ctx, backupName, false, dataOnly, version, tablesForRestore, partitionsNameList)
}

func (b *Backuper) restoreDataRegular(ctx context.Context, backupName string, backupMetadata metadata.BackupMetadata, tablePattern string, tablesForRestore ListOfTables, diskMap, diskTypes map[string]string, disks []clickhouse.Disk, skipProjections []string, replicatedCopyToDetached bool, existingTablesSnapshot []clickhouse.Table) error {
	tablesToRewriteKeys, dstTablesMap, err := b.restoreDataRegularPrepare(ctx, tablePattern, tablesForRestore, disks, existingTablesSnapshot)
	if err != nil {
		return err
	}

	restoreBackupWorkingGroup, restoreCtx := errgroup.WithContext(ctx)
	restoreBackupWorkingGroup.SetLimit(max(b.cfg.ClickHouse.MaxConnections, 1))

	for i := range tablesForRestore {
		table := *tablesForRestore[i]
		idx := i
		restoreBackupWorkingGroup.Go(func() error {
			return b.restoreOneTable(restoreCtx, backupName, backupMetadata, table, dstTablesMap, tablesToRewriteKeys, diskMap, diskTypes, disks, skipProjections, replicatedCopyToDetached, fmt.Sprintf("%d/%d", idx+1, len(tablesForRestore)))
		})
	}
	if wgWaitErr := restoreBackupWorkingGroup.Wait(); wgWaitErr != nil {
		return errors.Wrap(wgWaitErr, "one of restoreDataRegular go-routine return error")
	}
	return nil
}

// restoreDataRegularPrepare resolves which tables need object disk key rewrite, validates that all tables
// for restore exist in system.tables and filters parts/files by existing disks,
// returns tables to rewrite keys and destination tables map
func (b *Backuper) restoreDataRegularPrepare(ctx context.Context, tablePattern string, tablesForRestore ListOfTables, disks []clickhouse.Disk, existingTablesSnapshot []clickhouse.Table) (map[metadata.TableTitle]bool, map[metadata.TableTitle]clickhouse.Table, error) {
	if len(b.cfg.General.RestoreDatabaseMapping) > 0 {
		tablePattern = b.changeTablePatternFromRestoreMapping(tablePattern, "database")
	}
	// https://github.com/Altinity/clickhouse-backup/issues/937
	if len(b.cfg.General.RestoreTableMapping) > 0 {
		tablePattern = b.changeTablePatternFromRestoreMapping(tablePattern, "table")
	}

	// Use existing tables snapshot for object disk key rewrite detection
	// (captured before RestoreSchema potentially dropped tables with --rm flag)
	// https://github.com/Altinity/clickhouse-backup/issues/1265
	tablesToRewriteKeys := b.determineTablesForObjectDiskKeyRewrite(tablesForRestore, existingTablesSnapshot, disks)

	// Now get CURRENT tables (after RestoreSchema created them) for validation and dst table mapping
	chTables, err := b.ch.GetTables(ctx, tablePattern)
	if err != nil {
		return nil, nil, errors.Wrap(err, "ch.GetTables")
	}
	dstTablesMap := b.prepareDstTablesMap(chTables)

	missingTables := b.checkMissingTables(tablesForRestore, chTables)
	if len(missingTables) > 0 {
		return nil, nil, errors.Errorf("%s is not created. Restore schema first or create missing tables manually", strings.Join(missingTables, ", "))
	}

	b.filterPartsAndFilesByDisk(tablesForRestore, disks)
	return tablesToRewriteKeys, dstTablesMap, nil
}

// resolveOrigTableNames reverses restore database/table mapping, tablesForRestore already contains mapped names
// from getTablesForRestoreLocal but the backup files are stored under the original names
func (b *Backuper) resolveOrigTableNames(table metadata.TableMetadata) (origDatabase, origTable string) {
	reverseDatabaseMapping := make(map[string]string)
	for origDB, targetDB := range b.cfg.General.RestoreDatabaseMapping {
		reverseDatabaseMapping[targetDB] = origDB
	}
	reverseTableMapping := make(map[string]string)
	for origName, targetName := range b.cfg.General.RestoreTableMapping {
		reverseTableMapping[targetName] = origName
	}

	// Reverse database mapping to get original database name
	origDatabase = table.Database
	if origDB, wasReverseMapped := reverseDatabaseMapping[table.Database]; wasReverseMapped {
		origDatabase = origDB
	}

	// Reverse table mapping to get original table name
	origTable = table.Table
	// Try full qualified name first
	fullMappedName := table.Database + "." + table.Table
	if origName, wasReverseMapped := reverseTableMapping[fullMappedName]; wasReverseMapped {
		// origName might contain database (e.g., orig_db.orig_table)
		if strings.Contains(origName, ".") {
			parts := strings.SplitN(origName, ".", 2)
			origDatabase = parts[0]
			origTable = parts[1]
		} else {
			origTable = origName
		}
	} else if origName, wasReverseMapped := reverseTableMapping[table.Table]; wasReverseMapped {
		// Handle origName with database prefix
		if strings.Contains(origName, ".") {
			parts := strings.SplitN(origName, ".", 2)
			origDatabase = parts[0]
			origTable = parts[1]
		} else {
			origTable = origName
		}
	}
	return origDatabase, origTable
}

// restoreOneTable restores data of a single table (parts/files already filtered by disk) via ATTACH or parts copy,
// applies its in-progress mutations and logs progress
func (b *Backuper) restoreOneTable(ctx context.Context, backupName string, backupMetadata metadata.BackupMetadata, table metadata.TableMetadata, dstTablesMap map[metadata.TableTitle]clickhouse.Table, tablesToRewriteKeys map[metadata.TableTitle]bool, diskMap, diskTypes map[string]string, disks []clickhouse.Disk, skipProjections []string, replicatedCopyToDetached bool, progress string) error {
	tableRestoreStartTime := time.Now()
	dstDatabase := table.Database
	dstTableName := table.Table
	origDatabase, origTable := b.resolveOrigTableNames(table)
	logger := log.With().Str("table", fmt.Sprintf("%s.%s", dstDatabase, dstTableName)).Logger()
	dstTable, ok := dstTablesMap[metadata.TableTitle{
		Database: dstDatabase,
		Table:    dstTableName}]
	if !ok {
		return errors.Errorf("can't find '%s.%s' in current system.tables", dstDatabase, dstTableName)
	}
	// Check if this table needs key rewriting using ORIGINAL names
	keySuffix := ""
	originalTableTitle := metadata.TableTitle{Database: origDatabase, Table: origTable}
	if _, exists := tablesToRewriteKeys[originalTableTitle]; exists {
		keySuffix = objectKeySuffix(backupName, dstDatabase, dstTableName)
	}

	// https://github.com/Altinity/clickhouse-backup/issues/529
	if b.cfg.ClickHouse.RestoreAsAttach {
		if restoreErr := b.restoreDataRegularByAttach(ctx, backupName, backupMetadata, origDatabase, origTable, diskMap, diskTypes, disks, dstTable, skipProjections, logger, replicatedCopyToDetached, keySuffix, table); restoreErr != nil {
			return errors.Wrap(restoreErr, "restoreDataRegularByAttach")
		}
	} else {
		if restoreErr := b.restoreDataRegularByParts(ctx, backupName, backupMetadata, origDatabase, origTable, diskMap, diskTypes, disks, dstTable, skipProjections, logger, replicatedCopyToDetached, keySuffix, table); restoreErr != nil {
			return errors.Wrap(restoreErr, "restoreDataRegularByParts")
		}
	}
	// https://github.com/Altinity/clickhouse-backup/issues/529
	for _, mutation := range table.Mutations {
		if err := b.ch.ApplyMutation(ctx, table, mutation); err != nil {
			log.Warn().Msgf("can't apply mutation %s for table `%s`.`%s`	: %v", mutation.Command, table.Database, table.Table, err)
		}
	}
	log.Info().Fields(map[string]interface{}{
		"duration":  utils.HumanizeDuration(time.Since(tableRestoreStartTime)),
		"operation": "restoreDataRegular",
		"database":  dstTable.Database,
		"table":     dstTable.Name,
		"progress":  progress,
	}).Msg("done")
	return nil
}

func (b *Backuper) restoreDataRegularByAttach(ctx context.Context, backupName string, backupMetadata metadata.BackupMetadata, origDatabase, origTable string, diskMap, diskTypes map[string]string, disks []clickhouse.Disk, dstTable clickhouse.Table, skipProjections []string, logger zerolog.Logger, replicatedCopyToDetached bool, keySuffix string, filteredTableMetadata metadata.TableMetadata) error {
	// For Replicated*MergeTree tables with replicatedCopyToDetached, copy parts to detached folder
	copyToDetached := replicatedCopyToDetached && strings.Contains(dstTable.Engine, "Replicated")

	// Use filtered table metadata from tablesForRestore (contains only parts matching partition filter)
	// Set database and table names to original names for backup file lookup
	backupTable := filteredTableMetadata
	backupTable.Database = origDatabase
	backupTable.Table = origTable

	if err := b.prepareRequiredPartsForRestore(ctx, backupName, backupMetadata, backupTable, diskMap, disks); err != nil {
		return errors.Wrapf(err, "can't prepare required data parts '%s.%s'", backupTable.Database, backupTable.Table)
	}
	var size int64
	var err error
	start := time.Now()
	logger.
		Info().
		Str("size", utils.FormatBytes(uint64(size))).
		Str("database", backupTable.Database).
		Str("table", backupTable.Table).
		Msg("download object_disks start")
	// object disk metadata is copied and its keys are rewritten in the shadow before it is linked into the table,
	// otherwise an interrupted restore leaves the table pointing to the object keys of the source table
	// and DROP TABLE of the copy deletes the source data, https://github.com/Altinity/clickhouse-backup/issues/1568
	if size, err = b.downloadObjectDiskParts(ctx, backupName, backupMetadata, backupTable, diskMap, diskTypes, disks, keySuffix); err != nil {
		return errors.Wrapf(err, "can't restore object_disk server-side copy data parts '%s.%s'", backupTable.Database, backupTable.Table)
	}
	if err := filesystemhelper.HardlinkBackupPartsToStorage(backupName, b.filterOutPlainDiskParts(backupMetadata, backupTable), disks, diskMap, dstTable.DataPaths, skipProjections, b.ch, copyToDetached); err != nil {
		if copyToDetached {
			return errors.Wrapf(err, "can't copy data to detached '%s.%s'", backupTable.Database, backupTable.Table)
		}
		return errors.Wrapf(err, "can't copy data to storage '%s.%s'", backupTable.Database, backupTable.Table)
	}
	if copyToDetached {
		logger.Debug().Msg("data to 'detached' copied")
	} else {
		logger.Debug().Msg("data to 'storage' copied")
	}
	if plainSize, plainErr := b.restorePlainDiskParts(ctx, backupName, backupMetadata, backupTable, dstTable, disks); plainErr != nil {
		return errors.Wrapf(plainErr, "can't restore plain disk data parts '%s.%s'", backupTable.Database, backupTable.Table)
	} else {
		size += plainSize
	}
	if size > 0 {
		logger.
			Info().
			Str("duration", utils.HumanizeDuration(time.Since(start))).
			Str("size", utils.FormatBytes(uint64(size))).
			Str("database", backupTable.Database).
			Str("table", backupTable.Table).
			Msg("download object_disks finish")
	}
	// Skip ATTACH TABLE for Replicated*MergeTree tables if replicatedCopyToDetached is true
	if !replicatedCopyToDetached || !strings.Contains(dstTable.Engine, "Replicated") {
		attachTable := metadata.TableMetadata{
			Database: dstTable.Database,
			Table:    dstTable.Name,
			Parts:    backupTable.Parts,
			// Query is required for AttachTable to detect Replicated*MergeTree and run
			// SYSTEM DROP REPLICA + SYSTEM RESTORE REPLICA; without it the regex never
			// matches and replicated parts stay unregistered in ZooKeeper (empty table).
			Query: backupTable.Query,
		}
		if err := b.ch.AttachTable(ctx, attachTable, dstTable); err != nil {
			return errors.Wrapf(err, "can't attach table '%s.%s'", dstTable.Database, dstTable.Name)
		}
	} else {
		logger.Info().Msg("skipping ATTACH TABLE for Replicated*MergeTree table due to --replicated-copy-to-detached flag")
	}
	return nil
}

func (b *Backuper) restoreDataRegularByParts(ctx context.Context, backupName string, backupMetadata metadata.BackupMetadata, origDatabase, origTable string, diskMap, diskTypes map[string]string, disks []clickhouse.Disk, dstTable clickhouse.Table, skipProjections []string, logger zerolog.Logger, replicatedCopyToDetached bool, keySuffix string, filteredTableMetadata metadata.TableMetadata) error {
	// Use filtered table metadata from tablesForRestore (contains only parts matching partition filter)
	// Set database and table names to original names for backup file lookup
	backupTable := filteredTableMetadata
	backupTable.Database = origDatabase
	backupTable.Table = origTable

	attachParts := !replicatedCopyToDetached || !strings.Contains(dstTable.Engine, "Replicated")
	// before 25.4 ClickHouse rejects ATTACH PART for a table whose storage policy has a plain/plain_rewritable disk,
	// wherever its parts are, https://github.com/ClickHouse/ClickHouse/commit/b2a1123c13e, ATTACH TABLE works there
	if attachParts && b.isTableOnPlainDisks(&dstTable, disks) && len(b.filterOutPlainDiskParts(backupMetadata, backupTable).Parts) > 0 {
		version, versionErr := b.ch.GetVersion(ctx)
		if versionErr != nil {
			return errors.Wrap(versionErr, "restoreDataRegularByParts: b.ch.GetVersion")
		}
		if version < 25004000 {
			return errors.Errorf("ClickHouse %d rejects ATTACH PART for `%s`.`%s`, its storage policy has plain/plain_rewritable disks, ClickHouse 25.4+ is required, or set clickhouse.restore_as_attach: true (CLICKHOUSE_RESTORE_AS_ATTACH=true)", version, dstTable.Database, dstTable.Name)
		}
	}
	if err := b.prepareRequiredPartsForRestore(ctx, backupName, backupMetadata, backupTable, diskMap, disks); err != nil {
		return errors.Wrapf(err, "can't prepare required data parts '%s.%s'", backupTable.Database, backupTable.Table)
	}
	logger.Info().Msg("download object_disks start")
	var size int64
	var err error
	start := time.Now()
	// object disk metadata is copied and its keys are rewritten in the shadow before it is linked into `detached`,
	// otherwise an interrupted restore leaves `detached` pointing to the object keys of the source table
	// and DROP TABLE of the copy deletes the source data, https://github.com/Altinity/clickhouse-backup/issues/1568
	if size, err = b.downloadObjectDiskParts(ctx, backupName, backupMetadata, backupTable, diskMap, diskTypes, disks, keySuffix); err != nil {
		return errors.Wrapf(err, "can't restore object_disk server-side copy data parts '%s.%s'", backupTable.Database, backupTable.Table)
	}
	if err := filesystemhelper.HardlinkBackupPartsToStorage(backupName, b.filterOutPlainDiskParts(backupMetadata, backupTable), disks, diskMap, dstTable.DataPaths, skipProjections, b.ch, true); err != nil {
		return errors.Wrapf(err, "can't copy data to detached `%s`.`%s`", dstTable.Database, dstTable.Name)
	}
	logger.Debug().Msg("data to 'detached' copied")
	if plainSize, plainErr := b.restorePlainDiskParts(ctx, backupName, backupMetadata, backupTable, dstTable, disks); plainErr != nil {
		return errors.Wrapf(plainErr, "can't restore plain disk data parts '%s.%s'", backupTable.Database, backupTable.Table)
	} else {
		size += plainSize
	}
	log.Info().Str("duration", utils.HumanizeDuration(time.Since(start))).Str("size", utils.FormatBytes(uint64(size))).Str("database", backupTable.Database).Str("table", backupTable.Table).Msg("download object_disks finish")
	// Skip ATTACH PART for Replicated*MergeTree tables if replicatedCopyToDetached is true
	if attachParts {
		attachTable := metadata.TableMetadata{
			Database: dstTable.Database,
			Table:    dstTable.Name,
			Parts:    backupTable.Parts,
		}
		if err := b.ch.AttachDataParts(attachTable, dstTable); err != nil {
			return errors.Wrapf(err, "can't attach data parts for table '%s.%s'", dstTable.Database, dstTable.Name)
		}
	} else {
		logger.Info().Msg("skipping ATTACH PART for Replicated*MergeTree table due to --replicated-copy-to-detached flag")
	}
	return nil
}

func (b *Backuper) prepareRequiredPartsForRestore(ctx context.Context, backupName string, backupMetadata metadata.BackupMetadata, backupTable metadata.TableMetadata, diskMap map[string]string, disks []clickhouse.Disk) error {
	if backupMetadata.RequiredBackup == "" {
		return nil
	}
	dbAndTableDir := path.Join(common.TablePathEncode(backupTable.Database), common.TablePathEncode(backupTable.Table))
	requiredMetadata := newRequiredMetadataCache()
	for diskName, parts := range backupTable.Parts {
		for _, part := range parts {
			activeDisk := diskName
			if part.RebalancedDisk != "" {
				activeDisk = part.RebalancedDisk
			}
			diskPath, exists := diskMap[activeDisk]
			if !exists {
				return errors.Errorf("disk %s not found in diskMap", activeDisk)
			}
			dstPath := path.Join(diskPath, "backup", backupName, "shadow", dbAndTableDir, activeDisk, part.Name)
			if _, err := os.Stat(dstPath); err == nil {
				continue
			} else if !os.IsNotExist(err) {
				return errors.Wrapf(err, "%s stat return error", dstPath)
			}
			if !part.Required {
				if err := b.downloadRequiredPartForRestore(ctx, backupMetadata, backupTable, backupTable, diskName, part, activeDisk, dstPath, dbAndTableDir, diskMap); err != nil {
					return err
				}
				continue
			}
			if err := b.restoreRequiredPart(ctx, backupMetadata, backupTable, diskName, part, activeDisk, dstPath, dbAndTableDir, diskMap, disks, requiredMetadata); err != nil {
				return err
			}
		}
	}
	return nil
}

func (b *Backuper) restoreRequiredPart(ctx context.Context, backupMetadata metadata.BackupMetadata, backupTable metadata.TableMetadata, diskName string, part metadata.Part, activeDisk, dstPath, dbAndTableDir string, diskMap map[string]string, disks []clickhouse.Disk, requiredMetadata *requiredMetadataCache) error {
	srcPath, found, err := b.findRequiredPartLocal(ctx, backupMetadata.RequiredBackup, backupTable, diskName, part, activeDisk, dbAndTableDir, diskMap, disks)
	if err != nil {
		return errors.Wrap(err, "findRequiredPartLocal")
	}
	if found {
		log.Info().Msgf("restore required part via hardlink %s -> %s", srcPath, dstPath)
		return b.makePartHardlinks(srcPath, dstPath)
	}

	requiredBackup, requiredTable, err := b.readRequiredMetadataCached(ctx, requiredMetadata, backupMetadata.RequiredBackup, metadata.TableTitle{Database: backupTable.Database, Table: backupTable.Table})
	if err != nil {
		return err
	}
	for requiredDisk, requiredParts := range requiredTable.Parts {
		for _, requiredPart := range requiredParts {
			if requiredPart.Name != part.Name {
				continue
			}
			if requiredPart.Required {
				return b.restoreRequiredPart(ctx, *requiredBackup, *requiredTable, requiredDisk, requiredPart, activeDisk, dstPath, dbAndTableDir, diskMap, disks, requiredMetadata)
			}
			return b.downloadRequiredPartForRestore(ctx, *requiredBackup, *requiredTable, backupTable, requiredDisk, part, activeDisk, dstPath, dbAndTableDir, diskMap)
		}
	}
	return errors.Errorf("part %s have required flag in %s, but not found in %s", part.Name, backupMetadata.BackupName, backupMetadata.RequiredBackup)
}

func (b *Backuper) findRequiredPartLocal(ctx context.Context, backupName string, backupTable metadata.TableMetadata, diskName string, part metadata.Part, activeDisk, dbAndTableDir string, diskMap map[string]string, disks []clickhouse.Disk) (string, bool, error) {
	requiredBackup, err := b.ReadBackupMetadataLocal(ctx, backupName)
	if err != nil {
		log.Debug().Msgf("required backup %s not found locally: %v", backupName, err)
		return "", false, nil
	}
	requiredTable, err := b.readLocalTableMetadata(backupName, backupTable.Database, backupTable.Table)
	if err != nil {
		return "", false, err
	}
	for requiredDisk, requiredParts := range requiredTable.Parts {
		for _, requiredPart := range requiredParts {
			if requiredPart.Name != part.Name {
				continue
			}
			requiredActiveDisk := requiredDisk
			if requiredPart.RebalancedDisk != "" {
				requiredActiveDisk = requiredPart.RebalancedDisk
			}
			if requiredPart.Required {
				return b.findRequiredPartLocal(ctx, requiredBackup.RequiredBackup, *requiredTable, requiredDisk, requiredPart, activeDisk, dbAndTableDir, diskMap, disks)
			}
			// a part moved between disks is referenced from another disk, hardlink can't cross filesystems,
			// download it from remote, see https://github.com/Altinity/clickhouse-backup/issues/1663
			if requiredActiveDisk != activeDisk {
				return "", false, nil
			}
			diskPath, exists := diskMap[requiredActiveDisk]
			if !exists {
				return "", false, errors.Errorf("disk %s not found in diskMap", requiredActiveDisk)
			}
			srcPath := path.Join(diskPath, "backup", backupName, "shadow", dbAndTableDir, requiredActiveDisk, part.Name)
			if _, statErr := os.Stat(srcPath); statErr == nil {
				return srcPath, true, nil
			} else if !os.IsNotExist(statErr) {
				return "", false, errors.Wrapf(statErr, "%s stat return error", srcPath)
			}
			return "", false, nil
		}
	}
	_ = diskName
	_ = disks
	return "", false, nil
}

func (b *Backuper) readLocalTableMetadata(backupName, database, table string) (*metadata.TableMetadata, error) {
	tm := &metadata.TableMetadata{}
	localFile := path.Join(b.DefaultDataPath, "backup", backupName, "metadata", common.TablePathEncode(database), fmt.Sprintf("%s.json", common.TablePathEncode(table)))
	if _, err := tm.Load(localFile); err != nil {
		return nil, errors.Wrapf(err, "load %s", localFile)
	}
	tm.LocalFile = localFile
	return tm, nil
}

func (b *Backuper) downloadRequiredPartForRestore(ctx context.Context, requiredBackup metadata.BackupMetadata, requiredTable metadata.TableMetadata, backupTable metadata.TableMetadata, remoteDisk string, part metadata.Part, activeDisk, dstPath, dbAndTableDir string, diskMap map[string]string) error {
	// the part is downloaded into the required backup directory and hardlinked from it, https://github.com/Altinity/clickhouse-backup/issues/1634
	unlockBackupDir, err := lockBackupDir(b.DefaultDataPath, requiredBackup.BackupName)
	if err != nil {
		return errors.Wrap(err, "lockBackupDir")
	}
	defer unlockBackupDir()
	requiredFiles, err, found := b.findRestoreRequiredPartRemote(ctx, requiredBackup, backupTable, activeDisk, remoteDisk, part, diskMap)
	if !found {
		requiredFiles, err, found = b.findRestoreRequiredPartRemote(ctx, requiredBackup, backupTable, activeDisk, activeDisk, part, diskMap)
	}
	if !found {
		for requiredDisk := range requiredBackup.Disks {
			if requiredDisk == remoteDisk || requiredDisk == activeDisk {
				continue
			}
			requiredFiles, err, found = b.findRestoreRequiredPartRemote(ctx, requiredBackup, backupTable, activeDisk, requiredDisk, part, diskMap)
			if found {
				break
			}
		}
	}
	if err != nil {
		return errors.Wrap(err, "findDiffOnePart")
	}
	if !found {
		requiredFiles = make(map[string]string)
		for requiredDisk, requiredParts := range requiredTable.Parts {
			for _, requiredPart := range requiredParts {
				if part.Name != requiredPart.Name {
					continue
				}
				diskPath, exists := diskMap[activeDisk]
				if !exists {
					return errors.Errorf("disk %s not found in diskMap", activeDisk)
				}
				localTableDir := path.Join(diskPath, "backup", requiredBackup.BackupName, "shadow", dbAndTableDir, activeDisk)
				for _, remoteFile := range requiredTable.Files[requiredDisk] {
					remoteFile = path.Join(requiredBackup.BackupName, "shadow", dbAndTableDir, remoteFile)
					requiredFiles[remoteFile] = localTableDir
				}
			}
		}
		if len(requiredFiles) == 0 {
			return errors.Errorf("%s.%s %s not found on %s", backupTable.Database, backupTable.Table, part.Name, requiredBackup.BackupName)
		}
	}
	diffRemoteFilesCache := map[string]*diffRemoteFileDownload{}
	diffRemoteFilesLock := &sync.Mutex{}
	for remoteFile, localDir := range requiredFiles {
		log.Info().Msgf("restore required part download %s -> %s", remoteFile, localDir)
		if _, err = b.downloadDiffRemoteFile(ctx, diffRemoteFilesLock, diffRemoteFilesCache, remoteFile, localDir); err != nil {
			return errors.Wrap(err, "downloadDiffRemoteFile")
		}
	}
	diskPath, exists := diskMap[activeDisk]
	if !exists {
		return errors.Errorf("disk %s not found in diskMap", activeDisk)
	}
	srcPath := path.Join(diskPath, "backup", requiredBackup.BackupName, "shadow", dbAndTableDir, activeDisk, part.Name)
	if err := b.makePartHardlinks(srcPath, dstPath); err != nil {
		return errors.Wrapf(err, "can't to add link to exists part %s -> %s error", dstPath, srcPath)
	}
	return nil
}

func (b *Backuper) findRestoreRequiredPartRemote(ctx context.Context, requiredBackup metadata.BackupMetadata, table metadata.TableMetadata, localDisk, remoteDisk string, part metadata.Part, diskMap map[string]string) (map[string]string, error, bool) {
	dbAndTableDir := path.Join(common.TablePathEncode(table.Database), common.TablePathEncode(table.Table))
	tableRemotePath := path.Join(requiredBackup.BackupName, "shadow", dbAndTableDir, remoteDisk, part.Name)
	tableRemoteFile := path.Join(tableRemotePath, "checksums.txt")
	if requiredBackup.DataFormat != DirectoryFormat {
		remoteExt := config.ArchiveExtensions[requiredBackup.DataFormat]
		tableRemotePath = path.Join(requiredBackup.BackupName, "shadow", dbAndTableDir, fmt.Sprintf("%s_%s.%s", remoteDisk, common.TablePathEncode(part.Name), remoteExt))
		tableRemoteFile = tableRemotePath
	}
	if _, err := b.dst.StatFile(ctx, tableRemoteFile); err != nil {
		log.Debug().Fields(map[string]interface{}{"tableRemoteFile": tableRemoteFile, "tableRemotePath": tableRemotePath, "part": part.Name}).Msg("findRestoreRequiredPartRemote not found")
		return nil, nil, false
	}

	localDiskPath, diskExists := diskMap[localDisk]
	if part.RebalancedDisk != "" {
		localDiskPath, diskExists = diskMap[part.RebalancedDisk]
		localDisk = part.RebalancedDisk
	}
	if !diskExists {
		return nil, errors.Errorf("localDisk:%s, part.Name: %s is not found in system.disks and not rebalanced", localDisk, part.Name), false
	}
	tableLocalDir := path.Join(localDiskPath, "backup", requiredBackup.BackupName, "shadow", dbAndTableDir, localDisk)
	if path.Ext(tableRemoteFile) == ".txt" {
		tableLocalDir = path.Join(tableLocalDir, part.Name)
	}
	return map[string]string{tableRemotePath: tableLocalDir}, nil, true
}

// filterOutPlainDiskParts returns a copy of backupTable without parts stored on plain/plain_rewritable
// disks: such parts have no local files inside the backup, so they must not participate in the
// hardlink-to-detached step, restorePlainDiskParts copies them on the bucket level instead
func (b *Backuper) filterOutPlainDiskParts(backupMetadata metadata.BackupMetadata, backupTable metadata.TableMetadata) metadata.TableMetadata {
	containsPlain := false
	for diskName := range backupTable.Parts {
		if backupMetadata.IsPlainDisk(diskName) {
			containsPlain = true
			break
		}
	}
	if !containsPlain {
		return backupTable
	}
	filteredTable := backupTable
	filteredTable.Parts = make(map[string][]metadata.Part, len(backupTable.Parts))
	for diskName, parts := range backupTable.Parts {
		if !backupMetadata.IsPlainDisk(diskName) {
			filteredTable.Parts[diskName] = parts
		}
	}
	return filteredTable
}

// restorePlainDiskParts restores data parts of plain/plain_rewritable disks: it server-side copies the
// backup data objects from <object_disk_path>/<backup>/<disk>/shadow/<db>/<table>/<part>/... into the
// destination table `detached` directory on the bucket level (creating __meta/<token>/prefix.path
// objects for plain_rewritable), then drops the server in-memory path map cache via
// SYSTEM DROP DISK METADATA CACHE so the subsequent ATTACH PART sees the new parts
func (b *Backuper) restorePlainDiskParts(ctx context.Context, backupName string, backupMetadata metadata.BackupMetadata, backupTable metadata.TableMetadata, dstTable clickhouse.Table, disks []clickhouse.Disk) (int64, error) {
	size := int64(0)
	dbAndTableDir := path.Join(common.TablePathEncode(backupTable.Database), common.TablePathEncode(backupTable.Table))
	logger := log.With().Fields(map[string]interface{}{
		"operation": "restorePlainDiskParts",
		"table":     fmt.Sprintf("%s.%s", backupTable.Database, backupTable.Table),
	}).Logger()
	requiredMetadata := newRequiredMetadataCache()
	for diskName, parts := range backupTable.Parts {
		if !backupMetadata.IsPlainDisk(diskName) {
			continue
		}
		if b.shouldDiskNameSkipByNameOrType(diskName, disks) {
			log.Warn().Str("database", backupTable.Database).Str("table", backupTable.Table).Str("disk.Name", diskName).Msg("skipped")
			continue
		}
		dstDisk := b.findDiskByName(disks, diskName)
		if dstDisk == nil {
			return 0, errors.Errorf("restorePlainDiskParts: disk %s not found in system.disks, restore plain disk parts to another disk is not supported", diskName)
		}
		if !b.isDiskPlain(*dstDisk) {
			return 0, errors.Errorf("restorePlainDiskParts: disk %s has metadata_type=%q, restore of plain disk backup to non-plain disk is not supported", diskName, dstDisk.MetadataType)
		}
		if dstDisk.MetadataType != "plain_rewritable" {
			return 0, errors.Errorf("restorePlainDiskParts: disk %s has metadata_type=plain (write-once), restore into such disk is not supported", diskName)
		}
		version, versionErr := b.ch.GetVersion(ctx)
		if versionErr != nil {
			return 0, errors.Wrap(versionErr, "restorePlainDiskParts: b.ch.GetVersion")
		}
		// SYSTEM DROP DISK METADATA CACHE reloads the plain_rewritable in-memory path map only since 25.11,
		// without it the server can't see objects written behind its back until restart
		if version < 25011000 {
			return 0, errors.Errorf("restorePlainDiskParts: restore into plain_rewritable disk %s requires ClickHouse >= 25.11 (SYSTEM DROP DISK METADATA CACHE), current version %d", diskName, version)
		}
		if err := object_disk.InitCredentialsAndConnections(ctx, b.ch, b.cfg, diskName); err != nil {
			return 0, errors.Wrap(err, "restorePlainDiskParts: object_disk.InitCredentialsAndConnections")
		}
		layout, layoutErr := object_disk.NewPlainDiskLayout(ctx, diskName)
		if layoutErr != nil {
			return 0, errors.Wrap(layoutErr, "restorePlainDiskParts: object_disk.NewPlainDiskLayout")
		}
		// destination table data path relative to the disk root
		tableRelPath := plainDiskTableRelPath(dstTable.DataPaths, *dstDisk)
		if tableRelPath == "" {
			return 0, errors.Errorf("restorePlainDiskParts: can't find data path on disk %s (path %s) among %v for table `%s`.`%s`", diskName, dstDisk.Path, dstTable.DataPaths, dstTable.Database, dstTable.Name)
		}
		objectDiskPath, objectDiskPathErr := b.getObjectDiskPath()
		if objectDiskPathErr != nil {
			return 0, errors.Wrap(objectDiskPathErr, "restorePlainDiskParts: b.getObjectDiskPath")
		}
		srcBucket := ""
		if b.cfg.General.RemoteStorage == "s3" {
			srcBucket = b.cfg.S3.Bucket
		} else if b.cfg.General.RemoteStorage == "gcs" {
			srcBucket = b.cfg.GCS.Bucket
		} else if b.cfg.General.RemoteStorage == "azblob" {
			srcBucket = b.cfg.AzureBlob.Container
		}
		dstConnection, connectionExists := object_disk.DisksConnections.Load(diskName)
		if !connectionExists {
			return 0, errors.Errorf("restorePlainDiskParts: unknown object_disk.DisksConnections %s", diskName)
		}
		start := time.Now()
		for _, part := range parts {
			srcBackupName := backupName
			srcDiskName := diskName
			if part.Required && backupMetadata.RequiredBackup != "" {
				var findRecursiveErr error
				srcBackupName, srcDiskName, findRecursiveErr = b.findObjectDiskPartRecursive(ctx, backupMetadata, backupTable, part, diskName, requiredMetadata, logger)
				if findRecursiveErr != nil {
					return 0, errors.Wrap(findRecursiveErr, "restorePlainDiskParts: findObjectDiskPartRecursive")
				}
			}
			partRemotePrefix := path.Join(objectDiskPath, srcBackupName, srcDiskName, "shadow", dbAndTableDir, part.Name)
			partFiles := map[string]int64{}
			if walkErr := b.dst.WalkAbsolute(ctx, partRemotePrefix, true, func(_ context.Context, f storage.RemoteFile) error {
				name := strings.Trim(f.Name(), "/")
				if name != "" {
					partFiles[name] = f.Size()
				}
				return nil
			}); walkErr != nil {
				return 0, errors.Wrapf(walkErr, "restorePlainDiskParts: can't list %s", partRemotePrefix)
			}
			if len(partFiles) == 0 {
				return 0, errors.Errorf("restorePlainDiskParts: no files found under %s for part %s", partRemotePrefix, part.Name)
			}
			for relName, fileSize := range partFiles {
				dstLogicalDir := path.Join(tableRelPath, "detached", part.Name)
				if fileDir := path.Dir(relName); fileDir != "." {
					dstLogicalDir = path.Join(dstLogicalDir, fileDir)
				}
				dstDirPrefix, ensureDirErr := layout.EnsureDir(ctx, dstLogicalDir)
				if ensureDirErr != nil {
					return 0, errors.Wrap(ensureDirErr, "restorePlainDiskParts: layout.EnsureDir")
				}
				srcKey := path.Join(partRemotePrefix, relName)
				dstObjectPath := path.Join(dstDirPrefix, path.Base(relName))
				copiedSize := int64(0)
				var copyObjectErr error
				if srcBucket != "" {
					retry := retrier.New(retrier.ExponentialBackoff(b.cfg.General.RetriesOnFailure, common.AddRandomJitter(b.cfg.General.RetriesDuration, b.cfg.General.RetriesJitter)), copyObjectRetryClassifier{b: b})
					copyObjectErr = retry.RunCtx(ctx, func(ctx context.Context) error {
						var retryErr error
						copiedSize, retryErr = object_disk.CopyObject(ctx, diskName, fileSize, srcBucket, srcKey, dstObjectPath, storage.SSECustomerOf(b.dst))
						return retryErr
					})
				}
				if srcBucket == "" || (copyObjectErr != nil && b.cfg.General.AllowObjectDiskStreaming) {
					dstKey := path.Join(dstConnection.GetRemoteObjectDiskPath(), dstObjectPath)
					retry := retrier.New(retrier.ExponentialBackoff(b.cfg.General.RetriesOnFailure, common.AddRandomJitter(b.cfg.General.RetriesDuration, b.cfg.General.RetriesJitter)), b)
					copyObjectErr = retry.RunCtx(ctx, func(ctx context.Context) error {
						return object_disk.CopyObjectStreaming(ctx, b.dst, dstConnection.GetRemoteStorage(), srcKey, dstKey, b.dst.DownloadLimiter(b.cfg.General.DownloadMaxBytesPerSecond))
					})
					copiedSize = fileSize
				}
				if copyObjectErr != nil {
					return 0, errors.Wrapf(copyObjectErr, "restorePlainDiskParts: can't copy %s to %s on disk %s", srcKey, dstObjectPath, diskName)
				}
				size += copiedSize
			}
		}
		// make the server reload its in-memory path map, otherwise ATTACH PART can't see the copied parts
		if err := b.ch.QueryContext(ctx, fmt.Sprintf("SYSTEM DROP DISK METADATA CACHE '%s'", diskName)); err != nil {
			return 0, errors.Wrapf(err, "restorePlainDiskParts: SYSTEM DROP DISK METADATA CACHE '%s'", diskName)
		}
		logger.Info().Str("disk", diskName).Str("duration", utils.HumanizeDuration(time.Since(start))).Str("size", utils.FormatBytes(uint64(size))).Msg("plain disk data restored")
	}
	return size, nil
}

// restoreObjectKeys - object storage keys of one object disk file during restore
type restoreObjectKeys struct {
	// srcKey - key relative to the backup disk directory, always the key of the backup, never a rewritten one
	srcKey string
	// dstKey - key relative to the disk root to copy the object to
	dstKey string
	// metaPath - ObjectPath to store in the restored metadata file, full when the source path is absolute
	metaPath string
}

// objectKeySuffix - suffix for object keys of a mapped table, the destination table is part of it,
// so several copies of one backup restored next to each other never share objects,
// https://github.com/Altinity/clickhouse-backup/issues/1568
func objectKeySuffix(backupName, dstDatabase, dstTable string) string {
	return fmt.Sprintf("_%s_%08x", backupName, crc32.ChecksumIEEE([]byte(dstDatabase+"."+dstTable)))
}

// splitRestoreObjectKeys - object key is `<prefix>/<dir>/<name>` (or a bare `<name>` on ClickHouse before 22.x),
// a suffix produced by objectKeySuffix is appended to `<dir>` (`<name>` when there is no `<dir>`) for a mapped table.
// A suffix left in the local backup by a previous mapped restore is stripped first, the source key is the key of the
// backup. Only that component is examined, a disk key prefix which contains the backup name must not disable the
// rewrite, https://github.com/Altinity/clickhouse-backup/issues/1568
func splitRestoreObjectKeys(objectPath string, isAbsolute bool, backupName, keySuffix string) restoreObjectKeys {
	pathParts := strings.Split(objectPath, "/")
	dirIdx := len(pathParts) - 2
	if dirIdx < 0 {
		dirIdx = 0
	}
	srcDir := pathParts[dirIdx]
	if suffixIdx := strings.Index(srcDir, "_"+backupName); suffixIdx > 0 {
		srcDir = srcDir[:suffixIdx]
	}
	// 25.10+ contains full path, need make it relative again for properly copy, https://github.com/Altinity/clickhouse-backup/issues/1290
	relIdx := 0
	if isAbsolute {
		relIdx = dirIdx
	}
	srcParts := append([]string{}, pathParts[relIdx:]...)
	srcParts[dirIdx-relIdx] = srcDir
	dstParts := append([]string{}, pathParts...)
	dstParts[dirIdx] = srcDir + keySuffix
	return restoreObjectKeys{
		srcKey:   strings.Join(srcParts, "/"),
		dstKey:   strings.Join(dstParts[relIdx:], "/"),
		metaPath: strings.Join(dstParts, "/"),
	}
}

func (b *Backuper) downloadObjectDiskParts(ctx context.Context, backupName string, backupMetadata metadata.BackupMetadata, backupTable metadata.TableMetadata, diskMap, diskTypes map[string]string, disks []clickhouse.Disk, keySuffix string) (int64, error) {
	logger := log.With().Fields(map[string]interface{}{
		"operation": "downloadObjectDiskParts",
		"table":     fmt.Sprintf("%s.%s", backupTable.Database, backupTable.Table),
	}).Logger()
	size := int64(0)
	dbAndTableDir := path.Join(common.TablePathEncode(backupTable.Database), common.TablePathEncode(backupTable.Table))
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	requiredMetadata := newRequiredMetadataCache()

	var err error
	for diskName, parts := range backupTable.Parts {
		if b.shouldDiskNameSkipByNameOrType(diskName, disks) {
			log.Warn().Str("database", backupTable.Database).Str("table", backupTable.Table).Str("disk.Name", diskName).Msg("skipped")
			continue
		}
		// plain/plain_rewritable disk parts are restored by restorePlainDiskParts (no local metadata files to walk)
		if backupMetadata.IsPlainDisk(diskName) {
			continue
		}
		diskType, exists := diskTypes[diskName]
		if !exists {
			return 0, errors.Errorf("%s disk doesn't present in diskTypes: %v", diskName, diskTypes)
		}
		isObjectDiskEncrypted := false
		if diskType == "encrypted" {
			if diskPath, exists := diskMap[diskName]; !exists {
				for _, part := range parts {
					if part.RebalancedDisk != "" {
						diskPath = diskMap[part.RebalancedDisk]
						if b.isDiskTypeEncryptedObject(clickhouse.Disk{Type: diskTypes[part.RebalancedDisk], Name: part.RebalancedDisk, Path: diskPath}, disks) {
							isObjectDiskEncrypted = true
							break
						}
					}
				}
			} else {
				// a `disk = disk(...)` alias keeps the local shadow path in diskMap, the live path is in disks,
				// https://github.com/Altinity/clickhouse-backup/issues/943
				if aliasDisk := b.findDiskByName(disks, diskName); aliasDisk != nil {
					diskPath = aliasDisk.Path
				}
				isObjectDiskEncrypted = b.isDiskTypeEncryptedObject(clickhouse.Disk{Type: diskType, Name: diskName, Path: diskPath}, disks)
			}
		}
		isObjectDisk := b.isDiskTypeObject(diskType)
		if isObjectDisk || isObjectDiskEncrypted {
			if err = config.ValidateObjectDiskConfig(b.cfg); err != nil {
				return 0, errors.Wrap(err, "ValidateObjectDiskConfig")
			}
			if _, exists := diskMap[diskName]; !exists {
				for _, part := range parts {
					if part.RebalancedDisk != "" {
						if err = object_disk.InitCredentialsAndConnections(ctx, b.ch, b.cfg, part.RebalancedDisk); err != nil {
							return 0, errors.Wrap(err, "InitCredentialsAndConnections for rebalanced disk")
						}
					}
				}
			} else if err = object_disk.InitCredentialsAndConnections(ctx, b.ch, b.cfg, diskName); err != nil {
				return 0, errors.Wrap(err, "InitCredentialsAndConnections")
			}
			start := time.Now()
			downloadObjectDiskPartsWorkingGroup, downloadCtx := errgroup.WithContext(ctx)
			downloadObjectDiskPartsWorkingGroup.SetLimit(int(b.cfg.General.ObjectDiskServerSideCopyConcurrency))
			var isCopyFailed atomic.Bool
			isCopyFailed.Store(false)
			for _, part := range parts {
				dstDiskName := diskName
				if part.RebalancedDisk != "" {
					dstDiskName = part.RebalancedDisk
				}
				partPath := path.Join(diskMap[dstDiskName], "backup", backupName, "shadow", dbAndTableDir, dstDiskName, part.Name)
				srcBackupName := backupName
				srcDiskName := diskName
				// copy from required backup for required data parts, https://github.com/Altinity/clickhouse-backup/issues/865
				if part.Required && backupMetadata.RequiredBackup != "" {
					var findRecursiveErr error
					srcBackupName, srcDiskName, findRecursiveErr = b.findObjectDiskPartRecursive(ctx, backupMetadata, backupTable, part, diskName, requiredMetadata, logger)
					if findRecursiveErr != nil {
						return 0, errors.Wrap(findRecursiveErr, "findObjectDiskPartRecursive")
					}
				}
				walkErr := filepath.Walk(partPath, func(fPath string, fInfo fs.FileInfo, err error) error {
					if err != nil {
						return errors.Wrap(err, "walk part path")
					}
					if fInfo.IsDir() {
						return nil
					}
					// fix https://github.com/Altinity/clickhouse-backup/issues/826
					if strings.Contains(fInfo.Name(), "frozen_metadata.txt") {
						return nil
					}
					if b.resume {
						isAlreadyProcessed, copiedSize, resumeErr := b.resumableState.IsAlreadyProcessed(path.Join(fPath, fInfo.Name()))
						if resumeErr != nil {
							return errors.Wrap(resumeErr, "resumableState.IsAlreadyProcessed")
						}
						if isAlreadyProcessed {
							atomic.AddInt64(&size, copiedSize)
							return nil
						}
					}
					objMeta, err := object_disk.ReadMetadataFromFile(fPath)
					if err != nil {
						return errors.Wrap(err, "ReadMetadataFromFile")
					}
					if objMeta.StorageObjectCount < 1 && objMeta.Version != object_disk.VersionInlineData && objMeta.TotalSize > 0 {
						return errors.Errorf("%s: invalid object_disk.Metadata: %#v", fPath, objMeta)
					}
					needObjMetaRewrite := false
					//to allow deleting Object Disk Data during DROP TABLE/DATABASE ...SYNC
					if objMeta.RefCount > 0 || objMeta.ReadOnly {
						objMeta.RefCount = 0
						objMeta.ReadOnly = false
						logger.Debug().Msgf("%s %#v set RefCount=0 and ReadOnly=0", fPath, objMeta.StorageObjects)
						needObjMetaRewrite = true
					}
					// 25.10+ contains full path with old disk, need rewrite it with destination disk path, https://github.com/Altinity/clickhouse-backup/issues/1290
					for storageObjIdx, storageObject := range objMeta.StorageObjects {
						if storageObject.ObjectSize == 0 || !storageObject.IsAbsolute {
							continue
						}
						dstConnection, ok := object_disk.DisksConnections.Load(dstDiskName)
						if !ok {
							return errors.Errorf("can't find %s in object_disk.DiskConnections", diskName)
						}
						if strings.HasPrefix(storageObject.ObjectPath, dstConnection.GetRemotePath()) {
							continue
						}
						objPathParts := strings.Split(storageObject.ObjectPath, "/")
						// 25.10, full path for azblob we will write to container, so path will not contain /, https://github.com/Altinity/clickhouse-backup/issues/1290
						if len(objPathParts) >= 2 {
							objMeta.StorageObjects[storageObjIdx].ObjectPath = dstConnection.GetRemotePath() + "/" + strings.Join(objPathParts[len(objPathParts)-2:], "/")
							needObjMetaRewrite = true
						}
					}

					// https://github.com/Altinity/clickhouse-backup/issues/1265
					// source keys are always taken from the backup, destination keys carry keySuffix when the table is mapped
					objectKeys := make([]restoreObjectKeys, len(objMeta.StorageObjects))
					for storageObjIdx, storageObject := range objMeta.StorageObjects {
						if storageObject.ObjectSize == 0 {
							continue
						}
						objectKeys[storageObjIdx] = splitRestoreObjectKeys(storageObject.ObjectPath, storageObject.IsAbsolute, backupName, keySuffix)
						if objectKeys[storageObjIdx].metaPath != storageObject.ObjectPath {
							logger.Debug().Msgf("%s will rewrite object key from %s to %s", fPath, storageObject.ObjectPath, objectKeys[storageObjIdx].metaPath)
						}
					}

					// Capture objMeta and fPath for goroutine
					capturedObjMeta := objMeta
					capturedFPath := fPath
					capturedObjectKeys := objectKeys
					capturedNeedObjMetaRewrite := needObjMetaRewrite

					downloadObjectDiskPartsWorkingGroup.Go(func() error {
						var srcBucket, srcKey string
						for storageObjIdx, storageObject := range capturedObjMeta.StorageObjects {
							if storageObject.ObjectSize == 0 {
								continue
							}
							objectDiskPath, objectDiskPathErr := b.getObjectDiskPath()
							if objectDiskPathErr != nil {
								return errors.Wrap(objectDiskPathErr, "getObjectDiskPath")
							}
							srcKey = path.Join(objectDiskPath, srcBackupName, srcDiskName, capturedObjectKeys[storageObjIdx].srcKey)
							dstObjectPath := capturedObjectKeys[storageObjIdx].dstKey
							srcBucket = ""
							if b.cfg.General.RemoteStorage == "s3" {
								srcBucket = b.cfg.S3.Bucket
							} else if b.cfg.General.RemoteStorage == "gcs" {
								srcBucket = b.cfg.GCS.Bucket
							} else if b.cfg.General.RemoteStorage == "azblob" {
								srcBucket = b.cfg.AzureBlob.Container
							}

							copiedSize := int64(0)
							var copyObjectErr error
							if !b.cfg.General.AllowObjectDiskStreaming {
								retry := retrier.New(retrier.ExponentialBackoff(b.cfg.General.RetriesOnFailure, common.AddRandomJitter(b.cfg.General.RetriesDuration, b.cfg.General.RetriesJitter)), b)
								copyObjectErr = retry.RunCtx(downloadCtx, func(ctx context.Context) error {
									var retryErr error
									copiedSize, retryErr = object_disk.CopyObject(downloadCtx, dstDiskName, storageObject.ObjectSize, srcBucket, srcKey, dstObjectPath, storage.SSECustomerOf(b.dst))
									return retryErr
								})
								if copyObjectErr != nil {
									return errors.Wrapf(copyObjectErr, "object_disk.CopyObject `%s`.`%s` in %s for srcKey=%s error", backupTable.Database, backupTable.Table, capturedFPath, srcKey)
								}
							} else {
								copyObjectErr = nil
								if srcBucket != "" && !isCopyFailed.Load() {
									copiedSize, copyObjectErr = object_disk.CopyObject(downloadCtx, dstDiskName, storageObject.ObjectSize, srcBucket, srcKey, dstObjectPath, storage.SSECustomerOf(b.dst))
									if copyObjectErr != nil {
										isCopyFailed.Store(true)
										log.Warn().Msgf("object_disk.CopyObject `%s`.`%s` error: %v, will try streaming via local memory (possible high network traffic)", backupTable.Database, backupTable.Table, copyObjectErr)
									}
								}
								//srcBucket empty when use non CopyObject compatible `remote_storage` type
								if srcBucket == "" || isCopyFailed.Load() {
									srcStorage := b.dst
									dstConnection, connectionExists := object_disk.DisksConnections.Load(dstDiskName)
									if !connectionExists {
										return errors.Errorf("unknown object_disk.DisksConnections %s", dstDiskName)
									}
									dstStorage := dstConnection.GetRemoteStorage()
									dstKey := path.Join(dstConnection.GetRemoteObjectDiskPath(), dstObjectPath)
									retry := retrier.New(retrier.ExponentialBackoff(b.cfg.General.RetriesOnFailure, common.AddRandomJitter(b.cfg.General.RetriesDuration, b.cfg.General.RetriesJitter)), b)
									copyObjectErr = retry.RunCtx(downloadCtx, func(ctx context.Context) error {
										return object_disk.CopyObjectStreaming(downloadCtx, srcStorage, dstStorage, srcKey, dstKey, b.dst.DownloadLimiter(b.cfg.General.DownloadMaxBytesPerSecond))
									})
									if copyObjectErr != nil {
										return errors.Wrapf(copyObjectErr, "object_disk.CopyObjectStreaming in %s for srcKey=%s error", capturedFPath, srcKey)
									}
									copiedSize = storageObject.ObjectSize
								}
							}
							atomic.AddInt64(&size, copiedSize)
						}

						// After successful copy, apply key rewriting and save metadata if needed
						metadataChanged := capturedNeedObjMetaRewrite
						for storageObjIdx := range capturedObjMeta.StorageObjects {
							if capturedObjMeta.StorageObjects[storageObjIdx].ObjectSize == 0 {
								continue
							}
							if metaPath := capturedObjectKeys[storageObjIdx].metaPath; metaPath != capturedObjMeta.StorageObjects[storageObjIdx].ObjectPath {
								capturedObjMeta.StorageObjects[storageObjIdx].ObjectPath = metaPath
								metadataChanged = true
							}
						}
						if metadataChanged {
							if writeMetaErr := object_disk.WriteMetadataToFile(capturedObjMeta, capturedFPath); writeMetaErr != nil {
								return errors.Wrapf(writeMetaErr, "%s: object_disk.WriteMetadataToFile return error", capturedFPath)
							}
						}

						if b.resume {
							if appendErr := b.resumableState.AppendToState(path.Join(capturedFPath, fInfo.Name()), capturedObjMeta.TotalSize); appendErr != nil {
								return errors.Wrap(appendErr, "resumableState.AppendToState")
							}
						}
						return nil
					})
					return nil
				})
				if walkErr != nil {
					return 0, errors.Wrap(walkErr, "walk object disk parts")
				}
			}
			if wgWaitErr := downloadObjectDiskPartsWorkingGroup.Wait(); wgWaitErr != nil {
				return 0, errors.Wrap(wgWaitErr, "one of downloadObjectDiskParts go-routine return error")
			}
			logger.Info().Str("disk", diskName).Str("duration", utils.HumanizeDuration(time.Since(start))).Str("size", utils.FormatBytes(uint64(size))).Msg("object_disk data downloaded")
		}
	}

	return size, nil
}

func (b *Backuper) findObjectDiskPartRecursive(ctx context.Context, backup metadata.BackupMetadata, table metadata.TableMetadata, part metadata.Part, diskName string, requiredMetadata *requiredMetadataCache, logger zerolog.Logger) (string, string, error) {
	if !part.Required {
		return backup.BackupName, diskName, nil
	}
	if part.Required && backup.RequiredBackup == "" {
		return "", "", errors.Errorf("part %s have required flag, in %s but backup.RequiredBackup is empty", part.Name, backup.BackupName)
	}
	requiredBackup, requiredTable, err := b.readRequiredMetadataCached(ctx, requiredMetadata, backup.RequiredBackup, metadata.TableTitle{Database: table.Database, Table: table.Table})
	if err != nil {
		return "", "", err
	}
	// @todo think about add check what if disk type could changed (should already restricted, cause upload seek part in the same disk name)
	for requiredDiskName, parts := range requiredTable.Parts {
		for _, requiredPart := range parts {
			if requiredPart.Name == part.Name {
				if requiredPart.Required {
					return b.findObjectDiskPartRecursive(ctx, *requiredBackup, *requiredTable, requiredPart, requiredDiskName, requiredMetadata, logger)
				}
				return requiredBackup.BackupName, requiredDiskName, nil
			}
		}

	}
	return "", "", errors.Errorf("part %s have required flag in %s, but not found in %s", part.Name, backup.BackupName, backup.RequiredBackup)
}

func (b *Backuper) checkMissingTables(tablesForRestore ListOfTables, chTables []clickhouse.Table) []string {
	var missingTables []string
	for _, table := range tablesForRestore {
		dstDatabase := table.Database
		dstTable := table.Table
		if len(b.cfg.General.RestoreDatabaseMapping) > 0 {
			if targetDB, isMapped := b.cfg.General.RestoreDatabaseMapping[table.Database]; isMapped {
				dstDatabase = targetDB
			}
		}
		if len(b.cfg.General.RestoreTableMapping) > 0 {
			// Check full qualified name first (db.table), then table name only
			fullName := table.Database + "." + table.Table
			if targetValue, isMapped := b.cfg.General.RestoreTableMapping[fullName]; isMapped {
				if strings.Contains(targetValue, ".") {
					parts := strings.SplitN(targetValue, ".", 2)
					dstDatabase = parts[0]
					dstTable = parts[1]
				} else {
					dstTable = targetValue
				}
			} else if targetTable, isMapped := b.cfg.General.RestoreTableMapping[table.Table]; isMapped {
				if strings.Contains(targetTable, ".") {
					parts := strings.SplitN(targetTable, ".", 2)
					dstDatabase = parts[0]
					dstTable = parts[1]
				} else {
					dstTable = targetTable
				}
			}
		}
		found := false
		for _, chTable := range chTables {
			if (dstDatabase == chTable.Database) && (dstTable == chTable.Name) {
				found = true
				break
			}
		}
		if !found {
			missingTables = append(missingTables, fmt.Sprintf("'%s.%s'", dstDatabase, dstTable))
		}
	}
	return missingTables
}

func (b *Backuper) prepareDstTablesMap(chTables []clickhouse.Table) map[metadata.TableTitle]clickhouse.Table {
	dstTablesMap := map[metadata.TableTitle]clickhouse.Table{}
	for i, chTable := range chTables {
		dstTablesMap[metadata.TableTitle{
			Database: chTables[i].Database,
			Table:    chTables[i].Name,
		}] = chTable
	}
	return dstTablesMap
}

// determineTablesForObjectDiskKeyRewrite determines which tables need object disk key rewriting
// Returns map of original table titles that need rewriting
// https://github.com/Altinity/clickhouse-backup/issues/1265
func (b *Backuper) determineTablesForObjectDiskKeyRewrite(tablesForRestore ListOfTables, chTables []clickhouse.Table, disks []clickhouse.Disk) map[metadata.TableTitle]bool {
	result := make(map[metadata.TableTitle]bool)

	// If no mapping is used, no need to rewrite keys
	if len(b.cfg.General.RestoreDatabaseMapping) == 0 && len(b.cfg.General.RestoreTableMapping) == 0 {
		return result
	}

	// Create a map of existing tables with object disks
	existingTablesWithObjectDisks := make(map[metadata.TableTitle]bool)
	for _, chTable := range chTables {
		hasObjectDisk := false
		for _, dataPath := range chTable.DataPaths {
			for _, disk := range disks {
				// Check if disk path is a prefix of dataPath (dataPath includes table UUID subdirectory)
				if strings.HasPrefix(dataPath, disk.Path) && b.isDiskTypeObject(disk.Type) {
					hasObjectDisk = true
					break
				}
			}
			if hasObjectDisk {
				break
			}
		}
		if hasObjectDisk {
			existingTablesWithObjectDisks[metadata.TableTitle{
				Database: chTable.Database,
				Table:    chTable.Name,
			}] = true
		}
	}

	// Check each table for restore
	for _, restoreTable := range tablesForRestore {
		// Check if table uses object disks
		usesObjectDisk := false
		for diskName := range restoreTable.Parts {
			for _, disk := range disks {
				if disk.Name == diskName && b.isDiskTypeObject(disk.Type) {
					usesObjectDisk = true
					break
				}
			}
			if usesObjectDisk {
				break
			}
		}

		if !usesObjectDisk {
			continue
		}

		// tablesForRestore already contains mapped names after getTablesForRestoreLocal
		// So restoreTable.Database and restoreTable.Table are already the target names
		targetDB := restoreTable.Database
		targetTable := restoreTable.Table

		// Determine if any mapping was applied by checking the config
		// Since we can't directly know the original names from restoreTable,
		// we check if any mapping exists in the config
		wasRemapped := len(b.cfg.General.RestoreDatabaseMapping) > 0 || len(b.cfg.General.RestoreTableMapping) > 0

		// When mapping is used, we need to rewrite keys even if the target table doesn't exist yet
		// (it may have been dropped by --rm flag before this check)
		// If the target exists, check if it has object disk
		targetExists := existingTablesWithObjectDisks[metadata.TableTitle{
			Database: targetDB,
			Table:    targetTable,
		}]

		// Rewrite keys if mapping is used (to avoid conflicts with future tables or already deleted tables)
		if wasRemapped {
			// Since we already have mapped names in restoreTable, we need to reverse map to get original names
			// This is for logging purposes only
			originalDB := restoreTable.Database
			originalTable := restoreTable.Table

			// Try to reverse map database
			for origDB, targetDBMapped := range b.cfg.General.RestoreDatabaseMapping {
				if targetDBMapped == restoreTable.Database {
					originalDB = origDB
					break
				}
			}

			// Try to reverse map table
			fullMappedName := restoreTable.Database + "." + restoreTable.Table
			for origName, targetMapped := range b.cfg.General.RestoreTableMapping {
				if targetMapped == restoreTable.Table || targetMapped == fullMappedName {
					if strings.Contains(origName, ".") {
						parts := strings.SplitN(origName, ".", 2)
						originalDB = parts[0]
						originalTable = parts[1]
					} else {
						originalTable = origName
					}
					break
				}
			}

			originalTitle := metadata.TableTitle{
				Database: originalDB,
				Table:    originalTable,
			}
			result[originalTitle] = true
			if targetExists {
				log.Warn().Msgf("we found existing table `%s`.`%s` with object disk data, so restoring object disk data keys for `%s`.`%s` will be changed to avoid data corruption",
					targetDB, targetTable, originalDB, originalTable)
			} else {
				log.Warn().Msgf("table mapping is used with object disk, so restoring object disk data keys for `%s`.`%s` will be changed to avoid data corruption with future table `%s`.`%s`",
					originalDB, originalTable, targetDB, targetTable)
			}
		}
	}

	return result
}

func (b *Backuper) changeTablePatternFromRestoreMapping(tablePattern, objType string) string {
	var mapping map[string]string
	switch objType {
	case "database":
		mapping = b.cfg.General.RestoreDatabaseMapping
	case "table":
		mapping = b.cfg.General.RestoreTableMapping
	default:
		return tablePattern
	}
	isDatabase := objType == "database"
	for sourceObj, targetObj := range mapping {
		// process each comma-separated pattern item independently,
		// https://github.com/Altinity/clickhouse-backup/issues/1421
		matched := false
		if tablePattern != "" {
			items := strings.Split(tablePattern, ",")
			for i, item := range items {
				if isDatabase {
					if db, _, found := strings.Cut(item, "."); found && db == sourceObj {
						items[i] = targetObj + ".*"
						matched = true
					}
				} else if strings.Contains(sourceObj, ".") {
					// Full qualified mapping: source_db.table -> target_db.new_table
					if item == sourceObj {
						// Use targetObj as-is (may contain database)
						items[i] = targetObj
						matched = true
					}
				} else if db, table, found := strings.Cut(item, "."); found && table == sourceObj {
					// Check if targetObj contains database
					if strings.Contains(targetObj, ".") {
						items[i] = targetObj
					} else {
						items[i] = db + "." + targetObj
					}
					matched = true
				}
			}
			if matched {
				tablePattern = strings.Join(items, ",")
			}
		}
		if !matched {
			var appendix string
			if isDatabase {
				appendix = targetObj + ".*"
			} else if strings.Contains(targetObj, ".") {
				// targetObj contains database
				appendix = targetObj
			} else {
				appendix = "*." + targetObj
			}
			if tablePattern != "" {
				tablePattern += ","
			}
			tablePattern += appendix
		}
	}
	return tablePattern
}

// embeddedRestoreObjectSQL builds the "<kind> `db`.`table`" (optionally "... AS `db`.`table`")
// prefix for one object in an embedded RESTORE statement. When restore-database-mapping or
// restore-table-mapping has rewritten the table to a new location, OriginalDatabase/
// OriginalTable still hold the names as they exist INSIDE the backup, so we address the object
// by its original name and rename it with AS to the target. Without the AS clause the native
// RESTORE looks up the (target) name inside the backup and fails with
// "code: 605 Table ... not found in backup".
func embeddedRestoreObjectSQL(kind string, t *metadata.TableMetadata) string {
	originDB := t.Database
	if t.OriginalDatabase != "" {
		originDB = t.OriginalDatabase
	}
	originTable := t.Table
	if t.OriginalTable != "" {
		originTable = t.OriginalTable
	}
	if originDB != t.Database || originTable != t.Table {
		return fmt.Sprintf("%s `%s`.`%s` AS `%s`.`%s`", kind, originDB, originTable, t.Database, t.Table)
	}
	return fmt.Sprintf("%s `%s`.`%s`", kind, t.Database, t.Table)
}

func (b *Backuper) restoreEmbedded(ctx context.Context, backupName string, schemaOnly, dataOnly bool, version int, tablesForRestore ListOfTables, partitionsNameList map[metadata.TableTitle][]string) error {
	tablesSQL := ""
	l := len(tablesForRestore)
	for i, t := range tablesForRestore {
		if t.Query != "" {
			kind := "TABLE"
			if strings.Contains(t.Query, " DICTIONARY ") {
				kind = "DICTIONARY"
			}
			tablesSQL += embeddedRestoreObjectSQL(kind, t)

			if strings.Contains(t.Query, " VIEW ") {
				kind = "VIEW"
			}

			if kind == "TABLE" && len(partitionsNameList) > 0 {
				if tablePartitions, exists := partitionsNameList[metadata.TableTitle{Table: t.Table, Database: t.Database}]; exists && len(tablePartitions) > 0 {
					if tablePartitions[0] != "*" {
						partitionsSQL := fmt.Sprintf("ID '%s'", strings.Join(tablePartitions, "',ID '"))
						if strings.HasPrefix(partitionsSQL, "ID '(") {
							partitionsSQL = strings.Join(tablePartitions, ",")
						}
						tablesSQL += fmt.Sprintf(" PARTITIONS %s", partitionsSQL)
					}
				}
			}
			if i < l-1 {
				tablesSQL += ", "
			}
		}
	}
	settings := b.getEmbeddedRestoreSettings(version)
	if schemaOnly {
		settings = append(settings, "structure_only=1")
	}
	if dataOnly {
		settings = append(settings, "allow_non_empty_tables=1")
	}
	embeddedBackupLocation, err := b.getEmbeddedBackupLocation(ctx, backupName, version)
	if err != nil {
		return errors.Wrap(err, "getEmbeddedBackupLocation")
	}
	settingsStr := ""
	if len(settings) > 0 {
		settingsStr = "SETTINGS " + strings.Join(settings, ", ")
	}
	onCluster := ""
	if b.cfg.ClickHouse.UseEmbeddedBackupRestoreCluster != "" {
		onCluster = " ON CLUSTER '" + b.cfg.ClickHouse.UseEmbeddedBackupRestoreCluster + "'"
	}
	restoreSQL := fmt.Sprintf("RESTORE %s %s FROM %s %s", tablesSQL, onCluster, embeddedBackupLocation, settingsStr)
	restoreResults := make([]clickhouse.SystemBackups, 0)
	if err := b.ch.SelectContext(ctx, &restoreResults, restoreSQL); err != nil {
		return errors.Wrap(err, "restore error")
	}
	if len(restoreResults) == 0 || restoreResults[0].Status != "RESTORED" {
		return errors.Errorf("restore wrong result: %v", restoreResults)
	}
	return nil
}
