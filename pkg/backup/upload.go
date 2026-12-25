package backup

import (
	"bytes"
	"context"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Altinity/clickhouse-backup/v2/pkg/pidlock"
	"github.com/pkg/errors"

	"github.com/Altinity/clickhouse-backup/v2/pkg/clickhouse"
	"github.com/Altinity/clickhouse-backup/v2/pkg/custom"
	"github.com/Altinity/clickhouse-backup/v2/pkg/resumable"
	"github.com/Altinity/clickhouse-backup/v2/pkg/status"
	"github.com/Altinity/clickhouse-backup/v2/pkg/storage"
	"github.com/eapache/go-resiliency/retrier"

	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"

	"github.com/Altinity/clickhouse-backup/v2/pkg/common"
	"github.com/Altinity/clickhouse-backup/v2/pkg/filesystemhelper"
	"github.com/Altinity/clickhouse-backup/v2/pkg/metadata"
	"github.com/Altinity/clickhouse-backup/v2/pkg/utils"
	"github.com/rs/zerolog/log"
	"github.com/yargevad/filepathx"
)

func (b *Backuper) Upload(backupName string, deleteSource bool, diffFrom, diffFromRemote, tablePattern string, partitions, skipProjections []string, schemaOnly, rbacOnly, configsOnly, namedCollectionsOnly, resume bool, backupVersion string, commandId int) error {
	if pidCheckErr := pidlock.CheckAndCreatePidFile(backupName, "upload"); pidCheckErr != nil {
		return pidCheckErr
	}
	defer pidlock.RemovePidFile(backupName)
	ctx, cancel, err := status.Current.GetContextWithCancel(commandId)
	if err != nil {
		return errors.Wrap(err, "GetContextWithCancel")
	}
	ctx, cancel = context.WithCancel(ctx)
	defer cancel()

	startUpload := time.Now()
	backupName = utils.CleanBackupName(backupName)

	if err = b.ch.Connect(); err != nil {
		return errors.Wrap(err, "can't connect to clickhouse")
	}
	defer b.ch.Close()
	b.adjustResumeFlag(resume)
	clickHouseVersion, versionErr := b.ch.GetVersion(ctx)
	if versionErr != nil {
		return errors.Wrap(versionErr, "GetVersion")
	}
	if clickHouseVersion < 24003000 && skipProjections != nil && len(skipProjections) > 0 {
		log.Warn().Msg("backup with skip-projections can restore only in 24.3+")
	}
	if err = b.validateUploadParams(ctx, backupName, diffFrom, diffFromRemote); err != nil {
		return errors.Wrap(err, "validateUploadParams")
	}
	if err = b.validateEmbeddedOnClusterWorker(); err != nil {
		return err
	}
	if b.cfg.General.RemoteStorage == "custom" {
		if b.DryRun {
			return errors.New("--dry-run is not supported for `remote_storage: custom`, the upload command is executed by an external script")
		}
		return custom.Upload(ctx, b, b.cfg, backupName, diffFrom, diffFromRemote, tablePattern, partitions, schemaOnly)
	}
	prologue, err := b.uploadPrologue(ctx, backupName, diffFrom, diffFromRemote, tablePattern, partitions, schemaOnly, rbacOnly, configsOnly, namedCollectionsOnly)
	if err != nil {
		return err
	}
	defer func() {
		if err := b.dst.Close(ctx); err != nil {
			log.Warn().Msgf("can't close BackupDestination error: %v", err)
		}
	}()
	disks := prologue.disks
	backupMetadata := prologue.backupMetadata
	tablesForUpload := prologue.tablesForUpload
	tablesForUploadFromDiff := prologue.tablesForUploadFromDiff
	partitions = prologue.partitions
	doUploadData := !schemaOnly && !rbacOnly && !configsOnly && !namedCollectionsOnly
	checkLocalPart := diffFrom != "" && diffFromRemote == ""

	if b.DryRun {
		report := &DryRunReport{
			Command:    "upload",
			BackupName: backupName,
			TableCount: len(tablesForUpload),
		}
		for _, table := range tablesForUpload {
			if doUploadData && (!b.isEmbedded || b.cfg.ClickHouse.EmbeddedBackupDisk != "") {
				if diffTable, diffExists := tablesForUploadFromDiff[metadata.TableTitle{
					Database: table.Database,
					Table:    table.Table,
				}]; diffExists {
					b.markDuplicatedParts(backupMetadata, &diffTable, table, disks, checkLocalPart)
				}
				tableDataSize, tableParts, unknownParts := b.estimateUploadDataSize(table, disks)
				report.DataSize += tableDataSize
				report.PartsCount += tableParts
				report.UnknownSizeParts += unknownParts
			}
			if doUploadData || schemaOnly {
				report.MetadataSize += estimateUploadMetadataSize(table)
			}
		}
		if rbacOnly || configsOnly == rbacOnly == namedCollectionsOnly == false {
			report.RBACSize = backupMetadata.RBACSize
		}
		if configsOnly || configsOnly == rbacOnly == namedCollectionsOnly == false {
			report.ConfigSize = backupMetadata.ConfigSize
		}
		if namedCollectionsOnly || configsOnly == rbacOnly == namedCollectionsOnly == false {
			report.NamedCollectionsSize = backupMetadata.NamedCollectionsSize
		}
		// object disk data was copied to object_disk_path during `create`, upload never transfers it again,
		// report it for reference only when the whole backup is uploaded, per table split is not available
		// because TableMetadata doesn't record which parts live on object disks
		if doUploadData && tablePattern == "" && len(partitions) == 0 {
			report.ObjectDiskSize = backupMetadata.ObjectDiskSize
		}
		report.TotalSize = report.DataSize + report.MetadataSize + report.RBACSize + report.ConfigSize + report.NamedCollectionsSize
		b.setDryRunResult(report)
		return nil
	}

	if err = b.uploadInitResumableAndManifest(backupName, "upload", diffFrom, diffFromRemote, tablePattern, partitions, schemaOnly, prologue.backupExistsOnRemote); err != nil {
		return err
	}
	if b.resume {
		defer b.resumableState.Close()
	}
	defer func() {
		b.fileManifest.Close()
		b.fileManifest = nil
	}()

	compressedDataSize := int64(0)
	metadataSize := int64(0)

	if b.cfg.General.FileTransferConcurrency > 1 {
		// upload_concurrency^2 is the most part transfers the nested table/part errgroups can run,
		// extra file streams only take slots left idle by parts, so the total never grows
		uc := int64(b.cfg.General.UploadConcurrency)
		b.uploadTransferSem = semaphore.NewWeighted(uc * uc)
		b.dst.SetFileTransfers(b.cfg.General.FileTransferConcurrency, b.uploadTransferSem)
		defer func() {
			b.dst.SetFileTransfers(0, nil)
			b.uploadTransferSem = nil
		}()
	}
	log.Debug().Msgf("prepare table concurrent semaphore with concurrency=%d len(tablesForUpload)=%d file_transfer_concurrency=%d", b.cfg.General.UploadConcurrency, len(tablesForUpload), b.cfg.General.FileTransferConcurrency)
	uploadGroup, uploadCtx := errgroup.WithContext(ctx)
	uploadGroup.SetLimit(int(b.cfg.General.UploadConcurrency))

	for i := range tablesForUpload {
		idx := i
		uploadGroup.Go(func() error {
			uploadedBytes, tableMetadataSize, uploadTableErr := b.uploadOneTable(uploadCtx, backupName, deleteSource, tablesForUpload[idx], skipProjections, disks, backupMetadata, tablesForUploadFromDiff, checkLocalPart, doUploadData, schemaOnly, backupVersion, fmt.Sprintf("%d/%d", idx+1, len(tablesForUpload)))
			if uploadTableErr != nil {
				return uploadTableErr
			}
			atomic.AddInt64(&compressedDataSize, uploadedBytes)
			atomic.AddInt64(&metadataSize, tableMetadataSize)
			return nil
		})
	}
	if err := uploadGroup.Wait(); err != nil {
		return errors.Wrap(err, "one of upload table go-routine return error")
	}

	return b.uploadEpilogue(ctx, backupName, deleteSource, tablesForUpload, backupMetadata, disks, compressedDataSize, metadataSize, doUploadData, schemaOnly, rbacOnly, configsOnly, namedCollectionsOnly, backupVersion, startUpload, prologue.cachedUploadDate)
}

// uploadPrologueResult holds everything the upload table loop and uploadEpilogue need
type uploadPrologueResult struct {
	disks                   []clickhouse.Disk
	backupMetadata          *metadata.BackupMetadata
	tablesForUpload         ListOfTables
	tablesForUploadFromDiff map[metadata.TableTitle]metadata.TableMetadata
	// partitions are reset for embedded backups
	partitions           []string
	backupExistsOnRemote bool
	// cached upload date of the complete remote backup which is uploaded again with --resume, zero otherwise
	cachedUploadDate time.Time
}

// uploadPrologue prepares local backup, remote destination and table list for upload,
// on success b.dst is connected and the caller is responsible for closing it
func (b *Backuper) uploadPrologue(ctx context.Context, backupName, diffFrom, diffFromRemote, tablePattern string, partitions []string, schemaOnly, rbacOnly, configsOnly, namedCollectionsOnly bool) (result *uploadPrologueResult, err error) {
	var disks []clickhouse.Disk
	var localBackup *LocalBackup
	if localBackup, disks, err = b.getLocalBackup(ctx, backupName, nil); err != nil {
		return nil, errors.Wrap(err, "can't find local backup")
	}
	if !schemaOnly && !rbacOnly && !configsOnly && !namedCollectionsOnly {
		if err = b.checkDisksConsistency(disks, strings.Contains(localBackup.Tags, "embedded")); err != nil {
			return nil, err
		}
	}
	if initErr := b.initDisksPathsAndBackupDestination(ctx, disks, backupName); initErr != nil {
		return nil, errors.Wrap(initErr, "initDisksPathsAndBackupDestination")
	}
	b.setEmbeddedBackupDataPathByTags(localBackup.Tags, disks)
	defer func() {
		if err != nil {
			if closeErr := b.dst.Close(ctx); closeErr != nil {
				log.Warn().Msgf("can't close BackupDestination error: %v", closeErr)
			}
		}
	}()

	remoteBackups, err := b.dst.BackupList(ctx, false, "")
	if err != nil {
		return nil, errors.Wrap(err, "b.dst.BackupList return error")
	}
	backupExistsOnRemote := false
	cachedUploadDate := time.Time{}
	for i := range remoteBackups {
		if backupName == remoteBackups[i].BackupName {
			// the nodes of an embedded ON CLUSTER backup share one remote backup folder: a worker joins it, and the initiator
			// can see it as broken (no metadata.json yet) while the workers upload in parallel, https://github.com/Altinity/clickhouse-backup/issues/928
			if b.EmbeddedOnClusterWorker || (remoteBackups[i].Broken != "" && b.embeddedClusterInitiator(strings.Contains(localBackup.Tags, "embedded"))) {
				continue
			}
			backupExistsOnRemote = true
			if !b.resume {
				return nil, errors.Errorf("'%s' already exists on remote storage", backupName)
			}

			log.Warn().Msgf("'%s' already exists on remote, will try to resume upload", backupName)
			// `.backup` without metadata.json is cached as a cloud backup, its upload is not complete yet
			if remoteBackups[i].Broken == "" && remoteBackups[i].DataFormat != storage.CloudBackupDataFormat {
				cachedUploadDate = remoteBackups[i].UploadDate
			}
		}
	}
	backupMetadata, err := b.ReadBackupMetadataLocal(ctx, backupName)
	if err != nil {
		return nil, errors.Wrap(err, "b.ReadBackupMetadataLocal return error")
	}
	var tablesForUpload ListOfTables
	b.isEmbedded = strings.Contains(backupMetadata.Tags, "embedded")
	if b.isEmbedded {
		if err = b.resolveEmbeddedClusterShardReplica(ctx); err != nil {
			return nil, errors.Wrap(err, "resolveEmbeddedClusterShardReplica")
		}
		b.applyEmbeddedClusterLayout(backupMetadata)
	}
	// will ignore partitions cause can't manipulate .backup
	if b.isEmbedded {
		partitions = make([]string, 0)
	}

	if len(backupMetadata.Tables) != 0 {
		tablesForUpload, err = b.prepareTableListToUpload(ctx, backupName, tablePattern, partitions)
		if err != nil {
			return nil, errors.Wrap(err, "b.prepareTableListToUpload return error")
		}
	}
	tablesForUploadFromDiff := map[metadata.TableTitle]metadata.TableMetadata{}

	if diffFrom != "" && !b.isEmbedded {
		tablesForUploadFromDiff, err = b.getTablesDiffFromLocal(ctx, diffFrom, tablePattern)
		if err != nil {
			return nil, errors.Wrap(err, "b.getTablesDiffFromLocal return error")
		}
		backupMetadata.RequiredBackup = diffFrom
	}
	if diffFromRemote != "" && !b.isEmbedded {
		tablesForUploadFromDiff, err = b.getTablesDiffFromRemote(ctx, diffFromRemote, tablePattern)
		if err != nil {
			return nil, errors.Wrap(err, "b.getTablesDiffFromRemote return error")
		}
		backupMetadata.RequiredBackup = diffFromRemote
	}
	return &uploadPrologueResult{
		disks:                   disks,
		backupMetadata:          backupMetadata,
		tablesForUpload:         tablesForUpload,
		tablesForUploadFromDiff: tablesForUploadFromDiff,
		partitions:              partitions,
		backupExistsOnRemote:    backupExistsOnRemote,
		cachedUploadDate:        cachedUploadDate,
	}, nil
}

// uploadInitResumableAndManifest removes a stale resumable state, opens a new one when --resume is active
// and initializes the file manifest writer, the caller is responsible for closing both,
// command is the resumable state name: "upload" for Upload, "create_upload_streaming" for create_remote --streaming
func (b *Backuper) uploadInitResumableAndManifest(backupName, command, diffFrom, diffFromRemote, tablePattern string, partitions []string, schemaOnly, backupExistsOnRemote bool) error {
	if b.resume && !backupExistsOnRemote {
		// <command>.state2 survives a successful upload and is only removed together with the local backup,
		// so it can describe a remote backup which was deleted meanwhile; resuming on top of it skips
		// every data file and uploads a backup which contains metadata.json only,
		// fix https://github.com/Altinity/clickhouse-backup/issues/1492
		// an interrupted upload always leaves the backup folder on remote, so a real resume is not affected
		staleStateFile := path.Join(b.GetStateDir(), "backup", backupName, command+".state2")
		if _, statErr := os.Stat(staleStateFile); statErr == nil {
			log.Warn().Msgf("'%s' doesn't exist on remote storage, %s is stale and will be removed, upload will start from scratch", backupName, staleStateFile)
			if removeErr := os.Remove(staleStateFile); removeErr != nil {
				return errors.Wrapf(removeErr, "can't remove stale %s", staleStateFile)
			}
		}
	}
	if b.resume {
		b.resumableState = resumable.NewState(b.GetStateDir(), backupName, command, map[string]interface{}{
			"configHash":     resumableConfigHash(b.cfg, command),
			"diffFrom":       diffFrom,
			"diffFromRemote": diffFromRemote,
			"tablePattern":   tablePattern,
			"partitions":     partitions,
			"schemaOnly":     schemaOnly,
		})
	}

	// Initialize file manifest to record all uploaded files for Walk-free restore
	if manifestWriter, manifestErr := storage.NewManifestWriter(backupName); manifestErr != nil {
		log.Warn().Err(manifestErr).Msgf("can't create %s writer, restore will fall back to Walk", storage.ManifestFileName)
	} else {
		b.fileManifest = manifestWriter
	}
	return nil
}

// uploadOneTable marks duplicated parts against the diff backup, uploads table data (when requested) and
// table metadata, writes back uploaded Files/Parts into table, returns uploaded data and metadata bytes
func (b *Backuper) uploadOneTable(ctx context.Context, backupName string, deleteSource bool, table *metadata.TableMetadata, skipProjections []string, disks []clickhouse.Disk, backupMetadata *metadata.BackupMetadata, tablesForUploadFromDiff map[metadata.TableTitle]metadata.TableMetadata, checkLocalPart, doUploadData, schemaOnly bool, backupVersion, progress string) (int64, int64, error) {
	start := time.Now()
	if doUploadData {
		if diffTable, diffExists := tablesForUploadFromDiff[metadata.TableTitle{
			Database: table.Database,
			Table:    table.Table,
		}]; diffExists {
			b.markDuplicatedParts(backupMetadata, &diffTable, table, disks, checkLocalPart)
		}
	}
	log.Info().Fields(map[string]interface{}{
		"table":    fmt.Sprintf("%s.%s", table.Database, table.Table),
		"progress": progress,
		"version":  backupVersion,
	}).Msg("upload table start")
	var uploadedBytes int64
	var uploadTableErr error
	//skip upload data for embedded backup with empty embedded_backup_disk
	if doUploadData && (!b.isEmbedded || b.cfg.ClickHouse.EmbeddedBackupDisk != "") {
		var files map[string][]string
		var parts map[string][]metadata.Part
		files, parts, uploadedBytes, uploadTableErr = b.uploadTableData(ctx, backupName, deleteSource, table, skipProjections, disks)
		if uploadTableErr != nil {
			return 0, 0, errors.Wrap(uploadTableErr, "uploadTableData")
		}
		table.Files = files
		table.Parts = parts
	}
	tableMetadataSize := int64(0)
	if doUploadData || schemaOnly {
		tableMetadataSize, uploadTableErr = b.uploadTableMetadata(ctx, backupName, backupMetadata.RequiredBackup, table)
		if uploadTableErr != nil {
			return 0, 0, errors.Wrap(uploadTableErr, "uploadTableMetadata")
		}
	}
	log.Info().Fields(map[string]interface{}{
		"table":         fmt.Sprintf("%s.%s", table.Database, table.Table),
		"progress":      progress,
		"duration":      utils.HumanizeDuration(time.Since(start)),
		"data_size":     utils.FormatBytes(uint64(uploadedBytes)),
		"metadata_size": utils.FormatBytes(uint64(tableMetadataSize)),
		"version":       backupVersion,
	}).Msg("upload table finish")
	return uploadedBytes, tableMetadataSize, nil
}

// uploadEpilogue uploads rbac/configs/named collections, embedded .backup, remote metadata.json and manifest,
// then applies remote/local retention and optionally removes the local source backup
func (b *Backuper) uploadEpilogue(ctx context.Context, backupName string, deleteSource bool, tablesForUpload ListOfTables, backupMetadata *metadata.BackupMetadata, disks []clickhouse.Disk, compressedDataSize, metadataSize int64, doUploadData, schemaOnly, rbacOnly, configsOnly, namedCollectionsOnly bool, backupVersion string, startUpload, uploadDate time.Time) error {
	var err error
	if b.EmbeddedOnClusterWorker {
		// rbac, configs, named collections, .backup, metadata.json, the manifest and the remote retention belong to the
		// initiator node of an embedded ON CLUSTER backup, https://github.com/Altinity/clickhouse-backup/issues/928
		log.Info().Fields(map[string]interface{}{
			"backup":      backupName,
			"operation":   "upload",
			"duration":    utils.HumanizeDuration(time.Since(startUpload)),
			"upload_size": utils.FormatBytes(uint64(compressedDataSize) + uint64(metadataSize)),
			"version":     backupVersion,
		}).Msgf("done --%s", embeddedOnClusterWorkerFlag)
		b.closeResumableState()
		if err = b.RemoveOldBackupsLocal(ctx, false, nil); err != nil {
			return errors.Wrap(err, "can't remove old local backups")
		}
		if b.cfg.General.BackupsToKeepLocal >= 0 && deleteSource {
			if err = b.RemoveBackupLocal(ctx, backupName, disks, true); err != nil {
				return errors.Wrap(err, "can't explicitly delete local source backup")
			}
		}
		return nil
	}
	// upload rbac for backup, if not configsOnly
	if rbacOnly || configsOnly == rbacOnly == namedCollectionsOnly == false {
		if backupMetadata.RBACSize, err = b.uploadRBACData(ctx, backupName); err != nil {
			return errors.Wrap(err, "b.uploadRBACData return error")
		}
	}
	// upload configs for backup, if not rbacOnly
	if configsOnly || configsOnly == rbacOnly == namedCollectionsOnly == false {
		if backupMetadata.ConfigSize, err = b.uploadConfigData(ctx, backupName); err != nil {
			return errors.Wrap(err, "b.uploadConfigData return error")
		}
	}
	// Handle named collections
	if namedCollectionsOnly || configsOnly == rbacOnly == namedCollectionsOnly == false {
		if backupMetadata.NamedCollectionsSize, err = b.uploadNamedCollections(ctx, backupName); err != nil {
			return errors.Wrap(err, "b.uploadNamedCollections return error")
		}
	}
	//upload embedded .backup file
	if doUploadData && b.isEmbedded && b.cfg.ClickHouse.EmbeddedBackupDisk != "" && backupMetadata.Tables != nil && len(backupMetadata.Tables) > 0 {
		localClickHouseBackupFile := path.Join(b.EmbeddedBackupDataPath, backupName, ".backup")
		remoteClickHouseBackupFile := path.Join(backupName, ".backup")
		localEmbeddedMetadataSize := int64(0)
		if localEmbeddedMetadataSize, err = b.uploadSingleBackupFile(ctx, localClickHouseBackupFile, remoteClickHouseBackupFile); err != nil {
			return errors.Wrap(err, "b.uploadSingleBackupFile return error")
		}
		metadataSize += localEmbeddedMetadataSize
	}

	// upload metadata for backup
	backupMetadata.CompressedSize = uint64(compressedDataSize)
	backupMetadata.MetadataSize = uint64(metadataSize)
	tt := make([]metadata.TableTitle, len(tablesForUpload))
	for i := range tablesForUpload {
		tt[i] = metadata.TableTitle{
			Database: tablesForUpload[i].Database,
			Table:    tablesForUpload[i].Table,
		}
	}
	backupMetadata.Tables = tt
	if b.cfg.GetCompressionFormat() != "none" {
		backupMetadata.DataFormat = b.cfg.GetCompressionFormat()
	} else {
		backupMetadata.DataFormat = DirectoryFormat
	}
	backupMetadata.ClickhouseBackupVersion = backupVersion
	newBackupMetadataBody, err := json.MarshalIndent(backupMetadata, "", "\t")
	if err != nil {
		return errors.Wrap(err, "json.MarshalIndent")
	}
	remoteBackupMetaFile := path.Join(backupName, "metadata.json")
	metaAlreadyProcessed := false
	if b.resume {
		if metaAlreadyProcessed, err = b.resumableState.IsAlreadyProcessedBool(remoteBackupMetaFile); err != nil {
			return errors.Wrap(err, "resumableState.IsAlreadyProcessedBool")
		}
	}
	if !b.resume || !metaAlreadyProcessed {
		retry := retrier.New(retrier.ExponentialBackoff(b.cfg.General.RetriesOnFailure, common.AddRandomJitter(b.cfg.General.RetriesDuration, b.cfg.General.RetriesJitter)), b)
		err = retry.RunCtx(ctx, func(ctx context.Context) error {
			return b.dst.PutFile(ctx, remoteBackupMetaFile, io.NopCloser(bytes.NewReader(newBackupMetadataBody)), 0)
		})
		if err != nil {
			return errors.Wrapf(err, "can't upload %s", remoteBackupMetaFile)
		}
	}
	// Record metadata.json in the manifest, then upload the manifest itself
	b.recordUploadedFile(backupName, remoteBackupMetaFile)
	if b.fileManifest != nil {
		if manifestErr := b.dst.UploadManifest(ctx, backupName, b.fileManifest); manifestErr != nil {
			log.Warn().Err(manifestErr).Msgf("failed to upload %s, restore will fall back to Walk", storage.ManifestFileName)
		} else {
			log.Info().Int("total_files", b.fileManifest.TotalFiles).
				Msg("uploaded backup manifest")
		}
	}
	log.Info().Fields(map[string]interface{}{
		"backup":           backupName,
		"operation":        "upload",
		"duration":         utils.HumanizeDuration(time.Since(startUpload)),
		"upload_size":      utils.FormatBytes(uint64(compressedDataSize) + uint64(metadataSize) + uint64(len(newBackupMetadataBody)) + backupMetadata.RBACSize + backupMetadata.ConfigSize + backupMetadata.NamedCollectionsSize),
		"object_disk_size": utils.FormatBytes(backupMetadata.ObjectDiskSize),
		"version":          backupVersion,
	}).Msg("done")

	// cache the new backup, otherwise BackupList(parseMetadata=false) sorts it first and metrics describe the previous one,
	// https://github.com/Altinity/clickhouse-backup/issues/1755
	// uploadDate is not zero when --resume uploads metadata.json of the complete backup again, it shall not look like a new one
	if uploadDate.IsZero() {
		if metadataFile, statErr := b.statUploadedFile(ctx, remoteBackupMetaFile); statErr != nil {
			log.Warn().Msgf("can't stat %s error: %v", remoteBackupMetaFile, statErr)
		} else {
			uploadDate = metadataFile.LastModified()
		}
	}
	if !uploadDate.IsZero() {
		if cacheErr := b.dst.UpdateMetadataCacheEntry(ctx, storage.Backup{BackupMetadata: *backupMetadata, UploadDate: uploadDate}); cacheErr != nil {
			log.Warn().Msgf("can't update metadata cache for %s error: %v", backupName, cacheErr)
		}
	}

	// the state file lives inside the local backup directory which retention below can remove
	b.closeResumableState()
	// the backup is completely uploaded, every step below runs even when the previous one failed,
	// https://github.com/Altinity/clickhouse-backup/issues/1535
	var remoteRetentionErr, localRetentionErr, deleteSourceErr error
	// Remote old backup retention
	if err = b.RemoveOldBackupsRemote(ctx); err != nil {
		remoteRetentionErr = errors.Wrap(err, "can't remove old backups on remote storage")
	}
	// Local old backup retention, fix https://github.com/Altinity/clickhouse-backup/issues/834
	if err = b.RemoveOldBackupsLocal(ctx, false, nil); err != nil {
		localRetentionErr = errors.Wrap(err, "can't remove old local backups")
	}

	// explicitly delete local backup after successful upload, fix https://github.com/Altinity/clickhouse-backup/issues/777
	if b.cfg.General.BackupsToKeepLocal >= 0 && deleteSource {
		if err = b.RemoveBackupLocal(ctx, backupName, disks, true); err != nil {
			deleteSourceErr = errors.Wrap(err, "can't explicitly delete local source backup")
		}
	}
	return newPostUploadError(remoteRetentionErr, localRetentionErr, deleteSourceErr)
}

// closeResumableState closes <backup>/<command>.state2 before the local backup directory is removed,
// fix https://github.com/Altinity/clickhouse-backup/issues/1599
func (b *Backuper) closeResumableState() {
	if b.resume && b.resumableState != nil {
		b.resumableState.Close()
	}
}

// postUploadError - remote/local retention or --delete-source failed after the new backup was completely uploaded,
// https://github.com/Altinity/clickhouse-backup/issues/1535
type postUploadError struct {
	err error
}

func (e *postUploadError) Error() string { return e.err.Error() }

func (e *postUploadError) Unwrap() error { return e.err }

// newPostUploadError joins the failures of the steps after a complete upload, nil when every step succeeded
func newPostUploadError(errs ...error) error {
	if err := stderrors.Join(errs...); err != nil {
		return &postUploadError{err: err}
	}
	return nil
}

// watchBackupUploaded - true when create_remote succeeded or only a step after a complete upload failed,
// so watch can use the new backup as the base of the next increment, https://github.com/Altinity/clickhouse-backup/issues/1535
func watchBackupUploaded(err error) bool {
	var postErr *postUploadError
	return err == nil || errors.As(err, &postErr)
}

func (b *Backuper) RemoveOldBackupsRemote(ctx context.Context) error {

	if b.cfg.General.BackupsToKeepRemote < 1 {
		return nil
	}
	start := time.Now()
	backupList, err := b.dst.BackupList(ctx, true, "")
	if err != nil {
		return errors.Wrap(err, "BackupList")
	}
	// native BACKUP (ClickHouse Cloud) backups are not created by clickhouse-backup, retention never deletes them,
	// https://github.com/Altinity/clickhouse-backup/issues/1574
	ownBackups := backupList[:0]
	for _, backup := range backupList {
		if backup.DataFormat != storage.CloudBackupDataFormat {
			ownBackups = append(ownBackups, backup)
		}
	}
	backupList = ownBackups
	if b.cfg.General.RebaseBeforeRemoveOldRemote {
		backupList = b.rebaseRequiredLiveBackups(ctx, backupList)
	}
	backupsToDelete := storage.GetBackupsToDeleteRemote(backupList, b.cfg.General.BackupsToKeepRemote)
	log.Info().Fields(map[string]interface{}{
		"operation": "RemoveOldBackupsRemote",
		"duration":  utils.HumanizeDuration(time.Since(start)),
	}).Msg("calculate backup list for delete remote")
	for _, backupToDelete := range backupsToDelete {
		startDelete := time.Now()
		err = b.cleanEmbeddedAndObjectDiskRemoteIfSameLocalNotPresent(ctx, backupToDelete)
		if err != nil {
			return errors.Wrap(err, "cleanEmbeddedAndObjectDiskRemoteIfSameLocalNotPresent")
		}

		if err := b.dst.RemoveBackupRemote(ctx, backupToDelete, b.cfg, b); err != nil {
			log.Warn().Msgf("can't deleteKey %s return error : %v", backupToDelete.BackupName, err)
		}
		log.Info().Fields(map[string]interface{}{
			"operation": "RemoveOldBackupsRemote",
			"location":  "remote",
			"backup":    backupToDelete.BackupName,
			"duration":  utils.HumanizeDuration(time.Since(startDelete)),
		}).Msg("done")
	}
	log.Info().Fields(map[string]interface{}{"operation": "RemoveOldBackupsRemote", "duration": utils.HumanizeDuration(time.Since(start))}).Msg("done")
	return nil
}

func (b *Backuper) uploadSingleBackupFile(ctx context.Context, localFile, remoteFile string) (int64, error) {
	if b.resume {
		isProcessed, size, resumeErr := b.resumableState.IsAlreadyProcessed(remoteFile)
		if resumeErr != nil {
			return 0, errors.Wrap(resumeErr, "resumableState.IsAlreadyProcessed")
		}
		if isProcessed {
			return size, nil
		}
	}
	f, err := os.Open(localFile)
	if err != nil {
		return 0, errors.Wrapf(err, "can't open %s", localFile)
	}
	defer func() {
		if err := f.Close(); err != nil {
			log.Warn().Msgf("can't close %v: %v", f, err)
		}
	}()
	retry := retrier.New(retrier.ExponentialBackoff(b.cfg.General.RetriesOnFailure, common.AddRandomJitter(b.cfg.General.RetriesDuration, b.cfg.General.RetriesJitter)), b)
	err = retry.RunCtx(ctx, func(ctx context.Context) error {
		return b.dst.PutFile(ctx, remoteFile, f, 0)
	})
	if err != nil {
		return 0, errors.Wrapf(err, "can't upload %s", remoteFile)
	}
	info, err := os.Stat(localFile)
	if err != nil {
		return 0, errors.Errorf("can't stat %s", localFile)
	}
	if b.resume {
		if err = b.resumableState.AppendToState(remoteFile, info.Size()); err != nil {
			return 0, errors.Wrap(err, "resumableState.AppendToState")
		}
	}
	return info.Size(), nil
}

func (b *Backuper) prepareTableListToUpload(ctx context.Context, backupName string, tablePattern string, partitions []string) (tablesForUpload ListOfTables, err error) {
	metadataPath := b.localMetadataDir(path.Join(b.DefaultDataPath, "backup", backupName))
	if b.isEmbedded && b.cfg.ClickHouse.EmbeddedBackupDisk != "" {
		metadataPath = b.localMetadataDir(path.Join(b.EmbeddedBackupDataPath, backupName))
	}
	tablesForUpload, _, err = b.getTableListByPatternLocal(ctx, metadataPath, tablePattern, false, partitions)
	if err != nil {
		return nil, errors.Wrap(err, "getTableListByPatternLocal")
	}
	return tablesForUpload, nil
}

func (b *Backuper) validateUploadParams(ctx context.Context, backupName string, diffFrom string, diffFromRemote string) error {
	if b.cfg.General.RemoteStorage == "none" {
		return errors.New("general->remote_storage shall not be \"none\" for upload, change you config or use REMOTE_STORAGE environment variable")
	}
	if backupName == "" {
		localBackups, listErr := b.CollectLocalBackups(ctx, "all")
		if listErr != nil {
			log.Warn().Msgf("CollectLocalBackups return error: %v", listErr)
		}
		_ = b.PrintBackup(localBackups, "text")
		return errors.New("select backup for upload")
	}
	if b.cfg.General.UploadConcurrency == 0 {
		return errors.New("`upload_concurrency` shall be more than zero")
	}
	if backupName == diffFrom || backupName == diffFromRemote {
		return errors.New("you cannot upload diff from the same backup")
	}
	if diffFromRemote != "" && b.cfg.General.UploadByPart == false {
		return errors.New("`--diff-from-remote` require `upload_by_part` equal true in `general` config section")
	}
	if diffFrom != "" && diffFromRemote != "" {
		return errors.New("choose setup only `--diff-from-remote` or `--diff-from`, not both")
	}
	if b.cfg.GetCompressionFormat() == "none" && !b.cfg.General.UploadByPart {
		return errors.Errorf("%s->`compression_format`=%s incompatible with general->upload_by_part=%v", b.cfg.General.RemoteStorage, b.cfg.GetCompressionFormat(), b.cfg.General.UploadByPart)
	}

	if b.cfg.General.RemoteStorage == "custom" && b.resume {
		return errors.New("resumable state not allowed for `remote_storage: custom`. Disable it by setting use_resumable_state=false in `general` config section")
	}
	if b.cfg.General.RemoteStorage == "s3" && len(b.cfg.S3.CustomStorageClassMap) > 0 {
		for pattern, storageClass := range b.cfg.S3.CustomStorageClassMap {
			re := regexp.MustCompile(pattern)
			if re.MatchString(backupName) {
				b.cfg.S3.StorageClass = storageClass
			}
		}
	}
	if b.cfg.General.RemoteStorage == "gcs" && len(b.cfg.GCS.CustomStorageClassMap) > 0 {
		for pattern, storageClass := range b.cfg.GCS.CustomStorageClassMap {
			re := regexp.MustCompile(pattern)
			if re.MatchString(backupName) {
				b.cfg.GCS.StorageClass = storageClass
			}
		}
	}
	return nil
}

func (b *Backuper) uploadConfigData(ctx context.Context, backupName string) (uint64, error) {
	backupPath := b.DefaultDataPath
	configBackupPath := path.Join(backupPath, "backup", backupName, "configs")
	if b.isEmbedded && b.cfg.ClickHouse.EmbeddedBackupDisk != "" {
		backupPath = b.EmbeddedBackupDataPath
		configBackupPath = path.Join(backupPath, backupName, "configs")
	}
	configFilesGlobPattern := path.Join(configBackupPath, "**/*.*")
	if b.cfg.GetCompressionFormat() == "none" {
		remoteConfigsDir := path.Join(backupName, "configs")
		return b.uploadBackupRelatedDir(ctx, configBackupPath, configFilesGlobPattern, remoteConfigsDir)
	}
	remoteConfigsArchive := path.Join(backupName, fmt.Sprintf("configs.%s", b.cfg.GetArchiveExtension()))
	return b.uploadBackupRelatedDir(ctx, configBackupPath, configFilesGlobPattern, remoteConfigsArchive)
}

func (b *Backuper) uploadRBACData(ctx context.Context, backupName string) (uint64, error) {
	backupPath := b.DefaultDataPath
	rbacBackupPath := path.Join(backupPath, "backup", backupName, "access")
	if b.isEmbedded && b.cfg.ClickHouse.EmbeddedBackupDisk != "" {
		backupPath = b.EmbeddedBackupDataPath
		rbacBackupPath = path.Join(backupPath, backupName, "access")
	}
	accessFilesGlobPattern := path.Join(rbacBackupPath, "*.*")
	if b.cfg.GetCompressionFormat() == "none" {
		remoteRBACDir := path.Join(backupName, "access")
		return b.uploadBackupRelatedDir(ctx, rbacBackupPath, accessFilesGlobPattern, remoteRBACDir)
	}
	remoteRBACArchive := path.Join(backupName, fmt.Sprintf("access.%s", b.cfg.GetArchiveExtension()))
	return b.uploadBackupRelatedDir(ctx, rbacBackupPath, accessFilesGlobPattern, remoteRBACArchive)
}

func (b *Backuper) uploadNamedCollections(ctx context.Context, backupName string) (uint64, error) {
	backupPath := b.DefaultDataPath
	namedCollectionsBackupPath := path.Join(backupPath, "backup", backupName, "named_collections")
	if b.isEmbedded && b.cfg.ClickHouse.EmbeddedBackupDisk != "" {
		backupPath = b.EmbeddedBackupDataPath
		namedCollectionsBackupPath = path.Join(backupPath, backupName, "named_collections")
	}
	namedCollectionsGlobPattern := path.Join(namedCollectionsBackupPath, "*.*")
	if b.cfg.GetCompressionFormat() == "none" {
		remoteNamedCollectionsDir := path.Join(backupName, "named_collections")
		return b.uploadBackupRelatedDir(ctx, namedCollectionsBackupPath, namedCollectionsGlobPattern, remoteNamedCollectionsDir)
	}
	remoteNamedCollectionsArchive := path.Join(backupName, fmt.Sprintf("named_collections.%s", b.cfg.GetArchiveExtension()))
	return b.uploadBackupRelatedDir(ctx, namedCollectionsBackupPath, namedCollectionsGlobPattern, remoteNamedCollectionsArchive)
}

// uploadCompressedStream is a variable to let tests count uploads without a real compression setup.
var uploadCompressedStream = (*storage.BackupDestination).UploadCompressedStream

// statUploadedFile verifies an archive without repeating a successful upload.
func (b *Backuper) statUploadedFile(ctx context.Context, key string) (storage.RemoteFile, error) {
	retry := retrier.New(retrier.ExponentialBackoff(b.cfg.General.RetriesOnFailure, common.AddRandomJitter(b.cfg.General.RetriesDuration, b.cfg.General.RetriesJitter)), postUploadStatClassifier{b: b, key: key})
	var file storage.RemoteFile
	err := retry.RunCtx(ctx, func(ctx context.Context) error {
		var err error
		file, err = b.dst.StatFile(ctx, key)
		return err
	})
	return file, err
}

func (b *Backuper) uploadBackupRelatedDir(ctx context.Context, localBackupRelatedDir, localFilesGlobPattern, destinationRemote string) (uint64, error) {
	if _, err := os.Stat(localBackupRelatedDir); os.IsNotExist(err) {
		return 0, nil
	}
	if b.resume {
		isProcessed, processedSize, resumeErr := b.resumableState.IsAlreadyProcessed(destinationRemote)
		if resumeErr != nil {
			return 0, errors.Wrap(resumeErr, "resumableState.IsAlreadyProcessed")
		}
		if isProcessed {
			return uint64(processedSize), nil
		}
	}
	var localFiles []string
	var err error
	if localFiles, err = filepathx.Glob(localFilesGlobPattern); err != nil || localFiles == nil || len(localFiles) == 0 {
		if !b.cfg.General.RBACBackupAlways && !b.cfg.General.ConfigBackupAlways && !b.cfg.General.NamedCollectionsBackupAlways {
			return 0, errors.Errorf("list %s return list=%v with err=%v", localFilesGlobPattern, localFiles, err)
		}
		log.Warn().Msgf("list %s return list=%v with err=%v", localFilesGlobPattern, localFiles, err)
		return 0, nil
	}

	for i := 0; i < len(localFiles); i++ {
		if fileInfo, err := os.Stat(localFiles[i]); err == nil && fileInfo.IsDir() {
			localFiles = append(localFiles[:i], localFiles[i+1:]...)
			i--
		} else {
			localFiles[i] = strings.Replace(localFiles[i], localBackupRelatedDir, "", 1)
		}
	}
	if b.cfg.GetCompressionFormat() == "none" {
		remoteUploadedBytes := int64(0)
		if remoteUploadedBytes, err = b.dst.UploadPath(ctx, localBackupRelatedDir, localFiles, destinationRemote, b.cfg.General.RetriesOnFailure, b.cfg.General.RetriesDuration, b.cfg.General.RetriesJitter, b, b.cfg.General.UploadMaxBytesPerSecond); err != nil {
			return 0, errors.Wrapf(err, "can't uploadBackupRelatedDir upload %s", destinationRemote)
		}
		if b.resume {
			if err = b.resumableState.AppendToState(destinationRemote, remoteUploadedBytes); err != nil {
				return 0, errors.Wrap(err, "resumableState.AppendToState")
			}
		}
		log.Debug().Str("destinationRemote", destinationRemote).Str("operation", "uploadBackupRelatedDir").Msg("done")
		return uint64(remoteUploadedBytes), nil
	}
	retry := retrier.New(retrier.ExponentialBackoff(b.cfg.General.RetriesOnFailure, common.AddRandomJitter(b.cfg.General.RetriesDuration, b.cfg.General.RetriesJitter)), b)
	err = retry.RunCtx(ctx, func(ctx context.Context) error {
		return uploadCompressedStream(b.dst, ctx, localBackupRelatedDir, localFiles, destinationRemote, b.cfg.General.UploadMaxBytesPerSecond)
	})
	if err != nil {
		return 0, errors.Wrapf(err, "can't uploadBackupRelatedDir compressed %s", destinationRemote)
	}
	remoteUploaded, err := b.statUploadedFile(ctx, destinationRemote)
	if err != nil {
		return 0, errors.Wrapf(err, "can't check uploadBackupRelatedDir destinationRemote: %s, error", destinationRemote)
	}
	if b.resume {
		if err = b.resumableState.AppendToState(destinationRemote, remoteUploaded.Size()); err != nil {
			return 0, errors.Wrap(err, "resumableState.AppendToState")
		}
	}
	log.Debug().Str("destinationRemote", destinationRemote).Str("operation", "uploadBackupRelatedDir").Msg("done")
	return uint64(remoteUploaded.Size()), nil
}

func (b *Backuper) uploadTableData(ctx context.Context, backupName string, deleteSource bool, table *metadata.TableMetadata, skipProjections []string, disks []clickhouse.Disk) (map[string][]string, map[string][]metadata.Part, int64, error) {
	dbAndTablePath := path.Join(common.TablePathEncode(table.Database), common.TablePathEncode(table.Table))
	uploadedFiles := map[string][]string{}
	capacity := 0
	for diskName := range table.Parts {
		if b.shouldDiskNameSkipByNameOrType(diskName, disks) {
			log.Warn().Str("database", table.Database).Str("table", table.Table).Str("diskName", diskName).Msg("skipped")
			continue
		}
		capacity += len(table.Parts[diskName])
	}
	log.Debug().Msgf("start %s.%s with concurrency=%d len(table.Parts[...])=%d", table.Database, table.Table, b.cfg.General.UploadConcurrency, capacity)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	dataGroup, ctx := errgroup.WithContext(ctx)
	dataGroup.SetLimit(int(b.cfg.General.UploadConcurrency))
	var uploadedBytes int64

	splitParts := make(map[string][]metadata.SplitPartFiles)
	splitPartsOffset := make(map[string]int)
	splitPartsCapacity := 0
	uploadedParts := map[string][]metadata.Part{}

	for diskName, tableParts := range table.Parts {
		if b.shouldDiskNameSkipByNameOrType(diskName, disks) {
			continue
		}
		uploadedParts[diskName] = tableParts
		// plain/plain_rewritable disks have no local files in the backup, their data objects
		// were already copied to object_disk_path during create
		if disk := b.findDiskByName(disks, diskName); disk != nil && b.isDiskPlain(*disk) {
			continue
		}
		backupPath := b.getLocalBackupDataPathForTable(backupName, diskName, dbAndTablePath)
		splitPartsList, err := b.splitPartFiles(backupPath, table.Parts[diskName], table.Database, table.Table, skipProjections)
		if err != nil {
			return nil, nil, 0, errors.Wrap(err, "splitPartFiles")
		}
		splitParts[diskName] = splitPartsList
		splitPartsOffset[diskName] = 0
		splitPartsCapacity += len(splitPartsList)
	}
	for common.SumMapValuesInt(splitPartsOffset) < splitPartsCapacity {
		for diskName := range table.Parts {
			if b.shouldDiskNameSkipByNameOrType(diskName, disks) {
				continue
			}
			if splitPartsOffset[diskName] >= len(splitParts[diskName]) {
				continue
			}
			backupPath := b.getLocalBackupDataPathForTable(backupName, diskName, dbAndTablePath)
			splitPart := splitParts[diskName][splitPartsOffset[diskName]]
			partSuffix := splitPart.Prefix
			partFiles := splitPart.Files
			splitPartsOffset[diskName] += 1
			baseRemoteDataPath := path.Join(backupName, b.embeddedClusterFilesPrefix, "shadow", common.TablePathEncode(table.Database), common.TablePathEncode(table.Table))
			if b.cfg.GetCompressionFormat() == "none" {
				remotePath := path.Join(baseRemoteDataPath, diskName)
				remotePathFull := path.Join(remotePath, partSuffix)
				dataGroup.Go(func() error {
					release, slotErr := acquireTransferSlot(ctx, b.uploadTransferSem)
					if slotErr != nil {
						return slotErr
					}
					defer release()
					if b.resume {
						isProcessed, processedSize, resumeErr := b.resumableState.IsAlreadyProcessed(remotePathFull)
						if resumeErr != nil {
							return errors.Wrap(resumeErr, "resumableState.IsAlreadyProcessed")
						}
						if isProcessed {
							atomic.AddInt64(&uploadedBytes, processedSize)
							// record the already uploaded part in the manifest, otherwise download falls back to Walk for it,
							// with deleteSource the local part files are removed after upload, so their list is unreliable and the part stays out of the manifest,
							// https://github.com/Altinity/clickhouse-backup/issues/1569
							if !deleteSource && b.fileManifest != nil {
								if b.cfg.General.UploadByPart {
									var walkErr error
									if partFiles, walkErr = b.walkPartFiles(backupPath, partSuffix, table.Database, table.Table, skipProjections); walkErr != nil {
										return walkErr
									}
								}
								b.recordUploadedFiles(backupName, remotePath, partFiles)
							}
							return nil
						}
					}
					if b.cfg.General.UploadByPart {
						var walkErr error
						if partFiles, walkErr = b.walkPartFiles(backupPath, partSuffix, table.Database, table.Table, skipProjections); walkErr != nil {
							return walkErr
						}
					}
					log.Debug().Msgf("start upload %d files to %s", len(partFiles), remotePath)
					var uploadPathBytes int64
					var err error
					if uploadPathBytes, err = b.dst.UploadPath(ctx, backupPath, partFiles, remotePath, b.cfg.General.RetriesOnFailure, b.cfg.General.RetriesDuration, b.cfg.General.RetriesJitter, b, b.cfg.General.UploadMaxBytesPerSecond); err != nil {
						log.Error().Msgf("UploadPath return error: %v", err)
						return errors.Wrap(err, "can't upload")
					}

					atomic.AddInt64(&uploadedBytes, uploadPathBytes)
					b.recordUploadedFiles(backupName, remotePath, partFiles)
					if b.resume {
						if err = b.resumableState.AppendToState(remotePathFull, uploadPathBytes); err != nil {
							return errors.Wrap(err, "resumableState.AppendToState")
						}
					}
					// https://github.com/Altinity/clickhouse-backup/issues/777
					if deleteSource {
						for _, f := range partFiles {
							if err := os.Remove(path.Join(backupPath, f)); err != nil {
								return errors.Wrapf(err, "can't remove %s", path.Join(backupPath, f))
							}
						}
					}
					return nil
				})
			} else {
				fileName := fmt.Sprintf("%s_%s.%s", diskName, common.TablePathEncode(partSuffix), b.cfg.GetArchiveExtension())
				uploadedFiles[diskName] = append(uploadedFiles[diskName], fileName)
				remoteDataFile := path.Join(baseRemoteDataPath, fileName)
				localFiles := partFiles
				dataGroup.Go(func() error {
					release, slotErr := acquireTransferSlot(ctx, b.uploadTransferSem)
					if slotErr != nil {
						return slotErr
					}
					defer release()
					if b.resume {
						isProcessed, processedSize, resumeErr := b.resumableState.IsAlreadyProcessed(remoteDataFile)
						if resumeErr != nil {
							return errors.Wrap(resumeErr, "resumableState.IsAlreadyProcessed")
						}
						if isProcessed {
							atomic.AddInt64(&uploadedBytes, processedSize)
							b.recordUploadedFile(backupName, remoteDataFile)
							return nil
						}
					}
					if b.cfg.General.UploadByPart {
						var walkErr error
						if localFiles, walkErr = b.walkPartFiles(backupPath, partSuffix, table.Database, table.Table, skipProjections); walkErr != nil {
							return walkErr
						}
					}
					log.Debug().Msgf("start upload %d files to %s", len(localFiles), remoteDataFile)
					retry := retrier.New(retrier.ExponentialBackoff(b.cfg.General.RetriesOnFailure, common.AddRandomJitter(b.cfg.General.RetriesDuration, b.cfg.General.RetriesJitter)), b)
					err := retry.RunCtx(ctx, func(ctx context.Context) error {
						return uploadCompressedStream(b.dst, ctx, backupPath, localFiles, remoteDataFile, b.cfg.General.UploadMaxBytesPerSecond)
					})
					if err != nil {
						log.Error().Msgf("UploadCompressedStream return error: %v", err)
						return errors.Wrap(err, "can't upload")
					}

					remoteFile, err := b.statUploadedFile(ctx, remoteDataFile)
					if err != nil {
						return errors.Wrapf(err, "can't check uploaded remoteDataFile: %s, error", remoteDataFile)
					}
					atomic.AddInt64(&uploadedBytes, remoteFile.Size())
					b.recordUploadedFile(backupName, remoteDataFile)
					if b.resume {
						if err = b.resumableState.AppendToState(remoteDataFile, remoteFile.Size()); err != nil {
							return errors.Wrap(err, "resumableState.AppendToState")
						}
					}
					// https://github.com/Altinity/clickhouse-backup/issues/777
					if deleteSource {
						for _, f := range localFiles {
							if err = os.Remove(path.Join(backupPath, f)); err != nil {
								return errors.Wrapf(err, "can't remove %s", path.Join(backupPath, f))
							}
						}
					}
					log.Debug().Msgf("finish upload to %s", remoteDataFile)
					return nil
				})
			}
		}
	}
	if err := dataGroup.Wait(); err != nil {
		return nil, nil, 0, errors.Wrap(err, "one of uploadTableData go-routine return error")
	}
	log.Debug().Msgf("finish %s.%s with concurrency=%d len(table.Parts[...])=%d uploadedFiles=%v, uploadedBytes=%v", table.Database, table.Table, b.cfg.General.UploadConcurrency, capacity, uploadedFiles, uploadedBytes)
	return uploadedFiles, uploadedParts, uploadedBytes, nil
}

func (b *Backuper) uploadTableMetadata(ctx context.Context, backupName string, requiredBackupName string, tableMetadata *metadata.TableMetadata) (int64, error) {
	if b.isEmbedded {
		var sqlSize, jsonSize int64
		var err error
		if sqlSize, err = b.uploadTableMetadataEmbedded(ctx, backupName, requiredBackupName, *tableMetadata); err != nil {
			return sqlSize, errors.WithStack(err)
		}
		jsonSize, err = b.uploadTableMetadataRegular(ctx, backupName, *tableMetadata)
		if err != nil {
			err = errors.WithStack(err)
		}
		return sqlSize + jsonSize, err
	}
	return b.uploadTableMetadataRegular(ctx, backupName, *tableMetadata)
}

func (b *Backuper) uploadTableMetadataRegular(ctx context.Context, backupName string, tableMetadata metadata.TableMetadata) (int64, error) {
	content, err := json.MarshalIndent(&tableMetadata, "", "\t")
	if err != nil {
		return 0, errors.Wrap(err, "can't marshal json")
	}
	remoteTableMetaFile := remoteTableMetadataJSON(backupName, b.embeddedClusterFilesPrefix, tableMetadata.Database, tableMetadata.Table)
	if b.resume {
		isProcessed, processedSize, resumeErr := b.resumableState.IsAlreadyProcessed(remoteTableMetaFile)
		if resumeErr != nil {
			return 0, errors.Wrap(resumeErr, "resumableState.IsAlreadyProcessed")
		}
		if isProcessed {
			b.recordUploadedFile(backupName, remoteTableMetaFile)
			return processedSize, nil
		}
	}
	retry := retrier.New(retrier.ExponentialBackoff(b.cfg.General.RetriesOnFailure, common.AddRandomJitter(b.cfg.General.RetriesDuration, b.cfg.General.RetriesJitter)), b)
	err = retry.RunCtx(ctx, func(ctx context.Context) error {
		return b.dst.PutFile(ctx, remoteTableMetaFile, io.NopCloser(bytes.NewReader(content)), 0)
	})
	if err != nil {
		return 0, errors.Wrap(err, "can't upload")
	}
	b.recordUploadedFile(backupName, remoteTableMetaFile)
	if b.resume {
		if err = b.resumableState.AppendToState(remoteTableMetaFile, int64(len(content))); err != nil {
			return 0, errors.Wrap(err, "resumableState.AppendToState")
		}
	}
	return int64(len(content)), nil
}

func (b *Backuper) uploadTableMetadataEmbedded(ctx context.Context, backupName string, requiredBackupName string, tableMetadata metadata.TableMetadata) (int64, error) {
	if b.cfg.ClickHouse.EmbeddedBackupDisk == "" {
		return 0, nil
	}
	remoteTableMetaFile := path.Join(backupName, b.embeddedClusterPrefix, "metadata", common.TablePathEncode(tableMetadata.Database), fmt.Sprintf("%s.sql", common.TablePathEncode(tableMetadata.Table)))
	if b.resume {
		isProcessed, processedSize, resumeErr := b.resumableState.IsAlreadyProcessed(remoteTableMetaFile)
		if resumeErr != nil {
			return 0, errors.Wrap(resumeErr, "resumableState.IsAlreadyProcessed")
		}
		if isProcessed {
			return processedSize, nil
		}
	}
	localTableMetaFile := path.Join(b.EmbeddedBackupDataPath, backupName, b.embeddedClusterPrefix, "metadata", common.TablePathEncode(tableMetadata.Database), fmt.Sprintf("%s.sql", common.TablePathEncode(tableMetadata.Table)))
	var info os.FileInfo
	var localReader *os.File
	var err error
	localReader, err = os.Open(localTableMetaFile)
	if err != nil {
		err = errors.Wrapf(err, "can't open %s", localTableMetaFile)
		if requiredBackupName != "" {
			log.Warn().Stack().Err(err).Send()
			return 0, nil
		}

		return 0, err
	}
	defer func() {
		if closeErr := localReader.Close(); closeErr != nil {
			log.Warn().Msgf("can't close %v: %v", localReader, closeErr)
		}
	}()
	if info, err = os.Stat(localTableMetaFile); err != nil {
		return 0, errors.Wrap(err, "Stat")
	}
	retry := retrier.New(retrier.ExponentialBackoff(b.cfg.General.RetriesOnFailure, common.AddRandomJitter(b.cfg.General.RetriesDuration, b.cfg.General.RetriesJitter)), b)
	err = retry.RunCtx(ctx, func(ctx context.Context) error {
		return b.dst.PutFile(ctx, remoteTableMetaFile, localReader, 0)
	})
	if err != nil {
		return 0, errors.Wrap(err, "can't embeeded upload metadata")
	}
	if b.resume {
		if err = b.resumableState.AppendToState(remoteTableMetaFile, info.Size()); err != nil {
			return 0, errors.Wrap(err, "resumableState.AppendToState")
		}
	}
	return info.Size(), nil
}

func (b *Backuper) markDuplicatedParts(backup *metadata.BackupMetadata, existsTable *metadata.TableMetadata, newTable *metadata.TableMetadata, disks []clickhouse.Disk, checkLocal bool) {
	// part name -> disk in the diff backup, a part lives on exactly one disk
	existsPartDisks := map[string]string{}
	for disk, parts := range existsTable.Parts {
		for _, p := range parts {
			existsPartDisks[p.Name] = disk
		}
	}
	for disk, newParts := range newTable.Parts {
		for i := range newParts {
			name := newParts[i].Name
			existsDisk, partExists := existsPartDisks[name]
			if !partExists {
				continue
			}
			// a part moved between disks (TTL TO VOLUME, MOVE PARTITION) keeps name and hash_of_all_files,
			// reuse it only when both disks store the same bytes in the backup, checkLocal compares inodes
			// which never match across disks, see https://github.com/Altinity/clickhouse-backup/issues/1663
			if existsDisk != disk && (checkLocal || !isCrossDiskReuseCompatible(b.findDiskByName(disks, existsDisk), b.findDiskByName(disks, disk))) {
				continue
			}
			// Name matched in the diff backup — verify content fingerprint
			// before treating the part as a duplicate. Prefer
			// hash_of_all_files; fall back to legacy checksums; if neither
			// side has any fingerprint, accept the name match.
			// See https://github.com/Altinity/clickhouse-backup/issues/1307
			if diffHash, ok := existsTable.HashOfAllFiles[name]; ok {
				newHash := newTable.HashOfAllFiles[name]
				if newHash == "" || diffHash != newHash {
					log.Debug().Msgf("part %s.%s/%s name matched diff backup %s but hash_of_all_files mismatch (%q vs %q), will be re-uploaded", existsTable.Database, existsTable.Table, name, backup.RequiredBackup, diffHash, newHash)
					continue
				}
			} else if diffCksum, ok := existsTable.Checksums[name]; ok {
				newCksum, newOk := newTable.Checksums[name]
				if !newOk {
					// diff backups created by v2.6.x and earlier have only checksums, v2.7.0+ has only hash_of_all_files
					// for ClickHouse 19.11+, calculate checksums from the local backup part to compare them
					newCksum, newOk = b.calculateLocalPartChecksum(backup.BackupName, newTable, disk, name)
				}
				if !newOk || diffCksum != newCksum {
					log.Debug().Msgf("part %s.%s/%s name matched diff backup %s but checksums mismatch (%d vs %d), will be re-uploaded", existsTable.Database, existsTable.Table, name, backup.RequiredBackup, diffCksum, newCksum)
					continue
				}
			}
			if checkLocal {
				dbAndTablePath := path.Join(common.TablePathEncode(existsTable.Database), common.TablePathEncode(existsTable.Table))
				existsPath := path.Join(b.DiskToPathMap[disk], "backup", backup.RequiredBackup, "shadow", dbAndTablePath, disk, name)
				newPath := path.Join(b.DiskToPathMap[disk], "backup", backup.BackupName, "shadow", dbAndTablePath, disk, name)

				if err := filesystemhelper.IsDuplicatedParts(existsPath, newPath); err != nil {
					log.Debug().Msgf("part '%s' and '%s' must be the same: %v", existsPath, newPath, err)
					continue
				}
			}
			newParts[i].Required = true
		}
	}
}

// calculateLocalPartChecksum - CRC64 of checksums.txt for the part of the local backup, the same value backups created by v2.6.x and earlier store in checksums
func (b *Backuper) calculateLocalPartChecksum(backupName string, table *metadata.TableMetadata, disk, partName string) (uint64, bool) {
	partPath := path.Join(b.DiskToPathMap[disk], "backup", backupName, "shadow", common.TablePathEncode(table.Database), common.TablePathEncode(table.Table), disk, partName)
	c, err := common.CalculateChecksum(partPath, "checksums.txt")
	if err != nil {
		log.Warn().Err(err).Str("part", partPath).Msg("can't calculate checksums, part will be re-uploaded")
		return 0, false
	}
	return c, true
}

// isCrossDiskReuseCompatible - a part moved between two disks can be referenced from the diff backup
// only when both disks keep plain part files: object disks keep object metadata files instead of data,
// encrypted disks keep ciphertext, while hash_of_all_files is the same for all of them
func isCrossDiskReuseCompatible(existsDisk, newDisk *clickhouse.Disk) bool {
	return existsDisk != nil && newDisk != nil && isPlainLocalDisk(existsDisk) && isPlainLocalDisk(newDisk)
}

// isPlainLocalDisk - 22.9+ reports the underlying type for encrypted disks, so is_encrypted is checked too
func isPlainLocalDisk(disk *clickhouse.Disk) bool {
	return disk.Type == "local" && disk.IsEncrypted == 0
}

func (b *Backuper) ReadBackupMetadataLocal(ctx context.Context, backupName string) (*metadata.BackupMetadata, error) {
	var backupMetadataBody []byte
	var err error
	allBackupDataPaths := []string{
		path.Join(b.DefaultDataPath, "backup", backupName, "metadata.json"),
		path.Join(b.EmbeddedBackupDataPath, backupName, "metadata.json"),
	}

bodyRead:
	for i, backupMetadataPath := range allBackupDataPaths {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
			backupMetadataBody, err = os.ReadFile(backupMetadataPath)
			if err != nil && i == len(allBackupDataPaths)-1 {
				return nil, errors.Wrap(err, "ReadBackupMetadataLocal")
			}
			if backupMetadataBody != nil && len(backupMetadataBody) > 0 {
				break bodyRead
			}
		}
	}
	if backupMetadataBody == nil || len(backupMetadataBody) == 0 {
		return nil, errors.Errorf("%s not found in %v", path.Join(backupName, "metadata.json"), allBackupDataPaths)
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
		backupMetadata := metadata.BackupMetadata{}
		if err := json.Unmarshal(backupMetadataBody, &backupMetadata); err != nil {
			return nil, errors.Wrap(err, "json.Unmarshal")
		}
		if len(backupMetadata.Tables) == 0 && backupMetadata.RBACSize == 0 && backupMetadata.ConfigSize == 0 && backupMetadata.NamedCollectionsSize == 0 && !b.cfg.General.AllowEmptyBackups {
			return nil, errors.Errorf("'%s' is empty backup", backupName)
		}
		return &backupMetadata, nil
	}
}

func (b *Backuper) splitPartFiles(basePath string, parts []metadata.Part, database, table string, skipProjections []string) ([]metadata.SplitPartFiles, error) {
	if b.cfg.General.UploadByPart {
		return b.splitFilesByName(parts), nil
	}
	return b.splitFilesBySize(basePath, parts, database, table, skipProjections)
}

// splitFilesByName returns one SplitPartFiles per non-required part with an empty Files list,
// the part files are listed lazily by walkPartFiles inside the upload goroutine,
// so only upload_concurrency part file lists are alive at the same time instead of the whole table,
// https://github.com/Altinity/clickhouse-backup/issues/1550
func (b *Backuper) splitFilesByName(parts []metadata.Part) []metadata.SplitPartFiles {
	result := make([]metadata.SplitPartFiles, 0, len(parts))
	for i := range parts {
		if parts[i].Required {
			continue
		}
		result = append(result, metadata.SplitPartFiles{Prefix: parts[i].Name})
	}
	return result
}

// walkPartFiles lists regular files of one part relative to basePath, a missing or unreadable part directory is an error,
// otherwise upload stores an empty or truncated part
func (b *Backuper) walkPartFiles(basePath, partName, database, table string, skipProjections []string) ([]string, error) {
	var files []string
	partPath := path.Join(basePath, partName)
	err := filepath.Walk(partPath, func(filePath string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		relativePath := strings.TrimPrefix(filePath, basePath)
		// https://github.com/Altinity/clickhouse-backup/issues/861
		if filesystemhelper.IsSkipProjections(skipProjections, path.Join(database, table, relativePath)) {
			return nil
		}
		// Clone detaches relativePath from the full path allocated by filepath.Walk, otherwise the basePath prefix stays alive for every file
		files = append(files, strings.Clone(relativePath))
		return nil
	})
	if err != nil {
		return nil, errors.Wrapf(err, "filepath.Walk %s", partPath)
	}
	return files, nil
}

func (b *Backuper) splitFilesBySize(basePath string, parts []metadata.Part, database, table string, skipProjections []string) ([]metadata.SplitPartFiles, error) {
	var size int64
	var files []string
	maxSize := b.cfg.General.MaxFileSize
	result := make([]metadata.SplitPartFiles, 0)
	partSuffix := 1
	for i := range parts {
		if parts[i].Required {
			continue
		}
		partPath := path.Join(basePath, parts[i].Name)
		err := filepath.Walk(partPath, func(filePath string, info os.FileInfo, err error) error {
			if err != nil {
				return err
			}
			if !info.Mode().IsRegular() {
				return nil
			}
			relativePath := strings.TrimPrefix(filePath, basePath)
			// https://github.com/Altinity/clickhouse-backup/issues/861
			if filesystemhelper.IsSkipProjections(skipProjections, path.Join(database, table, relativePath)) {
				return nil
			}
			if (size+info.Size()) > maxSize && len(files) > 0 {
				result = append(result, metadata.SplitPartFiles{
					Prefix: strconv.Itoa(partSuffix),
					Files:  files,
				})
				files = []string{}
				size = 0
				partSuffix += 1
			}
			files = append(files, strings.Clone(relativePath))
			size += info.Size()
			return nil
		})
		if err != nil {
			return nil, errors.Wrapf(err, "filepath.Walk %s", partPath)
		}
	}
	if len(files) > 0 {
		result = append(result, metadata.SplitPartFiles{
			Prefix: strconv.Itoa(partSuffix),
			Files:  files,
		})
	}
	return result, nil
}
