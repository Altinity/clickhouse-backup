package backup

import (
	"context"
	"fmt"
	"os"
	"path"
	"regexp"
	"testing"
	"time"

	"github.com/Altinity/clickhouse-backup/v2/pkg/clickhouse"
	"github.com/Altinity/clickhouse-backup/v2/pkg/common"
	"github.com/Altinity/clickhouse-backup/v2/pkg/config"
	"github.com/Altinity/clickhouse-backup/v2/pkg/metadata"
	"github.com/Altinity/clickhouse-backup/v2/pkg/storage"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var b = Backuper{
	DefaultDataPath: "/var/lib/clickhouse",
	DiskToPathMap: map[string]string{
		"default": "/var/lib/clickhouse",
		"s3":      "/var/lib/clickhouse/disks/s3",
	},
	cfg:        &config.Config{ClickHouse: config.ClickHouseConfig{EmbeddedBackupDisk: "backup"}},
	isEmbedded: false,
}

var baseDisks = []clickhouse.Disk{
	{
		Name:            "default",
		Path:            "/var/lib/clickhouse",
		Type:            "local",
		FreeSpace:       1024,
		StoragePolicies: []string{"default", "jbod"},
		IsBackup:        false,
	},
	{
		Name:            "s3",
		Path:            "/var/lib/clickhouse/disks/s3",
		Type:            "s3",
		FreeSpace:       0,
		StoragePolicies: []string{"s3_only", "jbod"},
		IsBackup:        false,
	},
	{
		Name:            "backup_s3",
		Path:            "/var/lib/clickhouse/disks/backup_s3",
		Type:            "s3",
		FreeSpace:       0,
		StoragePolicies: nil,
		IsBackup:        true,
	},
}
var jbodDisks = []clickhouse.Disk{
	{
		Name:            "hdd2",
		Path:            "/hdd2",
		Type:            "local",
		FreeSpace:       1024,
		StoragePolicies: []string{"default", "jbod"},
		IsBackup:        false,
	},
	{
		Name:            "s3_disk2",
		Path:            "/var/lib/clickhouse/disks/s3_disk2",
		Type:            "s3",
		FreeSpace:       0,
		StoragePolicies: []string{"s3_only", "jbod"},
		IsBackup:        false,
	},
}

var remoteBackup = storage.Backup{
	BackupMetadata: metadata.BackupMetadata{
		BackupName: "Test",
		// doesn't matter which  disk path in backup, should use system.disks?
		Disks:                   map[string]string{"default": "/test", "hdd2": "/disk2", "s3": "/s3", "s3_disk2": "/s3_new"},
		DiskTypes:               map[string]string{"default": "local", "hdd2": "local", "s3": "s3", "s3_disk2": "s3"},
		ClickhouseBackupVersion: "unknown",
		CreationDate:            time.Now(),
		Tags:                    "",
		ClickHouseVersion:       "unknown",
		Databases:               nil,
		Tables: []metadata.TableTitle{
			{
				Database: "default",
				Table:    "test",
			},
		},
		Functions:      nil,
		DataFormat:     "tar",
		RequiredBackup: "",
	},
	UploadDate: time.Now(),
}

func TestResumeExistingBackupMissingStateFileReturnsError(t *testing.T) {
	backupName := "test_resume_crash"
	defaultDataPath := t.TempDir()
	backupDir := path.Join(defaultDataPath, "backup", backupName)
	assert.NoError(t, os.MkdirAll(backupDir, 0o750))

	backuper := &Backuper{DefaultDataPath: defaultDataPath}

	err := backuper.resumeExistingBackup(backupName, "download")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "download.state2")
	assert.Contains(t, err.Error(), "delete local "+backupName)
	// must keep wrapping ErrBackupIsAlreadyExists so RestoreFromRemote reuses the local backup (issue #625)
	assert.ErrorIs(t, err, ErrBackupIsAlreadyExists)

	assert.NoError(t, os.WriteFile(path.Join(backupDir, "download.state2"), []byte("state"), 0o640))
	assert.NoError(t, backuper.resumeExistingBackup(backupName, "download"))
}

func TestReBalanceTablesMetadataIfDiskNotExists_Files_NoErrors(t *testing.T) {
	remoteBackup.DataFormat = "tar"
	baseTable := metadata.TableMetadata{
		Files: map[string][]string{
			"default": {"default_part_1_1_0.tar", "default_part_2_2_0.tar"},
			"s3":      {"s3_part_5_5_0.tar", "s3_part_6_6_0.tar"},
		},
		Parts: map[string][]metadata.Part{
			"default": {{Name: "part_1_1_0"}, {Name: "part_2_2_0"}},
			"s3":      {{Name: "part_5_5_0"}, {Name: "part_6_6_0"}},
		},
		RebalancedFiles: nil,
		Database:        "default",
		Table:           "test",
		Query:           "CREATE TABLE default.test(id UInt64) ENGINE=MergeTree() ORDER BY id",
		Size:            nil,
		TotalBytes:      1000,
		Mutations:       nil,
		MetadataOnly:    false,
		LocalFile:       "/dev/null",
	}
	var tableMetadataAfterDownload ListOfTables
	addTable := baseTable
	tableMetadataAfterDownload = append(tableMetadataAfterDownload, &addTable)
	baseTable.Table = "test2"
	baseTable.Query = "CREATE TABLE default.test(id UInt64) ENGINE=MergeTree() ORDER BY id SETTINGS storage_policy='jbod'"
	baseTable.Files = map[string][]string{
		"default":  {"default_part_1_1_0.tar", "default_part_2_2_0.tar"},
		"hdd2":     {"hdd2_part_3_3_0.tar", "hdd2_part_4_4_0.tar"},
		"s3":       {"s3_part_5_5_0.tar", "s3_part_6_6_0.tar"},
		"s3_disk2": {"s3_disk2_part_7_7_0.tar", "s3_disk2_part_8_8_0.tar"},
	}
	baseTable.Parts = map[string][]metadata.Part{
		"default":  {{Name: "part_1_1_0"}, {Name: "part_2_2_0"}},
		"hdd2":     {{Name: "part_3_3_0"}, {Name: "part_4_4_0"}},
		"s3":       {{Name: "part_5_5_0"}, {Name: "part_6_6_0"}},
		"s3_disk2": {{Name: "part_7_7_0"}, {Name: "part_8_8_0"}},
	}

	addTable2 := baseTable
	tableMetadataAfterDownload = append(tableMetadataAfterDownload, &addTable2)
	assert.NoError(t, b.reBalanceTablesMetadataIfDiskNotExists(tableMetadataAfterDownload, baseDisks, remoteBackup))
	//rebalanced table
	meta := tableMetadataAfterDownload[1]
	assert.Equal(t, 4, len(meta.RebalancedFiles), "expect 4 rebalanced files in %s.%s", meta.Database, meta.Table)
	for i, d := range jbodDisks {
		for _, p := range meta.Parts[d.Name] {
			assert.Equal(t, baseDisks[i].Name, p.RebalancedDisk, "expect rebalanced part:%s", p.Name)
		}
	}

	//non-rebalanced table
	meta = tableMetadataAfterDownload[0]
	assert.Equal(t, 0, len(meta.RebalancedFiles), "0 files shall rebalanced")
	for _, d := range baseDisks {
		for _, p := range meta.Parts[d.Name] {
			assert.Equal(t, "", p.RebalancedDisk, "expect no rebalanced part: %s", p.Name)
		}
	}

}

func TestReBalanceTablesMetadataIfDiskNotExists_Parts_NoErrors(t *testing.T) {
	remoteBackup.DataFormat = "directory"
	baseTable := metadata.TableMetadata{
		Parts: map[string][]metadata.Part{
			"default": {{Name: "part_1_1_0"}, {Name: "part_2_2_0"}},
			"s3":      {{Name: "part_5_5_0"}, {Name: "part_6_6_0"}},
		},
		RebalancedFiles: nil,
		Database:        "default",
		Table:           "test",
		Query:           "CREATE TABLE default.test(id UInt64) ENGINE=MergeTree() ORDER BY id",
		Size:            nil,
		TotalBytes:      1000,
		Mutations:       nil,
		MetadataOnly:    false,
		LocalFile:       "/dev/null",
	}
	var tableMetadataAfterDownload ListOfTables
	tableMetadataAfterDownload = append(tableMetadataAfterDownload, &baseTable)
	baseTable.Table = "test2"
	baseTable.Query = "CREATE TABLE default.test(id UInt64) ENGINE=MergeTree() ORDER BY id SETTINGS storage_policy='jbod'"
	baseTable.Parts = map[string][]metadata.Part{
		"default":  {{Name: "part_1_1_0"}, {Name: "part_2_2_0"}},
		"hdd2":     {{Name: "part_3_3_0"}, {Name: "part_4_4_0"}},
		"s3":       {{Name: "part_5_5_0"}, {Name: "part_6_6_0"}},
		"s3_disk2": {{Name: "part_7_7_0"}, {Name: "part_8_8_0"}},
	}

	tableMetadataAfterDownload = append(tableMetadataAfterDownload, &baseTable)

	tableMetadataAfterDownloadRepacked := make(ListOfTables, len(tableMetadataAfterDownload))
	for i := range tableMetadataAfterDownload {
		tableMetadataAfterDownloadRepacked[i] = tableMetadataAfterDownload[i]
	}
	assert.NoError(t, b.reBalanceTablesMetadataIfDiskNotExists(tableMetadataAfterDownloadRepacked, baseDisks, remoteBackup))
	// no files re-balance
	for _, meta := range tableMetadataAfterDownload {
		assert.Equal(t, 0, len(meta.RebalancedFiles))
	}
	// re-balance parts
	meta := tableMetadataAfterDownload[1]
	for i, d := range jbodDisks {
		for _, p := range meta.Parts[d.Name] {
			assert.Equal(t, baseDisks[i].Name, p.RebalancedDisk, "expect rebalanced part")
		}
	}
	// non re-balance parts
	meta = tableMetadataAfterDownload[0]
	for _, d := range baseDisks {
		for _, p := range meta.Parts[d.Name] {
			assert.Equal(t, "", p.RebalancedDisk, "expect no rebalanced part")
		}
	}
}

// JBOD disks on the same filesystem report almost the same free space, the difference is statvfs noise
// from concurrent writes, parts shall be distributed across all of them instead of landing on one disk
func TestReBalanceTablesMetadataIfDiskNotExists_SameFilesystemDisks(t *testing.T) {
	fb := Backuper{
		DiskToPathMap: map[string]string{"default": "/var/lib/clickhouse"},
		cfg:           &config.Config{ClickHouse: config.ClickHouseConfig{ForceRebalance: true}},
	}
	const totalSpace = 100 * 1024 * 1024 * 1024
	sameFSDisks := []clickhouse.Disk{
		{Name: "hdd1", Path: "/hdd1_data", Type: "local", FreeSpace: 50*1024*1024*1024 + 10*1024*1024, TotalSpace: totalSpace, StoragePolicies: []string{"default"}},
		{Name: "hdd2", Path: "/hdd2_data", Type: "local", FreeSpace: 50 * 1024 * 1024 * 1024, TotalSpace: totalSpace, StoragePolicies: []string{"default"}},
	}
	table := metadata.TableMetadata{
		Parts: map[string][]metadata.Part{
			"default": {{Name: "202401_1_1_0"}, {Name: "202402_2_2_0"}, {Name: "202403_3_3_0"}, {Name: "202404_4_4_0"}},
		},
		Database:   "default",
		Table:      "test",
		Query:      "CREATE TABLE default.test(id UInt64) ENGINE=MergeTree() ORDER BY id",
		TotalBytes: 4 * 8192,
		LocalFile:  "/dev/null",
	}
	backup := storage.Backup{BackupMetadata: metadata.BackupMetadata{BackupName: "test", DataFormat: "directory", DiskTypes: map[string]string{"default": "local"}}}
	require.NoError(t, fb.reBalanceTablesMetadataIfDiskNotExists(ListOfTables{&table}, sameFSDisks, backup))
	partsByDisk := map[string]int{}
	for _, p := range table.Parts["default"] {
		partsByDisk[p.RebalancedDisk]++
	}
	assert.Equal(t, map[string]int{"hdd1": 2, "hdd2": 2}, partsByDisk)

	// disks with really different free space keep `least_used` behavior
	differentDisks := []clickhouse.Disk{
		{Name: "hdd1", Path: "/hdd1_data", Type: "local", FreeSpace: 80 * 1024 * 1024 * 1024, TotalSpace: totalSpace, StoragePolicies: []string{"default"}},
		{Name: "hdd2", Path: "/hdd2_data", Type: "local", FreeSpace: 20 * 1024 * 1024 * 1024, TotalSpace: totalSpace, StoragePolicies: []string{"default"}},
	}
	for j := range table.Parts["default"] {
		table.Parts["default"][j].RebalancedDisk = ""
	}
	require.NoError(t, fb.reBalanceTablesMetadataIfDiskNotExists(ListOfTables{&table}, differentDisks, backup))
	for _, p := range table.Parts["default"] {
		assert.Equal(t, "hdd1", p.RebalancedDisk)
	}
}

// parts of a removed encrypted disk are ciphertext, they can be re-balanced only to an encrypted disk,
// parts of a removed plain disk only to a plain disk, https://github.com/Altinity/clickhouse-backup/issues/1670
func TestReBalanceTablesMetadataIfDiskNotExists_EncryptedDisks(t *testing.T) {
	fb := Backuper{
		DiskToPathMap: map[string]string{"hdd1": "/hdd1_data", "hdd4_encrypted": "/hdd4_data"},
		cfg:           &config.Config{},
	}
	const totalSpace = 100 * 1024 * 1024 * 1024
	disks := []clickhouse.Disk{
		{Name: "hdd1", Path: "/hdd1_data", Type: "local", FreeSpace: 10 * 1024 * 1024 * 1024, TotalSpace: totalSpace, StoragePolicies: []string{"default"}},
		{Name: "hdd4_encrypted", Path: "/hdd4_data", Type: "local", IsEncrypted: 1, FreeSpace: 90 * 1024 * 1024 * 1024, TotalSpace: totalSpace, StoragePolicies: []string{"default"}},
	}
	table := metadata.TableMetadata{
		Parts: map[string][]metadata.Part{
			"hdd2":           {{Name: "202401_1_1_0"}, {Name: "202402_2_2_0"}},
			"hdd3_encrypted": {{Name: "202403_3_3_0"}, {Name: "202404_4_4_0"}},
		},
		Database:   "default",
		Table:      "test",
		Query:      "CREATE TABLE default.test(id UInt64) ENGINE=MergeTree() ORDER BY id",
		TotalBytes: 4 * 8192,
		LocalFile:  "/dev/null",
	}
	backup := storage.Backup{BackupMetadata: metadata.BackupMetadata{
		BackupName:    "test",
		DataFormat:    "directory",
		DiskTypes:     map[string]string{"hdd2": "local", "hdd3_encrypted": "local"},
		DiskEncrypted: map[string]bool{"hdd3_encrypted": true},
	}}
	require.NoError(t, fb.reBalanceTablesMetadataIfDiskNotExists(ListOfTables{&table}, disks, backup))
	for _, p := range table.Parts["hdd2"] {
		assert.Equal(t, "hdd1", p.RebalancedDisk, p.Name)
	}
	for _, p := range table.Parts["hdd3_encrypted"] {
		assert.Equal(t, "hdd4_encrypted", p.RebalancedDisk, p.Name)
	}

	// no encrypted disk on the destination server, parts of an encrypted disk can't be placed anywhere
	for d := range table.Parts {
		for j := range table.Parts[d] {
			table.Parts[d][j].RebalancedDisk = ""
		}
	}
	err := fb.reBalanceTablesMetadataIfDiskNotExists(ListOfTables{&table}, disks[:1], backup)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "diskType: local (encrypted) not found in system.disks")
}

func TestReBalanceTablesMetadataIfDiskNotExists_CheckErrors(t *testing.T) {
	invalidRemoteBackup := remoteBackup
	invalidRemoteBackup.DataFormat = DirectoryFormat
	invalidTable := metadata.TableMetadata{
		Parts: map[string][]metadata.Part{
			"default": {{Name: "part_1_1_0"}, {Name: "part_2_2_0"}},
			"hdd2":    {{Name: "part_3_3_0"}, {Name: "part_4_4_0"}},
		},
		RebalancedFiles: nil,
		Database:        "default",
		Table:           "test",
		Query:           "CREATE TABLE default.test(id UInt64) ENGINE=MergeTree() ORDER BY id",
		Size:            nil,
		TotalBytes:      1000,
		Mutations:       nil,
		MetadataOnly:    false,
		LocalFile:       "/dev/null",
	}
	tableMetadataAfterDownload := ListOfTables{&invalidTable}
	// hdd2 not exists diskType
	delete(invalidRemoteBackup.DiskTypes, "hdd2")
	tableMetadataAfterDownloadRepacked := make(ListOfTables, len(tableMetadataAfterDownload))
	for i := range tableMetadataAfterDownload {
		tableMetadataAfterDownloadRepacked[i] = tableMetadataAfterDownload[i]
	}
	err := b.reBalanceTablesMetadataIfDiskNotExists(tableMetadataAfterDownloadRepacked, baseDisks, invalidRemoteBackup)
	require.Error(t, err)
	assert.Contains(t, err.Error(),
		"disk: hdd2 not found in disk_types section map[string]string{\"default\":\"local\", \"s3\":\"s3\", \"s3_disk2\":\"s3\"} in Test/metadata.json",
	)

	// invalid disk_type
	invalidRemoteBackup.DiskTypes["hdd2"] = "unknown"
	tableMetadataAfterDownloadRepacked = make(ListOfTables, len(tableMetadataAfterDownload))
	for i := range tableMetadataAfterDownload {
		tableMetadataAfterDownloadRepacked[i] = tableMetadataAfterDownload[i]
	}
	err = b.reBalanceTablesMetadataIfDiskNotExists(tableMetadataAfterDownloadRepacked, baseDisks, invalidRemoteBackup)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "disk: hdd2, diskType: unknown not found in system.disks")

	// invalid storage_policy
	invalidRemoteBackup.DiskTypes["hdd2"] = "local"
	invalidTable.Parts = map[string][]metadata.Part{
		"default":  {{Name: "part_1_1_0"}, {Name: "part_2_2_0"}},
		"hdd2":     {{Name: "part_3_3_0"}, {Name: "part_4_4_0"}},
		"s3":       {{Name: "part_5_5_0"}, {Name: "part_6_6_0"}},
		"s3_disk2": {{Name: "part_7_7_0"}, {Name: "part_8_8_0"}},
	}

	invalidTable.Table = "test3"
	invalidTable.Query = "CREATE TABLE default.test3(id UInt64) ENGINE=MergeTree() ORDER BY id SETTINGS storage_policy='invalid'"
	tableMetadataAfterDownloadRepacked = ListOfTables{&invalidTable}
	err = b.reBalanceTablesMetadataIfDiskNotExists(tableMetadataAfterDownloadRepacked, baseDisks, invalidRemoteBackup)
	require.Error(t, err)
	matched, matchErr := regexp.MatchString(`storagePolicy: invalid with diskType: \w+ not found in system.disks`, err.Error())
	assert.NoError(t, matchErr)
	assert.True(t, matched)

	// no free space
	invalidDisks := baseDisks
	invalidDisks[0].FreeSpace = 0
	invalidTable.Table = "test4"
	invalidTable.Query = "CREATE TABLE default.test(id UInt64) ENGINE=MergeTree() ORDER BY id SETTINGS storage_policy='default'"
	invalidTable.Parts = map[string][]metadata.Part{
		"default": {{Name: "part_1_1_0"}, {Name: "part_2_2_0"}},
		"hdd2":    {{Name: "part_3_3_0"}, {Name: "part_4_4_0"}},
	}
	tableMetadataAfterDownloadRepacked = ListOfTables{&invalidTable}
	err = b.reBalanceTablesMetadataIfDiskNotExists(tableMetadataAfterDownloadRepacked, invalidDisks, invalidRemoteBackup)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "250B free space, not found in system.disks with `local` type")

}

// https://github.com/Altinity/clickhouse-backup/issues/1268
func TestCheckFreeSpaceForDownload(t *testing.T) {
	ctx := context.Background()
	backuper := &Backuper{cfg: &config.Config{}}
	freeSpaceRemoteBackup := storage.Backup{BackupMetadata: metadata.BackupMetadata{BackupName: "test_free_space"}}
	disks := []clickhouse.Disk{
		{Name: "default", Path: "/var/lib/clickhouse", Type: "local", FreeSpace: 1000},
	}
	tables := ListOfTables{
		{
			Database: "default",
			Table:    "test",
			Parts:    map[string][]metadata.Part{"default": {{Name: "all_1_1_0", Size: 600}, {Name: "all_2_2_0", Size: 500}}},
		},
	}
	// not enough free space
	err := backuper.checkFreeSpaceForDownload(ctx, freeSpaceRemoteBackup, tables, disks, false, false)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "requires 1.07KiB free space to download")
	// resume downgrades error to warning
	require.NoError(t, backuper.checkFreeSpaceForDownload(ctx, freeSpaceRemoteBackup, tables, disks, false, true))
	// enough free space
	disks[0].FreeSpace = 2048
	require.NoError(t, backuper.checkFreeSpaceForDownload(ctx, freeSpaceRemoteBackup, tables, disks, false, false))
	// required part with unresolvable size (empty RequiredBackup) produces warning only
	disks[0].FreeSpace = 1000
	tables[0].Parts["default"][0].Required = true
	require.NoError(t, backuper.checkFreeSpaceForDownload(ctx, freeSpaceRemoteBackup, tables, disks, false, false))
	// required part which already exists in the local required backup will be hardlinked and not counted
	requiredDiskPath := t.TempDir()
	require.NoError(t, os.MkdirAll(path.Join(requiredDiskPath, "backup", "test_free_space_full", "shadow", "default", "test", "default", "all_1_1_0"), 0o750))
	backuper.DiskToPathMap = map[string]string{"default": requiredDiskPath}
	freeSpaceRemoteBackup.RequiredBackup = "test_free_space_full"
	require.NoError(t, backuper.checkFreeSpaceForDownload(ctx, freeSpaceRemoteBackup, tables, disks, false, false))
	freeSpaceRemoteBackup.RequiredBackup = ""
	backuper.DiskToPathMap = nil
	tables[0].Parts["default"][0].Required = false
	// parts without size (backup created by older version) produce warning only
	tables[0].Parts["default"][0].Size = 0
	tables[0].Parts["default"][1].Size = 0
	require.NoError(t, backuper.checkFreeSpaceForDownload(ctx, freeSpaceRemoteBackup, tables, disks, false, false))
}

// https://github.com/Altinity/clickhouse-backup/issues/1268
func TestCheckFreeSpaceForDownloadHardlinkExistsFiles(t *testing.T) {
	ctx := context.Background()
	diskPath := t.TempDir()
	partPath := path.Join(diskPath, "data", "default", "test", "all_1_1_0")
	require.NoError(t, os.MkdirAll(partPath, 0o750))
	require.NoError(t, os.WriteFile(path.Join(partPath, "checksums.txt"), []byte("checksums"), 0o640))
	checksum, err := common.CalculateChecksum(partPath, "checksums.txt")
	require.NoError(t, err)

	backuper := &Backuper{cfg: &config.Config{}}
	freeSpaceRemoteBackup := storage.Backup{BackupMetadata: metadata.BackupMetadata{BackupName: "test_free_space_hardlink"}}
	disks := []clickhouse.Disk{{Name: "default", Path: diskPath, Type: "local", FreeSpace: 1000}}
	tables := ListOfTables{
		{
			Database:  "default",
			Table:     "test",
			Parts:     map[string][]metadata.Part{"default": {{Name: "all_1_1_0", Size: 4096}}},
			Checksums: map[string]uint64{"all_1_1_0": checksum},
		},
	}
	// without hardlinks part size exceeds free space
	require.Error(t, backuper.checkFreeSpaceForDownload(ctx, freeSpaceRemoteBackup, tables, disks, false, false))
	// with hardlinks the part matches local one by checksum and requires no space
	require.NoError(t, backuper.checkFreeSpaceForDownload(ctx, freeSpaceRemoteBackup, tables, disks, true, false))
	// checksum mismatch means the part will be downloaded and counted again
	tables[0].Checksums["all_1_1_0"] = checksum + 1
	require.Error(t, backuper.checkFreeSpaceForDownload(ctx, freeSpaceRemoteBackup, tables, disks, true, false))
}

// https://github.com/Altinity/clickhouse-backup/issues/1458
func TestCheckDiskLimitForDownload(t *testing.T) {
	ctx := context.Background()
	backuper := &Backuper{cfg: &config.Config{}}
	remoteBackup := storage.Backup{BackupMetadata: metadata.BackupMetadata{BackupName: "test_disk_limit", DiskTypes: map[string]string{"default": "local", "hdd1": "local", "s3": "s3"}}}
	// default is 50% used, hdd1 is 10% used
	disks := []clickhouse.Disk{
		{Name: "default", Path: "/var/lib/clickhouse", Type: "local", FreeSpace: 500, TotalSpace: 1000},
		{Name: "hdd1", Path: "/mnt/hdd1", Type: "local", FreeSpace: 900, TotalSpace: 1000},
		{Name: "s3", Path: "/var/lib/clickhouse/disks/s3", Type: "s3", FreeSpace: 1 << 60, TotalSpace: 1 << 60},
	}
	tables := ListOfTables{
		{
			Database: "default",
			Table:    "test",
			Parts: map[string][]metadata.Part{
				"default": {{Name: "all_1_1_0", Size: 300}},
				// hdd2 doesn't exist locally, its parts land on the least used local disk (hdd1)
				"hdd2": {{Name: "all_2_2_0", Size: 100}},
				"s3":   {{Name: "all_3_3_0", Size: 10000}},
			},
		},
	}
	estimate := backuper.computeDownloadSizeEstimate(ctx, remoteBackup, tables, disks, false)
	assert.Equal(t, map[string]uint64{"default": 300, "hdd1": 100}, estimate.LocalSizeByDisk)
	assert.Equal(t, uint64(10000), estimate.ObjectDiskSize)

	// disabled by default
	require.NoError(t, backuper.checkFreeSpaceForDownload(ctx, remoteBackup, tables, disks, false, false))
	// default would become 80% > 75%
	backuper.DiskLimit = 75
	err := backuper.checkFreeSpaceForDownload(ctx, remoteBackup, tables, disks, false, false)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "would fill disk default to 80.0% which exceeds --disk-limit=75%")
	// resume downgrades error to warning
	require.NoError(t, backuper.checkFreeSpaceForDownload(ctx, remoteBackup, tables, disks, false, true))
	// 80% is exactly the limit, allowed
	backuper.DiskLimit = 80
	require.NoError(t, backuper.checkFreeSpaceForDownload(ctx, remoteBackup, tables, disks, false, false))
	// default becomes 8% used, hdd1 stays the least used local disk and would become 20% > 15%
	disks[0].TotalSpace = 10000
	disks[0].FreeSpace = 9500
	disks[1].TotalSpace = 100000
	disks[1].FreeSpace = 90000
	tables[0].Parts["hdd2"][0].Size = 10000
	backuper.DiskLimit = 15
	err = backuper.checkFreeSpaceForDownload(ctx, remoteBackup, tables, disks, false, false)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "would fill disk hdd1 to 20.0%")
	// disk without total_space (old clickhouse) is skipped with a warning
	disks[0].TotalSpace = 0
	disks[1].TotalSpace = 0
	require.NoError(t, backuper.checkFreeSpaceForDownload(ctx, remoteBackup, tables, disks, false, false))
}

// a leftover part directory in the destination backup can hold hardlinks to a required backup which was
// cleaned and downloaded again since, so the files carry the old inode and os.Link returns EEXIST
func TestMakePartHardlinksReplacesStaleLeftover(t *testing.T) {
	backuper := &Backuper{}
	root := t.TempDir()
	exists := path.Join(root, "full", "shadow", "db", "t", "default", "1_1_1_0")
	newPath := path.Join(root, "inc1", "shadow", "db", "t", "default", "1_1_1_0")
	require.NoError(t, os.MkdirAll(exists, 0o750))
	require.NoError(t, os.MkdirAll(path.Join(exists, "nested"), 0o750))
	require.NoError(t, os.WriteFile(path.Join(exists, "checksums.txt"), []byte("fresh"), 0o640))
	require.NoError(t, os.WriteFile(path.Join(exists, "nested", "data.bin"), []byte("fresh-nested"), 0o640))

	// leftover of an earlier download: same names, different inodes
	require.NoError(t, os.MkdirAll(path.Join(newPath, "nested"), 0o750))
	require.NoError(t, os.WriteFile(path.Join(newPath, "checksums.txt"), []byte("stale"), 0o640))
	require.NoError(t, os.WriteFile(path.Join(newPath, "nested", "data.bin"), []byte("stale-nested"), 0o640))

	require.NoError(t, backuper.makePartHardlinks(exists, newPath))

	for relPath, expectedContent := range map[string]string{"checksums.txt": "fresh", path.Join("nested", "data.bin"): "fresh-nested"} {
		existsInfo, err := os.Stat(path.Join(exists, relPath))
		require.NoError(t, err)
		newInfo, err := os.Stat(path.Join(newPath, relPath))
		require.NoError(t, err)
		assert.True(t, os.SameFile(existsInfo, newInfo), "%s must be a hardlink of the required backup copy", relPath)
		content, err := os.ReadFile(path.Join(newPath, relPath))
		require.NoError(t, err)
		assert.Equal(t, expectedContent, string(content), "the freshly downloaded copy of %s must win", relPath)
	}
	// no temporary name is left behind
	leftovers, err := os.ReadDir(newPath)
	require.NoError(t, err)
	for _, leftover := range leftovers {
		assert.NotContains(t, leftover.Name(), ".tmp_relink")
	}

	// an already correct hardlink stays untouched and is not an error
	require.NoError(t, backuper.makePartHardlinks(exists, newPath))
}

// a destination entry which can't be replaced must fail the download instead of being silently kept
func TestMakePartHardlinksReplaceFails(t *testing.T) {
	backuper := &Backuper{}
	root := t.TempDir()
	exists := path.Join(root, "full", "1_1_1_0")
	newPath := path.Join(root, "inc1", "1_1_1_0")
	require.NoError(t, os.MkdirAll(exists, 0o750))
	require.NoError(t, os.WriteFile(path.Join(exists, "checksums.txt"), []byte("fresh"), 0o640))
	// a directory where a file is expected: os.Link fails with EEXIST and the rename can't replace it
	require.NoError(t, os.MkdirAll(path.Join(newPath, "checksums.txt", "blocker"), 0o750))

	err := backuper.makePartHardlinks(exists, newPath)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "replace stale hardlink")
}

// a concurrent download of the same required part by another process replaces the files of the shared required
// backup directory by rename, os.Link of the inode Walk looked up returns ENOENT although the path exists
func TestMakePartHardlinksSourceReplacedConcurrently(t *testing.T) {
	backuper := &Backuper{}
	root := t.TempDir()
	exists := path.Join(root, "full", "1_1_1_0")
	require.NoError(t, os.MkdirAll(exists, 0o750))
	fileNames := []string{"checksums.txt", "columns.txt", "count.txt", "data.bin", "data.mrk3", "primary.idx"}
	for _, name := range fileNames {
		require.NoError(t, os.WriteFile(path.Join(exists, name), []byte(name), 0o640))
	}
	stop := make(chan struct{})
	replacerDone := make(chan error, 1)
	go func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				replacerDone <- nil
				return
			default:
			}
			name := fileNames[i%len(fileNames)]
			tmp := path.Join(root, "full", name+".tmp")
			if err := os.WriteFile(tmp, []byte(name), 0o640); err != nil {
				replacerDone <- err
				return
			}
			if err := os.Rename(tmp, path.Join(exists, name)); err != nil {
				replacerDone <- err
				return
			}
		}
	}()
	var linkErr error
	for i := 0; i < 2000 && linkErr == nil; i++ {
		linkErr = backuper.makePartHardlinks(exists, path.Join(root, fmt.Sprintf("inc%d", i), "1_1_1_0"))
	}
	close(stop)
	require.NoError(t, <-replacerDone)
	require.NoError(t, linkErr)
}

func TestSkipMissingPartNoSuchUpload(t *testing.T) {
	for _, allowMissing := range []bool{false, true} {
		for _, code := range []string{"NoSuchKey", "NoSuchUpload"} {
			t.Run(fmt.Sprintf("%s/allow_missing=%t", code, allowMissing), func(t *testing.T) {
				b := NewBackuper(&config.Config{General: config.GeneralConfig{AllowMissingFilesOnDownload: allowMissing}})
				missing := &missingParts{}
				table := metadata.TableMetadata{Parts: map[string][]metadata.Part{"default": {{Name: "part"}}}}
				err := &smithy.GenericAPIError{Code: code, Message: "The specified resource does not exist"}
				wantSkipped := allowMissing && code == "NoSuchKey"
				assert.Equal(t, wantSkipped, b.skipMissingPart(err, missing, table, "default", "part", "shadow/part"))
				assert.Equal(t, wantSkipped, missing.apply(&table))
			})
		}
	}
}

// https://github.com/Altinity/clickhouse-backup/issues/1663
func TestIsCrossDiskDownloadIncompatible(t *testing.T) {
	b := &Backuper{}
	disks := []clickhouse.Disk{{Name: "default", Type: "local"}, {Name: "hdd1", Type: "local"}, {Name: "disk_s3", Type: "s3"}, {Name: "disk_s3_2", Type: "s3"}, {Name: "hdd3_encrypted", Type: "local", IsEncrypted: 1}}
	requiredBackup := &metadata.BackupMetadata{
		DiskTypes:     map[string]string{"removed_local": "local", "removed_s3": "s3", "removed_encrypted": "local"},
		DiskEncrypted: map[string]bool{"removed_encrypted": true},
	}
	for _, tc := range []struct {
		requiredDisk, disk string
		incompatible       bool
	}{
		{"hdd1", "default", false},
		{"disk_s3", "default", true},
		{"default", "disk_s3", true},
		{"hdd3_encrypted", "default", true},
		{"disk_s3", "disk_s3_2", false},
		{"removed_local", "default", false},
		{"removed_s3", "default", true},
		{"removed_encrypted", "default", true},
		{"removed_encrypted", "hdd3_encrypted", false},
		{"removed_unknown_type", "default", false},
	} {
		require.Equal(t, tc.incompatible, b.isCrossDiskDownloadIncompatible(disks, requiredBackup, tc.requiredDisk, tc.disk), "%s -> %s", tc.requiredDisk, tc.disk)
	}
}
