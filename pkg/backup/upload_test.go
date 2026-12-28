package backup

import (
	"context"
	"fmt"
	"os"
	"path"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/Altinity/clickhouse-backup/v2/pkg/clickhouse"
	"github.com/Altinity/clickhouse-backup/v2/pkg/common"
	"github.com/Altinity/clickhouse-backup/v2/pkg/config"
	"github.com/Altinity/clickhouse-backup/v2/pkg/metadata"
	"github.com/Altinity/clickhouse-backup/v2/pkg/storage"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// makePartDir creates <basePath>/<partName>/ with the given file names, projection files go to <proj>.proj/ sub-directory
func makePartDir(t *testing.T, basePath, partName string, files ...string) {
	for _, f := range files {
		fullPath := path.Join(basePath, partName, f)
		require.NoError(t, os.MkdirAll(path.Dir(fullPath), 0o755))
		require.NoError(t, os.WriteFile(fullPath, []byte("x"), 0o644))
	}
}

// https://github.com/Altinity/clickhouse-backup/issues/1550
func TestSplitFilesByNameReturnsOnlyPrefixes(t *testing.T) {
	b := &Backuper{cfg: &config.Config{General: config.GeneralConfig{UploadByPart: true}}}
	parts := []metadata.Part{
		{Name: "20260101_1_1_0"},
		{Name: "20260102_2_2_0", Required: true},
		{Name: "20260103_3_3_0"},
	}
	split, err := b.splitPartFiles(t.TempDir(), parts, "db", "table", nil)
	require.NoError(t, err)
	require.Equal(t, []metadata.SplitPartFiles{{Prefix: "20260101_1_1_0"}, {Prefix: "20260103_3_3_0"}}, split)
}

func TestWalkPartFiles(t *testing.T) {
	basePath := t.TempDir()
	makePartDir(t, basePath, "20260101_1_1_0", "checksums.txt", "col1.bin", "col1.cmrk2", "p1.proj/col1.bin", "p1.proj/checksums.txt")
	makePartDir(t, basePath, "20260102_2_2_0", "checksums.txt", "col1.bin")
	b := &Backuper{}

	files, err := b.walkPartFiles(basePath, "20260101_1_1_0", "db", "table", nil)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{
		"/20260101_1_1_0/checksums.txt", "/20260101_1_1_0/col1.bin", "/20260101_1_1_0/col1.cmrk2",
		"/20260101_1_1_0/p1.proj/col1.bin", "/20260101_1_1_0/p1.proj/checksums.txt",
	}, files, "only files of the requested part, relative to basePath")

	files, err = b.walkPartFiles(basePath, "20260101_1_1_0", "db", "table", []string{"db.table:p1"})
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"/20260101_1_1_0/checksums.txt", "/20260101_1_1_0/col1.bin", "/20260101_1_1_0/col1.cmrk2"}, files, "skipProjections still applied")
}

// a part directory removed after create (for example by backups_to_keep_local of a concurrent create) must fail upload,
// previously the Walk error was only logged and an empty archive was uploaded
func TestWalkPartFilesMissingPartReturnsError(t *testing.T) {
	basePath := t.TempDir()
	b := &Backuper{}
	files, err := b.walkPartFiles(basePath, "not_exists", "db", "table", nil)
	require.Error(t, err)
	require.True(t, os.IsNotExist(errors.Cause(err)), "unexpected error: %v", err)
	require.Contains(t, err.Error(), path.Join(basePath, "not_exists"))
	require.Empty(t, files)
}

func TestSplitFilesBySizeMissingPartReturnsError(t *testing.T) {
	basePath := t.TempDir()
	makePartDir(t, basePath, "20260101_1_1_0", "checksums.txt", "col1.bin")
	b := &Backuper{cfg: &config.Config{General: config.GeneralConfig{UploadByPart: false, MaxFileSize: 1024 * 1024}}}
	parts := []metadata.Part{{Name: "20260101_1_1_0"}, {Name: "20260102_2_2_0"}}
	split, err := b.splitPartFiles(basePath, parts, "db", "table", nil)
	require.Error(t, err)
	require.True(t, os.IsNotExist(errors.Cause(err)), "unexpected error: %v", err)
	require.Contains(t, err.Error(), path.Join(basePath, "20260102_2_2_0"))
	require.Nil(t, split)
}

// whole-table list (old behavior) vs one part at a time (new behavior), reported via -v
func TestWalkPartFilesMemory(t *testing.T) {
	basePath := path.Join(t.TempDir(), "backup", "shadow", "db", "table", "default")
	const partsCount, filesPerPart = 50, 400
	parts := make([]metadata.Part, partsCount)
	for i := range parts {
		parts[i].Name = fmt.Sprintf("20260101_%d_%d_0", i, i)
		names := make([]string, filesPerPart)
		for j := range names {
			names[j] = fmt.Sprintf("column_name_%d.bin", j)
		}
		makePartDir(t, basePath, parts[i].Name, names...)
	}
	b := &Backuper{}
	heapInuse := func() uint64 {
		runtime.GC()
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		return ms.HeapInuse
	}
	base := heapInuse()
	whole := make([][]string, 0, partsCount)
	for _, p := range parts {
		files, err := b.walkPartFiles(basePath, p.Name, "db", "table", nil)
		require.NoError(t, err)
		whole = append(whole, files)
	}
	wholeTable := heapInuse() - base
	require.Len(t, whole, partsCount)
	whole = nil
	base = heapInuse()
	var maxOnePart uint64
	for _, p := range parts {
		files, err := b.walkPartFiles(basePath, p.Name, "db", "table", nil)
		require.NoError(t, err)
		if inuse := heapInuse() - base; inuse > maxOnePart {
			maxOnePart = inuse
		}
		require.Len(t, files, filesPerPart)
	}
	t.Logf("%d parts x %d files: whole table list = %d KiB, one part at a time = %d KiB", partsCount, filesPerPart, wholeTable/1024, maxOnePart/1024)
	require.Less(t, maxOnePart*10, wholeTable)
}

// https://github.com/Altinity/clickhouse-backup/issues/1535
func TestWatchBackupUploaded(t *testing.T) {
	assert.True(t, watchBackupUploaded(nil))
	assert.False(t, watchBackupUploaded(errors.New("upload failed")))

	for _, msg := range []string{"can't remove old backups on remote storage", "can't remove old local backups", "can't explicitly delete local source backup"} {
		postErr := &postUploadError{err: errors.Wrap(errors.New("delete failed"), msg)}
		assert.Equal(t, msg+": delete failed", postErr.Error())
		assert.True(t, watchBackupUploaded(postErr))
		// callers of Upload may wrap the error further
		assert.True(t, watchBackupUploaded(errors.WithStack(postErr)))
		assert.True(t, watchBackupUploaded(errors.Wrap(postErr, "create_remote")))
	}
	assert.False(t, watchBackupUploaded(errors.Wrap(errors.New("upload failed"), "create_remote")))
}

// https://github.com/Altinity/clickhouse-backup/issues/1535
func TestNewPostUploadError(t *testing.T) {
	assert.NoError(t, newPostUploadError(nil, nil, nil))

	localErr := errors.New("can't remove old local backups: busy")
	err := newPostUploadError(nil, localErr, nil)
	assert.True(t, watchBackupUploaded(err))
	assert.Equal(t, localErr.Error(), err.Error())
	assert.ErrorIs(t, err, localErr)

	// every failed step is reported
	remoteErr := errors.New("can't remove old backups on remote storage: list failed")
	deleteSourceErr := errors.New("can't explicitly delete local source backup: busy")
	err = newPostUploadError(remoteErr, localErr, deleteSourceErr)
	assert.True(t, watchBackupUploaded(errors.Wrap(err, "create_remote")))
	for _, stepErr := range []error{remoteErr, localErr, deleteSourceErr} {
		assert.ErrorIs(t, err, stepErr)
		assert.Contains(t, err.Error(), stepErr.Error())
	}
}

// https://github.com/Altinity/clickhouse-backup/issues/1663
func TestMarkDuplicatedPartsMovedBetweenDisks(t *testing.T) {
	b := &Backuper{}
	backup := &metadata.BackupMetadata{RequiredBackup: "full"}
	disks := []clickhouse.Disk{{Name: "default", Type: "local"}, {Name: "hdd1", Type: "local"}, {Name: "disk_s3", Type: "s3"}, {Name: "hdd3_encrypted", Type: "local", IsEncrypted: 1}}
	existsTable := &metadata.TableMetadata{
		Parts:          map[string][]metadata.Part{"default": {{Name: "0_1_1_0"}, {Name: "1_2_2_0"}, {Name: "2_3_3_0"}, {Name: "3_4_4_0"}, {Name: "4_5_5_0"}}},
		HashOfAllFiles: map[string]string{"0_1_1_0": "h0", "1_2_2_0": "h1", "2_3_3_0": "h2", "3_4_4_0": "h3", "4_5_5_0": "h4"},
	}
	newTable := &metadata.TableMetadata{
		Parts: map[string][]metadata.Part{
			"default":        {{Name: "0_1_1_0"}},
			"hdd1":           {{Name: "1_2_2_0"}, {Name: "4_5_5_0"}},
			"disk_s3":        {{Name: "2_3_3_0"}},
			"hdd3_encrypted": {{Name: "3_4_4_0"}},
		},
		HashOfAllFiles: map[string]string{"0_1_1_0": "h0", "1_2_2_0": "h1", "2_3_3_0": "h2", "3_4_4_0": "h3", "4_5_5_0": "changed"},
	}
	b.markDuplicatedParts(backup, existsTable, newTable, disks, false)
	required := map[string]bool{}
	for _, parts := range newTable.Parts {
		for _, p := range parts {
			required[p.Name] = p.Required
		}
	}
	require.Equal(t, map[string]bool{
		"0_1_1_0": true,  // same disk
		"1_2_2_0": true,  // local -> local
		"2_3_3_0": false, // local -> s3
		"3_4_4_0": false, // local -> encrypted
		"4_5_5_0": false, // local -> local, content changed
	}, required)
}

type postUploadStatFile struct {
	name string
	size int64
}

func (f postUploadStatFile) Size() int64             { return f.size }
func (f postUploadStatFile) Name() string            { return f.name }
func (f postUploadStatFile) LastModified() time.Time { return time.Unix(1, 0) }

type postUploadStatMock struct {
	storage.RemoteStorage
	attempts int
	errors   []error
}

func (m *postUploadStatMock) StatFile(_ context.Context, key string) (storage.RemoteFile, error) {
	m.attempts++
	if m.attempts <= len(m.errors) {
		return nil, m.errors[m.attempts-1]
	}
	return postUploadStatFile{name: key, size: 42}, nil
}

func newPostUploadStatBackuper(remote storage.RemoteStorage) *Backuper {
	b := NewBackuper(&config.Config{
		General: config.GeneralConfig{RemoteStorage: "s3", RetriesOnFailure: 2, RetriesDuration: time.Millisecond},
		S3:      config.S3Config{CompressionFormat: "tar"},
	})
	b.dst = &storage.BackupDestination{RemoteStorage: remote}
	return b
}

func TestStatUploadedFile(t *testing.T) {
	missing := storage.NewErrNotFound("backup.tar")
	transient := errors.New("connection reset by peer")
	for _, tc := range []struct {
		name     string
		errors   []error
		wantErr  error
		attempts int
	}{
		{"visible after retry", []error{missing}, nil, 2},
		{"not found then transient then visible", []error{missing, transient}, nil, 3},
		{"budget exhausted", []error{missing, missing, missing}, missing, 3},
		{"canceled", []error{context.Canceled}, context.Canceled, 1},
		{"deadline exceeded", []error{context.DeadlineExceeded}, context.DeadlineExceeded, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			remote := &postUploadStatMock{errors: tc.errors}
			b := newPostUploadStatBackuper(remote)
			file, err := b.statUploadedFile(context.Background(), "backup.tar")
			require.Equal(t, tc.attempts, remote.attempts)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.EqualValues(t, 42, file.Size())
		})
	}
}

// a delayed stat must not upload the archive again, see https://github.com/Altinity/clickhouse-backup/issues/1679
func TestUploadBackupRelatedDirStatDoesNotReupload(t *testing.T) {
	missing := storage.NewErrNotFound("access.tar")
	for _, tc := range []struct {
		name     string
		errors   []error
		wantErr  bool
		attempts int
	}{
		{"visible after retry", []error{missing}, false, 2},
		{"budget exhausted", []error{missing, missing, missing}, true, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			localDir := t.TempDir()
			require.NoError(t, os.WriteFile(path.Join(localDir, "users.sql"), []byte("CREATE USER test"), 0o644))
			uploads := 0
			origUpload := uploadCompressedStream
			t.Cleanup(func() { uploadCompressedStream = origUpload })
			uploadCompressedStream = func(*storage.BackupDestination, context.Context, string, []string, string, uint64) error {
				uploads++
				return nil
			}
			remote := &postUploadStatMock{errors: tc.errors}
			b := newPostUploadStatBackuper(remote)
			size, err := b.uploadBackupRelatedDir(context.Background(), localDir, path.Join(localDir, "*"), "backup/access.tar")
			require.Equal(t, 1, uploads)
			require.Equal(t, tc.attempts, remote.attempts)
			if tc.wantErr {
				require.ErrorIs(t, err, missing)
				return
			}
			require.NoError(t, err)
			require.EqualValues(t, 42, size)
		})
	}
}

// diff backup created by v2.6.x and earlier has only checksums, v2.7.0+ writes only hash_of_all_files for ClickHouse 19.11+,
// the checksums of the new parts must be calculated from the local backup instead of re-uploading every part
func TestMarkDuplicatedPartsDiffWithChecksumsOnly(t *testing.T) {
	diskPath := t.TempDir()
	b := &Backuper{DiskToPathMap: map[string]string{"default": diskPath}}
	backup := &metadata.BackupMetadata{BackupName: "increment", RequiredBackup: "full_v2_6"}
	disks := []clickhouse.Disk{{Name: "default", Type: "local"}}
	partsChecksums := map[string]uint64{}
	for _, name := range []string{"all_1_1_0", "all_2_2_0"} {
		partPath := path.Join(diskPath, "backup", "increment", "shadow", "db", "table", "default", name)
		require.NoError(t, os.MkdirAll(partPath, 0750))
		require.NoError(t, os.WriteFile(path.Join(partPath, "checksums.txt"), []byte("checksums of "+name), 0640))
		c, err := common.CalculateChecksum(partPath, "checksums.txt")
		require.NoError(t, err)
		partsChecksums[name] = c
	}
	existsTable := &metadata.TableMetadata{
		Database:  "db",
		Table:     "table",
		Parts:     map[string][]metadata.Part{"default": {{Name: "all_1_1_0"}, {Name: "all_2_2_0"}, {Name: "all_3_3_0"}}},
		Checksums: map[string]uint64{"all_1_1_0": partsChecksums["all_1_1_0"], "all_2_2_0": partsChecksums["all_2_2_0"] + 1, "all_3_3_0": 3},
	}
	newTable := &metadata.TableMetadata{
		Database:       "db",
		Table:          "table",
		Parts:          map[string][]metadata.Part{"default": {{Name: "all_1_1_0"}, {Name: "all_2_2_0"}, {Name: "all_3_3_0"}}},
		HashOfAllFiles: map[string]string{"all_1_1_0": "h1", "all_2_2_0": "h2", "all_3_3_0": "h3"},
	}
	b.markDuplicatedParts(backup, existsTable, newTable, disks, false)
	required := map[string]bool{}
	for _, p := range newTable.Parts["default"] {
		required[p.Name] = p.Required
	}
	require.Equal(t, map[string]bool{
		"all_1_1_0": true,  // same checksums
		"all_2_2_0": false, // content changed
		"all_3_3_0": false, // checksums.txt absent in the local backup
	}, required)
}

// topLevelRemoteMock lists only backup folders, like Walk("/", false) on a real remote storage
type topLevelRemoteMock struct{ *rebaseRemoteMock }

func (m topLevelRemoteMock) Walk(ctx context.Context, _ string, _ bool, fn func(context.Context, storage.RemoteFile) error) error {
	folders := map[string]struct{}{}
	for key := range m.files {
		folder, _, _ := strings.Cut(key, "/")
		folders[folder] = struct{}{}
	}
	for folder := range folders {
		if err := fn(ctx, rebaseMockFile{name: folder + "/"}); err != nil {
			return err
		}
	}
	return nil
}

// backup metrics take the last entry of BackupList with parseMetadata=false, https://github.com/Altinity/clickhouse-backup/issues/1755
func TestUploadedBackupIsLastInListWithoutParse(t *testing.T) {
	ctx := context.Background()
	b := NewBackuper(&config.Config{
		General: config.GeneralConfig{RemoteStorage: "s3", RetriesOnFailure: 1, RetriesDuration: time.Millisecond},
		S3:      config.S3Config{CompressionFormat: "tar"},
	})
	// unique Kind per test: BackupList caches metadata in os.TempDir() keyed by Kind()
	mock := &rebaseRemoteMock{kind: "upload-unit-" + t.Name(), files: map[string][]byte{
		"backup1/metadata.json": []byte(`{"backup_name":"backup1"}`),
	}}
	cacheFile := path.Join(os.TempDir(), ".clickhouse-backup-metadata.cache."+mock.kind)
	require.NoError(t, os.RemoveAll(cacheFile))
	t.Cleanup(func() { _ = os.Remove(cacheFile) })
	b.dst = &storage.BackupDestination{RemoteStorage: topLevelRemoteMock{mock}}
	_, err := b.dst.BackupList(ctx, true, "")
	require.NoError(t, err)

	require.NoError(t, b.uploadEpilogue(ctx, "backup2", false, nil, &metadata.BackupMetadata{BackupName: "backup2"}, nil, 100, 0, false, false, false, false, false, "test", time.Now(), time.Time{}))

	backupList, err := b.dst.BackupList(ctx, false, "")
	require.NoError(t, err)
	require.Len(t, backupList, 2)
	require.Equal(t, "backup2", backupList[1].BackupName)
	require.Equal(t, uint64(100), backupList[1].GetFullSize())
	require.Equal(t, time.Unix(1, 0).Unix(), backupList[1].UploadDate.Unix())
}
