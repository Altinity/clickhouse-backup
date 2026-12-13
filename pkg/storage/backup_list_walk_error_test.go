package storage

import (
	"context"
	"testing"
	"time"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"
)

// failingWalkStorage - memRemoteStorage whose listing fails, like S3 ListObjectsV2 dropped with EOF
type failingWalkStorage struct {
	memRemoteStorage
	walkErr error
}

func (f *failingWalkStorage) Walk(context.Context, string, bool, func(context.Context, RemoteFile) error) error {
	return f.walkErr
}

// a failed listing must not look like "backup is absent", otherwise `delete local` deletes
// <object_disk_path>/<backup> of a backup which still exists on remote storage, https://github.com/Altinity/clickhouse-backup/issues/1706
func TestBackupListReturnsWalkError(t *testing.T) {
	// the metadata cache lives in os.TempDir
	t.Setenv("TMPDIR", t.TempDir())
	ctx := context.Background()
	walkErr := errors.New("S3 remotePager NextPage: operation error S3: ListObjectsV2: EOF")
	healthy := &memRemoteStorage{
		lastModified: time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC),
		files: map[string]string{
			"backup1/metadata.json": `{"backup_name":"backup1","data_format":"tar","data_size":10}`,
			"backup2/metadata.json": `{"backup_name":"backup2","data_format":"tar","data_size":20}`,
		},
	}
	bd := &BackupDestination{RemoteStorage: healthy}
	backupList, err := bd.BackupList(ctx, true, "", nil)
	require.NoError(t, err)
	require.Len(t, backupList, 2)

	failing := &failingWalkStorage{memRemoteStorage: *healthy, walkErr: walkErr}
	bd = &BackupDestination{RemoteStorage: failing}
	for _, parseMetadata := range []bool{true, false} {
		backupList, err = bd.BackupList(ctx, parseMetadata, "", nil)
		require.ErrorIs(t, err, walkErr, "parseMetadata=%v", parseMetadata)
		require.Nil(t, backupList)
	}

	// failed listing keeps the metadata cache untouched
	bd = &BackupDestination{RemoteStorage: healthy}
	listCache, err := bd.loadMetadataCache(ctx)
	require.NoError(t, err)
	require.Len(t, listCache, 2)

	// fast path: metadata.json is absent, the prefix existence check fails
	failing.files = map[string]string{}
	bd = &BackupDestination{RemoteStorage: failing}
	backupList, err = bd.BackupList(ctx, true, "absent_or_unknown", nil)
	require.ErrorIs(t, err, walkErr)
	require.Nil(t, backupList)

	// fast path: prefix check stops the walk via io.EOF, which is not an error
	bd = &BackupDestination{RemoteStorage: &memRemoteStorage{files: map[string]string{"broken/shadow/part.tar": "x"}}}
	backupList, err = bd.BackupList(ctx, true, "broken", nil)
	require.NoError(t, err)
	require.Len(t, backupList, 1)
	require.NotEmpty(t, backupList[0].Broken)
	backupList, err = bd.BackupList(ctx, true, "absent", nil)
	require.NoError(t, err)
	require.Empty(t, backupList)
}
