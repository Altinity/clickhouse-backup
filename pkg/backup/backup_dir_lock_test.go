package backup

import (
	"context"
	"encoding/json"
	"os"
	"path"
	"syscall"
	"testing"
	"time"

	"github.com/Altinity/clickhouse-backup/v2/pkg/clickhouse"
	"github.com/Altinity/clickhouse-backup/v2/pkg/config"
	"github.com/Altinity/clickhouse-backup/v2/pkg/metadata"
	"github.com/Altinity/clickhouse-backup/v2/pkg/storage"
	"github.com/stretchr/testify/require"
)

type partialCleanFixture struct {
	b     *Backuper
	disks []clickhouse.Disk
	root  string
}

func newPartialCleanFixture(t *testing.T) *partialCleanFixture {
	t.Helper()
	cfg := &config.Config{}
	cfg.General.RemoteStorage = "s3"
	b := NewBackuper(cfg)
	b.ch.IsOpen = true
	root := t.TempDir()
	b.DefaultDataPath = root
	return &partialCleanFixture{b: b, disks: []clickhouse.Disk{{Name: "default", Path: root, Type: "local"}}, root: root}
}

func (f *partialCleanFixture) createPartialDir(t *testing.T, backupName string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(path.Join(f.root, "backup", backupName, "shadow", "db", "table", "default", "all_1_1_0"), 0750))
}

func (f *partialCleanFixture) createLocalBackup(t *testing.T, bm metadata.BackupMetadata) {
	t.Helper()
	dir := path.Join(f.root, "backup", bm.BackupName)
	require.NoError(t, os.MkdirAll(dir, 0750))
	body, err := json.Marshal(bm)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path.Join(dir, "metadata.json"), body, 0640))
}

func (f *partialCleanFixture) exists(backupName string) bool {
	_, err := os.Stat(path.Join(f.root, "backup", backupName))
	return err == nil
}

// lockByOtherProcess takes a shared flock through its own open file description, the kernel treats it
// the same way as a lock of another clickhouse-backup process or container
func (f *partialCleanFixture) lockByOtherProcess(t *testing.T, backupName string) func() {
	t.Helper()
	lockFile, err := openBackupDirLock(backupDirLockPath(f.root, backupName), syscall.LOCK_SH)
	require.NoError(t, err)
	return func() { closeBackupDirLock(lockFile, backupDirLockPath(f.root, backupName)) }
}

// TestCleanPartialRequiredBackup - two concurrent downloads, see https://github.com/Altinity/clickhouse-backup/issues/1634
func TestCleanPartialRequiredBackup(t *testing.T) {
	ctx := context.Background()

	t.Run("unrelated chain in progress is kept, orphans are removed", func(t *testing.T) {
		f := newPartialCleanFixture(t)
		f.createLocalBackup(t, metadata.BackupMetadata{BackupName: "mainnet-incr", RequiredBackup: "mainnet-full", DataSize: 1024})
		f.createLocalBackup(t, metadata.BackupMetadata{BackupName: "complete-full", DataSize: 1024})
		f.createPartialDir(t, "mainnet-full")
		f.createPartialDir(t, "orphan-full")
		f.createPartialDir(t, "hoodi-incr")
		f.createPartialDir(t, "hoodi-full")
		defer f.lockByOtherProcess(t, "hoodi-incr")()
		defer f.lockByOtherProcess(t, "hoodi-full")()
		dst := &storage.BackupDestination{}
		f.b.dst = dst
		f.b.isEmbedded = true

		require.NoError(t, f.b.cleanPartialRequiredBackup(ctx, f.disks, "mainnet-incr"))

		require.False(t, f.exists("mainnet-full"))
		require.False(t, f.exists("orphan-full"))
		require.True(t, f.exists("hoodi-incr"))
		require.True(t, f.exists("hoodi-full"))
		require.True(t, f.exists("mainnet-incr"))
		require.True(t, f.exists("complete-full"))
		require.Same(t, dst, f.b.dst, "caller b.dst shall be kept")
		require.True(t, f.b.isEmbedded, "caller b.isEmbedded shall be kept")
	})

	t.Run("shared required backup is kept while another download writes into it", func(t *testing.T) {
		f := newPartialCleanFixture(t)
		f.createLocalBackup(t, metadata.BackupMetadata{BackupName: "incA", RequiredBackup: "full", DataSize: 1024})
		f.createPartialDir(t, "full")
		unlockIncB := f.lockByOtherProcess(t, "full")

		require.NoError(t, f.b.cleanPartialRequiredBackup(ctx, f.disks, "incA"))
		require.True(t, f.exists("full"))

		unlockIncB()
		require.NoError(t, f.b.cleanPartialRequiredBackup(ctx, f.disks, "incA"))
		require.False(t, f.exists("full"))
	})

	t.Run("backup listed without metadata.json and completed before the lock is kept", func(t *testing.T) {
		f := newPartialCleanFixture(t)
		f.createPartialDir(t, "incA")
		localBackups, _, err := f.b.GetLocalBackups(ctx, f.disks)
		require.NoError(t, err)
		require.Len(t, localBackups, 1)
		// another download writes metadata.json and releases its lock between GetLocalBackups and tryLockBackupDirExclusive
		f.createLocalBackup(t, metadata.BackupMetadata{BackupName: "incA", RequiredBackup: "full", DataSize: 1024})

		require.NoError(t, f.b.removePartialBackupIfUnlocked(ctx, localBackups[0], localBackups, f.disks))
		require.True(t, f.exists("incA"))
	})
}

func TestLockBackupDir(t *testing.T) {
	root := t.TempDir()
	lockPath := backupDirLockPath(root, "full")
	tryExclusive := func() bool {
		lockFile, err := tryLockBackupDirExclusive(root, "full")
		require.NoError(t, err)
		if lockFile == nil {
			return false
		}
		closeBackupDirLock(lockFile, lockPath)
		return true
	}

	t.Run("shared lock is reference counted and removes lock file after last release", func(t *testing.T) {
		unlock1, err := lockBackupDir(root, "full")
		require.NoError(t, err)
		unlock2, err := lockBackupDir(root, "full")
		require.NoError(t, err)
		require.False(t, tryExclusive())
		unlock1()
		unlock1()
		require.False(t, tryExclusive(), "second holder still works with the directory")
		unlock2()
		require.NoFileExists(t, lockPath)
		require.True(t, tryExclusive())
		require.NoFileExists(t, lockPath)
	})

	t.Run("writer started while the directory is removed waits and gets a new lock file after", func(t *testing.T) {
		backupDir := path.Join(root, "backup", "full")
		require.NoError(t, os.MkdirAll(path.Join(backupDir, "shadow"), 0750))
		lockFile, err := tryLockBackupDirExclusive(root, "full")
		require.NoError(t, err)
		require.NotNil(t, lockFile)
		// removing the directory must not remove the lock which protects it
		require.NoError(t, os.RemoveAll(backupDir))
		locked := make(chan func())
		go func() {
			unlock, lockErr := lockBackupDir(root, "full")
			if lockErr != nil {
				close(locked)
				return
			}
			locked <- unlock
		}()
		select {
		case <-locked:
			t.Fatal("shared lock shall wait until the directory removal is finished")
		case <-time.After(200 * time.Millisecond):
		}
		closeBackupDirLock(lockFile, lockPath)
		unlock, ok := <-locked
		require.True(t, ok)
		require.FileExists(t, lockPath)
		require.False(t, tryExclusive())
		unlock()
	})
}
