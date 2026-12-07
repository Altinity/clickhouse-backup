package backup

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path"
	"strings"
	"testing"

	"github.com/Altinity/clickhouse-backup/v2/pkg/clickhouse"
	"github.com/Altinity/clickhouse-backup/v2/pkg/config"
	"github.com/Altinity/clickhouse-backup/v2/pkg/metadata"
	"github.com/Altinity/clickhouse-backup/v2/pkg/pidlock"
	"github.com/Altinity/clickhouse-backup/v2/pkg/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestFindDependentBackups - `delete local|remote` must detect backups which reference the deleted
// backup via `required_backup`, see https://github.com/Altinity/clickhouse-backup/issues/1493
func TestFindDependentBackups(t *testing.T) {
	// full <- inc1 <- inc2, plus an unrelated full backup
	localBackups := []LocalBackup{
		{BackupMetadata: metadata.BackupMetadata{BackupName: "full"}},
		{BackupMetadata: metadata.BackupMetadata{BackupName: "inc1", RequiredBackup: "full"}},
		{BackupMetadata: metadata.BackupMetadata{BackupName: "inc2", RequiredBackup: "inc1"}},
		{BackupMetadata: metadata.BackupMetadata{BackupName: "other_full"}},
	}
	remoteBackups := make([]storage.Backup, len(localBackups))
	for i := range localBackups {
		remoteBackups[i] = storage.Backup{BackupMetadata: localBackups[i].BackupMetadata}
	}
	// two increments of the same full backup, both must be reported
	localBackups = append(localBackups, LocalBackup{BackupMetadata: metadata.BackupMetadata{BackupName: "inc1_alt", RequiredBackup: "full"}})

	assert.Equal(t, []string{"inc1", "inc1_alt"}, findDependentBackups("full", localBackupsChainLinks(localBackups)))
	assert.Equal(t, []string{"inc2"}, findDependentBackups("inc1", localBackupsChainLinks(localBackups)))
	assert.Empty(t, findDependentBackups("inc2", localBackupsChainLinks(localBackups)))
	assert.Empty(t, findDependentBackups("other_full", localBackupsChainLinks(localBackups)))
	assert.Empty(t, findDependentBackups("not_exists", localBackupsChainLinks(localBackups)))

	assert.Equal(t, []string{"inc1"}, findDependentBackups("full", remoteBackupsChainLinks(remoteBackups)))
	assert.Equal(t, []string{"inc2"}, findDependentBackups("inc1", remoteBackupsChainLinks(remoteBackups)))
	assert.Empty(t, findDependentBackups("inc2", remoteBackupsChainLinks(remoteBackups)))

	// broken metadata with a self-reference must not report the backup as its own dependent
	assert.Empty(t, findDependentBackups("self", localBackupsChainLinks([]LocalBackup{
		{BackupMetadata: metadata.BackupMetadata{BackupName: "self", RequiredBackup: "self"}},
	})))
}

func TestCleanDir(t *testing.T) {
	t.Run("Test deletion of nonexistent directory",
		func(t *testing.T) {
			b := &Backuper{}

			dir := path.Join(t.TempDir(), t.Name(), "does-not-exist")
			if err := b.cleanDir(dir); err != nil {
				t.Fatalf("unexpected error when deleting nonexistent dir: %v", err)
			}
		},
	)

	t.Run("Test deletion of existing directory",
		func(t *testing.T) {
			b := &Backuper{}

			dir := t.TempDir()
			if err := os.MkdirAll(dir, 0644); err != nil {
				t.Fatalf("unexpected error while creating temporary directory: %v", err)
			}
			if err := b.cleanDir(dir); err != nil {
				t.Fatalf("unexpected error while deleting existing dir: %v", err)
			}
			if err := b.cleanDir(dir); err != nil {
				t.Fatalf("unexpected error during back to back invocation of delete: %v", err)
			}
		},
	)

	// ClickHouse keeps the FREEZE counter in shadow/increment.txt, recreating it under concurrent FREEZE
	// can leave it empty and fail every next FREEZE with code 32 (CounterInFile race)
	t.Run("Test clean --all keeps shadow/increment.txt",
		func(t *testing.T) {
			b := &Backuper{}
			dir := t.TempDir()
			require.NoError(t, os.MkdirAll(path.Join(dir, "0a1b2c3d", "store"), 0750))
			require.NoError(t, os.WriteFile(path.Join(dir, shadowIncrementFile), []byte("42"), 0640))
			require.NoError(t, b.cleanDir(dir, shadowIncrementFile))
			entries, err := os.ReadDir(dir)
			require.NoError(t, err)
			require.Len(t, entries, 1)
			require.Equal(t, shadowIncrementFile, entries[0].Name())
			content, err := os.ReadFile(path.Join(dir, shadowIncrementFile))
			require.NoError(t, err)
			require.Equal(t, "42", string(content))
		},
	)
}

type partialCleanFixture struct {
	b     *Backuper
	mock  *rebaseRemoteMock
	disks []clickhouse.Disk
	root  string
}

func newPartialCleanFixture(t *testing.T) *partialCleanFixture {
	t.Helper()
	cfg := &config.Config{}
	cfg.General.RemoteStorage = "s3"
	b := NewBackuper(cfg)
	b.ch.IsOpen = true

	// unique Kind per test: BackupList caches metadata in os.TempDir() keyed by Kind()
	kind := "delete-unit-" + strings.ReplaceAll(t.Name(), "/", "_")
	mock := &rebaseRemoteMock{
		kind:   kind,
		files:  map[string][]byte{},
		errs:   map[string]error{},
		copied: map[string]string{},
	}
	t.Cleanup(func() {
		_ = os.Remove(path.Join(os.TempDir(), fmt.Sprintf(".clickhouse-backup-metadata.cache.%s", kind)))
	})
	b.dst = &storage.BackupDestination{RemoteStorage: mock}

	diskRoot := t.TempDir()
	disks := []clickhouse.Disk{
		{
			Name: "default",
			Path: diskRoot,
			Type: "local",
		},
	}
	return &partialCleanFixture{
		b:     b,
		mock:  mock,
		disks: disks,
		root:  diskRoot,
	}
}

func (f *partialCleanFixture) createLocalPartialDir(t *testing.T, backupName string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(path.Join(f.root, "backup", backupName, "shadow"), 0750))
}

func (f *partialCleanFixture) createLocalBackup(t *testing.T, bm metadata.BackupMetadata) {
	t.Helper()
	dir := path.Join(f.root, "backup", bm.BackupName)
	require.NoError(t, os.MkdirAll(dir, 0750))
	body, err := json.Marshal(bm)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path.Join(dir, "metadata.json"), body, 0640))
}

func (f *partialCleanFixture) createLocalCorruptMetadata(t *testing.T, backupName string) {
	t.Helper()
	dir := path.Join(f.root, "backup", backupName)
	require.NoError(t, os.MkdirAll(dir, 0750))
	require.NoError(t, os.WriteFile(path.Join(dir, "metadata.json"), []byte("{invalid json"), 0640))
}

func (f *partialCleanFixture) putRemoteMeta(t *testing.T, bm metadata.BackupMetadata) {
	t.Helper()
	body, err := json.Marshal(bm)
	require.NoError(t, err)
	f.mock.files[path.Join(bm.BackupName, "metadata.json")] = body
}

func (f *partialCleanFixture) localBackups(t *testing.T) []LocalBackup {
	t.Helper()
	backups, _, err := f.b.GetLocalBackups(context.Background(), f.disks)
	require.NoError(t, err)
	return backups
}

// TestSelectPartialRequiredBackups verifies that cleanPartialRequiredBackup only targets
// missing-metadata staging directories belonging to the current backup's required_backup chain,
// see https://github.com/Altinity/clickhouse-backup/issues/1634
func TestSelectPartialRequiredBackups(t *testing.T) {
	ctx := context.Background()

	t.Run("concurrent unrelated chains", func(t *testing.T) {
		f := newPartialCleanFixture(t)
		f.createLocalBackup(t, metadata.BackupMetadata{
			BackupName:     "mainnet-incr",
			RequiredBackup: "mainnet-full",
			DataSize:       1024,
		})
		f.createLocalPartialDir(t, "mainnet-full")
		f.createLocalPartialDir(t, "hoodi-incr")
		f.createLocalPartialDir(t, "hoodi-full")

		f.putRemoteMeta(t, metadata.BackupMetadata{BackupName: "mainnet-full"})
		f.putRemoteMeta(t, metadata.BackupMetadata{BackupName: "hoodi-full"})
		f.putRemoteMeta(t, metadata.BackupMetadata{BackupName: "hoodi-incr", RequiredBackup: "hoodi-full"})

		targets := f.b.selectPartialRequiredBackups(ctx, f.localBackups(t), "mainnet-incr", "mainnet-full")
		require.Equal(t, []string{"mainnet-full"}, targets)
	})

	t.Run("multi-hop chain with local intermediate staging dir", func(t *testing.T) {
		f := newPartialCleanFixture(t)
		f.createLocalBackup(t, metadata.BackupMetadata{
			BackupName:     "inc2",
			RequiredBackup: "inc1",
			DataSize:       512,
		})
		f.createLocalPartialDir(t, "inc1")
		f.createLocalPartialDir(t, "full")
		f.createLocalPartialDir(t, "unrelated")

		f.putRemoteMeta(t, metadata.BackupMetadata{BackupName: "inc1", RequiredBackup: "full"})
		f.putRemoteMeta(t, metadata.BackupMetadata{BackupName: "full"})

		targets := f.b.selectPartialRequiredBackups(ctx, f.localBackups(t), "inc2", "inc1")
		require.ElementsMatch(t, []string{"inc1", "full"}, targets)
	})

	t.Run("multi-hop chain with absent intermediate dir", func(t *testing.T) {
		f := newPartialCleanFixture(t)
		f.createLocalBackup(t, metadata.BackupMetadata{
			BackupName:     "inc2",
			RequiredBackup: "inc1",
			DataSize:       512,
		})
		// inc1 is absent locally (e.g. restoreRequiredPart downloading straight from full)
		f.createLocalPartialDir(t, "full")
		f.createLocalPartialDir(t, "unrelated")

		f.putRemoteMeta(t, metadata.BackupMetadata{BackupName: "inc1", RequiredBackup: "full"})
		f.putRemoteMeta(t, metadata.BackupMetadata{BackupName: "full"})

		targets := f.b.selectPartialRequiredBackups(ctx, f.localBackups(t), "inc2", "inc1")
		require.Equal(t, []string{"full"}, targets)
	})

	t.Run("complete zero-size local ancestor preserved", func(t *testing.T) {
		f := newPartialCleanFixture(t)
		f.createLocalBackup(t, metadata.BackupMetadata{
			BackupName:     "inc1",
			RequiredBackup: "full",
			DataSize:       100,
		})
		// valid complete backup whose DataSize+CompressedSize+MetadataSize+RBACSize == 0
		f.createLocalBackup(t, metadata.BackupMetadata{
			BackupName: "full",
		})
		// include an unrelated partial dir so the hasPartial short-circuit is exercised past
		f.createLocalPartialDir(t, "unrelated-partial")

		targets := f.b.selectPartialRequiredBackups(ctx, f.localBackups(t), "inc1", "full")
		require.Empty(t, targets)
	})

	t.Run("complete intermediate local ancestor followed without remote dst", func(t *testing.T) {
		f := newPartialCleanFixture(t)
		f.b.dst = nil
		f.createLocalBackup(t, metadata.BackupMetadata{
			BackupName:     "inc2",
			RequiredBackup: "inc1",
			DataSize:       200,
		})
		f.createLocalBackup(t, metadata.BackupMetadata{
			BackupName:     "inc1",
			RequiredBackup: "full",
		})
		f.createLocalPartialDir(t, "full")

		targets := f.b.selectPartialRequiredBackups(ctx, f.localBackups(t), "inc2", "inc1")
		require.Equal(t, []string{"full"}, targets)
	})

	t.Run("corrupt metadata.json not selected but walked past via remote", func(t *testing.T) {
		f := newPartialCleanFixture(t)
		f.createLocalBackup(t, metadata.BackupMetadata{
			BackupName:     "inc2",
			RequiredBackup: "inc1",
			DataSize:       200,
		})
		f.createLocalCorruptMetadata(t, "inc1")
		f.createLocalPartialDir(t, "full")

		f.putRemoteMeta(t, metadata.BackupMetadata{BackupName: "inc1", RequiredBackup: "full"})
		f.putRemoteMeta(t, metadata.BackupMetadata{BackupName: "full"})

		localBackups := f.localBackups(t)
		var inc1Broken string
		for _, lb := range localBackups {
			if lb.BackupName == "inc1" {
				inc1Broken = lb.Broken
			}
		}
		require.Contains(t, inc1Broken, "parse metadata.json error")

		targets := f.b.selectPartialRequiredBackups(ctx, localBackups, "inc2", "inc1")
		require.Equal(t, []string{"full"}, targets)
	})

	t.Run("circular chain terminates cleanly without selecting current backup", func(t *testing.T) {
		f := newPartialCleanFixture(t)
		f.createLocalPartialDir(t, "a")
		f.createLocalPartialDir(t, "b")

		f.putRemoteMeta(t, metadata.BackupMetadata{BackupName: "a", RequiredBackup: "b"})
		f.putRemoteMeta(t, metadata.BackupMetadata{BackupName: "b", RequiredBackup: "a"})

		targets := f.b.selectPartialRequiredBackups(ctx, f.localBackups(t), "a", "b")
		require.Equal(t, []string{"b"}, targets)
	})

	t.Run("self-reference terminates cleanly without selecting current backup", func(t *testing.T) {
		f := newPartialCleanFixture(t)
		f.createLocalPartialDir(t, "self")
		f.createLocalPartialDir(t, "unrelated")

		f.putRemoteMeta(t, metadata.BackupMetadata{BackupName: "self", RequiredBackup: "self"})

		targets := f.b.selectPartialRequiredBackups(ctx, f.localBackups(t), "self", "self")
		require.Empty(t, targets)
	})

	t.Run("remote not found still selects direct partial ancestor", func(t *testing.T) {
		f := newPartialCleanFixture(t)
		f.createLocalBackup(t, metadata.BackupMetadata{
			BackupName:     "inc2",
			RequiredBackup: "inc1",
			DataSize:       200,
		})
		f.createLocalPartialDir(t, "inc1")
		f.createLocalPartialDir(t, "full")

		// inc1 is missing on remote storage (StatFile returns storage.ErrNotFound)
		targets := f.b.selectPartialRequiredBackups(ctx, f.localBackups(t), "inc2", "inc1")
		require.Equal(t, []string{"inc1"}, targets)
	})

	t.Run("live pidlock skips partial ancestor until lock is released", func(t *testing.T) {
		f := newPartialCleanFixture(t)
		f.createLocalBackup(t, metadata.BackupMetadata{
			BackupName:     "mainnet-incr",
			RequiredBackup: "mainnet-full",
			DataSize:       1024,
		})
		f.createLocalPartialDir(t, "mainnet-full")
		f.putRemoteMeta(t, metadata.BackupMetadata{BackupName: "mainnet-full"})

		pidlock.RemovePidFile("mainnet-full")
		require.NoError(t, pidlock.CheckAndCreatePidFile("mainnet-full", "download"))
		t.Cleanup(func() {
			pidlock.RemovePidFile("mainnet-full")
		})

		localBackups := f.localBackups(t)
		require.Empty(t, f.b.selectPartialRequiredBackups(ctx, localBackups, "mainnet-incr", "mainnet-full"))

		pidlock.RemovePidFile("mainnet-full")
		require.Equal(t, []string{"mainnet-full"}, f.b.selectPartialRequiredBackups(ctx, localBackups, "mainnet-incr", "mainnet-full"))
	})
}

func TestCleanPartialRequiredBackupNoOpShortCircuit(t *testing.T) {
	ctx := context.Background()

	t.Run("empty requiredBackupName returns nil without touching ch or dst", func(t *testing.T) {
		f := newPartialCleanFixture(t)
		f.b.ch.IsOpen = false
		f.b.dst = &storage.BackupDestination{}
		f.createLocalPartialDir(t, "some-partial")

		require.NoError(t, f.b.cleanPartialRequiredBackup(ctx, f.disks, "full", ""))
	})

	t.Run("no local backup lacks metadata.json returns nil without touching dst or RemoveBackupLocal", func(t *testing.T) {
		f := newPartialCleanFixture(t)
		f.createLocalBackup(t, metadata.BackupMetadata{
			BackupName:     "mainnet-incr",
			RequiredBackup: "mainnet-full",
			DataSize:       1024,
		})
		f.createLocalBackup(t, metadata.BackupMetadata{
			BackupName: "mainnet-full",
		})
		// nil RemoteStorage would panic if b.dst were touched; nil ch.conn would panic if RemoveBackupLocal called b.ch.Connect()
		f.b.dst = &storage.BackupDestination{}

		require.NoError(t, f.b.cleanPartialRequiredBackup(ctx, f.disks, "mainnet-incr", "mainnet-full"))
	})
}
