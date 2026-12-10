package backup

import (
	"archive/tar"
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Altinity/clickhouse-backup/v2/pkg/clickhouse"
	"github.com/Altinity/clickhouse-backup/v2/pkg/config"
	"github.com/Altinity/clickhouse-backup/v2/pkg/storage"
	"github.com/stretchr/testify/require"
)

// Tests for (*Backuper).downloadDiffRemoteFile (download.go).
//
// downloadDiffParts calls it concurrently for every part of a required
// (incremental base) backup. Parts of one table often live in the same remote
// file (disk_X.tar), so diffRemoteFilesCache makes the first caller (owner)
// download the file and every other caller (waiter) wait for that download.
// Checked here: a failed download is reported to waiters (on master they
// blocked forever), waiters do not hold the cache lock, can be cancelled,
// count zero bytes, and the file is fetched from remote storage once.
//
// Everything below up to the Test* functions is setup: a fake remote storage
// that blocks reading "base/shared*" until released, and small wait helpers.

type diffDownloadFile struct {
	size int64
}

func (f diffDownloadFile) Size() int64           { return f.size }
func (diffDownloadFile) Name() string            { return "part.bin" }
func (diffDownloadFile) LastModified() time.Time { return time.Time{} }

// diffDownloadRemote serves one file. Reads of "base/shared*" block until
// release is closed, count calls and optionally fail.
type diffDownloadRemote struct {
	storage.RemoteStorage
	body      []byte
	started   chan struct{}
	release   chan struct{}
	startOnce sync.Once
	calls     atomic.Int32
	fail      bool
}

func (*diffDownloadRemote) Kind() string { return "S3" }

func (r *diffDownloadRemote) StatFile(context.Context, string) (storage.RemoteFile, error) {
	return diffDownloadFile{size: int64(len(r.body))}, nil
}

func (r *diffDownloadRemote) Walk(ctx context.Context, _ string, _ bool, fn func(context.Context, storage.RemoteFile) error) error {
	return fn(ctx, diffDownloadFile{size: int64(len(r.body))})
}

func (r *diffDownloadRemote) GetFileReader(ctx context.Context, key string) (io.ReadCloser, error) {
	if strings.HasPrefix(key, "base/shared") {
		r.calls.Add(1)
		r.startOnce.Do(func() { close(r.started) })
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-r.release:
		}
		if r.fail {
			return nil, io.ErrUnexpectedEOF
		}
	}
	return io.NopCloser(bytes.NewReader(r.body)), nil
}

func (r *diffDownloadRemote) GetFileReaderWithLocalPath(ctx context.Context, key, _ string, _ int64) (io.ReadCloser, error) {
	return r.GetFileReader(ctx, key)
}

// diffDownloadLayouts covers both remote file kinds handled by downloadDiffRemoteFile:
// a directory (DownloadPath) and a compressed archive (DownloadCompressedStream).
var diffDownloadLayouts = []struct {
	name    string
	archive bool
}{
	{name: "directory", archive: false},
	{name: "archive", archive: true},
}

type diffDownloadResult struct {
	bytes int64
	err   error
}

// diffDownloadFixture holds one shared download cache, as downloadDiffParts does.
type diffDownloadFixture struct {
	b           *Backuper
	remote      *diffDownloadRemote
	key         string
	local       string
	cache       map[string]*diffRemoteFileDownload
	cacheLock   sync.Mutex
	releaseOnce sync.Once
	running     sync.WaitGroup
}

func newDiffDownloadFixture(t *testing.T, archive, fail bool) *diffDownloadFixture {
	t.Helper()
	body := []byte("complete part")
	key := "base/shared"
	if archive {
		key += ".tar"
		var buf bytes.Buffer
		writer := tar.NewWriter(&buf)
		require.NoError(t, writer.WriteHeader(&tar.Header{Name: "part.bin", Mode: 0600, Size: int64(len(body))}))
		_, err := writer.Write(body)
		require.NoError(t, err)
		require.NoError(t, writer.Close())
		body = buf.Bytes()
	}
	remote := &diffDownloadRemote{body: body, fail: fail, started: make(chan struct{}), release: make(chan struct{})}
	cfg := config.DefaultConfig()
	cfg.General.RetriesOnFailure = 0
	cfg.General.RemoteStorage = "s3"
	cfg.S3.CompressionFormat = "tar"
	b := NewBackuper(cfg)
	var err error
	b.dst, err = storage.NewBackupDestination(context.Background(), cfg, &clickhouse.ClickHouse{}, "")
	require.NoError(t, err)
	b.dst.RemoteStorage = remote
	f := &diffDownloadFixture{
		b:      b,
		remote: remote,
		key:    key,
		local:  t.TempDir(),
		cache:  make(map[string]*diffRemoteFileDownload),
	}
	// Registered after t.TempDir, so it runs before the directory is removed:
	// unblock the remote and wait for every background download to return.
	t.Cleanup(func() {
		f.releaseRemote()
		finished := make(chan struct{})
		go func() {
			f.running.Wait()
			close(finished)
		}()
		select {
		case <-finished:
		case <-time.After(3 * time.Second):
			t.Error("background downloads did not finish during cleanup")
		}
	})
	return f
}

// releaseRemote lets blocked reads of the shared file proceed.
func (f *diffDownloadFixture) releaseRemote() {
	f.releaseOnce.Do(func() { close(f.remote.release) })
}

// inBackground runs call in a goroutine, so a hang shows up as a timeout in
// awaitDiffDownload instead of blocking the test.
func (f *diffDownloadFixture) inBackground(call func() (int64, error)) <-chan diffDownloadResult {
	result := make(chan diffDownloadResult, 1)
	f.running.Go(func() {
		n, err := call()
		result <- diffDownloadResult{n, err}
	})
	return result
}

// diffDownloadWaitingContext signals when a cached caller starts waiting
// (its first ctx.Done() call), without relying on sleeps.
type diffDownloadWaitingContext struct {
	context.Context
	waiting chan struct{}
	once    sync.Once
}

func newDiffDownloadWaitingContext(parent context.Context) *diffDownloadWaitingContext {
	return &diffDownloadWaitingContext{Context: parent, waiting: make(chan struct{})}
}

func (ctx *diffDownloadWaitingContext) Done() <-chan struct{} {
	ctx.once.Do(func() { close(ctx.waiting) })
	return ctx.Context.Done()
}

func waitDiffDownloadSignal(t *testing.T, signal <-chan struct{}, failMsg string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(3 * time.Second):
		t.Fatal(failMsg)
	}
}

func awaitDiffDownload(t *testing.T, result <-chan diffDownloadResult) diffDownloadResult {
	t.Helper()
	select {
	case result := <-result:
		return result
	case <-time.After(3 * time.Second):
		t.Fatal("downloadDiffRemoteFile did not finish")
		return diffDownloadResult{}
	}
}

// A failed download stays cached: a later caller for the same file gets the
// same error instead of hanging or reporting success, and nothing is re-downloaded.
func TestDownloadDiffRemoteFileFailureIsShared(t *testing.T) {
	for _, layout := range diffDownloadLayouts {
		t.Run(layout.name, func(t *testing.T) {
			f := newDiffDownloadFixture(t, layout.archive, true)
			f.releaseRemote()

			_, firstErr := f.b.downloadDiffRemoteFile(context.Background(), &f.cacheLock, f.cache, f.key, f.local)
			require.ErrorContains(t, firstErr, "unexpected EOF")

			cached := awaitDiffDownload(t, f.inBackground(func() (int64, error) {
				return f.b.downloadDiffRemoteFile(context.Background(), &f.cacheLock, f.cache, f.key, f.local)
			}))
			require.EqualError(t, cached.err, firstErr.Error())
			require.Zero(t, cached.bytes)
			require.EqualValues(t, 1, f.remote.calls.Load())
		})
	}
}

// A caller waiting for an in-flight download must not hold the cache lock,
// must stop on its own ctx cancellation, and must not cancel the owner.
func TestDownloadDiffRemoteFileWaiterCanCancel(t *testing.T) {
	for _, layout := range diffDownloadLayouts {
		t.Run(layout.name, func(t *testing.T) {
			f := newDiffDownloadFixture(t, layout.archive, false)

			owner := f.inBackground(func() (int64, error) {
				return f.b.downloadDiffRemoteFile(context.Background(), &f.cacheLock, f.cache, f.key, f.local)
			})
			waitDiffDownloadSignal(t, f.remote.started, "owner download did not start")

			waiterCtx, cancelWaiter := context.WithCancel(context.Background())
			defer cancelWaiter()
			ctx := newDiffDownloadWaitingContext(waiterCtx)
			waiter := f.inBackground(func() (int64, error) {
				return f.b.downloadDiffRemoteFile(ctx, &f.cacheLock, f.cache, f.key, f.local)
			})
			waitDiffDownloadSignal(t, ctx.waiting, "cached download did not start waiting")

			otherKey := strings.Replace(f.key, "shared", "other", 1)
			other := f.inBackground(func() (int64, error) {
				return f.b.downloadDiffRemoteFile(context.Background(), &f.cacheLock, f.cache, otherKey, t.TempDir())
			})
			require.NoError(t, awaitDiffDownload(t, other).err, "pending waiter blocked another file")

			cancelWaiter()
			require.ErrorIs(t, awaitDiffDownload(t, waiter).err, context.Canceled)

			f.releaseRemote()
			require.NoError(t, awaitDiffDownload(t, owner).err, "waiter cancellation leaked to owner")
			require.EqualValues(t, 1, f.remote.calls.Load())
		})
	}
}

// Several callers waiting on one in-flight download all get its outcome,
// count zero bytes, and the file is downloaded once.
func TestDownloadDiffRemoteFileConcurrentWaiters(t *testing.T) {
	outcomes := []struct {
		name string
		fail bool
	}{
		{name: "success", fail: false},
		{name: "failure", fail: true},
	}
	for _, layout := range diffDownloadLayouts {
		for _, outcome := range outcomes {
			t.Run(layout.name+"/"+outcome.name, func(t *testing.T) {
				f := newDiffDownloadFixture(t, layout.archive, outcome.fail)

				owner := f.inBackground(func() (int64, error) {
					return f.b.downloadDiffRemoteFile(context.Background(), &f.cacheLock, f.cache, f.key, f.local)
				})
				waitDiffDownloadSignal(t, f.remote.started, "owner download did not start")

				const waiterCount = 4
				waiters := make([]<-chan diffDownloadResult, 0, waiterCount)
				for range waiterCount {
					ctx := newDiffDownloadWaitingContext(context.Background())
					waiters = append(waiters, f.inBackground(func() (int64, error) {
						return f.b.downloadDiffRemoteFile(ctx, &f.cacheLock, f.cache, f.key, f.local)
					}))
					waitDiffDownloadSignal(t, ctx.waiting, "cached download did not start waiting")
				}

				f.releaseRemote()
				first := awaitDiffDownload(t, owner)
				if outcome.fail {
					require.ErrorContains(t, first.err, "unexpected EOF")
				} else {
					require.NoError(t, first.err)
					require.Positive(t, first.bytes)
				}
				for _, waiter := range waiters {
					cached := awaitDiffDownload(t, waiter)
					require.Zero(t, cached.bytes)
					if outcome.fail {
						require.EqualError(t, cached.err, first.err.Error())
					} else {
						require.NoError(t, cached.err)
					}
				}
				require.EqualValues(t, 1, f.remote.calls.Load())
			})
		}
	}
}

// A successful download is reused by later callers without re-downloading
// and without counting the same bytes twice.
func TestDownloadDiffRemoteFileSuccessIsShared(t *testing.T) {
	for _, layout := range diffDownloadLayouts {
		t.Run(layout.name, func(t *testing.T) {
			f := newDiffDownloadFixture(t, layout.archive, false)
			f.releaseRemote()

			n, err := f.b.downloadDiffRemoteFile(context.Background(), &f.cacheLock, f.cache, f.key, f.local)
			require.NoError(t, err)
			require.Positive(t, n)
			for range 3 {
				n, err = f.b.downloadDiffRemoteFile(context.Background(), &f.cacheLock, f.cache, f.key, f.local)
				require.NoError(t, err)
				require.Zero(t, n, "shared downloads must not count the same bytes twice")
			}
			require.EqualValues(t, 1, f.remote.calls.Load())

			data, err := os.ReadFile(filepath.Join(f.local, "part.bin"))
			require.NoError(t, err)
			require.Equal(t, "complete part", string(data))
		})
	}
}
