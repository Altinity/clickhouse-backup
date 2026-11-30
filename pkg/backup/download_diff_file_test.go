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

type diffDownloadFile struct {
	size int64
}

func (f diffDownloadFile) Size() int64           { return f.size }
func (diffDownloadFile) Name() string            { return "part.bin" }
func (diffDownloadFile) LastModified() time.Time { return time.Time{} }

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

func newDiffDownloadTest(t *testing.T, archive, fail bool) (*Backuper, *diffDownloadRemote, string) {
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
	return b, remote, key
}

type diffDownloadResult struct {
	bytes int64
	err   error
}

// Signal when a cached caller starts waiting, without relying on sleeps.
type diffDownloadWaitingContext struct {
	context.Context
	waiting chan struct{}
	once    sync.Once
}

func (ctx *diffDownloadWaitingContext) Done() <-chan struct{} {
	ctx.once.Do(func() { close(ctx.waiting) })
	return ctx.Context.Done()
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

func TestDownloadDiffRemoteFileFailureIsShared(t *testing.T) {
	for _, archive := range []bool{false, true} {
		t.Run(map[bool]string{false: "directory", true: "archive"}[archive], func(t *testing.T) {
			b, remote, key := newDiffDownloadTest(t, archive, true)
			close(remote.release)
			cache := make(map[string]*diffRemoteFileDownload)
			var cacheMu sync.Mutex
			local := t.TempDir()
			_, firstErr := b.downloadDiffRemoteFile(context.Background(), &cacheMu, cache, key, local)
			require.ErrorContains(t, firstErr, "unexpected EOF")
			result := make(chan diffDownloadResult, 1)
			go func() {
				n, err := b.downloadDiffRemoteFile(context.Background(), &cacheMu, cache, key, local)
				result <- diffDownloadResult{n, err}
			}()
			cached := awaitDiffDownload(t, result)
			require.EqualError(t, cached.err, firstErr.Error())
			require.Zero(t, cached.bytes)
			require.EqualValues(t, 1, remote.calls.Load())
		})
	}
}

func TestDownloadDiffRemoteFileWaiterCanCancel(t *testing.T) {
	for _, archive := range []bool{false, true} {
		t.Run(map[bool]string{false: "directory", true: "archive"}[archive], func(t *testing.T) {
			b, remote, key := newDiffDownloadTest(t, archive, false)
			var release sync.Once
			cache := make(map[string]*diffRemoteFileDownload)
			var cacheMu sync.Mutex
			local := t.TempDir()
			owner := make(chan diffDownloadResult, 1)
			ownerDone := make(chan struct{})
			go func() {
				defer close(ownerDone)
				n, err := b.downloadDiffRemoteFile(context.Background(), &cacheMu, cache, key, local)
				owner <- diffDownloadResult{n, err}
			}()
			t.Cleanup(func() {
				release.Do(func() { close(remote.release) })
				select {
				case <-ownerDone:
				case <-time.After(3 * time.Second):
					t.Error("owner download did not finish during cleanup")
				}
			})
			select {
			case <-remote.started:
			case <-time.After(3 * time.Second):
				t.Fatal("owner download did not start")
			}
			baseCtx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ctx := &diffDownloadWaitingContext{Context: baseCtx, waiting: make(chan struct{})}
			waiter := make(chan diffDownloadResult, 1)
			go func() {
				n, err := b.downloadDiffRemoteFile(ctx, &cacheMu, cache, key, local)
				waiter <- diffDownloadResult{n, err}
			}()
			select {
			case <-ctx.waiting:
			case <-time.After(3 * time.Second):
				t.Fatal("cached download did not start waiting")
			}
			// A pending waiter must not hold the cache lock and block another archive.
			other := strings.Replace(key, "shared", "other", 1)
			otherLocal := t.TempDir()
			otherResult := make(chan diffDownloadResult, 1)
			go func() {
				n, err := b.downloadDiffRemoteFile(context.Background(), &cacheMu, cache, other, otherLocal)
				otherResult <- diffDownloadResult{n, err}
			}()
			require.NoError(t, awaitDiffDownload(t, otherResult).err)
			cancel()
			require.ErrorIs(t, awaitDiffDownload(t, waiter).err, context.Canceled)
			// Cancelling the waiter must not cancel its owner.
			release.Do(func() { close(remote.release) })
			require.NoError(t, awaitDiffDownload(t, owner).err)
			require.EqualValues(t, 1, remote.calls.Load())
		})
	}
}

func TestDownloadDiffRemoteFileConcurrentWaiters(t *testing.T) {
	for _, archive := range []bool{false, true} {
		for _, fail := range []bool{false, true} {
			t.Run(map[bool]string{false: "directory", true: "archive"}[archive]+map[bool]string{false: "/success", true: "/failure"}[fail], func(t *testing.T) {
				b, remote, key := newDiffDownloadTest(t, archive, fail)
				cache := make(map[string]*diffRemoteFileDownload)
				var cacheMu sync.Mutex
				local := t.TempDir()
				owner := make(chan diffDownloadResult, 1)
				go func() {
					n, err := b.downloadDiffRemoteFile(context.Background(), &cacheMu, cache, key, local)
					owner <- diffDownloadResult{n, err}
				}()
				var release sync.Once
				defer release.Do(func() { close(remote.release) })
				select {
				case <-remote.started:
				case <-time.After(3 * time.Second):
					t.Fatal("owner download did not start")
				}
				const waiterCount = 4
				waiters := make(chan diffDownloadResult, waiterCount)
				for i := 0; i < waiterCount; i++ {
					ctx := &diffDownloadWaitingContext{Context: context.Background(), waiting: make(chan struct{})}
					go func() {
						n, err := b.downloadDiffRemoteFile(ctx, &cacheMu, cache, key, local)
						waiters <- diffDownloadResult{n, err}
					}()
					select {
					case <-ctx.waiting:
					case <-time.After(3 * time.Second):
						t.Fatal("cached download did not start waiting")
					}
				}
				release.Do(func() { close(remote.release) })
				first := awaitDiffDownload(t, owner)
				for i := 0; i < waiterCount; i++ {
					cached := awaitDiffDownload(t, waiters)
					require.Zero(t, cached.bytes)
					if fail {
						require.ErrorContains(t, first.err, "unexpected EOF")
						require.EqualError(t, cached.err, first.err.Error())
					} else {
						require.NoError(t, first.err)
						require.NoError(t, cached.err)
						require.Positive(t, first.bytes)
					}
				}
				require.EqualValues(t, 1, remote.calls.Load())
			})
		}
	}
}

func TestDownloadDiffRemoteFileSuccessIsShared(t *testing.T) {
	for _, archive := range []bool{false, true} {
		t.Run(map[bool]string{false: "directory", true: "archive"}[archive], func(t *testing.T) {
			b, remote, key := newDiffDownloadTest(t, archive, false)
			close(remote.release)
			cache := make(map[string]*diffRemoteFileDownload)
			var cacheMu sync.Mutex
			local := t.TempDir()
			n, err := b.downloadDiffRemoteFile(context.Background(), &cacheMu, cache, key, local)
			require.NoError(t, err)
			require.Positive(t, n)
			for i := 0; i < 3; i++ {
				n, err = b.downloadDiffRemoteFile(context.Background(), &cacheMu, cache, key, local)
				require.NoError(t, err)
				require.Zero(t, n, "shared downloads must not count the same bytes twice")
			}
			require.EqualValues(t, 1, remote.calls.Load())
			data, err := os.ReadFile(filepath.Join(local, "part.bin"))
			require.NoError(t, err)
			require.Equal(t, "complete part", string(data))
		})
	}
}
