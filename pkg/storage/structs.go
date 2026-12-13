package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/Altinity/clickhouse-backup/v2/pkg/storage/bwlimit"
)

var (
	// ErrNotFound is returned when file/object cannot be found
	ErrNotFound = errors.New("key not found")
	// ErrConditionalPutNotSupported is returned by backends that cannot perform
	// atomic create-only-if-absent. CAS marker writes (cas-upload, cas-prune)
	// surface this as a clean refusal; v1 callers that don't need atomicity
	// don't see this error because they never call PutFileAbsoluteIfAbsent.
	ErrConditionalPutNotSupported = errors.New("conditional PutFile not supported by this backend")
)

// NewErrNotFound wraps ErrNotFound with key; errors.Is(err, ErrNotFound) still matches.
func NewErrNotFound(key string) error {
	return fmt.Errorf("%w: %s", ErrNotFound, key)
}

// KeyError represents an error for a specific key during batch deletion
type KeyError struct {
	Key string
	Err error
}

func (e KeyError) Error() string {
	return fmt.Sprintf("key %s: %v", e.Key, e.Err)
}

// BatchDeleteError represents errors that occurred during batch deletion
type BatchDeleteError struct {
	Message  string
	Failures []KeyError
}

func (e *BatchDeleteError) Error() string {
	if len(e.Failures) == 0 {
		return e.Message
	}
	var sb strings.Builder
	sb.WriteString(e.Message)
	sb.WriteString(fmt.Sprintf(" (%d failures)", len(e.Failures)))
	// Show first few failures
	maxShow := 3
	if len(e.Failures) < maxShow {
		maxShow = len(e.Failures)
	}
	for i := 0; i < maxShow; i++ {
		sb.WriteString(fmt.Sprintf("; %s", e.Failures[i].Error()))
	}
	if len(e.Failures) > maxShow {
		sb.WriteString(fmt.Sprintf("; ... and %d more", len(e.Failures)-maxShow))
	}
	return sb.String()
}

// BatchDeleter is an optional interface that storage backends can implement
// to support batch deletion of keys for improved performance
type BatchDeleter interface {
	// DeleteKeysBatch deletes a batch of keys
	// Batching (collecting keys up to DeleteBatchSize) should be done by the caller
	// Returns nil if all keys were deleted successfully
	// Returns BatchDeleteError if some keys failed to delete
	DeleteKeysBatch(ctx context.Context, keys []string) error

	// DeleteKeysFromObjectDiskBackupBatch deletes a batch of keys from object disk backup path
	DeleteKeysFromObjectDiskBackupBatch(ctx context.Context, keys []string) error
}

// RemoteFile - interface describe file on remote storage
type RemoteFile interface {
	Size() int64
	Name() string
	LastModified() time.Time
}

// RemoteStorage -
type RemoteStorage interface {
	Kind() string
	Connect(ctx context.Context) error
	Close(ctx context.Context) error
	StatFile(ctx context.Context, key string) (RemoteFile, error)
	StatFileAbsolute(ctx context.Context, key string) (RemoteFile, error)
	DeleteFile(ctx context.Context, key string) error
	DeleteFileFromObjectDiskBackup(ctx context.Context, key string) error
	Walk(ctx context.Context, prefix string, recursive bool, fn func(context.Context, RemoteFile) error) error
	WalkAbsolute(ctx context.Context, absolutePrefix string, recursive bool, fn func(context.Context, RemoteFile) error) error
	GetFileReader(ctx context.Context, key string) (io.ReadCloser, error)
	GetFileReaderAbsolute(ctx context.Context, key string) (io.ReadCloser, error)
	GetFileReaderWithLocalPath(ctx context.Context, key, localPath string, remoteSize int64) (io.ReadCloser, error)
	PutFile(ctx context.Context, key string, r io.ReadCloser, localSize int64) error
	PutFileAbsolute(ctx context.Context, key string, r io.ReadCloser, localSize int64) error
	// PutFileAbsoluteIfAbsent atomically writes data at key only if no
	// object exists at that key. Returns (true, nil) on successful create;
	// (false, nil) if an object already exists; (false, ErrConditionalPutNotSupported)
	// if this backend cannot perform an atomic create.
	PutFileAbsoluteIfAbsent(ctx context.Context, key string, r io.ReadCloser, localSize int64) (created bool, err error)
	// PutFileIfAbsent is the path-prefixed variant of PutFileAbsoluteIfAbsent:
	// it prepends the backend's configured path prefix (like PutFile does) before
	// delegating to PutFileAbsoluteIfAbsent. This is what casstorage should call
	// so that CAS marker keys are in the same namespace as ordinary objects.
	PutFileIfAbsent(ctx context.Context, key string, r io.ReadCloser, localSize int64) (created bool, err error)
	// CopyObject server-side copy, srcSSEC - SSE-C key the source object was written with, only S3 uses it
	CopyObject(ctx context.Context, srcSize int64, srcBucket, srcKey, dstKey string, srcSSEC SSECustomer) (int64, error)
}

// SSECustomer - SSE-C key triplet, S3 CopyObject must send the key of an SSE-C encrypted source to read it
type SSECustomer struct {
	Algorithm string
	Key       string
	KeyMD5    string
}

// RangedReaderProvider is implemented by remote storages that can stream one large object as concurrent
// byte-range requests delivered in order. ok=false means "not applicable, use the normal reader".
// limiter (nil = unlimited) paces every range request on the wire, the returned reader must not be limited again.
type RangedReaderProvider interface {
	GetFileRangedReader(ctx context.Context, key string, size int64, limiter *bwlimit.Limiter) (reader io.ReadCloser, ok bool, err error)
}
