package backup

import (
	"context"
	"io"
	"sync"

	"github.com/Altinity/clickhouse-backup/v2/pkg/common"
	"github.com/Altinity/clickhouse-backup/v2/pkg/storage/object_disk"
	"github.com/eapache/go-resiliency/retrier"
	"github.com/pkg/errors"
	"github.com/rs/zerolog/log"
	"golang.org/x/sync/errgroup"
)

// cleanEmbeddedFiles reads pointers concurrently and streams their native keys
// into bounded batches. It leaves the catalog intact; the caller removes that
// only after every native deletion succeeds.
func (b *Backuper) cleanEmbeddedFiles(ctx context.Context,
	walk func(context.Context, func(string) error) error,
	read func(context.Context, string, func(string) error) error,
) error {
	concurrency := b.cfg.S3.DeleteConcurrency
	if connection, ok := object_disk.DisksConnections.Load(b.cfg.ClickHouse.EmbeddedBackupDisk); ok && connection.Type == "azure_blob_storage" {
		concurrency = b.cfg.AzureBlob.DeleteConcurrency
	}
	retry := retrier.New(retrier.ExponentialBackoff(b.cfg.General.RetriesOnFailure,
		common.AddRandomJitter(b.cfg.General.RetriesDuration, b.cfg.General.RetriesJitter)), b)
	return deleteEmbeddedFiles(ctx, max(1, concurrency), max(1, b.cfg.General.DeleteBatchSize), walk, read,
		func(ctx context.Context, keys []string) error {
			return retry.RunCtx(ctx, func(ctx context.Context) error {
				return object_disk.DeleteFiles(ctx, b.cfg.ClickHouse.EmbeddedBackupDisk, keys)
			})
		})
}

func readEmbeddedObjectKeys(reader io.ReadCloser, name string, emit func(string) error) error {
	log.Debug().Msgf("object_disk.ReadMetadataFromReader(%s)", name)
	// ReadMetadataFromReader closes the reader on both success and failure.
	meta, err := object_disk.ReadMetadataFromReader(reader, name)
	if err != nil {
		return errors.Wrapf(err, "object_disk.ReadMetadataFromReader(%s)", name)
	}
	for _, object := range meta.StorageObjects {
		if err = emit(object.ObjectPath); err != nil {
			return err
		}
	}
	return nil
}

// deleteEmbeddedFiles reads at most concurrency pointers at once and deletes
// their keys in batches of batchSize. Readers share one batch under a mutex,
// so a reader that fills it waits for the deletion: this bounds memory and
// throttles reads to the deletion rate.
func deleteEmbeddedFiles(ctx context.Context, concurrency, batchSize int,
	walk func(context.Context, func(string) error) error,
	read func(context.Context, string, func(string) error) error,
	deleteBatch func(context.Context, []string) error,
) error {
	if concurrency < 1 || batchSize < 1 {
		return errors.New("embedded deletion concurrency and batch size must be positive")
	}
	// Cancel in-flight readers as soon as walk fails, without failing the group itself.
	readCtx, cancelReaders := context.WithCancel(ctx)
	defer cancelReaders()
	g, gCtx := errgroup.WithContext(readCtx)
	g.SetLimit(concurrency)
	var mu sync.Mutex
	batch := make([]string, 0, batchSize)
	emitKey := func(key string) error {
		mu.Lock()
		defer mu.Unlock()
		if err := gCtx.Err(); err != nil {
			return err
		}
		batch = append(batch, key)
		if len(batch) < batchSize {
			return nil
		}
		err := deleteBatch(gCtx, batch)
		batch = batch[:0]
		return err
	}
	// walk calls emit synchronously, so g.Go is never called after g.Wait.
	walkErr := walk(gCtx, func(name string) error {
		if err := gCtx.Err(); err != nil {
			return err
		}
		g.Go(func() error {
			return read(gCtx, name, emitKey)
		})
		return nil
	})
	if walkErr != nil {
		cancelReaders()
	}
	// A reader error is the root cause unless it is only the cancellation caused by walkErr.
	if err := g.Wait(); err != nil && (walkErr == nil || !errors.Is(err, context.Canceled)) {
		return err
	}
	if walkErr != nil {
		return walkErr
	}
	// gCtx is canceled once Wait returns, delete the last partial batch with ctx.
	if len(batch) == 0 {
		return nil
	}
	return deleteBatch(ctx, batch)
}
