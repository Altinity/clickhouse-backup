package backup

import (
	"archive/tar"
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Altinity/clickhouse-backup/v2/pkg/clickhouse"
	"github.com/Altinity/clickhouse-backup/v2/pkg/common"
	"github.com/Altinity/clickhouse-backup/v2/pkg/config"
	"github.com/Altinity/clickhouse-backup/v2/pkg/metadata"
	"github.com/Altinity/clickhouse-backup/v2/pkg/storage"

	"github.com/rs/zerolog/log"
	"github.com/stretchr/testify/require"
)

// requiredMetadataCountingMock counts GetFileReader calls per remote key
type requiredMetadataCountingMock struct {
	*rebaseRemoteMock
	readsMu sync.Mutex
	reads   map[string]int
}

func (m *requiredMetadataCountingMock) GetFileReader(ctx context.Context, key string) (io.ReadCloser, error) {
	m.readsMu.Lock()
	m.reads[key]++
	m.readsMu.Unlock()
	return m.rebaseRemoteMock.GetFileReader(ctx, key)
}

func (m *requiredMetadataCountingMock) GetFileReaderWithLocalPath(ctx context.Context, key, _ string, _ int64) (io.ReadCloser, error) {
	return m.GetFileReader(ctx, key)
}

func (m *requiredMetadataCountingMock) readsOf(key string) int {
	m.readsMu.Lock()
	defer m.readsMu.Unlock()
	return m.reads[key]
}

const requiredMetadataTestParts = 10

// newRequiredMetadataChain - `full` <- `inc1` <- `inc2` <- `inc3`, all parts live in `full` and are required in
// every increment, so each part of `inc3` is resolved through the whole chain
func newRequiredMetadataChain(t *testing.T) (*Backuper, *requiredMetadataCountingMock, *metadata.BackupMetadata, *metadata.TableMetadata, []clickhouse.Disk) {
	cfg := config.DefaultConfig()
	cfg.General.RemoteStorage = "s3"
	cfg.General.RetriesOnFailure = 1
	cfg.General.RetriesDuration = time.Millisecond
	cfg.General.DownloadConcurrency = 4
	cfg.S3.CompressionFormat = "tar"
	b := NewBackuper(cfg)
	var err error
	b.dst, err = storage.NewBackupDestination(context.Background(), cfg, &clickhouse.ClickHouse{}, "")
	require.NoError(t, err)
	// unique Kind per test: BackupList caches metadata in os.TempDir() keyed by Kind()
	kind := "required-metadata-unit-" + strings.ReplaceAll(t.Name(), "/", "_")
	mock := &requiredMetadataCountingMock{
		rebaseRemoteMock: &rebaseRemoteMock{kind: kind, files: map[string][]byte{}, errs: map[string]error{}, copied: map[string]string{}},
		reads:            map[string]int{},
	}
	t.Cleanup(func() {
		_ = os.Remove(path.Join(os.TempDir(), fmt.Sprintf(".clickhouse-backup-metadata.cache.%s", kind)))
	})
	b.dst.RemoteStorage = mock
	dataPath := t.TempDir()
	b.DefaultDataPath = dataPath
	b.DiskToPathMap = map[string]string{rebaseTestDisk: dataPath}
	disks := []clickhouse.Disk{{Name: rebaseTestDisk, Path: dataPath, Type: "local"}}

	f := &rebaseFixture{mock: mock.rebaseRemoteMock}
	tableTitle := metadata.TableTitle{Database: rebaseTestDB, Table: rebaseTestTable}
	var inc3 *metadata.BackupMetadata
	var inc3Table *metadata.TableMetadata
	requiredBackup := ""
	for _, name := range []string{"full", "inc1", "inc2", "inc3"} {
		bm := &metadata.BackupMetadata{
			BackupName:     name,
			RequiredBackup: requiredBackup,
			DataFormat:     "tar",
			DiskTypes:      map[string]string{rebaseTestDisk: "local"},
			Tables:         []metadata.TableTitle{tableTitle},
		}
		tm := &metadata.TableMetadata{Database: rebaseTestDB, Table: rebaseTestTable, Parts: map[string][]metadata.Part{}}
		for i := 1; i <= requiredMetadataTestParts; i++ {
			partName := fmt.Sprintf("all_%d_%d_0", i, i)
			tm.Parts[rebaseTestDisk] = append(tm.Parts[rebaseTestDisk], metadata.Part{Name: partName, Required: name != "full"})
			if name == "full" {
				var archive bytes.Buffer
				writer := tar.NewWriter(&archive)
				body := []byte("data-" + partName)
				require.NoError(t, writer.WriteHeader(&tar.Header{Name: path.Join(partName, "data.bin"), Mode: 0600, Size: int64(len(body))}))
				_, err = writer.Write(body)
				require.NoError(t, err)
				require.NoError(t, writer.Close())
				f.mock.files[rebaseArchiveKey(name, partName)] = archive.Bytes()
			}
		}
		f.putBackupMeta(t, bm)
		f.putTableMeta(t, name, tm)
		requiredBackup = name
		inc3, inc3Table = bm, tm
	}
	return b, mock, inc3, inc3Table, disks
}

// requireRequiredMetadataReadsBoundedByChainDepth - every required backup metadata must be read once per
// table operation, not once per inherited part
func requireRequiredMetadataReadsBoundedByChainDepth(t *testing.T, mock *requiredMetadataCountingMock) {
	tableReads := map[string]int{}
	backupReads := map[string]int{}
	for _, name := range []string{"full", "inc1", "inc2"} {
		tableReads[name] = mock.readsOf(rebaseTableMetaKey(name))
		backupReads[name] = mock.readsOf(path.Join(name, "metadata.json"))
	}
	t.Logf("table metadata reads: %v, backup metadata reads: %v", tableReads, backupReads)
	require.Equal(t, map[string]int{"full": 1, "inc1": 1, "inc2": 1}, tableReads, "table metadata reads")
	require.Equal(t, map[string]int{"full": 1, "inc1": 1, "inc2": 1}, backupReads, "backup metadata reads")
}

func TestDownloadDiffPartsReadsRequiredMetadataOncePerBackup(t *testing.T) {
	b, mock, inc3, inc3Table, disks := newRequiredMetadataChain(t)
	dbAndTableDir := path.Join(common.TablePathEncode(rebaseTestDB), common.TablePathEncode(rebaseTestTable))
	_, err := b.downloadDiffParts(context.Background(), *inc3, *inc3Table, dbAndTableDir, disks, false, nil)
	require.NoError(t, err)
	for _, part := range inc3Table.Parts[rebaseTestDisk] {
		_, statErr := os.Stat(path.Join(b.DefaultDataPath, "backup", "inc3", "shadow", dbAndTableDir, rebaseTestDisk, part.Name, "data.bin"))
		require.NoError(t, statErr)
	}
	requireRequiredMetadataReadsBoundedByChainDepth(t, mock)
}

func TestPrepareRequiredPartsForRestoreReadsRequiredMetadataOncePerBackup(t *testing.T) {
	b, mock, inc3, inc3Table, disks := newRequiredMetadataChain(t)
	require.NoError(t, b.prepareRequiredPartsForRestore(context.Background(), inc3.BackupName, *inc3, *inc3Table, b.DiskToPathMap, disks))
	dbAndTableDir := path.Join(common.TablePathEncode(rebaseTestDB), common.TablePathEncode(rebaseTestTable))
	for _, part := range inc3Table.Parts[rebaseTestDisk] {
		_, statErr := os.Stat(path.Join(b.DefaultDataPath, "backup", "inc3", "shadow", dbAndTableDir, rebaseTestDisk, part.Name, "data.bin"))
		require.NoError(t, statErr)
	}
	requireRequiredMetadataReadsBoundedByChainDepth(t, mock)
}

func TestFindObjectDiskPartRecursiveReadsRequiredMetadataOncePerBackup(t *testing.T) {
	b, mock, inc3, inc3Table, _ := newRequiredMetadataChain(t)
	requiredMetadata := newRequiredMetadataCache()
	var wg sync.WaitGroup
	for _, part := range inc3Table.Parts[rebaseTestDisk] {
		wg.Add(1)
		go func(part metadata.Part) {
			defer wg.Done()
			srcBackupName, srcDiskName, err := b.findObjectDiskPartRecursive(context.Background(), *inc3, *inc3Table, part, rebaseTestDisk, requiredMetadata, log.Logger)
			require.NoError(t, err)
			require.Equal(t, "full", srcBackupName)
			require.Equal(t, rebaseTestDisk, srcDiskName)
		}(part)
	}
	wg.Wait()
	requireRequiredMetadataReadsBoundedByChainDepth(t, mock)
}
