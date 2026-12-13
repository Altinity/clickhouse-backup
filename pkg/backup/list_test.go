package backup

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"path"
	"strings"
	"testing"

	"github.com/Altinity/clickhouse-backup/v2/pkg/config"
	"github.com/Altinity/clickhouse-backup/v2/pkg/metadata"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

// CollectRemoteBackups silently swallowed GetRemoteBackups errors, so `list remote` printed
// an empty list and exited 0 even when remote storage credentials were broken
func TestListRemotePropagatesError(t *testing.T) {
	cfg := config.DefaultConfig()
	// port 1 is closed, ch.Connect inside GetRemoteBackups shall fail fast
	cfg.ClickHouse.Host = "127.0.0.1"
	cfg.ClickHouse.Port = 1
	cfg.General.RemoteStorage = "azblob"
	b := NewBackuper(cfg)
	// Connect retries forever by design (issue #857), fail on the first Ping error instead of hanging the test
	b.ch.BreakConnectOnError = true

	_, err := b.CollectRemoteBackups(context.Background(), "all")
	require.Error(t, err)

	require.Error(t, b.List("remote", "all", "text"))
	require.Error(t, b.List("", "all", "text"))
}

// captureStdout redirects os.Stdout for the duration of fn and returns everything written to it.
// printLiveTableRows/printBackupSections write directly to os.Stdout (json/yaml/csv/tsv branches)
// or build their own tabwriter around os.Stdout (text branch), so there is no injectable io.Writer.
func captureStdout(t *testing.T, fn func() error) (string, error) {
	t.Helper()
	r, w, err := os.Pipe()
	require.NoError(t, err)
	orig := os.Stdout
	os.Stdout = w
	fnErr := fn()
	require.NoError(t, w.Close())
	os.Stdout = orig
	buf := make([]byte, 0, 4096)
	tmp := make([]byte, 4096)
	for {
		n, readErr := r.Read(tmp)
		buf = append(buf, tmp[:n]...)
		if readErr != nil {
			break
		}
	}
	return string(buf), fnErr
}

func sampleTableRows() []TableRow {
	return []TableRow{
		{Database: "db1", Table: "t1", TotalBytes: 100, Size: "100B", Parts: 2, Disks: []string{"default"}, DisksStr: "default", Skip: false, BackupType: "full"},
		{Database: "db1", Table: "t2", TotalBytes: 200, Size: "200B", Parts: 1, Disks: []string{"default", "s3"}, DisksStr: "default,s3", Skip: true, BackupType: "schema"},
	}
}

func TestPrintLiveTableRows(t *testing.T) {
	t.Run("json", func(t *testing.T) {
		rows := sampleTableRows()
		out, err := captureStdout(t, func() error { return printLiveTableRows(rows, "json") })
		require.NoError(t, err)
		var got []TableRow
		require.NoError(t, json.Unmarshal([]byte(out), &got))
		// DisksStr is `json:"-"`, so it never round-trips; only Disks does.
		want := rows
		for i := range want {
			want[i].DisksStr = ""
		}
		assert.Equal(t, want, got)
	})

	t.Run("yaml", func(t *testing.T) {
		rows := sampleTableRows()
		out, err := captureStdout(t, func() error { return printLiveTableRows(rows, "yaml") })
		require.NoError(t, err)
		var got []TableRow
		require.NoError(t, yaml.Unmarshal([]byte(out), &got))
		// DisksStr is `yaml:"-"`, so it never round-trips; only Disks does.
		want := rows
		for i := range want {
			want[i].DisksStr = ""
		}
		assert.Equal(t, want, got)
	})

	t.Run("csv", func(t *testing.T) {
		rows := sampleTableRows()
		out, err := captureStdout(t, func() error { return printLiveTableRows(rows, "csv") })
		require.NoError(t, err)
		assert.Contains(t, out, "database,table")
		assert.Contains(t, out, "db1,t1")
	})

	t.Run("tsv", func(t *testing.T) {
		rows := sampleTableRows()
		out, err := captureStdout(t, func() error { return printLiveTableRows(rows, "tsv") })
		require.NoError(t, err)
		assert.Contains(t, out, "database\ttable")
		assert.Contains(t, out, "db1\tt1")
	})

	t.Run("text default marker uses BackupType", func(t *testing.T) {
		rows := sampleTableRows()
		out, err := captureStdout(t, func() error { return printLiveTableRows(rows, "text") })
		require.NoError(t, err)
		lines := strings.Split(strings.TrimSpace(out), "\n")
		require.Len(t, lines, 2)
		assert.Contains(t, lines[0], "db1.t1")
		assert.Contains(t, lines[0], "full")
		// second row has Skip=true, so marker must be "skip" even though BackupType is "schema"
		assert.Contains(t, lines[1], "db1.t2")
		assert.Contains(t, lines[1], "skip")
		assert.NotContains(t, lines[1], "schema")
	})

	t.Run("empty format defaults to text", func(t *testing.T) {
		rows := sampleTableRows()
		out, err := captureStdout(t, func() error { return printLiveTableRows(rows, "") })
		require.NoError(t, err)
		assert.Contains(t, out, "db1.t1")
	})

	t.Run("unknown format returns error", func(t *testing.T) {
		out, err := captureStdout(t, func() error { return printLiveTableRows(sampleTableRows(), "xml") })
		require.Error(t, err)
		assert.Contains(t, err.Error(), "unknown format 'xml'")
		assert.Empty(t, out)
	})

	t.Run("no rows still succeeds for every format", func(t *testing.T) {
		for _, format := range []string{"json", "yaml", "csv", "tsv", "text", ""} {
			out, err := captureStdout(t, func() error { return printLiveTableRows(nil, format) })
			require.NoError(t, err, "format=%s", format)
			_ = out
		}
	})
}

func sampleSections() []tableSection {
	return []tableSection{
		{
			BackupName:   "backup2",
			BackupType:   "local",
			TablePattern: "db1.*",
			Rows: []TableRow{
				{Database: "db1", Table: "zz", TotalBytes: 50, Size: "50B", Parts: 1, DisksStr: "default"},
				{Database: "db1", Table: "aa", TotalBytes: 150, Size: "150B", Parts: 3, DisksStr: "default", Skip: true},
			},
		},
	}
}

func TestPrintBackupSections(t *testing.T) {
	t.Run("json single section unwraps to object, not array", func(t *testing.T) {
		out, err := captureStdout(t, func() error { return printBackupSections(sampleSections(), "json") })
		require.NoError(t, err)
		var got InfoResult
		require.NoError(t, json.Unmarshal([]byte(out), &got))
		assert.Equal(t, "backup2", got.BackupName)
		assert.Equal(t, 2, got.TableCount)
		assert.EqualValues(t, 200, got.TotalBytes)
		assert.Equal(t, 4, got.TotalParts)
		// rows must come back sorted by database.table (aa before zz)
		require.Len(t, got.Tables, 2)
		assert.Equal(t, "aa", got.Tables[0].Table)
		assert.Equal(t, "zz", got.Tables[1].Table)
	})

	t.Run("json multiple sections wraps in array", func(t *testing.T) {
		sections := append(sampleSections(), tableSection{BackupName: "backup3", BackupType: "remote"})
		out, err := captureStdout(t, func() error { return printBackupSections(sections, "json") })
		require.NoError(t, err)
		var got []InfoResult
		require.NoError(t, json.Unmarshal([]byte(out), &got))
		assert.Len(t, got, 2)
		assert.Equal(t, "backup2", got[0].BackupName)
		assert.Equal(t, "backup3", got[1].BackupName)
	})

	t.Run("yaml single section unwraps to object", func(t *testing.T) {
		out, err := captureStdout(t, func() error { return printBackupSections(sampleSections(), "yaml") })
		require.NoError(t, err)
		var got InfoResult
		require.NoError(t, yaml.Unmarshal([]byte(out), &got))
		assert.Equal(t, "backup2", got.BackupName)
	})

	t.Run("yaml multiple sections wraps in array", func(t *testing.T) {
		sections := append(sampleSections(), tableSection{BackupName: "backup3", BackupType: "remote"})
		out, err := captureStdout(t, func() error { return printBackupSections(sections, "yaml") })
		require.NoError(t, err)
		var got []InfoResult
		require.NoError(t, yaml.Unmarshal([]byte(out), &got))
		assert.Len(t, got, 2)
	})

	t.Run("csv separates multiple sections with a blank line", func(t *testing.T) {
		sections := append(sampleSections(), tableSection{BackupName: "backup3", BackupType: "remote", Rows: []TableRow{{Database: "d", Table: "t"}}})
		out, err := captureStdout(t, func() error { return printBackupSections(sections, "csv") })
		require.NoError(t, err)
		assert.Contains(t, out, "\n\n")
		assert.Contains(t, out, "database,table")
	})

	t.Run("tsv uses tab delimiter", func(t *testing.T) {
		out, err := captureStdout(t, func() error { return printBackupSections(sampleSections(), "tsv") })
		require.NoError(t, err)
		assert.Contains(t, out, "database\ttable")
	})

	t.Run("text renders header, filter, sorted rows and TOTAL", func(t *testing.T) {
		out, err := captureStdout(t, func() error { return printBackupSections(sampleSections(), "text") })
		require.NoError(t, err)
		assert.Contains(t, out, "Backup:")
		assert.Contains(t, out, "backup2")
		assert.Contains(t, out, "local")
		assert.Contains(t, out, "Filter:")
		assert.Contains(t, out, "db1.*")
		assert.Contains(t, out, "TOTAL (2 tables)")
		aaIdx := strings.Index(out, "db1.aa")
		zzIdx := strings.Index(out, "db1.zz")
		require.NotEqual(t, -1, aaIdx)
		require.NotEqual(t, -1, zzIdx)
		assert.Less(t, aaIdx, zzIdx, "rows must be sorted by database.table")
		assert.Contains(t, out, "skip")
	})

	t.Run("text with no tables prints (no tables) placeholder", func(t *testing.T) {
		sections := []tableSection{{BackupName: "empty-backup", BackupType: "local"}}
		out, err := captureStdout(t, func() error { return printBackupSections(sections, "text") })
		require.NoError(t, err)
		assert.Contains(t, out, "(no tables)")
		assert.NotContains(t, out, "TOTAL")
	})

	t.Run("text without table pattern omits Filter line", func(t *testing.T) {
		sections := []tableSection{{BackupName: "b", BackupType: "local", Rows: []TableRow{{Database: "d", Table: "t"}}}}
		out, err := captureStdout(t, func() error { return printBackupSections(sections, "text") })
		require.NoError(t, err)
		assert.NotContains(t, out, "Filter:")
	})

	t.Run("text separates multiple sections with a blank line", func(t *testing.T) {
		sections := append(sampleSections(), tableSection{BackupName: "backup3", BackupType: "remote", Rows: []TableRow{{Database: "d", Table: "t"}}})
		out, err := captureStdout(t, func() error { return printBackupSections(sections, "text") })
		require.NoError(t, err)
		assert.Contains(t, out, "backup2")
		assert.Contains(t, out, "backup3")
	})

	t.Run("unknown format returns error", func(t *testing.T) {
		out, err := captureStdout(t, func() error { return printBackupSections(sampleSections(), "xml") })
		require.Error(t, err)
		assert.Contains(t, err.Error(), "unknown format 'xml'")
		assert.Empty(t, out)
	})

	t.Run("no sections still succeeds for every format", func(t *testing.T) {
		for _, format := range []string{"json", "yaml", "csv", "tsv", "text", ""} {
			_, err := captureStdout(t, func() error { return printBackupSections(nil, format) })
			require.NoError(t, err, "format=%s", format)
		}
	})
}

func TestSortTableRows(t *testing.T) {
	rows := []TableRow{
		{Database: "b", Table: "a"},
		{Database: "a", Table: "z"},
		{Database: "a", Table: "a"},
	}
	sortTableRows(rows)
	assert.Equal(t, "a", rows[0].Database)
	assert.Equal(t, "a", rows[0].Table)
	assert.Equal(t, "a", rows[1].Database)
	assert.Equal(t, "z", rows[1].Table)
	assert.Equal(t, "b", rows[2].Database)
}

func TestFilterSkippedRows(t *testing.T) {
	rows := []TableRow{
		{Database: "db", Table: "keep", Skip: false},
		{Database: "db", Table: "drop", Skip: true},
	}
	filtered := filterSkippedRows(rows)
	require.Len(t, filtered, 1)
	assert.Equal(t, "keep", filtered[0].Table)
}

func TestBuildInfoResults(t *testing.T) {
	sections := sampleSections()
	results := buildInfoResults(sections)
	require.Len(t, results, 1)
	assert.Equal(t, "backup2", results[0].BackupName)
	assert.Equal(t, "local", results[0].BackupType)
	assert.Equal(t, "db1.*", results[0].TablePattern)
	assert.Equal(t, 2, results[0].TableCount)
	assert.EqualValues(t, 200, results[0].TotalBytes)
	assert.Equal(t, "200B", results[0].TotalSize)
	assert.Equal(t, 4, results[0].TotalParts)
}

// https://github.com/Altinity/clickhouse-backup/issues/1688
func TestTableEngineFromQuery(t *testing.T) {
	cases := map[string]string{
		"CREATE TABLE db.t (id UInt64) ENGINE = MergeTree ORDER BY id": "MergeTree",
		"CREATE TABLE db.t UUID '00000000-0000-0000-0000-000000000001' (id UInt64) ENGINE=ReplicatedMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}') ORDER BY id": "ReplicatedMergeTree",
		"CREATE TABLE db.t (id UInt64) ENGINE = ReplicatedReplacingMergeTree ORDER BY id":                                                                                                "ReplicatedReplacingMergeTree",
		"ATTACH TABLE db.t (id UInt64) ENGINE = Distributed('cluster', 'db', 't', rand())":                                                                                               "Distributed",
		"CREATE TABLE db.t (s String DEFAULT 'x') ENGINE = Kafka SETTINGS kafka_broker_list = 'kafka:9092'":                                                                              "Kafka",
		"CREATE MATERIALIZED VIEW db.mv ENGINE = MergeTree ORDER BY id AS SELECT id FROM db.t":                                                                                           "MaterializedView",
		"CREATE MATERIALIZED VIEW db.mv TO db.dst AS SELECT id FROM db.t":                                                                                                                "MaterializedView",
		"CREATE OR REPLACE VIEW db.v AS SELECT 1":                                                                                                                                        "View",
		"CREATE LIVE VIEW db.lv AS SELECT 1":                                                                                                                                             "LiveView",
		"CREATE WINDOW VIEW db.wv ENGINE = Memory AS SELECT 1":                                                                                                                           "WindowView",
		"CREATE DICTIONARY db.d (id UInt64) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 't')) LAYOUT(FLAT()) LIFETIME(0)":                                                                     "Dictionary",
		"CREATE TABLE db.t AS db.other":                                                                                                                                                  "unknown",
		"":                                                                                                                                                                               "unknown",
	}
	for query, expected := range cases {
		assert.Equal(t, expected, tableEngineFromQuery(query), query)
	}
}

// sharded is absent for non replicated tables in JSON and empty in CSV
func TestTableRowSharded(t *testing.T) {
	sharded := false
	rows := []TableRow{
		{Database: "db1", Table: "replicated", Engine: "ReplicatedMergeTree", Sharded: &sharded, Disks: []string{}},
		{Database: "db1", Table: "local", Engine: "MergeTree", Disks: []string{}},
	}
	data, err := json.Marshal(rows)
	require.NoError(t, err)
	var got []map[string]interface{}
	require.NoError(t, json.Unmarshal(data, &got))
	assert.Equal(t, "ReplicatedMergeTree", got[0]["engine"])
	assert.Equal(t, false, got[0]["sharded"])
	assert.Equal(t, "MergeTree", got[1]["engine"])
	assert.NotContains(t, got[1], "sharded")

	out, err := captureStdout(t, func() error { return printLiveTableRows(rows, "csv") })
	require.NoError(t, err)
	lines := strings.Split(strings.TrimSpace(out), "\n")
	require.Len(t, lines, 3)
	assert.True(t, strings.HasPrefix(lines[0], "database,table,engine,sharded,"), lines[0])
	assert.True(t, strings.HasPrefix(lines[1], "db1,replicated,ReplicatedMergeTree,false,"), lines[1])
	assert.True(t, strings.HasPrefix(lines[2], "db1,local,MergeTree,,"), lines[2])
}

// a table without readable metadata is still listed with engine "unknown", the warnings are kept for system.backup_actions,
// an embedded ON CLUSTER backup takes the metadata of the first shards/N/replicas/M where it exists, issue 1688
func TestCollectTablesFromBackupMetadata(t *testing.T) {
	b := NewBackuper(config.DefaultConfig())
	tm := func(query string, size int64, parts ...string) *metadata.TableMetadata {
		result := &metadata.TableMetadata{Database: "db", Table: "local", Query: query, TotalBytes: uint64(size), Size: map[string]int64{"default": size}, Parts: map[string][]metadata.Part{"default": {}}}
		for _, part := range parts {
			result.Parts["default"] = append(result.Parts["default"], metadata.Part{Name: part})
		}
		return result
	}
	byPrefix := map[string]map[string]*metadata.TableMetadata{
		"shards/1/replicas/1": {"local": tm("CREATE TABLE db.local (id UInt64) ENGINE = MergeTree ORDER BY id", 10, "all_1_1_0")},
		"shards/2/replicas/1": {"local": tm("CREATE TABLE db.local (id UInt64) ENGINE = MergeTree ORDER BY id", 5, "all_1_1_0", "all_2_2_0")},
	}
	read := func(prefix string, title metadata.TableTitle) (*metadata.TableMetadata, error, error) {
		if result, exists := byPrefix[prefix][title.Table]; exists {
			return result, nil, nil
		}
		return nil, errors.Wrap(errors.New("no such file"), "can't load table metadata, skipping size/parts"), nil
	}
	rows, err := b.collectTablesFromBackupMetadata(context.Background(), []metadata.TableTitle{{Database: "db", Table: "local"}, {Database: "db", Table: "lost"}}, []string{"shards/1/replicas/1", "shards/2/replicas/1"}, false, false, read, nil)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	assert.Equal(t, "MergeTree", rows[0].Engine)
	assert.Equal(t, uint64(10), rows[0].TotalBytes)
	assert.Equal(t, 1, rows[0].Parts)
	assert.Equal(t, TableRow{Database: "db", Table: "lost", Engine: "unknown", Disks: []string{}}, rows[1])
	assert.Equal(t, []string{
		"db.lost (shards/1/replicas/1): can't load table metadata, skipping size/parts: no such file",
		"db.lost (shards/2/replicas/1): can't load table metadata, skipping size/parts: no such file",
	}, b.tablesWarnings)

	// the flat layout has one empty prefix, the warning has no prefix
	b.tablesWarnings = nil
	_, err = b.collectTablesFromBackupMetadata(context.Background(), []metadata.TableTitle{{Database: "db", Table: "lost"}}, []string{""}, false, false, read, nil)
	require.NoError(t, err)
	assert.Equal(t, []string{"db.lost: can't load table metadata, skipping size/parts: no such file"}, b.tablesWarnings)

	// an unreadable .backup lists the tables of an embedded ON CLUSTER backup without parts and sizes
	b.tablesWarnings = nil
	rows, err = b.collectTablesFromBackupMetadata(context.Background(), []metadata.TableTitle{{Database: "db", Table: "local"}}, []string{"shards/1/replicas/1"}, false, false, read, func() (io.ReadCloser, error) {
		return nil, errors.New("not found")
	})
	require.NoError(t, err)
	require.Len(t, rows, 1)
	assert.Equal(t, "MergeTree", rows[0].Engine)
	assert.Equal(t, 0, rows[0].Parts)
	assert.Equal(t, uint64(0), rows[0].TotalBytes)
	assert.Equal(t, []string{"can't read .backup of embedded ON CLUSTER backup, skipping size/parts: not found"}, b.tablesWarnings)
}

// BACKUP ON CLUSTER of 2 shards x 1 replica, tables_1688_global has one zookeeper path on both shards, tables_1688_sharded
// has a zookeeper path per shard and its part of shard 1 has the same content as the part of tables_1688_global,
// so ClickHouse stores it once and references it by <data_file>, the parts are counted the way RESTORE inserts them, issue 1688
const embeddedClusterManifestXML = `<?xml version="1.0"?>
<config>
    <version>1</version>
    <contents>
        <file><name>shards/1/replicas/1/metadata/default/tables_1688_global.sql</name><size>200</size><checksum>a</checksum></file>
        <file><name>shards/1/replicas/1/data/default/tables_1688_global/all_0_0_0/data.bin</name><size>100</size><checksum>b</checksum></file>
        <file><name>shards/1/replicas/1/data/default/tables_1688_global/all_0_0_0/checksums.txt</name><size>10</size><checksum>c</checksum></file>
        <file><name>shards/2/replicas/1/data/default/tables_1688_global/all_0_0_0/data.bin</name><size>100</size><checksum>b</checksum><data_file>shards/1/replicas/1/data/default/tables_1688_global/all_0_0_0/data.bin</data_file></file>
        <file><name>shards/2/replicas/1/data/default/tables_1688_global/all_0_0_0/checksums.txt</name><size>10</size><checksum>c</checksum><data_file>shards/1/replicas/1/data/default/tables_1688_global/all_0_0_0/checksums.txt</data_file></file>
        <file><name>shards/1/replicas/1/data/default/tables_1688_sharded/all_0_0_0/data.bin</name><size>100</size><checksum>b</checksum><data_file>shards/1/replicas/1/data/default/tables_1688_global/all_0_0_0/data.bin</data_file></file>
        <file><name>shards/1/replicas/1/data/default/tables_1688_sharded/mutations/0000000001.txt</name><size>50</size><checksum>m</checksum></file>
        <file><name>shards/2/replicas/1/data/default/tables_1688_sharded/all_0_0_0/data.bin</name><size>70</size><checksum>d</checksum></file>
        <file><name>shards/1/replicas/1/data/default/tables_1688_local/all_1_1_0/data.bin</name><size>30</size><checksum>e</checksum></file>
        <file><name>shards/2/replicas/1/data/default/tables_1688_local/all_1_1_0/data.bin</name><size>30</size><checksum>e</checksum><data_file>shards/1/replicas/1/data/default/tables_1688_local/all_1_1_0/data.bin</data_file></file>
        <file><name>shards/1/replicas/1/data/default/other/all_1_1_0/data.bin</name><size>1</size><checksum>f</checksum></file>
    </contents>
</config>
`

func TestApplyEmbeddedClusterManifest(t *testing.T) {
	b := NewBackuper(config.DefaultConfig())
	tables := ListOfTables{
		{Database: "default", Table: "tables_1688_global", Query: "CREATE TABLE default.tables_1688_global (id UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/g', '{replica}') ORDER BY id", Parts: map[string][]metadata.Part{"default": {}}},
		{Database: "default", Table: "tables_1688_sharded", Query: "CREATE TABLE default.tables_1688_sharded (id UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/s_{shard2}', '{replica}') ORDER BY id", Parts: map[string][]metadata.Part{"default": {}}},
		{Database: "default", Table: "tables_1688_local", Query: "CREATE TABLE default.tables_1688_local (id UInt64) ENGINE = MergeTree ORDER BY id", Parts: map[string][]metadata.Part{"default": {}}},
	}
	nonSharded, sharded := false, true
	rows := []TableRow{
		{Database: "default", Table: "tables_1688_global", Sharded: &nonSharded},
		{Database: "default", Table: "tables_1688_sharded", Sharded: &sharded},
		{Database: "default", Table: "tables_1688_local"},
	}
	require.NoError(t, b.applyEmbeddedClusterManifest(rows, tables, true, false, func() (io.ReadCloser, error) {
		return io.NopCloser(strings.NewReader(embeddedClusterManifestXML)), nil
	}))
	assert.Empty(t, b.tablesWarnings)
	summary := map[string][3]interface{}{}
	for _, row := range rows {
		summary[row.Table] = [3]interface{}{row.Parts, row.TotalBytes, row.Sharded}
	}
	assert.Equal(t, map[string][3]interface{}{
		"tables_1688_global":  {1, uint64(110), &nonSharded},
		"tables_1688_sharded": {2, uint64(170), &sharded},
		"tables_1688_local":   {2, uint64(60), (*bool)(nil)},
	}, summary)
	assert.Equal(t, "ReplicatedMergeTree", rows[1].Engine)
	assert.Equal(t, []string{"default"}, rows[1].Disks)
	require.Len(t, rows[1].PartsList, 2)
	assert.Equal(t, "all_0_0_0", rows[1].PartsList[0].Name)
}

func TestLocalEmbeddedClusterPrefixes(t *testing.T) {
	dir := t.TempDir()
	for _, prefix := range []string{"shards/1/replicas/1", "shards/1/replicas/2", "shards/2/replicas/1"} {
		require.NoError(t, os.MkdirAll(path.Join(dir, prefix, "metadata"), 0o755))
	}
	prefixes, err := localEmbeddedClusterPrefixes(dir)
	require.NoError(t, err)
	assert.Equal(t, []string{"shards/1/replicas/1", "shards/1/replicas/2", "shards/2/replicas/1"}, prefixes)
}

// text format shows ENGINE and sharded/non-sharded of Replicated* tables in FLAGS, issue 1688
func TestTextEngineAndShardedFlags(t *testing.T) {
	sharded, nonSharded := true, false
	sections := []tableSection{{BackupName: "b", BackupType: "remote", Rows: []TableRow{
		{Database: "db", Table: "r1", Engine: "ReplicatedMergeTree", Sharded: &sharded, Size: "1B", TotalBytes: 1, Parts: 1, DisksStr: "default"},
		{Database: "db", Table: "r2", Engine: "ReplicatedMergeTree", Sharded: &nonSharded, Size: "1B", TotalBytes: 1, Parts: 1, DisksStr: "default"},
		{Database: "db", Table: "v", Engine: "View", Skip: true},
	}}}
	out, err := captureStdout(t, func() error { return printBackupSections(sections, "text") })
	require.NoError(t, err)
	fields := map[string][]string{}
	for _, line := range strings.Split(out, "\n") {
		f := strings.Fields(line)
		if len(f) > 0 {
			fields[f[0]] = f
		}
	}
	assert.Equal(t, []string{"TABLE", "ENGINE", "SIZE", "PARTS", "DISKS", "FLAGS"}, fields["TABLE"])
	assert.Equal(t, []string{"db.r1", "ReplicatedMergeTree", "1B", "1", "default", "sharded"}, fields["db.r1"])
	assert.Equal(t, []string{"db.r2", "ReplicatedMergeTree", "1B", "1", "default", "non-sharded"}, fields["db.r2"])
	assert.Equal(t, []string{"db.v", "View", "0", "skip"}, fields["db.v"])
	assert.Contains(t, out, "TOTAL (3 tables)")

	out, err = captureStdout(t, func() error {
		return printLiveTableRows([]TableRow{{Database: "db", Table: "t", Engine: "MergeTree", Size: "1B", Parts: 1, DisksStr: "default", BackupType: "full"}}, "text")
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"db.t", "MergeTree", "1B", "1", "default", "full"}, strings.Fields(out))
}
