package backup

import (
	"context"
	"encoding/json"
	"os"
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

// a table without readable metadata is still listed with engine "unknown", the warning is kept for system.backup_actions, issue 1688
func TestTableRowWithoutMetadata(t *testing.T) {
	b := NewBackuper(config.DefaultConfig())
	row := b.tableRowWithoutMetadata(metadata.TableTitle{Database: "db", Table: "t"}, "can't load table metadata, skipping size/parts", errors.New("no such file"))
	assert.Equal(t, TableRow{Database: "db", Table: "t", Engine: "unknown", Disks: []string{}}, row)
	assert.Equal(t, []string{"db.t: can't load table metadata, skipping size/parts: no such file"}, b.tablesWarnings)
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
