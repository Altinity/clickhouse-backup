package backup

import (
	"testing"

	"github.com/Altinity/clickhouse-backup/v2/pkg/config"
	"github.com/Altinity/clickhouse-backup/v2/pkg/metadata"

	"github.com/stretchr/testify/assert"
)

// TestSkipTablesByEngine reproduces https://github.com/Altinity/clickhouse-backup
// where exactly one table escaped SkipTableEngines filtering when two skippable
// tables ended up adjacent at the head of the list after Sort: removing result[0]
// shifted result[1] into index 0, but the `if i > 0` guard prevented re-checking it.
func TestSkipTablesByEngine(t *testing.T) {
	iceberg := func(db, table string) *metadata.TableMetadata {
		return &metadata.TableMetadata{
			Database: db,
			Table:    table,
			Query:    "CREATE TABLE " + db + ".`" + table + "` (`id` Nullable(Int32)) ENGINE = Iceberg('s3://bucket/path')",
		}
	}
	mergeTree := func(db, table string) *metadata.TableMetadata {
		return &metadata.TableMetadata{
			Database: db,
			Table:    table,
			Query:    "CREATE TABLE " + db + ".`" + table + "` (`id` Int32) ENGINE = MergeTree ORDER BY id",
		}
	}

	b := &Backuper{cfg: &config.Config{}}
	b.cfg.ClickHouse.SkipTableEngines = []string{"IceBerg"}

	// Two Iceberg tables adjacent at the start triggered the off-by-one: the second survived.
	result := ListOfTables{
		iceberg("provisioning_iceberg", "provisioning_dbo.dataeventtype"),
		iceberg("provisioning_iceberg", "provisioning_rptsched.reportschedulingeventtype"),
		mergeTree("default", "events"),
		iceberg("provisioning_iceberg", "provisioning_dbo.trackingtagtype"),
	}
	partitionNames := map[metadata.TableTitle][]string{
		{Database: "provisioning_iceberg", Table: "provisioning_dbo.dataeventtype"}:                  {"p1"},
		{Database: "provisioning_iceberg", Table: "provisioning_rptsched.reportschedulingeventtype"}: {"p2"},
	}

	result = b.skipTablesByEngine(result, partitionNames)

	for _, tbl := range result {
		assert.NotContains(t, tbl.Query, "ENGINE = Iceberg", "Iceberg table `%s`.`%s` was not skipped", tbl.Database, tbl.Table)
	}
	assert.Len(t, result, 1, "only the MergeTree table must remain")
	assert.Equal(t, "events", result[0].Table)
	assert.Empty(t, partitionNames, "partition names of skipped tables must be removed")
}

// TestSkipTablesByEngineWholeName checks that an engine name in SkipTableEngines doesn't match longer engine names,
// `create` compares the whole name in GetTables, upload, download and restore must do the same.
func TestSkipTablesByEngineWholeName(t *testing.T) {
	testCases := []struct {
		skip     string
		engine   string
		expected bool
	}{
		{"Merge", "MergeTree ORDER BY id", false},
		{"Merge", "MergeTree() ORDER BY id", false},
		{"Merge", "Merge('db', '^t')", true},
		{"merge", "Merge('db', '^t')", true},
		{"S3", "S3Queue('http://minio:9000/bucket/*', 'CSV')", false},
		{"S3", "S3('http://minio:9000/bucket/*', 'CSV')", true},
		{"MergeTree", "MergeTree ORDER BY id", true},
		{"MergeTree", "MergeTree\nORDER BY id", true},
		{"Memory", "Memory", true},
	}
	for _, tc := range testCases {
		b := &Backuper{cfg: &config.Config{}}
		b.cfg.ClickHouse.SkipTableEngines = []string{tc.skip}
		table := metadata.TableMetadata{Database: "db", Table: "t", Query: "CREATE TABLE db.t (`id` UInt64) ENGINE = " + tc.engine}
		assert.Equal(t, tc.expected, b.shouldSkipByTableEngine(table), "skip %s, engine %s", tc.skip, tc.engine)
	}
}

// TestAddTableToListIfNotExistsOrEnrichQueryAndParts covers the O(1) index-based dedup/enrich:
// the .sql file (carrying Query) and the .json file (carrying Parts) of the same embedded table
// must merge into a single entry, non-empty fields must never be overwritten, and the tableIndex
// must keep pointing at the right slice position across multiple distinct tables.
func TestAddTableToListIfNotExistsOrEnrichQueryAndParts(t *testing.T) {
	result := ListOfTables{}
	tableIndex := make(map[metadata.TableTitle]int)

	// first file for db.t1 carries only Parts (json)
	result = addTableToListIfNotExistsOrEnrichQueryAndParts(result, tableIndex, metadata.TableMetadata{
		Database: "db", Table: "t1",
		Parts: map[string][]metadata.Part{"default": {{Name: "p1"}}},
	})
	// an unrelated table in between, to verify index correctness
	result = addTableToListIfNotExistsOrEnrichQueryAndParts(result, tableIndex, metadata.TableMetadata{
		Database: "db", Table: "t2", Query: "CREATE TABLE db.t2 ...",
	})
	// second file for db.t1 carries only Query (sql) -> must enrich the existing entry, not append
	result = addTableToListIfNotExistsOrEnrichQueryAndParts(result, tableIndex, metadata.TableMetadata{
		Database: "db", Table: "t1", Query: "CREATE TABLE db.t1 ...",
	})

	assert.Len(t, result, 2, "same db.table must not be duplicated")
	assert.Equal(t, 0, tableIndex[metadata.TableTitle{Database: "db", Table: "t1"}])
	assert.Equal(t, 1, tableIndex[metadata.TableTitle{Database: "db", Table: "t2"}])
	assert.Equal(t, "CREATE TABLE db.t1 ...", result[0].Query, "Query must be enriched from the .sql file")
	assert.Len(t, result[0].Parts, 1, "Parts from the .json file must be preserved")

	// a further file with a different Query/Parts must NOT overwrite already-populated fields
	result = addTableToListIfNotExistsOrEnrichQueryAndParts(result, tableIndex, metadata.TableMetadata{
		Database: "db", Table: "t1", Query: "SHOULD NOT WIN",
		Parts: map[string][]metadata.Part{"other": {{Name: "p2"}}},
	})
	assert.Len(t, result, 2)
	assert.Equal(t, "CREATE TABLE db.t1 ...", result[0].Query, "non-empty Query must not be overwritten")
	assert.Contains(t, result[0].Parts, "default", "non-empty Parts must not be overwritten")
	assert.NotContains(t, result[0].Parts, "other")
}

// TestChangeTableQueryToAdjustDatabaseMappingPreservesOrigin verifies that rewriting the
// in-memory table list for restore-database-mapping records the backup-side name in
// OriginalDatabase before Database is overwritten with the target. The embedded RESTORE path
// relies on this to build `RESTORE TABLE <origin> AS <target>`.
func TestChangeTableQueryToAdjustDatabaseMappingPreservesOrigin(t *testing.T) {
	tables := ListOfTables{
		{Database: "default", Table: "synth_events",
			Query: "CREATE TABLE default.synth_events (id UInt64) ENGINE=MergeTree ORDER BY id"},
	}
	err := changeTableQueryToAdjustDatabaseMapping(&tables, map[string]string{"default": "restore_test"})
	assert.NoError(t, err)
	assert.Equal(t, "restore_test", tables[0].Database, "Database must be rewritten to the target")
	assert.Equal(t, "synth_events", tables[0].Table, "Table name is unchanged by database mapping")
	assert.Equal(t, "default", tables[0].OriginalDatabase, "OriginalDatabase must hold the backup-side name")
	assert.Equal(t, "synth_events", tables[0].OriginalTable, "OriginalTable must hold the backup-side name")
}

// TestChangeTableQueryToAdjustTableMappingPreservesOrigin covers the table-mapping variant.
func TestChangeTableQueryToAdjustTableMappingPreservesOrigin(t *testing.T) {
	tables := ListOfTables{
		{Database: "default", Table: "synth_events",
			Query: "CREATE TABLE default.synth_events (id UInt64) ENGINE=MergeTree ORDER BY id"},
	}
	err := changeTableQueryToAdjustTableMapping(&tables, map[string]string{"default.synth_events": "restore_test.events_copy"})
	assert.NoError(t, err)
	assert.Equal(t, "restore_test", tables[0].Database)
	assert.Equal(t, "events_copy", tables[0].Table)
	assert.Equal(t, "default", tables[0].OriginalDatabase, "OriginalDatabase must hold the backup-side name")
	assert.Equal(t, "synth_events", tables[0].OriginalTable, "OriginalTable must hold the backup-side name")
}

// TestEmbeddedRestoreObjectSQL is the core of the code:605 fix: embedded RESTORE must address
// the object by its original (backup-side) name and rename it to the target with AS.
func TestEmbeddedRestoreObjectSQL(t *testing.T) {
	cases := []struct {
		name string
		kind string
		tm   *metadata.TableMetadata
		want string
	}{
		{
			name: "no mapping",
			kind: "TABLE",
			tm:   &metadata.TableMetadata{Database: "default", Table: "synth_events"},
			want: "TABLE `default`.`synth_events`",
		},
		{
			name: "database mapping",
			kind: "TABLE",
			tm:   &metadata.TableMetadata{Database: "restore_test", Table: "synth_events", OriginalDatabase: "default", OriginalTable: "synth_events"},
			want: "TABLE `default`.`synth_events` AS `restore_test`.`synth_events`",
		},
		{
			name: "table mapping (db + table)",
			kind: "TABLE",
			tm:   &metadata.TableMetadata{Database: "restore_test", Table: "events_copy", OriginalDatabase: "default", OriginalTable: "synth_events"},
			want: "TABLE `default`.`synth_events` AS `restore_test`.`events_copy`",
		},
		{
			name: "dictionary with database mapping",
			kind: "DICTIONARY",
			tm:   &metadata.TableMetadata{Database: "restore_test", Table: "dict_x", OriginalDatabase: "demo_src", OriginalTable: "dict_x"},
			want: "DICTIONARY `demo_src`.`dict_x` AS `restore_test`.`dict_x`",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, embeddedRestoreObjectSQL(tc.kind, tc.tm))
		})
	}
}
