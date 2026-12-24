package backup

import (
	"context"
	"fmt"
	"os"
	"testing"

	"github.com/Altinity/clickhouse-backup/v2/pkg/clickhouse"
	"github.com/Altinity/clickhouse-backup/v2/pkg/config"
	"github.com/Altinity/clickhouse-backup/v2/pkg/metadata"
	"github.com/stretchr/testify/assert"
)

func TestDetectRBACObject(t *testing.T) {
	b := &Backuper{} // Create an instance of Backuper for testing

	testCases := []struct {
		inputSQL     string
		expectedKind string
		expectedName string
		expectedErr  error
	}{
		{
			inputSQL:     "ATTACH ROLE `admin`",
			expectedKind: "ROLE",
			expectedName: "admin",
			expectedErr:  nil,
		},
		{
			inputSQL:     "ATTACH USER `user1` WITH PASSWORD 'password'",
			expectedKind: "USER",
			expectedName: "user1",
			expectedErr:  nil,
		},
		{
			inputSQL:     "ATTACH ROLE test_rbac SETTINGS PROFILE ID('4949fb42-97bb-4841-4b5b-c05d4b0cb685');\n",
			expectedKind: "ROLE",
			expectedName: "test_rbac",
			expectedErr:  nil,
		},
		{
			inputSQL:     "ATTACH ROW POLICY `test_rbac` ON default.test_rbac AS restrictive FOR SELECT USING 1 = 1 TO ID('e1469fb8-e014-c22b-4e5c-406134320f91');\n",
			expectedKind: "ROW POLICY",
			expectedName: "test_rbac ON default.test_rbac",
			expectedErr:  nil,
		},
		{
			inputSQL:     "ATTACH SETTINGS PROFILE `test_rbac` SETTINGS max_execution_time = 60.;\n",
			expectedKind: "SETTINGS PROFILE",
			expectedName: "test_rbac",
			expectedErr:  nil,
		},
		{
			inputSQL:     "ATTACH QUOTA test_rbac KEYED BY user_name TO ID('e1469fb8-e014-c22b-4e5c-406134320f91');\n",
			expectedKind: "QUOTA",
			expectedName: "test_rbac",
			expectedErr:  nil,
		},
		{
			inputSQL:     "ATTACH USER test_rbac IDENTIFIED WITH sha256_hash BY '256A6D6B157C014A70BE5C62ACA0FE4A6183BFBD45895F62287447B55E519BAD' DEFAULT ROLE ID('2d449952-fca4-c9f2-2949-b83880124bbc');\nATTACH GRANT ID('2d449952-fca4-c9f2-2949-b83880124bbc') TO test_rbac;\n",
			expectedKind: "USER",
			expectedName: "test_rbac",
			expectedErr:  nil,
		},
		{
			inputSQL:     "ATTACH MASKING POLICY `test_rbac` ON default.test_rbac UPDATE name = 'xxx' TO ID('e1469fb8-e014-c22b-4e5c-406134320f91');\n",
			expectedKind: "MASKING POLICY",
			expectedName: "test_rbac ON default.test_rbac",
			expectedErr:  nil,
		},
		{
			inputSQL:     "ATTACH MASKING POLICY mask_email ON default.users UPDATE email = concat(substring(email, 1, 2), '***') WHERE 1 TO ALL PRIORITY 1;\n",
			expectedKind: "MASKING POLICY",
			expectedName: "mask_email ON default.users",
			expectedErr:  nil,
		},
		// clickhouse-server writes names with backQuoteIfNeed, look src/IO/WriteHelpers.cpp writeProbablyQuotedStringImpl
		{
			inputSQL:     "ATTACH USER `john smith` IDENTIFIED WITH no_password;\n",
			expectedKind: "USER",
			expectedName: "john smith",
		},
		{
			inputSQL:     "ATTACH ROLE `back\\`quote\\\\slash`;\n",
			expectedKind: "ROLE",
			expectedName: "back`quote\\slash",
		},
		{
			inputSQL:     "ATTACH USER `user@host.name` IDENTIFIED WITH no_password;\n",
			expectedKind: "USER",
			expectedName: "user@host.name",
		},
		{
			inputSQL:     "ATTACH USER `test.rbac-name;` IDENTIFIED WITH no_password;\n",
			expectedKind: "USER",
			expectedName: "test.rbac-name;",
		},
		// clickhouse-server 22.3
		{
			inputSQL:     "ATTACH SETTINGS PROFILE test_rbac SETTINGS max_execution_time = 60;\n",
			expectedKind: "SETTINGS PROFILE",
			expectedName: "test_rbac",
		},
		{
			inputSQL:     "ATTACH ROW POLICY `my policy` ON `my db`.`my.table` AS restrictive FOR SELECT USING v >= 0;\n",
			expectedKind: "ROW POLICY",
			expectedName: "`my policy` ON `my db`.`my.table`",
		},
		{
			inputSQL:     "ATTACH ROW POLICY test_rbac ON test_rbac.* AS restrictive FOR SELECT USING 1 TO ALL;\n",
			expectedKind: "ROW POLICY",
			expectedName: "test_rbac ON test_rbac.*",
		},
		{
			inputSQL:     "ATTACH ROW POLICY `not` ON default.`table` AS restrictive FOR SELECT USING 1 TO ALL;\n",
			expectedKind: "ROW POLICY",
			expectedName: "`not` ON default.`table`",
		},
		{
			inputSQL:     "INVALID SQL",
			expectedKind: "",
			expectedName: "",
			expectedErr:  fmt.Errorf("unable to detect RBAC object kind from SQL query: INVALID SQL"),
		},
		{
			inputSQL:     "ATTACH USER  ",
			expectedKind: "USER",
			expectedName: "",
			expectedErr:  fmt.Errorf("unable to detect RBAC object name from SQL query: ATTACH USER  "),
		},
	}

	for _, tc := range testCases {
		kind, name, err := b.detectRBACObject(tc.inputSQL)
		assert.Equal(t, tc.expectedKind, kind)
		assert.Equal(t, tc.expectedName, name)
		if tc.expectedName != "" && tc.expectedKind != "" {
			assert.NoError(t, err)
		}
		if err != nil {
			assert.Equal(t, tc.expectedErr.Error(), err.Error())
		}
	}
}

func TestQuoteRBACIdentifier(t *testing.T) {
	for identifier, expected := range map[string]string{
		"test_rbac":         "test_rbac",
		"test-rbac":         "`test-rbac`",
		"john smith":        "`john smith`",
		"back`quote\\slash": "`back\\`quote\\\\slash`",
		"new\nline":         "`new\\nline`",
		"NOT":               "`NOT`",
		"1user":             "`1user`",
	} {
		quoted := quoteRBACIdentifier(identifier)
		assert.Equal(t, expected, quoted)
		unquoted, rest := cutRBACIdentifier(quoted + " IDENTIFIED")
		assert.Equal(t, identifier, unquoted)
		assert.Equal(t, " IDENTIFIED", rest)
	}
}

func TestChangeTablePatternFromRestoreMapping(t *testing.T) {
	testCases := []struct {
		name                   string
		tablePattern           string
		objType                string
		restoreDatabaseMapping map[string]string
		restoreTableMapping    map[string]string
		expected               string
	}{
		// Database mapping tests
		{
			name:                   "database mapping with matching pattern",
			tablePattern:           "db1.*",
			objType:                "database",
			restoreDatabaseMapping: map[string]string{"db1": "db2"},
			expected:               "db2.*",
		},
		{
			name:                   "database mapping without matching pattern appends",
			tablePattern:           "other.*",
			objType:                "database",
			restoreDatabaseMapping: map[string]string{"db1": "db2"},
			expected:               "other.*,db2.*",
		},
		{
			name:                   "database mapping with empty pattern",
			tablePattern:           "",
			objType:                "database",
			restoreDatabaseMapping: map[string]string{"db1": "db2"},
			expected:               "db2.*",
		},
		{
			name:                   "database mapping with comma-separated patterns",
			tablePattern:           "other.*,db1.table1",
			objType:                "database",
			restoreDatabaseMapping: map[string]string{"db1": "db2"},
			expected:               "other.*,db2.*",
		},
		// Table mapping tests
		{
			name:                "table mapping with matching pattern",
			tablePattern:        "db1.t1",
			objType:             "table",
			restoreTableMapping: map[string]string{"t1": "t2"},
			expected:            "db1.t2",
		},
		{
			name:                "table mapping without matching pattern appends",
			tablePattern:        "db1.other",
			objType:             "table",
			restoreTableMapping: map[string]string{"t1": "t2"},
			expected:            "db1.other,*.t2",
		},
		{
			name:                "table mapping with empty pattern",
			tablePattern:        "",
			objType:             "table",
			restoreTableMapping: map[string]string{"t1": "t2"},
			expected:            "*.t2",
		},
		{
			name:                "table mapping with comma-separated patterns",
			tablePattern:        "db1.other,db2.t1",
			objType:             "table",
			restoreTableMapping: map[string]string{"t1": "t2"},
			expected:            "db1.other,db2.t2",
		},
		{
			name:                "table mapping preserves database name",
			tablePattern:        "mydb.t1",
			objType:             "table",
			restoreTableMapping: map[string]string{"t1": "renamed_t1"},
			expected:            "mydb.renamed_t1",
		},
		// Default/unknown objType tests
		{
			name:                   "unknown objType returns pattern unchanged",
			tablePattern:           "db1.*",
			objType:                "unknown",
			restoreDatabaseMapping: map[string]string{"db1": "db2"},
			restoreTableMapping:    map[string]string{"t1": "t2"},
			expected:               "db1.*",
		},
		{
			name:                   "empty objType returns pattern unchanged",
			tablePattern:           "db1.*",
			objType:                "",
			restoreDatabaseMapping: map[string]string{"db1": "db2"},
			expected:               "db1.*",
		},
		// Multiple mappings tests
		{
			name:                   "multiple database mappings",
			tablePattern:           "db1.*,db3.*",
			objType:                "database",
			restoreDatabaseMapping: map[string]string{"db1": "db2", "db3": "db4"},
			expected:               "db2.*,db4.*",
		},
		{
			name:                "multiple table mappings",
			tablePattern:        "db1.t1,db2.t3",
			objType:             "table",
			restoreTableMapping: map[string]string{"t1": "t2", "t3": "t4"},
			expected:            "db1.t2,db2.t4",
		},
		// https://github.com/Altinity/clickhouse-backup/issues/1421
		{
			name:                   "database mapping with same source database repeated in comma-separated patterns",
			tablePattern:           "dwh.events,dwh.events_invalid",
			objType:                "database",
			restoreDatabaseMapping: map[string]string{"dwh": "sandbox"},
			expected:               "sandbox.*,sandbox.*",
		},
		{
			name:                "table mapping with same table name repeated in different databases",
			tablePattern:        "db1.t1,db2.t1",
			objType:             "table",
			restoreTableMapping: map[string]string{"t1": "t2"},
			expected:            "db1.t2,db2.t2",
		},
		// Empty mapping tests
		{
			name:                   "empty database mapping returns pattern unchanged",
			tablePattern:           "db1.*",
			objType:                "database",
			restoreDatabaseMapping: map[string]string{},
			expected:               "db1.*",
		},
		{
			name:                "empty table mapping returns pattern unchanged",
			tablePattern:        "db1.t1",
			objType:             "table",
			restoreTableMapping: map[string]string{},
			expected:            "db1.t1",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.Config{
				General: config.GeneralConfig{
					RestoreDatabaseMapping: tc.restoreDatabaseMapping,
					RestoreTableMapping:    tc.restoreTableMapping,
				},
			}
			b := &Backuper{cfg: cfg}
			result := b.changeTablePatternFromRestoreMapping(tc.tablePattern, tc.objType)
			assert.Equal(t, tc.expected, result)
		})
	}
}

func TestRestoreRBACResolveAllConflictsMissingAccessDir(t *testing.T) {
	b := &Backuper{DefaultDataPath: t.TempDir()}

	ignoredSQLFiles, ignoredKeeperUuids, err := b.restoreRBACResolveAllConflicts(context.Background(), "missing-backup", t.TempDir(), 0, nil, true, nil, false)

	assert.NoError(t, err)
	assert.Empty(t, ignoredSQLFiles)
	assert.Empty(t, ignoredKeeperUuids)
}

// restoreBackupRelatedDir must surface a missing source dir as an os.IsNotExist-recognizable
// error so restoreRBAC's `os.IsNotExist(err)` guards can skip RBAC restore gracefully (issue #1432).
func TestRestoreBackupRelatedDirMissingDirIsNotExist(t *testing.T) {
	b := &Backuper{DefaultDataPath: t.TempDir()}

	err := b.restoreBackupRelatedDir("missing-backup", "access", t.TempDir(), nil, []string{"*.jsonl"})

	assert.Error(t, err)
	assert.True(t, os.IsNotExist(err), "expected os.IsNotExist to match the returned error, got: %v", err)
}

// objectDiskRestoreReason decides whether restoring data opens a remote destination, and reports every reason
// so the log names both a local object disk and a backup disk missing from system.disks. Restores which need
// neither must stay offline, a target without remote credentials has to keep working (issue #943).
func TestObjectDiskRestoreReason(t *testing.T) {
	localDisks := []clickhouse.Disk{
		{Name: "default", Type: "local", Path: "/var/lib/clickhouse/"},
		{Name: "hdd1", Type: "local", Path: "/hdd1_data/"},
	}
	withS3 := append(append([]clickhouse.Disk{}, localDisks...), clickhouse.Disk{Name: "disk_s3", Type: "s3"})
	testCases := []struct {
		name           string
		disks          []clickhouse.Disk
		backupMetadata metadata.BackupMetadata
		expected       string
	}{
		{
			name:           "no object disk anywhere",
			disks:          localDisks,
			backupMetadata: metadata.BackupMetadata{DiskTypes: map[string]string{"default": "local", "hdd1": "local"}},
			expected:       "",
		},
		{
			name:           "backup without recorded disk types",
			disks:          localDisks,
			backupMetadata: metadata.BackupMetadata{},
			expected:       "",
		},
		{
			name:           "missing backup disk is not an object disk",
			disks:          localDisks,
			backupMetadata: metadata.BackupMetadata{DiskTypes: map[string]string{"default": "local", "hdd_gone": "local"}},
			expected:       "",
		},
		{
			name:           "every object disk of the backup exists locally",
			disks:          withS3,
			backupMetadata: metadata.BackupMetadata{DiskTypes: map[string]string{"default": "local", "disk_s3": "s3"}},
			expected:       "local object disks in system.disks [disk_s3(s3)]",
		},
		{
			name:  "custom SQL disk of the backup is not registered yet",
			disks: localDisks,
			backupMetadata: metadata.BackupMetadata{DiskTypes: map[string]string{
				"default":               "local",
				"__tmp_internal_123456": "s3",
			}},
			expected: "backup object disks missing in system.disks [__tmp_internal_123456(s3)]",
		},
		{
			name:  "object disk of the backup is absent on this target",
			disks: localDisks,
			backupMetadata: metadata.BackupMetadata{DiskTypes: map[string]string{
				"default":    "local",
				"disk_azure": "azure_blob_storage",
			}},
			expected: "backup object disks missing in system.disks [disk_azure(azure_blob_storage)]",
		},
		{
			// the integration environment always configures disk_s3, a local object disk must not hide the
			// custom SQL disk of the backup, otherwise the missing disk branch is unobservable end to end
			name:  "local object disk does not hide a missing backup disk",
			disks: withS3,
			backupMetadata: metadata.BackupMetadata{DiskTypes: map[string]string{
				"default":               "local",
				"disk_s3":               "s3",
				"__tmp_internal_123456": "s3",
			}},
			expected: "local object disks in system.disks [disk_s3(s3)]; backup object disks missing in system.disks [__tmp_internal_123456(s3)]",
		},
	}

	b := &Backuper{}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			reason := b.objectDiskRestoreReason(tc.disks, tc.backupMetadata)
			if tc.expected == "" {
				assert.Empty(t, reason, "restore must stay offline for %s", tc.name)
				return
			}
			assert.Equal(t, tc.expected, reason)
		})
	}
}

// the reported disks must not depend on Go map iteration order
func TestObjectDiskRestoreReasonIsDeterministic(t *testing.T) {
	b := &Backuper{}
	backupMetadata := metadata.BackupMetadata{DiskTypes: map[string]string{
		"default":  "local",
		"disk_s3b": "s3",
		"disk_s3a": "s3",
	}}
	disks := []clickhouse.Disk{{Name: "default", Type: "local"}}

	for i := 0; i < 20; i++ {
		assert.Equal(t, "backup object disks missing in system.disks [disk_s3a(s3), disk_s3b(s3)]",
			b.objectDiskRestoreReason(disks, backupMetadata))
	}
}

func TestApplyRestoreAlways(t *testing.T) {
	cfg := config.DefaultConfig()
	b := &Backuper{cfg: cfg}
	restoreRBAC, restoreConfigs, restoreNamedCollections := false, false, false
	b.applyRestoreAlways(&restoreRBAC, &restoreConfigs, &restoreNamedCollections)
	assert.False(t, restoreRBAC || restoreConfigs || restoreNamedCollections, "*_restore_always shall be disabled by default")

	cfg.General.RBACRestoreAlways = true
	cfg.General.NamedCollectionsRestoreAlways = true
	b.applyRestoreAlways(&restoreRBAC, &restoreConfigs, &restoreNamedCollections)
	assert.True(t, restoreRBAC)
	assert.False(t, restoreConfigs)
	assert.True(t, restoreNamedCollections)

	// CLI flag stays enabled when config option is disabled
	cfg.General.ConfigRestoreAlways = false
	restoreConfigs = true
	b.applyRestoreAlways(&restoreRBAC, &restoreConfigs, &restoreNamedCollections)
	assert.True(t, restoreConfigs)
}

// https://github.com/Altinity/clickhouse-backup/issues/1689
func TestDropDatabaseQuery(t *testing.T) {
	testCases := []struct {
		name               string
		onCluster          string
		ignoreDependencies bool
		version            int
		liftSizeLimit      bool
		expected           string
	}{
		{"20.3 has no SYNC and no settings", "", true, 20003000, false, "DROP DATABASE IF EXISTS `db`   "},
		{"limit not lifted, ON CLUSTER with check_table_dependencies", "c", true, 22008021, false, "DROP DATABASE IF EXISTS `db`  ON CLUSTER 'c' SYNC SETTINGS check_table_dependencies=0"},
		{"limit lifted on every host of the cluster", "c", false, 23012000, true, "DROP DATABASE IF EXISTS `db`  ON CLUSTER 'c' SYNC SETTINGS max_table_size_to_drop=0"},
		{"limit lifted in the same SETTINGS clause as check_table_dependencies", "c", true, 24008014, true, "DROP DATABASE IF EXISTS `db`  ON CLUSTER 'c' SYNC SETTINGS check_table_dependencies=0, max_table_size_to_drop=0"},
		{"limit not lifted on 24.8, after SETTING_CONSTRAINT_VIOLATION", "c", true, 24008014, false, "DROP DATABASE IF EXISTS `db`  ON CLUSTER 'c' SYNC SETTINGS check_table_dependencies=0"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expected, dropDatabaseQuery("db", tc.onCluster, tc.ignoreDependencies, tc.version, tc.liftSizeLimit))
		})
	}
}

// ClickHouse 26.12 rejects `ATTACH MATERIALIZED VIEW ... TO INNER UUID`, so such views shall be restored before their inner tables
func TestInnerTablesOfViews(t *testing.T) {
	const viewUUID, innerUUID = "8b9b557a-f777-4b69-8279-7f37cf23a414", "0a961bf7-b296-47de-a21e-7f0f57ed672a"
	table := func(name, query string) *metadata.TableMetadata {
		return &metadata.TableMetadata{Database: "db", Table: name, Query: query}
	}
	tables := ListOfTables{
		// the inner table goes first, as without `--rm`
		table(".inner_id."+viewUUID, "CREATE TABLE db.`.inner_id."+viewUUID+"` UUID '"+innerUUID+"' (`v` UInt64) ENGINE = MergeTree ORDER BY v"),
		table("mv", "ATTACH MATERIALIZED VIEW db.mv UUID '"+viewUUID+"' TO INNER UUID '"+innerUUID+"' (`v` UInt64) ENGINE = MergeTree ORDER BY v AS SELECT v FROM db.src"),
		// refreshable view has no `TO INNER UUID`
		table(".inner_id."+innerUUID, "CREATE TABLE db.`.inner_id."+innerUUID+"` (`v` UInt64) ENGINE = MergeTree ORDER BY v"),
		table("mv_refresh", "ATTACH MATERIALIZED VIEW db.mv_refresh UUID '"+innerUUID+"' REFRESH EVERY 1 HOUR (`v` UInt64) ENGINE = MergeTree ORDER BY v AS SELECT v FROM db.src"),
		// `ENGINE=Ordinary` database has no UUID
		table(".inner.mv_ordinary", "CREATE TABLE db.`.inner.mv_ordinary` (`v` UInt64) ENGINE = MergeTree ORDER BY v"),
		table("mv_ordinary", "CREATE MATERIALIZED VIEW db.mv_ordinary (`v` UInt64) ENGINE = MergeTree ORDER BY v AS SELECT v FROM db.src"),
		table("mv_to", "ATTACH MATERIALIZED VIEW db.mv_to UUID '11111111-1111-1111-1111-111111111111' TO db.dst (`v` UInt64) AS SELECT v FROM db.src"),
		table("dst", "CREATE TABLE db.dst (`v` UInt64) ENGINE = MergeTree ORDER BY v"),
	}
	databaseEngines := map[string]string{"db": "Atomic"}

	assert.Equal(t, map[metadata.TableTitle]*metadata.TableMetadata{
		{Database: "db", Table: ".inner_id." + viewUUID}:  tables[0],
		{Database: "db", Table: ".inner_id." + innerUUID}: tables[2],
		{Database: "db", Table: ".inner.mv_ordinary"}:     tables[4],
	}, innerTablesOfViews(tables, databaseEngines, 26012000))
	assert.Empty(t, innerTablesOfViews(tables, databaseEngines, 26008000), "ATTACH works before 26.12")
	assert.Empty(t, innerTablesOfViews(tables, map[string]string{"db": "Replicated('/clickhouse/databases/db', '{shard}', '{replica}')"}, 26012000))
}

// CREATE without `TO INNER UUID` gives the inner table a random UUID, the view shall be bound to the inner table from the backup
func TestAddToInnerUUID(t *testing.T) {
	const innerQuery = "CREATE TABLE db.`.inner_id.8b9b557a-f777-4b69-8279-7f37cf23a414` UUID '0a961bf7-b296-47de-a21e-7f0f57ed672a' (`v` UInt64) ENGINE = MergeTree ORDER BY v"
	testCases := []struct {
		name, viewQuery, innerQuery, expected string
	}{
		{
			name:       "view without TO INNER UUID",
			viewQuery:  "CREATE MATERIALIZED VIEW db.`my view` UUID '8b9b557a-f777-4b69-8279-7f37cf23a414' (`v` UInt64) ENGINE = MergeTree ORDER BY v AS SELECT v FROM db.src",
			innerQuery: innerQuery,
			expected:   "CREATE MATERIALIZED VIEW db.`my view` UUID '8b9b557a-f777-4b69-8279-7f37cf23a414' TO INNER UUID '0a961bf7-b296-47de-a21e-7f0f57ed672a' (`v` UInt64) ENGINE = MergeTree ORDER BY v AS SELECT v FROM db.src",
		},
		{
			name:       "view with TO INNER UUID",
			viewQuery:  "CREATE MATERIALIZED VIEW db.mv UUID '8b9b557a-f777-4b69-8279-7f37cf23a414' TO INNER UUID '0a961bf7-b296-47de-a21e-7f0f57ed672a' (`v` UInt64) ENGINE = MergeTree ORDER BY v AS SELECT v FROM db.src",
			innerQuery: innerQuery,
			expected:   "CREATE MATERIALIZED VIEW db.mv UUID '8b9b557a-f777-4b69-8279-7f37cf23a414' TO INNER UUID '0a961bf7-b296-47de-a21e-7f0f57ed672a' (`v` UInt64) ENGINE = MergeTree ORDER BY v AS SELECT v FROM db.src",
		},
		{
			name:       "refreshable view finds the inner table by name",
			viewQuery:  "CREATE MATERIALIZED VIEW db.mv UUID '8b9b557a-f777-4b69-8279-7f37cf23a414' REFRESH EVERY 1 HOUR (`v` UInt64) ENGINE = MergeTree ORDER BY v AS SELECT v FROM db.src",
			innerQuery: innerQuery,
			expected:   "CREATE MATERIALIZED VIEW db.mv UUID '8b9b557a-f777-4b69-8279-7f37cf23a414' REFRESH EVERY 1 HOUR (`v` UInt64) ENGINE = MergeTree ORDER BY v AS SELECT v FROM db.src",
		},
		{
			name:       "Ordinary database has no UUID",
			viewQuery:  "CREATE MATERIALIZED VIEW db.mv (`v` UInt64) ENGINE = MergeTree ORDER BY v AS SELECT v FROM db.src",
			innerQuery: "CREATE TABLE db.`.inner.mv` (`v` UInt64) ENGINE = MergeTree ORDER BY v",
			expected:   "CREATE MATERIALIZED VIEW db.mv (`v` UInt64) ENGINE = MergeTree ORDER BY v AS SELECT v FROM db.src",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expected, addToInnerUUID(tc.viewQuery, tc.innerQuery))
		})
	}
}
