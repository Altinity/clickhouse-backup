//go:build integration

package main

import (
	"fmt"
	"os"
	"testing"
	"time"
)

func TestInnerTablesMaterializedView(t *testing.T) {
	env, r := NewTestEnvironment(t)
	defer env.Cleanup(t, r)
	env.connectWithWait(t, r, 1*time.Second, 1*time.Second, 1*time.Minute)

	env.queryWithNoError(t, r, "CREATE DATABASE test_mv")
	env.queryWithNoError(t, r, "CREATE TABLE test_mv.src_table (v UInt64) ENGINE=MergeTree() ORDER BY v")
	env.queryWithNoError(t, r, "CREATE TABLE test_mv.dst_table (v UInt64) ENGINE=MergeTree() ORDER BY v")
	env.queryWithNoError(t, r, "CREATE MATERIALIZED VIEW test_mv.mv_with_inner (v UInt64) ENGINE=MergeTree() ORDER BY v AS SELECT v FROM test_mv.src_table")
	env.queryWithNoError(t, r, "CREATE MATERIALIZED VIEW test_mv.mv_with_dst TO test_mv.dst_table AS SELECT v FROM test_mv.src_table")
	env.queryWithNoError(t, r, "INSERT INTO test_mv.src_table SELECT number FROM numbers(100)")

	env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "-c", "/etc/clickhouse-backup/config-s3.yml", "create", "test_mv", "--tables=test_mv.mv_with*,test_mv.dst*")
	r.NoError(env.dropDatabase("test_mv", false))
	var rowCnt uint64

	env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "-c", "/etc/clickhouse-backup/config-s3.yml", "restore", "test_mv", "--tables=test_mv.mv_with*,test_mv.dst*")
	r.NoError(env.ch.SelectSingleRowNoCtx(&rowCnt, "SELECT count() FROM test_mv.mv_with_inner"))
	r.Equal(uint64(100), rowCnt)
	r.NoError(env.ch.SelectSingleRowNoCtx(&rowCnt, "SELECT count() FROM test_mv.mv_with_dst"))
	r.Equal(uint64(100), rowCnt)

	r.NoError(env.dropDatabase("test_mv", true))
	// https://github.com/Altinity/clickhouse-backup/issues/777
	env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "-c", "/etc/clickhouse-backup/config-s3.yml", "upload", "test_mv", "--delete-source", "--tables=test_mv.mv_with*,test_mv.dst*")
	env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "-c", "/etc/clickhouse-backup/config-s3.yml", "download", "test_mv", "--tables=test_mv.mv_with*,test_mv.dst*")

	env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "-c", "/etc/clickhouse-backup/config-s3.yml", "restore", "test_mv", "--tables=test_mv.mv_with*,test_mv.dst*")
	r.NoError(env.ch.SelectSingleRowNoCtx(&rowCnt, "SELECT count() FROM test_mv.mv_with_inner"))
	r.Equal(uint64(100), rowCnt)
	r.NoError(env.ch.SelectSingleRowNoCtx(&rowCnt, "SELECT count() FROM test_mv.mv_with_dst"))
	r.Equal(uint64(100), rowCnt)
	// the restored view shall be bound to the restored inner table, 26.12+ restores the view via CREATE, ClickHouse#131048
	env.queryWithNoError(t, r, "CREATE TABLE IF NOT EXISTS test_mv.src_table (v UInt64) ENGINE=MergeTree() ORDER BY v")
	env.queryWithNoError(t, r, "INSERT INTO test_mv.src_table SELECT number FROM numbers(100)")
	r.NoError(env.ch.SelectSingleRowNoCtx(&rowCnt, "SELECT count() FROM test_mv.mv_with_inner"))
	r.Equal(uint64(200), rowCnt)

	env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "-c", "/etc/clickhouse-backup/config-s3.yml", "delete", "local", "test_mv")
	env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "-c", "/etc/clickhouse-backup/config-s3.yml", "delete", "remote", "test_mv")
	r.NoError(env.dropDatabase("test_mv", true))
}

// since 26.12 (ClickHouse#131048) a materialized view with an inner table is restored with CREATE, which makes an empty
// inner table, the inner table from the backup shall replace it
func TestInnerTablesMaterializedViewRestoredByCreate(t *testing.T) {
	if compareVersion(os.Getenv("CLICKHOUSE_VERSION"), "26.12") < 0 {
		t.Skip("views with inner tables are restored with ATTACH before 26.12")
	}
	env, r := NewTestEnvironment(t)
	defer env.Cleanup(t, r)
	env.connectWithWait(t, r, 1*time.Second, 1*time.Second, 1*time.Minute)

	const dbName, backupName, ghostTable = "test_mv_create", "test_mv_create", "default.test_mv_create_ghost"
	backup := func(args ...string) (string, error) {
		return env.DockerExecOut("clickhouse-backup", append([]string{"clickhouse-backup", "-c", "/etc/clickhouse-backup/config-s3.yml"}, args...)...)
	}
	// createBackup creates a view with an inner table, backs it up, drops the database and returns the UUID of the inner table
	createBackup := func(innerEngine string) string {
		env.queryWithNoError(t, r, "CREATE DATABASE "+dbName)
		env.queryWithNoError(t, r, fmt.Sprintf("CREATE TABLE %s.src (v UInt64) ENGINE=MergeTree() ORDER BY v", dbName))
		env.queryWithNoError(t, r, fmt.Sprintf("CREATE MATERIALIZED VIEW %s.mv (v UInt64) ENGINE=%s ORDER BY v AS SELECT v FROM %s.src", dbName, innerEngine, dbName))
		env.queryWithNoError(t, r, fmt.Sprintf("INSERT INTO %s.src SELECT number FROM numbers(100)", dbName))
		innerUUID := ""
		r.NoError(env.ch.SelectSingleRowNoCtx(&innerUUID, "SELECT toString(uuid) FROM system.tables WHERE database=? AND name LIKE '.inner%'", dbName))
		out, err := backup("create", "--tables="+dbName+".*", backupName)
		r.NoError(err, out)
		r.NoError(env.dropDatabase(dbName, false))
		return innerUUID
	}
	// checkRestored the view reads and writes the inner table from the backup, and nothing else is left
	checkRestored := func(innerUUID string) {
		var rows uint64
		r.NoError(env.ch.SelectSingleRowNoCtx(&rows, fmt.Sprintf("SELECT count() FROM %s.mv", dbName)))
		r.Equal(uint64(100), rows)
		env.queryWithNoError(t, r, fmt.Sprintf("INSERT INTO %s.src VALUES (100)", dbName))
		r.NoError(env.ch.SelectSingleRowNoCtx(&rows, fmt.Sprintf("SELECT count() FROM %s.mv", dbName)))
		r.Equal(uint64(101), rows)
		r.NoError(env.ch.SelectSingleRowNoCtx(&rows, "SELECT count() FROM system.tables WHERE database=? AND name LIKE '.inner%' AND toString(uuid)=?", dbName, innerUUID))
		r.Equal(uint64(1), rows)
		r.NoError(env.ch.SelectSingleRowNoCtx(&rows, "SELECT count() FROM system.tables WHERE database=? AND name LIKE '.inner%'", dbName))
		r.Equal(uint64(1), rows)
	}
	deleteBackupAndDatabase := func() {
		out, err := backup("delete", "local", backupName)
		r.NoError(err, out)
		r.NoError(env.dropDatabase(dbName, true))
	}
	metadataPath := fmt.Sprintf("/var/lib/clickhouse/backup/%s/metadata/%s", backupName, dbName)

	// views created by old versions have no `TO INNER UUID`, CREATE would bind such a view to a random UUID
	innerUUID := createBackup("MergeTree()")
	env.DockerExecNoError(r, "clickhouse-backup", "bash", "-ce", fmt.Sprintf(
		"grep -q 'TO INNER UUID' %[1]s/mv.json; sed -i -E \"s/ TO INNER UUID '[0-9a-f-]+'//\" %[1]s/mv.json; ! grep -q 'TO INNER UUID' %[1]s/mv.json", metadataPath))
	out, err := backup("restore", backupName)
	r.NoError(err, out)
	checkRestored(innerUUID)
	deleteBackupAndDatabase()

	// when the inner table can't be restored, the view is not left without it, inserts into the source table still work
	createBackup("MergeTree()")
	env.DockerExecNoError(r, "clickhouse-backup", "bash", "-ce", fmt.Sprintf(
		"sed -i \"s/index_granularity = 8192/index_granularity = 8192, storage_policy = 'not_exists'/\" %[1]s/%%2Einner*.json; grep -q not_exists %[1]s/%%2Einner*.json", metadataPath))
	out, err = backup("restore", backupName)
	r.Error(err, out)
	r.Contains(out, "can't restore inner table")
	var tables uint64
	r.NoError(env.ch.SelectSingleRowNoCtx(&tables, "SELECT count() FROM system.tables WHERE database=? AND name!='src'", dbName))
	r.Equal(uint64(0), tables)
	env.queryWithNoError(t, r, fmt.Sprintf("INSERT INTO %s.src VALUES (100)", dbName))
	deleteBackupAndDatabase()

	// CREATE inside ENGINE=Replicated database can't bind the view to the inner table from an Atomic database
	createBackup("MergeTree()")
	env.queryWithNoError(t, r, fmt.Sprintf("CREATE DATABASE %[1]s ENGINE=Replicated('/clickhouse/databases/%[1]s','{shard}','{replica}')", dbName))
	out, err = backup("restore", backupName)
	r.Error(err, out)
	r.Contains(out, "database engine is Replicated, not the one in the backup")
	deleteBackupAndDatabase()

	// a node which lost its disk, the replica of the inner table is still in Keeper under `TO INNER UUID`
	innerUUID = createBackup("ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}','{replica}')")
	env.queryWithNoError(t, r, fmt.Sprintf("CREATE TABLE %s (v UInt64) ENGINE=ReplicatedMergeTree('/clickhouse/tables/%s/{shard}','{replica}') ORDER BY v", ghostTable, innerUUID))
	// DETACH keeps the replica in Keeper but removes it from system.replicas
	env.queryWithNoError(t, r, "DETACH TABLE "+ghostTable+" SYNC")
	out, err = backup("restore", "--env", "RESTORE_SCHEMA_ON_CLUSTER={cluster}", backupName)
	r.NoError(err, out)
	r.Contains(out, fmt.Sprintf("replica /clickhouse/tables/%s/0/replicas/clickhouse already exists in system.zookeeper will replace to", innerUUID))
	checkRestored(innerUUID)
	env.queryWithNoError(t, r, "ATTACH TABLE "+ghostTable)
	env.queryWithNoError(t, r, "DROP TABLE "+ghostTable+" SYNC")
	deleteBackupAndDatabase()
}
