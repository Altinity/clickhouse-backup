//go:build integration

package main

import (
	"os"
	"testing"
	"time"
)

// TestRestoreRmOverMaxTableSizeToDrop - flags/force_drop_table lifts max_table_size_to_drop only for the first table,
// so DROP DATABASE of `restore --schema --rm` failed on the second table over the limit,
// https://github.com/Altinity/clickhouse-backup/issues/1689
func TestRestoreRmOverMaxTableSizeToDrop(t *testing.T) {
	if compareVersion(os.Getenv("CLICKHOUSE_VERSION"), "23.12") < 0 {
		t.Skipf("max_table_size_to_drop is a query setting since 23.12, got %s", os.Getenv("CLICKHOUSE_VERSION"))
	}
	env, r := NewTestEnvironment(t)
	defer env.Cleanup(t, r)
	env.connectWithWait(t, r, 0*time.Second, 1*time.Second, 1*time.Minute)

	const configFile = "/etc/clickhouse-server/config.d/zz_max_table_size_to_drop_1689.xml"
	env.DockerExecNoError(r, "clickhouse", "bash", "-c", "echo -n '<clickhouse><max_table_size_to_drop>1</max_table_size_to_drop></clickhouse>' > "+configFile)
	// SYSTEM RELOAD CONFIG doesn't always pick up config.d at once, see TestRestoreDistributedCluster
	waitLimit := func(expectOne bool) {
		var limit string
		for i := 0; i < 30; i++ {
			env.queryWithNoError(t, r, "SYSTEM RELOAD CONFIG")
			r.NoError(env.ch.SelectSingleRowNoCtx(&limit, "SELECT value FROM system.server_settings WHERE name='max_table_size_to_drop'"))
			if (limit == "1") == expectOne {
				return
			}
			time.Sleep(1 * time.Second)
		}
		r.Failf("max_table_size_to_drop was not reloaded", "value %s", limit)
	}
	// the env goes back to the pool, the next tests need the default limit
	defer func() {
		env.DockerExecNoError(r, "clickhouse", "rm", "-f", configFile)
		waitLimit(false)
	}()
	waitLimit(true)

	dbName := "test_restore_rm_max_table_size_to_drop"
	backupName := "test_restore_rm_max_table_size_to_drop"
	env.queryWithNoError(t, r, "CREATE DATABASE IF NOT EXISTS "+dbName)
	for _, table := range []string{"t1", "t2"} {
		env.queryWithNoError(t, r, "CREATE TABLE "+dbName+"."+table+" (id UInt64) ENGINE=MergeTree() ORDER BY id")
		env.queryWithNoError(t, r, "INSERT INTO "+dbName+"."+table+" SELECT number FROM numbers(10)")
	}
	env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "-c", "/etc/clickhouse-backup/config-s3.yml", "create", "--tables="+dbName+".*", backupName)

	// DROP DATABASE drops both tables
	env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "-c", "/etc/clickhouse-backup/config-s3.yml", "restore", "--schema", "--rm", backupName)
	for _, table := range []string{"t1", "t2"} {
		env.queryWithNoError(t, r, "INSERT INTO "+dbName+"."+table+" SELECT number FROM numbers(10)")
	}
	// DROP TABLE of each table, then the data
	env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "-c", "/etc/clickhouse-backup/config-s3.yml", "restore", "--rm", backupName)
	for _, table := range []string{"t1", "t2"} {
		var rows uint64
		r.NoError(env.ch.SelectSingleRowNoCtx(&rows, "SELECT count() FROM "+dbName+"."+table))
		r.Equal(uint64(10), rows, "%s.%s", dbName, table)
	}
	// restore --rm shall not leave flags/force_drop_table, otherwise the next DROP ignores max_table_size_to_drop
	err := env.ch.Query("DROP TABLE " + dbName + ".t1")
	r.Error(err)
	r.Contains(err.Error(), "code: 359")

	env.queryWithNoError(t, r, "DROP DATABASE "+dbName+" SYNC SETTINGS max_table_size_to_drop=0")
	env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "-c", "/etc/clickhouse-backup/config-s3.yml", "delete", "local", backupName)
}
