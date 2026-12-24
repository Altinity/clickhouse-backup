//go:build integration

package main

import (
	"testing"
	"time"
)

// TestRestoreRmRemovesForceDropTableFlag - ClickHouse consumes flags/force_drop_table only when it lifts max_table_size_to_drop
// for a table over the limit, so after `restore --rm` of a small table (or with SETTINGS max_table_size_to_drop=0 on 23.12+)
// the flag stayed and the next unrelated DROP of a big table ignored max_table_size_to_drop
func TestRestoreRmRemovesForceDropTableFlag(t *testing.T) {
	env, r := NewTestEnvironment(t)
	defer env.Cleanup(t, r)
	env.connectWithWait(t, r, 0*time.Second, 1*time.Second, 1*time.Minute)
	backupName := "test_restore_rm_force_drop_table_flag"
	dbName := "test_restore_rm_force_drop_table_flag"
	cfg := "/etc/clickhouse-backup/config-s3.yml"
	flagFile := "/var/lib/clickhouse/flags/force_drop_table"

	env.queryWithNoError(t, r, "CREATE DATABASE IF NOT EXISTS "+dbName)
	env.queryWithNoError(t, r, "CREATE TABLE "+dbName+".t (id UInt64) ENGINE=MergeTree() ORDER BY id")
	env.queryWithNoError(t, r, "INSERT INTO "+dbName+".t SELECT number FROM numbers(10)")
	env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "-c", cfg, "create", "--tables="+dbName+".*", backupName)

	env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "-c", cfg, "restore", "--rm", backupName)
	env.checkCount(r, 1, 10, "SELECT count() FROM "+dbName+".t")
	out, err := env.DockerExecOut("clickhouse", "ls", flagFile)
	r.Error(err, "%s shall be removed after restore --rm, got: %s", flagFile, out)

	env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "-c", cfg, "delete", "local", backupName)
	r.NoError(env.dropDatabase(dbName, false))
}
