//go:build integration

package main

import (
	"fmt"
	"testing"
	"time"
)

// TestUploadMissingPartDir: a part directory removed from the local backup after create (for example by
// backups_to_keep_local of a concurrent create) must fail upload, previously the filepath.Walk error was only
// logged, upload uploaded an empty archive for the part and exited 0, so restore later failed
func TestUploadMissingPartDir(t *testing.T) {
	env, r := NewTestEnvironment(t)
	defer env.Cleanup(t, r)
	env.connectWithWait(t, r, 0*time.Second, 1*time.Second, 1*time.Minute)

	const configFile = "config-s3.yml"
	backupName := "test_upload_missing_part_dir"
	dbName := "test_upload_missing_part_dir_db"
	tableName := "t1"

	fullCleanup(t, r, env, []string{backupName}, []string{"remote", "local"}, []string{dbName}, false, false, false, configFile)
	defer fullCleanup(t, r, env, []string{backupName}, []string{"remote", "local"}, []string{dbName}, false, false, false, configFile)

	env.queryWithNoError(t, r, "CREATE DATABASE "+dbName)
	env.queryWithNoError(t, r, fmt.Sprintf("CREATE TABLE %s.%s (id UInt64) ENGINE=MergeTree() ORDER BY id", dbName, tableName))
	env.queryWithNoError(t, r, fmt.Sprintf("INSERT INTO %s.%s SELECT number FROM numbers(1000)", dbName, tableName))

	for _, uploadByPart := range []string{"true", "false"} {
		env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "-c", "/etc/clickhouse-backup/"+configFile, "create", "--tables="+dbName+".*", backupName)
		shadowPath := fmt.Sprintf("/var/lib/clickhouse/backup/%s/shadow/%s/%s/default", backupName, dbName, tableName)
		out, err := env.DockerExecOut("clickhouse-backup", "bash", "-ce", fmt.Sprintf("part=$(ls -1 %s | head -n 1); test -n \"$part\"; rm -rf %s/$part", shadowPath, shadowPath))
		r.NoError(err, "%s", out)

		out, err = env.DockerExecOut("clickhouse-backup", "bash", "-ce", fmt.Sprintf("UPLOAD_BY_PART=%s clickhouse-backup -c /etc/clickhouse-backup/%s upload %s", uploadByPart, configFile, backupName))
		r.Error(err, "UPLOAD_BY_PART=%s upload must fail when a part directory is missing, output:\n%s", uploadByPart, out)
		r.Contains(out, "filepath.Walk "+shadowPath, "UPLOAD_BY_PART=%s", uploadByPart)

		fullCleanup(t, r, env, []string{backupName}, []string{"remote", "local"}, nil, false, false, false, configFile)
	}
}
