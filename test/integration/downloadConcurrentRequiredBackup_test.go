//go:build integration

package main

import (
	"fmt"
	"os"
	"sync"
	"testing"
	"time"
)

// TestDownloadConcurrentSharedRequiredBackup - downloads of two increments which share one required backup
// must not delete the staging directory of each other, see https://github.com/Altinity/clickhouse-backup/issues/1634
func TestDownloadConcurrentSharedRequiredBackup(t *testing.T) {
	env, r := NewTestEnvironment(t)
	env.connectWithWait(t, r, 0*time.Second, 1*time.Second, 1*time.Minute)
	defer env.Cleanup(t, r)

	const configFile = "config-s3.yml"
	dbName := "test_download_concurrent_required"
	tableName := "data"
	fullBackup := dbName + "_full"
	incrA := dbName + "_incr_a"
	incrB := dbName + "_incr_b"
	backups := []string{fullBackup, incrA, incrB}
	fullLockFile := "/var/lib/clickhouse/backup/" + fullBackup + "/backup.lock"
	holderPidFile := "/tmp/" + fullBackup + ".holder.pid"
	backupCmd := func(args string) string {
		return fmt.Sprintf("clickhouse-backup -c /etc/clickhouse-backup/%s %s 2>&1", configFile, args)
	}
	deleteLocal := func(names ...string) {
		for _, name := range names {
			env.DockerExecNoError(r, "clickhouse-backup", "bash", "-ce", backupCmd("delete local "+name)+" >/dev/null || true")
		}
	}
	defer func() {
		_ = env.DockerExec("clickhouse-backup", "bash", "-c", "[ -s "+holderPidFile+" ] && kill $(cat "+holderPidFile+"); rm -f "+holderPidFile)
		fullCleanup(t, r, env, backups, []string{"remote", "local"}, []string{dbName}, false, false, false, configFile)
	}()

	for _, name := range childrenFirst(backups) {
		env.DockerExecNoError(r, "clickhouse-backup", "bash", "-ce", backupCmd("delete remote "+name)+" >/dev/null || true")
	}
	deleteLocal(childrenFirst(backups)...)
	r.NoError(env.dropDatabase(dbName, true))
	env.queryWithNoError(t, r, "CREATE DATABASE "+dbName)
	env.queryWithNoError(t, r, "CREATE TABLE "+dbName+"."+tableName+" (id UInt64) ENGINE=MergeTree() ORDER BY id")
	env.queryWithNoError(t, r, "SYSTEM STOP MERGES "+dbName+"."+tableName)
	env.queryWithNoError(t, r, "INSERT INTO "+dbName+"."+tableName+" SELECT number FROM numbers(100)")
	env.DockerExecNoError(r, "clickhouse-backup", "bash", "-ce", backupCmd("create_remote --delete-source --tables="+dbName+".* "+fullBackup))
	env.queryWithNoError(t, r, "INSERT INTO "+dbName+"."+tableName+" SELECT number+100 FROM numbers(100)")
	env.DockerExecNoError(r, "clickhouse-backup", "bash", "-ce", backupCmd("create_remote --delete-source --diff-from-remote="+fullBackup+" --tables="+dbName+".* "+incrA))
	env.queryWithNoError(t, r, "INSERT INTO "+dbName+"."+tableName+" SELECT number+200 FROM numbers(100)")
	env.DockerExecNoError(r, "clickhouse-backup", "bash", "-ce", backupCmd("create_remote --delete-source --diff-from-remote="+fullBackup+" --tables="+dbName+".* "+incrB))
	deleteLocal(childrenFirst(backups)...)

	// emulate a running `download incr_b`: another process holds the shared lock of the full backup staging directory
	env.DockerExecNoError(r, "clickhouse-backup", "bash", "-ce", "mkdir -p /var/lib/clickhouse/backup/"+fullBackup)
	env.DockerExecBackgroundNoError(r, "clickhouse-backup", "bash", "-c", "exec 9>>"+fullLockFile+" && flock -s 9 && echo $$ > "+holderPidFile+" && exec sleep 600")
	env.DockerExecNoError(r, "clickhouse-backup", "bash", "-ce", "for i in $(seq 1 100); do [ -s "+holderPidFile+" ] && exit 0; sleep 0.1; done; exit 1")

	out, err := env.DockerExecOut("clickhouse-backup", "bash", "-ce", backupCmd("download "+incrA))
	r.NoError(err, out)
	r.Contains(out, "CleanPartialRequiredBackups "+fullBackup+" skipped", out)
	env.DockerExecNoError(r, "clickhouse-backup", "test", "-d", "/var/lib/clickhouse/backup/"+fullBackup+"/shadow")

	env.DockerExecNoError(r, "clickhouse-backup", "bash", "-ce", "kill $(cat "+holderPidFile+") && rm -f "+holderPidFile)
	out, err = env.DockerExecOut("clickhouse-backup", "bash", "-ce", backupCmd("download "+incrB))
	r.NoError(err, out)
	r.Contains(out, "CleanPartialRequiredBackups "+fullBackup+" deleted", out)
	env.DockerExecNoError(r, "clickhouse-backup", "bash", "-ce", "! test -e /var/lib/clickhouse/backup/"+fullBackup)

	// real concurrent downloads, every one shall succeed and the staging directory shall be removed by the last one
	deleteLocal(incrA, incrB)
	var wg sync.WaitGroup
	outs := make([]string, 2)
	errs := make([]error, 2)
	for i, name := range []string{incrA, incrB} {
		wg.Add(1)
		go func(i int, name string) {
			defer wg.Done()
			outs[i], errs[i] = env.DockerExecOut("clickhouse-backup", "bash", "-ce", backupCmd("download "+name))
		}(i, name)
	}
	wg.Wait()
	for i := range outs {
		r.NoError(errs[i], outs[i])
	}
	env.DockerExecNoError(r, "clickhouse-backup", "bash", "-ce", "! test -e /var/lib/clickhouse/backup/"+fullBackup)

	dropSQL := "DROP TABLE " + dbName + "." + tableName
	if compareVersion(os.Getenv("CLICKHOUSE_VERSION"), "21.1") >= 0 {
		dropSQL += " SYNC"
	}
	for name, expectedCount := range map[string]uint64{incrA: 200, incrB: 300} {
		env.queryWithNoError(t, r, dropSQL)
		env.DockerExecNoError(r, "clickhouse-backup", "bash", "-ce", backupCmd("restore --tables="+dbName+"."+tableName+" "+name))
		env.checkCount(r, 1, expectedCount, "SELECT count() FROM "+dbName+"."+tableName)
	}
}
