//go:build integration

package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Altinity/clickhouse-backup/v2/pkg/common"
	"github.com/Altinity/clickhouse-backup/v2/pkg/status"
	"github.com/google/uuid"
	"github.com/rs/zerolog/log"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const apiBackupNumber = 5

func TestServerAPI(t *testing.T) {
	env, r := NewTestEnvironment(t)
	defer env.Cleanup(t, r)
	env.connectWithWait(t, r, 0*time.Second, 1*time.Second, 1*time.Minute)
	r.NoError(env.DockerCP("configs/config-s3.yml", "clickhouse-backup:/etc/clickhouse-backup/config.yml"))
	fieldTypes := []string{"UInt64", "String", "Int"}
	env.InstallDebIfNotExists(r, "clickhouse-backup", "curl", "jq")
	maxTables := 10
	minFields := 10
	randFields := 10
	fillDatabaseForAPIServer(t, maxTables, minFields, randFields, env, r, fieldTypes)
	// drop long_schema even if the test fails midway, otherwise the leaked tables
	// poison the pooled env for the next test (e.g. TestForceRebalance startup load)
	defer func() {
		_ = env.dropDatabase("long_schema", true)
	}()

	log.Debug().Msg("Run `clickhouse-backup server --watch` in background")
	// non-UTC TZ, start/finish/created must still be written in UTC, https://github.com/Altinity/clickhouse-backup/issues/1687
	env.DockerExecBackgroundNoError(r, "clickhouse-backup", "bash", "-ce", "TZ=Asia/Kolkata clickhouse-backup server --watch &>>/tmp/clickhouse-backup-server.log")
	waitForAPIServerReady(r, env, 30*time.Second)

	testAPIBackupVersion(r, env)

	testAPIBackupCreate(r, env)

	testAPIBackupTables(r, env)

	testAPIBackupUpload(r, env)

	testAPIBackupCreateRemote(r, env)

	testAPIBackupTablesRemote(r, env)

	testAPIBackupTablesLocal(r, env)

	testAPIBackupRestoreRemote(r, env)

	testAPIRebindReplicaPath(t, r, env)

	testAPIDropReplicaIfExists(t, r, env)

	testAPIBackupStatus(t, r, env)

	testAPIBackupList(t, r, env)

	testAPIDeleteLocalDownloadRestore(r, env)

	testAPISkipEmptyTables(t, r, env)

	testAPIMetrics(r, env)

	testAPIWatchAndKill(r, env)

	testAPIBackupActions(r, env)

	testAPIRestart(r, env)

	testAPIBackupDelete(r, env)

	testAPIBackupClean(r, env)

	testAPIBackupActionsSkipCommands(t, r, env)

	env.DockerExecNoError(r, "clickhouse-backup", "pkill", "-n", "-f", "clickhouse-backup")
}

// TestServerAPILastRemoteBackupMetrics checks that remote metrics describe the backup which was just uploaded, not the previous one,
// nothing in the test shall list remote backups between create_remote and /metrics, https://github.com/Altinity/clickhouse-backup/issues/1755
func TestServerAPILastRemoteBackupMetrics(t *testing.T) {
	env, r := NewTestEnvironment(t)
	defer env.Cleanup(t, r)
	env.connectWithWait(t, r, 0*time.Second, 1*time.Second, 1*time.Minute)
	r.NoError(env.DockerCP("configs/config-s3.yml", "clickhouse-backup:/etc/clickhouse-backup/config.yml"))
	env.InstallDebIfNotExists(r, "clickhouse-backup", "curl", "jq")

	dbName := "test_api_last_remote_metrics"
	r.NoError(env.dropDatabase(dbName, true))
	env.queryWithNoError(t, r, "CREATE DATABASE "+dbName)
	env.queryWithNoError(t, r, "CREATE TABLE "+dbName+".t1 (id UInt64) ENGINE=MergeTree() ORDER BY id")

	env.DockerExecBackgroundNoError(r, "clickhouse-backup", "bash", "-ce", "BACKUPS_TO_KEEP_LOCAL=0 BACKUPS_TO_KEEP_REMOTE=0 clickhouse-backup server &>>/tmp/clickhouse-backup-server.log")
	defer func() {
		_ = env.DockerExec("clickhouse-backup", "pkill", "-n", "-f", "clickhouse-backup")
	}()
	waitForAPIServerReady(r, env, 30*time.Second)

	metricValue := func(name string) float64 {
		out, err := env.DockerExecOut("clickhouse-backup", "bash", "-ce", "curl -sfL http://localhost:7171/metrics | grep '^"+name+" ' | cut -d ' ' -f 2")
		r.NoError(err, "%s\nunexpected GET /metrics error: %v", out, err)
		value, err := strconv.ParseFloat(strings.TrimSpace(out), 64)
		r.NoError(err)
		return value
	}
	backupNames := []string{"last_metrics_1", "last_metrics_2", "last_metrics_3"}
	prevSize, prevFinish := float64(0), float64(0)
	for _, backupName := range backupNames {
		// every next backup is bigger than the previous one
		env.queryWithNoError(t, r, "INSERT INTO "+dbName+".t1 SELECT rand64() FROM system.numbers LIMIT 10000")
		out, err := env.DockerExecOut("clickhouse-backup", "bash", "-ce", fmt.Sprintf("curl -sfL -XPOST 'http://localhost:7171/backup/create_remote?table=%s.*&name=%s'", dbName, backupName))
		r.NoError(err, "%s\nunexpected POST /backup/create_remote error: %v\n%s", out, err, apiServerLogTailOnError(env, err))
		waitForAPIOperationStatus(r, env, parseAPIOperationID(r, out), "create_remote", 120*time.Second)

		size, finish := metricValue("clickhouse_backup_last_backup_size_remote"), metricValue("clickhouse_backup_last_create_remote_finish")
		r.Greater(size, prevSize, "last_backup_size_remote after %s", backupName)
		r.Greater(finish, prevFinish, "last_create_remote_finish after %s", backupName)
		prevSize, prevFinish = size, finish
		// last_create_remote_finish has 1 second precision
		time.Sleep(time.Second)
	}

	// --resume uploads metadata.json of the complete backup again, the old backup shall not become the last one
	out, err := env.DockerExecOut("clickhouse-backup", "bash", "-ce", fmt.Sprintf("curl -sfL -XPOST 'http://localhost:7171/backup/upload/%s?resume=1'", backupNames[0]))
	r.NoError(err, "%s\nunexpected POST /backup/upload error: %v\n%s", out, err, apiServerLogTailOnError(env, err))
	waitForAPIOperationStatus(r, env, parseAPIOperationID(r, out), "upload", 120*time.Second)
	r.Equal(prevSize, metricValue("clickhouse_backup_last_backup_size_remote"), "last_backup_size_remote after resume")
	r.Equal(prevFinish, metricValue("clickhouse_backup_last_create_remote_finish"), "last_create_remote_finish after resume")

	for _, backupName := range backupNames {
		env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "delete", "remote", backupName)
		env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "delete", "local", backupName)
	}
	r.NoError(env.dropDatabase(dbName, true))
}

// TestServerAPIRebase covers the `rebase` command over the REST API: the
// dedicated POST /backup/rebase/{name} handler (httpRebaseHandler), the generic
// POST /backup/actions endpoint with a `rebase` command, and the
// clickhouse_backup_*rebase* Prometheus metrics both endpoints emit via
// metrics.ExecuteWithMetrics("rebase", ...).
// The required_backup chains (full <- inc1 <- inc2) are built with the CLI
// before the server starts, so the short-lived CLI runs never contend with the
// server for the pid lock.
func TestServerAPIRebase(t *testing.T) {
	env, r := NewTestEnvironment(t)
	defer env.Cleanup(t, r)
	env.connectWithWait(t, r, 0*time.Second, 1*time.Second, 1*time.Minute)
	r.NoError(env.DockerCP("configs/config-s3.yml", "clickhouse-backup:/etc/clickhouse-backup/config.yml"))
	env.InstallDebIfNotExists(r, "clickhouse-backup", "curl", "jq")

	dropSuffix := ""
	if compareVersion(os.Getenv("CLICKHOUSE_VERSION"), "20.3") > 0 {
		dropSuffix = " NO DELAY"
	}

	// build both required_backup chains before the server starts (see doc comment)
	directDB := "test_api_rebase_direct"
	directFull, directInc1, directInc2 := buildRebaseChainViaCLI(t, r, env, directDB)
	actionsDB := "test_api_rebase_actions"
	actionsFull, actionsInc1, actionsInc2 := buildRebaseChainViaCLI(t, r, env, actionsDB)

	log.Debug().Msg("Run `clickhouse-backup server` in background")
	env.DockerExecBackgroundNoError(r, "clickhouse-backup", "bash", "-ce", "clickhouse-backup server &>>/tmp/clickhouse-backup-server.log")
	defer func() {
		_ = env.DockerExec("clickhouse-backup", "pkill", "-n", "-f", "clickhouse-backup")
	}()
	waitForAPIServerReady(r, env, 30*time.Second)

	// --- Scenario 1: dedicated POST /backup/rebase/{name} (httpRebaseHandler) ---
	log.Debug().Msg("Check POST /backup/rebase/{name}")
	out, err := env.DockerExecOut("clickhouse-backup", "bash", "-ce", fmt.Sprintf("curl -sfL -XPOST 'http://localhost:7171/backup/rebase/%s'", directInc2))
	r.NoError(err, "%s\nunexpected POST /backup/rebase error: %v\n%s", out, err, apiServerLogTailOnError(env, err))
	r.Contains(out, "acknowledged")
	waitForAPIOperationStatus(r, env, parseAPIOperationID(r, out), "rebase", 120*time.Second)

	// rebase metrics must reflect a successful run
	waitForAPIMetricsContains(r, env, 30*time.Second, "clickhouse_backup_last_rebase_status 1")
	metricsOut, err := env.DockerExecOut("clickhouse-backup", "curl", "-sL", "http://localhost:7171/metrics")
	r.NoError(err, "%s\nunexpected GET /metrics error: %v\n%s", metricsOut, err, apiServerLogTailOnError(env, err))
	r.Regexp(regexp.MustCompile(`clickhouse_backup_successful_rebases\s+[1-9]\d*`), metricsOut)
	r.Regexp(regexp.MustCompile(`clickhouse_backup_last_rebase_duration\s+\d+`), metricsOut)

	// the rebased increment must be restorable after its ancestors are deleted
	for _, ancestor := range []string{directInc1, directFull} {
		out, err = env.DockerExecOut("clickhouse-backup", "bash", "-ce", fmt.Sprintf("curl -sfL -XPOST 'http://localhost:7171/backup/delete/remote/%s'", ancestor))
		r.NoError(err, "%s\nunexpected POST /backup/delete/remote error: %v\n%s", out, err, apiServerLogTailOnError(env, err))
	}
	env.queryWithNoError(t, r, "DROP TABLE "+directDB+".t1"+dropSuffix)
	out, err = env.DockerExecOut("clickhouse-backup", "bash", "-ce", fmt.Sprintf("curl -sfL -XPOST 'http://localhost:7171/backup/restore_remote/%s?rm=1'", directInc2))
	r.NoError(err, "%s\nunexpected POST /backup/restore_remote error: %v\n%s", out, err, apiServerLogTailOnError(env, err))
	waitForAPIOperationStatus(r, env, parseAPIOperationID(r, out), "restore_remote", 120*time.Second)
	env.checkCount(r, 1, 300, "SELECT count() FROM "+directDB+".t1")

	// --- Scenario 2: POST /backup/actions with a `rebase` command ---
	log.Debug().Msg("Check POST /backup/actions with rebase command")
	rebaseAction := "rebase " + actionsInc2
	out, err = env.DockerExecOut("clickhouse-backup", "bash", "-ce", fmt.Sprintf("curl -sfL -XPOST -d '{\"command\":\"%s\"}' 'http://localhost:7171/backup/actions'", rebaseAction))
	r.NoError(err, "%s\nunexpected POST /backup/actions error: %v\n%s", out, err, apiServerLogTailOnError(env, err))
	r.Contains(out, "acknowledged")
	r.Contains(out, rebaseAction)
	waitForAPIActionStatus(r, env, rebaseAction, status.SuccessStatus, 120*time.Second)

	// the actions rebase is reflected in /metrics and the GET /backup/actions log
	waitForAPIMetricsContains(r, env, 30*time.Second, "clickhouse_backup_last_rebase_status 1")
	actionsLog, err := env.DockerExecOut("clickhouse-backup", "curl", "-sfL", "http://localhost:7171/backup/actions?filter=rebase")
	r.NoError(err, "%s\nunexpected GET /backup/actions?filter=rebase error: %v\n%s", actionsLog, err, apiServerLogTailOnError(env, err))
	r.Contains(actionsLog, rebaseAction)
	r.NotContains(actionsLog, "\"status\":\"error\"")

	// Cleanup
	for _, b := range []string{directInc2, actionsInc2, actionsInc1, actionsFull} {
		env.DockerExecNoError(r, "clickhouse-backup", "bash", "-ce", "clickhouse-backup delete remote "+b+" 2>/dev/null || true")
		env.DockerExecNoError(r, "clickhouse-backup", "bash", "-ce", "clickhouse-backup delete local "+b+" 2>/dev/null || true")
	}
	r.NoError(env.dropDatabase(directDB, true))
	r.NoError(env.dropDatabase(actionsDB, true))
	env.DockerExecNoError(r, "clickhouse-backup", "pkill", "-n", "-f", "clickhouse-backup")
}

// buildRebaseChainViaCLI creates a full <- inc1 <- inc2 required_backup chain on
// the remote configured in the default /etc/clickhouse-backup/config.yml, using
// the CLI inside the clickhouse-backup container. Merges are stopped so unchanged
// parts keep stable names and gain the `required` attribute in the increments,
// which is what `rebase` must copy. Returns the three backup names.
func buildRebaseChainViaCLI(t *testing.T, r *require.Assertions, env *TestEnvironment, dbName string) (string, string, string) {
	fullBackup := dbName + "_full"
	inc1Backup := dbName + "_inc1"
	inc2Backup := dbName + "_inc2"

	for _, b := range []string{fullBackup, inc1Backup, inc2Backup} {
		env.DockerExecNoError(r, "clickhouse-backup", "bash", "-ce", "clickhouse-backup delete remote "+b+" 2>/dev/null || true")
		env.DockerExecNoError(r, "clickhouse-backup", "bash", "-ce", "clickhouse-backup delete local "+b+" 2>/dev/null || true")
	}
	r.NoError(env.dropDatabase(dbName, true))

	env.queryWithNoError(t, r, "CREATE DATABASE "+dbName)
	env.queryWithNoError(t, r, "CREATE TABLE "+dbName+".t1 (id UInt64, v String) ENGINE=MergeTree() ORDER BY id")
	env.queryWithNoError(t, r, "SYSTEM STOP MERGES "+dbName+".t1")

	insertRound := func(offset int, payload string) {
		env.queryWithNoError(t, r, fmt.Sprintf("INSERT INTO %s.t1 SELECT number+%d, '%s' FROM numbers(100)", dbName, offset, payload))
	}

	insertRound(0, "full")
	env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "create_remote", "--tables="+dbName+".*", fullBackup)
	env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "delete", "local", fullBackup)

	insertRound(100, "inc1")
	env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "create_remote", "--tables="+dbName+".*", "--diff-from-remote="+fullBackup, inc1Backup)
	env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "delete", "local", inc1Backup)

	insertRound(200, "inc2")
	env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "create_remote", "--tables="+dbName+".*", "--diff-from-remote="+inc1Backup, inc2Backup)
	env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "delete", "local", inc2Backup)

	return fullBackup, inc1Backup, inc2Backup
}

// TestServerAPIRebalance exercises the `rebalance` command through both server
// entrypoints: the dedicated POST /backup/rebalance/{name} route (with ?dry-run
// and the real run) and POST /backup/actions, and checks the
// clickhouse_backup_*rebalance* Prometheus metrics both endpoints emit via
// metrics.ExecuteWithMetrics("rebalance", ...).
// The local backups are built with the CLI before the server starts, so the
// short-lived CLI runs never contend with the server for the pid lock.
func TestServerAPIRebalance(t *testing.T) {
	if compareVersion(os.Getenv("CLICKHOUSE_VERSION"), "20.1") < 0 {
		t.Skipf("Test requires ClickHouse >= 20.1 for storage policies and MOVE PARTITION, current version %s", os.Getenv("CLICKHOUSE_VERSION"))
	}
	env, r := NewTestEnvironment(t)
	defer env.Cleanup(t, r)
	env.connectWithWait(t, r, 0*time.Second, 1*time.Second, 1*time.Minute)
	r.NoError(env.DockerCP("configs/config-s3.yml", "clickhouse-backup:/etc/clickhouse-backup/config.yml"))
	env.InstallDebIfNotExists(r, "clickhouse-backup", "curl", "jq")

	// build both backups with stale part layout before the server starts (see doc comment)
	dbName := "test_api_rebalance"
	directBackup := buildRebalanceBackupViaCLI(t, r, env, dbName, "t1")
	actionsBackup := buildRebalanceBackupViaCLI(t, r, env, dbName, "t2")

	log.Debug().Msg("Run `clickhouse-backup server` in background")
	env.DockerExecBackgroundNoError(r, "clickhouse-backup", "bash", "-ce", "clickhouse-backup server &>>/tmp/clickhouse-backup-server.log")
	defer func() {
		_ = env.DockerExec("clickhouse-backup", "pkill", "-n", "-f", "clickhouse-backup")
	}()
	waitForAPIServerReady(r, env, 30*time.Second)

	// --- Scenario 1: dedicated POST /backup/rebalance/{name} (httpRebalanceHandler) ---
	log.Debug().Msg("Check POST /backup/rebalance/{name}?dry-run")
	out, err := env.DockerExecOut("clickhouse-backup", "bash", "-ce", fmt.Sprintf("curl -sfL -XPOST 'http://localhost:7171/backup/rebalance/%s?dry-run'", directBackup))
	r.NoError(err, "%s\nunexpected POST /backup/rebalance?dry-run error: %v", out, err)
	r.Contains(out, "acknowledged")
	waitForAPIOperationStatus(r, env, parseAPIOperationID(r, out), "rebalance", 120*time.Second)
	tableJSON, err := env.DockerExecOut("clickhouse-backup", "cat", fmt.Sprintf("/var/lib/clickhouse/backup/%s/metadata/%s/t1.json", directBackup, dbName))
	r.NoError(err, tableJSON)
	r.NotContains(tableJSON, "hdd2", "dry-run must not rewrite table metadata")

	log.Debug().Msg("Check POST /backup/rebalance/{name}")
	out, err = env.DockerExecOut("clickhouse-backup", "bash", "-ce", fmt.Sprintf("curl -sfL -XPOST 'http://localhost:7171/backup/rebalance/%s'", directBackup))
	r.NoError(err, "%s\nunexpected POST /backup/rebalance error: %v", out, err)
	r.Contains(out, "acknowledged")
	waitForAPIOperationStatus(r, env, parseAPIOperationID(r, out), "rebalance", 120*time.Second)
	tableJSON, err = env.DockerExecOut("clickhouse-backup", "cat", fmt.Sprintf("/var/lib/clickhouse/backup/%s/metadata/%s/t1.json", directBackup, dbName))
	r.NoError(err, tableJSON)
	r.Contains(tableJSON, "hdd2", "parts must move to hdd2 in table metadata")

	// rebalance metrics must reflect a successful run
	waitForAPIMetricsContains(r, env, 30*time.Second, "clickhouse_backup_last_rebalance_status 1")
	metricsOut, err := env.DockerExecOut("clickhouse-backup", "curl", "-sL", "http://localhost:7171/metrics")
	r.NoError(err, "%s\nunexpected GET /metrics error: %v", metricsOut, err)
	r.Regexp(regexp.MustCompile(`clickhouse_backup_successful_rebalances\s+[1-9]\d*`), metricsOut)
	r.Regexp(regexp.MustCompile(`clickhouse_backup_last_rebalance_duration\s+\d+`), metricsOut)

	// --- Scenario 2: POST /backup/actions with a `rebalance` command ---
	log.Debug().Msg("Check POST /backup/actions with rebalance command")
	rebalanceAction := fmt.Sprintf("rebalance --tables=%s.t2 %s", dbName, actionsBackup)
	out, err = env.DockerExecOut("clickhouse-backup", "bash", "-ce", fmt.Sprintf("curl -sfL -XPOST -d '{\"command\":\"%s\"}' 'http://localhost:7171/backup/actions'", rebalanceAction))
	r.NoError(err, "%s\nunexpected POST /backup/actions error: %v", out, err)
	r.Contains(out, "acknowledged")
	r.Contains(out, rebalanceAction)
	waitForAPIActionStatus(r, env, rebalanceAction, status.SuccessStatus, 120*time.Second)

	// the actions rebalance is reflected in /metrics and the GET /backup/actions log
	waitForAPIMetricsContains(r, env, 30*time.Second, "clickhouse_backup_last_rebalance_status 1")
	actionsLog, err := env.DockerExecOut("clickhouse-backup", "curl", "-sfL", "http://localhost:7171/backup/actions?filter=rebalance")
	r.NoError(err, "%s\nunexpected GET /backup/actions?filter=rebalance error: %v", actionsLog, err)
	r.Contains(actionsLog, rebalanceAction)
	r.NotContains(actionsLog, "\"status\":\"error\"")

	// Cleanup
	for _, b := range []string{directBackup, actionsBackup} {
		env.DockerExecNoError(r, "clickhouse-backup", "bash", "-ce", "clickhouse-backup delete local "+b+" 2>/dev/null || true")
	}
	r.NoError(env.dropDatabase(dbName, true))
	env.DockerExecNoError(r, "clickhouse-backup", "pkill", "-n", "-f", "clickhouse-backup")
}

// buildRebalanceBackupViaCLI creates a table on the hot_and_cold policy (all inserts
// deterministically land on the default disk, move_factor=0), backs it up with the CLI
// inside the clickhouse-backup container, then moves the live 202402 partition to hdd2
// so the backup part layout becomes stale and `rebalance` has something to align.
// Returns the backup name.
func buildRebalanceBackupViaCLI(t *testing.T, r *require.Assertions, env *TestEnvironment, dbName, tableName string) string {
	backupName := fmt.Sprintf("%s_%s", dbName, tableName)
	env.DockerExecNoError(r, "clickhouse-backup", "bash", "-ce", "clickhouse-backup delete local "+backupName+" 2>/dev/null || true")

	env.queryWithNoError(t, r, "CREATE DATABASE IF NOT EXISTS "+dbName)
	env.queryWithNoError(t, r, fmt.Sprintf(
		"CREATE TABLE %s.%s (id UInt64, dt DateTime) ENGINE=MergeTree() PARTITION BY toYYYYMM(dt) ORDER BY id SETTINGS storage_policy='hot_and_cold'",
		dbName, tableName,
	))
	env.queryWithNoError(t, r, fmt.Sprintf("SYSTEM STOP MERGES %s.%s", dbName, tableName))
	for _, month := range []string{"2024-01-01", "2024-02-01"} {
		env.queryWithNoError(t, r, fmt.Sprintf(
			"INSERT INTO %s.%s SELECT number, toDateTime('%s 00:00:00') + number FROM numbers(100)",
			dbName, tableName, month,
		))
	}
	env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "create", "--tables="+dbName+"."+tableName, backupName)
	env.queryWithNoError(t, r, fmt.Sprintf("ALTER TABLE %s.%s MOVE PARTITION ID '202402' TO DISK 'hdd2'", dbName, tableName))
	return backupName
}

// TestWatchIncrementalSkipDisks reproduces the Slack-reported scenario where a
// tiered table moves a partition from the hot (default) disk to a cold object
// disk listed in clickhouse.skip_disks, and the next incremental backup must
// skip the now-cold partition instead of attempting an object-disk server-side
// blob copy (which, for the reporter, failed with Azure 404 Container Not Found
// and eventually tripped the watch loop's "too many errors" circuit breaker).
//
// The cold tier here is a cache disk wrapping an s3 object disk, mirroring the
// reporter's azure_cold + azure_cold_cache topology: both disks share one
// metadata_path, so GetDisks collapses them to the underlying name. The
// increment is created with --diff-from-remote, the exact CreateToRemote path
// the `watch` loop uses for increment backups (pkg/backup/watch.go).
func TestWatchIncrementalSkipDisks(t *testing.T) {
	version := os.Getenv("CLICKHOUSE_VERSION")
	if compareVersion(version, "22.8") < 0 {
		t.Skipf("requires ClickHouse >= 22.8 for `type: cache` disk over s3, current version %s", version)
	}

	env, r := NewTestEnvironment(t)
	defer env.Cleanup(t, r)
	env.connectWithWait(t, r, 0*time.Second, 1*time.Second, 1*time.Minute)

	// Cold tier = cache disk wrapping an s3 object disk (azure_cold + azure_cold_cache analogue).
	env.DockerExecNoError(r, "clickhouse", "bash", "-xc", `
cat > /etc/clickhouse-server/config.d/skip_disk_tiered.xml <<'XML'
<clickhouse>
  <storage_configuration>
    <disks>
      <s3_cold>
        <type>s3</type>
        <endpoint>https://minio:9000/clickhouse/skip_disk_cold/</endpoint>
        <access_key_id>access_key</access_key_id>
        <secret_access_key>it_is_my_super_secret_key</secret_access_key>
        <skip_access_check>true</skip_access_check>
      </s3_cold>
      <s3_cold_cache>
        <type>cache</type>
        <disk>s3_cold</disk>
        <path>/var/lib/clickhouse/filesystem_caches/s3_cold_cache_test/</path>
        <max_size>1073741824</max_size>
      </s3_cold_cache>
    </disks>
    <policies>
      <skip_disk_tiered>
        <volumes>
          <hot><disk>default</disk></hot>
          <cold><disk>s3_cold_cache</disk></cold>
        </volumes>
        <!-- default move_factor=0.1 lets the background MergeTreePartsMover push parts from hot to cold
             when the runner disk has <10% free space, racing the explicit MOVE PARTITION TO VOLUME below -->
        <move_factor>0</move_factor>
      </skip_disk_tiered>
    </policies>
  </storage_configuration>
</clickhouse>
XML
`)
	env.ch.Close()
	r.NoError(env.tc.RestartContainer(t, "clickhouse"))
	env.connectWithWait(t, r, 3*time.Second, 1500*time.Millisecond, 3*time.Minute)

	dbName := "test_watch_incr_skip"
	tableName := "tiered"
	fullBackup := "test_watch_incr_skip_full"
	incrBackup := "test_watch_incr_skip_increment"

	// Clean any leftovers from previous runs.
	for _, b := range []string{incrBackup, fullBackup} {
		env.DockerExecNoError(r, "clickhouse-backup", "bash", "-ce", "clickhouse-backup -c /etc/clickhouse-backup/config-s3.yml delete remote "+b+" 2>/dev/null || true")
		env.DockerExecNoError(r, "clickhouse-backup", "bash", "-ce", "clickhouse-backup -c /etc/clickhouse-backup/config-s3.yml delete local "+b+" 2>/dev/null || true")
	}
	r.NoError(env.dropDatabase(dbName, true))

	env.queryWithNoError(t, r, "CREATE DATABASE "+dbName)
	env.queryWithNoError(t, r, "CREATE TABLE "+dbName+"."+tableName+" (id UInt64, p UInt8) ENGINE=MergeTree() PARTITION BY p ORDER BY id SETTINGS storage_policy='skip_disk_tiered'")
	// Partition 1 lands on the hot (default) disk.
	env.queryWithNoError(t, r, "INSERT INTO "+dbName+"."+tableName+" SELECT number, 1 FROM numbers(100)")

	// Parent (full) backup: partition 1 is on hot, captured normally. No parent => skip_disks bug can't fire here.
	env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "-c", "/etc/clickhouse-backup/config-s3.yml", "create_remote", "--tables="+dbName+".*", fullBackup)
	env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "-c", "/etc/clickhouse-backup/config-s3.yml", "delete", "local", fullBackup)

	// Move partition 1 to the cold (skipped) object disk, as past-TTL tiering would.
	env.queryWithNoError(t, r, "ALTER TABLE "+dbName+"."+tableName+" MOVE PARTITION 1 TO VOLUME 'cold'")
	var coldParts uint64
	r.NoError(env.ch.SelectSingleRowNoCtx(&coldParts, "SELECT count() FROM system.parts WHERE active AND database='"+dbName+"' AND `table`='"+tableName+"' AND disk_name LIKE 's3_cold%'"))
	r.Equal(uint64(1), coldParts, "partition 1 should live on the cold s3 disk after MOVE PARTITION TO VOLUME 'cold'")

	// A new partition lands on hot, giving the increment real work on a non-skipped disk.
	env.queryWithNoError(t, r, "INSERT INTO "+dbName+"."+tableName+" SELECT number, 2 FROM numbers(50)")

	// Incremental backup with the cold disk skipped — same CreateToRemote(diffFromRemote) path `watch` uses.
	out, err := env.DockerExecOut("clickhouse-backup", "bash", "-ce",
		"CLICKHOUSE_SKIP_DISKS=s3_cold,s3_cold_cache clickhouse-backup -c /etc/clickhouse-backup/config-s3.yml create_remote --diff-from-remote="+fullBackup+" --tables="+dbName+".* "+incrBackup)
	r.NoError(err, "incremental create_remote must not fail when a moved partition lives on a skipped object disk:\n%s", out)

	// The increment metadata must NOT contain any parts on the skipped cold disk,
	// but must still back up the new hot partition on `default`.
	type partMeta struct {
		Name string `json:"name"`
	}
	type tableMetaJSON struct {
		Parts map[string][]partMeta `json:"parts"`
	}
	metaPath := path.Join("/var/lib/clickhouse/backup", incrBackup, "metadata", common.TablePathEncode(dbName), common.TablePathEncode(tableName)+".json")
	metaOut, err := env.DockerExecOut("clickhouse-backup", "cat", metaPath)
	r.NoError(err, "cat %s: %s", metaPath, metaOut)
	var tm tableMetaJSON
	r.NoError(json.Unmarshal([]byte(metaOut), &tm))
	for _, coldDisk := range []string{"s3_cold", "s3_cold_cache"} {
		_, found := tm.Parts[coldDisk]
		r.Falsef(found, "increment must not back up parts on skipped disk %s; metadata=%s", coldDisk, metaOut)
	}
	r.NotEmptyf(tm.Parts["default"], "increment should back up the new hot partition on default; metadata=%s", metaOut)

	// End-to-end: restoring the increment chain yields ONLY the hot partition (50
	// rows). skip_disks=cold means "cold data is not part of the backup": the
	// partition that moved to the skipped cold disk is intentionally absent from
	// the increment and is NOT inherited from the parent (full) backup on restore.
	// This is the desired semantics — the cold tier is expected to stay durable in
	// its own object storage, outside clickhouse-backup.
	env.queryWithNoError(t, r, "DROP TABLE "+dbName+"."+tableName+" SYNC")
	env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "-c", "/etc/clickhouse-backup/config-s3.yml", "delete", "local", incrBackup)
	env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "-c", "/etc/clickhouse-backup/config-s3.yml", "restore_remote", "--rm", incrBackup)
	env.checkCount(r, 1, 50, "SELECT count() FROM "+dbName+"."+tableName)

	// Cleanup and restore the default ClickHouse storage configuration.
	env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "-c", "/etc/clickhouse-backup/config-s3.yml", "delete", "remote", incrBackup)
	env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "-c", "/etc/clickhouse-backup/config-s3.yml", "delete", "remote", fullBackup)
	env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "-c", "/etc/clickhouse-backup/config-s3.yml", "delete", "local", incrBackup)
	r.NoError(env.dropDatabase(dbName, true))
	env.DockerExecNoError(r, "clickhouse", "rm", "-f", "/etc/clickhouse-server/config.d/skip_disk_tiered.xml")
	env.DockerExecNoError(r, "minio", "rm", "-rf", "/minio/data/clickhouse/skip_disk_cold")
	env.ch.Close()
	r.NoError(env.tc.RestartContainer(t, "clickhouse"))
	env.connectWithWait(t, r, 3*time.Second, 1500*time.Millisecond, 3*time.Minute)
}

func testAPIRestart(r *require.Assertions, env *TestEnvironment) {
	out, err := env.DockerExecOut("clickhouse-backup", "bash", "-ce", "curl -sfL -XPOST 'http://localhost:7171/restart'")
	log.Debug().Msg(out)
	r.NoError(err, "%s\nunexpected POST /restart error %v", out, err)
	r.Contains(out, "acknowledged")

	//some actions need time for restart
	time.Sleep(6 * time.Second)

	var inProgressActions uint64
	r.NoError(env.ch.SelectSingleRowNoCtx(&inProgressActions, "SELECT count() FROM system.backup_actions WHERE status!=?", status.CancelStatus))
	r.Equal(uint64(0), inProgressActions)
}

func testAPIBackupStatus(t *testing.T, r *require.Assertions, env *TestEnvironment) {
	log.Debug().Msg("Check system.backup_actions with /backup/actions call")
	env.queryWithNoError(t, r, "SELECT count() FROM system.backup_actions")

	out, err := env.DockerExecOut("clickhouse-backup", "curl", "-sL", "http://localhost:7171/backup/status")
	r.NoError(err, "/backup/status unexpected error: %v", err)
	r.True(strings.Trim(out, " \r\n\t") != "", "unexpected empty output for /backup/status")
	r.Contains(out, `"command"`)
	r.Contains(out, `"status"`)
	r.Contains(out, `"start"`)
	r.Contains(out, `"finish"`)
	r.NotContains(out, `"error"`)
}

func testAPIBackupActions(r *require.Assertions, env *TestEnvironment) {
	runClickHouseClientInsertSystemBackupActions(r, env, []string{"create_remote actions_backup1"}, true)
	// create_remote must propagate success status to its create+upload sub-commands
	waitForAPIMetricsContains(r, env, 30*time.Second,
		"clickhouse_backup_last_create_remote_status 1",
		"clickhouse_backup_last_create_status 1",
		"clickhouse_backup_last_upload_status 1",
		// no broken parts tolerated in this backup, see https://github.com/Altinity/clickhouse-backup/issues/1418
		"clickhouse_backup_failed_parts_count 0",
	)

	runClickHouseClientInsertSystemBackupActions(r, env, []string{"delete local actions_backup1", "restore_remote --rm actions_backup1"}, true)
	// restore_remote must propagate success status to its download+restore sub-commands
	waitForAPIMetricsContains(r, env, 30*time.Second,
		"clickhouse_backup_last_restore_remote_status 1",
		"clickhouse_backup_last_download_status 1",
		"clickhouse_backup_last_restore_status 1",
	)

	// delete must update the delete metrics the same way as POST /backup/delete/{where}/{name}
	successfulDeletes := readAPIMetric(r, env, "clickhouse_backup_successful_deletes")
	failedDeletes := readAPIMetric(r, env, "clickhouse_backup_failed_deletes")
	inProgressCommands := readAPIMetric(r, env, "clickhouse_backup_in_progress_commands")
	runClickHouseClientInsertSystemBackupActions(r, env, []string{"delete local actions_backup1", "delete remote actions_backup1"}, false)
	r.Equal(successfulDeletes+2, readAPIMetric(r, env, "clickhouse_backup_successful_deletes"), "each delete in system.backup_actions must increment clickhouse_backup_successful_deletes")
	r.Equal(failedDeletes, readAPIMetric(r, env, "clickhouse_backup_failed_deletes"))
	r.Equal(float64(1), readAPIMetric(r, env, "clickhouse_backup_last_delete_status"))
	r.Equal(inProgressCommands, readAPIMetric(r, env, "clickhouse_backup_in_progress_commands"))

	runClickHouseClientInsertSystemBackupActions(r, env, []string{"create actions_backup2"}, true)
	runClickHouseClientInsertSystemBackupActions(r, env, []string{"upload actions_backup2"}, true)
	runClickHouseClientInsertSystemBackupActions(r, env, []string{"delete local actions_backup2"}, false)
	runClickHouseClientInsertSystemBackupActions(r, env, []string{"download actions_backup2"}, true)
	runClickHouseClientInsertSystemBackupActions(r, env, []string{"restore --rm actions_backup2"}, true)
	runClickHouseClientInsertSystemBackupActions(r, env, []string{"delete local actions_backup2", "delete remote actions_backup2"}, false)

	inProgressActions := make([]struct {
		Command string `ch:"command"`
		Status  string `ch:"status"`
	}, 0)
	r.NoError(env.ch.StructSelect(&inProgressActions, "SELECT command, status FROM system.backup_actions WHERE command LIKE '%actions%' AND status IN (?,?)", status.InProgressStatus, status.ErrorStatus))
	r.Equal(0, len(inProgressActions), "inProgressActions=%+v", inProgressActions)

	var actionsBackups uint64
	r.NoError(env.ch.SelectSingleRowNoCtx(&actionsBackups, "SELECT count() FROM system.backup_list WHERE name LIKE 'backup_action%'"))
	r.Equal(uint64(0), actionsBackups)

	// server runs with TZ=Asia/Kolkata (UTC+5:30), start/finish/created must be comparable with now(), https://github.com/Altinity/clickhouse-backup/issues/1687
	var actionsInFuture, recentActions, backupsInFuture uint64
	r.NoError(env.ch.SelectSingleRowNoCtx(&actionsInFuture, "SELECT count() FROM system.backup_actions WHERE start > now() OR finish > now() SETTINGS empty_result_for_aggregation_by_empty_set=0"))
	r.Equal(uint64(0), actionsInFuture, "system.backup_actions start/finish must be written in UTC\n%s", dumpBackupActions(r, env))
	r.NoError(env.ch.SelectSingleRowNoCtx(&recentActions, "SELECT count() FROM system.backup_actions WHERE command='create actions_backup2' AND start >= now() - INTERVAL 1 HOUR SETTINGS empty_result_for_aggregation_by_empty_set=0"))
	r.Equal(uint64(1), recentActions, "system.backup_actions start must be written in UTC\n%s", dumpBackupActions(r, env))
	r.NoError(env.ch.SelectSingleRowNoCtx(&backupsInFuture, "SELECT count() FROM system.backup_list WHERE created > now() SETTINGS empty_result_for_aggregation_by_empty_set=0"))
	r.Equal(uint64(0), backupsInFuture, "system.backup_list created must be written in UTC")

	out, err := env.DockerExecOut("clickhouse-backup", "curl", "-sL", "http://localhost:7171/metrics")
	r.NoError(err, "%s\nunexpected error: %v", out, err)
	r.Contains(out, "clickhouse_backup_last_create_remote_status 1")
	r.Contains(out, "clickhouse_backup_last_create_status 1")
	r.Contains(out, "clickhouse_backup_last_upload_status 1")
	r.Contains(out, "clickhouse_backup_last_delete_status 1")
	r.Contains(out, "clickhouse_backup_last_download_status 1")
	r.Contains(out, "clickhouse_backup_last_restore_status 1")
	r.Regexp(regexp.MustCompile(`clickhouse_backup_local_data_size\s+\d+`), out)
}

func testAPIWatchAndKill(r *require.Assertions, env *TestEnvironment) {
	log.Debug().Msg("Check /backup/watch + /backup/kill")
	runKillCommand := func(command string) {
		out, err := env.DockerExecOut("clickhouse-backup", "bash", "-ce", fmt.Sprintf("curl -sfL 'http://localhost:7171/backup/kill?command=%s'", command))
		r.NoError(err, "%s\nunexpected GET /kill error: %v", out, err)
	}
	checkWatchBackup := func(expectedCount uint64) {
		var watchBackups uint64
		r.NoError(env.ch.SelectSingleRowNoCtx(&watchBackups, "SELECT count() FROM system.backup_list WHERE name LIKE 'shard%'"))
		r.Equal(expectedCount, watchBackups)
	}

	checkCanceledCommand := func(expectedCount int) {
		canceledCommands := make([]struct {
			Status  string `ch:"status"`
			Command string `ch:"command"`
		}, 0)
		r.NoError(env.ch.StructSelect(&canceledCommands, "SELECT status, command FROM system.backup_actions WHERE command LIKE 'watch%'"))
		r.Equal(expectedCount, len(canceledCommands))
		for i := range canceledCommands {
			r.Equal("watch", canceledCommands[i].Command)
			r.Equal(status.CancelStatus, canceledCommands[i].Status)
		}
	}

	checkWatchBackup(1)
	runKillCommand("watch")
	checkCanceledCommand(1)

	out, err := env.DockerExecOut("clickhouse-backup", "bash", "-ce", "curl -sfL 'http://localhost:7171/backup/watch'")
	r.NoError(err, "%s\nunexpected GET /backup/watch error: %v", out, err)
	time.Sleep(7 * time.Second)

	checkWatchBackup(1)
	runKillCommand("watch")
	checkCanceledCommand(2)
}

func testAPIBackupDelete(r *require.Assertions, env *TestEnvironment) {
	log.Debug().Msg("Check /backup/delete/{where}/{name}")
	for i := 1; i <= apiBackupNumber; i++ {
		out, err := env.DockerExecOut("clickhouse-backup", "bash", "-ce", fmt.Sprintf("curl -sfL -XPOST 'http://localhost:7171/backup/delete/local/z_backup_%d'", i))
		r.NoError(err, "%s\nunexpected POST /backup/delete/local error: %v", out, err)
		r.NotContains(out, "another operation is currently running")
		r.NotContains(out, "\"status\":\"error\"")
		out, err = env.DockerExecOut("clickhouse-backup", "bash", "-ce", fmt.Sprintf("curl -sfL -XPOST 'http://localhost:7171/backup/delete/remote/z_backup_%d'", i))
		r.NoError(err, "%s\nunexpected POST /backup/delete/remote error: %v", out, err)
		r.NotContains(out, "another operation is currently running")
		r.NotContains(out, "\"status\":\"error\"")
	}
	out, err := env.DockerExecOut("clickhouse-backup", "curl", "-sL", "http://localhost:7171/metrics")
	r.NoError(err, "%s\nunexpected GET /metrics error: %v", out, err)
	r.Contains(out, "clickhouse_backup_last_delete_status 1")

	out, err = env.DockerExecOut("clickhouse-backup", "bash", "-ce", fmt.Sprintf("curl -sfL -XGET 'http://localhost:7171/backup/list'"))
	r.NoError(err, "%s\nunexpected GET /backup/list error: %v", out, err)
	scanner := bufio.NewScanner(strings.NewReader(out))
	for scanner.Scan() {
		type backupJSON struct {
			Name           string `json:"name"`
			Created        string `json:"created"`
			Size           uint64 `json:"size,omitempty"`
			Location       string `json:"location"`
			RequiredBackup string `json:"required"`
			Desc           string `json:"desc"`
		}
		listItem := backupJSON{}
		r.NoError(json.Unmarshal(scanner.Bytes(), &listItem))
		out, err = env.DockerExecOut("clickhouse-backup", "bash", "-ce", fmt.Sprintf("curl -sfL -XPOST 'http://localhost:7171/backup/delete/%s/%s'", listItem.Location, listItem.Name))
		r.NoError(err, "%s\nunexpected POST /backup/delete/%s/%s error: %v", out, listItem.Location, listItem.Name, err)
	}

	r.NoError(scanner.Err())

}

func testAPIBackupClean(r *require.Assertions, env *TestEnvironment) {
	log.Debug().Msg("Check /backup/clean/, /backup/clean_remote_broken/, backup/clean_local_broken/  and /backup/actions fot these two commands")

	out, err := env.DockerExecOut("clickhouse-backup", "bash", "-ce", fmt.Sprintf("curl -sfL -XPOST 'http://localhost:7171/backup/clean'"))
	r.NoError(err, "%s\nunexpected POST /backup/clean error: %v", out, err)
	r.NotContains(out, "another operation is currently running")
	r.NotContains(out, "\"status\":\"error\"")

	out, err = env.DockerExecOut("clickhouse-backup", "bash", "-ce", fmt.Sprintf("curl -sfL -XPOST 'http://localhost:7171/backup/clean/remote_broken'"))
	r.NoError(err, "%s\nunexpected POST /backup/clean/remote_broken error: %v", out, err)
	r.NotContains(out, "another operation is currently running")
	r.NotContains(out, "\"status\":\"error\"")

	out, err = env.DockerExecOut("clickhouse-backup", "bash", "-ce", fmt.Sprintf("curl -sfL -XPOST 'http://localhost:7171/backup/clean/local_broken'"))
	r.NoError(err, "%s\nunexpected POST /backup/clean/local_broken error: %v", out, err)
	r.NotContains(out, "another operation is currently running")
	r.NotContains(out, "\"status\":\"error\"")

	runClickHouseClientInsertSystemBackupActions(r, env, []string{"clean", "clean_remote_broken", "clean_local_broken"}, false)

	testAPIBackupCleanBrokenRetention(r, env)
}

// testAPIBackupCleanBrokenRetention verifies https://github.com/Altinity/clickhouse-backup/issues/1772
func testAPIBackupCleanBrokenRetention(r *require.Assertions, env *TestEnvironment) {
	log.Debug().Msg("Check clean_broken_retention via system.backup_actions")
	tc := s3CleanBrokenRetentionCase()
	_, objRoot := env.resolveConfigPaths(r, tc.configFile)
	objRoot = tc.pathPrefix + objRoot
	suffix := time.Now().UnixNano()
	orphan := fmt.Sprintf("api_cbr_orphan_%d", suffix)
	orphanKept := fmt.Sprintf("api_cbr_keep_%d", suffix)
	for _, name := range []string{orphan, orphanKept} {
		tc.plant(env, r, objRoot, name)
		tc.assertExists(env, r, objRoot, name)
	}
	runCommand := func(command string) {
		runClickHouseClientInsertSystemBackupActions(r, env, []string{command}, true)
		var commandStatus, commandError string
		r.NoError(env.ch.SelectSingleRowNoCtx(&commandStatus, "SELECT status FROM system.backup_actions WHERE command=?", command))
		r.NoError(env.ch.SelectSingleRowNoCtx(&commandError, "SELECT error FROM system.backup_actions WHERE command=?", command))
		r.Equal(status.SuccessStatus, commandStatus, "%s error: %s", command, commandError)
	}
	includeArg := fmt.Sprintf("--include=api_cbr_*_%d", suffix)

	// without --commit nothing is deleted
	runCommand("clean_broken_retention " + includeArg)
	tc.assertExists(env, r, objRoot, orphan)
	tc.assertExists(env, r, objRoot, orphanKept)

	runCommand("clean_broken_retention --commit " + includeArg + " --exclude=" + orphanKept)
	tc.assertGone(env, r, objRoot, orphan)
	tc.assertExists(env, r, objRoot, orphanKept)

	runCommand("clean_broken_retention --commit " + includeArg)
	tc.assertGone(env, r, objRoot, orphanKept)
}

// testAPIBackupActionsSkipCommands verifies https://github.com/Altinity/clickhouse-backup/issues/1359
// when api.backup_actions_skip_commands contains "list", neither GET /backup/list nor
// INSERT INTO system.backup_actions ('list ...') must produce rows in system.backup_actions.
func testAPIBackupActionsSkipCommands(t *testing.T, r *require.Assertions, env *TestEnvironment) {
	log.Debug().Msg("Check api.backup_actions_skip_commands excludes 'list' from system.backup_actions")

	// Restart deterministically: kill the previous `server --watch`, wait until it
	// actually exits (so it releases :7171 before the new process binds), then start
	// the skip-enabled server and poll until it serves requests. Fixed sleeps here
	// flaked in CI because the old server hadn't released the port / the new one
	// wasn't ready before commands were issued.
	env.DockerExecNoError(r, "clickhouse-backup", "pkill", "-n", "-f", "clickhouse-backup")
	// `[c]lickhouse-backup` so pgrep does not match its own `bash -ce` command line.
	env.DockerExecNoError(r, "clickhouse-backup", "bash", "-ce", "for i in $(seq 1 30); do pgrep -f '[c]lickhouse-backup server' >/dev/null 2>&1 || exit 0; sleep 1; done; echo 'previous backup server did not exit'; exit 1")
	env.DockerExecBackgroundNoError(r, "clickhouse-backup", "bash", "-ce", "API_BACKUP_ACTIONS_SKIP_COMMANDS=list clickhouse-backup server &>>/tmp/clickhouse-backup-server.log")
	env.DockerExecNoError(r, "clickhouse-backup", "bash", "-ce", "for i in $(seq 1 30); do curl -sfL 'http://localhost:7171/backup/list' >/dev/null 2>&1 && exit 0; sleep 1; done; echo 'restarted clickhouse-backup server is not ready'; exit 1")

	// snapshot after restart — in-memory async status is cleared on restart
	var listRowsBefore uint64
	r.NoError(env.ch.SelectSingleRowNoCtx(&listRowsBefore, "SELECT count() FROM system.backup_actions WHERE command LIKE 'list%'"))

	for i := 0; i < 3; i++ {
		out, err := env.DockerExecOut("clickhouse-backup", "bash", "-ce", "curl -sfL -XGET 'http://localhost:7171/backup/list'")
		r.NoError(err, "%s\nunexpected GET /backup/list error: %v", out, err)
	}
	out, err := env.DockerExecOut("clickhouse-backup", "bash", "-ce", "curl -sfL -XGET 'http://localhost:7171/backup/list/local'")
	r.NoError(err, "%s\nunexpected GET /backup/list/local error: %v", out, err)

	// system.backup_list is a URL table engine pointing at GET /backup/list,
	// so this also exercises the skip path through ClickHouse itself.
	for i := 0; i < 3; i++ {
		env.queryWithNoError(t, r, "SELECT * FROM system.backup_list FORMAT Null")
	}
	time.Sleep(2 * time.Second)

	var listRowsAfter uint64
	r.NoError(env.ch.SelectSingleRowNoCtx(&listRowsAfter, "SELECT count() FROM system.backup_actions WHERE command LIKE 'list%'"))
	r.Equal(listRowsBefore, listRowsAfter, "expected no new 'list%%' rows in system.backup_actions, before=%d after=%d", listRowsBefore, listRowsAfter)

	var createRows uint64
	runClickHouseClientInsertSystemBackupActions(r, env, []string{"create skip_commands_test"}, true)
	r.NoError(env.ch.SelectSingleRowNoCtx(&createRows, "SELECT count() FROM system.backup_actions WHERE command='create skip_commands_test' AND status=?", status.SuccessStatus))
	actionsDump := ""
	if createRows != 1 {
		// Either the command ended non-success, or it was recorded more than once
		// (e.g. registered both by the API handler and by the CLI it re-enters).
		// Dump every row so the assertion message says which of the two happened.
		actionsDump = dumpBackupActions(r, env)
		logOut, _ := env.DockerExecOut("clickhouse-backup", "bash", "-ce", "tail -n 200 /tmp/clickhouse-backup-server.log")
		log.Error().Msgf("unexpected `create skip_commands_test` rows\n%s\nclickhouse-backup server log tail:\n%s", actionsDump, logOut)
	}
	r.Equal(uint64(1), createRows, "`create skip_commands_test` must be recorded in system.backup_actions exactly once with status=%s, got %d\n%s", status.SuccessStatus, createRows, actionsDump)
	runClickHouseClientInsertSystemBackupActions(r, env, []string{"delete local skip_commands_test"}, false)
}

// dumpBackupActions renders the whole in-memory async status list, so an assertion
// about system.backup_actions can report what is actually recorded there instead of
// just a row count.
func dumpBackupActions(r *require.Assertions, env *TestEnvironment) string {
	rows := make([]struct {
		Command     string    `ch:"command"`
		Status      string    `ch:"status"`
		Start       time.Time `ch:"start"`
		Finish      time.Time `ch:"finish"`
		Error       string    `ch:"error"`
		OperationId string    `ch:"operation_id"`
	}, 0)
	r.NoError(env.ch.StructSelect(&rows, "SELECT command, status, start, finish, error, operation_id FROM system.backup_actions ORDER BY start"))
	dump := fmt.Sprintf("system.backup_actions (%d rows):", len(rows))
	for _, row := range rows {
		dump += fmt.Sprintf("\n  command=%q status=%q start=%s finish=%s operation_id=%q error=%q",
			row.Command, row.Status, row.Start, row.Finish, row.OperationId, row.Error)
	}
	return dump
}

func testAPIMetrics(r *require.Assertions, env *TestEnvironment) {
	log.Debug().Msg("Check /metrics clickhouse_backup_last_backup_size_remote")
	var lastRemoteSize uint64
	r.NoError(env.ch.SelectSingleRowNoCtx(&lastRemoteSize, "SELECT size FROM system.backup_list WHERE name='z_backup_5' AND location='remote'"))

	var longSchemaTotalBytes uint64
	if compareVersion(os.Getenv("CLICKHOUSE_VERSION"), "20.8") >= 0 {
		r.NoError(env.ch.SelectSingleRowNoCtx(&longSchemaTotalBytes, "SELECT sum(total_bytes) FROM system.tables WHERE database='long_schema'"))
	} else {
		r.NoError(env.ch.SelectSingleRowNoCtx(&longSchemaTotalBytes, "SELECT sum(bytes_on_disk) FROM system.parts WHERE database='long_schema'"))
	}
	var metricsTotalBytes float64
	r.NoError(env.ch.SelectSingleRowNoCtx(&metricsTotalBytes, "SELECT value FROM system.asynchronous_metrics WHERE metric='TotalBytesOfMergeTreeTables'"))

	r.Greater(longSchemaTotalBytes, uint64(0))
	r.Greater(lastRemoteSize, longSchemaTotalBytes)

	// UpdateBackupMetrics is now synchronous in the request handlers (before status=success / before HTTP response),
	// but the background watch loop may still be refreshing metrics on its own cadence. Poll briefly so we
	// don't race a transient snapshot taken between a watch iteration's create and its metrics refresh.
	expectedNumberLocal := fmt.Sprintf("clickhouse_backup_number_backups_local %d", apiBackupNumber)
	expectedNumberRemote := fmt.Sprintf("clickhouse_backup_number_backups_remote %d", apiBackupNumber+1) // +1 watch backup
	expectedLastRemoteSize := fmt.Sprintf("clickhouse_backup_last_backup_size_remote %d", lastRemoteSize)

	var out string
	var err error
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		out, err = env.DockerExecOut("clickhouse-backup", "curl", "-sL", "http://localhost:7171/metrics")
		if err == nil &&
			strings.Contains(out, expectedLastRemoteSize) &&
			strings.Contains(out, expectedNumberLocal) &&
			strings.Contains(out, expectedNumberRemote) {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}

	r.NoError(err, "%s\nunexpected GET /metrics error: %v", out, err)
	r.Contains(out, expectedLastRemoteSize)

	log.Debug().Msg("Check /metrics clickhouse_backup_number_backups_*")
	if !strings.Contains(out, expectedNumberLocal) {
		listOut, listErr := env.DockerExecOut("clickhouse-backup", "clickhouse-backup", "list", "local")
		r.NoError(listErr)
		log.Error().Msg(listOut)
		env.tc.dumpContainerInfo(context.Background(), "clickhouse-backup", env.testName)
		env.tc.dumpContainerInfo(context.Background(), "clickhouse", env.testName)
	}
	r.Contains(out, expectedNumberLocal)

	if !strings.Contains(out, expectedNumberRemote) {
		listOut, listErr := env.DockerExecOut("clickhouse-backup", "clickhouse-backup", "list", "remote")
		r.NoError(listErr)
		log.Error().Msg(listOut)
		env.tc.dumpContainerInfo(context.Background(), "clickhouse-backup", env.testName)
		env.tc.dumpContainerInfo(context.Background(), "clickhouse", env.testName)
	}
	r.Contains(out, expectedNumberRemote)
	r.Contains(out, "clickhouse_backup_number_backups_local_expected 0")
	r.Contains(out, "clickhouse_backup_number_backups_remote_expected 0")
	r.Regexp(`clickhouse_backup_local_data_size \d+`, out)
}

func testAPIDeleteLocalDownloadRestore(r *require.Assertions, env *TestEnvironment) {
	log.Debug().Msg("Check /backup/delete/local/{name} + /backup/download/{name} + /backup/restore/{name}?rm=1")
	out := strings.Builder{}
	for i := 1; i <= apiBackupNumber; i++ {
		deleteOut, err := env.DockerExecOut(
			"clickhouse-backup",
			"bash", "-ce",
			fmt.Sprintf("curl -sfL -XPOST \"http://localhost:7171/backup/delete/local/z_backup_%d\"", i),
		)
		out.WriteString(deleteOut)
		r.NoError(err, "%s\nunexpected POST /backup/delete/local error: %v", deleteOut, err)

		downloadOut, err := env.DockerExecOut(
			"clickhouse-backup",
			"bash", "-ce",
			fmt.Sprintf("curl -sfL -XPOST \"http://localhost:7171/backup/download/z_backup_%d?hardlink_exists_files=true\"", i),
		)
		out.WriteString(downloadOut)
		r.NoError(err, "%s\nunexpected POST /backup/download error: %v", downloadOut, err)
		downloadOperationId := parseAPIOperationID(r, downloadOut)
		waitForAPIOperationStatus(r, env, downloadOperationId, "download", 60*time.Second)

		restoreOut, err := env.DockerExecOut(
			"clickhouse-backup",
			"bash", "-ce",
			fmt.Sprintf("curl -sfL -XPOST \"http://localhost:7171/backup/restore/z_backup_%d?rm=1&drop=true\"", i),
		)
		out.WriteString(restoreOut)
		r.NoError(err, "%s\nunexpected POST /backup/restore error: %v", restoreOut, err)
		restoreOperationId := parseAPIOperationID(r, restoreOut)
		waitForAPIOperationStatus(r, env, restoreOperationId, "restore", 60*time.Second)
	}
	outText := out.String()
	r.NotContains(outText, "another operation is currently running")
	r.NotContains(outText, "\"status\":\"error\"")

	outActions, err := env.DockerExecOut("clickhouse-backup", "curl", "-sfL", "http://localhost:7171/backup/actions?filter=download")
	r.NoError(err, "%s\nunexpected GET /backup/actions?filter=download error: %v", outActions, err)
	r.NotContains(outActions, "\"status\":\"error\"")

	waitForAPIMetricsContains(r, env, 30*time.Second,
		"clickhouse_backup_last_delete_status 1",
		"clickhouse_backup_last_download_status 1",
		"clickhouse_backup_last_restore_status 1",
	)
}

// testAPISkipEmptyTables tests the skip-empty-tables query parameter for restore and restore_remote API endpoints
// https://github.com/Altinity/clickhouse-backup/issues/1265
func testAPISkipEmptyTables(t *testing.T, r *require.Assertions, env *TestEnvironment) {
	log.Debug().Msg("Check /backup/restore and /backup/restore_remote with skip-empty-tables parameter")

	backupName := "api_skip_empty_backup"

	// Create test database with tables - one with data and one empty
	env.queryWithNoError(t, r, "CREATE DATABASE IF NOT EXISTS test_api_skip_empty")
	env.queryWithNoError(t, r, "CREATE TABLE IF NOT EXISTS test_api_skip_empty.table_with_data (id UInt64) ENGINE=MergeTree() ORDER BY id")
	env.queryWithNoError(t, r, "CREATE TABLE IF NOT EXISTS test_api_skip_empty.empty_table (id UInt64) ENGINE=MergeTree() ORDER BY id")
	env.queryWithNoError(t, r, "INSERT INTO test_api_skip_empty.table_with_data SELECT number FROM numbers(50)")

	// Create and upload backup via API
	out, err := env.DockerExecOut("clickhouse-backup", "bash", "-ce", fmt.Sprintf("curl -sfL -XPOST 'http://localhost:7171/backup/create?name=%s'", backupName))
	r.NoError(err, "%s\nunexpected POST /backup/create error: %v", out, err)
	r.Contains(out, "acknowledged")
	waitForAPIOperationStatus(r, env, parseAPIOperationID(r, out), "create", 60*time.Second)

	out, err = env.DockerExecOut("clickhouse-backup", "bash", "-ce", fmt.Sprintf("curl -sfL -XPOST 'http://localhost:7171/backup/upload/%s'", backupName))
	r.NoError(err, "%s\nunexpected POST /backup/upload error: %v", out, err)
	r.Contains(out, "acknowledged")
	waitForAPIOperationStatus(r, env, parseAPIOperationID(r, out), "upload", 60*time.Second)

	// Drop database
	r.NoError(env.dropDatabase("test_api_skip_empty", true))

	// Test restore with skip-empty-tables parameter
	out, err = env.DockerExecOut("clickhouse-backup", "bash", "-ce", fmt.Sprintf("curl -sfL -XPOST 'http://localhost:7171/backup/restore/%s?rm=1&drop=true&skip-empty-tables=true'", backupName))
	r.NoError(err, "%s\nunexpected POST /backup/restore error: %v", out, err)
	r.Contains(out, "acknowledged")
	waitForAPIOperationStatus(r, env, parseAPIOperationID(r, out), "restore", 60*time.Second)

	// Verify only non-empty table exists (empty table should be skipped entirely)
	var tableCount uint64
	r.NoError(env.ch.SelectSingleRowNoCtx(&tableCount, "SELECT count() FROM system.tables WHERE database='test_api_skip_empty'"))
	r.Equal(uint64(1), tableCount, "Only table_with_data should be restored with --skip-empty-tables")

	// Verify data in table_with_data
	var dataCount uint64
	r.NoError(env.ch.SelectSingleRowNoCtx(&dataCount, "SELECT count() FROM test_api_skip_empty.table_with_data"))
	r.Equal(uint64(50), dataCount, "table_with_data should have 50 rows")

	// Test restore_remote with skip_empty_tables parameter (underscore version)
	r.NoError(env.dropDatabase("test_api_skip_empty", true))
	out, err = env.DockerExecOut("clickhouse-backup", "bash", "-ce", fmt.Sprintf("curl -sfL -XPOST 'http://localhost:7171/backup/delete/local/%s'", backupName))
	r.NoError(err, "%s\nunexpected POST /backup/delete/local error: %v", out, err)

	out, err = env.DockerExecOut("clickhouse-backup", "bash", "-ce", fmt.Sprintf("curl -sfL -XPOST 'http://localhost:7171/backup/restore_remote/%s?rm=1&drop=true&skip_empty_tables=true'", backupName))
	r.NoError(err, "%s\nunexpected POST /backup/restore_remote error: %v", out, err)
	r.Contains(out, "acknowledged")
	waitForAPIOperationStatus(r, env, parseAPIOperationID(r, out), "restore_remote", 60*time.Second)

	// Verify only non-empty table exists
	r.NoError(env.ch.SelectSingleRowNoCtx(&tableCount, "SELECT count() FROM system.tables WHERE database='test_api_skip_empty'"))
	r.Equal(uint64(1), tableCount, "Only table_with_data should be restored with restore_remote --skip-empty-tables")

	// Verify data in table_with_data
	r.NoError(env.ch.SelectSingleRowNoCtx(&dataCount, "SELECT count() FROM test_api_skip_empty.table_with_data"))
	r.Equal(uint64(50), dataCount, "table_with_data should have 50 rows with restore_remote")

	// Clean up
	out, err = env.DockerExecOut("clickhouse-backup", "bash", "-ce", fmt.Sprintf("curl -sfL -XPOST 'http://localhost:7171/backup/delete/local/%s'", backupName))
	r.NoError(err, "%s\nunexpected POST /backup/delete/local error: %v", out, err)
	out, err = env.DockerExecOut("clickhouse-backup", "bash", "-ce", fmt.Sprintf("curl -sfL -XPOST 'http://localhost:7171/backup/delete/remote/%s'", backupName))
	r.NoError(err, "%s\nunexpected POST /backup/delete/remote error: %v", out, err)
	r.NoError(env.dropDatabase("test_api_skip_empty", true))
}

func testAPIBackupList(t *testing.T, r *require.Assertions, env *TestEnvironment) {
	log.Debug().Msg("Check /backup/list")
	out, err := env.DockerExecOut("clickhouse-backup", "bash", "-ce", "curl -sfL 'http://localhost:7171/backup/list'")
	r.NoError(err, "%s\nunexpected GET /backup/list error: %v", out, err)
	localListFormat := "{\"name\":\"z_backup_%d\",\"created\":\"\\d{4}-\\d{2}-\\d{2} \\d{2}:\\d{2}:\\d{2}\",\"size\":\\d+,\"data_size\":\\d+,\"metadata_size\":\\d+,\"location\":\"local\",\"required\":\"\",\"desc\":\"regular\"}"
	remoteListFormat := "{\"name\":\"z_backup_%d\",\"created\":\"\\d{4}-\\d{2}-\\d{2} \\d{2}:\\d{2}:\\d{2}\",\"size\":\\d+,\"data_size\":\\d+,\"metadata_size\":\\d+,\"compressed_size\":\\d+,\"location\":\"remote\",\"required\":\"\",\"desc\":\"(tar|directory), regular\"}"
	for i := 1; i <= apiBackupNumber; i++ {
		r.True(assert.Regexp(t, regexp.MustCompile(fmt.Sprintf(localListFormat, i)), out))
		r.True(assert.Regexp(t, regexp.MustCompile(fmt.Sprintf(remoteListFormat, i)), out))
	}

	log.Debug().Msg("Check /backup/list/local")
	out, err = env.DockerExecOut("clickhouse-backup", "bash", "-ce", "curl -sfL 'http://localhost:7171/backup/list/local'")
	r.NoError(err, "%s\nunexpected GET /backup/list/local error: %v", out, err)
	for i := 1; i <= apiBackupNumber; i++ {
		r.True(assert.Regexp(t, regexp.MustCompile(fmt.Sprintf(localListFormat, i)), out))
		r.True(assert.NotRegexp(t, regexp.MustCompile(fmt.Sprintf(remoteListFormat, i)), out))
	}

	log.Debug().Msg("Check /backup/list/remote")
	out, err = env.DockerExecOut("clickhouse-backup", "bash", "-ce", "curl -sfL 'http://localhost:7171/backup/list/remote'")
	r.NoError(err, "%s\nunexpected GET /backup/list/remote error: %v", out, err)
	for i := 1; i <= apiBackupNumber; i++ {
		r.True(assert.NotRegexp(t, regexp.MustCompile(fmt.Sprintf(localListFormat, i)), out))
		r.True(assert.Regexp(t, regexp.MustCompile(fmt.Sprintf(remoteListFormat, i)), out))
	}
}

func testAPIBackupUpload(r *require.Assertions, env *TestEnvironment) {
	log.Debug().Msg("Check /backup/upload")
	out := strings.Builder{}
	for i := 1; i <= apiBackupNumber; i++ {
		uploadOut, err := env.DockerExecOut(
			"clickhouse-backup",
			"bash", "-ce",
			fmt.Sprintf("curl -sfL -XPOST \"http://localhost:7171/backup/upload/z_backup_%d\"", i),
		)
		out.WriteString(uploadOut)
		r.NoError(err, "%s\nunexpected POST /backup/upload error: %v", uploadOut, err)
		waitForAPIOperationStatus(r, env, parseAPIOperationID(r, uploadOut), "upload", 60*time.Second)
	}
	outText := out.String()
	r.NotContains(outText, "error")
	r.NotContains(outText, "another operation is currently running")
	r.NotContains(outText, "command is already running")

	outActions, err := env.DockerExecOut("clickhouse-backup", "curl", "-sfL", "http://localhost:7171/backup/actions?filter=upload")
	r.NoError(err, "%s\nunexpected GET /backup/actions?filter=upload error: %v", outActions, err)
	r.NotContains(outActions, "error")

	waitForAPIMetricsContains(r, env, 30*time.Second, "clickhouse_backup_last_upload_status 1")
}

func testAPIBackupTables(r *require.Assertions, env *TestEnvironment) {
	log.Debug().Msg("Check /backup/tables")
	out, err := env.DockerExecOut(
		"clickhouse-backup",
		"bash", "-xe", "-c", "curl -sfL \"http://localhost:7171/backup/tables\"",
	)
	r.NoError(err, "%s\nunexpected GET /backup/tables error: %v", out, err)
	r.Contains(out, "long_schema")
	r.NotContains(out, "Connection refused")
	r.NotContains(out, "another operation is currently running")
	r.NotContains(out, "\"status\":\"error\"")
	r.NotContains(out, "system")
	r.NotContains(out, "INFORMATION_SCHEMA")
	r.NotContains(out, "information_schema")

	log.Debug().Msg("Check /backup/tables/all")
	out, err = env.DockerExecOut(
		"clickhouse-backup",
		"bash", "-xe", "-c", "curl -sfL \"http://localhost:7171/backup/tables/all\"",
	)
	r.NoError(err, "%s\nunexpected GET /backup/tables/all error: %v", out, err)
	r.Contains(out, "long_schema")
	r.Contains(out, "system")
	r.NotContains(out, "Connection refused")
	r.NotContains(out, "another operation is currently running")
	r.NotContains(out, "\"status\":\"error\"")
	if compareVersion(os.Getenv("CLICKHOUSE_VERSION"), "22.3") >= 0 {
		r.Contains(out, "INFORMATION_SCHEMA")
		r.Contains(out, "information_schema")
	}

	// /backup/tables?list_parts=1 attaches every physical part (name, partition_id, size), read
	// live from `system.parts`; independent of and without `partitions`.
	log.Debug().Msg("Check /backup/tables?list_parts=1&table=long_schema.t0")
	out, err = env.DockerExecOut(
		"clickhouse-backup",
		"bash", "-xe", "-c", "curl -sfL \"http://localhost:7171/backup/tables?list_parts=1&table=long_schema.t0\"",
	)
	r.NoError(err, "%s\nunexpected GET /backup/tables?list_parts=1&table=long_schema.t0 error: %v", out, err)
	r.Contains(out, `"table":"t0"`)
	r.Contains(out, `"parts_list":[`)
	r.Contains(out, `"name":`)
	r.Contains(out, `"partition_id":`)
	r.NotContains(out, `"partitions":`)

	// /backup/tables?partitions=1 (alias list_partitions) attaches the distinct partitions
	// (partition_id, partition, parts, size); independent of and without `parts_list`.
	log.Debug().Msg("Check /backup/tables?partitions=1&table=long_schema.t0")
	out, err = env.DockerExecOut(
		"clickhouse-backup",
		"bash", "-xe", "-c", "curl -sfL \"http://localhost:7171/backup/tables?partitions=1&table=long_schema.t0\"",
	)
	r.NoError(err, "%s\nunexpected GET /backup/tables?partitions=1&table=long_schema.t0 error: %v", out, err)
	r.Contains(out, `"table":"t0"`)
	r.Contains(out, `"partitions":[`)
	r.Contains(out, `"partition_id":`)
	r.Contains(out, `"partition":`)
	r.NotContains(out, `"parts_list":`)

	// list_partitions alias behaves the same as partitions=1.
	out, err = env.DockerExecOut(
		"clickhouse-backup",
		"bash", "-xe", "-c", "curl -sfL \"http://localhost:7171/backup/tables?list_partitions=1&table=long_schema.t0\"",
	)
	r.NoError(err, "%s\nunexpected GET /backup/tables?list_partitions=1&table=long_schema.t0 error: %v", out, err)
	r.Contains(out, `"partitions":[`)
}

func testAPIBackupTablesRemote(r *require.Assertions, env *TestEnvironment) {

	log.Debug().Msg("Check /backup/tables?remote_backup=z_backup_1")
	out, err := env.DockerExecOut(
		"clickhouse-backup",
		"bash", "-xe", "-c", "curl -sfL \"http://localhost:7171/backup/tables?remote_backup=z_backup_1\"",
	)
	r.NoError(err, "%s\nunexpected GET /backup/tables?remote_backup=z_backup_1 error: %v", out, err)
	r.Contains(out, "long_schema")
	r.NotContains(out, "system")
	r.NotContains(out, "Connection refused")
	r.NotContains(out, "another operation is currently running")
	r.NotContains(out, "\"status\":\"error\"")
	r.NotContains(out, "INFORMATION_SCHEMA")
	r.NotContains(out, "information_schema")
	r.NotContains(out, "command is already running")
	// /backup/tables?remote_backup=... must include per-table size and parts (https://github.com/Altinity/clickhouse-backup/issues/1388).
	r.Contains(out, `"size":`)
	r.Contains(out, `"parts":`)
	r.Contains(out, `"total_bytes":`)
	r.Contains(out, `"disks":[`)

	// /backup/tables?remote_backup=...&list_parts=1 reads part names from backup metadata
	// (long_schema.t0 has no PARTITION BY, so its single partition_id is "all"); independent of
	// and without `partitions`.
	log.Debug().Msg("Check /backup/tables?remote_backup=z_backup_1&list_parts=1&table=long_schema.t0")
	out, err = env.DockerExecOut(
		"clickhouse-backup",
		"bash", "-xe", "-c", "curl -sfL \"http://localhost:7171/backup/tables?remote_backup=z_backup_1&list_parts=1&table=long_schema.t0\"",
	)
	r.NoError(err, "%s\nunexpected GET /backup/tables?remote_backup=z_backup_1&list_parts=1&table=long_schema.t0 error: %v", out, err)
	r.Contains(out, `"table":"t0"`)
	r.Contains(out, `"parts_list":[`)
	r.Contains(out, `"partition_id":"all"`)
	r.NotContains(out, `"partitions":`)

	// /backup/tables?remote_backup=...&partitions=1 aggregates partition_id from part names;
	// independent of and without `parts_list`.
	out, err = env.DockerExecOut(
		"clickhouse-backup",
		"bash", "-xe", "-c", "curl -sfL \"http://localhost:7171/backup/tables?remote_backup=z_backup_1&partitions=1&table=long_schema.t0\"",
	)
	r.NoError(err, "%s\nunexpected GET /backup/tables?remote_backup=z_backup_1&partitions=1&table=long_schema.t0 error: %v", out, err)
	r.Contains(out, `"partitions":[`)
	r.Contains(out, `"partition_id":"all"`)
	r.NotContains(out, `"parts_list":`)
}

// testAPIBackupTablesLocal exercises /backup/tables?local_backup=<name>
// (https://github.com/Altinity/clickhouse-backup/issues/1388) — listing tables
// from a local backup without a live ClickHouse query, with size and parts.
func testAPIBackupTablesLocal(r *require.Assertions, env *TestEnvironment) {
	log.Debug().Msg("Check /backup/tables?local_backup=z_backup_1")
	out, err := env.DockerExecOut(
		"clickhouse-backup",
		"bash", "-xe", "-c", "curl -sfL \"http://localhost:7171/backup/tables?local_backup=z_backup_1\"",
	)
	r.NoError(err, "%s\nunexpected GET /backup/tables?local_backup=z_backup_1 error: %v", out, err)
	r.Contains(out, "long_schema")
	r.NotContains(out, "Connection refused")
	r.NotContains(out, "another operation is currently running")
	r.NotContains(out, "\"status\":\"error\"")
	r.NotContains(out, "system")
	r.NotContains(out, "INFORMATION_SCHEMA")
	r.NotContains(out, "information_schema")
	r.Contains(out, `"size":`)
	r.Contains(out, `"parts":`)
	r.Contains(out, `"total_bytes":`)
	r.Contains(out, `"disks":[`)

	// Filtered by table pattern.
	out, err = env.DockerExecOut(
		"clickhouse-backup",
		"bash", "-xe", "-c", "curl -sfL \"http://localhost:7171/backup/tables?local_backup=z_backup_1&table=long_schema.t0\"",
	)
	r.NoError(err, "%s\nunexpected GET /backup/tables?local_backup=z_backup_1&table=long_schema.t0 error: %v", out, err)
	r.Contains(out, `"table":"t0"`)
	r.NotContains(out, `"table":"t1"`)

	// list_parts=1 (alias parts) reads part names from backup metadata (no PARTITION BY -> "all");
	// independent of and without `partitions`.
	log.Debug().Msg("Check /backup/tables?local_backup=z_backup_1&list_parts=1&table=long_schema.t0")
	out, err = env.DockerExecOut(
		"clickhouse-backup",
		"bash", "-xe", "-c", "curl -sfL \"http://localhost:7171/backup/tables?local_backup=z_backup_1&list_parts=1&table=long_schema.t0\"",
	)
	r.NoError(err, "%s\nunexpected GET /backup/tables?local_backup=z_backup_1&list_parts=1&table=long_schema.t0 error: %v", out, err)
	r.Contains(out, `"table":"t0"`)
	r.Contains(out, `"parts_list":[`)
	r.Contains(out, `"partition_id":"all"`)
	r.NotContains(out, `"partitions":`)

	// parts=1 alias behaves the same as list_parts=1.
	out, err = env.DockerExecOut(
		"clickhouse-backup",
		"bash", "-xe", "-c", "curl -sfL \"http://localhost:7171/backup/tables?local_backup=z_backup_1&parts=1&table=long_schema.t0\"",
	)
	r.NoError(err, "%s\nunexpected GET /backup/tables?local_backup=z_backup_1&parts=1&table=long_schema.t0 error: %v", out, err)
	r.Contains(out, `"parts_list":[`)

	// partitions=1 (alias list_partitions) aggregates partition_id from part names; independent
	// of and without `parts_list`.
	out, err = env.DockerExecOut(
		"clickhouse-backup",
		"bash", "-xe", "-c", "curl -sfL \"http://localhost:7171/backup/tables?local_backup=z_backup_1&partitions=1&table=long_schema.t0\"",
	)
	r.NoError(err, "%s\nunexpected GET /backup/tables?local_backup=z_backup_1&partitions=1&table=long_schema.t0 error: %v", out, err)
	r.Contains(out, `"partitions":[`)
	r.Contains(out, `"partition_id":"all"`)
	r.NotContains(out, `"parts_list":`)
}

// testAPIRebindReplicaPath verifies the rebind_replica_path_if_exists query parameter for the
// /backup/restore endpoint (https://github.com/Altinity/clickhouse-backup/issues/1428).
//
// It reproduces the opt-in "stale leftovers" scenario from the CLI-level TestRebindReplicaPathIfExists:
// an occupant ReplicatedMergeTree holds a shared ZK path, DETACH-ing it keeps the path alive but removes
// it from node-local system.replicas (simulating a remote HA sibling / stale state). Then:
//
//	flag off => restore JOINS the existing shared path (HA-safe default)
//	flag on  => restore REBINDS to clickhouse.default_replica_path
func testAPIRebindReplicaPath(t *testing.T, r *require.Assertions, env *TestEnvironment) {
	if compareVersion(os.Getenv("CLICKHOUSE_VERSION"), "20.8") < 0 {
		log.Info().Msgf("testAPIRebindReplicaPath skipped, requires ClickHouse >= 20.8 for synchronous `DROP TABLE ... NO DELAY`, current version %s", os.Getenv("CLICKHOUSE_VERSION"))
		return
	}
	log.Debug().Msg("Check /backup/restore with rebind_replica_path_if_exists parameter")

	// `DROP TABLE ... NO DELAY` (synchronous drop) is available from 20.8; the `SYNC` keyword only lands in 21.x.
	const dropSuffix = " NO DELAY"

	const sharedPath = "/clickhouse/tables/api_rebind_path"
	const backupName = "api_rebind_backup"

	env.queryWithNoError(t, r, fmt.Sprintf("CREATE TABLE default.api_rebind_occupant (id UInt64) ENGINE=ReplicatedMergeTree('%s','other-replica') ORDER BY id", sharedPath))
	env.queryWithNoError(t, r, fmt.Sprintf("CREATE TABLE default.api_test_rebind_path (id UInt64) ENGINE=ReplicatedMergeTree('%s','{replica}') ORDER BY id", sharedPath))
	env.queryWithNoError(t, r, "INSERT INTO default.api_test_rebind_path SELECT number FROM numbers(10)")

	expectedDefaultPath := "/clickhouse/tables/{cluster}/{shard}/{database}/{table}"
	if compareVersion(os.Getenv("CLICKHOUSE_VERSION"), "19.17") < 0 || compareVersion(os.Getenv("CLICKHOUSE_VERSION"), "20.7") > 0 {
		expectedDefaultPath = strings.NewReplacer("{database}", "default", "{table}", "api_test_rebind_path").Replace(expectedDefaultPath)
	}

	engineFull := func() string {
		out := ""
		r.NoError(env.ch.SelectSingleRowNoCtx(&out, "SELECT engine_full FROM system.tables WHERE database=? AND name=?", "default", "api_test_rebind_path"))
		return out
	}

	// Create a local backup of the table via API.
	out, err := env.DockerExecOut("clickhouse-backup", "bash", "-ce", fmt.Sprintf("curl -sfL -XPOST 'http://localhost:7171/backup/create?table=default.api_test_rebind_path&name=%s'", backupName))
	r.NoError(err, "%s\nunexpected POST /backup/create error: %v", out, err)
	r.Contains(out, "acknowledged")
	waitForAPIOperationStatus(r, env, parseAPIOperationID(r, out), "create", 60*time.Second)

	// DETACH the occupant: it leaves system.replicas but its ZK path/replica entry stays alive,
	// so no local table occupies sharedPath (the remote-sibling / stale-leftovers state).
	env.queryWithNoError(t, r, "DETACH TABLE default.api_rebind_occupant")

	restoreSchemaViaAPI := func(extraQuery string) {
		env.queryWithNoError(t, r, "DROP TABLE default.api_test_rebind_path"+dropSuffix)
		url := fmt.Sprintf("http://localhost:7171/backup/restore/%s?schema=1&table=default.api_test_rebind_path%s", backupName, extraQuery)
		restoreOut, restoreErr := env.DockerExecOut("clickhouse-backup", "bash", "-ce", fmt.Sprintf("curl -sfL -XPOST '%s'", url))
		r.NoError(restoreErr, "%s\nunexpected POST /backup/restore error: %v", restoreOut, restoreErr)
		r.Contains(restoreOut, "acknowledged")
		waitForAPIOperationStatus(r, env, parseAPIOperationID(r, restoreOut), "restore", 60*time.Second)
	}

	// Case B: flag off => join the existing shared path, no rebind (HA-safe default).
	restoreSchemaViaAPI("")
	r.Contains(engineFull(), sharedPath, "without rebind_replica_path_if_exists the table must join the existing shared ZK path")

	// Case C: flag on => rebind to clickhouse.default_replica_path.
	restoreSchemaViaAPI("&rebind_replica_path_if_exists=true")
	r.Contains(engineFull(), expectedDefaultPath, "with rebind_replica_path_if_exists=true the table must rebind to default_replica_path")
	r.NotContains(engineFull(), sharedPath, "with rebind_replica_path_if_exists=true the table must not keep the shared ZK path")

	// The API must record the overriding flag in system.backup_actions for the restore command.
	var rebindActions uint64
	r.NoError(env.ch.SelectSingleRowNoCtx(&rebindActions, "SELECT count() FROM system.backup_actions WHERE command LIKE '%--rebind-replica-path-if-exists%' AND status=?", status.SuccessStatus))
	r.Greater(rebindActions, uint64(0), "restore with rebind_replica_path_if_exists must be recorded in system.backup_actions")

	// cleanup: drop the restored table, re-attach the occupant so the synchronous drop can deregister its ZK entry,
	// then drop the occupant and the local backup.
	env.queryWithNoError(t, r, "DROP TABLE default.api_test_rebind_path"+dropSuffix)
	env.queryWithNoError(t, r, "ATTACH TABLE default.api_rebind_occupant")
	env.queryWithNoError(t, r, "DROP TABLE default.api_rebind_occupant"+dropSuffix)
	out, err = env.DockerExecOut("clickhouse-backup", "bash", "-ce", fmt.Sprintf("curl -sfL -XPOST 'http://localhost:7171/backup/delete/local/%s'", backupName))
	r.NoError(err, "%s\nunexpected POST /backup/delete/local error: %v", out, err)
}

// testAPIDropReplicaIfExists verifies the drop_replica_if_exists query parameter for the /backup/restore
// endpoint (https://github.com/Altinity/clickhouse-backup/issues/1162).
//
// The leftover state (our own replica entry alive in ZooKeeper, no local table using it) is simulated by an
// occupant table created with the same ZK path AND the same replica name and then DETACH-ed. Then:
//
//	flag off => restore REBINDS to clickhouse.default_replica_path
//	flag on  => restore drops the leftover replica entry and KEEPS the original ZK path
func testAPIDropReplicaIfExists(t *testing.T, r *require.Assertions, env *TestEnvironment) {
	if compareVersion(os.Getenv("CLICKHOUSE_VERSION"), "20.8") < 0 {
		log.Info().Msgf("testAPIDropReplicaIfExists skipped, requires ClickHouse >= 20.8 for synchronous `DROP TABLE ... NO DELAY`, current version %s", os.Getenv("CLICKHOUSE_VERSION"))
		return
	}
	log.Debug().Msg("Check /backup/restore with drop_replica_if_exists parameter")

	const dropSuffix = " NO DELAY"
	const zkPath = "/clickhouse/tables/api_drop_replica_path"
	const backupName = "api_drop_replica_backup"

	env.queryWithNoError(t, r, fmt.Sprintf("CREATE TABLE default.api_test_drop_path (id UInt64) ENGINE=ReplicatedMergeTree('%s','{replica}') ORDER BY id", zkPath))
	env.queryWithNoError(t, r, "INSERT INTO default.api_test_drop_path SELECT number FROM numbers(10)")

	expectedDefaultPath := strings.NewReplacer("{database}", "default", "{table}", "api_test_drop_path").Replace("/clickhouse/tables/{cluster}/{shard}/{database}/{table}")
	engineFull := func() string {
		out := ""
		r.NoError(env.ch.SelectSingleRowNoCtx(&out, "SELECT engine_full FROM system.tables WHERE database=? AND name=?", "default", "api_test_drop_path"))
		return out
	}

	out, err := env.DockerExecOut("clickhouse-backup", "bash", "-ce", fmt.Sprintf("curl -sfL -XPOST 'http://localhost:7171/backup/create?table=default.api_test_drop_path&name=%s'", backupName))
	r.NoError(err, "%s\nunexpected POST /backup/create error: %v", out, err)
	r.Contains(out, "acknowledged")
	waitForAPIOperationStatus(r, env, parseAPIOperationID(r, out), "create", 60*time.Second)

	// the occupant takes over the same ZK path AND replica name, DETACH-ing it keeps that replica entry in
	// ZooKeeper while no local table uses it anymore - exactly the leftover state drop_replica_if_exists covers
	env.queryWithNoError(t, r, "DROP TABLE default.api_test_drop_path"+dropSuffix)
	env.queryWithNoError(t, r, fmt.Sprintf("CREATE TABLE default.api_drop_occupant (id UInt64) ENGINE=ReplicatedMergeTree('%s','{replica}') ORDER BY id", zkPath))
	env.queryWithNoError(t, r, "DETACH TABLE default.api_drop_occupant")

	restoreSchemaViaAPI := func(extraQuery string) {
		url := fmt.Sprintf("http://localhost:7171/backup/restore/%s?schema=1&table=default.api_test_drop_path%s", backupName, extraQuery)
		restoreOut, restoreErr := env.DockerExecOut("clickhouse-backup", "bash", "-ce", fmt.Sprintf("curl -sfL -XPOST '%s'", url))
		r.NoError(restoreErr, "%s\nunexpected POST /backup/restore error: %v", restoreOut, restoreErr)
		r.Contains(restoreOut, "acknowledged")
		waitForAPIOperationStatus(r, env, parseAPIOperationID(r, restoreOut), "restore", 60*time.Second)
	}

	// flag off => rebind to clickhouse.default_replica_path
	restoreSchemaViaAPI("")
	r.Contains(engineFull(), expectedDefaultPath, "without drop_replica_if_exists the table must rebind to default_replica_path")

	// flag on => drop the leftover replica entry and keep the original ZK path
	env.queryWithNoError(t, r, "DROP TABLE default.api_test_drop_path"+dropSuffix)
	restoreSchemaViaAPI("&drop_replica_if_exists=true")
	r.Contains(engineFull(), zkPath, "with drop_replica_if_exists=true the table must keep the original ZK path")
	r.NotContains(engineFull(), expectedDefaultPath, "with drop_replica_if_exists=true the table must not rebind to default_replica_path")

	var dropReplicaActions uint64
	r.NoError(env.ch.SelectSingleRowNoCtx(&dropReplicaActions, "SELECT count() FROM system.backup_actions WHERE command LIKE '%--drop-replica-if-exists%' AND status=?", status.SuccessStatus))
	r.Greater(dropReplicaActions, uint64(0), "restore with drop_replica_if_exists must be recorded in system.backup_actions")

	// cleanup: drop the restored table first, so the occupant can re-create its own ZooKeeper state on ATTACH
	env.queryWithNoError(t, r, "DROP TABLE default.api_test_drop_path"+dropSuffix)
	env.queryWithNoError(t, r, "ATTACH TABLE default.api_drop_occupant")
	env.queryWithNoError(t, r, "DROP TABLE default.api_drop_occupant"+dropSuffix)
	out, err = env.DockerExecOut("clickhouse-backup", "bash", "-ce", fmt.Sprintf("curl -sfL -XPOST 'http://localhost:7171/backup/delete/local/%s'", backupName))
	r.NoError(err, "%s\nunexpected POST /backup/delete/local error: %v", out, err)
}

func testAPIBackupVersion(r *require.Assertions, env *TestEnvironment) {
	log.Debug().Msg("Check /backup/version")
	cliVersion, err := env.DockerExecOut("clickhouse-backup", "bash", "-ce", "clickhouse-backup --version 2>/dev/null --version | grep 'Version' | cut -d ':' -f 2 | xargs")
	r.NoError(err)
	apiVersion, err := env.DockerExecOut("clickhouse-backup", "bash", "-ce", "curl -sL http://localhost:7171/backup/version | jq -r .version")
	r.NoError(err)
	if cliVersion != apiVersion {
		debugLog, debugErr := env.DockerExecOut("clickhouse-backup", "cat", "/tmp/clickhouse-backup-server.log")
		r.NoError(debugErr)
		log.Error().Msg(debugLog)
	}
	r.Equal(cliVersion, apiVersion)
	tablesVersion, err := env.DockerExecOut("clickhouse", "bash", "-ce", "clickhouse client -q 'SELECT * FROM system.backup_version FORMAT TSVRaw'")
	r.NoError(err)
	if cliVersion != tablesVersion {
		debugLog, debugErr := env.DockerExecOut("clickhouse-backup", "cat", "/tmp/clickhouse-backup-server.log")
		r.NoError(debugErr)
		log.Error().Msg(debugLog)
	}
	r.Equal(cliVersion, tablesVersion)
}

func testAPIBackupCreate(r *require.Assertions, env *TestEnvironment) {
	log.Debug().Msg("Check /backup/create")
	time.Sleep(3 * time.Second)
	out := strings.Builder{}
	for i := 1; i <= apiBackupNumber; i++ {
		createOut, err := env.DockerExecOut(
			"clickhouse-backup",
			"bash", "-ce",
			fmt.Sprintf("curl -sfL -XPOST \"http://localhost:7171/backup/create?table=long_schema.*&name=z_backup_%d\"", i),
		)
		out.WriteString(createOut)
		serverLog := ""
		if err != nil {
			serverLog, _ = env.DockerExecOut("clickhouse-backup", "bash", "-ce", "tail -n 200 /tmp/clickhouse-backup-server.log 2>&1 || true")
		}
		r.NoError(err, "%s\nunexpected POST /backup/create?table=long_schema.*&name=z_backup_%d error: %v\n/tmp/clickhouse-backup-server.log tail:\n%s", createOut, i, err, serverLog)

		waitForAPIOperationStatus(r, env, parseAPIOperationID(r, createOut), "create", 60*time.Second)
	}
	outText := out.String()
	r.NotContains(outText, "Connection refused")
	r.NotContains(outText, "another operation is currently running")
	r.NotContains(outText, "\"status\":\"error\"")
	waitForAPIMetricsContains(r, env, 30*time.Second, "clickhouse_backup_last_create_status 1")
}

func parseAPIOperationID(r *require.Assertions, out string) string {
	var resp struct {
		OperationId string `json:"operation_id"`
	}
	r.NoError(json.Unmarshal([]byte(out), &resp))
	_, err := uuid.Parse(strings.TrimSpace(resp.OperationId))
	r.NoError(err, "operation_id is not a valid UUID: %s", resp.OperationId)
	return resp.OperationId
}

// waitForAPIServerReady polls the API until it answers. A fixed sleep after
// `clickhouse-backup server` start flaked in CI: the first real request failed with
// a bare `curl` exit status 7 (connection refused) and no hint why the server was
// not listening. On timeout the assertion carries the server log tail instead.
func waitForAPIServerReady(r *require.Assertions, env *TestEnvironment, timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	for {
		out, err := env.DockerExecOut("clickhouse-backup", "bash", "-ce", "curl -sfL 'http://localhost:7171/backup/version'")
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			r.NoError(err, "clickhouse-backup server is not ready after %s: %s\n%s", timeout, out, apiServerLogTail(env))
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// apiServerLogTail returns the tail of the background API server log for failure messages.
func apiServerLogTail(env *TestEnvironment) string {
	logOut, _ := env.DockerExecOut("clickhouse-backup", "bash", "-ce", "tail -n 200 /tmp/clickhouse-backup-server.log 2>&1 || true")
	return "/tmp/clickhouse-backup-server.log tail:\n" + logOut
}

// apiServerLogTailOnError is apiServerLogTail for assertion arguments: it only
// spends a docker exec when the assertion is actually going to fail.
func apiServerLogTailOnError(env *TestEnvironment, err error) string {
	if err == nil {
		return ""
	}
	return apiServerLogTail(env)
}

func waitForAPIOperationStatus(r *require.Assertions, env *TestEnvironment, operationId, operation string, timeout time.Duration) {
	startTime := time.Now()
	for {
		if time.Since(startTime) > timeout {
			r.FailNowf("timeout waiting for API operation", "operation=%s operation_id=%s", operation, operationId)
		}
		statusOut, err := env.DockerExecOut("clickhouse-backup", "curl", "-sL", "http://localhost:7171/backup/status?operationid="+operationId)
		r.NoError(err)

		var action status.ActionRowStatus
		r.NoError(json.Unmarshal([]byte(strings.TrimSpace(statusOut)), &action))
		if action.Status != status.InProgressStatus {
			r.Equal(status.SuccessStatus, action.Status, "command '%s' failed with error: %s", action.Command, action.Error)
			return
		}
		time.Sleep(1 * time.Second)
	}
}

func waitForAPIMetricsContains(r *require.Assertions, env *TestEnvironment, timeout time.Duration, expected ...string) {
	deadline := time.Now().Add(timeout)
	var out string
	var err error
	for time.Now().Before(deadline) {
		out, err = env.DockerExecOut("clickhouse-backup", "curl", "-sL", "http://localhost:7171/metrics")
		if err == nil {
			allFound := true
			for _, item := range expected {
				if !strings.Contains(out, item) {
					allFound = false
					break
				}
			}
			if allFound {
				return
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
	r.NoError(err, "%s\nunexpected GET /metrics error: %v", out, err)
	for _, item := range expected {
		r.Contains(out, item)
	}
}

// waitForAPIActionStatus polls system.backup_actions (an ENGINE=URL table backed
// by GET /backup/actions) for the given async command until it leaves the
// in-progress state, then asserts it reached expectedStatus.
func waitForAPIActionStatus(r *require.Assertions, env *TestEnvironment, command, expectedStatus string, timeout time.Duration) {
	startTime := time.Now()
	for {
		if time.Since(startTime) > timeout {
			r.FailNowf("timeout waiting for /backup/actions command", "command=%s expected=%s", command, expectedStatus)
		}
		rows := make([]struct {
			Status string `ch:"status"`
		}, 0)
		r.NoError(env.ch.StructSelect(&rows, "SELECT status FROM system.backup_actions WHERE command=? ORDER BY start DESC LIMIT 1", command))
		if len(rows) > 0 && rows[0].Status != status.InProgressStatus {
			r.Equalf(expectedStatus, rows[0].Status, "/backup/actions command %q finished with status %q", command, rows[0].Status)
			return
		}
		time.Sleep(1 * time.Second)
	}
}

func fillDatabaseForAPIServer(t *testing.T, maxTables int, minFields int, randFields int, ch *TestEnvironment, r *require.Assertions, fieldTypes []string) {
	log.Debug().Msgf("Create %d `long_schema`.`t%%d` tables with with %d..%d fields...", maxTables, minFields, minFields+randFields)
	ch.queryWithNoError(t, r, "CREATE DATABASE IF NOT EXISTS long_schema")
	for i := 0; i < maxTables; i++ {
		sql := fmt.Sprintf("CREATE TABLE long_schema.t%d (id UInt64", i)
		fieldsCount := minFields + rand.Intn(randFields)
		for j := 0; j < fieldsCount; j++ {
			fieldType := fieldTypes[rand.Intn(len(fieldTypes))]
			sql += fmt.Sprintf(", f%d %s", j, fieldType)
		}
		sql += ") ENGINE=MergeTree() ORDER BY id"
		ch.queryWithNoError(t, r, sql)
		sql = fmt.Sprintf("INSERT INTO long_schema.t%d(id) SELECT number FROM numbers(100)", i)
		ch.queryWithNoError(t, r, sql)
	}
	log.Debug().Msg("...DONE")
}

func testAPIBackupCreateRemote(r *require.Assertions, env *TestEnvironment) {
	log.Debug().Msg("Check /backup/create_remote")
	backupName := "z_backup_remote_api"
	out, err := env.DockerExecOut(
		"clickhouse-backup",
		"bash", "-ec",
		fmt.Sprintf("curl -sfL -XPOST \"http://localhost:7171/backup/create_remote?table=long_schema.*&name=%s\"", backupName),
	)
	r.NoError(err, "%s\nunexpected POST /backup/create_remote error: %v", out, err)
	r.NotContains(out, "Connection refused")
	r.NotContains(out, "another operation is currently running")
	r.NotContains(out, "\"status\":\"error\"")

	waitForAPIOperationStatus(r, env, parseAPIOperationID(r, out), "create_remote", 60*time.Second)

	waitForAPIMetricsContains(r, env, 30*time.Second, "clickhouse_backup_last_create_remote_status 1")
}

func testAPIBackupRestoreRemote(r *require.Assertions, env *TestEnvironment) {
	log.Debug().Msg("Check /backup/restore_remote/{name}")
	backupName := "z_backup_remote_api"
	out, err := env.DockerExecOut(
		"clickhouse-backup",
		"bash", "-ce",
		fmt.Sprintf("curl -sfL -XPOST \"http://localhost:7171/backup/restore_remote/%s?hardlink_exists_files=true&drop=true&rm=true\"", backupName),
	)
	r.NoError(err, "%s\nunexpected POST /backup/restore_remote error: %v", out, err)
	r.NotContains(out, "error")
	r.NotContains(out, "another operation is currently running")

	waitForAPIOperationStatus(r, env, parseAPIOperationID(r, out), "restore_remote", 60*time.Second)

	out, err = env.DockerExecOut("clickhouse-backup", "curl", "-sfL", "http://localhost:7171/backup/actions?filter=restore_remote")
	r.NoError(err, "%s\nunexpected GET /backup/actions?filter=restore_remote error: %v", out, err)
	r.NotContains(out, "error")
	r.Contains(out, "success")
	r.Contains(out, backupName)

	waitForAPIMetricsContains(r, env, 30*time.Second, "clickhouse_backup_last_restore_remote_status 1")

	// cleanup
	_, err = env.DockerExecOut(
		"clickhouse-backup", "bash", "-xe", "-c",
		"curl -sfL -XPOST \"http://localhost:7171/backup/delete/remote/z_backup_remote_api\"",
	)
	r.NoError(err)
	_, err = env.DockerExecOut(
		"clickhouse-backup", "bash", "-xe", "-c",
		"curl -sfL -XPOST \"http://localhost:7171/backup/delete/local/z_backup_remote_api\"",
	)
	r.NoError(err)
}
