//go:build integration

package main

import (
	"fmt"
	"os"
	"testing"
	"time"
)

// TestApplyPatchesBeforeFreeze checks that apply_patches_before_freeze materializes the patch parts of lightweight
// updates, FREEZE and embedded BACKUP skip them, so without APPLY PATCHES restore brings back the deleted rows and
// the old values, https://github.com/Altinity/clickhouse-backup/issues/1734
func TestApplyPatchesBeforeFreeze(t *testing.T) {
	if compareVersion(os.Getenv("CLICKHOUSE_VERSION"), "25.7") < 0 {
		t.Skipf("Test skipped, lightweight updates with patch parts are not available for %s version", os.Getenv("CLICKHOUSE_VERSION"))
	}
	env, r := NewTestEnvironment(t)
	defer env.Cleanup(t, r)
	env.connectWithWait(t, r, 0*time.Second, 1*time.Second, 1*time.Minute)

	const dbName = "test_apply_patches_1734"
	const applyPatchesEnv = "CLICKHOUSE_APPLY_PATCHES_BEFORE_FREEZE=true"
	partNames := func(partitionIds string) string {
		var names string
		r.NoError(env.ch.SelectSingleRowNoCtx(&names, fmt.Sprintf("SELECT arrayStringConcat(arraySort(groupArray(name)), ',') FROM system.parts WHERE database='%s' AND `table`='t_part' AND active AND partition_id IN (%s)", dbName, partitionIds)))
		r.NotEmpty(names)
		return names
	}
	checkData := func() {
		for _, table := range []string{"t_part", "t_all"} {
			var result []struct {
				Count  uint64 `ch:"cnt"`
				Zeroes uint64 `ch:"zeroes"`
			}
			r.NoError(env.ch.Select(&result, fmt.Sprintf("SELECT count() AS cnt, countIf(v = 0) AS zeroes FROM `%s`.`%s`", dbName, table)))
			r.Len(result, 1)
			r.Equal(uint64(990), result[0].Count, "%s: rows deleted by lightweight DELETE are back", table)
			r.Equal(uint64(10), result[0].Zeroes, "%s: rows changed by lightweight UPDATE have old values", table)
		}
	}

	for _, tc := range []struct {
		name, config, createCmd, restoreCmd string
	}{
		{"freeze", "/etc/clickhouse-backup/config-s3.yml", "create", "restore"},
		{"embedded", "/etc/clickhouse-backup/config-s3-embedded.yml", "create_remote", "restore_remote"},
	} {
		t.Logf("scenario %s", tc.name)
		backupName := "test_apply_patches_" + tc.name
		r.NoError(env.dropDatabase(dbName, true))
		env.queryWithNoError(t, r, "CREATE DATABASE "+dbName)
		env.queryWithNoError(t, r, "CREATE TABLE "+dbName+".t_part (k UInt64, v UInt64) ENGINE=ReplicatedMergeTree('/clickhouse/tables/{shard}/{database}/{table}','{replica}') ORDER BY k PARTITION BY k % 4 SETTINGS enable_block_number_column=1, enable_block_offset_column=1")
		env.queryWithNoError(t, r, "CREATE TABLE "+dbName+".t_all (k UInt64, v UInt64) ENGINE=MergeTree ORDER BY k SETTINGS enable_block_number_column=1, enable_block_offset_column=1")
		env.queryWithNoError(t, r, "INSERT INTO "+dbName+".t_part SELECT number, number FROM numbers(1000)")
		env.queryWithNoError(t, r, "INSERT INTO "+dbName+".t_all SELECT number, number FROM numbers(1000)")
		// patches only in partitions '0' and '1' of t_part, partitions '2' and '3' must not be mutated
		env.DockerExecNoError(r, "clickhouse", "clickhouse-client", "--allow_experimental_lightweight_update=1", "--lightweight_delete_mode=lightweight_update", "-mn", "-q", fmt.Sprintf(`
DELETE FROM %[1]s.t_part WHERE k %% 4 = 0 AND k < 40;
UPDATE %[1]s.t_part SET v = 0 WHERE k %% 4 = 1 AND k < 40;
DELETE FROM %[1]s.t_all WHERE k < 10;
UPDATE %[1]s.t_all SET v = 0 WHERE k BETWEEN 10 AND 19;
`, dbName))
		var patchParts uint64
		r.NoError(env.ch.SelectSingleRowNoCtx(&patchParts, fmt.Sprintf("SELECT count() FROM system.parts WHERE database='%s' AND active AND startsWith(partition_id, 'patch-') SETTINGS empty_result_for_aggregation_by_empty_set=0", dbName)))
		r.Greater(patchParts, uint64(0))
		checkData()
		untouched := partNames("'2','3'")

		if tc.name == "freeze" {
			// --partitions limits APPLY PATCHES to the selected partitions
			outOfPartitions, inPartitions := partNames("'0'"), partNames("'1'")
			env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "-c", tc.config, "--env", applyPatchesEnv, "create", "--tables="+dbName+".t_part", "--partitions="+dbName+".t_part:1", backupName+"_partitions")
			r.Equal(outOfPartitions, partNames("'0'"), "partition '0' is out of --partitions and must not be mutated")
			r.NotEqual(inPartitions, partNames("'1'"), "patches of partition '1' from --partitions must be applied")
			env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "-c", tc.config, "delete", "local", backupName+"_partitions")
		}

		env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "-c", tc.config, "--env", applyPatchesEnv, tc.createCmd, "--tables="+dbName+".*", backupName)
		r.Equal(untouched, partNames("'2','3'"), "partitions without patch parts must not be mutated")
		r.NoError(env.dropDatabase(dbName, false))
		if tc.name == "embedded" {
			env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "-c", tc.config, "delete", "local", backupName)
		}
		env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "-c", tc.config, tc.restoreCmd, "--tables="+dbName+".*", backupName)
		checkData()

		backupTypes := []string{"local"}
		if tc.name == "embedded" {
			backupTypes = []string{"remote", "local"}
		}
		fullCleanup(t, r, env, []string{backupName}, backupTypes, []string{dbName}, false, true, true, tc.config[len("/etc/clickhouse-backup/"):])
	}
}
