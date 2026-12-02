//go:build integration

package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestS3AuthorizationTokenFile - s3.authorization_token_file against s3bearerproxy, which accepts only the current
// bearer token, re-signs requests with SigV4 for MinIO and rotates the token file during multipart uploads,
// see https://github.com/Altinity/clickhouse-backup/issues/1705
func TestS3AuthorizationTokenFile(t *testing.T) {
	env, r := NewTestEnvironment(t)
	defer env.Cleanup(t, r)
	env.connectWithWait(t, r, 500*time.Millisecond, 1*time.Second, 1*time.Minute)

	// the proxy runs inside the clickhouse-backup container, build it for the container arch
	machine, err := env.DockerExecOut("clickhouse-backup", "uname", "-m")
	r.NoError(err, machine)
	goArch := map[string]string{"x86_64": "amd64", "aarch64": "arm64", "arm64": "arm64"}[strings.TrimSpace(machine)]
	r.NotEmpty(goArch, "unsupported clickhouse-backup container arch %q", machine)
	proxyBin := filepath.Join(t.TempDir(), "s3bearerproxy")
	build := exec.Command("go", "build", "-tags=integration", "-o", proxyBin, "./s3bearerproxy")
	build.Env = append(os.Environ(), "CGO_ENABLED=0", "GOOS=linux", "GOARCH="+goArch)
	out, err := build.CombinedOutput()
	r.NoError(err, "build s3bearerproxy: %s", out)
	r.NoError(env.DockerCP(proxyBin, "clickhouse-backup:/usr/bin/s3bearerproxy"))
	env.DockerExecNoError(r, "clickhouse-backup", "bash", "-c", "rm -f /tmp/s3_token /tmp/s3bearerproxy.json")
	env.DockerExecBackgroundNoError(r, "clickhouse-backup", "bash", "-c", "s3bearerproxy -listen :9443 -upstream https://minio:9000 -token-file /tmp/s3_token -stats-file /tmp/s3bearerproxy.json -rotate-after 3 > /tmp/s3bearerproxy.log 2>&1")
	defer func() {
		env.DockerExecNoError(r, "clickhouse-backup", "bash", "-c", "pkill -f '[s]3bearerproxy' || true")
		r.NoError(env.DockerCP("configs/config-s3.yml", "clickhouse-backup:/etc/clickhouse-backup/config.yml"))
	}()
	env.DockerExecNoError(r, "clickhouse-backup", "bash", "-c", "for i in $(seq 1 30); do test -s /tmp/s3bearerproxy.json && exit 0; sleep 1; done; cat /tmp/s3bearerproxy.log; exit 1")
	r.NoError(env.DockerCP("configs/config-s3-bearer.yml", "clickhouse-backup:/etc/clickhouse-backup/config.yml"))

	// about 50MB of incompressible data in one part, so its tar archive is uploaded as ~10 parts of 5MiB
	env.queryWithNoError(t, r, "CREATE DATABASE IF NOT EXISTS test_s3_bearer")
	env.queryWithNoError(t, r, "CREATE TABLE test_s3_bearer.data (id UInt64, s String) ENGINE=MergeTree() ORDER BY id")
	env.queryWithNoError(t, r, "INSERT INTO test_s3_bearer.data SELECT number, randomPrintableASCII(100) FROM numbers(500000)")
	env.queryWithNoError(t, r, "OPTIMIZE TABLE test_s3_bearer.data FINAL")

	backupName := "s3_bearer_backup"
	env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "create_remote", "--tables=test_s3_bearer.data", backupName)
	env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "delete", "local", backupName)
	listOut, err := env.DockerExecOut("clickhouse-backup", "clickhouse-backup", "list", "remote")
	r.NoError(err, listOut)
	r.Contains(listOut, backupName)
	env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "restore_remote", "--rm", "--tables=test_s3_bearer.data", backupName)
	env.checkCount(r, 1, 500000, "SELECT count() FROM test_s3_bearer.data")
	env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "delete", "local", backupName)
	env.DockerExecNoError(r, "clickhouse-backup", "clickhouse-backup", "delete", "remote", backupName)

	statsOut, err := env.DockerExecOut("clickhouse-backup", "cat", "/tmp/s3bearerproxy.json")
	r.NoError(err, statsOut)
	var stats struct {
		Requests    int            `json:"requests"`
		SigV4       int            `json:"sigv4"`
		Rotations   int            `json:"rotations"`
		UploadParts map[string]int `json:"upload_parts"`
	}
	r.NoError(json.Unmarshal([]byte(statsOut), &stats), statsOut)
	t.Logf("s3bearerproxy stats: %s", statsOut)
	r.Zero(stats.SigV4, "SigV4 requests reached the bearer proxy")
	r.GreaterOrEqual(stats.Rotations, 2, "the token wasn't rotated during multipart upload")
	r.Greater(stats.UploadParts["token-1"], 0)
	r.Greater(stats.UploadParts["token-2"], 0)

	env.queryWithNoError(t, r, "DROP DATABASE IF EXISTS test_s3_bearer SYNC")
}
