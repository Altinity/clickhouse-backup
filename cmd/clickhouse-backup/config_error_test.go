package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Altinity/clickhouse-backup/v2/pkg/config"
)

// the API server re-enters these commands in its own process, wrong --env of the command
// shall fail only the command, not exit, https://github.com/Altinity/clickhouse-backup/issues/1763
func TestInvalidEnvFailsOnlyTheCommand(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yml")
	require.NoError(t, os.WriteFile(configPath, []byte("general:\n  remote_storage: none\n"), 0600))
	for _, command := range [][]string{
		{"tables"},
		{"create"},
		{"create_remote"},
		{"upload"},
		{"download"},
		{"list"},
		{"restore"},
		{"restore_remote"},
		{"restore_cloud", "prefix"},
		{"rebase", "backup"},
		{"rebalance", "backup"},
		{"delete", "local", "backup"},
		{"clean"},
	} {
		args := append([]string{"clickhouse-backup", "-c", configPath, "--command-id", "1"}, command...)
		err := newRootCommand().Run(context.Background(), append(args, "--env=S3_CONCURRENCY=abc"))
		require.ErrorIs(t, err, config.ErrInvalidEnvOverride, command[0])
	}
}
