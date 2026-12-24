package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// the API server re-enters these commands in its own process, a config which can't be loaded
// shall fail only the command, not exit, https://github.com/Altinity/clickhouse-backup/issues/1763
func TestBrokenConfigFailsOnlyTheCommand(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yml")
	require.NoError(t, os.WriteFile(configPath, []byte("general: ["), 0600))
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
		err := newRootCommand().Run(context.Background(), args)
		require.ErrorContains(t, err, "can't parse config file", command[0])
	}
}
