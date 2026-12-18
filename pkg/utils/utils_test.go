package utils

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// the single-pass regexp can glue "." and "." into ".." after removing a separator or whitespace,
// "." and ".." never are a backup name, they point to the backup root or its parent
func TestCleanBackupName(t *testing.T) {
	for name, expected := range map[string]string{
		"backup_1":      "backup_1",
		"a b/c\\d..e":   "abcde",
		"../../etc":     "etc",
		".":             "",
		"..":            "",
		"./.":           "",
		". .":           "",
		".\\.":          "",
		".\t.":          "",
		"2024-01-01.v1": "2024-01-01.v1",
	} {
		require.Equal(t, expected, CleanBackupName(name), name)
	}
}
