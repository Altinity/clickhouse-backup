package metadata

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// table metadata is read from remote storage, so every name which becomes a filesystem path element during
// download and restore must not escape the backup and table data directories, https://github.com/Altinity/clickhouse-backup/issues/1732
func TestTableMetadataUnmarshalRejectsPathTraversal(t *testing.T) {
	valid := `{"database":"db","table":"t","uuid":"6a711078-2102-4213-b8a1-434b988a1114",
		"parts":{"default":[{"name":"all_1_1_0"},{"name":"all_2_2_0","rebalanced_disk":"s3_cold"}]},
		"broken_parts":{"default":[{"name":"all_3_3_0"}]},
		"files":{"default":["default_all_1_1_0.tar"]},
		"rebalanced_files":{"default_all_2_2_0.tar":"s3_cold"}}`
	var tm TableMetadata
	require.NoError(t, json.Unmarshal([]byte(valid), &tm))
	assert.Equal(t, "all_1_1_0", tm.Parts["default"][0].Name)
	assert.Equal(t, "s3_cold", tm.Parts["default"][1].RebalancedDisk)

	require.NoError(t, json.Unmarshal([]byte(`{"database":"db","table":"t","parts":{}}`), &tm), "uuid is absent for Ordinary databases")
	require.NoError(t, json.Unmarshal([]byte(`{"parts":{"default":[{"name":"/all_1_1_0/"}]}}`), &tm), "embedded backups keep remote directory listing names")

	invalid := map[string]string{
		"part name with parent dir":    `{"parts":{"default":[{"name":"../../../../usr/bin_x/../bin"}]}}`,
		"part name with slash":         `{"parts":{"default":[{"name":"all_1_1_0/x"}]}}`,
		"part name is dot-dot":         `{"parts":{"default":[{"name":".."}]}}`,
		"part name is slashed dot-dot": `{"parts":{"default":[{"name":"/../"}]}}`,
		"part name is slash":           `{"parts":{"default":[{"name":"/"}]}}`,
		"part name is empty":           `{"parts":{"default":[{"name":""}]}}`,
		"part name with backslash":     `{"parts":{"default":[{"name":"..\\x"}]}}`,
		"part disk with slash":         `{"parts":{"../default":[{"name":"all_1_1_0"}]}}`,
		"rebalanced disk with slash":   `{"parts":{"default":[{"name":"all_1_1_0","rebalanced_disk":"../x"}]}}`,
		"broken part name":             `{"broken_parts":{"default":[{"name":"../x"}]}}`,
		"files disk with slash":        `{"files":{"../default":["default_all_1_1_0.tar"]}}`,
		"files archive with slash":     `{"files":{"default":["../../default_all_1_1_0.tar"]}}`,
		"rebalanced file with slash":   `{"rebalanced_files":{"../default_all_1_1_0.tar":"default"}}`,
		"rebalanced file target disk":  `{"rebalanced_files":{"default_all_1_1_0.tar":"../default"}}`,
		"uuid with parent dir":         `{"uuid":"./../user_scripts"}`,
		"uuid not a uuid":              `{"uuid":"not-a-uuid"}`,
		"uuid in braces":               `{"uuid":"{6a711078-2102-4213-b8a1-434b988a1114}"}`,
	}
	for name, body := range invalid {
		t.Run(name, func(t *testing.T) {
			var tm TableMetadata
			assert.Error(t, json.Unmarshal([]byte(body), &tm))
		})
	}
}
