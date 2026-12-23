package filesystemhelper

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Altinity/clickhouse-backup/v2/pkg/clickhouse"
	"github.com/Altinity/clickhouse-backup/v2/pkg/common"
	"github.com/Altinity/clickhouse-backup/v2/pkg/metadata"

	"github.com/pkg/errors"
)

func TestIsSkipProjections(t *testing.T) {
	tests := []struct {
		name            string
		skipProjections []string
		relativePath    string
		expectedResult  bool
	}{
		{
			name:            "Not match with nil",
			skipProjections: nil,
			relativePath:    "db/table/part/projection.proj/file",
			expectedResult:  false,
		},
		{
			name:            "Not match with empty pattern",
			skipProjections: []string{},
			relativePath:    "db/table/part/projection.proj/file",
			expectedResult:  false,
		},
		{
			name:            "Match with wildcard pattern",
			skipProjections: []string{"*"},
			relativePath:    "db/table/part/projection.proj/file",
			expectedResult:  true,
		},
		{
			name:            "Match with specific db and table",
			skipProjections: []string{"db.table:projection"},
			relativePath:    "db/table/part/projection.proj/file",
			expectedResult:  true,
		},
		{
			name:            "No match with specific db and table",
			skipProjections: []string{"db.table:projection"},
			relativePath:    "db/table/part/other.proj/file",
			expectedResult:  false,
		},
		{
			name:            "Match with specific table and wildcard projection",
			skipProjections: []string{"table:*"},
			relativePath:    "db/table/part/projection.proj/file",
			expectedResult:  true,
		},
		{
			name:            "No match with specific table and wildcard projection",
			skipProjections: []string{"table:*"},
			relativePath:    "db/othertable/part/projection.proj/file",
			expectedResult:  false,
		},
		{
			name:            "Match with multiple patterns",
			skipProjections: []string{"db.table:projection", "otherdb.othertable:otherprojection"},
			relativePath:    "otherdb/othertable/part/otherprojection.proj/file",
			expectedResult:  true,
		},
		{
			name:            "No match with multiple patterns",
			skipProjections: []string{"db.table:projection", "otherdb.othertable:otherprojection"},
			relativePath:    "db/table/part/otherprojection.proj/file",
			expectedResult:  false,
		},
		{
			name:            "Match with multiple wildcard patterns",
			skipProjections: []string{"db.table:*", "db2.*:othe?projection,other*.*table:*projection"},
			relativePath:    "otherdb/othertable/part/otherprojection.proj/file",
			expectedResult:  true,
		},
		{
			name:            "No match with multiple wildcard patterns",
			skipProjections: []string{"db*.table:?projection", "otherd?.othertab*:otherprojection"},
			relativePath:    "db/table/part/otherprojection.proj/file",
			expectedResult:  false,
		},
		{
			name:            "Match with real file",
			skipProjections: []string{"default.*"},
			relativePath:    "default/table_with_projection/20250124_2_2_0/x.proj/columns.txt",
			expectedResult:  true,
		},
		{
			name:            "Match with real dir",
			skipProjections: []string{"default.*"},
			relativePath:    "default/table_with_projection/20250124_2_2_0/x.proj",
			expectedResult:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := IsSkipProjections(tt.skipProjections, tt.relativePath)
			if result != tt.expectedResult {
				t.Errorf("IsSkipProjections() = %v, want %v", result, tt.expectedResult)
			}
		})
	}
}

func TestHardlinkPart(t *testing.T) {
	srcPart := filepath.Join(t.TempDir(), "store", "abc", "abcdef", "all_1_1_0")
	files := map[string]string{
		"checksums.txt":               "checksums",
		"data.bin":                    "data",
		"delete-on-destroy.txt":       "",
		"txn_version.txt":             "txn",
		"metadata_version.txt":        "0",
		"p.proj/checksums.txt":        "projection checksums",
		"p.proj/metadata_version.txt": "0",
	}
	for name, content := range files {
		filePath := filepath.Join(srcPart, name)
		if err := os.MkdirAll(filepath.Dir(filePath), 0750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filePath, []byte(content), 0640); err != nil {
			t.Fatal(err)
		}
	}
	dstPart := filepath.Join(t.TempDir(), "shadow", "uuid", "store", "abc", "abcdef", "all_1_1_0")
	if err := HardlinkPart(srcPart+"/", dstPart); err != nil {
		t.Fatalf("HardlinkPart: %v", err)
	}
	for _, name := range []string{"checksums.txt", "data.bin", "p.proj/checksums.txt", "p.proj/metadata_version.txt"} {
		srcInfo, err := os.Stat(filepath.Join(srcPart, name))
		if err != nil {
			t.Fatal(err)
		}
		dstInfo, err := os.Stat(filepath.Join(dstPart, name))
		if err != nil {
			t.Fatalf("%s is not linked: %v", name, err)
		}
		if !os.SameFile(srcInfo, dstInfo) {
			t.Errorf("%s is not a hardlink of the source", name)
		}
	}
	for _, name := range []string{"delete-on-destroy.txt", "txn_version.txt", "metadata_version.txt"} {
		if _, err := os.Stat(filepath.Join(dstPart, name)); !os.IsNotExist(err) {
			t.Errorf("%s must be excluded from the snapshot, stat error: %v", name, err)
		}
	}
	err := HardlinkPart(filepath.Join(t.TempDir(), "all_2_2_0"), filepath.Join(t.TempDir(), "dst"))
	if !os.IsNotExist(err) {
		t.Errorf("a missing part must return a not-exist error, got %v", err)
	}
}

// diff backup created by v2.6.x and earlier has only checksums, MoveShadowToBackup must calculate checksums for
// required parts even when computeChecksums=false (ClickHouse 19.11+ uses hash_of_all_files)
func TestMoveShadowToBackupRequiredPartChecksums(t *testing.T) {
	shadowPath := t.TempDir()
	backupPartsPath := t.TempDir()
	for _, name := range []string{"all_1_1_0", "all_2_2_0", "all_3_3_0"} {
		partPath := filepath.Join(shadowPath, "store", "abc", "abcdef", name)
		if err := os.MkdirAll(partPath, 0750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(partPath, "checksums.txt"), []byte("checksums of "+name), 0640); err != nil {
			t.Fatal(err)
		}
	}
	disk := clickhouse.Disk{Name: "default", Type: "local"}
	diffTable := metadata.TableMetadata{
		Database:       "db",
		Table:          "table",
		Parts:          map[string][]metadata.Part{"default": {{Name: "all_1_1_0"}, {Name: "all_2_2_0"}}},
		Checksums:      map[string]uint64{"all_1_1_0": 1},
		HashOfAllFiles: map[string]string{"all_2_2_0": "h2"},
	}
	parts, _, checksums, err := MoveShadowToBackup(shadowPath, backupPartsPath, nil, &clickhouse.Table{Database: "db", Name: "table"}, diffTable, disk, nil, 25008000, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(parts) != 3 {
		t.Fatalf("expected 3 parts, got %v", parts)
	}
	expected, err := common.CalculateChecksum(filepath.Join(shadowPath, "store", "abc", "abcdef", "all_1_1_0"), "checksums.txt")
	if err != nil {
		t.Fatal(err)
	}
	if len(checksums) != 1 || checksums["all_1_1_0"] != expected {
		t.Fatalf("expected checksums only for all_1_1_0=%d, got %v", expected, checksums)
	}
}

// an unreadable part directory must fail MoveShadowToBackup, previously the Walk callback ignored err,
// created an empty part in the backup and dereferenced a possibly nil info
func TestMoveShadowToBackupWalkError(t *testing.T) {
	shadowPath := t.TempDir()
	partPath := filepath.Join(shadowPath, "store", "abc", "abcdef", "all_1_1_0")
	if err := os.MkdirAll(partPath, 0750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(partPath, "checksums.txt"), []byte("checksums"), 0640); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(partPath, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(partPath, 0750) })
	disk := clickhouse.Disk{Name: "default", Type: "local"}
	parts, _, _, err := MoveShadowToBackup(shadowPath, t.TempDir(), nil, &clickhouse.Table{Database: "db", Name: "table"}, metadata.TableMetadata{}, disk, nil, 25008000, false)
	if err == nil {
		t.Fatalf("expected error for unreadable part directory, got parts %v", parts)
	}
	if !os.IsPermission(errors.Cause(err)) || !strings.Contains(err.Error(), partPath) {
		t.Fatalf("expected permission error with path %s, got %v", partPath, err)
	}
}
