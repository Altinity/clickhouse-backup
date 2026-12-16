package metadata

import (
	"encoding/json"
	"github.com/rs/zerolog/log"
	"os"
	"path"
	"strings"

	"github.com/google/uuid"
	"github.com/pkg/errors"
)

type TableMetadata struct {
	Files           map[string][]string `json:"files,omitempty"`
	RebalancedFiles map[string]string   `json:"rebalanced_files,omitempty"`
	Table           string              `json:"table"`
	Database        string              `json:"database"`
	UUID            string              `json:"uuid,omitempty"`
	Parts           map[string][]Part   `json:"parts"`
	// BrokenParts - per-disk data parts skipped as broken during backup creation because
	// general.max_broken_part_ratio > 0 tolerated them, see https://github.com/Altinity/clickhouse-backup/issues/1418
	BrokenParts          map[string][]Part  `json:"broken_parts,omitempty"`
	Query                string             `json:"query"`
	Size                 map[string]int64   `json:"size"`                  // how much size on each disk
	TotalBytes           uint64             `json:"total_bytes,omitempty"` // total table size
	DependenciesTable    string             `json:"dependencies_table,omitempty"`
	DependenciesDatabase string             `json:"dependencies_database,omitempty"`
	Mutations            []MutationMetadata `json:"mutations,omitempty"`
	MetadataOnly         bool               `json:"metadata_only"`
	LocalFile            string             `json:"local_file,omitempty"`
	Checksums            map[string]uint64  `json:"checksums,omitempty"`
	HashOfAllFiles       map[string]string  `json:"hash_of_all_files,omitempty"`
	// KafkaKeeper - keeper state of Kafka engine table with `kafka_keeper_path` setting, see https://github.com/Altinity/clickhouse-backup/issues/1120
	KafkaKeeper *KafkaKeeperMetadata `json:"kafka_keeper,omitempty"`
	// OriginalDatabase / OriginalTable hold the pre-mapping names as they exist INSIDE the
	// backup, captured when restore-database-mapping / restore-table-mapping rewrites the
	// in-memory table list (Database/Table are overwritten with the target names at that
	// point). The embedded RESTORE path needs the originals to emit `RESTORE TABLE <origin>
	// AS <target> FROM Disk(...)`; without them it asks ClickHouse for the target name inside
	// the backup and fails with "code: 605 Table ... not found in backup". Restore-time only;
	// never serialized into backup metadata.
	OriginalDatabase string `json:"-"`
	OriginalTable    string `json:"-"`
}

// KafkaKeeperMetadata - persistent znodes under `kafka_keeper_path` dumped while the Kafka table was detached
type KafkaKeeperMetadata struct {
	// Path - resolved source keeper path, informational only, restore resolves the path from the restored query
	Path string `json:"path"`
	// Nodes - znodes with paths relative to Path in pre-order, Path itself is not included
	Nodes []KafkaKeeperNode `json:"nodes"`
}

type KafkaKeeperNode struct {
	Path  string `json:"path"`
	Value string `json:"value"`
}

func (tm *TableMetadata) Save(location string, metadataOnly bool) (uint64, error) {
	newTM := TableMetadata{
		Table:                tm.Table,
		Database:             tm.Database,
		UUID:                 tm.UUID,
		Query:                tm.Query,
		DependenciesTable:    tm.DependenciesTable,
		DependenciesDatabase: tm.DependenciesDatabase,
		KafkaKeeper:          tm.KafkaKeeper,
		MetadataOnly:         true,
	}

	if !metadataOnly {
		newTM.Files = tm.Files
		newTM.Parts = tm.Parts
		newTM.BrokenParts = tm.BrokenParts
		newTM.Checksums = tm.Checksums
		newTM.HashOfAllFiles = tm.HashOfAllFiles
		newTM.Size = tm.Size
		newTM.TotalBytes = tm.TotalBytes
		newTM.RebalancedFiles = tm.RebalancedFiles
		newTM.MetadataOnly = false
	}
	if err := os.MkdirAll(path.Dir(location), 0750); err != nil {
		return 0, err
	}
	body, err := json.MarshalIndent(&newTM, "", "\t")
	if err != nil {
		return 0, err
	}
	return uint64(len(body)), os.WriteFile(location, body, 0640)
}

// UnmarshalJSON rejects table metadata whose names become filesystem path elements during download and restore
// (disk names, part names, archive names, table UUID) but could escape the backup and table data directories.
// Table metadata is read from remote storage, a crafted one must not hardlink or write files outside them,
// https://github.com/Altinity/clickhouse-backup/issues/1732
func (tm *TableMetadata) UnmarshalJSON(data []byte) error {
	type tableMetadataAlias TableMetadata
	if err := json.Unmarshal(data, (*tableMetadataAlias)(tm)); err != nil {
		return err
	}
	return tm.validatePathElements()
}

func (tm *TableMetadata) validatePathElements() error {
	invalidErr := func(field, value string) error {
		return errors.Errorf("table metadata `%s`.`%s` contains invalid %s %q, it can't be used as a path element", tm.Database, tm.Table, field, value)
	}
	if tm.UUID != "" {
		if _, err := uuid.Parse(tm.UUID); err != nil || len(tm.UUID) != 36 {
			return invalidErr("uuid", tm.UUID)
		}
	}
	for _, partsByDisk := range []map[string][]Part{tm.Parts, tm.BrokenParts} {
		for disk, parts := range partsByDisk {
			if !isValidPathElement(disk) {
				return invalidErr("disk name", disk)
			}
			for _, part := range parts {
				// embedded backups keep part names from the remote directory listing, like `/all_1_1_0/`
				if !isValidPathElement(strings.Trim(part.Name, "/")) {
					return invalidErr("part name", part.Name)
				}
				if part.RebalancedDisk != "" && !isValidPathElement(part.RebalancedDisk) {
					return invalidErr("rebalanced disk name", part.RebalancedDisk)
				}
			}
		}
	}
	for disk, files := range tm.Files {
		if !isValidPathElement(disk) {
			return invalidErr("disk name", disk)
		}
		for _, file := range files {
			if !isValidPathElement(file) {
				return invalidErr("archive name", file)
			}
		}
	}
	for file, disk := range tm.RebalancedFiles {
		if !isValidPathElement(file) {
			return invalidErr("archive name", file)
		}
		if !isValidPathElement(disk) {
			return invalidErr("rebalanced disk name", disk)
		}
	}
	return nil
}

// isValidPathElement - a single directory entry name, which can't refer to the current or the parent directory
func isValidPathElement(name string) bool {
	return name != "" && name != "." && name != ".." && !strings.ContainsAny(name, "/\\\x00")
}

func (tm *TableMetadata) Load(location string) (uint64, error) {
	data, err := os.ReadFile(location)
	if err != nil {
		return 0, err
	}
	if err := json.Unmarshal(data, tm); err != nil {
		return 0, err
	}
	log.Debug().Msgf("success %s", location)
	return uint64(len(data)), nil
}
