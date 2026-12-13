package metadata

import (
	"encoding/json"
	"os"
	"strings"
	"time"

	"github.com/pkg/errors"
)

type BackupMetadata struct {
	BackupName string            `json:"backup_name"`
	Disks      map[string]string `json:"disks"`      // "default": "/var/lib/clickhouse"
	DiskTypes  map[string]string `json:"disk_types"` // "default": "local"
	// DiskMetadataTypes - system.disks.metadata_type for object storage disks, "disk_name": "plain_rewritable",
	// disks with `plain` and `plain_rewritable` metadata have no local VFS metadata files and require
	// bucket-level part enumeration during backup/restore
	DiskMetadataTypes       map[string]string `json:"disk_metadata_types,omitempty"`
	ClickhouseBackupVersion string            `json:"version"`
	CreationDate            time.Time         `json:"creation_date"`
	Tags                    string            `json:"tags,omitempty"` // "regular,embedded"
	ClickHouseVersion       string            `json:"clickhouse_version,omitempty"`
	DataSize                uint64            `json:"data_size,omitempty"`
	ObjectDiskSize          uint64            `json:"object_disk_size,omitempty"`
	MetadataSize            uint64            `json:"metadata_size"`
	RBACSize                uint64            `json:"rbac_size,omitempty"`
	ConfigSize              uint64            `json:"config_size,omitempty"`
	NamedCollectionsSize    uint64            `json:"named_collections_size,omitempty"`
	CompressedSize          uint64            `json:"compressed_size,omitempty"`
	Databases               []DatabasesMeta   `json:"databases,omitempty"`
	Tables                  []TableTitle      `json:"tables"`
	Functions               []FunctionsMeta   `json:"functions"`
	DataFormat              string            `json:"data_format"`
	RequiredBackup          string            `json:"required_backup,omitempty"`
	// DiskEncrypted - disks with system.disks.is_encrypted=1, 22.9+ reports the underlying type in disk_types
	// for an encrypted disk, so `local` can't tell ciphertext from plain part files without it, "disk_name": true
	DiskEncrypted map[string]bool `json:"disk_encrypted,omitempty"`
	// CAS holds parameters for the content-addressable layout. Populated only by
	// cas-upload; nil means the backup is a v1 backup. See docs/cas-design.md §6.2.1.
	CAS *CASBackupParams `json:"cas,omitempty"`
}

// CASBackupParams persists CAS layout parameters per backup so restore is
// hermetic against future config drift. See docs/cas-design.md §6.2.1.
type CASBackupParams struct {
	LayoutVersion   uint8  `json:"layout_version"`
	InlineThreshold uint64 `json:"inline_threshold"`
	ClusterID       string `json:"cluster_id"`
	// Handoff is set to true in the local metadata.json written by cas-download
	// when it materializes a v1-shaped backup directory for cas-restore handoff.
	// It tells the v1 restore path: "this backup was materialized from CAS and
	// must not be treated as a raw v1 CAS backup — skip cross-mode refusal but
	// also skip object-disk handling (CAS never wrote object-disk metadata)."
	// The remote (CAS namespace) copy of metadata.json never has Handoff set.
	Handoff bool `json:"handoff,omitempty"`
}

// IsPlainDisk returns true when the disk had metadata_type=plain or plain_rewritable at backup time,
// such disks have no local metadata files inside the backup, the data objects live only in object_disk_path
// EmbeddedCluster returns the cluster name of an embedded BACKUP ... ON CLUSTER backup from the `cluster=<name>` tag,
// "" for regular and single node embedded backups, https://github.com/Altinity/clickhouse-backup/issues/928
func (b *BackupMetadata) EmbeddedCluster() string {
	for _, tag := range strings.Split(b.Tags, ",") {
		if strings.HasPrefix(tag, "cluster=") {
			return strings.TrimPrefix(tag, "cluster=")
		}
	}
	return ""
}

func (b *BackupMetadata) IsPlainDisk(diskName string) bool {
	metadataType, exists := b.DiskMetadataTypes[diskName]
	return exists && (metadataType == "plain" || metadataType == "plain_rewritable")
}

func (b *BackupMetadata) GetFullSize() uint64 {
	size := b.MetadataSize + b.ConfigSize + b.RBACSize + b.NamedCollectionsSize
	if strings.Contains(b.Tags, "embedded") {
		size += b.DataSize + b.CompressedSize
	} else {
		if b.CompressedSize > 0 {
			size += b.CompressedSize + b.ObjectDiskSize
		} else {
			size += b.DataSize + b.ObjectDiskSize
		}
	}
	return size
}

func (b *BackupMetadata) Save(location string) error {
	tbBody, err := json.MarshalIndent(b, "", "\t")
	if err != nil {
		return errors.Wrap(err, "can't marshall backup metadata")
	}
	if err := os.WriteFile(location, tbBody, 0640); err != nil {
		return errors.Wrap(err, "can't save backup metadata")
	}
	return nil
}
