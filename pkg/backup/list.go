package backup

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/Altinity/clickhouse-backup/v2/pkg/cas"
	"github.com/Altinity/clickhouse-backup/v2/pkg/cas/casstorage"
	"github.com/Altinity/clickhouse-backup/v2/pkg/clickhouse"
	"github.com/Altinity/clickhouse-backup/v2/pkg/common"
	"github.com/Altinity/clickhouse-backup/v2/pkg/custom"
	"github.com/Altinity/clickhouse-backup/v2/pkg/metadata"
	"github.com/Altinity/clickhouse-backup/v2/pkg/status"
	"github.com/Altinity/clickhouse-backup/v2/pkg/storage"
	"github.com/Altinity/clickhouse-backup/v2/pkg/utils"
	"github.com/gocarina/gocsv"
	"github.com/pkg/errors"
	"github.com/ricochet2200/go-disk-usage/du"
	"github.com/rs/zerolog/log"
	"gopkg.in/yaml.v3"
)

type BackupInfo struct {
	BackupName     string
	CreationDate   time.Time
	Size           string
	Description    string
	RequiredBackup string // for incremental backup, this is the base full backup
	Type           string // local or remote
}

func getBackupSizeString(backup interface{}) string {
	var full, data, compressed, obj, meta, rbac, conf, nc uint64
	validType := true
	switch b := backup.(type) {
	case storage.Backup:
		full, data, compressed, obj, meta, rbac, conf, nc = b.GetFullSize(), b.DataSize, b.CompressedSize, b.ObjectDiskSize, b.MetadataSize, b.RBACSize, b.ConfigSize, b.NamedCollectionsSize
	case LocalBackup:
		full, data, compressed, obj, meta, rbac, conf, nc = b.GetFullSize(), b.DataSize, b.CompressedSize, b.ObjectDiskSize, b.MetadataSize, b.RBACSize, b.ConfigSize, b.NamedCollectionsSize
	default:
		validType = false
		log.Warn().Msgf("getBackupSizeString: unknown backup type %T", backup)
	}
	if !validType {
		return "???"
	}
	return fmt.Sprintf("all:%s,data:%s,arch:%s,obj:%s,meta:%s,rbac:%s,conf:%s,nc:%s",
		utils.FormatBytes(full),
		utils.FormatBytes(data),
		utils.FormatBytes(compressed),
		utils.FormatBytes(obj),
		utils.FormatBytes(meta),
		utils.FormatBytes(rbac),
		utils.FormatBytes(conf),
		utils.FormatBytes(nc),
	)
}

// List - list backups to stdout from command line
func (b *Backuper) List(what, ptype, format string) error {
	ctx, cancel, _ := status.Current.GetContextWithCancel(status.NotFromAPI)
	defer cancel()
	var backupInfos []BackupInfo
	var err error
	switch what {
	case "local":
		backupInfos, err = b.CollectLocalBackups(ctx, ptype)
	case "remote":
		backupInfos, err = b.CollectRemoteBackups(ctx, ptype)
	case "all", "":
		backupInfos, err = b.CollectAllBackups(ctx, ptype)
	}
	if err != nil {
		return err
	}
	return b.PrintBackup(backupInfos, format)
}

func (b *Backuper) PrintBackup(backupInfos []BackupInfo, format string) error {
	// machine-readable formats write to os.Stdout in one Write. tabwriter emits the payload and its
	// terminating newline separately, so a zerolog line on stderr can splice itself in between when
	// both streams are merged (`docker exec`): `...}]2026-01-01 00:00:00 INF ...`.
	switch format {
	case "json":
		bytes, err := json.Marshal(backupInfos)
		if err != nil {
			log.Error().Msgf("json.Marshal return error: %v", err)
			return errors.Wrap(err, "PrintBackup json.Marshal")
		}
		if _, err := fmt.Fprintln(os.Stdout, string(bytes)); err != nil {
			log.Error().Msgf("fmt.Fprintf write %d bytes return error: %v", bytes, err)
			return errors.Wrap(err, "PrintBackup json Fprintln")
		}
		return nil
	case "yaml":
		bytes, err := yaml.Marshal(backupInfos)
		if err != nil {
			log.Error().Msgf("yaml.Marshal return error: %v", err)
			return errors.Wrap(err, "PrintBackup yaml.Marshal")
		}
		if _, err := fmt.Fprintln(os.Stdout, string(bytes)); err != nil {
			log.Error().Msgf("fmt.Fprintf write %d bytes return error: %v", bytes, err)
			return errors.Wrap(err, "PrintBackup yaml Fprintln")
		}
		return nil
	case "csv":
		gocsv.SetCSVWriter(gocsv.DefaultCSVWriter)
		csvString, err := gocsv.MarshalString(backupInfos)
		if err != nil {
			log.Error().Msgf("gocsv.MarshalString return error: %v", err)
			return errors.Wrap(err, "PrintBackup csv MarshalString")
		}
		if _, err := fmt.Fprintln(os.Stdout, csvString); err != nil {
			log.Error().Msgf("fmt.Fprintf write %d bytes return error: %v", len(csvString), err)
			return errors.Wrap(err, "PrintBackup csv Fprintln")
		}
		return nil
	case "tsv":
		gocsv.SetCSVWriter(func(out io.Writer) *gocsv.SafeCSVWriter {
			writer := gocsv.NewSafeCSVWriter(csv.NewWriter(out))
			writer.Comma = '\t' // Change delimiter to tab
			return writer
		})
		csvString, err := gocsv.MarshalString(backupInfos)
		if err != nil {
			log.Error().Msgf("gocsv.MarshalString return error: %v", err)
			return errors.Wrap(err, "PrintBackup tsv MarshalString")
		}
		if _, err := fmt.Fprintln(os.Stdout, csvString); err != nil {
			log.Error().Msgf("fmt.Fprintf write %d bytes return error: %v", len(csvString), err)
			return errors.Wrap(err, "PrintBackup tsv Fprintln")
		}
		return nil
	case "text", "":
		w, flush := newStdoutTabWriter(3)
		for _, backup := range backupInfos {
			creationDate := backup.CreationDate.In(time.Local).Format("2006-01-02 15:04:05")
			if n, err := fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\n", backup.BackupName, creationDate, backup.Type, backup.RequiredBackup, backup.Size, backup.Description); err != nil {
				log.Error().Msgf("fmt.Fprintf write %d bytes return error: %v", n, err)
			}
		}
		return flush()
	}
	return nil
}

// newStdoutTabWriter returns a tabwriter rendering into a buffer and a flush func that hands the whole
// table to os.Stdout in a single Write. tabwriter.Flush writes every cell and padding separately, so
// a zerolog line on stderr lands inside a row when both streams are merged (`docker exec`, `2>&1`).
func newStdoutTabWriter(padding int) (*tabwriter.Writer, func() error) {
	var buf bytes.Buffer
	w := tabwriter.NewWriter(&buf, 0, 0, padding, ' ', tabwriter.DiscardEmptyColumns)
	return w, func() error {
		if err := w.Flush(); err != nil {
			return errors.Wrap(err, "tabwriter Flush")
		}
		if _, err := os.Stdout.Write(buf.Bytes()); err != nil {
			return errors.Wrap(err, "os.Stdout Write")
		}
		return nil
	}
}

func (b *Backuper) CollectAllBackups(ctx context.Context, ptype string) ([]BackupInfo, error) {
	localBackups, err := b.CollectLocalBackups(ctx, ptype)
	if err != nil {
		return nil, err
	}
	remoteBackups, err := b.CollectRemoteBackups(ctx, ptype)
	if err != nil {
		return nil, err
	}
	return append(localBackups, remoteBackups...), nil
}

func (b *Backuper) CollectRemoteBackups(ctx context.Context, ptype string) ([]BackupInfo, error) {
	backupInfos := make([]BackupInfo, 0, 10)
	if b.cfg.General.RemoteStorage != "none" {
		backupList, err := b.GetRemoteBackups(ctx, true)
		if err != nil {
			return backupInfos, err
		}
		// if err = printBackupsRemote( remoteBackups, format); err != nil {
		// 	log.Warn().Msgf("printBackupsRemote return error: %v", err)
		// }
		switch ptype {
		case "latest", "last", "l":
			if len(backupList) < 1 {
				return backupInfos, nil
			}
			// fmt.Println(backupList[len(backupList)-1].BackupName)
			backupInfos = append(backupInfos, BackupInfo{
				BackupName:   backupList[len(backupList)-1].BackupName,
				CreationDate: backupList[len(backupList)-1].UploadDate,
				Size:         getBackupSizeString(backupList[len(backupList)-1]),
				Description:  backupList[len(backupList)-1].DataFormat,
				Type:         "remote",
				RequiredBackup: func() string {
					if backupList[len(backupList)-1].RequiredBackup != "" {
						return "+" + backupList[len(backupList)-1].RequiredBackup
					}
					return ""
				}(),
			})
			return backupInfos, nil
		case "penult", "prev", "previous", "p":
			if len(backupList) < 2 {
				return backupInfos, nil
			}
			// fmt.Println(backupList[len(backupList)-2].BackupName)
			backupInfos = append(backupInfos, BackupInfo{
				BackupName:   backupList[len(backupList)-2].BackupName,
				CreationDate: backupList[len(backupList)-2].UploadDate,
				Size:         getBackupSizeString(backupList[len(backupList)-2]),
				Description:  backupList[len(backupList)-2].DataFormat,
				Type:         "remote",
				RequiredBackup: func() string {
					if backupList[len(backupList)-2].RequiredBackup != "" {
						return "+" + backupList[len(backupList)-2].RequiredBackup
					}
					return ""
				}(),
			})
			return backupInfos, nil
		case "all", "":
			for _, backup := range backupList {
				size := getBackupSizeString(backup)
				description := backup.DataFormat
				if backup.Tags != "" {
					description += ", " + backup.Tags
				}
				required := ""
				if backup.RequiredBackup != "" {
					required = "+" + backup.RequiredBackup
				}
				if backup.Broken != "" {
					description = backup.Broken
					size = "???"
				}
				backupInfos = append(backupInfos, BackupInfo{
					BackupName:     backup.BackupName,
					CreationDate:   backup.UploadDate,
					Size:           size,
					Description:    description,
					RequiredBackup: required,
					Type:           "remote",
				})

			}
			// When CAS is enabled, append CAS-mode backups so operators
			// see them in `list remote` output. CAS lives in a disjoint
			// key prefix (cas/<cluster>/...) and is invisible to the
			// v1 BackupList walk above (which now skips that prefix).
			backupInfos = append(backupInfos, b.CollectRemoteCASBackups(ctx)...)
		default:
			return backupInfos, nil
		}
	}
	return backupInfos, nil
}

// CollectRemoteCASBackups enumerates CAS-mode remote backups and returns
// BackupInfo rows tagged with "[CAS]" in the description column. It is a
// no-op (returns nil) when CAS is disabled, when remote_storage is "none"
// or "custom" (CAS only supports object-storage backends), or when the
// destination cannot be opened.
//
// Errors from the underlying walk are logged and swallowed: list-remote
// is informational and a CAS-side failure must not break the v1 listing
// that just succeeded.
func (b *Backuper) CollectRemoteCASBackups(ctx context.Context) []BackupInfo {
	if !b.cfg.CAS.Enabled {
		return nil
	}
	if b.cfg.General.RemoteStorage == "none" || b.cfg.General.RemoteStorage == "custom" {
		return nil
	}
	// Macros in storage paths (e.g. {shard}, {cluster}) require an open
	// ClickHouse connection before NewBackupDestination is called so that
	// ApplyMacros can resolve them. Mirror the pattern used in
	// GetRemoteBackups and CollectLocalBackups: connect if not already open,
	// and defer Close so we don't leave a dangling connection.
	if !b.ch.IsOpen {
		if err := b.ch.Connect(); err != nil {
			log.Warn().Msgf("CollectRemoteCASBackups: ch.Connect failed: %v", err)
			return nil
		}
		defer b.ch.Close()
	}
	bd, err := storage.NewBackupDestination(ctx, b.cfg, b.ch, "")
	if err != nil {
		log.Warn().Msgf("CollectRemoteCASBackups NewBackupDestination: %v", err)
		return nil
	}
	if err := bd.Connect(ctx); err != nil {
		log.Warn().Msgf("CollectRemoteCASBackups bd.Connect: %v", err)
		return nil
	}
	defer func() {
		if err := bd.Close(ctx); err != nil {
			log.Warn().Msgf("CollectRemoteCASBackups bd.Close: %v", err)
		}
	}()
	backend := casstorage.NewStorageBackend(bd)
	entries, err := cas.ListRemoteCAS(ctx, backend, b.cfg.CAS)
	if err != nil {
		log.Warn().Msgf("cas.ListRemoteCAS: %v", err)
		return nil
	}
	out := make([]BackupInfo, 0, len(entries))
	for _, e := range entries {
		// "(unknown)" rather than "???": the latter makes operators wonder
		// whether they're seeing a display bug or a corrupted backup. CAS
		// list entries skip the v1 8-category breakdown (data:/arch:/obj:/...)
		// because that breakdown isn't meaningful for content-addressed
		// storage; the description column carries the [CAS] tag so the
		// format difference is operator-explained, not surprising.
		size := "(unknown)"
		if e.SizeBytes > 0 {
			size = utils.FormatBytes(uint64(e.SizeBytes))
		}
		out = append(out, BackupInfo{
			BackupName:   e.Name,
			CreationDate: e.UploadedAt,
			Size:         size,
			Description:  e.Description,
			Type:         "remote",
		})
	}
	return out
}

func (b *Backuper) CollectLocalBackups(ctx context.Context, ptype string) ([]BackupInfo, error) {
	backupInfos := make([]BackupInfo, 0, 10)
	if !b.ch.IsOpen {
		if err := b.ch.Connect(); err != nil {
			return backupInfos, err
		}
		defer b.ch.Close()
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 3, ' ', tabwriter.DiscardEmptyColumns)
	defer func() {
		if err := w.Flush(); err != nil {
			log.Error().Msgf("can't flush tabular writer error: %v", err)
		}
	}()
	backupList, _, err := b.GetLocalBackups(ctx, nil)
	if err != nil && !os.IsNotExist(err) {
		return backupInfos, errors.Wrap(err, "CollectLocalBackups GetLocalBackups")
	}
	switch ptype {
	case "latest", "last", "l":
		if len(backupList) < 1 {
			return backupInfos, nil
		}
		// fmt.Println(backupList[len(backupList)-1].BackupName)
		backupInfos = append(backupInfos, BackupInfo{
			BackupName:   backupList[len(backupList)-1].BackupName,
			CreationDate: backupList[len(backupList)-1].CreationDate,
			Size:         getBackupSizeString(backupList[len(backupList)-1]),
			Description:  backupList[len(backupList)-1].DataFormat,
			RequiredBackup: func() string {
				if backupList[len(backupList)-1].RequiredBackup != "" {
					return "+" + backupList[len(backupList)-1].RequiredBackup
				}
				return ""
			}(),
			Type: "local",
		})
		return backupInfos, nil
	case "penult", "prev", "previous", "p":
		if len(backupList) < 2 {
			return backupInfos, nil
		}
		// fmt.Println(backupList[len(backupList)-2].BackupName)
		backupInfos = append(backupInfos, BackupInfo{
			BackupName:   backupList[len(backupList)-2].BackupName,
			CreationDate: backupList[len(backupList)-2].CreationDate,
			Size:         getBackupSizeString(backupList[len(backupList)-2]),
			Description:  backupList[len(backupList)-2].DataFormat,
			RequiredBackup: func() string {
				if backupList[len(backupList)-2].RequiredBackup != "" {
					return "+" + backupList[len(backupList)-2].RequiredBackup
				}
				return ""
			}(),
			Type: "local",
		})
		return backupInfos, nil
	case "all", "":
		for _, backup := range backupList {
			select {
			case <-ctx.Done():
				return backupInfos, nil
			default:
				size := getBackupSizeString(backup)
				description := backup.DataFormat
				if backup.Tags != "" {
					if description != "" {
						description += ", "
					}
					description += backup.Tags
				}
				required := ""
				if backup.RequiredBackup != "" {
					required = "+" + backup.RequiredBackup
				}
				if backup.Broken != "" {
					description = backup.Broken
					size = "???"
				}
				backupInfos = append(backupInfos, BackupInfo{
					BackupName:     backup.BackupName,
					CreationDate:   backup.CreationDate,
					Size:           size,
					Description:    description,
					RequiredBackup: required,
					Type:           "local",
				})
			}
		}
	default:
		return backupInfos, nil
	}
	return backupInfos, nil
}

// GetLocalBackups - return slice of all backups stored locally
func (b *Backuper) GetLocalBackups(ctx context.Context, disks []clickhouse.Disk) ([]LocalBackup, []clickhouse.Disk, error) {
	var err error
	if !b.ch.IsOpen {
		if err = b.ch.Connect(); err != nil {
			return nil, nil, errors.WithStack(err)
		}
		defer b.ch.Close()
	}
	if disks == nil {
		disks, err = b.ch.GetDisks(ctx, true)
		if err != nil {
			return nil, nil, errors.WithStack(err)
		}
	}
	if disks == nil {
		disks = []clickhouse.Disk{
			{
				Name:            "default",
				Path:            "/var/lib/clickhouse",
				Type:            "local",
				FreeSpace:       du.NewDiskUsage("/var/lib/clickhouse").Free(),
				TotalSpace:      du.NewDiskUsage("/var/lib/clickhouse").Size(),
				StoragePolicies: []string{"default"},
			},
		}
	}
	var result []LocalBackup
	allBackupPaths := make([]string, 0)
	for _, disk := range disks {
		if disk.IsBackup || disk.Name == b.cfg.ClickHouse.EmbeddedBackupDisk {
			allBackupPaths = append(allBackupPaths, disk.Path)
		} else {
			allBackupPaths = append(allBackupPaths, path.Join(disk.Path, "backup"))
		}
	}
	addBrokenBackupIfNotExists := func(result []LocalBackup, name string, info os.FileInfo, broken string) []LocalBackup {
		backupAlreadyExists := false
		for _, backup := range result {
			if backup.BackupName == name {
				backupAlreadyExists = true
				break
			}
		}
		// add broken backup if not exists
		if !backupAlreadyExists {
			result = append(result, LocalBackup{
				BackupMetadata: metadata.BackupMetadata{
					BackupName:   name,
					CreationDate: info.ModTime(),
				},
				Broken: broken,
			})
		}
		return result
	}
	l := len(allBackupPaths)
	for i, backupPath := range allBackupPaths {
		select {
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		default:
			d, openErr := os.Open(backupPath)
			if openErr != nil {
				if i < l-1 {
					continue
				}
				if os.IsNotExist(openErr) {
					return result, disks, nil
				}
				return nil, nil, errors.WithStack(openErr)
			}
			names, err := d.Readdirnames(-1)
			if err != nil {
				if closeErr := d.Close(); closeErr != nil {
					log.Error().Msgf("can't close %s error: %v", backupPath, closeErr)
				}
				return nil, nil, errors.WithStack(err)
			}
			for _, name := range names {
				info, err := os.Stat(path.Join(backupPath, name))
				if err != nil {
					continue
				}
				if !info.IsDir() {
					continue
				}
				backupMetafilePath := path.Join(backupPath, name, "metadata.json")
				backupMetadataBody, err := os.ReadFile(backupMetafilePath)
				if err != nil {
					if !os.IsNotExist(err) {
						log.Warn().Msgf("list can't read %s error: %s", backupMetafilePath, err)
					}
					result = addBrokenBackupIfNotExists(result, name, info, "broken metadata.json not found")
					continue
				}
				var backupMetadata metadata.BackupMetadata
				if parseErr := json.Unmarshal(backupMetadataBody, &backupMetadata); parseErr != nil {
					result = addBrokenBackupIfNotExists(result, name, info, fmt.Sprintf("parse metadata.json error: %v", parseErr))
					continue
				}
				brokenBackupIsAlreadyExists := false
				for i, backup := range result {
					if backup.BackupName == backupMetadata.BackupName {
						brokenBackupIsAlreadyExists = true
						result[i].BackupMetadata = backupMetadata
						result[i].Broken = ""
						break
					}
				}
				if !brokenBackupIsAlreadyExists {
					result = append(result, LocalBackup{
						BackupMetadata: backupMetadata,
					})
				}

			}
			if closeErr := d.Close(); closeErr != nil {
				log.Error().Msgf("can't close %s error: %v", backupPath, closeErr)
			}
		}
	}
	sort.SliceStable(result, func(i, j int) bool {
		return result[i].CreationDate.Before(result[j].CreationDate)
	})
	return result, disks, nil
}

func (b *Backuper) getLocalBackup(ctx context.Context, backupName string, disks []clickhouse.Disk) (*LocalBackup, []clickhouse.Disk, error) {
	if backupName == "" {
		return nil, disks, errors.New("backup name is required")
	}
	backupList, disks, err := b.GetLocalBackups(ctx, disks)
	if err != nil {
		return nil, disks, errors.Wrap(err, "getLocalBackup GetLocalBackups")
	}
	for _, backup := range backupList {
		if backup.BackupName == backupName {
			return &backup, disks, nil
		}
	}
	return nil, disks, errors.Errorf("backup '%s' is not found", backupName)
}

// GetRemoteBackups - get all backups stored on remote storage
func (b *Backuper) GetRemoteBackups(ctx context.Context, parseMetadata bool) ([]storage.Backup, error) {
	if !b.ch.IsOpen {
		if err := b.ch.Connect(); err != nil {
			return nil, err
		}
		defer b.ch.Close()
	}

	if b.cfg.General.RemoteStorage == "none" {
		return nil, errors.New("remote_storage is 'none'")
	}
	if b.cfg.General.RemoteStorage == "custom" {
		return custom.List(ctx, b.cfg)
	}
	bd, err := storage.NewBackupDestination(ctx, b.cfg, b.ch, "")
	if err != nil {
		return []storage.Backup{}, errors.Wrap(err, "GetRemoteBackups NewBackupDestination")
	}
	if err := bd.Connect(ctx); err != nil {
		return []storage.Backup{}, errors.Wrap(err, "GetRemoteBackups bd.Connect")
	}
	defer func() {
		if err := bd.Close(ctx); err != nil {
			log.Warn().Msgf("can't close BackupDestination error: %v", err)
		}
	}()
	backupList, err := bd.BackupList(ctx, parseMetadata, "", b.cfg.CAS.SkipPrefixes())
	if err != nil {
		return []storage.Backup{}, errors.Wrap(err, "GetRemoteBackups BackupList")
	}
	// ugly hack to fix https://github.com/Altinity/clickhouse-backup/issues/309
	// parse metadata only for the last backup and keep the full list, since #1361
	// BackupList with parseMetadataOnly returns only the requested backup,
	// replacing the whole list broke NumberBackupsRemote, see https://github.com/Altinity/clickhouse-backup/issues/1502
	if parseMetadata == false && len(backupList) > 0 {
		lastBackup := backupList[len(backupList)-1]
		lastParsed, err := bd.BackupList(ctx, true, lastBackup.BackupName, b.cfg.CAS.SkipPrefixes())
		if err != nil {
			return []storage.Backup{}, errors.Wrap(err, "GetRemoteBackups BackupList last")
		}
		if len(lastParsed) == 1 {
			backupList[len(backupList)-1] = lastParsed[0]
		}
	}
	return backupList, nil
}

// GetTables - get all tables for use by CreateBackup, PrintTables, and API
func (b *Backuper) GetTables(ctx context.Context, tablePattern string) ([]clickhouse.Table, error) {
	if !b.ch.IsOpen {
		if err := b.ch.Connect(); err != nil {
			return []clickhouse.Table{}, errors.Wrap(err, "can't connect to clickhouse")
		}
		defer b.ch.Close()
	}

	allTables, err := b.ch.GetTables(ctx, tablePattern)
	if err != nil {
		return []clickhouse.Table{}, errors.Wrap(err, "can't get tables")
	}
	if err := b.populateBackupShardField(ctx, allTables); err != nil {
		return nil, errors.Wrap(err, "GetTables populateBackupShardField")
	}
	return allTables, nil
}

// TableRow is the output projection used by the `tables` command for non-text formats.
// Disks is exposed as a structured list in JSON/YAML and as a comma-joined string in CSV/TSV.
// Sharded is set only for Replicated* tables of a backup: false when the zookeeper path resolves to one value on every shard
// of skip_check_non_sharded_replicated_tables_cluster, see https://github.com/Altinity/clickhouse-backup/issues/1688
type TableRow struct {
	Database   string         `json:"database" yaml:"database" csv:"database"`
	Table      string         `json:"table" yaml:"table" csv:"table"`
	Engine     string         `json:"engine" yaml:"engine" csv:"engine"`
	Sharded    *bool          `json:"sharded,omitempty" yaml:"sharded,omitempty" csv:"sharded"`
	TotalBytes uint64         `json:"total_bytes" yaml:"total_bytes" csv:"total_bytes"`
	Size       string         `json:"size" yaml:"size" csv:"size"`
	Parts      int            `json:"parts" yaml:"parts" csv:"parts"`
	Disks      []string       `json:"disks" yaml:"disks" csv:"-"`
	DisksStr   string         `json:"-" yaml:"-" csv:"disks"`
	Skip       bool           `json:"skip" yaml:"skip" csv:"skip"`
	BackupType string         `json:"backup_type,omitempty" yaml:"backup_type,omitempty" csv:"backup_type"`
	PartsList  []PartRow      `json:"parts_list,omitempty" yaml:"parts_list,omitempty" csv:"-"`
	Partitions []PartitionRow `json:"partitions,omitempty" yaml:"partitions,omitempty" csv:"-"`
}

// PartRow describes one physical data part of a table, as returned by `tables --list-parts`
// (alias `--parts`). Against the live server it comes straight from `system.parts`; against
// `--local-backup`/`--remote-backup` only Name and PartitionID are available (from backup
// metadata), PartitionID being the `_`-delimited prefix of Name, same convention as
// filesystemhelper.IsPartInPartition.
type PartRow struct {
	Name        string `json:"name" yaml:"name" csv:"name"`
	PartitionID string `json:"partition_id" yaml:"partition_id" csv:"partition_id"`
	TotalBytes  uint64 `json:"total_bytes,omitempty" yaml:"total_bytes,omitempty" csv:"total_bytes"`
	Size        string `json:"size,omitempty" yaml:"size,omitempty" csv:"size"`
}

// PartitionRow describes one distinct partition of a table (parts grouped by partition_id), as
// returned by `tables --partitions` (alias `--list-partitions`). Against the live server it
// comes from `system.parts`, including the human-readable Partition value and total size.
// Against `--local-backup`/`--remote-backup` it's aggregated from part names (same convention as
// PartRow.PartitionID), so Partition/TotalBytes/Size stay empty/zero there.
type PartitionRow struct {
	PartitionID string `json:"partition_id" yaml:"partition_id" csv:"partition_id"`
	Partition   string `json:"partition,omitempty" yaml:"partition,omitempty" csv:"partition"`
	Parts       int    `json:"parts" yaml:"parts" csv:"parts"`
	TotalBytes  uint64 `json:"total_bytes,omitempty" yaml:"total_bytes,omitempty" csv:"total_bytes"`
	Size        string `json:"size,omitempty" yaml:"size,omitempty" csv:"size"`
}

// InfoResult wraps a per-backup result with aggregate fields for JSON/YAML output of
// `tables --local-backup` / `tables --remote-backup`.
type InfoResult struct {
	BackupName   string     `json:"backup_name" yaml:"backup_name"`
	BackupType   string     `json:"backup_type" yaml:"backup_type"`
	TablePattern string     `json:"table_pattern,omitempty" yaml:"table_pattern,omitempty"`
	TableCount   int        `json:"table_count" yaml:"table_count"`
	TotalBytes   uint64     `json:"total_bytes" yaml:"total_bytes"`
	TotalSize    string     `json:"total_size" yaml:"total_size"`
	TotalParts   int        `json:"total_parts" yaml:"total_parts"`
	Tables       []TableRow `json:"tables" yaml:"tables"`
}

// tableSection groups rows of a single backup location for layered text/JSON output.
type tableSection struct {
	BackupName   string
	BackupType   string
	TablePattern string
	Rows         []TableRow
}

// PrintTables - print all tables suitable for backup.
// When localBackup or remoteBackup is set, list tables from the corresponding backup
// (per-table size and parts count are read from `metadata.TableMetadata`); both flags may
// be set simultaneously to render `local` and `remote` sections in one go.
// Otherwise tables are read from the live ClickHouse server.
// `format` controls output: text (default), json, yaml, csv, tsv.
// `listParts` and `listPartitions` are independent toggles, usable alone or together, against
// the live server or `--local-backup`/`--remote-backup` alike:
//   - listParts attaches every physical part (name, partition_id, and against the live server
//     also size), read from `system.parts` live or from backup metadata otherwise.
//   - listPartitions attaches the distinct partitions (parts grouped by partition_id), with
//     the human-readable partition value and size only available against the live server.
//
// Against `--local-backup`/`--remote-backup`, partition_id is derived from each part's name
// (the `_`-delimited prefix, same convention as filesystemhelper.IsPartInPartition).
//
// Started from the API (`commandId` != status.NotFromAPI), `tables` doesn't print anything, it stores the `--format=json`
// output in the result of its status row, visible in system.backup_actions, https://github.com/Altinity/clickhouse-backup/issues/1688
func (b *Backuper) PrintTables(printAll bool, tablePattern, remoteBackup, localBackup, format string, listParts, listPartitions bool, commandId int) error {
	ctx, cancel, _ := status.Current.GetContextWithCancel(commandId)
	defer cancel()
	if err := b.ch.Connect(); err != nil {
		return errors.Wrap(err, "can't connect to clickhouse")
	}
	defer b.ch.Close()

	if localBackup == "" && remoteBackup == "" {
		rows, err := b.collectTablesFromLive(ctx, tablePattern, listParts, listPartitions)
		if err != nil {
			return err
		}
		if !printAll {
			rows = filterSkippedRows(rows)
		}
		if commandId != status.NotFromAPI {
			return setTablesResult(commandId, rows)
		}
		return printLiveTableRows(rows, format)
	}

	var sections []tableSection
	if localBackup != "" {
		rows, err := b.collectTablesFromLocalBackup(ctx, localBackup, tablePattern, listParts, listPartitions)
		if err != nil {
			return err
		}
		if !printAll {
			rows = filterSkippedRows(rows)
		}
		sections = append(sections, tableSection{
			BackupName:   localBackup,
			BackupType:   "local",
			TablePattern: tablePattern,
			Rows:         rows,
		})
	}
	if remoteBackup != "" {
		rows, err := b.collectTablesFromRemoteBackup(ctx, remoteBackup, tablePattern, listParts, listPartitions)
		if err != nil {
			return err
		}
		if !printAll {
			rows = filterSkippedRows(rows)
		}
		sections = append(sections, tableSection{
			BackupName:   remoteBackup,
			BackupType:   "remote",
			TablePattern: tablePattern,
			Rows:         rows,
		})
	}
	if commandId != status.NotFromAPI {
		for i := range sections {
			sortTableRows(sections[i].Rows)
		}
		// warnings don't fail `tables`, a partially downloaded backup is still listed, the client reads them from the error column
		status.Current.SetError(commandId, strings.Join(b.tablesWarnings, "\n"))
		results := buildInfoResults(sections)
		if len(results) == 1 {
			return setTablesResult(commandId, results[0])
		}
		return setTablesResult(commandId, results)
	}
	return printBackupSections(sections, format)
}

// setTablesResult stores the JSON of `tables` in the result of its status row
func setTablesResult(commandId int, result interface{}) error {
	data, err := json.Marshal(result)
	if err != nil {
		return errors.Wrap(err, "setTablesResult json.Marshal")
	}
	status.Current.SetResult(commandId, string(data))
	return nil
}

// GetTableRowsForLocalBackup returns per-table rows (db, table, size, parts, disks, skip)
// for a local backup, reading metadata from disk; intended for callers like the REST API.
// When printAll is false, tables matching skip_tables are filtered out.
func (b *Backuper) GetTableRowsForLocalBackup(ctx context.Context, backupName, tablePattern string, printAll, listParts, listPartitions bool) ([]TableRow, error) {
	if err := b.ch.Connect(); err != nil {
		return nil, errors.Wrap(err, "can't connect to clickhouse")
	}
	defer b.ch.Close()
	rows, err := b.collectTablesFromLocalBackup(ctx, backupName, tablePattern, listParts, listPartitions)
	if err != nil {
		return nil, err
	}
	if printAll {
		return rows, nil
	}
	return filterSkippedRows(rows), nil
}

// GetTableRowsForLive returns per-table rows for the live ClickHouse server, optionally
// including the parts/partitions breakdown from `system.parts` (see collectTablesFromLive);
// intended for callers like the REST API. When printAll is false, tables matching skip_tables
// are filtered out.
func (b *Backuper) GetTableRowsForLive(ctx context.Context, tablePattern string, printAll, listParts, listPartitions bool) ([]TableRow, error) {
	if err := b.ch.Connect(); err != nil {
		return nil, errors.Wrap(err, "can't connect to clickhouse")
	}
	defer b.ch.Close()
	rows, err := b.collectTablesFromLive(ctx, tablePattern, listParts, listPartitions)
	if err != nil {
		return nil, err
	}
	if printAll {
		return rows, nil
	}
	return filterSkippedRows(rows), nil
}

// GetTableRowsForRemoteBackup returns per-table rows (db, table, size, parts, disks, skip)
// for a remote backup, downloading per-table metadata; intended for callers like the REST API.
// When printAll is false, tables matching skip_tables are filtered out.
func (b *Backuper) GetTableRowsForRemoteBackup(ctx context.Context, backupName, tablePattern string, printAll, listParts, listPartitions bool) ([]TableRow, error) {
	if err := b.ch.Connect(); err != nil {
		return nil, errors.Wrap(err, "can't connect to clickhouse")
	}
	defer b.ch.Close()
	rows, err := b.collectTablesFromRemoteBackup(ctx, backupName, tablePattern, listParts, listPartitions)
	if err != nil {
		return nil, err
	}
	if printAll {
		return rows, nil
	}
	return filterSkippedRows(rows), nil
}

func filterSkippedRows(rows []TableRow) []TableRow {
	out := rows[:0]
	for _, r := range rows {
		if !r.Skip {
			out = append(out, r)
		}
	}
	return out
}

func (b *Backuper) collectTablesFromLive(ctx context.Context, tablePattern string, listParts, listPartitions bool) ([]TableRow, error) {
	allTables, err := b.GetTables(ctx, tablePattern)
	if err != nil {
		return nil, errors.Wrap(err, "collectTablesFromLive GetTables")
	}
	disks, err := b.ch.GetDisks(ctx, false)
	if err != nil {
		return nil, errors.Wrap(err, "collectTablesFromLive GetDisks")
	}
	rows := make([]TableRow, 0, len(allTables))
	for _, table := range allTables {
		var tableDisks []string
		disksByPaths, err := clickhouse.GetDisksByPaths(disks, table.DataPaths)
		if err != nil {
			return nil, errors.Wrap(err, "collectTablesFromLive GetDisksByPaths")
		}
		for disk := range disksByPaths {
			tableDisks = append(tableDisks, disk)
		}
		sort.Strings(tableDisks)
		row := TableRow{
			Database:   table.Database,
			Table:      table.Name,
			Engine:     table.Engine,
			TotalBytes: table.TotalBytes,
			Size:       utils.FormatBytes(table.TotalBytes),
			Disks:      tableDisks,
			DisksStr:   strings.Join(tableDisks, ","),
			Skip:       table.Skip,
			BackupType: string(table.BackupType),
		}
		if listParts {
			partRows, err := b.collectPartsForTable(ctx, table.Database, table.Name)
			if err != nil {
				log.Warn().Str("table", fmt.Sprintf("%s.%s", table.Database, table.Name)).Err(err).Msg("can't list parts")
			} else {
				row.PartsList = partRows
			}
		}
		if listPartitions {
			partitionRows, err := b.collectPartitionsForTable(ctx, table.Database, table.Name)
			if err != nil {
				log.Warn().Str("table", fmt.Sprintf("%s.%s", table.Database, table.Name)).Err(err).Msg("can't list partitions")
			} else {
				row.Partitions = partitionRows
			}
		}
		rows = append(rows, row)
	}
	return rows, nil
}

// collectPartsForTable returns every active physical part of a live table from `system.parts`.
func (b *Backuper) collectPartsForTable(ctx context.Context, database, table string) ([]PartRow, error) {
	var result []struct {
		Name        string `ch:"name"`
		PartitionID string `ch:"partition_id"`
		TotalBytes  uint64 `ch:"total_bytes"`
	}
	query := fmt.Sprintf(
		"SELECT name, partition_id, bytes_on_disk AS total_bytes FROM `system`.`parts` WHERE active AND database='%s' AND table='%s' ORDER BY name",
		database, table,
	)
	if err := b.ch.SelectContext(ctx, &result, query); err != nil {
		return nil, errors.Wrapf(err, "collectPartsForTable %s.%s", database, table)
	}
	rows := make([]PartRow, 0, len(result))
	for _, r := range result {
		rows = append(rows, PartRow{
			Name:        r.Name,
			PartitionID: r.PartitionID,
			TotalBytes:  r.TotalBytes,
			Size:        utils.FormatBytes(r.TotalBytes),
		})
	}
	return rows, nil
}

// collectPartitionsForTable returns the distinct partitions of a live table from `system.parts`
// (active parts only), grouped by partition_id.
func (b *Backuper) collectPartitionsForTable(ctx context.Context, database, table string) ([]PartitionRow, error) {
	var result []struct {
		PartitionID string `ch:"partition_id"`
		Partition   string `ch:"partition"`
		Parts       uint64 `ch:"parts"`
		TotalBytes  uint64 `ch:"total_bytes"`
	}
	query := fmt.Sprintf(
		"SELECT partition_id, partition, count() AS parts, sum(bytes_on_disk) AS total_bytes FROM `system`.`parts` WHERE active AND database='%s' AND table='%s' GROUP BY partition_id, partition ORDER BY partition_id",
		database, table,
	)
	if err := b.ch.SelectContext(ctx, &result, query); err != nil {
		return nil, errors.Wrapf(err, "collectPartitionsForTable %s.%s", database, table)
	}
	rows := make([]PartitionRow, 0, len(result))
	for _, r := range result {
		rows = append(rows, PartitionRow{
			PartitionID: r.PartitionID,
			Partition:   r.Partition,
			Parts:       int(r.Parts),
			TotalBytes:  r.TotalBytes,
			Size:        utils.FormatBytes(r.TotalBytes),
		})
	}
	return rows, nil
}

func (b *Backuper) collectTablesFromLocalBackup(ctx context.Context, backupName, tablePattern string, listParts, listPartitions bool) ([]TableRow, error) {
	localBackup, disks, err := b.getLocalBackup(ctx, backupName, nil)
	if err != nil {
		return nil, errors.Wrap(err, "collectTablesFromLocalBackup getLocalBackup")
	}
	if b.DefaultDataPath == "" {
		if b.DefaultDataPath, err = b.ch.GetDefaultPath(disks); err != nil {
			return nil, errors.Wrap(err, "collectTablesFromLocalBackup GetDefaultPath")
		}
	}
	filtered := filterBackupTablesByPattern(localBackup.Tables, tablePattern)
	if len(filtered) == 0 && tablePattern != "" {
		b.tablesWarning(fmt.Sprintf("no tables matching pattern '%s' found in local backup '%s'", tablePattern, backupName))
	}
	// an embedded backup is stored where download puts it, https://github.com/Altinity/clickhouse-backup/issues/1671
	backupDir := path.Join(b.DefaultDataPath, "backup", backupName)
	if b.setEmbeddedBackupDataPathByTags(localBackup.Tags, disks) {
		backupDir = path.Join(b.EmbeddedBackupDataPath, backupName)
	}
	prefixes := []string{""}
	if localBackup.EmbeddedCluster() != "" {
		if prefixes, err = localEmbeddedClusterPrefixes(backupDir); err != nil {
			return nil, errors.Wrap(err, "collectTablesFromLocalBackup")
		}
		if len(prefixes) == 0 {
			b.tablesWarning(fmt.Sprintf("no shards/N/replicas/M found in local embedded ON CLUSTER backup '%s'", backupName))
		}
	}
	readTableMetadata := func(prefix string, t metadata.TableTitle) (*metadata.TableMetadata, error, error) {
		tmFile := path.Join(backupDir, prefix, "metadata", common.TablePathEncode(t.Database), fmt.Sprintf("%s.json", common.TablePathEncode(t.Table)))
		var tm metadata.TableMetadata
		if _, err := tm.Load(tmFile); err != nil {
			return nil, errors.Wrap(err, "can't load table metadata, skipping size/parts"), nil
		}
		return &tm, nil, nil
	}
	var readManifest func() (io.ReadCloser, error)
	if localBackup.EmbeddedCluster() != "" {
		readManifest = func() (io.ReadCloser, error) {
			return os.Open(path.Join(backupDir, embeddedManifestFileName))
		}
	}
	rows, err := b.collectTablesFromBackupMetadata(ctx, filtered, prefixes, listParts, listPartitions, readTableMetadata, readManifest)
	if err != nil {
		return nil, errors.Wrap(err, "collectTablesFromLocalBackup")
	}
	return rows, nil
}

func (b *Backuper) collectTablesFromRemoteBackup(ctx context.Context, backupName, tablePattern string, listParts, listPartitions bool) ([]TableRow, error) {
	if b.cfg.General.RemoteStorage == "none" || b.cfg.General.RemoteStorage == "custom" {
		return nil, errors.New("`tables --remote-backup` does not support `none` and `custom` remote storage")
	}
	ownDst := false
	if b.dst == nil {
		bd, err := storage.NewBackupDestination(ctx, b.cfg, b.ch, "")
		if err != nil {
			return nil, errors.Wrap(err, "collectTablesFromRemoteBackup NewBackupDestination")
		}
		if err := bd.Connect(ctx); err != nil {
			return nil, errors.Wrap(err, "can't connect to remote storage")
		}
		b.dst = bd
		ownDst = true
	}
	defer func() {
		if ownDst {
			if err := b.dst.Close(ctx); err != nil {
				log.Warn().Msgf("can't close BackupDestination error: %v", err)
			}
			b.dst = nil
		}
	}()

	backupList, err := b.dst.BackupList(ctx, true, backupName, b.cfg.CAS.SkipPrefixes())
	if err != nil {
		return nil, errors.Wrap(err, "collectTablesFromRemoteBackup BackupList")
	}
	var remoteBackupMeta *storage.Backup
	for i := range backupList {
		if backupList[i].BackupName == backupName {
			remoteBackupMeta = &backupList[i]
			break
		}
	}
	if remoteBackupMeta == nil {
		return nil, errors.Errorf("backup '%s' not found on remote storage", backupName)
	}

	filtered := filterBackupTablesByPattern(remoteBackupMeta.Tables, tablePattern)
	if len(filtered) == 0 && tablePattern != "" {
		b.tablesWarning(fmt.Sprintf("no tables matching pattern '%s' found in remote backup '%s'", tablePattern, backupName))
	}
	prefixes := []string{""}
	if remoteBackupMeta.EmbeddedCluster() != "" {
		if prefixes, err = b.remoteEmbeddedClusterPrefixes(ctx, backupName); err != nil {
			return nil, errors.Wrap(err, "collectTablesFromRemoteBackup")
		}
		if len(prefixes) == 0 {
			b.tablesWarning(fmt.Sprintf("no shards/N/replicas/M found in remote embedded ON CLUSTER backup '%s'", backupName))
		}
	}
	readTableMetadata := func(prefix string, t metadata.TableTitle) (*metadata.TableMetadata, error, error) {
		tmPath := remoteTableMetadataJSON(backupName, prefix, t.Database, t.Table)
		tmReader, err := b.dst.GetFileReader(ctx, tmPath)
		if err != nil {
			return nil, errors.Wrap(err, "can't read remote table metadata, skipping size/parts"), nil
		}
		data, readErr := io.ReadAll(tmReader)
		if closeErr := tmReader.Close(); closeErr != nil {
			log.Warn().Err(closeErr).Str("path", tmPath).Msg("can't close reader")
		}
		if readErr != nil {
			return nil, nil, errors.Wrapf(readErr, "io.ReadAll(%s)", tmPath)
		}
		var tm metadata.TableMetadata
		if jsonErr := json.Unmarshal(data, &tm); jsonErr != nil {
			return nil, errors.Wrap(jsonErr, "can't unmarshal remote table metadata, skipping size/parts"), nil
		}
		return &tm, nil, nil
	}
	var readManifest func() (io.ReadCloser, error)
	if remoteBackupMeta.EmbeddedCluster() != "" {
		readManifest = func() (io.ReadCloser, error) {
			return b.remoteEmbeddedManifestReader(ctx, backupName)
		}
	}
	rows, err := b.collectTablesFromBackupMetadata(ctx, filtered, prefixes, listParts, listPartitions, readTableMetadata, readManifest)
	if err != nil {
		return nil, errors.Wrap(err, "collectTablesFromRemoteBackup")
	}
	return rows, nil
}

// collectTablesFromBackupMetadata reads the metadata of each table from the first prefix of the backup where it exists,
// "" for the flat layout, shards/N/replicas/M of every node for an embedded ON CLUSTER backup.
// readTableMetadata returns a warning when the metadata of the table can't be read under one prefix, e.g. a partially
// downloaded backup, the table is listed anyway, and an error when `tables` shall fail.
// readManifest is set for an embedded ON CLUSTER backup, the parts and sizes of its per node metadata come from the listing
// of physical files, which BACKUP ON CLUSTER stores only once for all replicas and even for different tables with the same
// content, so they are replaced with the logical parts of the .backup manifest, see applyEmbeddedClusterManifest
func (b *Backuper) collectTablesFromBackupMetadata(ctx context.Context, filtered []metadata.TableTitle, prefixes []string, listParts, listPartitions bool, readTableMetadata func(prefix string, t metadata.TableTitle) (*metadata.TableMetadata, error, error), readManifest func() (io.ReadCloser, error)) ([]TableRow, error) {
	rows := make([]TableRow, 0, len(filtered))
	tables := make(ListOfTables, 0, len(filtered))
	for _, t := range filtered {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
		}
		var tm *metadata.TableMetadata
		for _, prefix := range prefixes {
			prefixTM, warning, err := readTableMetadata(prefix, t)
			if err != nil {
				return nil, err
			}
			if warning != nil {
				location := fmt.Sprintf("%s.%s", t.Database, t.Table)
				if prefix != "" {
					location += " (" + prefix + ")"
				}
				b.tablesWarning(fmt.Sprintf("%s: %v", location, warning))
				continue
			}
			tm = prefixTM
			break
		}
		if tm == nil {
			rows = append(rows, b.tableRowWithoutMetadata(t))
			continue
		}
		tables = append(tables, tm)
		rows = append(rows, b.tableRowFromMetadata(t, tm, listParts, listPartitions))
	}
	if err := b.setReplicatedRowsSharded(ctx, rows, tables); err != nil {
		return nil, err
	}
	if readManifest != nil && len(tables) > 0 {
		if err := b.applyEmbeddedClusterManifest(rows, tables, listParts, listPartitions, readManifest); err != nil {
			return nil, err
		}
	}
	return rows, nil
}

// embeddedManifestPartFileRE matches a file of a part in the .backup manifest of an ON CLUSTER backup,
// shards/<shard>/replicas/<replica>/data/<database>/<table>/<part>/<file>
var embeddedManifestPartFileRE = regexp.MustCompile(`^shards/([^/]+)/replicas/([^/]+)/data/([^/]+)/([^/]+)/([^/]+)/`)

// embeddedClusterPart is one part of a table in the folder of one node of an ON CLUSTER backup
type embeddedClusterPart struct {
	shard, replica, part string
}

// readEmbeddedClusterParts returns the logical size of every part of every node from the .backup manifest,
// the key is "<database>/<table>" encoded as in the backup paths, only tableDirs are kept.
// <size> is the logical size, a file stored once for several replicas or tables is listed under each of them
func readEmbeddedClusterParts(r io.Reader, tableDirs map[string]struct{}) (map[string]map[embeddedClusterPart]uint64, error) {
	result := map[string]map[embeddedClusterPart]uint64{}
	decoder := xml.NewDecoder(r)
	for {
		token, err := decoder.Token()
		if err == io.EOF {
			return result, nil
		}
		if err != nil {
			return nil, errors.WithStack(err)
		}
		start, isStart := token.(xml.StartElement)
		if !isStart || start.Name.Local != "file" {
			continue
		}
		var file struct {
			Name string `xml:"name"`
			Size uint64 `xml:"size"`
		}
		if err = decoder.DecodeElement(&file, &start); err != nil {
			return nil, errors.WithStack(err)
		}
		m := embeddedManifestPartFileRE.FindStringSubmatch(strings.TrimSpace(file.Name))
		// mutations/ of MergeTree is next to the parts, restore skips it too, see MergeTreeData::restorePartsFromBackup
		if m == nil || m[5] == "mutations" {
			continue
		}
		tableDir := m[3] + "/" + m[4]
		if _, isNeeded := tableDirs[tableDir]; !isNeeded {
			continue
		}
		if result[tableDir] == nil {
			result[tableDir] = map[embeddedClusterPart]uint64{}
		}
		result[tableDir][embeddedClusterPart{shard: m[1], replica: m[2], part: m[5]}] += file.Size
	}
}

// embeddedClusterLogicalParts returns the parts of a table in an ON CLUSTER backup counted the way RESTORE ON CLUSTER
// inserts them: BACKUP ON CLUSTER lists every part of a Replicated* table in the folders of all replicas of its zookeeper path
// and one replica inserts it on restore, so a part is counted once per shard for a sharded table and once for the cluster
// for a non-sharded one, see BackupCoordinationReplicatedTables, other engines have own data on every node.
// sharded is nil for the tables which aren't Replicated*
func embeddedClusterLogicalParts(nodeParts map[embeddedClusterPart]uint64, sharded *bool) []metadata.Part {
	keys := make([]embeddedClusterPart, 0, len(nodeParts))
	for p := range nodeParts {
		keys = append(keys, p)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].shard != keys[j].shard {
			return keys[i].shard < keys[j].shard
		}
		if keys[i].replica != keys[j].replica {
			return keys[i].replica < keys[j].replica
		}
		return keys[i].part < keys[j].part
	})
	seen := map[embeddedClusterPart]struct{}{}
	parts := make([]metadata.Part, 0, len(keys))
	for _, p := range keys {
		logical := p
		if sharded != nil {
			logical.replica = ""
			if !*sharded {
				logical.shard = ""
			}
		}
		if _, isSeen := seen[logical]; isSeen {
			continue
		}
		seen[logical] = struct{}{}
		parts = append(parts, metadata.Part{Name: p.part, Size: nodeParts[p]})
	}
	return parts
}

// applyEmbeddedClusterManifest replaces the parts and sizes of the tables of an embedded ON CLUSTER backup with the logical
// parts from the .backup manifest, when it can't be read the rows are listed without parts and sizes and a warning
func (b *Backuper) applyEmbeddedClusterManifest(rows []TableRow, tables ListOfTables, listParts, listPartitions bool, readManifest func() (io.ReadCloser, error)) error {
	tableDirs := make(map[string]struct{}, len(tables))
	for _, tm := range tables {
		tableDirs[common.TablePathEncode(tm.Database)+"/"+common.TablePathEncode(tm.Table)] = struct{}{}
	}
	var manifestParts map[string]map[embeddedClusterPart]uint64
	reader, err := readManifest()
	if err == nil {
		manifestParts, err = readEmbeddedClusterParts(reader, tableDirs)
		if closeErr := reader.Close(); closeErr != nil {
			log.Warn().Err(closeErr).Msgf("can't close %s", embeddedManifestFileName)
		}
	}
	if err != nil {
		b.tablesWarning(fmt.Sprintf("can't read %s of embedded ON CLUSTER backup, skipping size/parts: %v", embeddedManifestFileName, err))
	}
	byTitle := make(map[metadata.TableTitle]*metadata.TableMetadata, len(tables))
	for _, tm := range tables {
		byTitle[metadata.TableTitle{Database: tm.Database, Table: tm.Table}] = tm
	}
	for i := range rows {
		tm, exists := byTitle[metadata.TableTitle{Database: rows[i].Database, Table: rows[i].Table}]
		if !exists {
			continue
		}
		// every node of the backup has one disk in its parts, the embedded backup disk or "default" for BACKUP to URL
		disk := "default"
		for d := range tm.Parts {
			disk = d
		}
		parts := embeddedClusterLogicalParts(manifestParts[common.TablePathEncode(tm.Database)+"/"+common.TablePathEncode(tm.Table)], rows[i].Sharded)
		totalBytes := uint64(0)
		for _, p := range parts {
			totalBytes += p.Size
		}
		tm.Parts = map[string][]metadata.Part{}
		tm.Size = map[string]int64{}
		tm.TotalBytes = 0
		if len(parts) > 0 {
			tm.Parts[disk] = parts
			tm.Size[disk] = int64(totalBytes)
			tm.TotalBytes = totalBytes
		}
		sharded := rows[i].Sharded
		rows[i] = b.tableRowFromMetadata(metadata.TableTitle{Database: rows[i].Database, Table: rows[i].Table}, tm, listParts, listPartitions)
		rows[i].Sharded = sharded
	}
	return nil
}

// remoteEmbeddedManifestReader opens the .backup manifest of a remote embedded backup, it is next to metadata.json when
// the backup was uploaded from embedded_backup_disk and under object_disk_path when BACKUP wrote it to the remote storage
func (b *Backuper) remoteEmbeddedManifestReader(ctx context.Context, backupName string) (io.ReadCloser, error) {
	reader, err := b.dst.GetFileReader(ctx, path.Join(backupName, embeddedManifestFileName))
	if err == nil || !storage.IsNotFoundErr(err) {
		return reader, err
	}
	objectDiskPath, objectDiskErr := b.getObjectDiskPath()
	if objectDiskErr != nil {
		return nil, err
	}
	return b.dst.GetFileReaderAbsolute(ctx, path.Join(objectDiskPath, backupName, embeddedManifestFileName))
}

// localEmbeddedClusterPrefixes returns shards/N/replicas/M of every node found in a local embedded ON CLUSTER backup
func localEmbeddedClusterPrefixes(backupDir string) ([]string, error) {
	dirs, err := filepath.Glob(path.Join(backupDir, "shards", "*", "replicas", "*"))
	if err != nil {
		return nil, errors.Wrapf(err, "can't list shards/N/replicas/M in %s", backupDir)
	}
	prefixes := make([]string, 0, len(dirs))
	for _, dir := range dirs {
		prefix, err := filepath.Rel(backupDir, dir)
		if err != nil {
			return nil, errors.Wrapf(err, "filepath.Rel(%s, %s)", backupDir, dir)
		}
		prefixes = append(prefixes, filepath.ToSlash(prefix))
	}
	return prefixes, nil
}

// remoteEmbeddedClusterPrefixes returns shards/N/replicas/M of every node of a remote embedded ON CLUSTER backup
func (b *Backuper) remoteEmbeddedClusterPrefixes(ctx context.Context, backupName string) ([]string, error) {
	shards, err := b.remoteSubDirs(ctx, path.Join(backupName, "shards"))
	if err != nil {
		return nil, err
	}
	var prefixes []string
	for _, shard := range shards {
		replicas, err := b.remoteSubDirs(ctx, path.Join(backupName, "shards", shard, "replicas"))
		if err != nil {
			return nil, err
		}
		for _, replica := range replicas {
			prefixes = append(prefixes, path.Join("shards", shard, "replicas", replica))
		}
	}
	return prefixes, nil
}

// remoteSubDirs returns the sorted names of the direct children of a remote directory
func (b *Backuper) remoteSubDirs(ctx context.Context, dir string) ([]string, error) {
	seen := map[string]struct{}{}
	err := b.dst.Walk(ctx, dir+"/", false, func(_ context.Context, f storage.RemoteFile) error {
		// non-recursive Walk emits names that may have a leading "/" (S3) and/or trailing "/" (CommonPrefix)
		name := strings.Trim(f.Name(), "/")
		if name != "" && !strings.Contains(name, "/") {
			seen[name] = struct{}{}
		}
		return nil
	})
	if err != nil {
		return nil, errors.Wrapf(err, "can't list %s", dir)
	}
	names := make([]string, 0, len(seen))
	for name := range seen {
		names = append(names, name)
	}
	sort.Strings(names)
	return names, nil
}

// tablesWarning logs a warning of `tables` and keeps it for the error column of the status row
func (b *Backuper) tablesWarning(msg string) {
	log.Warn().Msg(msg)
	b.tablesWarnings = append(b.tablesWarnings, msg)
}

// tableRowWithoutMetadata is the row of a backup table whose metadata can't be read, e.g. a partially downloaded backup,
// the table is still listed, without size, parts and engine
func (b *Backuper) tableRowWithoutMetadata(t metadata.TableTitle) TableRow {
	tableName := fmt.Sprintf("%s.%s", t.Database, t.Table)
	return TableRow{Database: t.Database, Table: t.Table, Engine: "unknown", Disks: []string{}, Skip: b.shouldSkipByTableName(tableName) || IsInformationSchema(t.Database)}
}

// tableRowFromMetadata builds a TableRow from a backup's TableMetadata. listParts/listPartitions
// derive their breakdown from each part's name (the `_`-delimited prefix is the partition_id,
// same convention as filesystemhelper.IsPartInPartition) - the human-readable partition value
// and per-partition/per-part size aren't stored in backup metadata, so those fields stay
// empty/zero.
func (b *Backuper) tableRowFromMetadata(t metadata.TableTitle, tm *metadata.TableMetadata, listParts, listPartitions bool) TableRow {
	tableName := fmt.Sprintf("%s.%s", t.Database, t.Table)
	disks := []string{}
	for disk := range tm.Size {
		disks = append(disks, disk)
	}
	sort.Strings(disks)
	partCount := 0
	for _, parts := range tm.Parts {
		partCount += len(parts)
	}
	row := TableRow{
		Database:   t.Database,
		Table:      t.Table,
		Engine:     tableEngineFromQuery(tm.Query),
		TotalBytes: tm.TotalBytes,
		Size:       utils.FormatBytes(tm.TotalBytes),
		Parts:      partCount,
		Disks:      disks,
		DisksStr:   strings.Join(disks, ","),
		Skip:       IsInformationSchema(t.Database) || b.shouldSkipByTableName(tableName),
	}
	if listParts {
		row.PartsList = partsListFromMetadata(tm)
	}
	if listPartitions {
		row.Partitions = partitionsFromMetadata(tm)
	}
	return row
}

// createViewKindRE matches the CREATE/ATTACH statement of objects without `ENGINE =` clause of their own,
// a materialized view may have `ENGINE =` of its inner table, so the object kind is checked first
var createViewKindRE = regexp.MustCompile(`(?is)^\s*(?:CREATE|ATTACH)\s+(?:OR\s+REPLACE\s+)?(?:TEMPORARY\s+)?(MATERIALIZED\s+VIEW|LIVE\s+VIEW|WINDOW\s+VIEW|VIEW|DICTIONARY)\b`)

var tableEngineRE = regexp.MustCompile(`(?i)\bENGINE\s*=\s*(\w+)`)

var createViewKindEngines = map[string]string{
	"MATERIALIZED VIEW": "MaterializedView",
	"LIVE VIEW":         "LiveView",
	"WINDOW VIEW":       "WindowView",
	"VIEW":              "View",
	"DICTIONARY":        "Dictionary",
}

// tableEngineFromQuery returns the engine name of a backup table from its CREATE query, the same value as system.tables.engine,
// "unknown" when the query has no engine, e.g. `CREATE TABLE t AS other_table`
func tableEngineFromQuery(query string) string {
	if m := createViewKindRE.FindStringSubmatch(query); m != nil {
		return createViewKindEngines[strings.ToUpper(strings.Join(strings.Fields(m[1]), " "))]
	}
	if m := tableEngineRE.FindStringSubmatch(query); m != nil {
		return m[1]
	}
	return "unknown"
}

// partsListFromMetadata lists every part stored in a backup's TableMetadata, deriving each
// part's partition_id from the `_`-delimited prefix of its name.
func partsListFromMetadata(tm *metadata.TableMetadata) []PartRow {
	var rows []PartRow
	for _, parts := range tm.Parts {
		for _, part := range parts {
			partitionId, _, _ := strings.Cut(part.Name, "_")
			rows = append(rows, PartRow{Name: part.Name, PartitionID: partitionId})
		}
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].Name < rows[j].Name })
	return rows
}

// partitionsFromMetadata derives a partition_id -> parts-count breakdown from a backup's
// TableMetadata, by splitting each part's name on its first '_' (the partition_id prefix).
func partitionsFromMetadata(tm *metadata.TableMetadata) []PartitionRow {
	counts := map[string]int{}
	for _, parts := range tm.Parts {
		for _, part := range parts {
			partitionId, _, _ := strings.Cut(part.Name, "_")
			counts[partitionId]++
		}
	}
	ids := make([]string, 0, len(counts))
	for id := range counts {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	rows := make([]PartitionRow, 0, len(ids))
	for _, id := range ids {
		rows = append(rows, PartitionRow{PartitionID: id, Parts: counts[id]})
	}
	return rows
}

// filterBackupTablesByPattern keeps only tables matching any comma-separated glob pattern.
// Empty pattern returns the input unchanged.
func filterBackupTablesByPattern(tables []metadata.TableTitle, tablePattern string) []metadata.TableTitle {
	if tablePattern == "" {
		return tables
	}
	patterns := strings.Split(tablePattern, ",")
	// https://github.com/Altinity/clickhouse-backup/issues/1091
	replacer := strings.NewReplacer("/", "_", `\`, "_")
	result := make([]metadata.TableTitle, 0, len(tables))
	for _, t := range tables {
		tableName := fmt.Sprintf("%s.%s", t.Database, t.Table)
		for _, p := range patterns {
			p = strings.Trim(p, " \t\r\n")
			if p == "*" {
				result = append(result, t)
				break
			}
			if matched, _ := filepath.Match(replacer.Replace(p), replacer.Replace(tableName)); matched {
				result = append(result, t)
				break
			}
		}
	}
	return result
}

// sortTableRows sorts rows by database.table for deterministic, human-friendly output.
func sortTableRows(rows []TableRow) {
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Database != rows[j].Database {
			return rows[i].Database < rows[j].Database
		}
		return rows[i].Table < rows[j].Table
	})
}

// textFlags renders the FLAGS column of the text format: skip or the backup type, and sharded/non-sharded
// of Replicated* tables of a backup, https://github.com/Altinity/clickhouse-backup/issues/1688
func textFlags(r TableRow) string {
	var flags []string
	if r.Skip {
		flags = append(flags, "skip")
	} else if r.BackupType != "" {
		flags = append(flags, r.BackupType)
	}
	if r.Sharded != nil {
		if *r.Sharded {
			flags = append(flags, "sharded")
		} else {
			flags = append(flags, "non-sharded")
		}
	}
	return strings.Join(flags, ",")
}

// printLiveTableRows renders rows from the live ClickHouse server (no backup header / TOTAL).
func printLiveTableRows(rows []TableRow, format string) error {
	switch format {
	case "json":
		data, err := json.Marshal(rows)
		if err != nil {
			return errors.Wrap(err, "printLiveTableRows json.Marshal")
		}
		fmt.Println(string(data))
		return nil
	case "yaml":
		data, err := yaml.Marshal(rows)
		if err != nil {
			return errors.Wrap(err, "printLiveTableRows yaml.Marshal")
		}
		fmt.Print(string(data))
		return nil
	case "csv":
		gocsv.SetCSVWriter(gocsv.DefaultCSVWriter)
		s, err := gocsv.MarshalString(rows)
		if err != nil {
			return errors.Wrap(err, "printLiveTableRows csv MarshalString")
		}
		fmt.Print(s)
		return nil
	case "tsv":
		gocsv.SetCSVWriter(func(out io.Writer) *gocsv.SafeCSVWriter {
			writer := gocsv.NewSafeCSVWriter(csv.NewWriter(out))
			writer.Comma = '\t'
			return writer
		})
		s, err := gocsv.MarshalString(rows)
		if err != nil {
			return errors.Wrap(err, "printLiveTableRows tsv MarshalString")
		}
		fmt.Print(s)
		return nil
	case "text", "":
		w, flush := newStdoutTabWriter(2)
		for _, r := range rows {
			if _, err := fmt.Fprintf(w, "%s.%s\t%s\t%s\t%d\t%s\t%s\n", r.Database, r.Table, r.Engine, r.Size, r.Parts, r.DisksStr, textFlags(r)); err != nil {
				log.Error().Msgf("printLiveTableRows Fprintf error: %v", err)
			}
			for _, p := range r.Partitions {
				if _, err := fmt.Fprintf(w, "  partition_id=%s\tpartition=%s\t%d parts\t%s\t\n", p.PartitionID, p.Partition, p.Parts, p.Size); err != nil {
					log.Error().Msgf("printLiveTableRows Fprintf error: %v", err)
				}
			}
			for _, part := range r.PartsList {
				if _, err := fmt.Fprintf(w, "  part=%s\tpartition_id=%s\t%s\t\t\n", part.Name, part.PartitionID, part.Size); err != nil {
					log.Error().Msgf("printLiveTableRows Fprintf error: %v", err)
				}
			}
		}
		return flush()
	}
	return errors.Errorf("unknown format '%s', use one of: text, json, yaml, csv, tsv", format)
}

// buildInfoResults transforms tableSections into the InfoResult projection (with totals
// computed from rendered rows).
func buildInfoResults(sections []tableSection) []InfoResult {
	results := make([]InfoResult, 0, len(sections))
	for _, s := range sections {
		var totalBytes uint64
		var totalParts int
		for _, r := range s.Rows {
			totalBytes += r.TotalBytes
			totalParts += r.Parts
		}
		results = append(results, InfoResult{
			BackupName:   s.BackupName,
			BackupType:   s.BackupType,
			TablePattern: s.TablePattern,
			TableCount:   len(s.Rows),
			TotalBytes:   totalBytes,
			TotalSize:    utils.FormatBytes(totalBytes),
			TotalParts:   totalParts,
			Tables:       s.Rows,
		})
	}
	return results
}

// printBackupSections renders one or more tableSection in the requested format.
// JSON/YAML get an InfoResult wrapper (single object for one section, array for several).
// CSV/TSV emit per-section blocks separated by a blank line.
// Text gets `Backup: <name> (type)` header, optional `Filter:` line, sorted rows, and a TOTAL line.
func printBackupSections(sections []tableSection, format string) error {
	for i := range sections {
		sortTableRows(sections[i].Rows)
	}
	switch format {
	case "json":
		results := buildInfoResults(sections)
		var data []byte
		var err error
		if len(results) == 1 {
			data, err = json.MarshalIndent(results[0], "", "  ")
		} else {
			data, err = json.MarshalIndent(results, "", "  ")
		}
		if err != nil {
			return errors.Wrap(err, "printBackupSections json.Marshal")
		}
		fmt.Println(string(data))
		return nil
	case "yaml":
		results := buildInfoResults(sections)
		var data []byte
		var err error
		if len(results) == 1 {
			data, err = yaml.Marshal(results[0])
		} else {
			data, err = yaml.Marshal(results)
		}
		if err != nil {
			return errors.Wrap(err, "printBackupSections yaml.Marshal")
		}
		fmt.Print(string(data))
		return nil
	case "csv":
		gocsv.SetCSVWriter(gocsv.DefaultCSVWriter)
		for i, s := range sections {
			if i > 0 {
				fmt.Println()
			}
			csvString, err := gocsv.MarshalString(s.Rows)
			if err != nil {
				return errors.Wrap(err, "printBackupSections csv MarshalString")
			}
			fmt.Print(csvString)
		}
		return nil
	case "tsv":
		gocsv.SetCSVWriter(func(out io.Writer) *gocsv.SafeCSVWriter {
			writer := gocsv.NewSafeCSVWriter(csv.NewWriter(out))
			writer.Comma = '\t'
			return writer
		})
		for i, s := range sections {
			if i > 0 {
				fmt.Println()
			}
			csvString, err := gocsv.MarshalString(s.Rows)
			if err != nil {
				return errors.Wrap(err, "printBackupSections tsv MarshalString")
			}
			fmt.Print(csvString)
		}
		return nil
	case "text", "":
		for i, s := range sections {
			if i > 0 {
				fmt.Println()
			}
			if err := renderTextSection(s); err != nil {
				return err
			}
		}
		return nil
	}
	return errors.Errorf("unknown format '%s', use one of: text, json, yaml, csv, tsv", format)
}

func renderTextSection(s tableSection) error {
	w, flush := newStdoutTabWriter(3)
	if _, err := fmt.Fprintf(w, "Backup:\t%s (%s)\n", s.BackupName, s.BackupType); err != nil {
		return err
	}
	if s.TablePattern != "" {
		if _, err := fmt.Fprintf(w, "Filter:\t%s\n", s.TablePattern); err != nil {
			return err
		}
	}
	if _, err := fmt.Fprintln(w); err != nil {
		return err
	}
	if len(s.Rows) == 0 {
		if _, err := fmt.Fprintln(w, "(no tables)"); err != nil {
			return err
		}
		return flush()
	}
	if _, err := fmt.Fprintln(w, "TABLE\tENGINE\tSIZE\tPARTS\tDISKS\tFLAGS"); err != nil {
		return err
	}
	if _, err := fmt.Fprintln(w, "-----\t------\t----\t-----\t-----\t-----"); err != nil {
		return err
	}
	var totalBytes uint64
	var totalParts int
	for _, r := range s.Rows {
		if _, err := fmt.Fprintf(w, "%s.%s\t%s\t%s\t%d\t%s\t%s\n", r.Database, r.Table, r.Engine, r.Size, r.Parts, r.DisksStr, textFlags(r)); err != nil {
			return err
		}
		totalBytes += r.TotalBytes
		totalParts += r.Parts
	}
	if _, err := fmt.Fprintln(w, "-----\t------\t----\t-----\t-----\t-----"); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "TOTAL (%d tables)\t\t%s\t%d\t\t\n", len(s.Rows), utils.FormatBytes(totalBytes), totalParts); err != nil {
		return err
	}
	return flush()
}
