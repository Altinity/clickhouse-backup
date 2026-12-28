package clickhouse

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Altinity/clickhouse-backup/v2/pkg/common"
	"github.com/Altinity/clickhouse-backup/v2/pkg/config"
	"github.com/Altinity/clickhouse-backup/v2/pkg/metadata"
	"github.com/Altinity/clickhouse-backup/v2/pkg/utils"
	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/antchfx/xmlquery"
	"github.com/eapache/go-resiliency/retrier"
	"github.com/pkg/errors"
	"github.com/ricochet2200/go-disk-usage/du"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
)

// ClickHouse - provide
type ClickHouse struct {
	Config              *config.ClickHouseConfig
	conn                driver.Conn
	ConnMutex           *sync.Mutex
	version             int
	IsOpen              bool
	BreakConnectOnError bool
	// ShutdownCtx stops the infinite reconnect loop when the process is asked to terminate,
	// otherwise a SIGTERM can't stop a command waiting for an unreachable ClickHouse
	ShutdownCtx context.Context
	// firstFreezeMu and firstFreezeDone serialize the first FREEZE query, see freezeQuery
	firstFreezeMu   sync.Mutex
	firstFreezeDone atomic.Bool
	// dropSizeSettingDenied - a settings profile doesn't allow max_table_size_to_drop in the query, see DropWithoutSizeLimit
	dropSizeSettingDenied atomic.Bool
}

// zerologSlogHandler adapts slog.Handler interface to write through zerolog.
// Used to bridge clickhouse-go v2 Logger (*slog.Logger) to zerolog.
type zerologSlogHandler struct {
	attrs []slog.Attr
}

func (h *zerologSlogHandler) Enabled(_ context.Context, level slog.Level) bool {
	return zerolog.GlobalLevel() <= slogToZerologLevel(level)
}

func (h *zerologSlogHandler) Handle(_ context.Context, record slog.Record) error {
	event := log.WithLevel(slogToZerologLevel(record.Level))
	for _, attr := range h.attrs {
		event = event.Str(attr.Key, attr.Value.String())
	}
	record.Attrs(func(attr slog.Attr) bool {
		event = event.Str(attr.Key, attr.Value.String())
		return true
	})
	event.Msg(record.Message)
	return nil
}

func (h *zerologSlogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &zerologSlogHandler{attrs: append(h.attrs, attrs...)}
}

func (h *zerologSlogHandler) WithGroup(_ string) slog.Handler {
	return h
}

func slogToZerologLevel(level slog.Level) zerolog.Level {
	switch {
	case level >= slog.LevelError:
		return zerolog.ErrorLevel
	case level >= slog.LevelWarn:
		return zerolog.WarnLevel
	case level >= slog.LevelInfo:
		return zerolog.InfoLevel
	default:
		return zerolog.DebugLevel
	}
}

func NewClickHouse(cfg *config.ClickHouseConfig) *ClickHouse {
	return &ClickHouse{
		Config:    cfg,
		ConnMutex: &sync.Mutex{},
	}
}

// Connect - establish connection to ClickHouse
func (ch *ClickHouse) Connect() error {
	ch.ConnMutex.Lock()
	defer ch.ConnMutex.Unlock()

	if ch.IsOpen {
		if err := ch.conn.Close(); err != nil {
			log.Error().Msgf("close previous connection error: %v", err)
		}
	}
	ch.IsOpen = false
	timeout, err := time.ParseDuration(ch.Config.Timeout)
	if err != nil {
		return errors.Wrap(err, "Connect: parse timeout")
	}

	//timeoutSeconds := fmt.Sprintf("%d", int(timeout.Seconds()))
	opt := &clickhouse.Options{
		Addr: []string{fmt.Sprintf("%s:%d", ch.Config.Host, ch.Config.Port)},
		Auth: clickhouse.Auth{
			Username: ch.Config.Username,
			Password: ch.Config.Password,
		},
		Settings: clickhouse.Settings{
			"connect_timeout":      int(timeout.Seconds()),
			"receive_timeout":      int(timeout.Seconds()),
			"send_timeout":         int(timeout.Seconds()),
			"http_send_timeout":    300,
			"http_receive_timeout": 300,
		},
		MaxOpenConns:    ch.Config.MaxConnections,
		ConnMaxLifetime: 0, // don't change it, it related to SYSTEM SHUTDOWN behavior for properly rebuild RBAC lists on 20.4-22.3
		// keep all MaxOpenConns idle, clickhouse-go default 5 closes extra connections on release and re-opens them on next concurrent burst
		MaxIdleConns: ch.Config.MaxConnections,
		DialTimeout:  timeout,
		ReadTimeout:  timeout,
	}

	if ch.Config.Debug {
		opt.Logger = slog.New(&zerologSlogHandler{})
	}

	if ch.Config.Secure {
		tlsConfig, err := utils.NewTLSConfig(ch.Config.TLSCa, ch.Config.TLSCert, ch.Config.TLSKey, ch.Config.SkipVerify, true)
		if err != nil {
			return errors.Wrap(err, "Connect: create TLS config")
		}
		opt.TLS = tlsConfig
	}
	if !ch.Config.LogSQLQueries {
		opt.Settings["log_queries"] = 0
	} else {
		opt.Settings["log_queries"] = 1
	}

	logLevel := zerolog.InfoLevel
	if !ch.Config.LogSQLQueries {
		logLevel = zerolog.DebugLevel
	}
	// infinite reconnect until success, fix https://github.com/Altinity/clickhouse-backup/issues/857
	for {
		for {
			ch.conn, err = clickhouse.Open(opt)
			if err == nil {
				break
			}
			if ch.BreakConnectOnError || ch.shutdownRequested() || strings.Contains(err.Error(), "FIPS 140-only") {
				return errors.WithStack(err)
			}
			log.Warn().Msgf("clickhouse connection: %s, sql.Open return error: %v, will wait 5 second to reconnect", fmt.Sprintf("tcp://%v:%v", ch.Config.Host, ch.Config.Port), err)
			ch.sleepBeforeReconnect()
		}
		err = ch.conn.Ping(context.Background())
		if err == nil {
			log.WithLevel(logLevel).Msgf("clickhouse connection success: %s", fmt.Sprintf("tcp://%v:%v", ch.Config.Host, ch.Config.Port))
			ch.IsOpen = true
			break
		}
		// Open creates a pool even when Ping fails. Close it before retrying or
		// returning so its drain goroutine and other resources are released.
		if closeErr := ch.conn.Close(); closeErr != nil {
			log.Warn().Msgf("can't close failed clickhouse connection: %v", closeErr)
		}
		ch.conn = nil
		if ch.BreakConnectOnError || ch.shutdownRequested() || strings.Contains(err.Error(), "FIPS 140-only") {
			return errors.WithStack(err)
		}
		log.Warn().Msgf("clickhouse connection ping: %s return error: %v, will wait 5 second to reconnect", fmt.Sprintf("tcp://%v:%v", ch.Config.Host, ch.Config.Port), err)
		ch.sleepBeforeReconnect()
	}

	return nil
}

// shutdownRequested reports whether the process was asked to terminate, the infinite reconnect
// of https://github.com/Altinity/clickhouse-backup/issues/857 must not outlive a SIGTERM
func (ch *ClickHouse) shutdownRequested() bool {
	return ch.ShutdownCtx != nil && ch.ShutdownCtx.Err() != nil
}

// sleepBeforeReconnect waits 5 seconds, or returns earlier when the process is asked to terminate
func (ch *ClickHouse) sleepBeforeReconnect() {
	if ch.ShutdownCtx == nil {
		time.Sleep(5 * time.Second)
		return
	}
	select {
	case <-ch.ShutdownCtx.Done():
	case <-time.After(5 * time.Second):
	}
}

// GetDisks - return data from system.disks table
func (ch *ClickHouse) GetDisks(ctx context.Context, enrich bool) ([]Disk, error) {
	version, err := ch.GetVersion(ctx)
	if err != nil {
		return nil, errors.Wrap(err, "GetDisks: get version")
	}
	var disks []Disk
	if version < 19015000 {
		disks, err = ch.getDisksFromSystemSettings(ctx)
	} else {
		disks, err = ch.getDisksFromSystemDisks(ctx)
	}
	if err != nil {
		return nil, errors.Wrap(err, "GetDisks: query disks")
	}
	for i := range disks {
		if disks[i].Name == ch.Config.EmbeddedBackupDisk {
			disks[i].IsBackup = true
		}
	}
	return resolveDiskPaths(disks, ch.Config.DiskMapping, enrich), nil
}

// resolveDiskPaths - rewrite `system.disks.path` to the absolute local path clickhouse-backup works with:
//   - an explicit `clickhouse.disk_mapping` entry always wins
//   - the path of a plain/plain_rewritable disk is a bucket key prefix (empty for a disk in the bucket root),
//     it is replaced by the pseudo local path `<default disk path>/disks/<disk name>/`
//   - clickhouse-server started with a relative `<path>` reports every local disk path relative to its working
//     directory, which is the `default` disk path, so `disk_mapping["default"]` resolves all of them,
//     fix https://github.com/Altinity/clickhouse-backup/issues/1121
//   - a relative path which can't be resolved is kept as is, `checkDisksConsistency` reports it with a hint;
//     failing here would break `tables`, `list` and RBAC lookups on setups with exotic or skipped disks
//
// the raw value stays available in `Disk.RawPath`, `normalizeDataPathsByDisks` applies the same substitution
// to `system.tables.data_paths`, so data paths and disk paths always agree
func resolveDiskPaths(disks []Disk, diskMapping map[string]string, enrich bool) []Disk {
	for i := range disks {
		disks[i].RawPath = disks[i].Path
	}
	dm := map[string]string{}
	maps.Copy(dm, diskMapping)
	// `default` is resolved first, its final path is the root for every other relative disk path
	defaultPath := "/var/lib/clickhouse"
	if p, ok := dm["default"]; ok {
		defaultPath = p
	}
	for i := range disks {
		if disks[i].Name == "default" {
			if p, ok := dm["default"]; ok {
				disks[i].Path = p
				delete(dm, "default")
			}
			defaultPath = disks[i].Path
			break
		}
	}
	serverRoot := ""
	if strings.HasPrefix(defaultPath, "/") {
		serverRoot = defaultPath
	}
	for i := range disks {
		if p, ok := dm[disks[i].Name]; ok {
			disks[i].Path = p
			delete(dm, disks[i].Name)
			continue
		}
		if strings.HasPrefix(disks[i].Path, "/") {
			continue
		}
		switch {
		case disks[i].Path == "" && !disks[i].IsPlain():
			// nothing to resolve, keeping it empty would make it a prefix of every table data path
		case disks[i].IsPlain():
			disks[i].Path = path.Join(defaultPath, "disks", disks[i].Name) + "/"
		case serverRoot != "":
			disks[i].Path = path.Join(serverRoot, disks[i].RawPath) + "/"
		}
	}
	// https://github.com/Altinity/clickhouse-backup/issues/676#issuecomment-1606547960
	if enrich {
		for k, v := range dm {
			disks = append(disks, Disk{
				Name: k,
				Path: v,
				Type: "local",
			})
		}
	}
	return disks
}

func (ch *ClickHouse) GetEmbeddedBackupPath(disks []Disk) (string, error) {
	if !ch.Config.UseEmbeddedBackupRestore || ch.Config.EmbeddedBackupDisk == "" {
		return "", nil
	}
	for _, d := range disks {
		if d.Name == ch.Config.EmbeddedBackupDisk {
			return d.Path, nil
		}
	}
	return "", errors.Errorf("%s not found in system.disks %v", ch.Config.EmbeddedBackupDisk, disks)
}

func (ch *ClickHouse) GetDefaultPath(disks []Disk) (string, error) {
	defaultPath := "/var/lib/clickhouse"
	for _, d := range disks {
		if d.Name == "default" {
			defaultPath = d.Path
			break
		}
	}
	return defaultPath, nil
}

func (ch *ClickHouse) getDisksFromSystemSettings(ctx context.Context) ([]Disk, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
		metadataPath, err := ch.getMetadataPath(ctx)
		if err != nil {
			return nil, errors.Wrap(err, "getDisksFromSystemSettings: get metadata path")
		}
		dataPathArray := strings.Split(metadataPath, "/")
		clickhouseData := path.Join(dataPathArray[:len(dataPathArray)-1]...)
		return []Disk{{
			Name:            "default",
			Path:            path.Join("/", clickhouseData),
			Type:            "local",
			FreeSpace:       du.NewDiskUsage(path.Join("/", clickhouseData)).Free(),
			TotalSpace:      du.NewDiskUsage(path.Join("/", clickhouseData)).Size(),
			StoragePolicies: []string{"default"},
		}}, nil
	}
}

// resolveServerRoot - the absolute directory a relative clickhouse-server path must be joined to, "" when
// rawPath is already absolute or the root is unknown. A server started with a relative `<path>` reports
// relative paths everywhere: `system.disks.path`, `system.tables.data_paths`, `system.databases.data_path`
// and `system.user_directories`. There is no SQL way to learn the server working directory, so
// `clickhouse.disk_mapping["default"]` is the only source for it, the same root resolveDiskPaths uses for the
// disks themselves. When it is unknown the caller keeps its previous behaviour and checkDisksConsistency
// reports the missing mapping, fix https://github.com/Altinity/clickhouse-backup/issues/1121
func (ch *ClickHouse) resolveServerRoot(rawPath string) string {
	serverRoot := ch.Config.DiskMapping["default"]
	if rawPath == "" || strings.HasPrefix(rawPath, "/") || !strings.HasPrefix(serverRoot, "/") {
		return ""
	}
	return serverRoot
}

func (ch *ClickHouse) getMetadataPath(ctx context.Context) (string, error) {
	var result []struct {
		MetadataPath string `ch:"metadata_path"`
	}
	tablesQuery := "SELECT metadata_path FROM system.tables WHERE database = 'system' AND metadata_path!='' LIMIT 1"
	databasesQuery := "SELECT data_path AS metadata_path FROM system.databases WHERE name = 'system' LIMIT 1"
	// ch.version could be still unknown here (`tables` command, API) or unavailable (no grant on system.build_options),
	// don't read ch.version directly https://github.com/Altinity/clickhouse-backup/issues/1537
	version, err := ch.GetVersion(ctx)
	if err != nil {
		return "", errors.Wrap(err, "getMetadataPath: get version")
	}
	query := tablesQuery
	// https://github.com/ClickHouse/ClickHouse/issues/76546
	if version >= 25000000 {
		query = databasesQuery
	}
	if err = ch.SelectContext(ctx, &result, query); err != nil {
		return "", errors.Wrap(err, "getMetadataPath: select metadata_path")
	}
	if len(result) == 0 {
		return "", errors.New("can't get metadata_path from system.tables or system.databases")
	}
	// 25.1+ returns relative metadata_path in system.tables, when version is unknown detect it by missing leading slash, https://github.com/Altinity/clickhouse-backup/issues/1537
	if query == tablesQuery && !strings.HasPrefix(result[0].MetadataPath, "/") {
		result = result[:0]
		if err = ch.SelectContext(ctx, &result, databasesQuery); err != nil {
			return "", errors.Wrap(err, "getMetadataPath: select data_path")
		}
		if len(result) == 0 {
			return "", errors.New("can't get data_path from system.databases")
		}
	}
	return metadataPathFromRaw(result[0].MetadataPath, ch.resolveServerRoot(result[0].MetadataPath)), nil
}

// metadataPathFromRaw - derive the clickhouse-server metadata directory from a raw
// `system.tables.metadata_path` / `system.databases.data_path` value,
// https://github.com/ClickHouse/ClickHouse/issues/76546. serverRoot is "" unless the raw value is relative
// and the root is known, see resolveServerRoot
func metadataPathFromRaw(rawMetadataPath, serverRoot string) string {
	parts := strings.Split(rawMetadataPath, "/")
	var metadataPath string
	switch {
	case strings.HasSuffix(rawMetadataPath, "/store/"):
		metadataPath = path.Join(path.Join(parts[:len(parts)-2]...), "metadata")
	case strings.Contains(rawMetadataPath, "/store/"):
		metadataPath = path.Join(path.Join(parts[:len(parts)-4]...), "metadata")
	default:
		metadataPath = path.Join(parts[:len(parts)-2]...)
	}
	// forcing a leading `/` on a relative path would point every path derived from it at the filesystem
	// root (`/preprocessed_configs`, `/access`, `/flags/force_drop_table`)
	if serverRoot != "" {
		return path.Join(serverRoot, metadataPath)
	}
	return path.Join("/", metadataPath)
}

// normalizeDiskMetadataType - `system.disks.metadata_type` contains enum names (`Local`, `Plain`, `PlainRewritable`),
// normalize lowered values to config-style spelling; when the column absent (old versions), infer from literal disk type
// the same way as ClickHouse RegisterDiskObjectStorage.cpp does
func normalizeDiskMetadataType(metadataType, diskType string) string {
	switch metadataType {
	case "plainrewritable":
		return "plain_rewritable"
	case "staticweb":
		return "web"
	case "":
		if strings.Contains(diskType, "plain") && strings.Contains(diskType, "rewritable") {
			return "plain_rewritable"
		}
		if strings.Contains(diskType, "plain") {
			return "plain"
		}
	}
	return metadataType
}

// diskAliases - the names of the `system.disks` rows collapsed into a disk without the name the disk is listed
// under, sorted, nil for a disk which is a single row, see Disk.Aliases
func diskAliases(diskName string, names []string) []string {
	var aliases []string
	for _, name := range names {
		if name != diskName && name != "" {
			aliases = append(aliases, name)
		}
	}
	sort.Strings(aliases)
	return aliases
}

// diskFieldsRow reports which columns system.disks and system.storage_policies have on
// the connected ClickHouse server: one row of the system.columns probe query. Every
// field counts the matching columns, 0 means the column is absent.
type diskFieldsRow struct {
	DiskTypePresent          uint64 `ch:"is_disk_type_present"`
	ObjectStorageTypePresent uint64 `ch:"is_object_storage_type_present"`
	MetadataTypePresent      uint64 `ch:"is_metadata_type_present"`
	FreeSpacePresent         uint64 `ch:"is_free_space_present"`
	StoragePolicyPresent     uint64 `ch:"is_storage_policy_present"`
	CachePathPresent         uint64 `ch:"is_cache_path_present"`
	IsEncryptedPresent       uint64 `ch:"is_encrypted_present"`
}

// diskSQLExpressions are the SQL fragments of the system.disks query.
type diskSQLExpressions struct {
	name, aliases, diskType, metadataType, freeSpace, totalSpace, storagePolicies, isEncrypted, groupBy, joinStoragePolicies string
}

// diskSQLExpressionsFor picks the SQL fragments of the system.disks query depending on
// the columns the server reports; a missing column falls back to a constant expression.
func diskSQLExpressionsFor(f diskFieldsRow) diskSQLExpressions {
	// disk name SQL: prefer the underlying (non-cache) disk name when cache disks are present.
	// Cache disks share the same metadata_path as the disk they wrap, so GROUP BY d.path collapses
	// them into one row. The underlying name is the one stored in the backup metadata and in the
	// remote paths, it must not depend on the server version. system.parts and
	// system.storage_policies report the pair under the underlying name (25.8) or under the cache
	// name (26.8), so the names of the cache wrappers are kept in Disk.Aliases. The cache_path
	// column (non-empty for cache disks) detects cache wrappers, since both cache and underlying
	// disks may report type='ObjectStorage' in modern ClickHouse versions.
	e := diskSQLExpressions{
		name:            "any(d.name)",
		aliases:         "groupUniqArray(d.name)",
		diskType:        "'local'",
		metadataType:    "''",
		freeSpace:       "toUInt64(0)",
		totalSpace:      "toUInt64(0)",
		storagePolicies: "['default']",
		isEncrypted:     "toUInt8(0)",
		// a plain/plain_rewritable disk reports a bucket key prefix instead of a local path and the prefix is
		// empty for a disk in the bucket root, d.path is not an identity for such disks, group them by name
		// to avoid collapsing several different plain disks into one row
		groupBy: "d.path, if(d.path='', d.name, '')",
	}
	if f.DiskTypePresent > 0 {
		e.diskType = "any(d.type)"
	}
	if f.CachePathPresent > 0 {
		e.name = "argMin(d.name, d.cache_path != '')"
		e.aliases = "groupUniqArrayIf(d.name, d.cache_path != '')"
	}
	if f.ObjectStorageTypePresent > 0 {
		e.diskType = "any(lower(if(d.type='ObjectStorage',d.object_storage_type,d.type)))"
	}
	// system.disks.metadata_type contains enum names such as Local, Plain, PlainRewritable
	if f.MetadataTypePresent > 0 {
		e.metadataType = "any(lower(d.metadata_type))"
	}
	// 22.9+ reports the underlying disk type for encrypted disks, older versions report type='encrypted'
	if f.IsEncryptedPresent > 0 {
		e.isEncrypted = "max(d.is_encrypted)"
	}
	if f.FreeSpacePresent > 0 {
		e.freeSpace = "min(d.free_space)"
		e.totalSpace = "min(d.total_space)"
	}
	if f.StoragePolicyPresent > 0 {
		e.storagePolicies = "groupUniqArray(s.policy_name)"
		// LEFT JOIN to allow disks which not have policy, https://github.com/Altinity/clickhouse-backup/issues/845
		e.joinStoragePolicies = " LEFT JOIN (SELECT policy_name, arrayJoin(disks) AS disk FROM system.storage_policies) AS s ON s.disk = d.name"
	}
	return e
}

func (ch *ClickHouse) getDisksFromSystemDisks(ctx context.Context) ([]Disk, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
		diskFields := make([]diskFieldsRow, 0)
		if err := ch.SelectContext(ctx, &diskFields,
			"SELECT countIf(name='type') AS is_disk_type_present, "+
				"countIf(name='object_storage_type') AS is_object_storage_type_present, "+
				"countIf(name='metadata_type') AS is_metadata_type_present, "+
				"countIf(name='free_space') AS is_free_space_present, "+
				"countIf(name='disks') AS is_storage_policy_present, "+
				"countIf(name='cache_path') AS is_cache_path_present, "+
				"countIf(name='is_encrypted') AS is_encrypted_present "+
				"FROM system.columns WHERE database='system' AND table IN ('disks','storage_policies') ",
		); err != nil {
			return nil, errors.Wrap(err, "getDisksFromSystemDisks: query disk fields")
		}
		var fields diskFieldsRow
		if len(diskFields) > 0 {
			fields = diskFields[0]
		}
		sql := diskSQLExpressionsFor(fields)
		var result []Disk
		query := fmt.Sprintf(
			"SELECT d.path AS path, %s AS name, %s AS aliases, %s AS type, %s AS metadata_type, %s AS free_space, %s AS total_space, %s AS storage_policies, %s AS is_encrypted "+
				"FROM system.disks AS d %s GROUP BY %s",
			sql.name, sql.aliases, sql.diskType, sql.metadataType, sql.freeSpace, sql.totalSpace, sql.storagePolicies, sql.isEncrypted, sql.joinStoragePolicies, sql.groupBy,
		)
		if err := ch.SelectContext(ctx, &result, query); err != nil {
			return nil, errors.Wrap(err, "getDisksFromSystemDisks: select disks")
		}
		for i := range result {
			result[i].MetadataType = normalizeDiskMetadataType(result[i].MetadataType, result[i].Type)
			result[i].Aliases = diskAliases(result[i].Name, result[i].Aliases)
		}
		return result, nil
	}
}

// Close - closing connection to ClickHouse
func (ch *ClickHouse) Close() {
	if ch.IsOpen {
		if err := ch.conn.Close(); err != nil {
			log.Warn().Msgf("can't close clickhouse connection: %v", err)
		}
	}
	if ch.Config.LogSQLQueries {
		log.Info().Msg("clickhouse connection closed")
	} else {
		log.Debug().Msg("clickhouse connection closed")
	}
	ch.IsOpen = false
}

// GetTables - return slice of all tables suitable for backup, MySQL and PostgresSQL database engine shall be skipped
func (ch *ClickHouse) GetTables(ctx context.Context, tablePattern string) ([]Table, error) {
	var err error
	settings := map[string]bool{
		"show_table_uuid_in_table_create_query_if_not_nil": false,
		"format_display_secrets_in_show_and_select":        false,
	}
	if settings, err = ch.CheckSettingsExists(ctx, settings); err != nil {
		return nil, errors.Wrap(err, "GetTables: check settings")
	}
	skipDatabases := make([]struct {
		Name string `ch:"name"`
	}, 0)
	// MaterializedPostgreSQL doesn't support FREEZE look https://github.com/Altinity/clickhouse-backup/issues/550 and https://github.com/ClickHouse/ClickHouse/issues/32902
	// DataLakeCatalog is read-only, we don't need these tables in metadata, look https://github.com/Altinity/clickhouse-backup/issues/1417
	if err = ch.SelectContext(ctx, &skipDatabases, "SELECT name FROM system.databases WHERE engine IN ('DataLakeCatalog','MySQL','PostgreSQL','MaterializedPostgreSQL')"); err != nil {
		return nil, errors.Wrap(err, "GetTables: select skip databases")
	}
	skipDatabaseNames := make([]string, len(skipDatabases))
	for i, s := range skipDatabases {
		skipDatabaseNames[i] = s.Name
	}
	isSystemTablesFieldPresent := make([]IsSystemTablesFieldPresent, 0)
	isFieldPresentSQL := `
		SELECT 
			countIf(name='data_path') is_data_path_present, 
			countIf(name='data_paths') is_data_paths_present, 
			countIf(name='uuid') is_uuid_present, 
			countIf(name='create_table_query') is_create_table_query_present, 
			countIf(name='total_bytes') is_total_bytes_present 
		FROM system.columns WHERE database='system' AND table='tables'
	`
	if err = ch.SelectContext(ctx, &isSystemTablesFieldPresent, isFieldPresentSQL); err != nil {
		return nil, errors.Wrap(err, "GetTables: check system.tables fields")
	}

	allTablesSQL := ch.prepareGetTablesSQL(tablePattern, skipDatabaseNames, ch.Config.SkipTableEngines, settings, isSystemTablesFieldPresent)
	tables := make([]Table, 0)
	if err = ch.SelectContext(ctx, &tables, allTablesSQL); err != nil {
		return nil, errors.Wrap(err, "GetTables: select tables")
	}
	for i := range tables {
		// https://github.com/Altinity/clickhouse-backup/issues/1091, https://github.com/Altinity/clickhouse-backup/issues/1151
		escapeReplacer := strings.NewReplacer(`\`, `\\`)
		escapeDb := escapeReplacer.Replace(tables[i].Database)
		escapeTable := escapeReplacer.Replace(tables[i].Name)
		tables[i].CreateTableQuery = strings.Replace(tables[i].CreateTableQuery, escapeDb, tables[i].Database, 1)
		tables[i].CreateTableQuery = strings.Replace(tables[i].CreateTableQuery, escapeTable, tables[i].Name, 1)
	}
	metadataPath, err := ch.getMetadataPath(ctx)
	if err != nil {
		return nil, errors.Wrap(err, "GetTables: get metadata path")
	}
	for i, t := range tables {
		for _, filter := range ch.Config.SkipTables {
			if matched, _ := filepath.Match(strings.Trim(filter, " \t\r\n"), fmt.Sprintf("%s.%s", t.Database, t.Name)); matched {
				t.Skip = true
				break
			}
		}
		if ch.Config.UseEmbeddedBackupRestore && (strings.HasPrefix(t.Name, ".inner_id.") /*|| strings.HasPrefix(t.Name, ".inner.")*/) {
			t.Skip = true
		}
		if slices.Contains(ch.Config.SkipTableEngines, t.Engine) {
			t.Skip = true
		}
		if t.Skip {
			tables[i] = t
			continue
		}
		tables[i] = ch.fixVariousVersions(ctx, t, metadataPath)
	}
	if len(tables) == 0 {
		return tables, nil
	}
	for i, table := range tables {
		if table.TotalBytes == 0 && !table.Skip && strings.HasSuffix(table.Engine, "Tree") {
			tables[i].TotalBytes = ch.getTableSizeFromParts(ctx, tables[i])
		}
	}
	// https://github.com/Altinity/clickhouse-backup/issues/613
	if !ch.Config.UseEmbeddedBackupRestore {
		if tables, err = ch.enrichTablesByInnerDependencies(ctx, tables, metadataPath, settings, isSystemTablesFieldPresent); err != nil {
			return nil, errors.Wrap(err, "GetTables: enrich inner dependencies")
		}
	}
	if err = ch.normalizeRelativeDataPaths(ctx, tables); err != nil {
		return nil, errors.Wrap(err, "GetTables: normalize relative data paths")
	}
	return tables, nil
}

// normalizeRelativeDataPaths - `system.tables.data_paths` are relative when the disk they live on reports
// a relative `system.disks.path`: the bucket key prefix of a plain/plain_rewritable disk, or any local disk
// of a clickhouse-server started with a relative `<path>`. Rewrite such data paths with the same
// RawPath -> Path substitution GetDisks applied to the disks themselves, so downstream code can both match
// a data path to its disk by prefix and derive the disk-root-relative logical path as
// TrimPrefix(dataPath, disk.Path)
func (ch *ClickHouse) normalizeRelativeDataPaths(ctx context.Context, tables []Table) error {
	hasRelative := false
	for i := range tables {
		for _, dataPath := range tables[i].DataPaths {
			if dataPath != "" && !strings.HasPrefix(dataPath, "/") {
				hasRelative = true
				break
			}
		}
		if hasRelative {
			break
		}
	}
	if !hasRelative {
		return nil
	}
	disks, err := ch.GetDisks(ctx, false)
	if err != nil {
		return errors.Wrap(err, "normalizeRelativeDataPaths: get disks")
	}
	normalizeDataPathsByDisks(tables, disks)
	return nil
}

// normalizeDataPathsByDisks - replace the relative disk prefix of every relative data path with the
// resolved `Disk.Path`, see normalizeRelativeDataPaths. Data paths of a disk whose relative path could
// not be resolved stay relative
func normalizeDataPathsByDisks(tables []Table, disks []Disk) {
	relativeDisks := make([]Disk, 0, len(disks))
	for _, d := range disks {
		if d.RawPath != "" && !strings.HasPrefix(d.RawPath, "/") {
			relativeDisks = append(relativeDisks, d)
		}
	}
	if len(relativeDisks) == 0 {
		return
	}
	// longest raw path first, so a data path resolves to the most specific disk prefix
	sort.Slice(relativeDisks, func(i, j int) bool { return len(relativeDisks[i].RawPath) > len(relativeDisks[j].RawPath) })
	for i := range tables {
		for j, dataPath := range tables[i].DataPaths {
			if dataPath == "" || strings.HasPrefix(dataPath, "/") {
				continue
			}
			for _, d := range relativeDisks {
				if !strings.HasPrefix(dataPath, d.RawPath) {
					continue
				}
				if strings.HasPrefix(d.Path, "/") {
					tables[i].DataPaths[j] = path.Join(d.Path, strings.TrimPrefix(dataPath, d.RawPath)) + "/"
				}
				break
			}
		}
	}
}

// https://github.com/Altinity/clickhouse-backup/issues/613
func (ch *ClickHouse) enrichTablesByInnerDependencies(ctx context.Context, tables []Table, metadataPath string, settings map[string]bool, isSystemTablesFieldPresent []IsSystemTablesFieldPresent) ([]Table, error) {
	innerTablesMissed := make([]string, 0)
	for _, t := range tables {
		if !t.Skip && (strings.HasPrefix(t.CreateTableQuery, "ATTACH MATERIALIZED") || strings.HasPrefix(t.CreateTableQuery, "CREATE MATERIALIZED")) {
			if strings.Contains(t.CreateTableQuery, " TO ") && !strings.Contains(t.CreateTableQuery, " TO INNER UUID") {
				continue
			}
			found := false
			for j := range tables {
				if tables[j].Database == t.Database && (tables[j].Name == ".inner."+t.Name || tables[j].Name == ".inner_id."+t.UUID) {
					found = true
					break
				}
			}
			if !found {
				missedInnerTableName := ".inner." + t.Name
				if t.UUID != "" {
					missedInnerTableName = ".inner_id." + t.UUID
				}
				innerTablesMissed = append(innerTablesMissed, fmt.Sprintf("%s.%s", t.Database, missedInnerTableName))
			}
		}
	}
	if len(innerTablesMissed) == 0 {
		return tables, nil
	}

	missedTablesSQL := ch.prepareGetTablesSQL(strings.Join(innerTablesMissed, ","), nil, nil, settings, isSystemTablesFieldPresent)
	missedTables := make([]Table, 0)
	var err error
	if err = ch.SelectContext(ctx, &missedTables, missedTablesSQL); err != nil {
		return nil, errors.Wrap(err, "enrichTablesByInnerDependencies: select missed tables")
	}
	if len(missedTables) == 0 {
		return tables, nil
	}
	for i, t := range missedTables {
		missedTables[i] = ch.fixVariousVersions(ctx, t, metadataPath)
		if t.TotalBytes == 0 && !t.Skip && strings.HasSuffix(t.Engine, "Tree") {
			missedTables[i].TotalBytes = ch.getTableSizeFromParts(ctx, missedTables[i])
		}
	}
	return append(missedTables, tables...), nil
}

func (ch *ClickHouse) prepareGetTablesSQL(tablePattern string, skipDatabases, skipTableEngines []string, settings map[string]bool, isSystemTablesFieldPresent []IsSystemTablesFieldPresent) string {
	allTablesSQL := "SELECT database, name, engine "
	if len(isSystemTablesFieldPresent) > 0 && isSystemTablesFieldPresent[0].IsDataPathPresent > 0 {
		allTablesSQL += ", data_path "
	}
	if len(isSystemTablesFieldPresent) > 0 && isSystemTablesFieldPresent[0].IsDataPathsPresent > 0 {
		allTablesSQL += ", data_paths "
	}
	if len(isSystemTablesFieldPresent) > 0 && isSystemTablesFieldPresent[0].IsUUIDPresent > 0 {
		allTablesSQL += ", uuid "
	}
	if len(isSystemTablesFieldPresent) > 0 && isSystemTablesFieldPresent[0].IsCreateTableQueryPresent > 0 {
		allTablesSQL += ", create_table_query "
	}
	if len(isSystemTablesFieldPresent) > 0 && isSystemTablesFieldPresent[0].IsTotalBytesPresent > 0 {
		allTablesSQL += ", coalesce(total_bytes, 0) AS total_bytes "
	}

	allTablesSQL += "  FROM system.tables WHERE is_temporary = 0"
	if tablePattern != "" {
		// https://github.com/Altinity/clickhouse-backup/issues/1091
		replacer := strings.NewReplacer(`\`, `\\\`, ".", "\\.", "$", ".", ",", "$|^", "*", ".*", "?", ".", " ", "", "`", "", `"`, "", "-", "\\-")
		allTablesSQL += fmt.Sprintf(" AND match(concat(database,'.',name),'^%s$') ", replacer.Replace(tablePattern))
	}
	if len(skipDatabases) > 0 {
		allTablesSQL += fmt.Sprintf(" AND database NOT IN ('%s')", strings.Join(skipDatabases, "','"))
	}
	if len(skipTableEngines) > 0 {
		allTablesSQL += fmt.Sprintf(" AND NOT has(arrayMap(x->lower(x), ['%s']), lower(engine))", strings.Join(skipTableEngines, "','"))
	}
	// try to upload big tables first
	if len(isSystemTablesFieldPresent) > 0 && isSystemTablesFieldPresent[0].IsTotalBytesPresent > 0 {
		allTablesSQL += " ORDER BY total_bytes DESC"
	}
	allTablesSQL = ch.addSettingsSQL(allTablesSQL, settings)
	return allTablesSQL
}

func (ch *ClickHouse) addSettingsSQL(inputSQL string, settings map[string]bool) string {
	maxI := 0
	for _, v := range settings {
		if v {
			maxI += 1
		}
	}
	i := 0
	for k, v := range settings {
		if v {
			if i == 0 {
				inputSQL += " SETTINGS "
			}
			inputSQL += k + "=1"
			if i < maxI-1 {
				inputSQL += ", "
			}
			i++
		}
	}
	return inputSQL
}

var tableNameSuffixRE = regexp.MustCompile("\\.\"[^\"]+\"$|\\.`[^`]+`$|\\.[a-zA-Z0-9\\-_]+$")

// GetDatabases - return slice of all non system databases for backup
func (ch *ClickHouse) GetDatabases(ctx context.Context, cfg *config.Config, tablePattern string) ([]Database, error) {
	allDatabases := make([]Database, 0)
	skipDatabases := []string{"system", "INFORMATION_SCHEMA", "information_schema", "_temporary_and_external_tables"}
	bypassDatabases := make([]string, 0)
	skipTablesPatterns := make([]string, 0)
	bypassTablesPatterns := make([]string, 0)
	if len(cfg.ClickHouse.SkipTables) > 0 {
		skipTablesPatterns = append(skipTablesPatterns, cfg.ClickHouse.SkipTables...)
	}
	if tablePattern != "" {
		bypassTablesPatterns = append(bypassTablesPatterns, strings.Split(tablePattern, ",")...)
	}
	processDbPatterns := func(databases []string, patterns []string) []string {
		for _, pattern := range patterns {
			pattern = strings.Trim(pattern, " \r\t\n")
			if before, ok := strings.CutSuffix(pattern, ".*"); ok {
				databases = common.AddStringToSliceIfNotExists(databases, strings.Trim(before, "\"` "))
			} else {
				databases = common.AddStringToSliceIfNotExists(databases, strings.Trim(tableNameSuffixRE.ReplaceAllString(pattern, ""), "\"` "))
			}
		}
		return databases
	}
	skipDatabases = processDbPatterns(skipDatabases, skipTablesPatterns)
	bypassDatabases = processDbPatterns(bypassDatabases, bypassTablesPatterns)
	metadataPath, err := ch.getMetadataPath(ctx)
	if err != nil {
		return nil, errors.Wrap(err, "GetDatabases: get metadata path")
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
		fileMatchToRE := strings.NewReplacer("*", ".*", "?", ".", "(", "\\(", ")", "\\)", "[", "\\[", "]", "\\]", "$", "\\$", "^", "\\^")
		if len(bypassDatabases) > 0 {
			allDatabasesSQL := fmt.Sprintf(
				"SELECT name, engine FROM system.databases WHERE NOT match(name,'^(%s)$') AND match(name,'^(%s)$')",
				fileMatchToRE.Replace(strings.Join(skipDatabases, "|")), fileMatchToRE.Replace(strings.Join(bypassDatabases, "|")),
			)
			if err := ch.StructSelect(&allDatabases, allDatabasesSQL); err != nil {
				return nil, errors.Wrap(err, "GetDatabases: select databases with bypass")
			}
		} else {
			allDatabasesSQL := fmt.Sprintf(
				"SELECT name, engine FROM system.databases WHERE NOT match(name,'^(%s)$')",
				fileMatchToRE.Replace(strings.Join(skipDatabases, "|")),
			)
			if err := ch.StructSelect(&allDatabases, allDatabasesSQL); err != nil {
				return nil, errors.Wrap(err, "GetDatabases: select databases")
			}
		}
	}
	for i, db := range allDatabases {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
			showDatabaseSQL := fmt.Sprintf("SHOW CREATE DATABASE `%s`", db.Name)
			var result string
			// 19.4 doesn't have /var/lib/clickhouse/metadata/default.sql
			if err := ch.SelectSingleRow(ctx, &result, showDatabaseSQL); err != nil {
				log.Warn().Msgf("can't get create database query: %v", err)
				allDatabases[i].Query = fmt.Sprintf("CREATE DATABASE `%s` ENGINE = %s", db.Name, db.Engine)
			} else {
				// 23.3+ masked secrets https://github.com/Altinity/clickhouse-backup/issues/640
				if strings.Contains(result, "'[HIDDEN]'") {
					var attachSQL []byte
					var readErr error
					if attachSQL, readErr = os.ReadFile(path.Join(metadataPath, common.TablePathEncode(db.Name)+".sql")); readErr != nil {
						return nil, errors.WithStack(readErr)
					}

					result = strings.Replace(string(attachSQL), "ATTACH", "CREATE", 1)
					result = strings.Replace(result, " _ ", " `"+db.Name+"` ", 1)
				}
				allDatabases[i].Query = result
			}
		}
	}
	return allDatabases, nil
}

func (ch *ClickHouse) getTableSizeFromParts(ctx context.Context, table Table) uint64 {
	var tablesSize []struct {
		Size uint64 `ch:"size"`
	}
	query := fmt.Sprintf("SELECT sum(bytes_on_disk) as size FROM system.parts WHERE active AND database='%s' AND table='%s' GROUP BY database, table", table.Database, table.Name)
	if err := ch.SelectContext(ctx, &tablesSize, query); err != nil {
		log.Warn().Msgf("error parsing tablesSize: %v", err)
	}
	if len(tablesSize) > 0 {
		return tablesSize[0].Size
	}
	return 0
}

func (ch *ClickHouse) fixVariousVersions(ctx context.Context, t Table, metadataPath string) Table {
	// versions before 19.15 contain data_path in a different column
	if t.DataPath != "" {
		t.DataPaths = []string{t.DataPath}
	}
	// version 20.6.3.28 has zero UUID
	if t.UUID == "00000000-0000-0000-0000-000000000000" {
		t.UUID = ""
	}
	// version 1.1.54394 has no query column
	if strings.TrimSpace(t.CreateTableQuery) == "" {
		t.CreateTableQuery = ch.ShowCreateTable(ctx, t.Database, t.Name)
	}
	// materialized views should properly restore via attach
	if t.Engine == "MaterializedView" {
		t.CreateTableQuery = strings.Replace(
			t.CreateTableQuery, "CREATE MATERIALIZED VIEW", "ATTACH MATERIALIZED VIEW", 1,
		)
	}
	// 23.3+ masked secrets https://github.com/Altinity/clickhouse-backup/issues/640
	if strings.Contains(t.CreateTableQuery, "'[HIDDEN]'") {
		t.CreateTableQuery = ch.unmaskCreateTableQueryFromMetadata(t, metadataPath)
	}
	return t
}

// unmaskCreateTableQueryFromMetadata - 23.3+ renders secrets in `system.tables.create_table_query` as `'[HIDDEN]'`,
// the on-disk `metadata/<db>/<table>.sql` is never masked, so read the DDL from there
// https://github.com/Altinity/clickhouse-backup/issues/640, https://github.com/Altinity/clickhouse-backup/issues/943
// returns the original query when the file is not readable, chb may run outside the clickhouse-server host
func (ch *ClickHouse) unmaskCreateTableQueryFromMetadata(t Table, metadataPath string) string {
	tableSQLPath := path.Join(metadataPath, common.TablePathEncode(t.Database), common.TablePathEncode(t.Name)+".sql")
	attachSQL, err := os.ReadFile(tableSQLPath)
	if err != nil {
		log.Warn().Msgf("can't read %s: %v", tableSQLPath, err)
		return t.CreateTableQuery
	}
	createTableQuery := strings.Replace(string(attachSQL), "ATTACH", "CREATE", 1)
	return strings.Replace(createTableQuery, " _ ", " `"+t.Database+"`.`"+t.Name+"` ", 1)
}

// GetVersion - returned ClickHouse version in number format
// Example value: 19001005
func (ch *ClickHouse) GetVersion(ctx context.Context) (int, error) {
	if ch.version != 0 {
		return ch.version, nil
	}
	var result string
	var err error
	query := "SELECT value FROM `system`.`build_options` where name='VERSION_INTEGER'"
	if err = ch.SelectSingleRow(ctx, &result, query); err != nil {
		log.Warn().Msgf("can't get ClickHouse version: %v", err)
		return 0, nil
	}
	ch.version, err = strconv.Atoi(result)
	if err != nil {
		return ch.version, errors.Wrap(err, "GetVersion: parse version integer")
	}
	return ch.version, nil
}

func (ch *ClickHouse) GetVersionDescribe(ctx context.Context) string {
	var result string
	query := "SELECT value FROM `system`.`build_options` WHERE name='VERSION_DESCRIBE'"
	if err := ch.SelectSingleRow(ctx, &result, query); err != nil {
		return ""
	}
	return result
}

// FreezeTableByParts - freeze all partitions in table one by one
// also ally `freeze_by_part_where`
func (ch *ClickHouse) FreezeTableByParts(ctx context.Context, table *Table, name string) error {
	var partitions []struct {
		PartitionID string `ch:"partition_id"`
	}
	q := fmt.Sprintf("SELECT DISTINCT partition_id FROM `system`.`parts` WHERE database='%s' AND table='%s' %s", table.Database, table.Name, ch.Config.FreezeByPartWhere)
	if err := ch.SelectContext(ctx, &partitions, q); err != nil {
		return errors.Wrapf(err, "can't get partitions for '%s.%s'", table.Database, table.Name)
	}
	withNameQuery := ""
	if name != "" {
		withNameQuery = fmt.Sprintf("WITH NAME '%s'", name)
	}
	for _, item := range partitions {
		log.Debug().Msgf("  partition '%v'", item.PartitionID)
		query := fmt.Sprintf(
			"ALTER TABLE `%v`.`%v` FREEZE PARTITION ID '%v' %s;",
			table.Database,
			table.Name,
			item.PartitionID,
			withNameQuery,
		)
		if item.PartitionID == "all" {
			query = fmt.Sprintf(
				"ALTER TABLE `%v`.`%v` FREEZE PARTITION tuple() %s;",
				table.Database,
				table.Name,
				withNameQuery,
			)
		}
		if err := ch.freezeQuery(ctx, query); err != nil {
			if (strings.Contains(err.Error(), "code: 60") || strings.Contains(err.Error(), "code: 81")) && ch.Config.IgnoreNotExistsErrorDuringFreeze {
				log.Warn().Msgf("can't freeze partition: %v", err)
			} else {
				return errors.Wrapf(err, "can't freeze partition '%s'", item.PartitionID)
			}
		}
	}
	return nil
}

// IsIgnorableNotExistsError reports whether err says the table or its database is gone (codes 60 UNKNOWN_TABLE,
// 81 UNKNOWN_DATABASE, 218 TABLE_IS_DROPPED) and `ignore_not_exists_error_during_freeze` tells to skip such a
// table, dropped concurrently with the backup, instead of failing
func (ch *ClickHouse) IsIgnorableNotExistsError(err error) bool {
	if err == nil || !ch.Config.IgnoreNotExistsErrorDuringFreeze {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "code: 60") || strings.Contains(msg, "code: 81") || strings.Contains(msg, "code: 218")
}

// SyncReplicatedTable runs SYSTEM SYNC REPLICA for a Replicated table when `sync_replicated_tables` asks for it,
// so the snapshot taken right after it holds the parts the replica fetched so far. Best effort: a failed sync
// only produces a warning
func (ch *ClickHouse) SyncReplicatedTable(ctx context.Context, table *Table) {
	if !strings.HasPrefix(table.Engine, "Replicated") || !ch.Config.SyncReplicatedTables {
		return
	}
	query := fmt.Sprintf("SYSTEM SYNC REPLICA `%s`.`%s`;", table.Database, table.Name)
	if err := ch.QueryContext(ctx, query); err != nil {
		log.Warn().Msgf("can't sync replica: %v", err)
	} else {
		log.Debug().Str("table", fmt.Sprintf("%s.%s", table.Database, table.Name)).Msg("replica synced")
	}
}

// freezeQuery runs one ALTER TABLE ... FREEZE query, the first successful one runs alone. Every FREEZE increments the counter
// in `<path>/shadow/increment.txt` (CounterInFile in ClickHouse), on a fresh clickhouse-server the file doesn't exist and
// concurrent first FREEZE queries race on creating it: the loser reads the file created but not written yet and fails with
// code 32 "File .../shadow/increment.txt is empty", https://github.com/Altinity/clickhouse-backup/issues/1651
// A failed first FREEZE (e.g. a table dropped concurrently) lets the next one go first.
func (ch *ClickHouse) freezeQuery(ctx context.Context, query string) error {
	if !ch.firstFreezeDone.Load() {
		ch.firstFreezeMu.Lock()
		if !ch.firstFreezeDone.Load() {
			defer ch.firstFreezeMu.Unlock()
			err := ch.QueryContext(ctx, query)
			if err == nil {
				ch.firstFreezeDone.Store(true)
			}
			return err
		}
		ch.firstFreezeMu.Unlock()
	}
	return ch.QueryContext(ctx, query)
}

// FreezeTable - freeze all partitions for table
// This way available for ClickHouse since v19.1
func (ch *ClickHouse) FreezeTable(ctx context.Context, table *Table, name string) error {
	version, err := ch.GetVersion(ctx)
	if err != nil {
		return errors.Wrap(err, "FreezeTable: get version")
	}
	ch.SyncReplicatedTable(ctx, table)
	if version < 19001005 || ch.Config.FreezeByPart {
		return ch.FreezeTableByParts(ctx, table, name)
	}
	withNameQuery := ""
	if name != "" {
		withNameQuery = fmt.Sprintf("WITH NAME '%s'", name)
	}
	query := fmt.Sprintf("ALTER TABLE `%s`.`%s` FREEZE %s;", table.Database, table.Name, withNameQuery)
	if err := ch.freezeQuery(ctx, query); err != nil {
		if ch.IsIgnorableNotExistsError(err) {
			log.Warn().Msgf("can't freeze table: %v", err)
			return nil
		}
		return errors.Wrap(err, "can't freeze table")
	}
	return nil
}

// ApplyPatches materializes the patch parts of lightweight updates into the data parts before FREEZE or BACKUP,
// both skip patch parts, https://github.com/Altinity/clickhouse-backup/issues/1734. Only the partitions which have
// active patch parts are mutated, a partition without patches would get all its parts renamed by the mutation and
// re-uploaded by the next incremental backup. A patch part lives in the partition `patch-<32 hex hash>-<original
// partition id>`, APPLY PATCHES takes the original one. Patch parts and APPLY PATCHES exist since 25.7
func (ch *ClickHouse) ApplyPatches(ctx context.Context, table *Table, partitionsIdsMap common.EmptyMap) error {
	if !ch.Config.ApplyPatchesBeforeFreeze || !strings.HasSuffix(table.Engine, "MergeTree") {
		return nil
	}
	version, err := ch.GetVersion(ctx)
	if err != nil {
		return errors.Wrap(err, "ApplyPatches: get version")
	}
	if version < 25007000 {
		return nil
	}
	var partitions []struct {
		PartitionID string `ch:"original_partition_id"`
	}
	query := "SELECT DISTINCT substr(partition_id, 40) AS original_partition_id FROM system.parts WHERE database=? AND `table`=? AND active AND startsWith(partition_id, 'patch-') ORDER BY original_partition_id"
	if err = ch.SelectContext(ctx, &partitions, query, table.Database, table.Name); err != nil {
		return errors.Wrapf(err, "can't get partitions with patch parts for `%s`.`%s`", table.Database, table.Name)
	}
	commands := make([]string, 0, len(partitions))
	for _, p := range partitions {
		if len(partitionsIdsMap) != 0 {
			if _, exists := partitionsIdsMap[p.PartitionID]; !exists {
				continue
			}
		}
		commands = append(commands, fmt.Sprintf("APPLY PATCHES IN PARTITION ID '%s'", p.PartitionID))
	}
	if len(commands) == 0 {
		return nil
	}
	// mutations_sync=1 waits for the local replica only, the one FREEZE reads; 2 would hang on an unavailable replica
	query = fmt.Sprintf("ALTER TABLE `%s`.`%s` %s SETTINGS mutations_sync=1", table.Database, table.Name, strings.Join(commands, ", "))
	log.Info().Str("table", fmt.Sprintf("%s.%s", table.Database, table.Name)).Int("partitions", len(commands)).Msg("apply patches")
	if err = ch.QueryContext(ctx, query); err != nil {
		return errors.Wrapf(err, "can't apply patches for `%s`.`%s`", table.Database, table.Name)
	}
	return nil
}

// AttachDataParts - execute ALTER TABLE ... ATTACH PART command for specific table
func (ch *ClickHouse) AttachDataParts(table metadata.TableMetadata, dstTable Table) error {
	if dstTable.Database != "" && dstTable.Database != table.Database {
		table.Database = dstTable.Database
	}
	if dstTable.Name != "" && dstTable.Name != table.Table {
		table.Table = dstTable.Name
	}
	canContinue, err := ch.CheckReplicationInProgress(table)
	if err != nil {
		return errors.Wrap(err, "AttachDataParts: check replication")
	}
	if !canContinue {
		return nil
	}
	for disk := range table.Parts {
		// https://github.com/ClickHouse/ClickHouse/issues/71009
		metadata.SortPartsByMinBlock(table.Parts[disk])
		for _, part := range table.Parts[disk] {
			if !strings.HasSuffix(part.Name, ".proj") {
				query := fmt.Sprintf("ALTER TABLE `%s`.`%s` ATTACH PART '%s'", table.Database, table.Table, part.Name)
				if err := ch.Query(query); err != nil {
					return errors.Wrap(err, "AttachDataParts: attach part")
				}
				log.Debug().Str("table", fmt.Sprintf("%s.%s", table.Database, table.Table)).Str("disk", disk).Str("part", part.Name).Msg("attached")
			}
		}
	}
	return nil
}

var replicatedMergeTreeRE = regexp.MustCompile(`Replicated[\w_]*MergeTree\s*\(((\s*'[^']+'\s*),(\s*'[^']+')(\s*,\s*|.*?)([^)]*)|)\)`)
var uuidRE = regexp.MustCompile(`UUID '([^']+)'`)

// AttachTable - execute ATTACH TABLE  command for specific table
func (ch *ClickHouse) AttachTable(ctx context.Context, table metadata.TableMetadata, dstTable Table) error {
	if len(table.Parts) == 0 {
		log.Warn().Msgf("no data parts for restore for `%s`.`%s`", table.Database, table.Table)
		return nil
	}
	if dstTable.Database != "" && dstTable.Database != table.Database {
		table.Database = dstTable.Database
	}
	if dstTable.Name != "" && dstTable.Name != table.Table {
		table.Table = dstTable.Name
	}
	canContinue, err := ch.CheckReplicationInProgress(table)
	if err != nil {
		return errors.Wrap(err, "ch.CheckReplicationInProgress error")
	}
	if !canContinue {
		return nil
	}

	if ch.version <= 21003000 {
		return errors.New("your clickhouse-server version doesn't support SYSTEM RESTORE REPLICA statement, use `restore_as_attach: false` in config")
	}
	// DETACH TABLE ... SYNC is rejected inside a Replicated database engine (error code 80);
	// such databases require PERMANENTLY. We re-ATTACH the table right after, so PERMANENTLY
	// has no lasting effect. PERMANENTLY exists since 20.13 and SYNC since 20.11; this path
	// is already gated above to version > 21.3, so no extra version check is needed.
	databaseEngine, dbEngineErr := ch.GetDatabaseEngine(table.Database)
	if dbEngineErr != nil {
		return errors.Wrap(dbEngineErr, "AttachTable: GetDatabaseEngine")
	}
	query := fmt.Sprintf("DETACH TABLE `%s`.`%s` SYNC", table.Database, table.Table)
	if strings.HasPrefix(databaseEngine, "Replicated") {
		query = fmt.Sprintf("DETACH TABLE `%s`.`%s` PERMANENTLY SYNC", table.Database, table.Table)
	}
	if err := ch.Query(query); err != nil {
		return errors.Wrapf(err, "%s error", query)
	}
	replicatedMatches := replicatedMergeTreeRE.FindStringSubmatch(table.Query)
	if len(replicatedMatches) > 0 {
		zkPath := strings.Trim(replicatedMatches[2], "' \r\n\t")
		replicaName := strings.Trim(replicatedMatches[3], "' \r\n\t")
		if strings.Contains(zkPath, "{uuid}") {
			if uuidMatches := uuidRE.FindStringSubmatch(table.Query); len(uuidMatches) > 0 {
				zkPath = strings.Replace(zkPath, "{uuid}", uuidMatches[1], 1)
			}
		}
		zkPath = strings.NewReplacer("{database}", table.Database, "{table}", table.Table).Replace(zkPath)
		zkPath, err = ch.ApplyMacros(ctx, zkPath)
		if err != nil {
			return errors.Wrap(err, "ch.ApplyMacros(ctx, zkPath) error")
		}
		replicaName, err = ch.ApplyMacros(ctx, replicaName)
		if err != nil {
			return errors.Wrap(err, "ch.ApplyMacros(ctx, replicaName) error")
		}
		query = fmt.Sprintf("SYSTEM DROP REPLICA '%s' FROM ZKPATH '%s'", replicaName, zkPath)
		if err := ch.Query(query); err != nil {
			return errors.Wrapf(err, "%s error", query)
		}
	}
	query = fmt.Sprintf("ATTACH TABLE `%s`.`%s`", table.Database, table.Table)
	if err := ch.Query(query); err != nil {
		return errors.Wrapf(err, "%s error", query)
	}

	if len(replicatedMatches) > 0 {
		query = fmt.Sprintf("SYSTEM RESTORE REPLICA `%s`.`%s`", table.Database, table.Table)
		if err := ch.Query(query); err != nil {
			return errors.Wrapf(err, "%s error", query)
		}
	}
	log.Debug().Str("table", fmt.Sprintf("%s.%s", table.Database, table.Table)).Msg("attached")
	return nil
}
func (ch *ClickHouse) ShowCreateTable(ctx context.Context, database, name string) string {
	var result []struct {
		Statement string `ch:"statement"`
	}
	query := fmt.Sprintf("SHOW CREATE TABLE `%s`.`%s`;", database, name)
	if err := ch.SelectContext(ctx, &result, query); err != nil {
		return ""
	}
	return result[0].Statement
}

// CreateDatabase - create ClickHouse database
func (ch *ClickHouse) CreateDatabase(database string, cluster string) error {
	query := fmt.Sprintf("CREATE DATABASE IF NOT EXISTS `%s`", database)
	if cluster != "" {
		query += fmt.Sprintf(" ON CLUSTER '%s'", cluster)
	}
	if err := ch.Query(query); err != nil {
		return errors.Wrap(err, "CreateDatabase")
	}
	return nil
}

func (ch *ClickHouse) CreateDatabaseWithEngine(database, engine, cluster string, version int) error {
	if version <= 24004000 {
		engine = strings.Replace(engine, "{database}", database, -1)
	}
	query := fmt.Sprintf("CREATE DATABASE IF NOT EXISTS `%s` ENGINE=%s", database, engine)
	query = ch.addOnClusterToCreateDatabase(cluster, query)
	if err := ch.Query(query); err != nil {
		return errors.Wrap(err, "CreateDatabaseWithEngine")
	}
	return nil
}

func (ch *ClickHouse) CreateDatabaseFromQuery(ctx context.Context, query, cluster string, args ...interface{}) error {
	if !strings.HasPrefix(query, "CREATE DATABASE IF NOT EXISTS") {
		query = strings.Replace(query, "CREATE DATABASE", "CREATE DATABASE IF NOT EXISTS", 1)
	}
	query = ch.addOnClusterToCreateDatabase(cluster, query)
	if err := ch.QueryContext(ctx, query, args); err != nil {
		return errors.Wrap(err, "CreateDatabaseFromQuery")
	}
	return nil
}

func (ch *ClickHouse) addOnClusterToCreateDatabase(cluster string, query string) string {
	if cluster != "" && !strings.Contains(query, " ON CLUSTER ") {
		if !strings.Contains(query, "ENGINE") {
			query += fmt.Sprintf(" ON CLUSTER '%s'", cluster)
		} else {
			query = strings.Replace(query, "ENGINE", fmt.Sprintf(" ON CLUSTER '%s' ENGINE", cluster), 1)
		}
	}
	return query
}

func dropOrDetachQuery(table Table, query, onCluster string, ignoreDependencies bool, version int, useDetach bool, databaseEngine string, liftSizeLimit bool) string {
	isAtomicOrReplicated := strings.HasPrefix(databaseEngine, "Atomic") || strings.HasPrefix(databaseEngine, "Replicated")
	kind := "TABLE"
	if strings.HasPrefix(query, "CREATE DICTIONARY") {
		kind = "DICTIONARY"
	}

	action := "DROP"
	if useDetach {
		action = "DETACH"
	}

	dropQuery := fmt.Sprintf("%s %s IF EXISTS `%s`.`%s`", action, kind, table.Database, table.Name)
	if version > 19000000 && onCluster != "" {
		// https://github.com/Altinity/clickhouse-backup/issues/1127
		if !strings.HasPrefix(databaseEngine, "Replicated") {
			dropQuery += " ON CLUSTER '" + onCluster + "' "
		} else {
			log.Warn().Msgf("can't drop or detach table `%s`.`%s` on cluster for database engine=Replicated, will drop only in current host", table.Database, table.Name)
		}
	}
	if isAtomicOrReplicated {
		dropQuery += " NO DELAY"
	}
	var settings []string
	if ignoreDependencies {
		settings = append(settings, "check_table_dependencies=0")
	}
	if liftSizeLimit {
		settings = append(settings, "max_table_size_to_drop=0")
	}
	if len(settings) > 0 {
		dropQuery += " SETTINGS " + strings.Join(settings, ", ")
	}
	return dropQuery
}

// settingConstraintViolation - ClickHouse error code SETTING_CONSTRAINT_VIOLATION
const settingConstraintViolation = 452

// DropWithoutSizeLimit - run the DROP query from buildQuery without the max_table_size_to_drop limit.
// The force_drop_table flag file lifts the limit only on this host, and ClickHouse removes it after the first table,
// while DROP ... ON CLUSTER runs on every host and DROP DATABASE drops every table, so since 23.12 the query lifts the limit too,
// unless a settings profile doesn't allow to change max_table_size_to_drop. The flag file is still created, ClickHouse without
// https://github.com/ClickHouse/ClickHouse/pull/88812 doesn't pass the query setting to the inner table of a materialized view,
// https://github.com/Altinity/clickhouse-backup/issues/1689
// ClickHouse removes the flag file only when it lifts the limit for a table bigger than max_table_size_to_drop,
// so the flag file is removed after the query, otherwise the next DROP of any big table ignores the limit
func (ch *ClickHouse) DropWithoutSizeLimit(ctx context.Context, version int, defaultDataPath string, buildQuery func(liftSizeLimit bool) string) error {
	if defaultDataPath != "" {
		flagFile := path.Join(defaultDataPath, "/flags/force_drop_table")
		f, err := os.Create(flagFile)
		if err != nil {
			return errors.Wrap(err, "create force_drop_table flag")
		}
		_ = f.Close()
		defer func() {
			if removeErr := os.Remove(flagFile); removeErr != nil && !os.IsNotExist(removeErr) {
				log.Warn().Msgf("can't remove %s: %v", flagFile, removeErr)
			}
		}()
	}
	// max_table_size_to_drop is a query setting since 23.12
	if version >= 23012000 && !ch.dropSizeSettingDenied.Load() {
		err := ch.QueryContext(ctx, buildQuery(true))
		var exception *clickhouse.Exception
		if !errors.As(err, &exception) || exception.Code != settingConstraintViolation || !strings.Contains(exception.Message, "max_table_size_to_drop") {
			return err
		}
		ch.dropSizeSettingDenied.Store(true)
		log.Warn().Msgf("can't lift max_table_size_to_drop in the query, will use only flags/force_drop_table: %v", err)
	}
	return ch.QueryContext(ctx, buildQuery(false))
}

// DropOrDetachTable - drop ClickHouse table
func (ch *ClickHouse) DropOrDetachTable(table Table, query, onCluster string, ignoreDependencies bool, version int, defaultDataPath string, useDetach bool, databaseEngine string) error {
	var err error
	if databaseEngine == "" {
		if databaseEngine, err = ch.GetDatabaseEngine(table.Database); err != nil {
			return errors.Wrap(err, "DropOrDetachTable: get database engine")
		}
	}
	buildQuery := func(liftSizeLimit bool) string {
		return dropOrDetachQuery(table, query, onCluster, ignoreDependencies, version, useDetach, databaseEngine, liftSizeLimit)
	}
	if useDetach {
		err = ch.Query(buildQuery(false))
	} else {
		err = ch.DropWithoutSizeLimit(context.Background(), version, defaultDataPath, buildQuery)
	}
	if err != nil {
		return errors.Wrap(err, "DropOrDetachTable: execute drop query")
	}
	return nil
}

var createViewRefreshRe = regexp.MustCompile(`(?im)^(CREATE[\s\w]+VIEW[^(]+)(\s+REFRESH\s+.+)`)
var createViewToClauseRe = regexp.MustCompile(`(?im)^(CREATE[\s\w]+VIEW[^(]+)(\s+TO\s+.+)`)
var createViewAsWithRe = regexp.MustCompile(`(?im)^(CREATE[\s\w]+VIEW[^(]+)(\s+AS\s+WITH\s+.+)`)
var createViewRe = regexp.MustCompile(`(?im)^(CREATE[\s\w]+VIEW[^(]+)(\s+AS\s+SELECT.+)`)

// ClickHouse parses ON CLUSTER before the security clauses of a plain view.
const viewIdentifier = "(?:[a-z_][a-z0-9_]*|`(?:[^`\\\\]|\\\\.|\x60\x60)*`|\"(?:[^\"\\\\]|\\\\.|\"\")*\")"

var plainViewSecurityRe = regexp.MustCompile(
	`(?i)^((?:CREATE(?:\s+OR\s+REPLACE)?|ATTACH)\s+VIEW\s+(?:IF\s+NOT\s+EXISTS\s+)?` +
		viewIdentifier + `(?:\s*\.\s*` + viewIdentifier + `)?(?:\s+UUID\s+'[^']+')?)` +
		`(\s+(?:DEFINER|SQL\s+SECURITY)\b)`,
)

var attachViewRefreshRe = regexp.MustCompile(`(?im)^(ATTACH[\s\w]+VIEW[^(]+)(\s+REFRESH\s+.+)`)
var attachViewToClauseRe = regexp.MustCompile(`(?im)^(ATTACH[\s\w]+VIEW[^(]+)(\s+TO\s+.+)`)
var attachViewAsWithRe = regexp.MustCompile(`(?im)^(ATTACH[\s\w]+VIEW[^(]+)(\s+AS\s+WITH\s+.+)`)
var attachViewRe = regexp.MustCompile(`(?im)^(ATTACH[\s\w]+VIEW[^(]+)(\s+AS\s+.+)`)
var viewStorageRe = regexp.MustCompile(`(?im)^((?:ATTACH|CREATE)[\s\w]+VIEW\s+(?:IF\s+NOT\s+EXISTS\s+)?\S+(?:\s+UUID\s+'[^']+')?)(\s+ENGINE\s*=?\s*.+)`)
var viewColumnsRe = regexp.MustCompile(`(?im)^((?:ATTACH|CREATE)[\s\w]+VIEW\s+(?:IF\s+NOT\s+EXISTS\s+)?\S+(?:\s+UUID\s+'[^']+')?)\s*(\(.+\s+(?:AS|TO)\s+.+)`)
var createObjRe = regexp.MustCompile(`(?is)^(CREATE [^(]+)(\(.+)`)

// a table without column list, 26.12+ shows ENGINE=Alias tables so, ON CLUSTER shall not go into the engine arguments
var createTableNoColumnsRe = regexp.MustCompile(`(?is)^(CREATE\s+TABLE\s+[^(]+?)(\s+ENGINE\s*=.+)`)
var onClusterRe = regexp.MustCompile(`(?im)\s+ON\s+CLUSTER\s+`)
var distributedRE = regexp.MustCompile(`(Distributed)\(([^,]+),([^)]+)\)`)
var macroRE = regexp.MustCompile(`(?i){[a-z0-9-_]+}`)
var kafkaEngineRe = regexp.MustCompile(`ENGINE\s*=\s*Kafka\b`)
var aliasEngineRe = regexp.MustCompile(`(?i)ENGINE\s*=\s*Alias\s*\(`)
var aliasEngineColumnsRe = regexp.MustCompile(`(?is)^((?:CREATE|ATTACH)\s+TABLE\s+[^(]+?)\s*\(.+\)\s*(ENGINE\s*=\s*Alias\s*\(.*)$`)

// CreateTable - create ClickHouse table
func (ch *ClickHouse) CreateTable(table Table, query string, dropTable, ignoreDependencies bool, onCluster string, version int, defaultDataPath string, asAttach bool, databaseEngine string) error {
	var err error
	// https://github.com/Altinity/clickhouse-backup/issues/868
	if asAttach && onCluster != "" {
		return errors.New("can't apply `--restore-schema-as-attach` and config `restore_schema_on_cluster` together")
	}
	if dropTable {
		if err = ch.DropOrDetachTable(table, query, onCluster, ignoreDependencies, version, defaultDataPath, asAttach, databaseEngine); err != nil {
			return errors.Wrap(err, "CreateTable: drop or detach table")
		}
	}
	// https://github.com/Altinity/clickhouse-backup/issues/868
	// For asAttach mode, use ATTACH query directly and write metadata SQL file
	if asAttach {
		return ch.CreateTableAsAttach(query)
	}

	query = ch.enrichQueryWithOnCluster(query, onCluster, version, databaseEngine)

	if !strings.Contains(query, table.Name) {
		return errors.Errorf("schema query ```%s``` doesn't contains table name `%s`", query, table.Name)
	}

	// fix schema for restore
	// see https://github.com/Altinity/clickhouse-backup/issues/268
	// https://github.com/Altinity/clickhouse-backup/issues/297
	// https://github.com/Altinity/clickhouse-backup/issues/331
	isOnlyTableWithQuotesPresent, err := regexp.Match(fmt.Sprintf("^CREATE [^(\\.]+ `%s`", table.Name), []byte(query))
	if err != nil {
		return errors.Wrap(err, "CreateTable: match quoted table name")
	}
	isOnlyTableWithQuotesPresent = isOnlyTableWithQuotesPresent && !strings.Contains(query, fmt.Sprintf("`%s`.`%s`", table.Database, table.Name))

	isOnlyTablePresent, err := regexp.Match(fmt.Sprintf("^CREATE [^(\\.]+ %s", table.Name), []byte(query))
	if err != nil {
		return errors.Wrap(err, "CreateTable: match table name")
	}
	isOnlyTablePresent = isOnlyTablePresent && !strings.Contains(query, fmt.Sprintf("%s.%s", table.Database, table.Name))
	if isOnlyTableWithQuotesPresent && table.Database != "" {
		query = strings.Replace(query, fmt.Sprintf("`%s`", table.Name), fmt.Sprintf("`%s`.`%s`", table.Database, table.Name), 1)
	} else if isOnlyTablePresent && table.Database != "" {
		query = strings.Replace(query, fmt.Sprintf("%s", table.Name), fmt.Sprintf("%s.%s", table.Database, table.Name), 1)
	}

	// https://github.com/Altinity/clickhouse-backup/issues/574, replace ENGINE=Distributed to new cluster name
	// https://github.com/Altinity/clickhouse-backup/issues/1252, if cluster don't exist, replace it to RESTORE_SCHEMA_ON_CLUSTER or CLICKHOUSE_RESTORE_DISTRIBUTED_CLUSTER
	if distributedRE.MatchString(query) {
		matches := distributedRE.FindAllStringSubmatch(query, -1)
		oldCluster := strings.Trim(matches[0][2], "'\" ")
		newCluster := onCluster
		var existCluster string
		if newCluster == "" && !macroRE.MatchString(oldCluster) {
			if err = ch.SelectSingleRowNoCtx(&existCluster, "SELECT cluster FROM system.clusters WHERE cluster=?", oldCluster); err != nil {
				return errors.Wrapf(err, "check system.clusters for %s return error", oldCluster)
			}
			if existCluster == "" {
				newCluster = strings.Trim(ch.Config.RestoreDistributedCluster, "'\" ")
			}
		}
		if newCluster != "" && existCluster == "" && newCluster != oldCluster && !macroRE.MatchString(oldCluster) {
			newCluster = "'" + strings.Trim(newCluster, "'\" ") + "'"
			log.Warn().Msgf("will replace cluster ENGINE=Distributed %s -> %s", matches[0][2], newCluster)
			query = distributedRE.ReplaceAllString(query, fmt.Sprintf("${1}(%s,${3})", newCluster))
		}
	}

	// https://github.com/Altinity/clickhouse-backup/issues/1127
	query, err = ch.cleanUUIDForReplicatedDatabase(table, query, databaseEngine)
	if err != nil {
		return errors.Wrap(err, "ch.cleanUUIDForReplicatedDatabase return error")
	}

	// MATERIALIZED VIEW ... REFRESH shall be restored as EMPTY to avoid data inconsistency
	// https://github.com/Altinity/clickhouse-backup/issues/1237
	// https://github.com/Altinity/clickhouse-backup/issues/1271
	if (strings.HasPrefix(query, "CREATE MATERIALIZED VIEW") || strings.HasPrefix(query, "ATTACH MATERIALIZED VIEW")) && strings.Contains(query, " REFRESH ") && !strings.Contains(query, " EMPTY ") {
		query = strings.Replace(query, "DEFINER", "EMPTY DEFINER", 1)
	}
	// https://github.com/Altinity/clickhouse-backup/issues/1426
	query = fixAliasEngineQuery(query, version)
	// WINDOW VIEW / LIVE VIEW unavailable with analyzer after 24.3
	// Use per-query settings via clickhouse.Context to avoid connection pool race
	ctx := ch.AnalyzerOffContextIfNecessary(version, query)
	// https://github.com/Altinity/clickhouse-backup/issues/1120
	if version >= 24008000 && kafkaEngineRe.MatchString(query) && strings.Contains(query, "kafka_keeper_path") {
		ctx = clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{
			"allow_experimental_kafka_offsets_storage_in_keeper": 1,
		}))
	}
	// full-definition ATTACH MATERIALIZED VIEW validates SELECT like CREATE since ClickHouse#133025 (26.3.72.8+),
	// CREATE, used for views with an inner table since 26.12, validates it too,
	// source tables may be not restored (--tables filter), setting available since 24.9
	if version >= 24009000 && (strings.HasPrefix(query, "ATTACH MATERIALIZED VIEW") || strings.HasPrefix(query, "CREATE MATERIALIZED VIEW")) {
		ctx = clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{
			"allow_materialized_view_with_bad_select": 1,
		}))
	}
	if err := ch.QueryContext(ctx, query); err != nil {
		return errors.Wrap(err, "CreateTable: execute create query")
	}
	return nil
}

// fixAliasEngineQuery - ENGINE=Alias doesn't support explicit column definitions (columns inherited from target table)
// and requires allow_experimental_alias_table_engine=1 since 25.11
// https://github.com/Altinity/clickhouse-backup/issues/1426
func fixAliasEngineQuery(query string, version int) string {
	if !aliasEngineRe.MatchString(query) {
		return query
	}
	query = aliasEngineColumnsRe.ReplaceAllString(query, "$1 $2")
	if version >= 25011000 && !strings.Contains(query, "allow_experimental_alias_table_engine") {
		query += " SETTINGS allow_experimental_alias_table_engine=1"
	}
	return query
}

func (ch *ClickHouse) cleanUUIDForReplicatedDatabase(table Table, query string, databaseEngine string) (string, error) {
	if strings.HasPrefix(query, "ATTACH MATERIALIZED VIEW") {
		return query, nil
	}
	if strings.HasPrefix(databaseEngine, "Replicated") && uuidRE.MatchString(query) {
		uuidAllowExplicit := ""
		if settingsErr := ch.SelectSingleRowNoCtx(&uuidAllowExplicit, "SELECT value FROM system.settings WHERE name='database_replicated_allow_explicit_uuid'"); settingsErr != nil {
			return "", errors.Wrap(settingsErr, "cleanUUIDForReplicatedDatabase: query uuid settings")
		}
		if uuidAllowExplicit == "0" || uuidAllowExplicit == "" {
			uuidReplaced := false
			query = uuidRE.ReplaceAllStringFunc(query, func(match string) string {
				if !uuidReplaced {
					uuidReplaced = true
					log.Warn().Msgf("database `%s` engine=%s doesn't allow use UUID explicitly, check `database_replicated_allow_explicit_uuid` in system.settings", table.Database, databaseEngine)
					return ""
				}
				return match
			})
		}
	}
	return query, nil
}

func (ch *ClickHouse) CreateTableAsAttach(query string) error {
	attachQuery := strings.Replace(query, "CREATE", "ATTACH", 1)
	if attachErr := ch.Query(attachQuery); attachErr != nil {
		return errors.Wrap(attachErr, "createTable attach query error")
	}
	return nil
}

func (ch *ClickHouse) enrichQueryWithOnCluster(query string, onCluster string, version int, databaseEngine string) string {
	if version > 19000000 && !strings.HasPrefix(databaseEngine, "Replicated") && onCluster != "" && !onClusterRe.MatchString(query) {
		tryMatchReList := []*regexp.Regexp{plainViewSecurityRe, attachViewRefreshRe, attachViewToClauseRe, viewStorageRe, attachViewAsWithRe, attachViewRe, createViewRefreshRe, createViewToClauseRe, createViewAsWithRe, createViewRe, viewColumnsRe, createTableNoColumnsRe, createObjRe}
		for _, tryMatchRe := range tryMatchReList {
			if tryMatchRe.MatchString(query) {
				query = tryMatchRe.ReplaceAllString(query, "$1 ON CLUSTER '"+onCluster+"' $2")
				break
			}
		}
	}
	return query
}

// AnalyzerOffContextIfNecessary returns a context with allow_experimental_analyzer=0 setting
// attached via clickhouse.Context+WithSettings, so the setting is sent in the same packet
// as the query. This avoids the race condition where SET on a pooled connection may not
// affect the connection used by the subsequent query.
func (ch *ClickHouse) AnalyzerOffContextIfNecessary(version int, query string) context.Context {
	if version >= 24003000 && (strings.HasPrefix(query, "CREATE LIVE VIEW") || strings.HasPrefix(query, "ATTACH LIVE VIEW") || strings.HasPrefix(query, "CREATE WINDOW VIEW") || strings.HasPrefix(query, "ATTACH WINDOW VIEW")) {
		return clickhouse.Context(context.Background(), clickhouse.WithSettings(clickhouse.Settings{
			"allow_experimental_analyzer": 0,
		}))
	}
	return context.Background()
}

// GetConn - return current connection
func (ch *ClickHouse) GetConn() driver.Conn {
	return ch.conn
}

func (ch *ClickHouse) StructSelect(dest interface{}, query string, args ...interface{}) error {
	return ch.SelectContext(context.Background(), dest, query, args...)
}

func (ch *ClickHouse) QueryContext(ctx context.Context, query string, args ...interface{}) error {
	return errors.WithStack(ch.conn.Exec(ctx, ch.LogQuery(query, args...), args...))
}

func (ch *ClickHouse) Query(query string, args ...interface{}) error {
	return errors.WithStack(ch.conn.Exec(context.Background(), ch.LogQuery(query, args...), args...))
}

func (ch *ClickHouse) SelectContext(ctx context.Context, dest interface{}, query string, args ...interface{}) error {
	return errors.WithStack(ch.conn.Select(ctx, dest, ch.LogQuery(query, args...), args...))
}

func (ch *ClickHouse) Select(dest interface{}, query string, args ...interface{}) error {
	return errors.WithStack(ch.conn.Select(context.Background(), dest, ch.LogQuery(query, args...), args...))
}

func (ch *ClickHouse) SelectSingleRow(ctx context.Context, dest interface{}, query string, args ...interface{}) error {
	row := ch.conn.QueryRow(ctx, ch.LogQuery(query, args...), args...)
	if row.Err() != nil {
		return errors.WithStack(row.Err())
	}
	return errors.WithStack(row.Scan(dest))
}

func (ch *ClickHouse) SelectSingleRowNoCtx(dest interface{}, query string, args ...interface{}) error {
	row := ch.conn.QueryRow(context.Background(), ch.LogQuery(query, args...), args...)
	if row.Err() != nil {
		return errors.WithStack(row.Err())
	}
	err := row.Scan(dest)
	if err != nil && errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	return errors.WithStack(err)
}

func (ch *ClickHouse) LogQuery(query string, args ...interface{}) string {
	level := zerolog.InfoLevel
	if !ch.Config.LogSQLQueries {
		level = zerolog.DebugLevel
	}
	event := log.WithLevel(level)
	if !event.Enabled() {
		return query
	}
	msg := query
	if len(args) > 0 {
		msg = fmt.Sprintf("%s with args %#v", query, args)
	}
	event.Msg(maskURLCredentials(strings.NewReplacer("\n", " ", "\r", " ", "\t", " ").Replace(msg)))
	return query
}

// urlPassParamRe matches the value of a `pass` / `password` query string parameter, the `system.backup_*` integration tables carry `api.password` as `pass=`
var urlPassParamRe = regexp.MustCompile(`(?i)([?&](?:pass|password)=)[^&'"\s]*`)

// urlUserInfoPassRe matches the password of `scheme://user:password@host`
var urlUserInfoPassRe = regexp.MustCompile(`(://[^:/?#@'"\s]*:)[^@/?#'"\s]*@`)

// maskURLCredentials replaces passwords inside URLs, such as the URL() table engine argument, before the query is logged
func maskURLCredentials(s string) string {
	if !strings.Contains(s, "://") {
		return s
	}
	s = urlPassParamRe.ReplaceAllString(s, "${1}[MASKED]")
	return urlUserInfoPassRe.ReplaceAllString(s, "${1}[MASKED]@")
}

func (ch *ClickHouse) IsDbAtomicOrReplicated(database string) (bool, error) {
	dbEngine, err := ch.GetDatabaseEngine(database)
	if err != nil {
		return false, errors.Wrap(err, "IsDbAtomicOrReplicated")
	}
	return dbEngine == "Atomic" || dbEngine == "Replicated", nil
}

func (ch *ClickHouse) GetDatabaseEngine(database string) (string, error) {
	var dbEngine string
	if err := ch.SelectSingleRowNoCtx(&dbEngine, fmt.Sprintf("SELECT engine FROM system.databases WHERE name = '%s'", database)); err != nil {
		return "", errors.Wrap(err, "GetDatabaseEngine")
	}
	return dbEngine, nil
}

// GetAccessManagementPath extract path from following sources system.user_directories, access_control_path from /var/lib/clickhouse/preprocessed_configs/config.xml, system.disks
func (ch *ClickHouse) GetAccessManagementPath(ctx context.Context, disks []Disk) (string, error) {
	accessPath := "/var/lib/clickhouse/access"
	rows := make([]struct {
		AccessPath string `ch:"access_path"`
	}, 0)
	if err := ch.SelectContext(ctx, &rows, "SELECT JSONExtractString(params,'path') AS access_path FROM system.user_directories WHERE type in ('local_directory','local directory')"); err != nil || len(rows) == 0 {
		configFile, doc, err := ch.ParseXML(ctx, "config.xml")
		if err != nil {
			log.Warn().Msgf("can't parse config.xml from %s, error: %v", configFile, err)
		}
		if err == nil {
			accessControlPathNode := doc.SelectElement("access_control_path")
			if accessControlPathNode != nil {
				configAccessPath := accessControlPathNode.InnerText()
				if serverRoot := ch.resolveServerRoot(configAccessPath); serverRoot != "" {
					configAccessPath = path.Join(serverRoot, configAccessPath)
				}
				return configAccessPath, nil
			}
		}

		if disks == nil {
			disks, err = ch.GetDisks(ctx, false)
			if err != nil {
				return "", errors.Wrap(err, "GetAccessManagementPath: get disks")
			}
		}
		for _, disk := range disks {
			if fInfo, err := os.Stat(path.Join(disk.Path, "access")); err == nil && fInfo.IsDir() {
				accessPath = path.Join(disk.Path, "access")
				break
			}
		}
	} else {
		accessPath = rows[0].AccessPath
		if serverRoot := ch.resolveServerRoot(accessPath); serverRoot != "" {
			accessPath = path.Join(serverRoot, accessPath)
		}
	}
	return accessPath, nil
}

// GetUserDirectories returns all rows from system.user_directories with their type,
// look https://github.com/Altinity/clickhouse-backup/issues/881
func (ch *ClickHouse) GetUserDirectories(ctx context.Context) ([]UserDirectory, error) {
	userDirectories := make([]UserDirectory, 0)
	if err := ch.SelectContext(ctx, &userDirectories, "SELECT name, type FROM system.user_directories"); err != nil {
		return nil, errors.Wrap(err, "GetUserDirectories")
	}
	return userDirectories, nil
}

func (ch *ClickHouse) GetUserDefinedFunctions(ctx context.Context) ([]Function, error) {
	allFunctions := make([]Function, 0)
	allFunctionsSQL := "SELECT name, create_query FROM system.functions WHERE create_query!=''"
	var detectUDF uint64
	detectUDFSQL := "SELECT count() as cnt FROM system.columns WHERE database='system' AND table='functions' AND name='create_query' SETTINGS empty_result_for_aggregation_by_empty_set=0"
	if err := ch.SelectSingleRow(ctx, &detectUDF, detectUDFSQL); err != nil {
		return nil, errors.Wrap(err, "GetUserDefinedFunctions: detect UDF support")
	}
	if detectUDF == 0 {
		return allFunctions, nil
	}

	if err := ch.SelectContext(ctx, &allFunctions, allFunctionsSQL); err != nil {
		return nil, errors.Wrap(err, "GetUserDefinedFunctions: select functions")
	}
	for i := range allFunctions {
		allFunctions[i].CreateQuery = strings.Replace(allFunctions[i].CreateQuery, "CREATE FUNCTION", "CREATE OR REPLACE FUNCTION", 1)
	}
	return allFunctions, nil
}

// CreateUserDefinedFunction runs `CREATE OR REPLACE FUNCTION` or `CREATE FUNCTION IF NOT EXISTS` query without DROP before,
// DROP makes function unavailable between DROP and CREATE, https://github.com/Altinity/clickhouse-backup/issues/1636
func (ch *ClickHouse) CreateUserDefinedFunction(query string, cluster string) error {
	if cluster != "" {
		query = strings.Replace(query, " AS ", fmt.Sprintf(" ON CLUSTER '%s' AS ", cluster), 1)
	}
	if err := ch.Query(query); err != nil {
		return errors.Wrap(err, "CreateUserDefinedFunction: create function")
	}
	return nil
}

func (ch *ClickHouse) CalculateMaxFileSize(ctx context.Context, cfg *config.Config) (int64, error) {
	var rows int64
	maxSizeQuery := "SELECT max(toInt64(bytes_on_disk * 1.02)) AS max_file_size FROM system.parts WHERE active"
	var isDiskNamePresent uint64
	if !cfg.General.UploadByPart {
		// system.parts.disk_name appeared together with multiple disks in 19.15, older versions have one disk only
		if err := ch.SelectSingleRow(ctx, &isDiskNamePresent, "SELECT count() FROM system.columns WHERE database='system' AND table='parts' AND name='disk_name' SETTINGS empty_result_for_aggregation_by_empty_set=0"); err != nil {
			return 0, errors.Wrap(err, "can't check system.parts.disk_name")
		}
	}
	if !cfg.General.UploadByPart && isDiskNamePresent > 0 {
		maxSizeQuery = "SELECT toInt64(max(data_by_disk) * 1.02) AS max_file_size FROM (SELECT disk_name, max(toInt64(bytes_on_disk)) data_by_disk FROM system.parts WHERE active GROUP BY disk_name)"
	}
	maxSizeQuery += " SETTINGS empty_result_for_aggregation_by_empty_set=0"
	if err := ch.SelectSingleRow(ctx, &rows, maxSizeQuery); err != nil {
		return 0, errors.Wrap(err, "can't calculate max(bytes_on_disk)")
	}
	return rows, nil
}

func (ch *ClickHouse) GetInProgressMutations(ctx context.Context, database string, table string) ([]metadata.MutationMetadata, error) {
	inProgressMutations := make([]metadata.MutationMetadata, 0)
	getInProgressMutationsQuery := "SELECT mutation_id, command FROM system.mutations WHERE is_done=0 AND database=? AND table=?"
	if err := ch.SelectContext(ctx, &inProgressMutations, getInProgressMutationsQuery, database, table); err != nil {
		return nil, errors.Wrap(err, "can't get in progress mutations")
	}
	return inProgressMutations, nil
}

// GetInProgressMutationsBatch returns all in-progress mutations across the whole server in a
// SINGLE query, keyed by metadata.TableTitle{Database, Table}. system.mutations is an expensive
// virtual table — every query against it enumerates all tables on the server — so calling
// GetInProgressMutations once per table is O(N^2) and dominates `create` wall-clock on
// installations with many tables (observed: ~240ms/call * tens of thousands of tables). Fetching
// the whole in-progress set once per backup turns that into a single O(N) scan; per-table lookup is
// then an in-memory map access.
type inProgressMutationRow struct {
	Database   string `ch:"database"`
	Table      string `ch:"table"`
	MutationId string `ch:"mutation_id"`
	Command    string `ch:"command"`
}

// groupMutationsByTable buckets flat mutation rows into per-table lists keyed by
// metadata.TableTitle{Database, Table}. A struct key avoids the corner cases of a "database.table"
// string key (dots are legal in database/table names, so concatenation is ambiguous). Pure (no I/O)
// so it is unit-testable without a ClickHouse server.
func groupMutationsByTable(rows []inProgressMutationRow) map[metadata.TableTitle][]metadata.MutationMetadata {
	result := make(map[metadata.TableTitle][]metadata.MutationMetadata, len(rows))
	for _, r := range rows {
		key := metadata.TableTitle{Database: r.Database, Table: r.Table}
		result[key] = append(result[key], metadata.MutationMetadata{MutationId: r.MutationId, Command: r.Command})
	}
	return result
}

func (ch *ClickHouse) GetInProgressMutationsBatch(ctx context.Context) (map[metadata.TableTitle][]metadata.MutationMetadata, error) {
	var rows []inProgressMutationRow
	query := "SELECT database, table, mutation_id, command FROM system.mutations WHERE is_done=0"
	if err := ch.SelectContext(ctx, &rows, query); err != nil {
		return nil, errors.Wrap(err, "can't get in progress mutations")
	}
	return groupMutationsByTable(rows), nil
}

func (ch *ClickHouse) ApplyMacros(ctx context.Context, s string) (string, error) {
	if !strings.Contains(s, "{") {
		return s, nil
	}
	var macrosExists uint64
	err := ch.SelectSingleRow(ctx, &macrosExists, "SELECT count() AS is_macros_exists FROM system.tables WHERE database='system' AND name='macros'  SETTINGS empty_result_for_aggregation_by_empty_set=0")
	if err != nil {
		return s, errors.Wrap(err, "ApplyMacros: check macros table")
	}
	if macrosExists == 0 {
		return s, nil
	}

	macros := make([]Macro, 0)
	err = ch.SelectContext(ctx, &macros, "SELECT macro, substitution FROM system.macros")
	if err != nil {
		return s, errors.Wrap(err, "ApplyMacros: select macros")
	}
	if len(macros) == 0 {
		return s, nil
	}

	replaces := make([]string, len(macros)*2)
	for i, macro := range macros {
		replaces[i*2] = fmt.Sprintf("{%s}", macro.Macro)
		replaces[i*2+1] = fmt.Sprintf("%s", macro.Substitution)
	}
	s = strings.NewReplacer(replaces...).Replace(s)
	return s, nil
}

// ApplyMacrosToObjectLabels https://github.com/Altinity/clickhouse-backup/issues/588
func (ch *ClickHouse) ApplyMacrosToObjectLabels(ctx context.Context, objectLabels map[string]string, backupName string) (map[string]string, error) {
	var err error
	for k, v := range objectLabels {
		v, err = ch.ApplyMacros(ctx, v)
		if err != nil {
			return nil, errors.Wrap(err, "ApplyMacrosToObjectLabels")
		}
		r := strings.NewReplacer("{backup}", backupName, "{backupName}", backupName, "{backup_name}", backupName, "{BACKUP_NAME}", backupName)
		objectLabels[k] = r.Replace(v)
	}
	return objectLabels, nil
}

func (ch *ClickHouse) ApplyMutation(ctx context.Context, tableMetadata metadata.TableMetadata, mutation metadata.MutationMetadata) error {
	applyMutationSQL := fmt.Sprintf("ALTER TABLE `%s`.`%s` %s", tableMetadata.Database, tableMetadata.Table, mutation.Command)
	if err := ch.QueryContext(ctx, applyMutationSQL); err != nil {
		return errors.Wrap(err, "ApplyMutation")
	}
	return nil
}

// CheckReplicationInProgress allow to avoid concurrent ATTACH PART https://github.com/Altinity/clickhouse-backup/issues/474
func (ch *ClickHouse) CheckReplicationInProgress(table metadata.TableMetadata) (bool, error) {
	if ch.Config.CheckReplicasBeforeAttach && strings.Contains(table.Query, "Replicated") {
		existsReplicas := make([]struct {
			LogPointer    uint64 `ch:"log_pointer"`
			LogMaxIndex   uint64 `ch:"log_max_index"`
			AbsoluteDelay uint64 `ch:"absolute_delay"`
			QueueSize     uint32 `ch:"queue_size"`
		}, 0)
		if err := ch.Select(&existsReplicas, "SELECT log_pointer, log_max_index, absolute_delay, queue_size FROM system.replicas WHERE database=? and table=?", table.Database, table.Table); err != nil {
			return false, errors.Wrap(err, "CheckReplicationInProgress: select replicas")
		}
		if len(existsReplicas) == 0 {
			return true, nil
		}
		if len(existsReplicas) > 1 {
			return false, errors.Errorf("invalid result for check exists replicas: %+v", existsReplicas)
		}
		// https://github.com/Altinity/clickhouse-backup/issues/967
		if existsReplicas[0].LogPointer > 2 || existsReplicas[0].LogMaxIndex > 1 || existsReplicas[0].AbsoluteDelay > 0 || existsReplicas[0].QueueSize > 0 {
			return false, errors.Errorf("%s.%s can't restore cause system.replicas entries already exists and replication in progress from another replica, log_pointer=%d, log_max_index=%d, absolute_delay=%d, queue_size=%d", table.Database, table.Table, existsReplicas[0].LogPointer, existsReplicas[0].LogMaxIndex, existsReplicas[0].AbsoluteDelay, existsReplicas[0].QueueSize)
		}
		log.Info().Msgf("replication_in_progress status = %+v", existsReplicas)
	}
	return true, nil
}

type ColumnDataTypesWithTable struct {
	Database string `ch:"database"`
	Table    string `ch:"table"`
	Column   string `ch:"column"`
	MinType  string `ch:"min_type"`
	MaxType  string `ch:"max_type"`
}

func (ch *ClickHouse) CheckSystemPartsColumns(ctx context.Context, table *Table) error {
	tables := []Table{*table}
	return ch.CheckSystemPartsColumnsForTables(ctx, tables)
}

func (ch *ClickHouse) CheckSystemPartsColumnsForTables(ctx context.Context, tables []Table) error {
	if len(tables) == 0 {
		return nil
	}

	// Build per-table conditions, filtering tables that need a parts_columns check
	var conditions []string
	for _, table := range tables {
		if table.Skip {
			continue
		}
		// Only check MergeTree family tables that have data
		if !strings.HasSuffix(table.Engine, "MergeTree") && table.Engine != "MaterializedMySQL" && table.Engine != "MaterializedPostgreSQL" {
			continue
		}
		conditions = append(conditions, fmt.Sprintf("(database='%s' AND table='%s')", table.Database, table.Name))
	}

	if len(conditions) == 0 {
		return nil
	}

	// https://github.com/Altinity/clickhouse-backup/issues/1360
	// Batch the WHERE OR-list to keep per-query memory bounded on instances with thousands of tables.
	partsColumnsBatchSize := 25
	// https://github.com/Altinity/clickhouse-backup/issues/1420
	// Memory caps are configurable, 0 means don't inject the corresponding setting.
	maxBytesBeforeExternalGroupBy := int64(100000000)
	maxMemoryUsage := int64(200000000)
	if ch.Config != nil {
		if ch.Config.PartsColumnsBatchSize > 0 {
			partsColumnsBatchSize = ch.Config.PartsColumnsBatchSize
		}
		maxBytesBeforeExternalGroupBy = ch.Config.PartsColumnsMaxBytesBeforeExternalGroupBy
		maxMemoryUsage = ch.Config.PartsColumnsMaxMemoryUsage
	}
	var querySettings []string
	if maxBytesBeforeExternalGroupBy > 0 {
		querySettings = append(querySettings, fmt.Sprintf("max_bytes_before_external_group_by=%d", maxBytesBeforeExternalGroupBy))
	}
	if maxMemoryUsage > 0 {
		querySettings = append(querySettings, fmt.Sprintf("max_memory_usage=%d", maxMemoryUsage))
	}
	settingsClause := ""
	if len(querySettings) > 0 {
		settingsClause = " SETTINGS " + strings.Join(querySettings, ", ")
	}
	tableDataTypes := make(map[string][]ColumnDataTypes)
	for start := 0; start < len(conditions); start += partsColumnsBatchSize {
		end := min(start+partsColumnsBatchSize, len(conditions))
		batchConditions := conditions[start:end]

		partColumnsDataTypes := make([]ColumnDataTypesWithTable, 0)
		partsColumnsSQL := "SELECT database, table, column, min(type) AS min_type, max(type) AS max_type " +
			"FROM system.parts_columns " +
			"WHERE active AND (" + strings.Join(batchConditions, " OR ") + ") " +
			"AND type NOT LIKE 'Enum%(%' AND type NOT LIKE 'Tuple(%' AND type NOT LIKE 'Nullable(Enum%(%' " +
			"AND type NOT LIKE 'Nullable(Tuple(%' AND type NOT LIKE 'Array(Tuple(%' AND type NOT LIKE 'Nullable(Array(Tuple(%' " +
			"GROUP BY database, table, column HAVING min_type != max_type" +
			settingsClause

		if err := ch.SelectContext(ctx, &partColumnsDataTypes, partsColumnsSQL); err != nil {
			return errors.Wrap(err, "CheckSystemPartsColumnsForTables: select parts columns")
		}

		for _, colData := range partColumnsDataTypes {
			key := fmt.Sprintf("%s.%s", colData.Database, colData.Table)
			tableDataTypes[key] = append(tableDataTypes[key], ColumnDataTypes{
				Column: colData.Column,
				Types:  []string{colData.MinType, colData.MaxType},
			})
		}
	}

	// Check each table that has inconsistent types
	for _, table := range tables {
		if table.Skip {
			continue
		}
		key := fmt.Sprintf("%s.%s", table.Database, table.Name)
		if colTypes, exists := tableDataTypes[key]; exists {
			if err := ch.CheckTypesConsistency(&table, colTypes); err != nil {
				return errors.Wrap(err, "CheckSystemPartsColumnsForTables: check types consistency")
			}
		}
	}

	return nil
}

var dateWithParams = regexp.MustCompile(`^(Date[^(]+)\([^)]+\)`)
var versioningAggregateRE = regexp.MustCompile(`^[0-9]+,\s*`)

func (ch *ClickHouse) CheckTypesConsistency(table *Table, partColumnsDataTypes []ColumnDataTypes) error {
	cleanType := func(dataType string) string {
		for _, compatiblePrefix := range []string{"LowCardinality(", "Nullable("} {
			if after, ok := strings.CutPrefix(dataType, compatiblePrefix); ok {
				dataType = after
				dataType = strings.TrimSuffix(dataType, ")")
			}
		}
		dataType = dateWithParams.ReplaceAllString(dataType, "$1")
		return dataType
	}
	for i := range partColumnsDataTypes {
		isAggregationPresent := false
		uniqTypes := common.EmptyMap{}
		for _, dataType := range partColumnsDataTypes[i].Types {
			isAggregationPresent = strings.Contains(dataType, "AggregateFunction(")
			if isAggregationPresent {
				dataType = strings.TrimPrefix(dataType, "SimpleAggregateFunction(")
				dataType = strings.TrimPrefix(dataType, "AggregateFunction(")
				dataType = strings.TrimSuffix(dataType, ")")
				dataType = versioningAggregateRE.ReplaceAllString(dataType, "")
			} else {
				dataType = cleanType(dataType)
			}
			uniqTypes[dataType] = struct{}{}
		}
		if len(uniqTypes) > 1 {
			log.Error().Msgf("`%s`.`%s` have incompatible data types %#v for \"%s\" column", table.Database, table.Name, partColumnsDataTypes[i].Types, partColumnsDataTypes[i].Column)
			return errors.Errorf("`%s`.`%s` have inconsistent data types for active data part in system.parts_columns", table.Database, table.Name)
		}
	}
	return nil
}

func (ch *ClickHouse) GetSettingsValues(ctx context.Context, settings []interface{}) (map[string]string, error) {
	settingsValues := make([]struct {
		Name  string `ch:"name"`
		Value string `ch:"value"`
	}, 0)
	queryStr := "SELECT name, value FROM system.settings WHERE name IN (" + strings.Repeat("?, ", len(settings))
	queryStr = queryStr[:len(queryStr)-2]
	queryStr += ")"
	if err := ch.SelectContext(ctx, &settingsValues, queryStr, settings...); err != nil {
		return nil, errors.Wrap(err, "GetSettingsValues")
	}
	settingsValuesMap := map[string]string{}
	for _, v := range settingsValues {
		settingsValuesMap[v.Name] = v.Value
	}
	return settingsValuesMap, nil
}

func (ch *ClickHouse) CheckSettingsExists(ctx context.Context, settings map[string]bool) (map[string]bool, error) {
	isSettingsPresent := make([]struct {
		Name      string `ch:"name"`
		IsPresent uint64 `ch:"is_present"`
	}, 0)
	queryStr := "SELECT name, count(*) as is_present FROM system.settings WHERE name IN ("
	args := make([]interface{}, 0, len(settings))
	for k := range settings {
		queryStr += "?, "
		args = append(args, k)
	}
	queryStr = queryStr[:len(queryStr)-2]
	queryStr += ") GROUP BY name"
	if err := ch.SelectContext(ctx, &isSettingsPresent, queryStr, args...); err != nil {
		return nil, errors.Wrap(err, "CheckSettingsExists")
	}
	for _, item := range isSettingsPresent {
		settings[item.Name] = item.IsPresent > 0
	}
	return settings, nil
}

func (ch *ClickHouse) GetPreprocessedConfigPath(ctx context.Context) (string, error) {
	metadataPath, err := ch.getMetadataPath(ctx)
	if err != nil {
		return "/var/lib/clickhouse/preprocessed_configs", errors.Wrap(err, "GetPreprocessedConfigPath: get metadata path")
	}
	paths := strings.Split(metadataPath, "/")
	return path.Join("/", path.Join(paths[:len(paths)-1]...), "preprocessed_configs"), nil
}

func (ch *ClickHouse) ParseXML(ctx context.Context, configName string) (string, *xmlquery.Node, error) {
	preprocessedConfigPath, err := ch.GetPreprocessedConfigPath(ctx)
	if err != nil {
		return "", nil, errors.Wrap(err, "ch.GetPreprocessedConfigPath error")
	}
	var doc *xmlquery.Node
	configFile := path.Join(preprocessedConfigPath, configName)
	//to avoid race-condition, cause preprocessed_configs rewrites every second
	retry := retrier.New(retrier.ConstantBackoff(5, time.Millisecond*100), nil)
	retryErr := retry.RunCtx(ctx, func(ctx context.Context) error {
		f, openErr := os.Open(configFile)
		if openErr != nil {
			return openErr
		}
		defer func() {
			if closeErr := f.Close(); closeErr != nil {
				log.Error().Msgf("can't close %s error: %v", configFile, closeErr)
			}
		}()
		var parseErr error
		doc, parseErr = xmlquery.Parse(f)
		return parseErr
	})
	if retryErr != nil {
		xmlContent, readErr := os.ReadFile(configFile)
		if readErr != nil {
			log.Error().Err(readErr).Str("xmlContent", string(xmlContent)).Send()
			return configFile, nil, errors.Wrap(readErr, "ParseXML: read config file")
		}
		retryErr = errors.Wrapf(retryErr, "xmlquery.Parse(%s) error", configFile)
		return configFile, nil, retryErr
	}
	return configFile, doc, nil
}

var preprocessedXMLSettings = make(map[string]map[string]string)

// GetPreprocessedXMLSettings - @todo think about from_env and from_zookeeper corner cases
func (ch *ClickHouse) GetPreprocessedXMLSettings(ctx context.Context, settingsXPath map[string]string, fileName string) (map[string]string, error) {
	preprocessedPath, err := ch.GetPreprocessedConfigPath(ctx)
	if err != nil {
		return nil, errors.Wrap(err, "GetPreprocessedXMLSettings: get preprocessed config path")
	}
	resultSettings := make(map[string]string, len(settingsXPath))
	if _, exists := preprocessedXMLSettings[fileName]; !exists {
		preprocessedXMLSettings[fileName] = make(map[string]string)
	}
	var doc *xmlquery.Node
	for settingName, xpathExpr := range settingsXPath {
		if value, exists := preprocessedXMLSettings[fileName][settingName]; exists {
			resultSettings[settingName] = value
		} else {
			if doc == nil {
				configFile := path.Join(preprocessedPath, fileName)
				//to avoid race-condition, cause preprocessed_configs rewrites every second
				retry := retrier.New(retrier.ConstantBackoff(5, time.Millisecond*100), nil)
				retryErr := retry.RunCtx(ctx, func(ctx context.Context) error {
					f, openErr := os.Open(configFile)
					if openErr != nil {
						return openErr
					}
					defer func() {
						if closeErr := f.Close(); closeErr != nil {
							log.Error().Err(closeErr).Msgf("can't close %s", configFile)
						}
					}()
					var parseErr error
					doc, parseErr = xmlquery.Parse(f)
					return parseErr
				})
				if retryErr != nil {
					xmlContent, readErr := os.ReadFile(configFile)
					retryErr = errors.Wrapf(retryErr, "xmlquery.Parse(%s) error", configFile)
					log.Error().Err(readErr).Str("xmlContent", string(xmlContent)).Send()
					log.Error().Msg(retryErr.Error())
					return nil, retryErr
				}
			}
			for _, node := range xmlquery.Find(doc, xpathExpr) {
				resultSettings[settingName] = strings.Trim(node.InnerText(), " \t\r\n")
				preprocessedXMLSettings[fileName][settingName] = resultSettings[settingName]
			}
		}
	}
	return resultSettings, nil
}

var storagePolicyRE = regexp.MustCompile(`SETTINGS.+storage_policy[^=]*=[^']*'([^']+)'`)

func (ch *ClickHouse) ExtractStoragePolicy(query string) string {
	storagePolicy := "default"
	matches := storagePolicyRE.FindStringSubmatch(query)
	if len(matches) > 0 {
		storagePolicy = matches[1]
	}
	log.Debug().Msgf("extract storage_policy: %s, query: %s", storagePolicy, query)
	return storagePolicy
}
