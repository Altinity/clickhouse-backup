package backup

import (
	"context"
	"encoding/xml"
	stderrors "errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Altinity/clickhouse-backup/v2/pkg/metadata"
	"github.com/Altinity/clickhouse-backup/v2/pkg/partition"
	"github.com/Altinity/clickhouse-backup/v2/pkg/status"
	"github.com/Altinity/clickhouse-backup/v2/pkg/storage"
	"github.com/Altinity/clickhouse-backup/v2/pkg/utils"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/pkg/errors"
	"github.com/rs/zerolog/log"
	"golang.org/x/sync/errgroup"
)

// RestoreCloud restores a ClickHouse Cloud native backup (created by `BACKUP ... TO S3 / AzureBlobStorage`
// with proprietary Shared engines) onto an OSS / self-managed ClickHouse:
// reads the `.backup` manifest, resolves checksum-named metadata blobs, rewrites `Shared` database
// engine to `Atomic` and `Shared*MergeTree` to `Replicated*MergeTree`, applies the DDL and runs
// `RESTORE TABLE ... FROM S3(...) / AzureBlobStorage(...)` with allow_different_database_def/allow_different_table_def.
// https://github.com/Altinity/clickhouse-backup/issues/1508

const cloudManifestDefaultPrefixLength = 3

// cloudSkipDatabases - system databases never restored from a ClickHouse Cloud backup
var cloudSkipDatabases = map[string]struct{}{
	"system":                         {},
	"information_schema":             {},
	"INFORMATION_SCHEMA":             {},
	"_temporary_and_external_tables": {},
}

// longer names first so SharedMergeTree does not eat SharedReplacingMergeTree
var sharedMergeTreeRE = regexp.MustCompile(`\bShared(VersionedCollapsing|Replacing|Aggregating|Summing|Collapsing|Graphite|Coalescing|)MergeTree\b`)

// database engine Shared, but not SharedMergeTree / SharedSet / etc. (`\b` rejects a following word char)
var sharedDatabaseEngineRE = regexp.MustCompile(`(?i)(ENGINE\s*=\s*)Shared\b`)

// Cloud Shared* often has no zk args, OSS Replicated* needs them;
// the optional trailing `(` group replaces RE2-unsupported negative lookahead `(?!\s*\()`
var replicatedMergeTreeArgsRE = regexp.MustCompile(`(?i)ENGINE\s*=\s*Replicated(?:VersionedCollapsing|Replacing|Aggregating|Summing|Collapsing|Graphite|Coalescing)?MergeTree\b(\s*\()?`)

var cloudIfNotExistsRE = regexp.MustCompile(`(?i)^\s*CREATE\s+(DATABASE|TABLE|VIEW|MATERIALIZED\s+VIEW|DICTIONARY)\s+IF\s+NOT\s+EXISTS\b`)

// `BACKUP ... ON CLUSTER` stores every file under shards/<shard_num>/replicas/<replica_num>/
var cloudShardPrefixRE = regexp.MustCompile(`^shards/(\d+)/replicas/\d+/`)

// CREATE <kind> [IF NOT EXISTS] <name> [UUID '...'] - the position after which ON CLUSTER is injected
var cloudCreateHeaderRE = regexp.MustCompile("(?i)^\\s*CREATE\\s+(?:DATABASE|DICTIONARY|TABLE|(?:MATERIALIZED\\s+)?VIEW)\\s+(?:IF\\s+NOT\\s+EXISTS\\s+)?(?:`[^`]+`|\\w+)(?:\\s*\\.\\s*(?:`[^`]+`|\\w+))?(?:\\s+UUID\\s+'[^']+')?")
var cloudCreateKindRE = regexp.MustCompile(`(?i)^\s*CREATE\s+(DATABASE|MATERIALIZED\s+VIEW|VIEW|DICTIONARY|TABLE)\b`)
var cloudViewOrDictRE = regexp.MustCompile(`(?i)\bCREATE\s+((MATERIALIZED\s+)?VIEW|DICTIONARY)\b`)

type cloudManifestFile struct {
	Name      string `xml:"name"`
	Size      int64  `xml:"size"`
	Checksum  string `xml:"checksum"`
	DataFile  string `xml:"data_file"`
	UseBase   bool   `xml:"use_base"`
	ObjectKey string `xml:"object_key"`
}

type cloudBackupManifest struct {
	XMLName                  xml.Name            `xml:"config"`
	UUID                     string              `xml:"uuid"`
	BaseBackup               string              `xml:"base_backup"` // contains credentials, see storage.CloudBackupHeader
	BaseBackupUUID           string              `xml:"base_backup_uuid"`
	DataFileNameGenerator    string              `xml:"data_file_name_generator"`
	DataFileNamePrefixLength int                 `xml:"data_file_name_prefix_length"`
	Files                    []cloudManifestFile `xml:"contents>file"`
}

func parseCloudManifest(r io.Reader) (*cloudBackupManifest, error) {
	m := &cloudBackupManifest{}
	if err := xml.NewDecoder(r).Decode(m); err != nil {
		return nil, errors.Wrap(err, "can't parse .backup manifest")
	}
	if m.DataFileNameGenerator == "" {
		m.DataFileNameGenerator = "FirstFileName"
	}
	if m.DataFileNamePrefixLength == 0 {
		m.DataFileNamePrefixLength = cloudManifestDefaultPrefixLength
	}
	return m, nil
}

// blobKey maps a logical manifest entry to the backup-prefix-relative key of its blob
func (m *cloudBackupManifest) blobKey(f *cloudManifestFile) string {
	if f.DataFile != "" {
		return f.DataFile
	}
	if strings.EqualFold(m.DataFileNameGenerator, "checksum") && f.Checksum != "" {
		c := strings.ToLower(f.Checksum)
		if n := m.DataFileNamePrefixLength; 0 < n && n < len(c) {
			return c[:n] + "/" + c[n:]
		}
		return c
	}
	return f.Name
}

// cloudLogicalNames extracts (database, table) from `metadata/<db>.sql` / `metadata/<db>/<table>.sql`,
// names are percent-encoded in the backup layout and may carry a shards/<N>/replicas/<M>/ prefix
func cloudLogicalNames(name string) (string, string) {
	if m := cloudShardPrefixRE.FindString(name); m != "" {
		name = name[len(m):]
	}
	rel := strings.TrimSuffix(strings.TrimPrefix(name, "metadata/"), ".sql")
	parts := strings.SplitN(rel, "/", 2)
	db, table := parts[0], ""
	if len(parts) > 1 {
		table = parts[1]
	}
	if decoded, err := url.PathUnescape(db); err == nil {
		db = decoded
	}
	if decoded, err := url.PathUnescape(table); err == nil && table != "" {
		table = decoded
	}
	return db, table
}

// rewriteCloudSchema converts ClickHouse Cloud DDL to OSS DDL:
// database ENGINE = Shared -> Atomic, Shared*MergeTree -> Replicated*MergeTree (zk args added when absent),
// and injects IF NOT EXISTS so restore into a pre-created object is idempotent
func rewriteCloudSchema(sql, kind, replicatedZkPath, replicatedReplica string) string {
	out := sql
	if kind == "table" {
		out = sharedMergeTreeRE.ReplaceAllString(out, "Replicated${1}MergeTree")
		out = replicatedMergeTreeArgsRE.ReplaceAllStringFunc(out, func(m string) string {
			if strings.HasSuffix(m, "(") {
				return m
			}
			return fmt.Sprintf("%s(%s, %s)", m, replicatedZkPath, replicatedReplica)
		})
	} else if kind == "database" {
		out = sharedDatabaseEngineRE.ReplaceAllString(out, "${1}Atomic")
	}
	if cloudCreateKindRE.MatchString(out) && !cloudIfNotExistsRE.MatchString(out) {
		out = cloudCreateKindRE.ReplaceAllString(out, "${0} IF NOT EXISTS")
	}
	return out
}

// cloudDropKind - DROP statement object kind for the CREATE statement, DROP TABLE also covers views
func cloudDropKind(createSQL string) string {
	if m := cloudCreateKindRE.FindStringSubmatch(createSQL); m != nil && strings.EqualFold(m[1], "DICTIONARY") {
		return "DICTIONARY"
	}
	return "TABLE"
}

// cloudApplyOrder - DDL apply order inside one database: dictionaries and tables before views
func cloudApplyOrder(sql string) int {
	m := cloudCreateKindRE.FindStringSubmatch(sql)
	if m == nil {
		return 5
	}
	switch strings.ToUpper(strings.Join(strings.Fields(m[1]), " ")) {
	case "DATABASE":
		return 0
	case "DICTIONARY":
		return 1
	case "TABLE":
		return 2
	case "VIEW":
		return 3
	case "MATERIALIZED VIEW":
		return 4
	}
	return 5
}

func matchCloudTablePattern(tablePattern, db, table string) bool {
	if tablePattern == "" {
		return true
	}
	for _, pattern := range strings.Split(tablePattern, ",") {
		pattern = strings.Trim(pattern, " \r\t\n")
		if matched, _ := filepath.Match(pattern, db+"."+table); matched {
			return true
		}
	}
	return false
}

func cloudQuoteIdent(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

// restoreCloudRedact removes credentials from text destined for logs and error messages
func restoreCloudRedact(s string, secrets ...string) string {
	sort.Slice(secrets, func(i, j int) bool { return len(secrets[i]) > len(secrets[j]) })
	for _, secret := range secrets {
		if secret != "" {
			s = strings.ReplaceAll(s, secret, "***")
		}
	}
	return s
}

type RestoreCloudOptions struct {
	Prefix            string // key prefix of the backup inside the bucket/container (directory that contains `.backup`)
	Bucket            string
	Region            string
	Endpoint          string
	Container         string // azblob container, switches the source to AzureBlobStorage
	BasePrefix        string // prefix of the base backup for incremental backups with use_base, overrides the first `<base_backup>` of the .backup manifest
	S3RestoreURL      string // URL passed to RESTORE ... FROM S3('...'), default https://s3.<region>.amazonaws.com/<bucket>/<prefix>
	AzblobRestoreURL  string // blob endpoint passed to RESTORE ... FROM AzureBlobStorage(...), e.g. http://azurite:10000/devstoreaccount1, switches the source to AzureBlobStorage
	TablePattern      string
	Partitions        []string
	RestoreOnCluster  string // cluster name for CREATE/RESTORE ... ON CLUSTER, macros like {cluster} are resolved
	ReplicatedZkPath  string
	ReplicatedReplica string
	SkipEmptyTables   bool
	ContinueOnError   bool
	Drop              bool // DROP TABLE / DICTIONARY IF EXISTS ... SYNC before CREATE, to re-run a failed or interrupted restore
	Parallel          int  // tables restored concurrently inside one database, default runtime.NumCPU()
}

// cloudSource abstracts the backup storage (S3 / GCS-over-S3 / AzureBlobStorage) for RestoreCloud
type cloudSource struct {
	reader interface {
		GetFileReaderAbsolute(ctx context.Context, key string) (io.ReadCloser, error)
	}
	isNotFound func(error) bool
	// restoreLocation returns the FROM / base_backup clause of the RESTORE statement for a key prefix, contains credentials
	restoreLocation   func(prefix string) string
	secrets           []string // credentials to redact from logs and errors
	label             string   // human-readable source for logs, e.g. s3://bucket
	isAzblob          bool
	bucketOrContainer string
	close             func(ctx context.Context)
}

// connectCloudSourceS3 - S3 and any S3-compatible endpoint (GCS with HMAC keys, MinIO)
func (b *Backuper) connectCloudSourceS3(ctx context.Context, opts *RestoreCloudOptions, prefix string) (*cloudSource, error) {
	s3cfg := b.cfg.S3
	if opts.Bucket != "" {
		s3cfg.Bucket = opts.Bucket
	}
	if opts.Region != "" {
		s3cfg.Region = opts.Region
	}
	if opts.Endpoint != "" {
		s3cfg.Endpoint = opts.Endpoint
	}
	s3cfg.Path = ""
	s3cfg.ObjectDiskPath = ""
	if s3cfg.Bucket == "" {
		return nil, errors.New("provide --bucket or s3->bucket in config")
	}
	accessKey, secretKey := s3cfg.AccessKey, s3cfg.SecretKey
	if accessKey == "" {
		accessKey, secretKey = os.Getenv("AWS_ACCESS_KEY_ID"), os.Getenv("AWS_SECRET_ACCESS_KEY")
	}
	if accessKey == "" || secretKey == "" {
		// the bearer token covers only the requests of clickhouse-backup itself, see https://github.com/Altinity/clickhouse-backup/issues/1705
		if s3cfg.AssumeRoleARN == "" && s3cfg.AuthorizationTokenFile != "" {
			return nil, errors.New("s3->authorization_token_file only covers clickhouse-backup's own S3 requests, RESTORE ... FROM S3(...) is executed by clickhouse-server, which needs its own credentials: set AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY environment variables or use a config without authorization_token_file")
		}
		if s3cfg.AssumeRoleARN == "" {
			return nil, errors.New("provide s3->access_key and s3->secret_key in config, AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY environment variables, or s3->assume_role_arn for keyless IAM role access, RESTORE ... FROM S3(...) requires explicit credentials or extra_credentials(role_arn='...')")
		}
		// keyless IAM role: the Go S3 client resolves the STS AssumeRole base from the ambient
		// provider chain (shared credentials file, IRSA, EC2/ECS instance profile), and the RESTORE
		// statement carries only extra_credentials(role_arn=...) so the ClickHouse server signs the
		// STS AssumeRole call with its own ambient identity (use_environment_credentials defaults to true)
		accessKey, secretKey = "", ""
	}
	s3Client := &storage.S3{Config: &s3cfg, Concurrency: 1}
	if err := s3Client.Connect(ctx); err != nil {
		return nil, errors.Wrap(err, "can't connect to s3")
	}
	// --s3-restore-url points to the backup itself, a base backup prefix replaces its trailing prefix
	customRestoreURL := strings.TrimSuffix(opts.S3RestoreURL, "/")
	restoreURL := func(p string) string {
		if customRestoreURL != "" && p == prefix {
			return customRestoreURL
		}
		if customRestoreURL != "" && strings.HasSuffix(customRestoreURL, "/"+prefix) {
			return strings.TrimSuffix(customRestoreURL, prefix) + p
		}
		if s3cfg.Endpoint != "" {
			return fmt.Sprintf("%s/%s/%s", strings.TrimSuffix(s3cfg.Endpoint, "/"), s3cfg.Bucket, p)
		}
		return fmt.Sprintf("https://s3.%s.amazonaws.com/%s/%s", s3cfg.Region, s3cfg.Bucket, p)
	}
	// s3->assume_role_arn: the RESTORE reads the bucket with the assumed role's permissions,
	// the static keys (when present) only sign the STS AssumeRole call, without them the
	// ClickHouse server's ambient identity signs it (same semantics as the manifest reads above)
	restoreLocation := func(p string) string {
		switch {
		case s3cfg.AssumeRoleARN != "" && accessKey == "":
			return fmt.Sprintf("S3('%s', extra_credentials(role_arn = '%s'))", restoreURL(p), s3cfg.AssumeRoleARN)
		case s3cfg.AssumeRoleARN != "":
			return fmt.Sprintf("S3('%s', '%s', '%s', extra_credentials(role_arn = '%s'))", restoreURL(p), accessKey, secretKey, s3cfg.AssumeRoleARN)
		}
		return fmt.Sprintf("S3('%s', '%s', '%s')", restoreURL(p), accessKey, secretKey)
	}
	return &cloudSource{
		reader: s3Client,
		isNotFound: func(err error) bool {
			var noSuchKey *s3types.NoSuchKey
			return stderrors.As(err, &noSuchKey)
		},
		restoreLocation:   restoreLocation,
		secrets:           []string{accessKey, secretKey},
		label:             fmt.Sprintf("s3://%s", s3cfg.Bucket),
		bucketOrContainer: s3cfg.Bucket,
		close: func(ctx context.Context) {
			if closeErr := s3Client.Close(ctx); closeErr != nil {
				log.Warn().Msgf("can't close S3 connection: %v", closeErr)
			}
		},
	}, nil
}

// connectCloudSourceAzblob - AzureBlobStorage backup source (ClickHouse Cloud on Azure)
func (b *Backuper) connectCloudSourceAzblob(ctx context.Context, opts *RestoreCloudOptions, prefix string) (*cloudSource, error) {
	azcfg := b.cfg.AzureBlob
	if opts.Container != "" {
		azcfg.Container = opts.Container
	}
	azcfg.Path = ""
	azcfg.ObjectDiskPath = ""
	if azcfg.Container == "" {
		return nil, errors.New("provide --container or azblob->container in config")
	}
	if azcfg.AccountName == "" || azcfg.AccountKey == "" {
		return nil, errors.New("provide azblob->account_name and azblob->account_key in config, RESTORE ... FROM AzureBlobStorage(...) requires explicit credentials")
	}
	azClient := &storage.AzureBlob{Config: &azcfg}
	if err := azClient.Connect(ctx); err != nil {
		return nil, errors.Wrap(err, "can't connect to azblob")
	}
	blobEndpoint := strings.TrimSuffix(opts.AzblobRestoreURL, "/")
	protocol := azcfg.EndpointSchema
	if blobEndpoint == "" {
		endpointURL := url.URL{Scheme: azcfg.EndpointSchema}
		// https://github.com/Altinity/clickhouse-backup/issues/1031
		if azcfg.EndpointSuffix == "core.windows.net" {
			endpointURL.Host = azcfg.AccountName + ".blob." + azcfg.EndpointSuffix
		} else {
			endpointURL.Host = azcfg.EndpointSuffix
			endpointURL.Path = azcfg.AccountName
		}
		blobEndpoint = endpointURL.String()
	} else if scheme, _, found := strings.Cut(blobEndpoint, "://"); found {
		protocol = scheme
	}
	connectionString := fmt.Sprintf("DefaultEndpointsProtocol=%s;AccountName=%s;AccountKey=%s;BlobEndpoint=%s;", protocol, azcfg.AccountName, azcfg.AccountKey, blobEndpoint)
	return &cloudSource{
		reader: azClient,
		isNotFound: func(err error) bool {
			return bloberror.HasCode(err, bloberror.BlobNotFound)
		},
		restoreLocation: func(p string) string {
			return fmt.Sprintf("AzureBlobStorage('%s', '%s', '%s/')", connectionString, azcfg.Container, p)
		},
		secrets:           []string{azcfg.AccountKey},
		label:             fmt.Sprintf("azblob://%s", azcfg.Container),
		isAzblob:          true,
		bucketOrContainer: azcfg.Container,
		close: func(ctx context.Context) {
			if closeErr := azClient.Close(ctx); closeErr != nil {
				log.Warn().Msgf("can't close AzureBlob connection: %v", closeErr)
			}
		},
	}, nil
}

func (b *Backuper) RestoreCloud(opts RestoreCloudOptions, commandId int) error {
	if opts.Prefix == "" {
		return errors.New("backup prefix must be defined")
	}
	if b.cfg.ClickHouse.SkipRestoreNonShardedReplicatedTables {
		return errors.New("skip_restore_non_sharded_replicated_tables is not supported by restore_cloud, see https://github.com/Altinity/clickhouse-backup/issues/1181")
	}
	if opts.ReplicatedZkPath == "" {
		opts.ReplicatedZkPath = "'/clickhouse/tables/{uuid}/{shard}'"
	}
	if opts.ReplicatedReplica == "" {
		opts.ReplicatedReplica = "'{replica}'"
	}
	if opts.Parallel < 1 {
		opts.Parallel = runtime.NumCPU()
	}
	// the connection pool shall fit --parallel concurrent statements, Connect reads MaxConnections;
	// restore the configured value afterwards, the config is shared with other commands in server mode
	if b.cfg.ClickHouse.MaxConnections < opts.Parallel {
		configuredMaxConnections := b.cfg.ClickHouse.MaxConnections
		b.cfg.ClickHouse.MaxConnections = opts.Parallel
		defer func() { b.cfg.ClickHouse.MaxConnections = configuredMaxConnections }()
	}
	ctx, cancel, err := status.Current.GetContextWithCancel(commandId)
	if err != nil {
		return errors.Wrap(err, "status.Current.GetContextWithCancel")
	}
	ctx, cancel = context.WithCancel(ctx)
	defer cancel()

	startRestoreCloud := time.Now()
	if err = b.ch.Connect(); err != nil {
		return errors.Wrap(err, "can't connect to clickhouse")
	}
	defer b.ch.Close()

	prefix := strings.Trim(opts.Prefix, "/")
	basePrefix := strings.Trim(opts.BasePrefix, "/")
	var source *cloudSource
	if opts.Container != "" || opts.AzblobRestoreURL != "" || b.cfg.General.RemoteStorage == "azblob" {
		source, err = b.connectCloudSourceAzblob(ctx, &opts, prefix)
	} else {
		source, err = b.connectCloudSourceS3(ctx, &opts, prefix)
	}
	if err != nil {
		return err
	}
	defer source.close(ctx)

	manifestKey := path.Join(prefix, ".backup")
	log.Info().Msgf("read %s/%s", source.label, manifestKey)
	manifestReader, err := source.reader.GetFileReaderAbsolute(ctx, manifestKey)
	if err != nil {
		return errors.Wrapf(err, "can't read %s/%s", source.label, manifestKey)
	}
	manifest, err := parseCloudManifest(manifestReader)
	_ = manifestReader.Close()
	if err != nil {
		return err
	}
	log.Info().Msgf("manifest generator=%s prefix_length=%d files=%d", manifest.DataFileNameGenerator, manifest.DataFileNamePrefixLength, len(manifest.Files))
	basePrefixes, err := b.resolveCloudBaseChain(ctx, source, manifest, basePrefix)
	if err != nil {
		return errors.Errorf("%s", restoreCloudRedact(err.Error(), source.secrets...))
	}
	// RESTORE takes the base backup location with credentials from `<base_backup>`, it is replaced with the
	// resolved location readable with the configured credentials, deeper bases are still read from their own .backup
	restoreSettings := "allow_different_database_def=1, allow_different_table_def=1"
	if len(basePrefixes) > 0 {
		restoreSettings = "base_backup = " + source.restoreLocation(basePrefixes[0]) + ", " + restoreSettings
	}

	// group manifest entries: database DDL, table DDL and logical data bytes per table,
	// `BACKUP ... ON CLUSTER` prefixes every name with shards/<shard_num>/replicas/<replica_num>/
	dbDDLFiles := map[string]*cloudManifestFile{}
	tableDDLFiles := map[string][]*cloudManifestFile{}
	seenTableDDL := map[[2]string]struct{}{}
	dataBytes := map[[2]string]int64{}
	backupShards := map[string]struct{}{}
	for i := range manifest.Files {
		f := &manifest.Files[i]
		name, shard := f.Name, "1"
		if m := cloudShardPrefixRE.FindStringSubmatch(name); m != nil {
			shard = m[1]
			name = name[len(m[0]):]
			backupShards[shard] = struct{}{}
		}
		if strings.HasPrefix(name, "data/") {
			parts := strings.Split(name, "/")
			if len(parts) < 3 {
				continue
			}
			db, table := parts[1], parts[2]
			if decoded, decodeErr := url.PathUnescape(db); decodeErr == nil {
				db = decoded
			}
			if decoded, decodeErr := url.PathUnescape(table); decodeErr == nil {
				table = decoded
			}
			dataBytes[[2]string{db, table}] += f.Size
			continue
		}
		if !strings.HasPrefix(name, "metadata/") || !strings.HasSuffix(name, ".sql") {
			continue
		}
		db, table := cloudLogicalNames(name)
		if table == "" {
			dbDDLFiles[db] = f
		} else if _, seen := seenTableDDL[[2]string{db, table}]; !seen {
			// each shard carries its own copy of the DDL, restore the first one on the whole cluster
			seenTableDDL[[2]string{db, table}] = struct{}{}
			tableDDLFiles[db] = append(tableDDLFiles[db], f)
		}
	}

	onClusterSQL, err := b.checkCloudClusterTopology(ctx, opts.RestoreOnCluster, len(backupShards))
	if err != nil {
		return err
	}

	databases := make([]string, 0, len(tableDDLFiles)+len(dbDDLFiles))
	for db := range tableDDLFiles {
		databases = append(databases, db)
	}
	for db := range dbDDLFiles {
		if _, exists := tableDDLFiles[db]; !exists {
			databases = append(databases, db)
		}
	}
	sort.Strings(databases)

	errorsCount := 0
	var errorsMu sync.Mutex
	handleError := func(what string, handledErr error) error {
		errorsMu.Lock()
		defer errorsMu.Unlock()
		errorsCount++
		redacted := errors.Errorf("%s: %s", what, restoreCloudRedact(handledErr.Error(), source.secrets...))
		if opts.ContinueOnError {
			log.Error().Msgf("%v", redacted)
			return nil
		}
		return redacted
	}

	for _, database := range databases {
		if _, skip := cloudSkipDatabases[database]; skip {
			continue
		}
		// collect table DDLs first, so a database whose tables are all filtered out is not created
		type tableDDL struct {
			table         string
			sql           string
			partitionsSQL string // " PARTITIONS ..." clause of RESTORE TABLE, empty when no --partitions filter applies
		}
		tableDDLs := make([]tableDDL, 0, len(tableDDLFiles[database]))
		for _, f := range tableDDLFiles[database] {
			_, table := cloudLogicalNames(f.Name)
			if !matchCloudTablePattern(opts.TablePattern, database, table) {
				continue
			}
			if b.shouldSkipByTableName(fmt.Sprintf("%s.%s", database, table)) {
				log.Info().Msgf("skip %s.%s by clickhouse->skip_tables", database, table)
				continue
			}
			if opts.SkipEmptyTables && dataBytes[[2]string{database, table}] == 0 {
				log.Info().Msgf("skip empty %s.%s (no data files in backup)", database, table)
				continue
			}
			if f.Size == 0 {
				log.Info().Msgf("skip empty %s", f.Name)
				continue
			}
			ddl, fetchErr := b.fetchCloudBlob(ctx, source, manifest, f, prefix, basePrefixes)
			if fetchErr != nil {
				if handledErr := handleError(fmt.Sprintf("fetch %s.%s", database, table), fetchErr); handledErr != nil {
					return handledErr
				}
				continue
			}
			rewrittenDDL := rewriteCloudSchema(ddl, "table", opts.ReplicatedZkPath, opts.ReplicatedReplica)
			partitionsSQL, partitionsMatched, partitionsErr := b.cloudRestorePartitionsSQL(ctx, database, table, rewrittenDDL, opts.Partitions)
			if partitionsErr != nil {
				return partitionsErr
			}
			if !partitionsMatched {
				log.Info().Msgf("skip %s.%s (no matching --partitions)", database, table)
				continue
			}
			tableDDLs = append(tableDDLs, tableDDL{table: table, sql: rewrittenDDL, partitionsSQL: partitionsSQL})
		}
		if len(tableDDLs) == 0 && (opts.TablePattern != "" || len(opts.Partitions) > 0) {
			continue
		}
		log.Info().Msgf("######## database %s ########", database)
		if f, exists := dbDDLFiles[database]; exists && f.Size > 0 {
			ddl, fetchErr := b.fetchCloudBlob(ctx, source, manifest, f, prefix, basePrefixes)
			if fetchErr == nil {
				fetchErr = b.restoreCloudExec(ctx, injectCloudOnCluster(rewriteCloudSchema(ddl, "database", "", ""), onClusterSQL), fmt.Sprintf("database %s", database), source.secrets)
			}
			if fetchErr != nil {
				if handledErr := handleError(fmt.Sprintf("database %s", database), fetchErr); handledErr != nil {
					return handledErr
				}
				continue
			}
		}
		sort.SliceStable(tableDDLs, func(i, j int) bool {
			iOrder, jOrder := cloudApplyOrder(tableDDLs[i].sql), cloudApplyOrder(tableDDLs[j].sql)
			if iOrder != jOrder {
				return iOrder < jOrder
			}
			return tableDDLs[i].table < tableDDLs[j].table
		})
		// objects of the same apply order don't depend on each other and are restored in parallel,
		// the next order (views after tables) starts when the previous one is complete
		for start := 0; start < len(tableDDLs); {
			end := start + 1
			for end < len(tableDDLs) && cloudApplyOrder(tableDDLs[end].sql) == cloudApplyOrder(tableDDLs[start].sql) {
				end++
			}
			tablesGroup, tablesCtx := errgroup.WithContext(ctx)
			tablesGroup.SetLimit(opts.Parallel)
			for _, t := range tableDDLs[start:end] {
				tablesGroup.Go(func() error {
					label := fmt.Sprintf("%s.%s", database, t.table)
					var restoreErr error
					if opts.Drop {
						dropSQL := fmt.Sprintf("DROP %s IF EXISTS %s.%s%s SYNC", cloudDropKind(t.sql), cloudQuoteIdent(database), cloudQuoteIdent(t.table), onClusterSQL)
						restoreErr = b.restoreCloudExec(tablesCtx, dropSQL, fmt.Sprintf("drop %s", label), source.secrets)
					}
					if restoreErr == nil {
						restoreErr = b.restoreCloudExec(tablesCtx, injectCloudOnCluster(t.sql, onClusterSQL), fmt.Sprintf("table %s", label), source.secrets)
					}
					if restoreErr == nil {
						restoreSQL := fmt.Sprintf(
							"RESTORE TABLE %s.%s%s%s FROM %s SETTINGS %s",
							cloudQuoteIdent(database), cloudQuoteIdent(t.table), t.partitionsSQL, onClusterSQL, source.restoreLocation(prefix), restoreSettings,
						)
						restoreErr = b.restoreCloudExec(tablesCtx, restoreSQL, fmt.Sprintf("RESTORE TABLE %s", label), source.secrets)
					}
					if restoreErr != nil {
						return handleError(label, restoreErr)
					}
					return nil
				})
			}
			if err = tablesGroup.Wait(); err != nil {
				return err
			}
			start = end
		}
	}
	if errorsCount > 0 {
		return errors.Errorf("restore_cloud finished with %d error(s)", errorsCount)
	}
	log.Info().Fields(map[string]interface{}{
		"prefix":    prefix,
		"source":    source.label,
		"operation": "restore_cloud",
		"duration":  utils.HumanizeDuration(time.Since(startRestoreCloud)),
	}).Msg("done")
	return nil
}

// checkCloudClusterTopology resolves macros in --restore-on-cluster and verifies the cluster has
// the same number of shards as the backup (replica counts may differ, ReplicatedMergeTree
// replicates the restored data); returns the ` ON CLUSTER '...'` clause
func (b *Backuper) checkCloudClusterTopology(ctx context.Context, restoreOnCluster string, backupShardsCount int) (string, error) {
	if backupShardsCount == 0 {
		backupShardsCount = 1
	}
	if restoreOnCluster == "" {
		if backupShardsCount > 1 {
			return "", errors.Errorf("backup was created with ON CLUSTER and contains %d shards, pass --restore-on-cluster", backupShardsCount)
		}
		return "", nil
	}
	cluster, err := b.ch.ApplyMacros(ctx, restoreOnCluster)
	if err != nil {
		return "", errors.Wrapf(err, "can't resolve macros in --restore-on-cluster=%s", restoreOnCluster)
	}
	topology := make([]struct {
		Shards uint64 `ch:"shards"`
	}, 0)
	query := "SELECT uniqExact(shard_num) AS shards " +
		"FROM system.clusters WHERE cluster=? SETTINGS empty_result_for_aggregation_by_empty_set=0"
	if err = b.ch.SelectContext(ctx, &topology, query, cluster); err != nil {
		return "", errors.Wrap(err, "can't get cluster topology from system.clusters")
	}
	if len(topology) == 0 || topology[0].Shards == 0 {
		return "", errors.Errorf("cluster '%s' not found in system.clusters", cluster)
	}
	if int(topology[0].Shards) != backupShardsCount {
		return "", errors.Errorf("backup contains %d shard(s) but cluster '%s' has %d shard(s), topology must match by shards (replica counts may differ)", backupShardsCount, cluster, topology[0].Shards)
	}
	log.Info().Msgf("restore on cluster '%s': %d shard(s) match the backup", cluster, topology[0].Shards)
	return fmt.Sprintf(" ON CLUSTER '%s'", strings.ReplaceAll(cluster, "'", "\\'")), nil
}

// injectCloudOnCluster inserts the ` ON CLUSTER '...'` clause after
// `CREATE <kind> [IF NOT EXISTS] <name> [UUID '...']`
func injectCloudOnCluster(sql, onClusterSQL string) string {
	if onClusterSQL == "" {
		return sql
	}
	loc := cloudCreateHeaderRE.FindStringIndex(sql)
	if loc == nil {
		return sql
	}
	return sql[:loc[1]] + onClusterSQL + sql[loc[1]:]
}

// cloudRestorePartitionsSQL builds the ` PARTITIONS ...` clause of RESTORE TABLE from --partitions,
// same formats and semantics as the regular restore (see restoreEmbedded);
// the second result is false when the table has no matching partitions and must be skipped
func (b *Backuper) cloudRestorePartitionsSQL(ctx context.Context, database, table, createSQL string, partitions []string) (string, bool, error) {
	if len(partitions) == 0 {
		return "", true, nil
	}
	_, partitionsNameList, err := partition.ConvertPartitionsToIdsMapAndNamesList(ctx, b.ch, nil, ListOfTables{&metadata.TableMetadata{Database: database, Table: table, Query: createSQL}}, partitions)
	if err != nil {
		return "", false, err
	}
	tablePartitions := partitionsNameList[metadata.TableTitle{Database: database, Table: table}]
	if len(tablePartitions) == 0 {
		return "", false, nil
	}
	// `*` restores all partitions, views and dictionaries don't accept a PARTITIONS clause
	if tablePartitions[0] == "*" || cloudViewOrDictRE.MatchString(createSQL) {
		return "", true, nil
	}
	partitionsSQL := fmt.Sprintf("ID '%s'", strings.Join(tablePartitions, "',ID '"))
	if strings.HasPrefix(partitionsSQL, "ID '(") {
		partitionsSQL = strings.Join(tablePartitions, ",")
	}
	return " PARTITIONS " + partitionsSQL, true, nil
}

// fetchCloudBlob downloads a manifest entry, resolving its blob key and falling back between the
// backup prefix and the base backups chain prefixes (incremental backups store unchanged files in the base)
func (b *Backuper) fetchCloudBlob(ctx context.Context, source *cloudSource, manifest *cloudBackupManifest, f *cloudManifestFile, prefix string, basePrefixes []string) (string, error) {
	blob := manifest.blobKey(f)
	prefixes := append([]string{prefix}, basePrefixes...)
	if f.UseBase && len(basePrefixes) > 0 {
		prefixes = append(append([]string{}, basePrefixes...), prefix)
	}
	var lastErr error
	for _, p := range prefixes {
		key := path.Join(p, blob)
		reader, err := source.reader.GetFileReaderAbsolute(ctx, key)
		if err != nil {
			if source.isNotFound(err) {
				lastErr = err
				continue
			}
			return "", err
		}
		content, readErr := io.ReadAll(reader)
		_ = reader.Close()
		if readErr != nil {
			return "", errors.Wrapf(readErr, "can't read %s", key)
		}
		log.Debug().Msgf("fetched %s -> %s (%d bytes)", f.Name, key, len(content))
		return string(content), nil
	}
	return "", errors.Wrapf(lastErr, "blob %s for %s not found under %v", blob, f.Name, prefixes)
}

// restoreCloudExec executes one DDL / RESTORE statement, honoring --dry-run
func (b *Backuper) restoreCloudExec(ctx context.Context, sql, what string, secrets []string) error {
	logSQL := restoreCloudRedact(sql, secrets...)
	if b.DryRun {
		log.Info().Msgf("DRY-RUN %s: %s", what, logSQL)
		return nil
	}
	log.Info().Msgf("=== %s ===\n%s", what, logSQL)
	if err := b.ch.QueryContext(ctx, sql); err != nil {
		return errors.Errorf("%s", restoreCloudRedact(err.Error(), secrets...))
	}
	return nil
}

// remoteCloudBackupPrefix returns the key prefix of backupName inside the bucket/container when the remote backup has
// ClickHouse Cloud / native BACKUP layout (`.backup` without metadata.json), empty string for a regular backup,
// https://github.com/Altinity/clickhouse-backup/issues/1574
// tags of a regular remote backup are returned too, restore_remote decides embedded ON CLUSTER fan-out by them,
// https://github.com/Altinity/clickhouse-backup/issues/1671
func (b *Backuper) remoteCloudBackupPrefix(ctx context.Context, backupName string) (prefix string, tags string, err error) {
	if b.cfg.General.RemoteStorage == "none" || b.cfg.General.RemoteStorage == "custom" {
		return "", "", nil
	}
	if !b.ch.IsOpen {
		if err := b.ch.Connect(); err != nil {
			return "", "", errors.Wrap(err, "can't connect to clickhouse")
		}
		defer b.ch.Close()
	}
	// NewBackupDestination resolves macros in s3->path / azblob->path of b.cfg in place
	bd, err := storage.NewBackupDestination(ctx, b.cfg, b.ch, "")
	if err != nil {
		return "", "", errors.Wrap(err, "NewBackupDestination")
	}
	if err = bd.Connect(ctx); err != nil {
		return "", "", errors.Wrap(err, "bd.Connect")
	}
	defer func() {
		if closeErr := bd.Close(ctx); closeErr != nil {
			log.Warn().Msgf("can't close BackupDestination error: %v", closeErr)
		}
	}()
	backupList, err := bd.BackupList(ctx, true, backupName)
	if err != nil {
		return "", "", errors.Wrap(err, "bd.BackupList")
	}
	if len(backupList) != 1 {
		return "", "", nil
	}
	if backupList[0].DataFormat != storage.CloudBackupDataFormat {
		return "", backupList[0].Tags, nil
	}
	switch b.cfg.General.RemoteStorage {
	case "s3":
		return path.Join(b.cfg.S3.Path, backupName), "", nil
	case "azblob":
		return path.Join(b.cfg.AzureBlob.Path, backupName), "", nil
	}
	return "", "", errors.Errorf("'%s' has ClickHouse Cloud / native BACKUP layout, restore_remote supports it only with `remote_storage: s3` or `remote_storage: azblob`, got `%s`, use restore_cloud with s3 or azblob config section", backupName, b.cfg.General.RemoteStorage)
}

// cloudUnsupportedRestoreRemoteOptions - restore_remote options which restore_cloud can't apply, restore fails
// instead of silently ignoring them
func cloudUnsupportedRestoreRemoteOptions(databaseMapping, tableMapping, skipProjections []string, schemaOnly, dataOnly, ignoreDependencies, restoreRBAC, rbacOnly, restoreConfigs, configsOnly, restoreNamedCollections, namedCollectionsOnly, resume, schemaAsAttach, replicatedCopyToDetached, hardlinkExistsFiles, streaming bool) []string {
	unsupported := make([]string, 0)
	for _, option := range []struct {
		name string
		set  bool
	}{
		{"--restore-database-mapping", len(databaseMapping) > 0},
		{"--restore-table-mapping", len(tableMapping) > 0},
		{"--skip-projections", len(skipProjections) > 0},
		{"--schema", schemaOnly},
		{"--data", dataOnly},
		{"--ignore-dependencies", ignoreDependencies},
		{"--rbac", restoreRBAC},
		{"--rbac-only", rbacOnly},
		{"--configs", restoreConfigs},
		{"--configs-only", configsOnly},
		{"--named-collections", restoreNamedCollections},
		{"--named-collections-only", namedCollectionsOnly},
		{"--resume", resume},
		{"--restore-schema-as-attach", schemaAsAttach},
		{"--replicated-copy-to-detached", replicatedCopyToDetached},
		{"--hardlink-exists-files", hardlinkExistsFiles},
		{"--streaming", streaming},
	} {
		if option.set {
			unsupported = append(unsupported, option.name)
		}
	}
	return unsupported
}

// resolveCloudBaseChain returns the key prefixes of the base backups chain of an incremental backup, the nearest base
// first, each base is resolved from `<base_backup>` of the previous `.backup` and verified by `<base_backup_uuid>`,
// basePrefix (--base-prefix) overrides the first base, e.g. when the backups were copied from another bucket
func (b *Backuper) resolveCloudBaseChain(ctx context.Context, source *cloudSource, manifest *cloudBackupManifest, basePrefix string) ([]string, error) {
	// a manifest without <base_backup> keeps the behavior of --base-prefix before base auto-detection
	if manifest.BaseBackup == "" {
		if basePrefix != "" {
			return []string{basePrefix}, nil
		}
		return nil, nil
	}
	chain := make([]string, 0)
	seen := map[string]struct{}{}
	baseBackup, baseUUID := manifest.BaseBackup, manifest.BaseBackupUUID
	for baseBackup != "" {
		loc, err := storage.ParseCloudBackupLocation(baseBackup)
		if err != nil {
			return nil, err
		}
		source.secrets = append(source.secrets, loc.Secrets...)
		p := basePrefix
		if len(chain) > 0 || p == "" {
			key, found := loc.KeyIn(source.bucketOrContainer)
			if !found || loc.IsAzureBlob() != source.isAzblob {
				if len(chain) == 0 {
					return nil, errors.Errorf("base backup %s is not stored in %s, pass --base-prefix when the backups were copied there", loc.String(), source.label)
				}
				log.Warn().Msgf("base backup %s of %s is not stored in %s, RESTORE reads it with the location and credentials from %s/.backup", loc.String(), chain[len(chain)-1], source.label, chain[len(chain)-1])
				break
			}
			p = key
		}
		if _, cycle := seen[p]; cycle {
			return nil, errors.Errorf("base backups chain has a cycle at %s", p)
		}
		seen[p] = struct{}{}
		manifestKey := path.Join(p, ".backup")
		reader, err := source.reader.GetFileReaderAbsolute(ctx, manifestKey)
		if err != nil {
			return nil, errors.Wrapf(err, "can't read base backup %s/%s", source.label, manifestKey)
		}
		header, err := storage.ReadCloudBackupHeader(reader)
		_ = reader.Close()
		if err != nil {
			return nil, errors.Wrapf(err, "can't parse base backup %s/%s", source.label, manifestKey)
		}
		if baseUUID != "" && header.UUID != baseUUID {
			return nil, errors.Errorf("base backup %s/%s has uuid %s, expected %s", source.label, p, header.UUID, baseUUID)
		}
		log.Info().Msgf("base backup %s/%s uuid=%s", source.label, p, header.UUID)
		chain = append(chain, p)
		baseBackup, baseUUID = header.BaseBackup, header.BaseBackupUUID
	}
	return chain, nil
}
