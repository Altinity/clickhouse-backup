package config

import (
	"crypto/tls"
	"fmt"
	"math"
	"os"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Altinity/clickhouse-backup/v2/pkg/log_helper"
	"github.com/Altinity/clickhouse-backup/v2/pkg/status"
	"github.com/aws/aws-sdk-go-v2/aws"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/google/shlex"
	"github.com/kelseyhightower/envconfig"
	"github.com/pkg/errors"
	"github.com/rs/zerolog/log"
	"github.com/urfave/cli/v3"
	"gopkg.in/yaml.v3"
)

const (
	DefaultConfigPath = "/etc/clickhouse-backup/config.yml"
	maskedEnvValue    = "[MASKED]"
)

var sensitiveEnvNameTokens = []string{
	"PASSWORD",
	"SECRET",
	"ACCESS_KEY",
	"SECRET_KEY",
	"ACCOUNT_KEY",
	"SSE_KEY",
	"SSE_CUSTOMER_KEY",
	"ENCRYPTION_KEY",
	"TOKEN",
	"CREDENTIAL",
	"PRIVATE_KEY",
	"SAS",
	"CONNECTION_STRING",
}

// Config - config file format
type Config struct {
	General    GeneralConfig    `yaml:"general" envconfig:"_"`
	ClickHouse ClickHouseConfig `yaml:"clickhouse" envconfig:"_"`
	S3         S3Config         `yaml:"s3" envconfig:"_"`
	GCS        GCSConfig        `yaml:"gcs" envconfig:"_"`
	COS        COSConfig        `yaml:"cos" envconfig:"_"`
	API        APIConfig        `yaml:"api" envconfig:"_"`
	FTP        FTPConfig        `yaml:"ftp" envconfig:"_"`
	SFTP       SFTPConfig       `yaml:"sftp" envconfig:"_"`
	AzureBlob  AzureBlobConfig  `yaml:"azblob" envconfig:"_"`
	Custom     CustomConfig     `yaml:"custom" envconfig:"_"`
	// Mutex to protect concurrent access when applying macros
	mu sync.Mutex `yaml:"-"`
}

// Lock acquires the config mutex
func (cfg *Config) Lock() {
	cfg.mu.Lock()
}

// Unlock releases the config mutex
func (cfg *Config) Unlock() {
	cfg.mu.Unlock()
}

// GeneralConfig - general setting section
type GeneralConfig struct {
	RemoteStorage       string `yaml:"remote_storage" envconfig:"REMOTE_STORAGE"`
	MaxFileSize         int64  `yaml:"max_file_size" envconfig:"MAX_FILE_SIZE"`
	BackupsToKeepLocal  int    `yaml:"backups_to_keep_local" envconfig:"BACKUPS_TO_KEEP_LOCAL"`
	BackupsToKeepRemote int    `yaml:"backups_to_keep_remote" envconfig:"BACKUPS_TO_KEEP_REMOTE"`
	LogLevel            string `yaml:"log_level" envconfig:"LOG_LEVEL"`
	// DisableEnvironmentOverride - when true, config values come only from the YAML config file: environment variables (envconfig) and the `--env` CLI flag are ignored during config loading.
	// Protects against accidental overrides such as Kubernetes service-discovery variables (a `clickhouse` Service in the same namespace exports CLICKHOUSE_PORT=tcp://...), see https://github.com/Altinity/clickhouse-backup/issues/1079
	// `ignored:"true"` makes this option settable only from the config file, never from the environment it disables
	DisableEnvironmentOverride bool  `yaml:"disable_environment_override" ignored:"true"`
	AllowEmptyBackups          bool  `yaml:"allow_empty_backups" envconfig:"ALLOW_EMPTY_BACKUPS"`
	DownloadConcurrency        uint8 `yaml:"download_concurrency" envconfig:"DOWNLOAD_CONCURRENCY"`
	// DownloadTransferConcurrency - global limit of concurrent part/archive transfers of one `download`, shared by all tables,
	// so the last remaining table can use the whole budget instead of only `download_concurrency` slots of its own;
	// 0 means auto = download_concurrency^2 (the current worst case, so no extra connections), a negative value keeps the legacy per-table limit,
	// see https://github.com/Altinity/clickhouse-backup/issues/1591
	DownloadTransferConcurrency int `yaml:"download_transfer_concurrency" envconfig:"DOWNLOAD_TRANSFER_CONCURRENCY"`
	// DownloadTableOrder - order in which tables are dispatched by `download`: `largest_first` (default) or `metadata` (legacy),
	// see https://github.com/Altinity/clickhouse-backup/issues/1591
	DownloadTableOrder string `yaml:"download_table_order" envconfig:"DOWNLOAD_TABLE_ORDER"`
	UploadConcurrency  uint8  `yaml:"upload_concurrency" envconfig:"UPLOAD_CONCURRENCY"`
	// FileTransferConcurrency - max concurrent file streams inside one data part with `compression_format: none`, 1 (default) keeps
	// the sequential transfer; extra streams only take free slots of the global transfer budget (download_transfer_concurrency for
	// download, upload_concurrency^2 for upload), so they never raise the total number of connections,
	// see https://github.com/Altinity/clickhouse-backup/issues/1454
	FileTransferConcurrency int `yaml:"file_transfer_concurrency" envconfig:"FILE_TRANSFER_CONCURRENCY"`
	// RebaseConcurrency - how many tables process in parallel during `rebase` command execution
	// and how many CopyObject requests run in parallel inside each table, see https://github.com/Altinity/clickhouse-backup/issues/1648
	RebaseConcurrency uint8 `yaml:"rebase_concurrency" envconfig:"REBASE_CONCURRENCY"`
	// RebaseBeforeRemoveOldRemote - when `backups_to_keep_remote` deletion is blocked by `required_backup` links from kept backups,
	// rebase the oldest kept increment (same as the `rebase` command), so the whole out-of-window chain becomes deletable;
	// rebase failure is not fatal and falls back to the legacy behavior where required backups stay on remote storage
	RebaseBeforeRemoveOldRemote bool `yaml:"rebase_before_remove_old_remote" envconfig:"REBASE_BEFORE_REMOVE_OLD_REMOTE"`
	// RebaseDuringDelete - when `delete remote <backup>` is blocked because other backups depend on it via `required_backup`,
	// rebase every dependent increment first (same as the `rebase` command), so the chain stays restorable and the backup becomes deletable;
	// rebase copies the deleted backup parts into its dependents, so deletion time grows with the copied data size,
	// rebase failure is fatal and the backup is not deleted, see https://github.com/Altinity/clickhouse-backup/issues/1493
	RebaseDuringDelete        bool   `yaml:"rebase_during_delete" envconfig:"REBASE_DURING_DELETE"`
	UploadMaxBytesPerSecond   uint64 `yaml:"upload_max_bytes_per_second" envconfig:"UPLOAD_MAX_BYTES_PER_SECOND"`
	DownloadMaxBytesPerSecond uint64 `yaml:"download_max_bytes_per_second" envconfig:"DOWNLOAD_MAX_BYTES_PER_SECOND"`
	// DownloadDiskLimit - refuse `download` and `restore_remote` when usage of any local disk would exceed this percent (1..100) after download,
	// 0 (default) disables the check, `--disk-limit` CLI argument overrides it per command, see https://github.com/Altinity/clickhouse-backup/issues/1458
	DownloadDiskLimit int `yaml:"download_disk_limit" envconfig:"DOWNLOAD_DISK_LIMIT"`
	// AllowMissingFilesOnDownload - salvage mode for partially corrupted remote backups: when a data part file
	// is missing on remote storage (404/NoSuchKey/BlobNotFound) `download` and `restore_remote` skip the part with
	// an error-level log and drop it from the local table metadata instead of failing, metadata files are never skipped,
	// `--allow-missing-files` CLI argument overrides it per command, see https://github.com/Altinity/clickhouse-backup/issues/1456
	AllowMissingFilesOnDownload bool `yaml:"allow_missing_files_on_download" envconfig:"ALLOW_MISSING_FILES_ON_DOWNLOAD"`
	// MaxBrokenPartRatio - maximum allowed fraction (0..1) of broken data parts that still produces a
	// successful but partial backup during backup creation (`create`, and the create stage of
	// `create_remote`). 0 (default) preserves legacy behavior where any broken part aborts the whole
	// backup. When >0 and the observed broken/total part ratio stays at or below this value, creation
	// skips the broken parts, logs a warning and the backup is marked successful, see
	// https://github.com/Altinity/clickhouse-backup/issues/1418
	MaxBrokenPartRatio float64 `yaml:"max_broken_part_ratio" envconfig:"MAX_BROKEN_PART_RATIO"`
	// PipeBufferSize - size of the in-memory ring buffer between the compression and the upload/download stream handlers, see https://github.com/Altinity/clickhouse-backup/issues/1376
	PipeBufferSize int64 `yaml:"pipe_buffer_size" envconfig:"PIPE_BUFFER_SIZE"`
	// DownloadCopyBufferSize - explicit buffer size for io.CopyBuffer during download/extract, 0 means use the Go default io.Copy buffer (32KB), see https://github.com/Altinity/clickhouse-backup/issues/1376
	DownloadCopyBufferSize int64 `yaml:"download_copy_buffer_size" envconfig:"DOWNLOAD_COPY_BUFFER_SIZE"`
	// CompressionUseMultiThread - enable per-stream multi-threaded zstd/gzip compression and decompression (zstd encoder/decoder concurrency, gzip via pgzip). Default true to match pre-1378 behavior where gzip always used pgzip; a single large table dominating a backup is gated by per-stream compression speed and gets no benefit from table-level upload_concurrency/download_concurrency. Set false to save CPU when many tables upload in parallel. Only applies to compression_format zstd and gzip; silently ignored for other formats, see https://github.com/Altinity/clickhouse-backup/issues/1378
	CompressionUseMultiThread bool `yaml:"compression_use_multi_thread" envconfig:"COMPRESSION_USE_MULTI_THREAD"`
	// CompressionThreads - number of per-stream compression threads when compression_use_multi_thread is enabled (zstd concurrency / pgzip block workers); 0 means auto (GOMAXPROCS). Ignored when compression_use_multi_thread is false, see https://github.com/Altinity/clickhouse-backup/issues/1378
	CompressionThreads int `yaml:"compression_threads" envconfig:"COMPRESSION_THREADS"`
	// CompressionBufferSize - compression buffer size in bytes, 0 keeps the library defaults. Meaning and valid range depend on compression_format and compression_use_multi_thread: zstd uses it as the encoder window size (power of two, 1KB..512MB); single-threaded gzip uses it as the DEFLATE window (32..32768); multi-threaded gzip uses it as the pgzip block size (>16384). Other formats reject it. See https://github.com/Altinity/clickhouse-backup/issues/1378
	CompressionBufferSize               int               `yaml:"compression_buffer_size" envconfig:"COMPRESSION_BUFFER_SIZE"`
	ObjectDiskServerSideCopyConcurrency uint8             `yaml:"object_disk_server_side_copy_concurrency" envconfig:"OBJECT_DISK_SERVER_SIDE_COPY_CONCURRENCY"`
	AllowObjectDiskStreaming            bool              `yaml:"allow_object_disk_streaming" envconfig:"ALLOW_OBJECT_DISK_STREAMING"`
	UseResumableState                   bool              `yaml:"use_resumable_state" envconfig:"USE_RESUMABLE_STATE"`
	RestoreSchemaOnCluster              string            `yaml:"restore_schema_on_cluster" envconfig:"RESTORE_SCHEMA_ON_CLUSTER"`
	UploadByPart                        bool              `yaml:"upload_by_part" envconfig:"UPLOAD_BY_PART"`
	DownloadByPart                      bool              `yaml:"download_by_part" envconfig:"DOWNLOAD_BY_PART"`
	RestoreDatabaseMapping              map[string]string `yaml:"restore_database_mapping" envconfig:"RESTORE_DATABASE_MAPPING"`
	RestoreTableMapping                 map[string]string `yaml:"restore_table_mapping" envconfig:"RESTORE_TABLE_MAPPING"`
	RetriesOnFailure                    int               `yaml:"retries_on_failure" envconfig:"RETRIES_ON_FAILURE"`
	RetriesPause                        string            `yaml:"retries_pause" envconfig:"RETRIES_PAUSE"`
	RetriesJitter                       int8              `yaml:"retries_jitter" envconfig:"RETRIES_JITTER"`
	WatchInterval                       string            `yaml:"watch_interval" envconfig:"WATCH_INTERVAL"`
	FullInterval                        string            `yaml:"full_interval" envconfig:"FULL_INTERVAL"`
	WatchBackupNameTemplate             string            `yaml:"watch_backup_name_template" envconfig:"WATCH_BACKUP_NAME_TEMPLATE"`
	// CallbackURL - optional HTTP endpoint notified when a backup command completes (API, CLI, or watch iteration).
	// API query param `?callback=` overrides this when non-empty.
	CallbackURL string `yaml:"callback_url" envconfig:"CALLBACK_URL"`
	// CallbackTimeout - max wait for the completion callback HTTP POST (duration string, default "5s").
	CallbackTimeout string `yaml:"callback_timeout" envconfig:"CALLBACK_TIMEOUT"`
	// WatchSchedules - named cron driven watch chains, alternative to watch_interval/full_interval, in env use ';' as separator between schedules, see https://github.com/Altinity/clickhouse-backup/issues/1354
	WatchSchedules                WatchSchedules `yaml:"watch_schedules" envconfig:"WATCH_SCHEDULES"`
	ShardedOperationMode          string         `yaml:"sharded_operation_mode" envconfig:"SHARDED_OPERATION_MODE"`
	CPUNicePriority               int            `yaml:"cpu_nice_priority" envconfig:"CPU_NICE_PRIORITY"`
	IONicePriority                string         `yaml:"io_nice_priority" envconfig:"IO_NICE_PRIORITY"`
	RBACBackupAlways              bool           `yaml:"rbac_backup_always" envconfig:"RBAC_BACKUP_ALWAYS"`
	RBACRestoreAlways             bool           `yaml:"rbac_restore_always" envconfig:"RBAC_RESTORE_ALWAYS"`
	RBACConflictResolution        string         `yaml:"rbac_conflict_resolution" envconfig:"RBAC_CONFLICT_RESOLUTION"`
	ConfigBackupAlways            bool           `yaml:"config_backup_always" envconfig:"CONFIG_BACKUP_ALWAYS"`
	ConfigRestoreAlways           bool           `yaml:"config_restore_always" envconfig:"CONFIG_RESTORE_ALWAYS"`
	NamedCollectionsBackupAlways  bool           `yaml:"named_collections_backup_always" envconfig:"NAMED_COLLECTIONS_BACKUP_ALWAYS"`
	NamedCollectionsRestoreAlways bool           `yaml:"named_collections_restore_always" envconfig:"NAMED_COLLECTIONS_RESTORE_ALWAYS"`
	DeleteBatchSize               int            `yaml:"delete_batch_size" envconfig:"DELETE_BATCH_SIZE"`
	// StatusHistorySize bounds how many finished operations are kept in the in-memory
	// async status (`/backup/status`, `system.backup_actions`). Long living `watch`
	// processes record one operation per iteration, so the history needs an upper bound.
	// Operations still running are never dropped, whatever their age.
	StatusHistorySize       int `yaml:"status_history_size" envconfig:"STATUS_HISTORY_SIZE"`
	RetriesDuration         time.Duration
	WatchDuration           time.Duration
	FullDuration            time.Duration
	CallbackTimeoutDuration time.Duration
}

// GCSConfig - GCS settings section
type GCSConfig struct {
	CredentialsFile        string `yaml:"credentials_file" envconfig:"GCS_CREDENTIALS_FILE"`
	CredentialsJSON        string `yaml:"credentials_json" envconfig:"GCS_CREDENTIALS_JSON"`
	CredentialsJSONEncoded string `yaml:"credentials_json_encoded" envconfig:"GCS_CREDENTIALS_JSON_ENCODED"`
	SAEmail                string `yaml:"sa_email" envconfig:"GCS_SA_EMAIL"`
	EmbeddedAccessKey      string `yaml:"embedded_access_key" envconfig:"GCS_EMBEDDED_ACCESS_KEY"`
	EmbeddedSecretKey      string `yaml:"embedded_secret_key" envconfig:"GCS_EMBEDDED_SECRET_KEY"`
	SkipCredentials        bool   `yaml:"skip_credentials" envconfig:"GCS_SKIP_CREDENTIALS"`
	Bucket                 string `yaml:"bucket" envconfig:"GCS_BUCKET"`
	Path                   string `yaml:"path" envconfig:"GCS_PATH"`
	ObjectDiskPath         string `yaml:"object_disk_path" envconfig:"GCS_OBJECT_DISK_PATH"`
	CompressionLevel       int    `yaml:"compression_level" envconfig:"GCS_COMPRESSION_LEVEL"`
	CompressionFormat      string `yaml:"compression_format" envconfig:"GCS_COMPRESSION_FORMAT"`
	Debug                  bool   `yaml:"debug" envconfig:"GCS_DEBUG"`
	ForceHttp              bool   `yaml:"force_http" envconfig:"GCS_FORCE_HTTP"`
	// DisableHttp2 forces the GCS client onto an HTTP/1.1 transport over TLS
	// (ForceAttemptHTTP2=false, NextProtos=["http/1.1"]) WITHOUT downgrading the
	// request scheme to cleartext (unlike ForceHttp). With HTTP/2, all concurrent
	// part-download streams are multiplexed onto a small number of TCP connections,
	// and per-connection flow control caps aggregate throughput at the backup tail.
	// HTTP/1.1 gives one dedicated TCP connection per in-flight request (up to
	// MaxIdleConnsPerHost), letting parallel parts saturate the link. The https
	// scheme is preserved, so TLS and HTTPS_PROXY (CONNECT) continue to work.
	DisableHttp2          bool              `yaml:"disable_http2" envconfig:"GCS_DISABLE_HTTP2"`
	Endpoint              string            `yaml:"endpoint" envconfig:"GCS_ENDPOINT"`
	StorageClass          string            `yaml:"storage_class" envconfig:"GCS_STORAGE_CLASS"`
	ObjectLabels          map[string]string `yaml:"object_labels" envconfig:"GCS_OBJECT_LABELS"`
	CustomStorageClassMap map[string]string `yaml:"custom_storage_class_map" envconfig:"GCS_CUSTOM_STORAGE_CLASS_MAP"`
	// NOTE: ClientPoolSize should be at least 2 times bigger than
	// 			UploadConcurrency or DownloadConcurrency in each upload and download case
	ClientPoolSize    int `yaml:"client_pool_size" envconfig:"GCS_CLIENT_POOL_SIZE"`
	ChunkSize         int `yaml:"chunk_size" envconfig:"GCS_CHUNK_SIZE"`
	DeleteConcurrency int `yaml:"delete_concurrency" envconfig:"GCS_DELETE_CONCURRENCY"`
	// EncryptionKey is a base64-encoded 256-bit customer-supplied encryption key (CSEK)
	// for client-side encryption of objects. Use `openssl rand -base64 32` to generate.
	EncryptionKey string `yaml:"encryption_key" envconfig:"GCS_ENCRYPTION_KEY"`
	// UploadBufferSize - io.CopyBuffer size feeding the GCS object writer, see https://github.com/Altinity/clickhouse-backup/issues/1376
	UploadBufferSize int `yaml:"upload_buffer_size" envconfig:"GCS_UPLOAD_BUFFER_SIZE"`
	// AllowMultipartUpload enables experimental parallel composite uploads via a gRPC client for files
	// bigger than MultipartUploadMinSize, part size is chunk_size, see https://github.com/Altinity/clickhouse-backup/issues/1028.
	// Not compatible with `endpoint`, `force_http` and `encryption_key`.
	AllowMultipartUpload bool `yaml:"allow_multipart_upload" envconfig:"GCS_ALLOW_MULTIPART_UPLOAD"`
	// UploadConcurrency - how many parts of one file upload in parallel when allow_multipart_upload enabled,
	// 0 means SDK default min(4 + NumCPU/2, 16)
	UploadConcurrency int `yaml:"upload_concurrency" envconfig:"GCS_UPLOAD_CONCURRENCY"`
	// MultipartUploadMinSize - files smaller than this size use the regular single-stream upload
	MultipartUploadMinSize int64 `yaml:"multipart_upload_min_size" envconfig:"GCS_MULTIPART_UPLOAD_MIN_SIZE"`
	// AllowMultipartDownload - download each file as parallel range reads into a temporary file
	// (requires additional disk space), part size is chunk_size, mirrors s3.allow_multipart_download,
	// see https://github.com/Altinity/clickhouse-backup/issues/1028
	AllowMultipartDownload bool `yaml:"allow_multipart_download" envconfig:"GCS_ALLOW_MULTIPART_DOWNLOAD"`
	// DownloadConcurrency - how many parts of one file download in parallel when allow_multipart_download enabled
	DownloadConcurrency int `yaml:"download_concurrency" envconfig:"GCS_DOWNLOAD_CONCURRENCY"`
	// RangedDownloadConcurrency - number of concurrent byte-range GETs used to stream ONE large archive during
	// download, straight into the decompress/untar pipeline (no temporary file, works with
	// download_max_bytes_per_second). One GCS stream tops out at a fixed rate, so a single big part is often the
	// whole tail of a download; ranges of the same object scale with their number. 0 or 1 disables.
	// When enabled it takes precedence over allow_multipart_download for objects >= ranged_download_min_size.
	RangedDownloadConcurrency int `yaml:"ranged_download_concurrency" envconfig:"GCS_RANGED_DOWNLOAD_CONCURRENCY"`
	// RangedDownloadMinSize - archives smaller than this (bytes) keep the single-stream reader
	RangedDownloadMinSize int64 `yaml:"ranged_download_min_size" envconfig:"GCS_RANGED_DOWNLOAD_MIN_SIZE"`
	// RangedDownloadChunkSize - bytes per range request, one chunk is one in-memory buffer
	RangedDownloadChunkSize int64 `yaml:"ranged_download_chunk_size" envconfig:"GCS_RANGED_DOWNLOAD_CHUNK_SIZE"`
	// RangedDownloadMaxBuffers - process-wide cap of chunk buffers in flight across ALL ranged readers, so peak
	// extra memory is ranged_download_max_buffers * ranged_download_chunk_size no matter how many files are in
	// flight; when only one big file is left at the tail it gets the whole budget
	RangedDownloadMaxBuffers int `yaml:"ranged_download_max_buffers" envconfig:"GCS_RANGED_DOWNLOAD_MAX_BUFFERS"`
}

// AzureBlobConfig - Azure Blob settings section
type AzureBlobConfig struct {
	EndpointSchema        string `yaml:"endpoint_schema" envconfig:"AZBLOB_ENDPOINT_SCHEMA"`
	EndpointSuffix        string `yaml:"endpoint_suffix" envconfig:"AZBLOB_ENDPOINT_SUFFIX"`
	AccountName           string `yaml:"account_name" envconfig:"AZBLOB_ACCOUNT_NAME"`
	AccountKey            string `yaml:"account_key" envconfig:"AZBLOB_ACCOUNT_KEY"`
	SharedAccessSignature string `yaml:"sas" envconfig:"AZBLOB_SAS"`
	UseManagedIdentity    bool   `yaml:"use_managed_identity" envconfig:"AZBLOB_USE_MANAGED_IDENTITY"`
	Container             string `yaml:"container" envconfig:"AZBLOB_CONTAINER"`
	AssumeContainerExists bool   `yaml:"assume_container_exists" envconfig:"AZBLOB_ASSUME_CONTAINER_EXISTS"`
	Path                  string `yaml:"path" envconfig:"AZBLOB_PATH"`
	ObjectDiskPath        string `yaml:"object_disk_path" envconfig:"AZBLOB_OBJECT_DISK_PATH"`
	CompressionLevel      int    `yaml:"compression_level" envconfig:"AZBLOB_COMPRESSION_LEVEL"`
	CompressionFormat     string `yaml:"compression_format" envconfig:"AZBLOB_COMPRESSION_FORMAT"`
	SSEKey                string `yaml:"sse_key" envconfig:"AZBLOB_SSE_KEY"`
	MaxBuffers            int    `yaml:"buffer_count" envconfig:"AZBLOB_MAX_BUFFERS"`
	MaxPartsCount         int64  `yaml:"max_parts_count" envconfig:"AZBLOB_MAX_PARTS_COUNT"`
	ChunkSize             int64  `yaml:"chunk_size" envconfig:"AZBLOB_CHUNK_SIZE"`
	Timeout               string `yaml:"timeout" envconfig:"AZBLOB_TIMEOUT"`
	DeleteConcurrency     int    `yaml:"delete_concurrency" envconfig:"AZBLOB_DELETE_CONCURRENCY"`
	Debug                 bool   `yaml:"debug" envconfig:"AZBLOB_DEBUG"`
}

// S3Config - s3 settings section
type S3Config struct {
	AccessKey               string            `yaml:"access_key" envconfig:"S3_ACCESS_KEY"`
	SecretKey               string            `yaml:"secret_key" envconfig:"S3_SECRET_KEY"`
	Bucket                  string            `yaml:"bucket" envconfig:"S3_BUCKET"`
	Endpoint                string            `yaml:"endpoint" envconfig:"S3_ENDPOINT"`
	Region                  string            `yaml:"region" envconfig:"S3_REGION"`
	ACL                     string            `yaml:"acl" envconfig:"S3_ACL"`
	AssumeRoleARN           string            `yaml:"assume_role_arn" envconfig:"S3_ASSUME_ROLE_ARN"`
	ForcePathStyle          bool              `yaml:"force_path_style" envconfig:"S3_FORCE_PATH_STYLE"`
	Path                    string            `yaml:"path" envconfig:"S3_PATH"`
	ObjectDiskPath          string            `yaml:"object_disk_path" envconfig:"S3_OBJECT_DISK_PATH"`
	DisableSSL              bool              `yaml:"disable_ssl" envconfig:"S3_DISABLE_SSL"`
	CompressionLevel        int               `yaml:"compression_level" envconfig:"S3_COMPRESSION_LEVEL"`
	CompressionFormat       string            `yaml:"compression_format" envconfig:"S3_COMPRESSION_FORMAT"`
	SSE                     string            `yaml:"sse" envconfig:"S3_SSE"`
	SSEKMSKeyId             string            `yaml:"sse_kms_key_id" envconfig:"S3_SSE_KMS_KEY_ID"`
	SSECustomerAlgorithm    string            `yaml:"sse_customer_algorithm" envconfig:"S3_SSE_CUSTOMER_ALGORITHM"`
	SSECustomerKey          string            `yaml:"sse_customer_key" envconfig:"S3_SSE_CUSTOMER_KEY"`
	SSECustomerKeyMD5       string            `yaml:"sse_customer_key_md5" envconfig:"S3_SSE_CUSTOMER_KEY_MD5"`
	SSEKMSEncryptionContext string            `yaml:"sse_kms_encryption_context" envconfig:"S3_SSE_KMS_ENCRYPTION_CONTEXT"`
	DisableCertVerification bool              `yaml:"disable_cert_verification" envconfig:"S3_DISABLE_CERT_VERIFICATION"`
	UseCustomStorageClass   bool              `yaml:"use_custom_storage_class" envconfig:"S3_USE_CUSTOM_STORAGE_CLASS"`
	StorageClass            string            `yaml:"storage_class" envconfig:"S3_STORAGE_CLASS"`
	CustomStorageClassMap   map[string]string `yaml:"custom_storage_class_map" envconfig:"S3_CUSTOM_STORAGE_CLASS_MAP"`
	Concurrency             int               `yaml:"concurrency" envconfig:"S3_CONCURRENCY"`
	MaxPartsCount           int64             `yaml:"max_parts_count" envconfig:"S3_MAX_PARTS_COUNT"`
	AllowMultipartDownload  bool              `yaml:"allow_multipart_download" envconfig:"S3_ALLOW_MULTIPART_DOWNLOAD"`
	MultipartDownloadType   string            `yaml:"multipart_download_type" envconfig:"S3_MULTIPART_DOWNLOAD_TYPE"`
	ObjectLabels            map[string]string `yaml:"object_labels" envconfig:"S3_OBJECT_LABELS"`
	RequestPayer            string            `yaml:"request_payer" envconfig:"S3_REQUEST_PAYER"`
	CheckSumAlgorithm       string            `yaml:"check_sum_algorithm" envconfig:"S3_CHECKSUM_ALGORITHM"`
	RequestContentMD5       bool              `yaml:"request_content_md5" envconfig:"S3_REQUEST_CONTENT_MD5"`
	RetryMode               string            `yaml:"retry_mode" envconfig:"S3_RETRY_MODE"`
	ChunkSize               int64             `yaml:"chunk_size" envconfig:"S3_CHUNK_SIZE"`
	DeleteConcurrency       int               `yaml:"delete_concurrency" envconfig:"S3_DELETE_CONCURRENCY"`
	// DeleteBatchMinSize - when a whole DeleteObjects batch fails, split it in halves and retry until the batch is not bigger than this value; 0 disables splitting, see https://github.com/Altinity/clickhouse-backup/issues/1532
	DeleteBatchMinSize int `yaml:"delete_batch_min_size" envconfig:"S3_DELETE_BATCH_MIN_SIZE"`
	// DeleteBatchFallbackToSingle - when a whole DeleteObjects batch fails (after splitting down to delete_batch_min_size), delete its objects one by one with DeleteObject instead of returning the error, see https://github.com/Altinity/clickhouse-backup/issues/1532
	DeleteBatchFallbackToSingle bool `yaml:"delete_batch_fallback_to_single" envconfig:"S3_DELETE_BATCH_FALLBACK_TO_SINGLE"`
	Debug                       bool `yaml:"debug" envconfig:"S3_DEBUG"`
	// HTTP transport and buffer tuning for high-bandwidth networks, see https://github.com/Altinity/clickhouse-backup/issues/1376
	// HTTPMaxIdleConns - http.Transport.MaxIdleConns, 0 keeps the AWS SDK default (100)
	HTTPMaxIdleConns int `yaml:"http_max_idle_conns" envconfig:"S3_HTTP_MAX_IDLE_CONNS"`
	// HTTPMaxIdleConnsPerHost - http.Transport.MaxIdleConnsPerHost, 0 keeps the AWS SDK default (10), raise it to avoid serializing parallel up/downloads to the same endpoint
	HTTPMaxIdleConnsPerHost int `yaml:"http_max_idle_conns_per_host" envconfig:"S3_HTTP_MAX_IDLE_CONNS_PER_HOST"`
	// HTTPMaxConnsPerHost - http.Transport.MaxConnsPerHost, 0 keeps the AWS SDK default (2048)
	HTTPMaxConnsPerHost int `yaml:"http_max_conns_per_host" envconfig:"S3_HTTP_MAX_CONNS_PER_HOST"`
	// HTTPWriteBufferSize - http.Transport.WriteBufferSize, 0 keeps the Go default (4KB)
	HTTPWriteBufferSize int `yaml:"http_write_buffer_size" envconfig:"S3_HTTP_WRITE_BUFFER_SIZE"`
	// HTTPReadBufferSize - http.Transport.ReadBufferSize, 0 keeps the Go default (4KB)
	HTTPReadBufferSize int `yaml:"http_read_buffer_size" envconfig:"S3_HTTP_READ_BUFFER_SIZE"`
	// HTTPIdleConnTimeout - http.Transport.IdleConnTimeout as a duration string, empty keeps the AWS SDK default (90s)
	HTTPIdleConnTimeout string `yaml:"http_idle_conn_timeout" envconfig:"S3_HTTP_IDLE_CONN_TIMEOUT"`
	// HTTP/2 health checks, they only apply to endpoints which negotiate HTTP/2 (AWS S3 itself doesn't), see https://github.com/Altinity/clickhouse-backup/issues/1490
	// HTTP2SendPingTimeout - http.HTTP2Config.SendPingTimeout as a duration string, empty or 0s disables the health check
	HTTP2SendPingTimeout string `yaml:"http2_send_ping_timeout" envconfig:"S3_HTTP2_SEND_PING_TIMEOUT"`
	// HTTP2PingTimeout - http.HTTP2Config.PingTimeout as a duration string, how long to wait for the PING response before closing the connection
	HTTP2PingTimeout string `yaml:"http2_ping_timeout" envconfig:"S3_HTTP2_PING_TIMEOUT"`
	// HTTP2WriteByteTimeout - http.HTTP2Config.WriteByteTimeout as a duration string, close the connection when a single write stalls for longer, empty or 0s disables it
	HTTP2WriteByteTimeout string `yaml:"http2_write_byte_timeout" envconfig:"S3_HTTP2_WRITE_BYTE_TIMEOUT"`
	// Timeout - http.Transport.ResponseHeaderTimeout as a duration string or a bare integer number of seconds, empty or 0 disables it,
	// bounds requests which the server accepted but never answered (e.g. UploadPartCopy), see https://github.com/Altinity/clickhouse-backup/issues/1645
	Timeout string `yaml:"timeout" envconfig:"S3_TIMEOUT"`
}

// COSConfig - cos settings section
type COSConfig struct {
	RowURL                 string `yaml:"url" envconfig:"COS_URL"`
	Timeout                string `yaml:"timeout" envconfig:"COS_TIMEOUT"`
	SecretID               string `yaml:"secret_id" envconfig:"COS_SECRET_ID"`
	SecretKey              string `yaml:"secret_key" envconfig:"COS_SECRET_KEY"`
	Path                   string `yaml:"path" envconfig:"COS_PATH"`
	ObjectDiskPath         string `yaml:"object_disk_path" envconfig:"COS_OBJECT_DISK_PATH"`
	CompressionFormat      string `yaml:"compression_format" envconfig:"COS_COMPRESSION_FORMAT"`
	CompressionLevel       int    `yaml:"compression_level" envconfig:"COS_COMPRESSION_LEVEL"`
	Concurrency            int    `yaml:"concurrency" envconfig:"COS_CONCURRENCY"`
	AllowMultipartDownload bool   `yaml:"allow_multipart_download" envconfig:"COS_ALLOW_MULTIPART_DOWNLOAD"`
	MaxPartsCount          int64  `yaml:"max_parts_count" envconfig:"COS_MAX_PARTS_COUNT"`
	DeleteConcurrency      int    `yaml:"delete_concurrency" envconfig:"COS_DELETE_CONCURRENCY"`
	Debug                  bool   `yaml:"debug" envconfig:"COS_DEBUG"`
}

// FTPConfig - ftp settings section
type FTPConfig struct {
	Address           string `yaml:"address" envconfig:"FTP_ADDRESS"`
	Timeout           string `yaml:"timeout" envconfig:"FTP_TIMEOUT"`
	Username          string `yaml:"username" envconfig:"FTP_USERNAME"`
	Password          string `yaml:"password" envconfig:"FTP_PASSWORD"`
	TLS               bool   `yaml:"tls" envconfig:"FTP_TLS"`
	SkipTLSVerify     bool   `yaml:"skip_tls_verify" envconfig:"FTP_SKIP_TLS_VERIFY"`
	Path              string `yaml:"path" envconfig:"FTP_PATH"`
	ObjectDiskPath    string `yaml:"object_disk_path" envconfig:"FTP_OBJECT_DISK_PATH"`
	CompressionFormat string `yaml:"compression_format" envconfig:"FTP_COMPRESSION_FORMAT"`
	CompressionLevel  int    `yaml:"compression_level" envconfig:"FTP_COMPRESSION_LEVEL"`
	Concurrency       uint8  `yaml:"concurrency" envconfig:"FTP_CONCURRENCY"`
	Debug             bool   `yaml:"debug" envconfig:"FTP_DEBUG"`
}

// SFTPConfig - sftp settings section
type SFTPConfig struct {
	Address  string `yaml:"address" envconfig:"SFTP_ADDRESS"`
	Port     uint   `yaml:"port" envconfig:"SFTP_PORT"`
	Username string `yaml:"username" envconfig:"SFTP_USERNAME"`
	Password string `yaml:"password" envconfig:"SFTP_PASSWORD"`
	Key      string `yaml:"key" envconfig:"SFTP_KEY"`
	// KnownHosts - path to an OpenSSH known_hosts file; when set, the server host key is verified against it (otherwise host keys are not checked)
	KnownHosts        string `yaml:"known_hosts" envconfig:"SFTP_KNOWN_HOSTS"`
	Path              string `yaml:"path" envconfig:"SFTP_PATH"`
	ObjectDiskPath    string `yaml:"object_disk_path" envconfig:"SFTP_OBJECT_DISK_PATH"`
	CompressionFormat string `yaml:"compression_format" envconfig:"SFTP_COMPRESSION_FORMAT"`
	CompressionLevel  int    `yaml:"compression_level" envconfig:"SFTP_COMPRESSION_LEVEL"`
	Concurrency       int    `yaml:"concurrency" envconfig:"SFTP_CONCURRENCY"`
	// MaxPacketSize - max SFTP payload size in bytes per packet, 0 keeps the pkg/sftp default (32KB); values above 32KB only work with servers that support them, see https://github.com/Altinity/clickhouse-backup/issues/1376
	MaxPacketSize int  `yaml:"max_packet_size" envconfig:"SFTP_MAX_PACKET_SIZE"`
	Debug         bool `yaml:"debug" envconfig:"SFTP_DEBUG"`
}

// CustomConfig - custom CLI storage settings section
type CustomConfig struct {
	UploadCommand          string `yaml:"upload_command" envconfig:"CUSTOM_UPLOAD_COMMAND"`
	DownloadCommand        string `yaml:"download_command" envconfig:"CUSTOM_DOWNLOAD_COMMAND"`
	ListCommand            string `yaml:"list_command" envconfig:"CUSTOM_LIST_COMMAND"`
	DeleteCommand          string `yaml:"delete_command" envconfig:"CUSTOM_DELETE_COMMAND"`
	CommandTimeout         string `yaml:"command_timeout" envconfig:"CUSTOM_COMMAND_TIMEOUT"`
	CommandTimeoutDuration time.Duration
}

// ClickHouseConfig - clickhouse settings section
type ClickHouseConfig struct {
	Username                         string            `yaml:"username" envconfig:"CLICKHOUSE_USERNAME"`
	Password                         string            `yaml:"password" envconfig:"CLICKHOUSE_PASSWORD"`
	Host                             string            `yaml:"host" envconfig:"CLICKHOUSE_HOST"`
	Port                             uint              `yaml:"port" envconfig:"CLICKHOUSE_PORT"`
	DiskMapping                      map[string]string `yaml:"disk_mapping" envconfig:"CLICKHOUSE_DISK_MAPPING"`
	SkipTables                       []string          `yaml:"skip_tables" envconfig:"CLICKHOUSE_SKIP_TABLES"`
	SkipTableEngines                 []string          `yaml:"skip_table_engines" envconfig:"CLICKHOUSE_SKIP_TABLE_ENGINES"`
	SkipDisks                        []string          `yaml:"skip_disks" envconfig:"CLICKHOUSE_SKIP_DISKS"`
	SkipDiskTypes                    []string          `yaml:"skip_disk_types" envconfig:"CLICKHOUSE_SKIP_DISK_TYPES"`
	Timeout                          string            `yaml:"timeout" envconfig:"CLICKHOUSE_TIMEOUT"`
	FreezeByPart                     bool              `yaml:"freeze_by_part" envconfig:"CLICKHOUSE_FREEZE_BY_PART"`
	FreezeByPartWhere                string            `yaml:"freeze_by_part_where" envconfig:"CLICKHOUSE_FREEZE_BY_PART_WHERE"`
	ApplyPatchesBeforeFreeze         bool              `yaml:"apply_patches_before_freeze" envconfig:"CLICKHOUSE_APPLY_PATCHES_BEFORE_FREEZE"`
	UseEmbeddedBackupRestore         bool              `yaml:"use_embedded_backup_restore" envconfig:"CLICKHOUSE_USE_EMBEDDED_BACKUP_RESTORE"`
	UseEmbeddedBackupRestoreCluster  string            `yaml:"use_embedded_backup_restore_cluster" envconfig:"CLICKHOUSE_USE_EMBEDDED_BACKUP_RESTORE_CLUSTER"`
	EmbeddedBackupDisk               string            `yaml:"embedded_backup_disk" envconfig:"CLICKHOUSE_EMBEDDED_BACKUP_DISK"`
	BackupMutations                  bool              `yaml:"backup_mutations" envconfig:"CLICKHOUSE_BACKUP_MUTATIONS"`
	RestoreAsAttach                  bool              `yaml:"restore_as_attach" envconfig:"CLICKHOUSE_RESTORE_AS_ATTACH"`
	RestoreDistributedCluster        string            `yaml:"restore_distributed_cluster" envconfig:"CLICKHOUSE_RESTORE_DISTRIBUTED_CLUSTER"`
	CheckPartsColumns                bool              `yaml:"check_parts_columns" envconfig:"CLICKHOUSE_CHECK_PARTS_COLUMNS"`
	PartsColumnsBatchSize            int               `yaml:"parts_columns_batch_size" envconfig:"CLICKHOUSE_PARTS_COLUMNS_BATCH_SIZE"`
	Secure                           bool              `yaml:"secure" envconfig:"CLICKHOUSE_SECURE"`
	SkipVerify                       bool              `yaml:"skip_verify" envconfig:"CLICKHOUSE_SKIP_VERIFY"`
	KeeperIdentity                   string            `yaml:"keeper_identity" envconfig:"CLICKHOUSE_KEEPER_IDENTITY"`
	SyncReplicatedTables             bool              `yaml:"sync_replicated_tables" envconfig:"CLICKHOUSE_SYNC_REPLICATED_TABLES"`
	LogSQLQueries                    bool              `yaml:"log_sql_queries" envconfig:"CLICKHOUSE_LOG_SQL_QUERIES"`
	ConfigDir                        string            `yaml:"config_dir" envconfig:"CLICKHOUSE_CONFIG_DIR"`
	RestartCommand                   string            `yaml:"restart_command" envconfig:"CLICKHOUSE_RESTART_COMMAND"`
	IgnoreNotExistsErrorDuringFreeze bool              `yaml:"ignore_not_exists_error_during_freeze" envconfig:"CLICKHOUSE_IGNORE_NOT_EXISTS_ERROR_DURING_FREEZE"`
	CheckReplicasBeforeAttach        bool              `yaml:"check_replicas_before_attach" envconfig:"CLICKHOUSE_CHECK_REPLICAS_BEFORE_ATTACH"`
	DefaultReplicaPath               string            `yaml:"default_replica_path" envconfig:"CLICKHOUSE_DEFAULT_REPLICA_PATH"`
	DefaultReplicaName               string            `yaml:"default_replica_name" envconfig:"CLICKHOUSE_DEFAULT_REPLICA_NAME"`
	// RebindReplicaPathIfExists is a fallback for restore: a foreign/renamed table that still occupies our
	// resolved ZK path on THIS node is detected automatically via system.replicas and rebound to
	// default_replica_path regardless of this flag (https://github.com/Altinity/clickhouse-backup/issues/849).
	// This flag only covers the residual case where the ZK path has leftover children but NO local table uses
	// it — async-stale state after a DROP. That case is observationally identical to a temporarily-offline HA
	// sibling, so it stays opt-in: MUST be false during a concurrent multi-replica restore or it causes
	// split-brain (https://github.com/Altinity/clickhouse-backup/issues/1428).
	RebindReplicaPathIfExists bool `yaml:"rebind_replica_path_if_exists" envconfig:"CLICKHOUSE_REBIND_REPLICA_PATH_IF_EXISTS"`
	// DropReplicaIfExists is an alternative to the replica path rebind for restore: when our OWN replica entry
	// (<zk_path>/replicas/<replica_name>) still exists in ZooKeeper but no local table uses that path, execute
	// `SYSTEM DROP REPLICA ... FROM ZKPATH ...` and keep the original replication path from the backup DDL
	// instead of silently switching the table to default_replica_path (https://github.com/Altinity/clickhouse-backup/issues/1162).
	// Requires ClickHouse >= 20.4, restore fails when the drop is impossible.
	// MUST stay false during a concurrent multi-replica restore, the leftover entry may belong to a live replica.
	DropReplicaIfExists bool   `yaml:"drop_replica_if_exists" envconfig:"CLICKHOUSE_DROP_REPLICA_IF_EXISTS"`
	TLSKey              string `yaml:"tls_key" envconfig:"CLICKHOUSE_TLS_KEY"`
	TLSCert             string `yaml:"tls_cert" envconfig:"CLICKHOUSE_TLS_CERT"`
	TLSCa               string `yaml:"tls_ca" envconfig:"CLICKHOUSE_TLS_CA"`
	MaxConnections      int    `yaml:"max_connections" envconfig:"CLICKHOUSE_MAX_CONNECTIONS"`
	Debug               bool   `yaml:"debug" envconfig:"CLICKHOUSE_DEBUG"`
	// ForceRebalance triggers disk rebalancing during download even when the backup's disk
	// name exists on the target, allowing distribution across JBOD disks under the same storage policy
	ForceRebalance bool `yaml:"force_rebalance" envconfig:"CLICKHOUSE_FORCE_REBALANCE"`
	// SkipRestoreNonShardedReplicatedTables restores only the schema of replicated tables with one zookeeper path on the
	// whole cluster, unless the current node is the first replica of the first shard of SkipCheckNonShardedReplicatedTablesCluster,
	// the data is replicated from that node, https://github.com/Altinity/clickhouse-backup/issues/1181
	SkipRestoreNonShardedReplicatedTables bool `yaml:"skip_restore_non_sharded_replicated_tables" envconfig:"CLICKHOUSE_SKIP_RESTORE_NON_SHARDED_REPLICATED_TABLES"`
	// SkipCheckNonShardedReplicatedTablesCluster is the cluster from system.clusters which defines the node restoring the data
	// of non-sharded replicated tables, macros are applied
	SkipCheckNonShardedReplicatedTablesCluster string `yaml:"skip_check_non_sharded_replicated_tables_cluster" envconfig:"CLICKHOUSE_SKIP_CHECK_NON_SHARDED_REPLICATED_TABLES_CLUSTER"`
	// AlwaysShardedMacros are macros expected to differ between shards, restore warns when such
	// a macro from a zookeeper path has the same value on every shard, the classification itself uses only the macro values
	AlwaysShardedMacros []string `yaml:"always_sharded_macros" envconfig:"CLICKHOUSE_ALWAYS_SHARDED_MACROS"`
	// Memory caps injected into the system.parts_columns check query (https://github.com/Altinity/clickhouse-backup/issues/1420).
	// 0 means don't inject the corresponding setting (pre-2.7.2 behavior).
	PartsColumnsMaxBytesBeforeExternalGroupBy int64 `yaml:"parts_columns_max_bytes_before_external_group_by" envconfig:"CLICKHOUSE_PARTS_COLUMNS_MAX_BYTES_BEFORE_EXTERNAL_GROUP_BY"`
	PartsColumnsMaxMemoryUsage                int64 `yaml:"parts_columns_max_memory_usage" envconfig:"CLICKHOUSE_PARTS_COLUMNS_MAX_MEMORY_USAGE"`
}

type APIConfig struct {
	ListenAddr                            string   `yaml:"listen" envconfig:"API_LISTEN"`
	MetricsListenAddr                     string   `yaml:"metrics_listen" envconfig:"API_METRICS_LISTEN"`
	EnableMetrics                         bool     `yaml:"enable_metrics" envconfig:"API_ENABLE_METRICS"`
	EnablePprof                           bool     `yaml:"enable_pprof" envconfig:"API_ENABLE_PPROF"`
	Username                              string   `yaml:"username" envconfig:"API_USERNAME"`
	Password                              string   `yaml:"password" envconfig:"API_PASSWORD"`
	Secure                                bool     `yaml:"secure" envconfig:"API_SECURE"`
	CertificateFile                       string   `yaml:"certificate_file" envconfig:"API_CERTIFICATE_FILE"`
	PrivateKeyFile                        string   `yaml:"private_key_file" envconfig:"API_PRIVATE_KEY_FILE"`
	CAKeyFile                             string   `yaml:"ca_cert_file" envconfig:"API_CA_KEY_FILE"`
	CACertFile                            string   `yaml:"ca_key_file" envconfig:"API_CA_CERT_FILE"`
	CreateIntegrationTables               bool     `yaml:"create_integration_tables" envconfig:"API_CREATE_INTEGRATION_TABLES"`
	IntegrationTablesHost                 string   `yaml:"integration_tables_host" envconfig:"API_INTEGRATION_TABLES_HOST"`
	AllowParallel                         bool     `yaml:"allow_parallel" envconfig:"API_ALLOW_PARALLEL"`
	CompleteResumableAfterRestart         bool     `yaml:"complete_resumable_after_restart" envconfig:"API_COMPLETE_RESUMABLE_AFTER_RESTART"`
	CompleteResumableAfterRestartCommands []string `yaml:"complete_resumable_after_restart_commands" envconfig:"API_COMPLETE_RESUMABLE_AFTER_RESTART_COMMANDS"`
	WatchIsMainProcess                    bool     `yaml:"watch_is_main_process" envconfig:"WATCH_IS_MAIN_PROCESS"`
	// BackupActionsSkipCommands - commands that should not be tracked in system.backup_actions
	// (the in-memory async status list). Useful to exclude high-frequency monitoring calls
	// like "list" from growing the actions state. See https://github.com/Altinity/clickhouse-backup/issues/1359
	BackupActionsSkipCommands []string `yaml:"backup_actions_skip_commands" envconfig:"API_BACKUP_ACTIONS_SKIP_COMMANDS"`
	// CancelOperationTimeout bounds how long /backup/kill (and server stop/restart)
	// wait for the underlying command goroutine to actually finish after the
	// context is canceled. If the goroutine is stuck (e.g. on an IO without
	// timeout), kill returns once this timeout elapses. See
	// https://github.com/Altinity/clickhouse-backup/issues/1365
	CancelOperationTimeout         string        `yaml:"cancel_operation_timeout" envconfig:"API_CANCEL_OPERATION_TIMEOUT"`
	CancelOperationTimeoutDuration time.Duration `yaml:"-"`
}

// IsBackupActionsSkipCommand returns true if the given command must NOT be recorded
// into the in-memory async status (system.backup_actions).
func (cfg *APIConfig) IsBackupActionsSkipCommand(command string) bool {
	return slices.Contains(cfg.BackupActionsSkipCommands, command)
}

// IsCompleteResumableAfterRestartCommand returns true if the given command may
// be resumed automatically after API server restart.
func (cfg *APIConfig) IsCompleteResumableAfterRestartCommand(command string) bool {
	return slices.Contains(cfg.CompleteResumableAfterRestartCommands, command)
}

// ArchiveExtensions - list of available compression formats and associated file extensions
var ArchiveExtensions = map[string]string{
	"tar":    "tar",
	"lz4":    "tar.lz4",
	"bzip2":  "tar.bz2",
	"gzip":   "tar.gz",
	"sz":     "tar.sz",
	"xz":     "tar.xz",
	"br":     "tar.br",
	"brotli": "tar.br",
	"zstd":   "tar.zstd",
}

func (cfg *Config) GetArchiveExtension() string {
	switch cfg.General.RemoteStorage {
	case "s3":
		return ArchiveExtensions[cfg.S3.CompressionFormat]
	case "gcs":
		return ArchiveExtensions[cfg.GCS.CompressionFormat]
	case "cos":
		return ArchiveExtensions[cfg.COS.CompressionFormat]
	case "ftp":
		return ArchiveExtensions[cfg.FTP.CompressionFormat]
	case "sftp":
		return ArchiveExtensions[cfg.SFTP.CompressionFormat]
	case "azblob":
		return ArchiveExtensions[cfg.AzureBlob.CompressionFormat]
	default:
		return ""
	}
}

func (cfg *Config) GetCompressionFormat() string {
	switch cfg.General.RemoteStorage {
	case "s3":
		return cfg.S3.CompressionFormat
	case "gcs":
		return cfg.GCS.CompressionFormat
	case "cos":
		return cfg.COS.CompressionFormat
	case "ftp":
		return cfg.FTP.CompressionFormat
	case "sftp":
		return cfg.SFTP.CompressionFormat
	case "azblob":
		return cfg.AzureBlob.CompressionFormat
	case "none", "custom":
		return "tar"
	default:
		return "unknown"
	}
}

// AllowPartialBackup reports whether a backup that produced brokenParts out of totalParts data parts
// may still be treated as successful, given general.max_broken_part_ratio. With the default ratio 0
// (or when there are no parts at all) any broken part fails the backup, preserving legacy behavior.
// See https://github.com/Altinity/clickhouse-backup/issues/1418
func (cfg *GeneralConfig) AllowPartialBackup(brokenParts, totalParts int) bool {
	if brokenParts <= 0 {
		return true
	}
	if cfg.MaxBrokenPartRatio <= 0 || totalParts <= 0 {
		return false
	}
	return float64(brokenParts)/float64(totalParts) <= cfg.MaxBrokenPartRatio
}

// validateCompressionTuning checks the general.compression_use_multi_thread, compression_threads and
// compression_buffer_size options against the configured compression_format. Multi-threading and the
// buffer size only apply to zstd and gzip; the buffer size additionally has format- and mode-specific
// ranges, see https://github.com/Altinity/clickhouse-backup/issues/1378
func validateCompressionTuning(cfg *Config) error {
	if cfg.General.CompressionThreads < 0 {
		return errors.Errorf("compression_threads=%d is invalid, it must be >= 0 (0 means auto/GOMAXPROCS)", cfg.General.CompressionThreads)
	}
	format := cfg.GetCompressionFormat()
	multiThreadSupported := format == "zstd" || format == "gzip" || format == "gz"
	if !multiThreadSupported {
		// compression_use_multi_thread / compression_threads / compression_buffer_size only apply to
		// zstd and gzip and are no-ops for other formats. Relax validation instead of failing config
		// load: the default compression_use_multi_thread=true must not break tar/bzip2/xz/brotli/sz/none
		// configs, so silently disable the knob here, see https://github.com/Altinity/clickhouse-backup/issues/1378
		cfg.General.CompressionUseMultiThread = false
		return nil
	}
	if cfg.General.CompressionThreads > 0 && !cfg.General.CompressionUseMultiThread {
		return errors.New("compression_threads is set but compression_use_multi_thread is false; enable compression_use_multi_thread or unset compression_threads")
	}
	size := cfg.General.CompressionBufferSize
	if size == 0 {
		return nil
	}
	// zstd encoder window size must be a power of two between 1KB and 512MB
	if format == "zstd" {
		if size < 1024 || size > 512*1024*1024 || (size&(size-1)) != 0 {
			return errors.Errorf("compression_buffer_size=%d is invalid for zstd, it must be a power of two between 1024 and 536870912", size)
		}
	}
	if format == "gzip" || format == "gz" {
		if cfg.General.CompressionUseMultiThread {
			// pgzip block size must be greater than its 16KB tail size
			if size <= 16384 {
				return errors.Errorf("compression_buffer_size=%d is invalid for multi-threaded gzip, it must be greater than 16384", size)
			}
		} else {
			// single-threaded gzip uses a DEFLATE window, capped at 32KB by the format
			if size < 32 || size > 32768 {
				return errors.Errorf("compression_buffer_size=%d is invalid for single-threaded gzip, it must be between 32 and 32768", size)
			}
		}
	}
	return nil
}

var freezeByPartBeginAndRE = regexp.MustCompile(`(?im)^\s*AND\s+`)

// LoadConfig - load config from file + environment variables
func LoadConfig(configLocation string) (*Config, error) {
	cfg := DefaultConfig()
	configYaml, err := os.ReadFile(configLocation)
	if err != nil && !os.IsNotExist(err) {
		return nil, errors.Wrap(err, "can't open config file")
	}
	if err := yaml.Unmarshal(configYaml, &cfg); err != nil {
		return nil, errors.Wrap(err, "can't parse config file")
	}
	if !cfg.General.DisableEnvironmentOverride {
		if err := envconfig.Process("", cfg); err != nil {
			return nil, errors.Wrap(err, "LoadConfig envconfig.Process")
		}
	}

	// auto-tuning upload_concurrency for storage types which not have SDK level concurrency, https://github.com/Altinity/clickhouse-backup/issues/658
	cfgWithoutDefault := &Config{}
	if err := yaml.Unmarshal(configYaml, &cfgWithoutDefault); err != nil {
		return nil, errors.Wrap(err, "can't parse config file")
	}
	if !cfg.General.DisableEnvironmentOverride {
		if err := envconfig.Process("", cfgWithoutDefault); err != nil {
			return nil, errors.Wrap(err, "LoadConfig envconfig.Process cfgWithoutDefault")
		}
	}

	// issue #1145: replace kubernetes/[namespace/]secret/key references with secret data, so rotated
	// credentials are picked up on every config reload; env-provided refs resolve too
	if err := applyKubernetesSecretRefs(cfg); err != nil {
		return nil, errors.Wrap(err, "LoadConfig")
	}
	if (cfg.General.RemoteStorage == "gcs" || cfg.General.RemoteStorage == "azblob" || cfg.General.RemoteStorage == "cos") && cfgWithoutDefault.General.UploadConcurrency == 0 {
		cfg.General.UploadConcurrency = uint8(runtime.NumCPU() / 2)
	}
	cfg.AzureBlob.Path = strings.Trim(cfg.AzureBlob.Path, "/ \t\r\n")
	cfg.S3.Path = strings.Trim(cfg.S3.Path, "/ \t\r\n")
	cfg.GCS.Path = strings.Trim(cfg.GCS.Path, "/ \t\r\n")
	cfg.COS.Path = strings.Trim(cfg.COS.Path, "/ \t\r\n")
	cfg.FTP.Path = strings.TrimRight(strings.Trim(cfg.FTP.Path, " \t\r\n"), "/")
	cfg.SFTP.Path = strings.TrimRight(strings.Trim(cfg.SFTP.Path, " \t\r\n"), "/")

	cfg.AzureBlob.ObjectDiskPath = strings.Trim(cfg.AzureBlob.ObjectDiskPath, "/ \t\n")
	cfg.S3.ObjectDiskPath = strings.Trim(cfg.S3.ObjectDiskPath, "/ \t\r\n")
	cfg.GCS.ObjectDiskPath = strings.Trim(cfg.GCS.ObjectDiskPath, "/ \t\r\n")
	cfg.COS.ObjectDiskPath = strings.Trim(cfg.COS.ObjectDiskPath, "/ \t\r\n")
	cfg.FTP.ObjectDiskPath = strings.TrimRight(strings.Trim(cfg.FTP.ObjectDiskPath, " \t\r\n"), "/")
	cfg.SFTP.ObjectDiskPath = strings.TrimRight(strings.Trim(cfg.SFTP.ObjectDiskPath, " \t\r\n"), "/")

	// https://github.com/Altinity/clickhouse-backup/issues/855
	if cfg.ClickHouse.FreezeByPart && cfg.ClickHouse.FreezeByPartWhere != "" && !freezeByPartBeginAndRE.MatchString(cfg.ClickHouse.FreezeByPartWhere) {
		cfg.ClickHouse.FreezeByPartWhere = " AND " + cfg.ClickHouse.FreezeByPartWhere
	}

	log_helper.SetLogLevelFromString(cfg.General.LogLevel)

	// https://github.com/Altinity/clickhouse-backup/issues/1086
	if cfg.General.RemoteStorage == "s3" && strings.Contains(cfg.S3.Endpoint, "backblaze") && cfg.S3.StorageClass != string(s3types.StorageClassStandard) {
		log.Warn().Str("endpoint", cfg.S3.Endpoint).Str("storageClass", cfg.S3.StorageClass).Msgf("unsopported STORAGE_CLASS, will use %s", string(s3types.StorageClassStandard))
		cfg.S3.StorageClass = string(s3types.StorageClassStandard)
	}
	if err = ValidateConfig(cfg); err != nil {
		return cfg, errors.Wrap(err, "LoadConfig ValidateConfig")
	}
	if err = cfg.SetPriority(); err != nil {
		return cfg, errors.Wrap(err, "LoadConfig SetPriority")
	}
	return cfg, nil
}

// ParseDurationOrSeconds - time.ParseDuration which also accepts a bare integer as seconds,
// e.g. `s3: timeout: 3000` in configs written before the key was implemented
func ParseDurationOrSeconds(value string) (time.Duration, error) {
	if seconds, err := strconv.ParseInt(value, 10, 64); err == nil {
		return time.Duration(seconds) * time.Second, nil
	}
	return time.ParseDuration(value)
}

func ValidateConfig(cfg *Config) error {
	if cfg.General.RemoteStorage == "s3" {
		if _, err := aws.ParseRetryMode(cfg.S3.RetryMode); err != nil {
			return errors.Wrap(err, "ValidateConfig ParseRetryMode")
		}
		for name, value := range map[string]string{
			"http_idle_conn_timeout":   cfg.S3.HTTPIdleConnTimeout,
			"http2_send_ping_timeout":  cfg.S3.HTTP2SendPingTimeout,
			"http2_ping_timeout":       cfg.S3.HTTP2PingTimeout,
			"http2_write_byte_timeout": cfg.S3.HTTP2WriteByteTimeout,
		} {
			if value == "" {
				continue
			}
			if _, err := time.ParseDuration(value); err != nil {
				return errors.Wrapf(err, "invalid s3 %s", name)
			}
		}
		if cfg.S3.Timeout != "" {
			if _, err := ParseDurationOrSeconds(cfg.S3.Timeout); err != nil {
				return errors.Wrap(err, "invalid s3 timeout")
			}
		}
	}
	if cfg.General.RemoteStorage == "gcs" && cfg.GCS.AllowMultipartUpload {
		// parallel composite upload works only via gRPC client to storage.googleapis.com,
		// and Compose requires the same CSEK for source parts and destination object
		if cfg.GCS.Endpoint != "" {
			return errors.New("gcs `allow_multipart_upload` requires gRPC client and is not compatible with `endpoint`")
		}
		if cfg.GCS.ForceHttp {
			return errors.New("gcs `allow_multipart_upload` requires gRPC client and is not compatible with `force_http`")
		}
		if cfg.GCS.EncryptionKey != "" {
			return errors.New("gcs `allow_multipart_upload` is not compatible with `encryption_key`")
		}
	}
	if cfg.General.RemoteStorage == "gcs" && cfg.GCS.AllowMultipartDownload && cfg.GCS.DownloadConcurrency <= 1 {
		return errors.Errorf(
			"`allow_multipart_download` require `download_concurrency` in `gcs` section more than 1 (3-4 recommends) current value: %d",
			cfg.GCS.DownloadConcurrency,
		)
	}
	if cfg.General.DownloadTableOrder != "largest_first" && cfg.General.DownloadTableOrder != "metadata" {
		return errors.Errorf("`download_table_order` shall be `largest_first` or `metadata`, current value: %s", cfg.General.DownloadTableOrder)
	}
	if cfg.GetCompressionFormat() == "unknown" {
		return errors.Errorf("'%s' is unknown remote storage", cfg.General.RemoteStorage)
	}
	if cfg.General.RemoteStorage == "ftp" && (cfg.FTP.Concurrency < cfg.General.DownloadConcurrency || cfg.FTP.Concurrency < cfg.General.UploadConcurrency) {
		return errors.Errorf(
			"FTP_CONCURRENCY=%d should be great or equal than DOWNLOAD_CONCURRENCY=%d and UPLOAD_CONCURRENCY=%d",
			cfg.FTP.Concurrency, cfg.General.DownloadConcurrency, cfg.General.UploadConcurrency,
		)
	}
	if cfg.GetCompressionFormat() == "lz4" {
		return errors.New("clickhouse already compressed data by lz4")
	}
	// a relative disk_mapping path silently breaks the relative `system.disks.path` resolution in GetDisks
	// and points hardlinks at the clickhouse-backup working directory,
	// fix https://github.com/Altinity/clickhouse-backup/issues/1121
	for diskName, diskPath := range cfg.ClickHouse.DiskMapping {
		if !strings.HasPrefix(diskPath, "/") {
			return errors.Errorf("clickhouse->disk_mapping[%q]=%q is invalid, it must be an absolute path", diskName, diskPath)
		}
	}
	if cfg.General.DeleteBatchSize < 1 {
		return errors.Errorf("delete_batch_size=%d is invalid, it must be greater than 0", cfg.General.DeleteBatchSize)
	}
	if cfg.General.RemoteStorage == "s3" {
		if cfg.General.DeleteBatchSize > 1000 {
			return errors.Errorf("delete_batch_size=%d is invalid for s3, DeleteObjects accepts at most 1000 keys per request", cfg.General.DeleteBatchSize)
		}
		if cfg.S3.DeleteBatchMinSize < 0 || cfg.S3.DeleteBatchMinSize > cfg.General.DeleteBatchSize {
			return errors.Errorf("s3->delete_batch_min_size=%d is invalid, it must be between 0 and delete_batch_size=%d", cfg.S3.DeleteBatchMinSize, cfg.General.DeleteBatchSize)
		}
	}
	if _, ok := ArchiveExtensions[cfg.GetCompressionFormat()]; !ok && cfg.GetCompressionFormat() != "none" {
		return errors.Errorf("'%s' is unsupported compression format", cfg.GetCompressionFormat())
	}
	// compression_use_multi_thread / compression_threads / compression_buffer_size only apply to
	// zstd and gzip, and the buffer size has format- and mode-specific valid ranges, see https://github.com/Altinity/clickhouse-backup/issues/1378
	if err := validateCompressionTuning(cfg); err != nil {
		return err
	}
	// max_broken_part_ratio is a fraction of broken data parts; values outside [0,1] make no sense,
	// see https://github.com/Altinity/clickhouse-backup/issues/1418
	if cfg.General.MaxBrokenPartRatio < 0 || cfg.General.MaxBrokenPartRatio > 1 {
		return errors.Errorf("max_broken_part_ratio=%v is invalid, it must be between 0 and 1", cfg.General.MaxBrokenPartRatio)
	}
	if cfg.General.DownloadDiskLimit < 0 || cfg.General.DownloadDiskLimit > 100 {
		return errors.Errorf("download_disk_limit=%d is invalid, it must be between 0 and 100", cfg.General.DownloadDiskLimit)
	}
	if timeout, err := time.ParseDuration(cfg.ClickHouse.Timeout); err != nil {
		return errors.Wrap(err, "invalid clickhouse timeout")
	} else {
		if cfg.ClickHouse.UseEmbeddedBackupRestore && timeout < 240*time.Minute {
			return errors.Errorf("clickhouse `timeout: %v`, not enough for `use_embedded_backup_restore: true`", cfg.ClickHouse.Timeout)
		}
	}
	if cfg.ClickHouse.FreezeByPart && cfg.ClickHouse.UseEmbeddedBackupRestore {
		return errors.Errorf("`freeze_by_part: %v` is not compatible with `use_embedded_backup_restore: %v`", cfg.ClickHouse.FreezeByPart, cfg.ClickHouse.UseEmbeddedBackupRestore)
	}
	if _, err := time.ParseDuration(cfg.COS.Timeout); err != nil {
		return errors.Wrap(err, "invalid cos timeout")
	}
	if _, err := time.ParseDuration(cfg.FTP.Timeout); err != nil {
		return errors.Wrap(err, "invalid ftp timeout")
	}
	if _, err := time.ParseDuration(cfg.AzureBlob.Timeout); err != nil {
		return errors.Wrap(err, "invalid azblob timeout")
	}
	if _, err := time.ParseDuration(cfg.AzureBlob.Timeout); err != nil {
		return errors.Wrap(err, "invalid azblob timeout")
	}
	storageClassOk := false
	var allStorageClasses s3types.StorageClass
	if cfg.S3.UseCustomStorageClass {
		storageClassOk = true
	} else {
		for _, storageClass := range allStorageClasses.Values() {
			if s3types.StorageClass(strings.ToUpper(cfg.S3.StorageClass)) == storageClass {
				storageClassOk = true
				break
			}
		}
	}
	if !storageClassOk {
		return errors.Errorf("'%s' is bad S3_STORAGE_CLASS, select one of: %#v",
			cfg.S3.StorageClass, allStorageClasses.Values())
	}
	if cfg.S3.AllowMultipartDownload && cfg.S3.Concurrency == 1 {
		return errors.Errorf(
			"`allow_multipart_download` require `concurrency` in `s3` section more than 1 (3-4 recommends) current value: %d",
			cfg.S3.Concurrency,
		)
	}
	if kind := strings.TrimSpace(cfg.S3.MultipartDownloadType); !strings.EqualFold(kind, "part") && !strings.EqualFold(kind, "range") {
		return errors.Errorf("`multipart_download_type` %q is invalid, allowed values: part, range", cfg.S3.MultipartDownloadType)
	}
	if cfg.API.Secure {
		if cfg.API.CertificateFile == "" {
			return errors.New("api.certificate_file must be defined")
		}
		if cfg.API.PrivateKeyFile == "" {
			return errors.New("api.private_key_file must be defined")
		}
		_, err := tls.LoadX509KeyPair(cfg.API.CertificateFile, cfg.API.PrivateKeyFile)
		if err != nil {
			return errors.Wrap(err, "ValidateConfig LoadX509KeyPair")
		}
	}
	if cfg.Custom.CommandTimeout != "" {
		if duration, err := time.ParseDuration(cfg.Custom.CommandTimeout); err != nil {
			return errors.Wrap(err, "invalid custom command timeout")
		} else {
			cfg.Custom.CommandTimeoutDuration = duration
		}
	} else {
		return errors.New("empty custom command timeout")
	}
	if cfg.General.RetriesPause != "" {
		if duration, err := time.ParseDuration(cfg.General.RetriesPause); err != nil {
			return errors.Wrap(err, "invalid retries pause")
		} else {
			cfg.General.RetriesDuration = duration
		}
	} else {
		return errors.New("empty retries pause")
	}
	if cfg.General.CallbackTimeout != "" {
		if duration, err := time.ParseDuration(cfg.General.CallbackTimeout); err != nil {
			return errors.Wrap(err, "invalid callback timeout")
		} else if duration <= 0 {
			return errors.Errorf("invalid callback timeout `%s`, it must be > 0", cfg.General.CallbackTimeout)
		} else {
			cfg.General.CallbackTimeoutDuration = duration
		}
	} else {
		cfg.General.CallbackTimeout = "5s"
		cfg.General.CallbackTimeoutDuration = 5 * time.Second
	}
	if cfg.General.StatusHistorySize <= 0 {
		return errors.Errorf("invalid status_history_size `%d`, it must be > 0", cfg.General.StatusHistorySize)
	}
	if cfg.General.WatchInterval != "" {
		if duration, err := time.ParseDuration(cfg.General.WatchInterval); err != nil {
			return errors.Wrap(err, "invalid watch interval")
		} else {
			cfg.General.WatchDuration = duration
		}
	}
	if cfg.General.FullInterval != "" {
		if duration, err := time.ParseDuration(cfg.General.FullInterval); err != nil {
			return errors.Wrap(err, "invalid full interval for watch")
		} else {
			cfg.General.FullDuration = duration
		}
	}
	if validateErr := cfg.General.WatchSchedules.Validate(); validateErr != nil {
		return validateErr
	}
	if cfg.API.CancelOperationTimeout != "" {
		duration, err := time.ParseDuration(cfg.API.CancelOperationTimeout)
		if err != nil {
			return errors.Wrap(err, "invalid api.cancel_operation_timeout")
		}
		cfg.API.CancelOperationTimeoutDuration = duration
	} else {
		cfg.API.CancelOperationTimeoutDuration = 1800 * time.Second
	}
	return nil
}

func ValidateObjectDiskConfig(cfg *Config) error {
	if !cfg.ClickHouse.UseEmbeddedBackupRestore {
		if cfg.General.RemoteStorage == "s3" && ((cfg.S3.ObjectDiskPath == "" && cfg.S3.Path == "") || (cfg.S3.ObjectDiskPath != "" && cfg.S3.Path == "") || (cfg.S3.Path != "" && strings.HasPrefix(cfg.S3.Path, cfg.S3.ObjectDiskPath))) {
			return errors.New("data in objects disks, invalid s3->object_disk_path config section, shall be not empty and shall not be prefix for s3->path, shall not inside s3->path if s3->path empty")
		}
		if cfg.General.RemoteStorage == "gcs" && ((cfg.GCS.ObjectDiskPath == "" && cfg.GCS.Path == "") || (cfg.GCS.ObjectDiskPath != "" && cfg.GCS.Path == "") || (cfg.GCS.Path != "" && strings.HasPrefix(cfg.GCS.Path, cfg.GCS.ObjectDiskPath))) {
			return errors.New("data in objects disks, invalid gcs->object_disk_path config section, shall be not empty and shall not be prefix for gcs->path, shall not inside gcs->path if gcs->path empty")
		}
		if cfg.General.RemoteStorage == "azblob" && ((cfg.AzureBlob.ObjectDiskPath == "" && cfg.AzureBlob.Path == "") || (cfg.AzureBlob.ObjectDiskPath != "" && cfg.AzureBlob.Path == "") || (cfg.AzureBlob.Path != "" && strings.HasPrefix(cfg.AzureBlob.Path, cfg.AzureBlob.ObjectDiskPath))) {
			return errors.New("data in objects disks, invalid azblob->object_disk_path config section, shall be not empty and shall not be prefix for azblob->path, shall not inside azblob->path if azblob->path empty")
		}
		if cfg.General.RemoteStorage == "cos" && ((cfg.COS.ObjectDiskPath == "" && cfg.COS.Path == "") || (cfg.COS.ObjectDiskPath != "" && cfg.COS.Path == "") || (cfg.COS.Path != "" && strings.HasPrefix(cfg.COS.Path, cfg.COS.ObjectDiskPath))) {
			return errors.New("data in objects disks, invalid cos->object_disk_path config section, shall be not empty and shall not be prefix for cos->path, shall not inside cos->path if cos->path empty")
		}
		if cfg.General.RemoteStorage == "ftp" && ((cfg.FTP.ObjectDiskPath == "" && cfg.FTP.Path == "") || (cfg.FTP.ObjectDiskPath != "" && cfg.FTP.Path == "") || (cfg.FTP.Path != "" && strings.HasPrefix(cfg.FTP.Path, cfg.FTP.ObjectDiskPath))) {
			return errors.New("data in objects disks, invalid ftp->object_disk_path config section, shall be not empty and shall not be prefix for ftp->path, shall not inside ftp->path if ftp->path empty")
		}
		if cfg.General.RemoteStorage == "sftp" && ((cfg.SFTP.ObjectDiskPath == "" && cfg.SFTP.Path == "") || (cfg.SFTP.ObjectDiskPath != "" && cfg.SFTP.Path == "") || (cfg.SFTP.Path != "" && strings.HasPrefix(cfg.SFTP.Path, cfg.SFTP.ObjectDiskPath))) {
			return errors.New("data in objects disks, invalid sftp->object_disk_path config section, shall be not empty and shall not be prefix for sftp->path, shall not inside sftp->path if sftp->path empty")
		}
	}
	return nil
}

// PrintConfig - print default / current config to stdout
func PrintConfig(ctx *cli.Command) error {
	var cfg *Config
	if ctx == nil {
		cfg = DefaultConfig()
	} else {
		var err error
		if cfg, err = GetConfigFromCli(ctx); err != nil {
			return err
		}
	}
	yml, _ := yaml.Marshal(&cfg)
	fmt.Print(string(yml))
	return nil
}

func DefaultConfig() *Config {
	uploadConcurrency := uint8(1)
	downloadConcurrency := uint8(1)
	if runtime.NumCPU() > 1 {
		uploadConcurrency = uint8(math.Round(math.Sqrt(float64(runtime.NumCPU() / 2))))
		downloadConcurrency = uint8(runtime.NumCPU() / 2)
	}
	if uploadConcurrency < 1 {
		uploadConcurrency = 1
	}
	if downloadConcurrency < 1 {
		downloadConcurrency = 1
	}
	objectDiskServerSideCopyConcurrency := uint8(32)
	return &Config{
		General: GeneralConfig{
			RemoteStorage:                       "none",
			MaxFileSize:                         0,
			BackupsToKeepLocal:                  0,
			BackupsToKeepRemote:                 0,
			LogLevel:                            "info",
			UploadConcurrency:                   uploadConcurrency,
			DownloadConcurrency:                 downloadConcurrency,
			DownloadTableOrder:                  "largest_first",
			FileTransferConcurrency:             1,
			RebaseConcurrency:                   downloadConcurrency,
			ObjectDiskServerSideCopyConcurrency: objectDiskServerSideCopyConcurrency,
			RestoreSchemaOnCluster:              "",
			UploadByPart:                        true,
			DownloadByPart:                      true,
			UseResumableState:                   true,
			RetriesOnFailure:                    3,
			RetriesPause:                        "5s",
			RetriesDuration:                     5 * time.Second,
			RetriesJitter:                       30,
			CallbackTimeout:                     "5s",
			CallbackTimeoutDuration:             5 * time.Second,
			StatusHistorySize:                   1000,
			WatchInterval:                       "1h",
			WatchDuration:                       1 * time.Hour,
			FullInterval:                        "24h",
			FullDuration:                        24 * time.Hour,
			WatchBackupNameTemplate:             "shard{shard}-{type}-{time:20060102150405}",
			RestoreDatabaseMapping:              make(map[string]string),
			RestoreTableMapping:                 make(map[string]string),
			IONicePriority:                      "idle",
			CPUNicePriority:                     15,
			RBACBackupAlways:                    true,
			RBACConflictResolution:              "recreate",
			NamedCollectionsBackupAlways:        false,
			DeleteBatchSize:                     1000,
			PipeBufferSize:                      128 * 1024,
			DownloadCopyBufferSize:              0,
			CompressionUseMultiThread:           true,
			MaxBrokenPartRatio:                  0,
			DownloadDiskLimit:                   0,
			AllowMissingFilesOnDownload:         false,
		},
		ClickHouse: ClickHouseConfig{
			Username: "default",
			Password: "",
			Host:     "localhost",
			Port:     9000,
			SkipTables: []string{
				"system.*",
				"INFORMATION_SCHEMA.*",
				"information_schema.*",
				"_temporary_and_external_tables.*",
			},
			Timeout:                          "30m",
			SyncReplicatedTables:             false,
			LogSQLQueries:                    true,
			ConfigDir:                        "/etc/clickhouse-server/",
			RestartCommand:                   "exec:systemctl restart clickhouse-server",
			IgnoreNotExistsErrorDuringFreeze: true,
			CheckReplicasBeforeAttach:        true,
			UseEmbeddedBackupRestore:         false,
			BackupMutations:                  true,
			RestoreAsAttach:                  false,
			CheckPartsColumns:                true,
			PartsColumnsBatchSize:            25,
			PartsColumnsMaxBytesBeforeExternalGroupBy: 100000000,
			PartsColumnsMaxMemoryUsage:                200000000,
			DefaultReplicaPath:                        "/clickhouse/tables/{cluster}/{shard}/{database}/{table}",
			DefaultReplicaName:                        "{replica}",
			MaxConnections:                            int(downloadConcurrency),
			// https://github.com/Altinity/clickhouse-backup/issues/1181
			SkipRestoreNonShardedReplicatedTables:      false,
			SkipCheckNonShardedReplicatedTablesCluster: "{cluster}",
			AlwaysShardedMacros:                        []string{"shard"},
		},
		AzureBlob: AzureBlobConfig{
			EndpointSchema:    "https",
			EndpointSuffix:    "core.windows.net",
			CompressionLevel:  1,
			CompressionFormat: "tar",
			MaxBuffers:        3,
			MaxPartsCount:     256,
			Timeout:           "4h",
			DeleteConcurrency: 50,
		},
		S3: S3Config{
			Region:                      "us-east-1",
			DisableSSL:                  false,
			ACL:                         "private",
			AssumeRoleARN:               "",
			CompressionLevel:            1,
			CompressionFormat:           "tar",
			DisableCertVerification:     false,
			UseCustomStorageClass:       false,
			StorageClass:                string(s3types.StorageClassStandard),
			Concurrency:                 int(downloadConcurrency + 1),
			MaxPartsCount:               4000,
			MultipartDownloadType:       "range",
			RetryMode:                   string(aws.RetryModeStandard),
			ChunkSize:                   5 * 1024 * 1024,
			DeleteConcurrency:           10,
			DeleteBatchFallbackToSingle: true,
			HTTP2SendPingTimeout:        "30s",
			HTTP2PingTimeout:            "15s",
			HTTP2WriteByteTimeout:       "60s",
			Timeout:                     "30m",
		},
		GCS: GCSConfig{
			CompressionLevel:  1,
			CompressionFormat: "tar",
			StorageClass:      "STANDARD",
			ClientPoolSize:    int(max(uploadConcurrency*3, downloadConcurrency*3, objectDiskServerSideCopyConcurrency)),
			// 16Mb default chunk size, fix https://github.com/Altinity/clickhouse-backup/issues/1292
			ChunkSize:              16 * 1024 * 1024,
			DeleteConcurrency:      50,
			UploadBufferSize:       128 * 1024,
			MultipartUploadMinSize: 1024 * 1024 * 1024,
			DownloadConcurrency:    int(downloadConcurrency + 1),
			// ranged streaming download is opt-in: ranged_download_concurrency: 8 enables it
			RangedDownloadConcurrency: 0,
			RangedDownloadMinSize:     64 * 1024 * 1024,
			RangedDownloadChunkSize:   32 * 1024 * 1024,
			RangedDownloadMaxBuffers:  64,
		},
		COS: COSConfig{
			RowURL:                 "",
			Timeout:                "2m",
			SecretID:               "",
			SecretKey:              "",
			Path:                   "",
			CompressionFormat:      "tar",
			CompressionLevel:       1,
			Concurrency:            int(downloadConcurrency + 1),
			AllowMultipartDownload: false,
			MaxPartsCount:          1000,
			DeleteConcurrency:      50,
		},
		API: APIConfig{
			ListenAddr:                            "localhost:7171",
			EnableMetrics:                         true,
			CompleteResumableAfterRestart:         true,
			CompleteResumableAfterRestartCommands: []string{"upload", "download"},
			CancelOperationTimeout:                "1800s",
			CancelOperationTimeoutDuration:        1800 * time.Second,
		},
		FTP: FTPConfig{
			Timeout:           "2m",
			Concurrency:       downloadConcurrency * 3,
			CompressionFormat: "tar",
			CompressionLevel:  1,
		},
		SFTP: SFTPConfig{
			Port:              22,
			CompressionFormat: "tar",
			CompressionLevel:  1,
			Concurrency:       int(downloadConcurrency * 3),
		},
		Custom: CustomConfig{
			CommandTimeout:         "4h",
			CommandTimeoutDuration: 4 * time.Hour,
		},
	}
}

func GetConfigFromCli(ctx *cli.Command) (*Config, error) {
	var oldEnvValues map[string]oldEnvValues
	// peek disable_environment_override from the config file before applying --env,
	// deliberately ignoring the environment, so the option can't be bypassed by the mechanisms it disables
	if envOverrideDisabled(GetConfigPath(ctx)) {
		if len(ctx.StringSlice("env")) > 0 {
			log.Warn().Msg("--env is ignored because general->disable_environment_override is enabled in the config file")
		}
	} else {
		oldEnvValues = OverrideEnvVars(ctx)
	}
	configPath := GetConfigPath(ctx)
	cfg, err := LoadConfig(configPath)
	if err != nil {
		// the server process shall not keep --env values which it can't load
		RestoreEnvVars(oldEnvValues)
		return nil, configLoadError(configPath, err, len(oldEnvValues) > 0)
	}
	// --env stays in the process environment, so config reloads of long-lived `watch` and `server` see it with plain LoadConfig,
	// only commands re-entered from the API server restore it, their own --env shall not leak into the server process
	if ctx.Int("command-id") != status.NotFromAPI {
		RestoreEnvVars(oldEnvValues)
	}
	// `restore`/`restore_remote` expose --rebind-replica-path-if-exists to override the config value per invocation.
	// Only override when passed as true, so the flag's default `false` doesn't clobber a `true` from the config file.
	// Bool is false for commands that don't declare the flag, so this is safe to evaluate for every command.
	// Unlike the old IsSet check, an explicit `--rebind-replica-path-if-exists=false` no longer forces `false`
	// over a `true` in the config file; failing towards the config file is the safe direction here.
	// WARNING: never enable this during a concurrent HA multi-replica restore — a path occupied by a live sibling
	// replica is observationally identical to stale leftovers, so rebinding there causes a split-brain replication group.
	if ctx.Bool("rebind-replica-path-if-exists") {
		cfg.ClickHouse.RebindReplicaPathIfExists = true
	}
	// `restore`/`restore_remote` expose --drop-replica-if-exists with the same only-override-when-true semantics,
	// drop our own leftover replica entry from ZooKeeper instead of rebinding to default_replica_path, see issues/1162
	// WARNING: never enable this during a concurrent HA multi-replica restore, the leftover entry can belong to a live replica.
	if ctx.Bool("drop-replica-if-exists") {
		cfg.ClickHouse.DropReplicaIfExists = true
	}
	// `download`/`restore_remote` expose --allow-missing-files, same only-override-when-true semantics, see issues/1456
	if ctx.Bool("allow-missing-files") {
		cfg.General.AllowMissingFilesOnDownload = true
	}
	return cfg, nil
}

// ErrInvalidEnvOverride - config can't be loaded only because of --env values of the command
var ErrInvalidEnvOverride = errors.New("invalid --env")

// configLoadError returns only the errors which are not caused by the config itself: wrong --env of the command and
// unavailable kubernetes secrets, they shall fail the command and not the API server which re-enters commands in its own process.
// Invalid config is always fatal, also for a running API server, to make the misconfiguration visible as CrashLoopBackOff
// or a failed systemd unit, https://github.com/Altinity/clickhouse-backup/issues/1763
func configLoadError(configPath string, err error, envOverridden bool) error {
	if envOverridden && !errors.Is(err, errKubernetesSecretUnavailable) {
		_, configErr := LoadConfig(configPath)
		if configErr == nil {
			return fmt.Errorf("%w: %w", ErrInvalidEnvOverride, err)
		}
		err = configErr
	}
	if !errors.Is(err, errKubernetesSecretUnavailable) {
		log.Fatal().Stack().Err(err).Send()
	}
	return err
}

func GetConfigPath(ctx *cli.Command) string {
	// --config is persistent on the root command, so String walks the lineage and
	// sees it whether it was passed before or after the command name
	if ctx.String("config") != DefaultConfigPath {
		return ctx.String("config")
	}
	if os.Getenv("CLICKHOUSE_BACKUP_CONFIG") != "" {
		return os.Getenv("CLICKHOUSE_BACKUP_CONFIG")
	}
	return DefaultConfigPath
}

// envOverrideDisabled reads disable_environment_override directly from the config file,
// see https://github.com/Altinity/clickhouse-backup/issues/1079
func envOverrideDisabled(configLocation string) bool {
	configYaml, err := os.ReadFile(configLocation)
	if err != nil {
		return false
	}
	cfg := Config{}
	if err := yaml.Unmarshal(configYaml, &cfg); err != nil {
		return false
	}
	return cfg.General.DisableEnvironmentOverride
}

type oldEnvValues struct {
	OldValue   string
	WasPresent bool
}

func maskSensitiveEnvValue(name, value string) string {
	upperName := strings.ToUpper(name)
	for _, token := range sensitiveEnvNameTokens {
		if strings.Contains(upperName, token) {
			return maskedEnvValue
		}
	}
	return value
}

var envOverrideFlagPrefixes = []string{
	"--environment-override=",
	"--env=",
	"-environment-override=",
	"-env=",
}

var envOverrideFlagNames = []string{
	"--environment-override",
	"--env",
	"-environment-override",
	"-env",
}

// MaskEnvOverrideCommand redacts sensitive values embedded in a command string
// via the global --env/--environment-override flag before it is logged, stored
// in the async status list, or echoed back in an API response. Only the value
// part of a sensitive NAME=VALUE override is replaced; the rest of the command
// (including non-sensitive overrides and positional arguments) is preserved
// verbatim. The returned string is display-only and must not be re-executed.
func MaskEnvOverrideCommand(command string) string {
	args, err := shlex.Split(command)
	if err != nil {
		return command
	}
	masked := command
	for i := 0; i < len(args); i++ {
		payload, ok := "", false
		for _, prefix := range envOverrideFlagPrefixes {
			if strings.HasPrefix(args[i], prefix) {
				payload, ok = args[i][len(prefix):], true
				break
			}
		}
		if !ok {
			for _, name := range envOverrideFlagNames {
				if args[i] == name && i+1 < len(args) {
					payload, ok = args[i+1], true
					break
				}
			}
		}
		if !ok {
			continue
		}
		eq := strings.Index(payload, "=")
		if eq <= 0 {
			continue
		}
		name, value := payload[:eq], payload[eq+1:]
		if value == "" || maskSensitiveEnvValue(name, value) != maskedEnvValue {
			continue
		}
		masked = strings.Replace(masked, payload, name+"="+maskedEnvValue, 1)
	}
	return masked
}

func OverrideEnvVars(ctx *cli.Command) map[string]oldEnvValues {
	env := ctx.StringSlice("env")
	oldValues := map[string]oldEnvValues{}
	logLevel := "info"
	if os.Getenv("LOG_LEVEL") != "" {
		logLevel = os.Getenv("LOG_LEVEL")
	}
	log_helper.SetLogLevelFromString(logLevel)
	if len(env) > 0 {
		processEnvFromCli := func(process func(envVariable []string)) {
			for _, v := range env {
				envVariable := strings.SplitN(v, "=", 2)
				if len(envVariable) < 2 {
					envVariable = append(envVariable, "true")
				}
				process(envVariable)
			}
		}

		processEnvFromCli(func(envVariable []string) {
			if envVariable[0] == "LOG_LEVEL" {
				log_helper.SetLogLevelFromString(envVariable[1])
			}
		})

		processEnvFromCli(func(envVariable []string) {
			log.Info().Msgf("override %s=%s", envVariable[0], maskSensitiveEnvValue(envVariable[0], envVariable[1]))
			// duplicated --env key, keep the value from before the first override, otherwise restore leaves the first override set
			if _, alreadyOverridden := oldValues[envVariable[0]]; !alreadyOverridden {
				oldValue, wasPresent := os.LookupEnv(envVariable[0])
				oldValues[envVariable[0]] = oldEnvValues{
					OldValue:   oldValue,
					WasPresent: wasPresent,
				}
			}
			if err := os.Setenv(envVariable[0], envVariable[1]); err != nil {
				log.Warn().Msgf("can't override %s=%s, error: %v", envVariable[0], maskSensitiveEnvValue(envVariable[0], envVariable[1]), err)
			}
		})
	}
	return oldValues
}

func RestoreEnvVars(envVars map[string]oldEnvValues) {
	for name, oldEnv := range envVars {
		if oldEnv.WasPresent {
			if err := os.Setenv(name, oldEnv.OldValue); err != nil {
				log.Warn().Msgf("RestoreEnvVars can't restore %s=%s, error: %v", name, oldEnv.OldValue, err)
			}
		} else {
			if err := os.Unsetenv(name); err != nil {
				log.Warn().Msgf("RestoreEnvVars can't delete %s, error: %v", name, err)
			}
		}
	}
}
