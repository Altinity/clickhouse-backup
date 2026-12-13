package object_disk

import (
	"bufio"
	"bytes"
	"context"
	"crypto/md5"
	"encoding/base64"
	"fmt"
	"io"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/Altinity/clickhouse-backup/v2/pkg/clickhouse"
	"github.com/Altinity/clickhouse-backup/v2/pkg/config"
	"github.com/Altinity/clickhouse-backup/v2/pkg/storage"
	"github.com/Altinity/clickhouse-backup/v2/pkg/storage/bwlimit"
	"github.com/antchfx/xmlquery"
	"github.com/pkg/errors"
	"github.com/puzpuzpuz/xsync"
	"github.com/rs/zerolog/log"
)

type MetadataVersion uint32

// origin https://github.com/ClickHouse/ClickHouse/blame/master/src/Disks/ObjectStorages/DiskObjectStorageMetadata.h#L15
const (
	VersionAbsolutePaths MetadataVersion = 1
	VersionRelativePath  MetadataVersion = 2
	VersionReadOnlyFlag  MetadataVersion = 3
	VersionInlineData    MetadataVersion = 4
	VersionFullObjectKey MetadataVersion = 5
)

type StorageObject struct {
	IsAbsolute bool
	ObjectSize int64
	ObjectPath string
}

type Metadata struct {
	Version            MetadataVersion
	StorageObjectCount int
	TotalSize          int64
	StorageObjects     []StorageObject
	RefCount           int
	ReadOnly           bool
	InlineData         string
	Path               string
}

type Object struct {
	Key      string
	Created  time.Time
	Deleted  time.Time
	Versions []string
	Deletes  []string
	Size     int64
}

func ReadIntText(scanner *bufio.Scanner) (int, error) {

	scanner.Scan()
	value := scanner.Text()
	intValue, err := strconv.Atoi(value)
	if err != nil {
		return -1, errors.Wrap(err, "ReadIntText strconv.Atoi")
	}
	return intValue, nil
}

func ReadInt64Text(scanner *bufio.Scanner) (int64, error) {
	scanner.Scan()
	value := scanner.Text()
	intValue, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return -1, errors.Wrap(err, "ReadInt64Text strconv.ParseInt")
	}
	return intValue, nil
}

func ReadBoolText(scanner *bufio.Scanner) (bool, error) {

	scanner.Scan()
	value := scanner.Text()
	intValue, err := strconv.Atoi(value)
	if err != nil {
		return false, errors.Wrap(err, "ReadBoolText strconv.Atoi")
	}
	return intValue > 0, nil
}

func (m *Metadata) readFromFile(file io.Reader) error {

	scanner := bufio.NewScanner(file)
	// todo think about, resize scanner's capacity for lines over 64K
	scanner.Split(bufio.ScanWords)

	version, err := ReadIntText(scanner)

	if err != nil {
		return errors.Wrap(err, "readFromFile ReadIntText version")
	}

	if version < int(VersionAbsolutePaths) || version > int(VersionFullObjectKey) {
		return errors.Errorf("invalid metadata.Version=%v", version)
	}

	m.Version = MetadataVersion(version)

	m.StorageObjectCount, err = ReadIntText(scanner)
	if err != nil {
		return errors.WithStack(errors.Wrap(err, "can't read StorageObjectCount"))
	}

	m.TotalSize, err = ReadInt64Text(scanner)
	if err != nil {
		return errors.WithStack(errors.Wrap(err, "can't read TotalSize"))
	}

	for i := 0; i < m.StorageObjectCount; i++ {
		storageObject := StorageObject{IsAbsolute: m.Version == VersionAbsolutePaths || m.Version == VersionFullObjectKey}
		storageObject.ObjectSize, err = ReadInt64Text(scanner)
		if err != nil {
			return errors.WithStack(errors.Wrap(err, "can't read ObjectSize"))
		}

		scanner.Scan()
		storageObject.ObjectPath = scanner.Text()
		// 25.10+ contains full path, need make it relative again, for properly backup/restore/delete, https://github.com/Altinity/clickhouse-backup/issues/1290
		if storageObject.IsAbsolute {
			objPathParts := strings.Split(storageObject.ObjectPath, "/")
			if len(objPathParts) >= 2 {
				storageObject.ObjectPath = strings.Join(objPathParts[len(objPathParts)-2:], "/")
			}
		}

		m.StorageObjects = append(m.StorageObjects, storageObject)
	}

	m.RefCount, err = ReadIntText(scanner)
	if err != nil {
		return errors.WithStack(errors.Wrap(err, "can't read TotalSize"))
	}

	if version >= int(VersionReadOnlyFlag) {
		m.ReadOnly, err = ReadBoolText(scanner)
		if err != nil {
			return errors.WithStack(errors.Wrap(err, "can't read ReadOnly"))
		}
	}

	if version >= int(VersionInlineData) {
		scanner.Scan()
		m.InlineData = scanner.Text()
	}
	return nil
}

func (m *Metadata) writeToFile(file *os.File) error {
	var b2i = map[bool]string{false: "0", true: "1"}
	var err error

	if _, err = file.WriteString(strconv.FormatInt(int64(m.Version), 10) + "\n"); err != nil {
		return errors.Wrap(err, "writeToFile write version")
	}

	if _, err = file.WriteString(strconv.FormatInt(int64(m.StorageObjectCount), 10) + "\t" + strconv.FormatInt(m.TotalSize, 10) + "\n"); err != nil {
		return errors.Wrap(err, "writeToFile write object count")
	}

	for i := 0; i < m.StorageObjectCount; i++ {
		if _, err = file.WriteString(strconv.FormatInt(m.StorageObjects[i].ObjectSize, 10) + "\t" + m.StorageObjects[i].ObjectPath + "\n"); err != nil {
			return errors.Wrap(err, "writeToFile write storage object")
		}
	}

	if _, err = file.WriteString(strconv.FormatInt(int64(m.RefCount), 10) + "\n"); err != nil {
		return errors.Wrap(err, "writeToFile write ref count")
	}

	if m.Version >= VersionReadOnlyFlag {
		if _, err = file.WriteString(b2i[m.ReadOnly] + "\n"); err != nil {
			return errors.Wrap(err, "writeToFile write read only flag")
		}
	}

	if m.Version >= VersionInlineData {
		if _, err = file.WriteString(m.InlineData + "\n"); err != nil {
			return errors.Wrap(err, "writeToFile write inline data")
		}
	}
	return nil
}

type ObjectStorageCredentials struct {
	Type                      string // aws, gcs, azblob
	EndPoint                  string
	S3AccessKey               string
	S3SecretKey               string
	S3AssumeRole              string
	S3Region                  string
	S3StorageClass            string
	S3SSECustomerKey          string // <server_side_encryption_customer_key_base64>
	S3SSEKMSKeyId             string // <server_side_encryption_kms_key_id>
	S3SSEKMSEncryptionContext string // <server_side_encryption_kms_encryption_context>
	AzureAccountName          string
	AzureAccountKey           string
	AzureContainerName        string
	AzureSAS                  string // SharedAccessSignature of <connection_string>
}

var DisksCredentials = xsync.NewMapOf[ObjectStorageCredentials]()

type ObjectStorageConnection struct {
	Type string
	// MetadataType - `local` for VFS disks with local metadata files, `plain` / `plain_rewritable` for disks
	// whose object keys are derived from logical paths (no local metadata files)
	MetadataType string
	S3           *storage.S3
	AzureBlob    *storage.AzureBlob
	MetadataPath string
}

func (c *ObjectStorageConnection) GetRemoteStorage() storage.RemoteStorage {
	switch c.Type {
	case "s3":
		return c.S3
	case "azure", "azure_blob_storage":
		return c.AzureBlob
	}
	log.Fatal().Stack().Msgf("invalid ObjectStorageConnection.type %s", c.Type)
	return nil
}

func (c *ObjectStorageConnection) GetRemoteBucket() string {
	switch c.Type {
	case "s3":
		return c.S3.Config.Bucket
	case "azure", "azure_blob_storage":
		return c.AzureBlob.Config.Container
	}
	log.Fatal().Stack().Msgf("invalid ObjectStorageConnection.type %s", c.Type)
	return ""
}

func (c *ObjectStorageConnection) GetRemotePath() string {
	switch c.Type {
	case "s3":
		return c.S3.Config.Path
	case "azure", "azure_blob_storage":
		return c.AzureBlob.Config.Path
	}
	log.Fatal().Stack().Msgf("invalid ObjectStorageConnection.type %s", c.Type)
	return ""
}

func (c *ObjectStorageConnection) GetRemoteObjectDiskPath() string {
	switch c.Type {
	case "s3":
		return c.S3.Config.ObjectDiskPath
	case "azure", "azure_blob_storage":
		return c.AzureBlob.Config.ObjectDiskPath
	}
	log.Fatal().Stack().Msgf("invalid ObjectStorageConnection.type %s", c.Type)
	return ""
}

var DisksConnections = xsync.NewMapOf[*ObjectStorageConnection]()

var SystemDisks = xsync.NewMapOf[clickhouse.Disk]()

var InitCredentialsAndConnectionsMutex sync.Mutex

func InitCredentialsAndConnections(ctx context.Context, ch *clickhouse.ClickHouse, cfg *config.Config, diskName string) error {
	var err error
	InitCredentialsAndConnectionsMutex.Lock()
	defer InitCredentialsAndConnectionsMutex.Unlock()
	if _, exists := DisksCredentials.Load(diskName); !exists {
		if err = getObjectDisksCredentials(ctx, ch, diskName); err != nil {
			return errors.Wrap(err, "InitCredentialsAndConnections getObjectDisksCredentials")
		}
	}
	if _, exists := DisksConnections.Load(diskName); !exists {
		connection, err := makeObjectDiskConnection(ctx, ch, cfg, diskName)
		if err != nil {
			return errors.Wrap(err, "InitCredentialsAndConnections makeObjectDiskConnection")
		}
		DisksConnections.Store(diskName, connection)
	}
	return nil
}

func ReadMetadataFromFile(path string) (*Metadata, error) {
	metadataFile, err := os.Open(path)
	if err != nil {
		return nil, errors.Wrap(err, "ReadMetadataFromFile os.Open")
	}
	return ReadMetadataFromReader(metadataFile, path)
}

func ReadMetadataFromReader(metadataFile io.ReadCloser, path string) (*Metadata, error) {
	defer func() {
		if err := metadataFile.Close(); err != nil {
			log.Warn().Msgf("can't close reader %s: %v", path, err)
		}
	}()

	var metadata Metadata
	metadata.Path = path
	if err := metadata.readFromFile(metadataFile); err != nil {
		return nil, errors.Wrap(err, "ReadMetadataFromReader readFromFile")
	}
	return &metadata, nil
}

// WriteMetadataToFile writes the metadata into a new file and renames it over `path`, owner and mode of the old file
// are kept so clickhouse-server can still read it. The metadata files of a local backup are hardlinked into the
// restored table, an in-place write would change the parts of the already restored table,
// https://github.com/Altinity/clickhouse-backup/issues/1568
func WriteMetadataToFile(metadata *Metadata, path string) error {
	metadataFile, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".*.tmp")
	if err != nil {
		return errors.Wrap(err, "WriteMetadataToFile os.CreateTemp")
	}
	tmpPath := metadataFile.Name()
	if err = metadata.writeToFile(metadataFile); err != nil {
		_ = metadataFile.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err = metadataFile.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return errors.Wrapf(err, "WriteMetadataToFile close %s", tmpPath)
	}
	if fInfo, statErr := os.Stat(path); statErr == nil {
		if err = os.Chmod(tmpPath, fInfo.Mode().Perm()); err != nil {
			_ = os.Remove(tmpPath)
			return errors.Wrapf(err, "WriteMetadataToFile chmod %s", tmpPath)
		}
		if stat, ok := fInfo.Sys().(*syscall.Stat_t); ok && os.Getuid() == 0 {
			if err = os.Chown(tmpPath, int(stat.Uid), int(stat.Gid)); err != nil {
				_ = os.Remove(tmpPath)
				return errors.Wrapf(err, "WriteMetadataToFile chown %s", tmpPath)
			}
		}
	}
	if err = os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return errors.Wrapf(err, "WriteMetadataToFile rename %s -> %s", tmpPath, path)
	}
	return nil
}

// credentialsFromDiskArgs - build object storage credentials from per disk settings, `get` abstracts the source:
// `storage_configuration/disks/<name>` XML elements or `disk(...)` arguments of a table DDL
// https://github.com/Altinity/clickhouse-backup/issues/943
// ok=false means the disk is not an object storage disk and carries no credentials, `source` is used in messages only
func credentialsFromDiskArgs(ctx context.Context, ch *clickhouse.ClickHouse, version int, source string, get func(key string) (string, bool)) (ObjectStorageCredentials, bool, error) {
	var creds ObjectStorageCredentials
	diskType, exists := get("type")
	if !exists {
		return creds, false, nil
	}
	// https://github.com/Altinity/clickhouse-backup/issues/1112
	if diskType == "object_storage" {
		objectStorageType, objectStorageTypeExists := get("object_storage_type")
		if !objectStorageTypeExists {
			return creds, false, errors.Errorf("%s, contains <type>object_storage</type>, but doesn't contains <object_storage_type> tag", source)
		}
		diskType = objectStorageType
		if metadataType, metadataTypeExists := get("metadata_type"); metadataTypeExists {
			// cas - Antalya content-addressed disk, same connection settings, https://github.com/Altinity/clickhouse-backup/issues/1562
			if metadataType != "local" && metadataType != "plain" && metadataType != "plain_rewritable" && metadataType != "cas" {
				return creds, false, errors.Errorf("%s, unsupported <metadata_type>%s</metadata_type>", source, metadataType)
			}
		}
	}
	switch diskType {
	case "s3", "s3_plain", "s3_plain_rewritable":
		creds.Type = "s3"
		if supportBatchDelete, supportBatchDeleteExists := get("support_batch_delete"); supportBatchDeleteExists && supportBatchDelete == "false" {
			creds.Type = "gcs"
		}
		endPoint, endPointExists := get("endpoint")
		if !endPointExists {
			return creds, false, errors.Errorf("%s doesn't contains <endpoint>", source)
		}
		creds.EndPoint = endPoint
		// macros works only after 23.3+ https://github.com/Altinity/clickhouse-backup/issues/750
		if version > 23003000 {
			var err error
			if creds.EndPoint, err = ch.ApplyMacros(ctx, creds.EndPoint); err != nil {
				return creds, false, errors.Wrapf(err, "%s apply macros to <endpoint> error", source)
			}
		}
		if region, regionExists := get("region"); regionExists {
			creds.S3Region = region
		}
		creds.S3StorageClass = "STANDARD"
		if storageClass, storageClassExists := get("s3_storage_class"); storageClassExists {
			creds.S3StorageClass = storageClass
		}
		accessKey, accessKeyExists := get("access_key_id")
		secretKey, secretKeyExists := get("secret_access_key")
		if accessKeyExists && secretKeyExists {
			creds.S3AccessKey = accessKey
			creds.S3SecretKey = secretKey
		} else {
			log.Warn().Msgf("%s doesn't contains <access_key_id> and <secret_access_key> environment variables will use", source)
			creds.S3AssumeRole = os.Getenv("AWS_ROLE_ARN")
			if _, useEnvironmentCredentials := get("use_environment_credentials"); useEnvironmentCredentials {
				creds.S3AccessKey = os.Getenv("AWS_ACCESS_KEY_ID")
				creds.S3SecretKey = os.Getenv("AWS_SECRET_ACCESS_KEY")
			}
		}
		if S3SSECustomerKey, S3SSECustomerKeyExists := get("server_side_encryption_customer_key_base64"); S3SSECustomerKeyExists {
			creds.S3SSECustomerKey = S3SSECustomerKey
		}
		if S3SSEKMSKeyId, S3SSEKMSKeyIdExists := get("server_side_encryption_kms_key_id"); S3SSEKMSKeyIdExists {
			creds.S3SSEKMSKeyId = S3SSEKMSKeyId
		}
		if S3SSEKMSEncryptionContext, S3SSEKMSEncryptionContextExists := get("server_side_encryption_kms_encryption_context"); S3SSEKMSEncryptionContextExists {
			creds.S3SSEKMSEncryptionContext = S3SSEKMSEncryptionContext
		}
		return creds, true, nil
	case "azure", "azure_blob_storage", "azure_plain", "azure_plain_rewritable":
		creds.Type = "azblob"
		if err := azureCredentialsFromDiskArgs(version, source, get, &creds); err != nil {
			return creds, false, err
		}
		return creds, true, nil
	}
	return creds, false, nil
}

// azureCredentialsFromDiskArgs - the same endpoint and authentication rules as processEndpoint and getAuthMethod
// in clickhouse-server src/Disks/DiskObjectStorage/ObjectStorages/AzureBlobStorage/AzureBlobStorageCommon.cpp:
// endpoint is <endpoint> or <connection_string> or <storage_account_url>, authentication is <account_name> + <account_key>
// or the key / SAS of <connection_string>, otherwise <use_workload_identity> or a managed identity which
// makeObjectDiskConnection replaces with DefaultAzureCredential, https://github.com/Altinity/clickhouse-backup/issues/1604
func azureCredentialsFromDiskArgs(version int, source string, get func(key string) (string, bool), creds *ObjectStorageCredentials) error {
	accountName, accountNameExists := get("account_name")
	accountKey, accountKeyExists := get("account_key")
	containerName, containerNameExists := get("container_name")
	if !containerNameExists {
		containerName, containerNameExists = get("container")
	}
	if endpoint, endpointExists := get("endpoint"); endpointExists {
		// <endpoint>http://host/account/container/prefix</endpoint>, or http://host/container/prefix with <endpoint_contains_account_name>false
		endpointURL, err := url.Parse(endpoint)
		if err != nil || endpointURL.Host == "" {
			return errors.Errorf("%s, invalid <endpoint>%s</endpoint>", source, endpoint)
		}
		pathItems := strings.SplitN(strings.TrimPrefix(endpointURL.Path, "/"), "/", 3)
		if containsAccountName, exists := get("endpoint_contains_account_name"); !exists || (containsAccountName != "false" && containsAccountName != "0") {
			if len(pathItems) < 2 || pathItems[0] == "" || pathItems[1] == "" {
				return errors.Errorf("%s, expected account_name and container_name in <endpoint>%s</endpoint>", source, endpoint)
			}
			accountName, accountNameExists = pathItems[0], true
			pathItems = pathItems[1:]
		} else {
			pathItems = strings.SplitN(strings.Join(pathItems, "/"), "/", 2)
			if pathItems[0] == "" {
				return errors.Errorf("%s, expected container_name in <endpoint>%s</endpoint>", source, endpoint)
			}
		}
		containerName, containerNameExists = pathItems[0], true
		prefix := ""
		if len(pathItems) > 1 {
			prefix = pathItems[1]
		}
		// azure <endpoint_subpath> exists since 25.1, older versions ignore it
		if subPath, subPathExists := get("endpoint_subpath"); subPathExists && version >= 25001000 {
			if prefix != "" && !strings.HasSuffix(prefix, "/") {
				prefix += "/"
			}
			prefix += subPath
		}
		creds.EndPoint = endpointURL.Scheme + "://" + endpointURL.Host
		// makeObjectDiskConnection trims /<account_name> from the path, the rest is the object key prefix
		if accountNameExists {
			creds.EndPoint += "/" + accountName
		}
		if prefix != "" {
			creds.EndPoint += "/" + prefix
		}
	} else if connectionString, connectionStringExists := get("connection_string"); connectionStringExists {
		params := map[string]string{}
		for _, item := range strings.Split(connectionString, ";") {
			if key, value, found := strings.Cut(strings.TrimSpace(item), "="); found {
				params[key] = value
			}
		}
		if !accountNameExists && params["AccountName"] != "" {
			accountName, accountNameExists = params["AccountName"], true
		}
		if !accountKeyExists && params["AccountKey"] != "" {
			accountKey, accountKeyExists = params["AccountKey"], true
		}
		creds.AzureSAS = params["SharedAccessSignature"]
		if blobEndpoint, blobEndpointExists := params["BlobEndpoint"]; blobEndpointExists {
			creds.EndPoint = strings.TrimSuffix(blobEndpoint, "/")
		} else {
			protocol, endpointSuffix := params["DefaultEndpointsProtocol"], params["EndpointSuffix"]
			if protocol == "" {
				protocol = "https"
			}
			if endpointSuffix == "" {
				endpointSuffix = "core.windows.net"
			}
			if !accountNameExists {
				return errors.Errorf("%s, <connection_string> doesn't contains AccountName or BlobEndpoint", source)
			}
			creds.EndPoint = protocol + "://" + accountName + ".blob." + endpointSuffix
		}
	} else if storageAccountURL, storageAccountURLExists := get("storage_account_url"); storageAccountURLExists {
		creds.EndPoint = storageAccountURL
	} else {
		return errors.Errorf("%s doesn't contains <storage_account_url>, <connection_string> or <endpoint>", source)
	}
	if !containerNameExists {
		return errors.Errorf("%s doesn't contains <container_name>", source)
	}
	creds.AzureContainerName = containerName
	if !accountNameExists {
		// https://<account>.blob.core.windows.net or http://azurite:10000/<account>
		endpointURL, err := url.Parse(creds.EndPoint)
		if err != nil {
			return errors.Wrapf(err, "%s, invalid endpoint %s", source, creds.EndPoint)
		}
		if host, _, isBlobHost := strings.Cut(endpointURL.Host, ".blob."); isBlobHost {
			accountName = host
		} else {
			accountName, _, _ = strings.Cut(strings.TrimPrefix(endpointURL.Path, "/"), "/")
		}
		if accountName == "" {
			return errors.Errorf("%s doesn't contains <account_name> and can't get it from %s", source, creds.EndPoint)
		}
	}
	creds.AzureAccountName = accountName
	if accountKeyExists {
		creds.AzureAccountKey = accountKey
	}
	return nil
}

// systemDiskPath - raw `system.disks` name and path, without the grouping which clickhouse.GetDisks applies
type systemDiskPath struct {
	Name string `ch:"name"`
	Path string `ch:"path"`
}

// getCustomDisksCredentials - credentials of `SETTINGS disk = disk(...)` disks exist only in the table DDL
// https://github.com/Altinity/clickhouse-backup/issues/943
// Failures are logged, not returned: this pass runs for every backup over all tables, so an unreadable or
// unparsable DDL of one table must not break backups of unrelated tables. When credentials of a disk which is
// really needed stay missing, makeObjectDiskConnection still fails with
// `<disk> is not present in object_disk.DisksCredentials`.
func getCustomDisksCredentials(ctx context.Context, ch *clickhouse.ClickHouse, version int) {
	tables, err := ch.GetCustomDiskTables(ctx)
	if err != nil {
		log.Warn().Msgf("getCustomDisksCredentials: %v", err)
	}
	if len(tables) == 0 {
		return
	}
	systemDisks := make([]systemDiskPath, 0)
	if err = ch.SelectContext(ctx, &systemDisks, "SELECT name, path FROM system.disks"); err != nil {
		log.Warn().Msgf("getCustomDisksCredentials: can't select system.disks: %v", err)
		return
	}
	// diskReferences - `disk = '<name>'` references to another disk, resolved after all tables are parsed
	diskReferences := map[string]string{}
	for _, t := range tables {
		if strings.Contains(t.CreateTableQuery, "'[HIDDEN]'") {
			continue
		}
		def, parseErr := clickhouse.ParseCustomDisk(t.CreateTableQuery)
		if parseErr != nil {
			log.Warn().Msgf("getCustomDisksCredentials: can't parse `disk = disk(...)` of %s.%s: %v", t.Database, t.Name, parseErr)
			continue
		}
		if def == nil {
			continue
		}
		diskNames := customDiskNames(ctx, ch, t, def, systemDisks)
		if len(diskNames) == 0 {
			log.Warn().Msgf("getCustomDisksCredentials: can't resolve system.disks names of `disk = disk(...)` table %s.%s", t.Database, t.Name)
			continue
		}
		leaf := def.Leaf()
		if reference, isReference := leaf.Args["disk"]; isReference {
			for _, diskName := range diskNames {
				diskReferences[diskName] = reference
			}
			continue
		}
		source := fmt.Sprintf("%s.%s -> SETTINGS disk = disk(...)", t.Database, t.Name)
		creds, ok, credsErr := credentialsFromDiskArgs(ctx, ch, version, source, func(key string) (string, bool) {
			value, valueExists := leaf.Args[key]
			return value, valueExists
		})
		if credsErr != nil {
			log.Warn().Msgf("getCustomDisksCredentials: %v", credsErr)
			continue
		}
		if !ok {
			continue
		}
		for _, diskName := range diskNames {
			// config.xml is authoritative, a `name =` argument may collide with a disk declared there
			DisksCredentials.LoadOrStore(diskName, creds)
		}
		log.Debug().Msgf("getCustomDisksCredentials: %s.%s provides %s credentials for disks %v", t.Database, t.Name, creds.Type, diskNames)
	}
	for diskName, reference := range diskReferences {
		if referenceCreds, referenceExists := DisksCredentials.Load(reference); referenceExists {
			DisksCredentials.LoadOrStore(diskName, referenceCreds)
			log.Debug().Msgf("getCustomDisksCredentials: disk %s reuse credentials of disk %s", diskName, reference)
		} else {
			log.Warn().Msgf("getCustomDisksCredentials: disk %s reference to disk %s which not contains DiskCredentials", diskName, reference)
		}
	}
}

// customDiskNames - every `system.disks` name a `SETTINGS disk = disk(...)` table can report in `system.parts`.
// ClickHouse names an anonymous inline disk `__tmp_internal_<hash of the canonical AST>`, the hash can't be
// reproduced outside of clickhouse-server, so names are resolved through system tables: the outer disk from
// `system.tables.storage_policy` = `__<disk name>`, every `system.disks` row which shares the outer disk path
// (a `cache` wrapper has the same path as the disk it wraps), the disks of already existing parts, and every
// `name =` argument of the declaration.
func customDiskNames(ctx context.Context, ch *clickhouse.ClickHouse, t clickhouse.Table, def *clickhouse.CustomDisk, systemDisks []systemDiskPath) []string {
	names := map[string]bool{}
	for d := def; d != nil; d = d.Nested {
		if name, nameExists := d.Args["name"]; nameExists && name != "" {
			names[name] = true
		}
	}
	if strings.HasPrefix(t.StoragePolicy, clickhouse.TmpStoragePolicyPrefix) {
		outer := strings.TrimPrefix(t.StoragePolicy, clickhouse.TmpStoragePolicyPrefix)
		names[outer] = true
		outerPath := ""
		for _, d := range systemDisks {
			if d.Name == outer {
				outerPath = d.Path
				break
			}
		}
		if outerPath != "" {
			for _, d := range systemDisks {
				if d.Path == outerPath {
					names[d.Name] = true
				}
			}
		}
	}
	partDisks := make([]struct {
		DiskName string `ch:"disk_name"`
	}, 0)
	partDisksSQL := "SELECT DISTINCT disk_name FROM system.parts WHERE database=? AND table=?"
	if err := ch.SelectContext(ctx, &partDisks, partDisksSQL, t.Database, t.Name); err != nil {
		log.Warn().Msgf("customDiskNames: can't select system.parts disks of %s.%s: %v", t.Database, t.Name, err)
	}
	for _, p := range partDisks {
		names[p.DiskName] = true
	}
	diskNames := make([]string, 0, len(names))
	for name := range names {
		diskNames = append(diskNames, name)
	}
	sort.Strings(diskNames)
	return diskNames
}

func getObjectDisksCredentials(ctx context.Context, ch *clickhouse.ClickHouse, requestedDiskName string) error {
	var version int
	var err error
	if version, err = ch.GetVersion(ctx); err != nil {
		return errors.Wrap(err, "getObjectDisksCredentials GetVersion")
	} else if version <= 20006000 {
		return nil
	}
	configFile, doc, err := ch.ParseXML(ctx, "config.xml")
	if err != nil {
		return errors.Wrap(err, "getObjectDisksCredentials ParseXML")
	}
	root := xmlquery.FindOne(doc, "/")
	if root == nil {
		return errors.New("object_disk->getObjectDisksCredentials root node not found")
	}
	disks := xmlquery.Find(doc, fmt.Sprintf("/%s/storage_configuration/disks/*", root.Data))
	for _, d := range disks {
		diskName := d.Data
		source := fmt.Sprintf("%s -> /%s/storage_configuration/disks/%s", configFile, root.Data, diskName)
		creds, ok, credsErr := credentialsFromDiskArgs(ctx, ch, version, source, func(key string) (string, bool) {
			node := d.SelectElement(key)
			if node == nil {
				return "", false
			}
			return strings.Trim(node.InnerText(), "\r\n \t"), true
		})
		if credsErr != nil {
			return credsErr
		}
		if ok {
			DisksCredentials.Store(diskName, creds)
		}
	}
	for _, d := range disks {
		diskName := d.Data
		if diskTypeNode := d.SelectElement("type"); diskTypeNode != nil {
			diskType := diskTypeNode.InnerText()
			switch diskType {
			case "encrypted", "cache":
				_, exists := DisksCredentials.Load(diskName)
				if !exists {
					if diskNode := d.SelectElement("disk"); diskNode != nil {
						childDiskName := diskNode.InnerText()
						if childCreds, childExists := DisksCredentials.Load(childDiskName); childExists {
							DisksCredentials.Store(diskName, childCreds)
						} else {
							log.Warn().Msgf("disk %s with type %s, reference to  childDisk %s which not contains DiskCredentials", diskName, diskType, childDiskName)
						}
					}
				}
			}
		}
	}
	// `SETTINGS disk = disk(...)` custom disks exist since 23.2, their credentials live only in the table DDL,
	// the pass scans system.tables.create_table_query, so it runs only when the config didn't provide the disk
	// https://github.com/Altinity/clickhouse-backup/issues/943
	if _, exists := DisksCredentials.Load(requestedDiskName); !exists && version >= 23002000 {
		getCustomDisksCredentials(ctx, ch, version)
	}
	return nil
}

// S3VirtualHostBucketRE https://docs.aws.amazon.com/AmazonS3/latest/dev/VirtualHosting.html#virtual-hosted-style-access
var S3VirtualHostBucketRE = regexp.MustCompile(`((.+)\.(s3express[\-a-z0-9]+|s3|cos|obs|oss-data-acc|oss|eos)([.\-][a-z0-9\-.:]+))`)

// BuildS3SSECustomerHeaders derives the full SSE-C header triplet (algorithm,
// key, key MD5) from a ClickHouse <server_side_encryption_customer_key_base64>
// value. ClickHouse only supports AES256 for SSE-C and stores the customer key
// base64-encoded; AWS S3 requires the MD5 of the raw key (also base64-encoded)
// in addition to the key and algorithm on every HeadObject/GetObject request
// against an SSE-C encrypted object, otherwise the server returns 400.
// See https://github.com/Altinity/clickhouse-backup/issues/1374
func BuildS3SSECustomerHeaders(b64Key string) (algorithm, key, keyMD5 string, err error) {
	rawKey, decodeErr := base64.StdEncoding.DecodeString(b64Key)
	if decodeErr != nil {
		return "", "", "", errors.Wrap(decodeErr, "BuildS3SSECustomerHeaders base64 decode")
	}
	sum := md5.Sum(rawKey)
	return "AES256", b64Key, base64.StdEncoding.EncodeToString(sum[:]), nil
}

func makeObjectDiskConnection(ctx context.Context, ch *clickhouse.ClickHouse, cfg *config.Config, diskName string) (*ObjectStorageConnection, error) {
	creds, exists := DisksCredentials.Load(diskName)
	if !exists {
		return nil, errors.Errorf("%s is not present in object_disk.DisksCredentials", diskName)
	}
	connection := ObjectStorageConnection{}
	if SystemDisks.Size() == 0 {
		disks, err := ch.GetDisks(ctx, false)
		if err != nil {
			return nil, errors.Wrap(err, "makeObjectDiskConnection GetDisks")
		}
		for _, d := range disks {
			SystemDisks.Store(d.Name, d)
		}
	}
	disk, exists := SystemDisks.Load(diskName)
	if !exists {
		// `SETTINGS disk = disk(...)` disks appear in system.disks only after the table is created,
		// refresh the cache once, https://github.com/Altinity/clickhouse-backup/issues/943
		disks, err := ch.GetDisks(ctx, false)
		if err != nil {
			return nil, errors.Wrap(err, "makeObjectDiskConnection GetDisks refresh")
		}
		for _, d := range disks {
			SystemDisks.Store(d.Name, d)
		}
		if disk, exists = SystemDisks.Load(diskName); !exists {
			return nil, errors.Errorf("%s is not presnet in object_disk.SystemDisks", diskName)
		}
	}
	if disk.Type != "s3" && disk.Type != "s3_plain" && disk.Type != "s3_plain_rewritable" && disk.Type != "azure_blob_storage" && disk.Type != "azure" && disk.Type != "encrypted" {
		return nil, errors.Errorf("%s have unsupported type %s", diskName, disk.Type)
	}
	connection.MetadataType = disk.MetadataType
	connection.MetadataPath = disk.Path

	switch creds.Type {
	case "s3", "gcs":
		connection.Type = "s3"
		s3cfg := config.S3Config{
			Debug: cfg.S3.Debug, MaxPartsCount: cfg.S3.MaxPartsCount, ChunkSize: cfg.S3.ChunkSize, Concurrency: 1, Timeout: cfg.S3.Timeout,
			DeleteConcurrency:           max(1, cfg.S3.DeleteConcurrency),
			DeleteBatchMinSize:          cfg.S3.DeleteBatchMinSize,
			DeleteBatchFallbackToSingle: cfg.S3.DeleteBatchFallbackToSingle,
		}
		s3URL, err := url.Parse(creds.EndPoint)
		if err != nil {
			return nil, errors.Wrap(err, "makeObjectDiskConnection url.Parse s3")
		}
		if s3URL.Scheme == "http" {
			s3cfg.DisableSSL = true
		}
		if cfg.S3.Concurrency > 0 {
			s3cfg.Concurrency = cfg.S3.Concurrency
		}
		if cfg.S3.DisableCertVerification && !strings.HasSuffix(s3URL.Host, ".amazonaws.com") && !strings.HasSuffix(s3URL.Host, ".googleapis.com") {
			s3cfg.DisableCertVerification = cfg.S3.DisableCertVerification
		}
		s3cfg.Region = "us-east-1"
		if creds.S3Region != "" {
			s3cfg.Region = creds.S3Region
		} else if cfg.S3.Region != "" {
			s3cfg.Region = cfg.S3.Region
		}
		if creds.S3StorageClass != "" {
			s3cfg.StorageClass = creds.S3StorageClass
		} else {
			s3cfg.StorageClass = cfg.S3.StorageClass
		}
		if creds.S3AssumeRole != "" {
			s3cfg.AssumeRoleARN = creds.S3AssumeRole
		}
		if creds.S3AccessKey != "" {
			s3cfg.AccessKey = creds.S3AccessKey
		}
		if creds.S3SecretKey != "" {
			s3cfg.SecretKey = creds.S3SecretKey
		}
		if creds.S3SSECustomerKey != "" {
			// https://github.com/Altinity/clickhouse-backup/issues/1374
			// ClickHouse stores only the base64 customer key in storage.xml;
			// AWS S3 (and MinIO) require the full SSE-C header triplet for
			// HeadObject/GetObject/CopyObject against SSE-C objects.
			algo, key, keyMD5, sseErr := BuildS3SSECustomerHeaders(creds.S3SSECustomerKey)
			if sseErr != nil {
				return nil, errors.Wrapf(sseErr, "invalid server_side_encryption_customer_key_base64 for disk %s", diskName)
			}
			s3cfg.SSECustomerAlgorithm = algo
			s3cfg.SSECustomerKey = key
			s3cfg.SSECustomerKeyMD5 = keyMD5
		}
		if creds.S3SSEKMSKeyId != "" {
			s3cfg.SSEKMSKeyId = creds.S3SSEKMSKeyId
		}
		if creds.S3SSEKMSEncryptionContext != "" {
			s3cfg.SSEKMSEncryptionContext = creds.S3SSEKMSEncryptionContext
		}
		// https://docs.aws.amazon.com/AmazonS3/latest/userguide/VirtualHosting.html
		// https://kb.altinity.com/altinity-kb-integrations/altinity-kb-google-s3-gcs/
		// https://aws.amazon.com/compliance/fips/
		if strings.HasSuffix(s3URL.Host, ".amazonaws.com") && (strings.Contains(s3URL.Host, ".s3.") || strings.Contains(s3URL.Host, ".s3-fisp.")) {
			hostParts := strings.Split(s3URL.Host, ".")
			//https://region.s3.amazonaws.com/bucket/
			if len(hostParts) == 4 && creds.S3Region == "" {
				pathParts := strings.Split(strings.Trim(s3URL.Path, "/"), "/")
				s3cfg.Bucket = pathParts[0]
				s3cfg.Region = hostParts[0]
				s3cfg.Path = path.Join(pathParts[1:]...)
			}
			//https://bucket-name.s3.amazonaws.com/
			if len(hostParts) == 4 && creds.S3Region != "" {
				s3cfg.Bucket = hostParts[0]
				s3cfg.Path = strings.Trim(s3URL.Path, "/")
			}
			//https://bucket-name.s3.region-code.amazonaws.com
			if len(hostParts) == 5 {
				s3cfg.Bucket = hostParts[0]
				s3cfg.Region = hostParts[2]
				s3cfg.Path = strings.Trim(s3URL.Path, "/")
			}
			s3cfg.ForcePathStyle = false
		} else if s3URL.Scheme == "s3" {
			// https://github.com/Altinity/clickhouse-backup/issues/1035
			s3cfg.Bucket = s3URL.Host
			s3cfg.Path = s3URL.Path
			s3cfg.ForcePathStyle = false
		} else if S3VirtualHostBucketRE.MatchString(s3URL.Host) {
			hostParts := strings.Split(s3URL.Host, ".")
			s3cfg.Bucket = hostParts[0]
			s3cfg.Endpoint = s3URL.Scheme + "://" + strings.Join(hostParts[1:], ".")
			s3cfg.Path = strings.Trim(s3URL.Path, "/")
			s3cfg.ForcePathStyle = false
		} else {
			s3cfg.Endpoint = s3URL.Scheme + "://" + s3URL.Host
			pathItems := strings.Split(strings.Trim(s3URL.Path, "/"), "/")
			s3cfg.Bucket = pathItems[0]
			s3cfg.Path = path.Join(pathItems[1:]...)
			s3cfg.ForcePathStyle = true
		}
		// need for CopyObject
		s3cfg.ObjectDiskPath = s3cfg.Path
		connection.S3 = &storage.S3{Config: &s3cfg}
		if err = connection.S3.Connect(ctx); err != nil {
			return nil, errors.Wrap(err, "makeObjectDiskConnection S3.Connect")
		}
	case "azblob":
		connection.Type = "azure_blob_storage"
		azureCfg := config.AzureBlobConfig{
			Timeout:           cfg.AzureBlob.Timeout,
			MaxBuffers:        cfg.AzureBlob.MaxBuffers,
			MaxPartsCount:     cfg.AzureBlob.MaxPartsCount,
			ChunkSize:         cfg.AzureBlob.ChunkSize,
			DeleteConcurrency: max(1, cfg.AzureBlob.DeleteConcurrency),
		}
		azureURL, err := url.Parse(creds.EndPoint)
		if err != nil {
			return nil, errors.Wrap(err, "makeObjectDiskConnection url.Parse azure")
		}
		azureCfg.EndpointSchema = "http"
		if azureURL.Scheme != "" {
			azureCfg.EndpointSchema = azureURL.Scheme
		}
		azureCfg.EndpointSuffix = azureURL.Host
		if creds.AzureAccountName != "" {
			azureCfg.AccountName = creds.AzureAccountName
			azureCfg.EndpointSuffix = strings.TrimPrefix(azureCfg.EndpointSuffix, azureCfg.AccountName+".blob.")
		}
		if azureURL.Path != "" {
			azureCfg.Path = azureURL.Path
			if azureCfg.AccountName != "" && strings.HasPrefix(azureCfg.Path, "/"+creds.AzureAccountName) {
				azureCfg.Path = strings.TrimPrefix(azureURL.Path, "/"+creds.AzureAccountName)
			}
			// object key prefix of <endpoint>, a leading slash makes a different blob name
			azureCfg.Path = strings.Trim(azureCfg.Path, "/")
			// need for CopyObject
			azureCfg.ObjectDiskPath = azureCfg.Path
		}
		if creds.AzureAccountKey != "" {
			azureCfg.AccountKey = creds.AzureAccountKey
		} else if creds.AzureSAS != "" {
			azureCfg.SharedAccessSignature = creds.AzureSAS
		} else {
			// <use_workload_identity> or a managed identity, https://github.com/Altinity/clickhouse-backup/issues/1604
			azureCfg.UseManagedIdentity = true
		}
		if creds.AzureContainerName != "" {
			azureCfg.Container = creds.AzureContainerName
		}
		azureCfg.Debug = cfg.AzureBlob.Debug
		connection.AzureBlob = &storage.AzureBlob{Config: &azureCfg}
		if err = connection.AzureBlob.Connect(ctx); err != nil {
			return nil, errors.Wrap(err, "makeObjectDiskConnection AzureBlob.Connect")
		}
	}
	return &connection, nil
}

func ConvertLocalPathToRemote(diskName, localPath string) (string, error) {
	connection, exists := DisksConnections.Load(diskName)
	if !exists {
		return "", errors.Errorf("%s is not present in object_disk.DisksConnections", diskName)
	}
	if !strings.HasPrefix(localPath, "/") && !strings.HasPrefix(localPath, connection.MetadataPath) {
		localPath = path.Join(connection.MetadataPath, localPath)
	}
	meta, err := ReadMetadataFromFile(localPath)
	if err != nil {
		return "", errors.Wrap(err, "ConvertLocalPathToRemote ReadMetadataFromFile")
	}
	return meta.StorageObjects[0].ObjectPath, nil
}

func GetFileReader(ctx context.Context, diskName, remotePath string) (io.ReadCloser, error) {
	connection, exists := DisksConnections.Load(diskName)
	if !exists {
		return nil, errors.Errorf("%s not exits in object_disk.DisksConnections", diskName)
	}
	var f io.ReadCloser
	var err error
	remoteStorage := connection.GetRemoteStorage()
	f, err = remoteStorage.GetFileReader(ctx, remotePath)
	if err != nil {
		return nil, errors.Wrap(err, "GetFileReader remoteStorage.GetFileReader")
	}
	return f, nil
}

func ReadFileContent(ctx context.Context, ch *clickhouse.ClickHouse, cfg *config.Config, diskName, localPath string) ([]byte, error) {
	if err := InitCredentialsAndConnections(ctx, ch, cfg, diskName); err != nil {
		return nil, errors.Wrap(err, "ReadFileContent InitCredentialsAndConnections")
	}
	remotePath, err := ConvertLocalPathToRemote(diskName, localPath)
	if err != nil {
		return nil, errors.Wrap(err, "ReadFileContent ConvertLocalPathToRemote")
	}

	f, err := GetFileReader(ctx, diskName, remotePath)
	if err != nil {
		return nil, errors.Wrap(err, "ReadFileContent GetFileReader")
	}
	return io.ReadAll(f)
}

func PutFile(ctx context.Context, diskName, remotePath string, content []byte) error {
	connection, exists := DisksConnections.Load(diskName)
	if !exists {
		return errors.Errorf("%s not exits in object_disk.DisksConnections", diskName)
	}
	f := bytes.NewReader(content)
	fCloser := io.NopCloser(f)
	remoteStorage := connection.GetRemoteStorage()
	return remoteStorage.PutFile(ctx, remotePath, fCloser, 0)
}

func WriteFileContent(ctx context.Context, ch *clickhouse.ClickHouse, cfg *config.Config, diskName, localPath string, content []byte) error {
	if err := InitCredentialsAndConnections(ctx, ch, cfg, diskName); err != nil {
		return errors.Wrap(err, "WriteFileContent InitCredentialsAndConnections")
	}

	remotePath, err := ConvertLocalPathToRemote(diskName, localPath)
	if err != nil {
		return errors.Wrap(err, "WriteFileContent ConvertLocalPathToRemote")
	}
	return PutFile(ctx, diskName, remotePath, content)
}

func DeleteFile(ctx context.Context, diskName, remotePath string) error {
	connection, exists := DisksConnections.Load(diskName)
	if !exists {
		return errors.Errorf("%s not exits in object_disk.DisksConnections", diskName)
	}
	remoteStorage := connection.GetRemoteStorage()
	return remoteStorage.DeleteFile(ctx, remotePath)
}

// DeleteFiles uses the native disk's own bucket and prefix, not the backup
// catalog's object_disk_path. Partial batch failures must reach the caller so
// it keeps the catalog needed to retry the remaining native objects.
func DeleteFiles(ctx context.Context, diskName string, remotePaths []string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(remotePaths) == 0 {
		return nil
	}
	connection, exists := DisksConnections.Load(diskName)
	if !exists {
		return errors.Errorf("%s not present in object_disk.DisksConnections", diskName)
	}
	remoteStorage := connection.GetRemoteStorage()
	// The gcs credential type also represents support_batch_delete=false on
	// an S3-compatible disk. Keep its explicitly selected single-delete path.
	credentials, knownCredentials := DisksCredentials.Load(diskName)
	if !knownCredentials || credentials.Type != "gcs" {
		if batchDeleter, ok := remoteStorage.(storage.BatchDeleter); ok {
			return batchDeleter.DeleteKeysBatch(ctx, remotePaths)
		}
	}
	for _, remotePath := range remotePaths {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := remoteStorage.DeleteFile(ctx, remotePath); err != nil && !storage.IsNotFoundErr(err) {
			return err
		}
	}
	return nil
}

/*
func DeleteFileWithContent(ctx context.Context, ch *clickhouse.ClickHouse, cfg *config.Config, diskName, localPath string) error {
	if err := InitCredentialsAndConnections(ctx, ch, cfg, diskName); err != nil {
		return err
	}

	remotePath, err := ConvertLocalPathToRemote(diskName, localPath)
	if err != nil {
		return err
	}
	return DeleteFile(ctx, diskName, remotePath)
}

func GetFileSize(ctx context.Context, ch *clickhouse.ClickHouse, cfg *config.Config, diskName, remotePath string) (int64, error) {
	if err := InitCredentialsAndConnections(ctx, ch, cfg, diskName); err != nil {
		return 0, err
	}
	connection, exists := DisksConnections[diskName]
	if !exists {
		return 0, fmt.Errorf("%s not exits in object_disk.DisksConnections", diskName)
	}
	remoteStorage := connection.GetRemoteStorage()
	fileInfo, err := remoteStorage.StatFile(ctx, remotePath)
	if err != nil {
		return 0, err
	}
	return fileInfo.Size(), nil
}
*/

func CopyObject(ctx context.Context, diskName string, srcSize int64, srcBucket, srcKey, dstPath string, srcSSEC storage.SSECustomer) (int64, error) {
	connection, ok := DisksConnections.Load(diskName)
	if !ok {
		return 0, errors.WithStack(fmt.Errorf("can't find %s in object_disk.DiskConnections", diskName))
	}
	remoteStorage := connection.GetRemoteStorage()
	return remoteStorage.CopyObject(ctx, srcSize, srcBucket, srcKey, path.Join(connection.GetRemoteObjectDiskPath(), dstPath), srcSSEC)
}

func CopyObjectStreaming(ctx context.Context, srcStorage storage.RemoteStorage, dstStorage storage.RemoteStorage, srcKey, dstKey string, limiter *bwlimit.Limiter) error {
	srcInfo, statErr := srcStorage.StatFileAbsolute(ctx, srcKey)
	if statErr != nil {
		return errors.Wrapf(statErr, "srcStorage.StatFileReaderAbsolute(%s) error", srcKey)
	}

	srcReader, srcErr := srcStorage.GetFileReaderAbsolute(ctx, srcKey)
	if srcErr != nil {
		return errors.Wrapf(srcErr, "srcStorage.GetFileReaderAbsolute(%s) error", srcKey)
	}
	var closeSrcOnce sync.Once
	closeSrc := func() {
		closeSrcOnce.Do(func() {
			if closeErr := srcReader.Close(); closeErr != nil {
				log.Error().Msgf("srcReader.Close(%s) error: %v", srcKey, closeErr)
			}
		})
	}
	// A stalled read (slow/half-open network, disk backpressure) is not
	// interruptible by context alone: PutFile blocks reading srcReader and never
	// re-checks ctx, so /backup/kill cancels the context but the copy keeps
	// running. Force-close the source reader on cancellation so the blocked read
	// returns and the copy unwinds.
	watchDone := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			closeSrc()
		case <-watchDone:
		}
	}()
	defer func() {
		close(watchDone)
		closeSrc()
	}()
	// streaming copy moves bytes through this process (unlike server-side CopyObject),
	// so honor the configured upload throttle, fix https://github.com/Altinity/clickhouse-backup/issues/1377
	body := bwlimit.ReadCloser(ctx, srcReader, limiter)
	if putErr := dstStorage.PutFileAbsolute(ctx, dstKey, body, srcInfo.Size()); putErr != nil {
		return errors.Wrapf(putErr, "dstStorage.PutFileAbsolute(%s) error", dstKey)
	}
	return nil
}
