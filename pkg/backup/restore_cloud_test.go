package backup

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Altinity/clickhouse-backup/v2/pkg/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testCloudManifestXML = `<?xml version="1.0"?>
<config>
	<version>1</version>
	<deduplicate_files>1</deduplicate_files>
	<timestamp>2026-08-25 00:00:00</timestamp>
	<uuid>8b6c9b4e-0000-0000-0000-000000000000</uuid>
	<data_file_name_generator>Checksum</data_file_name_generator>
	<data_file_name_prefix_length>3</data_file_name_prefix_length>
	<contents>
		<file>
			<name>metadata/default.sql</name>
			<size>77</size>
			<checksum>abcdef0123456789abcdef0123456789</checksum>
		</file>
		<file>
			<name>metadata/default/hits.sql</name>
			<size>256</size>
			<checksum>0123456789abcdef0123456789abcdef</checksum>
		</file>
		<file>
			<name>data/default/hits/all_0_0_0/data.packed</name>
			<size>1048576</size>
			<checksum>fedcba9876543210fedcba9876543210</checksum>
			<use_base>true</use_base>
		</file>
		<file>
			<name>metadata/db%2Dwith%2Ddash.sql</name>
			<size>42</size>
			<data_file>metadata/other.sql</data_file>
		</file>
		<file>
			<name>metadata/default/empty.sql</name>
			<size>0</size>
		</file>
	</contents>
</config>`

func TestParseCloudManifest(t *testing.T) {
	m, err := parseCloudManifest(strings.NewReader(testCloudManifestXML))
	require.NoError(t, err)
	assert.Equal(t, "Checksum", m.DataFileNameGenerator)
	assert.Equal(t, 3, m.DataFileNamePrefixLength)
	require.Len(t, m.Files, 5)
	assert.Equal(t, "metadata/default.sql", m.Files[0].Name)
	assert.Equal(t, int64(77), m.Files[0].Size)
	assert.True(t, m.Files[2].UseBase)
	assert.False(t, m.Files[1].UseBase)

	// checksum generator splits the checksum by prefix_length
	assert.Equal(t, "abc/def0123456789abcdef0123456789", m.blobKey(&m.Files[0]))
	// data_file has priority over checksum
	assert.Equal(t, "metadata/other.sql", m.blobKey(&m.Files[3]))
}

func TestParseCloudManifestFirstFileNameDefaults(t *testing.T) {
	ossManifest := `<config><version>1</version><contents>
		<file><name>metadata/default/hits.sql</name><size>10</size><checksum>0123456789abcdef0123456789abcdef</checksum></file>
	</contents></config>`
	m, err := parseCloudManifest(strings.NewReader(ossManifest))
	require.NoError(t, err)
	assert.Equal(t, "FirstFileName", m.DataFileNameGenerator)
	assert.Equal(t, 3, m.DataFileNamePrefixLength)
	// FirstFileName generator resolves the blob by logical name
	assert.Equal(t, "metadata/default/hits.sql", m.blobKey(&m.Files[0]))
}

func TestCloudLogicalNames(t *testing.T) {
	db, table := cloudLogicalNames("metadata/default.sql")
	assert.Equal(t, "default", db)
	assert.Equal(t, "", table)

	db, table = cloudLogicalNames("metadata/default/hits.sql")
	assert.Equal(t, "default", db)
	assert.Equal(t, "hits", table)

	db, table = cloudLogicalNames("metadata/db%2Dwith%2Ddash/table%20name.sql")
	assert.Equal(t, "db-with-dash", db)
	assert.Equal(t, "table name", table)
}

func TestRewriteCloudSchemaTables(t *testing.T) {
	zkPath, replica := "'/clickhouse/tables/{uuid}/{shard}'", "'{replica}'"

	// SharedMergeTree without engine args gets Replicated + default args
	out := rewriteCloudSchema(
		"CREATE TABLE default.hits UUID 'aaaa' (`v` UInt64) ENGINE = SharedMergeTree ORDER BY v SETTINGS index_granularity = 8192",
		"table", zkPath, replica)
	assert.Contains(t, out, "ENGINE = ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}') ORDER BY v")
	assert.Contains(t, out, "CREATE TABLE IF NOT EXISTS default.hits")

	// SharedReplacingMergeTree with args keeps its args, longer engine names are not eaten by SharedMergeTree
	out = rewriteCloudSchema(
		"CREATE TABLE d.t (`v` UInt64) ENGINE = SharedReplacingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}') ORDER BY v",
		"table", zkPath, replica)
	assert.Contains(t, out, "ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}') ORDER BY v")
	assert.NotContains(t, out, "Shared")

	for _, engine := range []string{"VersionedCollapsing", "Replacing", "Aggregating", "Summing", "Collapsing", "Graphite", "Coalescing"} {
		out = rewriteCloudSchema("CREATE TABLE d.t (`v` UInt64) ENGINE = Shared"+engine+"MergeTree ORDER BY v", "table", zkPath, replica)
		assert.Contains(t, out, "ENGINE = Replicated"+engine+"MergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')")
	}

	// plain MergeTree and already-Replicated DDL stay unchanged (except IF NOT EXISTS)
	out = rewriteCloudSchema("CREATE TABLE d.t (`v` UInt64) ENGINE = MergeTree ORDER BY v", "table", zkPath, replica)
	assert.Contains(t, out, "ENGINE = MergeTree ORDER BY v")
	out = rewriteCloudSchema("CREATE TABLE d.t (`v` UInt64) ENGINE = ReplicatedMergeTree('/zk/path', 'r1') ORDER BY v", "table", zkPath, replica)
	assert.Contains(t, out, "ENGINE = ReplicatedMergeTree('/zk/path', 'r1') ORDER BY v")

	// IF NOT EXISTS not duplicated
	out = rewriteCloudSchema("CREATE TABLE IF NOT EXISTS d.t (`v` UInt64) ENGINE = MergeTree ORDER BY v", "table", zkPath, replica)
	assert.Equal(t, 1, strings.Count(out, "IF NOT EXISTS"))

	// materialized view gets IF NOT EXISTS too
	out = rewriteCloudSchema("CREATE MATERIALIZED VIEW d.mv TO d.t (`v` UInt64) AS SELECT v FROM d.src", "table", zkPath, replica)
	assert.True(t, strings.HasPrefix(out, "CREATE MATERIALIZED VIEW IF NOT EXISTS"), out)
}

func TestRewriteCloudSchemaDatabases(t *testing.T) {
	out := rewriteCloudSchema("CREATE DATABASE default ENGINE = Shared", "database", "", "")
	assert.Equal(t, "CREATE DATABASE IF NOT EXISTS default ENGINE = Atomic", out)

	// Shared prefix of a longer engine name must not be rewritten
	out = rewriteCloudSchema("CREATE DATABASE d ENGINE = SharedCatalog", "database", "", "")
	assert.Contains(t, out, "ENGINE = SharedCatalog")

	out = rewriteCloudSchema("CREATE DATABASE d ENGINE = Atomic", "database", "", "")
	assert.Contains(t, out, "ENGINE = Atomic")
}

func TestCloudDropKind(t *testing.T) {
	assert.Equal(t, "DICTIONARY", cloudDropKind("CREATE DICTIONARY IF NOT EXISTS db.d (id UInt64) PRIMARY KEY id SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0)"))
	assert.Equal(t, "TABLE", cloudDropKind("CREATE TABLE IF NOT EXISTS db.t (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id"))
	assert.Equal(t, "TABLE", cloudDropKind("CREATE MATERIALIZED VIEW IF NOT EXISTS db.mv TO db.t AS SELECT * FROM db.src"))
	assert.Equal(t, "TABLE", cloudDropKind("CREATE VIEW IF NOT EXISTS db.v AS SELECT 1"))
}

func TestCloudApplyOrder(t *testing.T) {
	assert.Equal(t, 0, cloudApplyOrder("CREATE DATABASE d"))
	assert.Equal(t, 1, cloudApplyOrder("CREATE DICTIONARY d.dict (v UInt64)"))
	assert.Equal(t, 2, cloudApplyOrder("CREATE TABLE d.t (v UInt64) ENGINE = MergeTree"))
	assert.Equal(t, 3, cloudApplyOrder("CREATE VIEW d.v AS SELECT 1"))
	assert.Equal(t, 4, cloudApplyOrder("CREATE MATERIALIZED VIEW d.mv AS SELECT 1"))
	assert.Equal(t, 5, cloudApplyOrder("ATTACH TABLE d.t"))
}

func TestMatchCloudTablePattern(t *testing.T) {
	assert.True(t, matchCloudTablePattern("", "default", "hits"))
	assert.True(t, matchCloudTablePattern("default.*", "default", "hits"))
	assert.True(t, matchCloudTablePattern("default.h?ts", "default", "hits"))
	assert.True(t, matchCloudTablePattern("other.*, default.hits", "default", "hits"))
	assert.False(t, matchCloudTablePattern("other.*", "default", "hits"))
}

func TestRestoreCloudRedact(t *testing.T) {
	out := restoreCloudRedact("RESTORE TABLE t FROM S3('url', 'AKIAKEY', 'AKIAKEYLONGSECRET')", "AKIAKEY", "AKIAKEYLONGSECRET")
	assert.Equal(t, "RESTORE TABLE t FROM S3('url', '***', '***')", out)
}

func TestCloudRestorePartitionsSQL(t *testing.T) {
	b := &Backuper{}
	ctx := context.Background()
	tableSQL := "CREATE TABLE default.hits (id UInt64, d Date) ENGINE = ReplicatedMergeTree PARTITION BY toYYYYMM(d) ORDER BY id"

	// no --partitions - no clause, table kept
	sql, matched, err := b.cloudRestorePartitionsSQL(ctx, "default", "hits", tableSQL, nil)
	require.NoError(t, err)
	assert.True(t, matched)
	assert.Equal(t, "", sql)

	// plain partition ids
	sql, matched, err = b.cloudRestorePartitionsSQL(ctx, "default", "hits", tableSQL, []string{"202408,202409"})
	require.NoError(t, err)
	assert.True(t, matched)
	assert.Equal(t, " PARTITIONS ID '202408',ID '202409'", sql)

	// per-table pattern matches
	sql, matched, err = b.cloudRestorePartitionsSQL(ctx, "default", "hits", tableSQL, []string{"default.h?ts:202408"})
	require.NoError(t, err)
	assert.True(t, matched)
	assert.Equal(t, " PARTITIONS ID '202408'", sql)

	// per-table pattern does not match - table skipped
	_, matched, err = b.cloudRestorePartitionsSQL(ctx, "default", "hits", tableSQL, []string{"other.*:202408"})
	require.NoError(t, err)
	assert.False(t, matched)

	// `*` restores everything without a clause
	sql, matched, err = b.cloudRestorePartitionsSQL(ctx, "default", "hits", tableSQL, []string{"default.hits:*"})
	require.NoError(t, err)
	assert.True(t, matched)
	assert.Equal(t, "", sql)

	// views never get a PARTITIONS clause but are still filtered by per-table patterns
	viewSQL := "CREATE MATERIALIZED VIEW default.mv TO default.hits AS SELECT * FROM default.src"
	sql, matched, err = b.cloudRestorePartitionsSQL(ctx, "default", "mv", viewSQL, []string{"202408"})
	require.NoError(t, err)
	assert.True(t, matched)
	assert.Equal(t, "", sql)
	_, matched, err = b.cloudRestorePartitionsSQL(ctx, "default", "mv", viewSQL, []string{"default.hits:202408"})
	require.NoError(t, err)
	assert.False(t, matched)
}

func TestInjectCloudOnCluster(t *testing.T) {
	onCluster := " ON CLUSTER 'prod'"
	assert.Equal(t,
		"CREATE TABLE IF NOT EXISTS default.hits UUID 'aaaa-bb' ON CLUSTER 'prod' (`id` UInt64) ENGINE = ReplicatedMergeTree",
		injectCloudOnCluster("CREATE TABLE IF NOT EXISTS default.hits UUID 'aaaa-bb' (`id` UInt64) ENGINE = ReplicatedMergeTree", onCluster))
	assert.Equal(t,
		"CREATE DATABASE IF NOT EXISTS `my db` ON CLUSTER 'prod' ENGINE = Atomic",
		injectCloudOnCluster("CREATE DATABASE IF NOT EXISTS `my db` ENGINE = Atomic", onCluster))
	assert.Equal(t,
		"CREATE MATERIALIZED VIEW default.mv UUID 'aaaa-bb' ON CLUSTER 'prod' TO default.hits AS SELECT 1",
		injectCloudOnCluster("CREATE MATERIALIZED VIEW default.mv UUID 'aaaa-bb' TO default.hits AS SELECT 1", onCluster))
	assert.Equal(t,
		"CREATE DICTIONARY `db`.`dict` ON CLUSTER 'prod' (v UInt64) PRIMARY KEY v",
		injectCloudOnCluster("CREATE DICTIONARY `db`.`dict` (v UInt64) PRIMARY KEY v", onCluster))
	// no clause requested - unchanged
	sql := "CREATE TABLE default.hits (id UInt64) ENGINE = MergeTree"
	assert.Equal(t, sql, injectCloudOnCluster(sql, ""))
}

func TestCloudShardPrefix(t *testing.T) {
	m := cloudShardPrefixRE.FindStringSubmatch("shards/2/replicas/3/metadata/default/hits.sql")
	require.NotNil(t, m)
	assert.Equal(t, "2", m[1])
	assert.Equal(t, "metadata/default/hits.sql", strings.TrimPrefix("shards/2/replicas/3/metadata/default/hits.sql", m[0]))
	assert.Nil(t, cloudShardPrefixRE.FindStringSubmatch("metadata/default/hits.sql"))
	assert.Nil(t, cloudShardPrefixRE.FindStringSubmatch("data/default/hits/all_1_1_0/data.packed"))
}

func TestCloudLogicalNamesShardPrefix(t *testing.T) {
	db, table := cloudLogicalNames("shards/2/replicas/3/metadata/default/hits.sql")
	assert.Equal(t, "default", db)
	assert.Equal(t, "hits", table)
	db, table = cloudLogicalNames("shards/1/replicas/1/metadata/default.sql")
	assert.Equal(t, "default", db)
	assert.Equal(t, "", table)
}

func TestCloudUnsupportedRestoreRemoteOptions(t *testing.T) {
	assert.Empty(t, cloudUnsupportedRestoreRemoteOptions(nil, nil, nil, false, false, false, false, false, false, false, false, false, false, false, false, false, false))
	assert.Equal(t,
		[]string{"--restore-table-mapping", "--schema", "--streaming"},
		cloudUnsupportedRestoreRemoteOptions(nil, []string{"t1:t2"}, nil, true, false, false, false, false, false, false, false, false, false, false, false, false, true),
	)
}

func TestConnectCloudSourceS3AuthorizationTokenFile(t *testing.T) {
	const tokenFileErr = "s3->authorization_token_file only covers clickhouse-backup's own S3 requests"
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()
	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("token"), 0600))
	newBackuper := func(tokenFile string) *Backuper {
		cfg := config.DefaultConfig()
		cfg.General.RemoteStorage = "s3"
		cfg.S3.Bucket = "bucket"
		cfg.S3.Endpoint = server.URL
		cfg.S3.ForcePathStyle = true
		cfg.S3.DisableCertVerification = true
		cfg.S3.AuthorizationTokenFile = tokenFile
		return NewBackuper(cfg)
	}
	opts := &RestoreCloudOptions{Prefix: "backup"}

	t.Run("token file without credentials", func(t *testing.T) {
		t.Setenv("AWS_ACCESS_KEY_ID", "")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "")
		_, err := newBackuper(tokenFile).connectCloudSourceS3(context.Background(), opts, "backup")
		require.ErrorContains(t, err, tokenFileErr)
		require.NotContains(t, err.Error(), "s3->access_key")
	})
	t.Run("token file with AWS_ACCESS_KEY_ID", func(t *testing.T) {
		t.Setenv("AWS_ACCESS_KEY_ID", "env_key")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "env_secret")
		source, err := newBackuper(tokenFile).connectCloudSourceS3(context.Background(), opts, "backup")
		require.NoError(t, err)
		defer source.close(context.Background())
		require.Equal(t, fmt.Sprintf("S3('%s/bucket/backup', 'env_key', 'env_secret')", server.URL), source.restoreLocation("backup"))
	})
	t.Run("without token file", func(t *testing.T) {
		t.Setenv("AWS_ACCESS_KEY_ID", "")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "")
		_, err := newBackuper("").connectCloudSourceS3(context.Background(), opts, "backup")
		require.ErrorContains(t, err, "provide s3->access_key and s3->secret_key")
		require.NotContains(t, err.Error(), tokenFileErr)
	})
	t.Run("azblob source", func(t *testing.T) {
		_, err := newBackuper(tokenFile).connectCloudSourceAzblob(context.Background(), &RestoreCloudOptions{Prefix: "backup", Container: "container"}, "backup")
		require.Error(t, err)
		require.NotContains(t, err.Error(), "authorization_token_file")
	})
}

type memCloudReader map[string]string

var errMemCloudNotFound = errors.New("not found")

func (m memCloudReader) GetFileReaderAbsolute(_ context.Context, key string) (io.ReadCloser, error) {
	content, exists := m[key]
	if !exists {
		return nil, errMemCloudNotFound
	}
	return io.NopCloser(strings.NewReader(content)), nil
}

func testCloudHeaderXML(uuid, baseURL, baseUUID string) string {
	base := ""
	if baseURL != "" {
		base = "<base_backup>S3(&apos;" + baseURL + "&apos;, &apos;BASEKEY&apos;, &apos;BASESECRET&apos;)</base_backup><base_backup_uuid>" + baseUUID + "</base_backup_uuid>"
	}
	return "<config><version>1</version><uuid>" + uuid + "</uuid>" + base + "<contents></contents></config>"
}

func TestResolveCloudBaseChain(t *testing.T) {
	b := &Backuper{}
	ctx := context.Background()
	newSource := func(files memCloudReader) *cloudSource {
		return &cloudSource{
			reader:            files,
			isNotFound:        func(err error) bool { return errors.Is(err, errMemCloudNotFound) },
			label:             "s3://bucket",
			bucketOrContainer: "bucket",
		}
	}
	files := memCloudReader{
		"backups/incr2/.backup": testCloudHeaderXML("u3", "https://s3.us-east-1.amazonaws.com/bucket/backups/incr1", "u2"),
		"backups/incr1/.backup": testCloudHeaderXML("u2", "https://bucket.s3.us-east-1.amazonaws.com/backups/full", "u1"),
		"backups/full/.backup":  testCloudHeaderXML("u1", "", ""),
		"copy/incr1/.backup":    testCloudHeaderXML("u2", "https://s3.us-east-1.amazonaws.com/bucket/backups/full", "u1"),
	}
	parse := func(key string) *cloudBackupManifest {
		m, err := parseCloudManifest(strings.NewReader(files[key]))
		require.NoError(t, err)
		return m
	}

	source := newSource(files)
	chain, err := b.resolveCloudBaseChain(ctx, source, parse("backups/incr2/.backup"), "")
	require.NoError(t, err)
	assert.Equal(t, []string{"backups/incr1", "backups/full"}, chain)
	// credentials of <base_backup> are redacted from errors and logs
	assert.Contains(t, source.secrets, "BASESECRET")

	// --base-prefix overrides the first base only
	chain, err = b.resolveCloudBaseChain(ctx, newSource(files), parse("backups/incr2/.backup"), "copy/incr1")
	require.NoError(t, err)
	assert.Equal(t, []string{"copy/incr1", "backups/full"}, chain)

	// full backup, legacy --base-prefix without <base_backup>
	chain, err = b.resolveCloudBaseChain(ctx, newSource(files), parse("backups/full/.backup"), "")
	require.NoError(t, err)
	assert.Empty(t, chain)
	chain, err = b.resolveCloudBaseChain(ctx, newSource(files), parse("backups/full/.backup"), "legacy/base")
	require.NoError(t, err)
	assert.Equal(t, []string{"legacy/base"}, chain)

	// uuid mismatch
	mismatch := parse("backups/incr2/.backup")
	mismatch.BaseBackupUUID = "other"
	_, err = b.resolveCloudBaseChain(ctx, newSource(files), mismatch, "")
	assert.ErrorContains(t, err, "expected other")

	// base in another bucket
	other, err := parseCloudManifest(strings.NewReader(testCloudHeaderXML("u9", "https://s3.us-east-1.amazonaws.com/other/full", "u1")))
	require.NoError(t, err)
	_, err = b.resolveCloudBaseChain(ctx, newSource(files), other, "")
	assert.ErrorContains(t, err, "pass --base-prefix")
	assert.NotContains(t, err.Error(), "BASESECRET")

	// missing base
	missing, err := parseCloudManifest(strings.NewReader(testCloudHeaderXML("u9", "https://s3.us-east-1.amazonaws.com/bucket/missing", "u1")))
	require.NoError(t, err)
	_, err = b.resolveCloudBaseChain(ctx, newSource(files), missing, "")
	assert.ErrorContains(t, err, "can't read base backup s3://bucket/missing/.backup")
}

func TestFetchCloudBlobBaseChain(t *testing.T) {
	b := &Backuper{}
	manifest := &cloudBackupManifest{DataFileNameGenerator: "FirstFileName"}
	source := &cloudSource{
		reader: memCloudReader{
			"incr/metadata/default/new.sql":   "CREATE TABLE default.new",
			"full/metadata/default/old.sql":   "CREATE TABLE default.old",
			"incr/metadata/default/stale.sql": "stale",
			"base/metadata/default/stale.sql": "CREATE TABLE default.stale",
		},
		isNotFound: func(err error) bool { return errors.Is(err, errMemCloudNotFound) },
	}
	ddl, err := b.fetchCloudBlob(context.Background(), source, manifest, &cloudManifestFile{Name: "metadata/default/new.sql"}, "incr", []string{"base", "full"})
	require.NoError(t, err)
	assert.Equal(t, "CREATE TABLE default.new", ddl)
	// use_base looks into the chain first, the deepest base last
	ddl, err = b.fetchCloudBlob(context.Background(), source, manifest, &cloudManifestFile{Name: "metadata/default/old.sql", UseBase: true}, "incr", []string{"base", "full"})
	require.NoError(t, err)
	assert.Equal(t, "CREATE TABLE default.old", ddl)
	ddl, err = b.fetchCloudBlob(context.Background(), source, manifest, &cloudManifestFile{Name: "metadata/default/stale.sql", UseBase: true}, "incr", []string{"base", "full"})
	require.NoError(t, err)
	assert.Equal(t, "CREATE TABLE default.stale", ddl)
}
