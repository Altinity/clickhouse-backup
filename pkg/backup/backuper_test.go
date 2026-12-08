package backup

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/eapache/go-resiliency/retrier"

	"github.com/Altinity/clickhouse-backup/v2/pkg/clickhouse"
	"github.com/Altinity/clickhouse-backup/v2/pkg/config"
	"github.com/Altinity/clickhouse-backup/v2/pkg/storage"
)

func TestClassify(t *testing.T) {
	b := NewBackuper(&config.Config{})
	noSuchUpload := fmt.Errorf("S3 PutFileAbsolute Upload: %w", &smithyhttp.ResponseError{
		Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusNotFound}},
		Err:      &smithy.GenericAPIError{Code: "NoSuchUpload", Message: "The specified upload does not exist"},
	})
	testcases := []struct {
		err    error
		expect retrier.Action
	}{
		{nil, retrier.Succeed},
		{noSuchUpload, retrier.Retry},
		{errors.Join(context.Canceled, noSuchUpload), retrier.Fail},
		{context.Canceled, retrier.Fail},
		{context.DeadlineExceeded, retrier.Fail},
		{fmt.Errorf("object_disk.CopyObject: %w", context.Canceled), retrier.Fail},
		// https://github.com/Altinity/clickhouse-backup/issues/1456
		{fmt.Errorf("DownloadCompressedStream StatFile: %w", storage.NewErrNotFound("shadow/default/t/default_all_1_1_0.tar")), retrier.Fail},
		{&smithy.GenericAPIError{Code: "NoSuchKey", Message: "The specified key does not exist"}, retrier.Fail},
		{errors.New("transient network error"), retrier.Retry},
		{&smithy.GenericAPIError{Code: "SlowDown", Message: "Please reduce your request rate"}, retrier.Retry},
	}
	for _, tc := range testcases {
		if got := b.Classify(tc.err); got != tc.expect {
			t.Fatalf("Classify(%v) = %v, expected %v", tc.err, got, tc.expect)
		}
	}
}

func TestCopyObjectRetryClassify(t *testing.T) {
	c := copyObjectRetryClassifier{b: NewBackuper(&config.Config{})}
	_, ftpCopyErr := (&storage.FTP{}).CopyObject(context.Background(), 0, "bucket", "srcKey", "dstKey")
	_, sftpCopyErr := (&storage.SFTP{}).CopyObject(context.Background(), 0, "bucket", "srcKey", "dstKey")
	testcases := []struct {
		err    error
		expect retrier.Action
	}{
		{nil, retrier.Succeed},
		{context.Canceled, retrier.Fail},
		{fmt.Errorf("S3->CopyObject src -> dst return error: %w", &smithy.GenericAPIError{Code: "AccessDenied", Message: "Access Denied"}), retrier.Fail},
		{ftpCopyErr, retrier.Fail},
		{sftpCopyErr, retrier.Fail},
		{&smithy.GenericAPIError{Code: "SlowDown"}, retrier.Retry},
		{errors.New("failed to get rate limit token, retry quota exceeded, 0 available, 5 requested"), retrier.Retry},
		{errors.New("write tcp 1.2.3.4:1->5.6.7.8:443: use of closed network connection"), retrier.Retry},
	}
	for _, tc := range testcases {
		if got := c.Classify(tc.err); got != tc.expect {
			t.Fatalf("Classify(%v) = %v, expected %v", tc.err, got, tc.expect)
		}
	}
}

type testVersioner struct {
	err error
}

func newTestVersioner(err error) *testVersioner {
	return &testVersioner{err: err}
}

func (v *testVersioner) CanShardOperation(_ context.Context) error {
	return v.err
}

type testBackupSharder struct {
	data shardDetermination
	err  error
}

func (bs *testBackupSharder) determineShards(_ context.Context) (shardDetermination, error) {
	if bs.err != nil {
		return nil, bs.err
	}
	return bs.data, nil
}

func TestPopulateBackupShardField(t *testing.T) {
	errVersion := errors.New("versioner error")
	errVersioner := newTestVersioner(errVersion)
	goodVersioner := newTestVersioner(nil)
	oldVersioner := newTestVersioner(clickhouse.ErrShardOperationVers)

	// Create tables to reset field state
	tableData := func() []clickhouse.Table {
		return []clickhouse.Table{
			{
				Database: "a",
				Name:     "present",
			},
			{
				Database: "a",
				Name:     "absent",
			},
			{
				Database: "b",
				Name:     "present",
				Skip:     true,
			},
		}
	}

	errShard := errors.New("backup sharder error")
	errSharder := &testBackupSharder{err: errShard}
	staticSharder := &testBackupSharder{
		data: shardDetermination{
			"`a`.`present`": true,
			"`a`.`absent`":  false,
		},
	}
	emptySharder := &testBackupSharder{
		data: shardDetermination{},
	}

	testcases := []struct {
		name        string
		shardOpMode string
		v           versioner
		bs          backupSharder
		expect      []clickhouse.Table
		expectErr   error
	}{
		{
			name:        "Test versioner error",
			shardOpMode: "table",
			v:           errVersioner,
			bs:          staticSharder,
			expectErr:   errVersion,
		},
		{
			name:        "Test incompatible version",
			shardOpMode: "table",
			v:           oldVersioner,
			bs:          staticSharder,
			expectErr:   clickhouse.ErrShardOperationVers,
		},
		{
			name:        "Test incompatible version without sharding config",
			shardOpMode: "none",
			v:           oldVersioner,
			bs:          staticSharder,
			expect: []clickhouse.Table{
				{
					Database:   "a",
					Name:       "present",
					BackupType: clickhouse.ShardBackupFull,
				},
				{
					Database:   "a",
					Name:       "absent",
					BackupType: clickhouse.ShardBackupFull,
				},
				{
					Database:   "b",
					Name:       "present",
					Skip:       true,
					BackupType: clickhouse.ShardBackupNone,
				},
			},
		},
		{
			name:        "Test sharder error",
			shardOpMode: "table",
			v:           goodVersioner,
			bs:          errSharder,
			expectErr:   errShard,
		},
		{
			name:        "Test incomplete replica data",
			shardOpMode: "table",
			v:           goodVersioner,
			bs:          emptySharder,
			expectErr:   errUnknownBackupShard,
		},
		{
			name:        "Test normal sharding",
			shardOpMode: "table",
			v:           goodVersioner,
			bs:          staticSharder,
			expect: []clickhouse.Table{
				{
					Database:   "a",
					Name:       "present",
					BackupType: clickhouse.ShardBackupFull,
				},
				{
					Database:   "a",
					Name:       "absent",
					BackupType: clickhouse.ShardBackupSchema,
				},
				{
					Database:   "b",
					Name:       "present",
					Skip:       true,
					BackupType: clickhouse.ShardBackupNone,
				},
			},
		},
	}
	for _, tc := range testcases {
		t.Run(tc.name,
			func(t *testing.T) {
				cfg := &config.Config{
					General: config.GeneralConfig{
						ShardedOperationMode: tc.shardOpMode,
					},
				}
				b := NewBackuper(cfg,
					WithVersioner(tc.v),
					WithBackupSharder(tc.bs),
				)
				tables := tableData()
				err := b.populateBackupShardField(context.Background(), tables)
				if !errors.Is(err, tc.expectErr) {
					t.Fatalf("expected error %v, got %v", tc.expectErr, err)
				}
				if err != nil {
					return
				}
				if !reflect.DeepEqual(tables, tc.expect) {
					t.Fatalf("expected %+v, got %+v", tc.expect, tables)
				}
			},
		)
	}
}

func TestGetEmbeddedBackupLocationS3AuthorizationTokenFile(t *testing.T) {
	const tokenFileErr = "s3->authorization_token_file only covers clickhouse-backup's own S3 requests"
	newBackuper := func(tokenFile, embeddedBackupDisk string) *Backuper {
		cfg := config.DefaultConfig()
		cfg.General.RemoteStorage = "s3"
		cfg.S3.Bucket = "bucket"
		cfg.S3.Endpoint = "https://storage.example.com"
		cfg.S3.ObjectDiskPath = "embedded"
		cfg.S3.AuthorizationTokenFile = tokenFile
		cfg.ClickHouse.EmbeddedBackupDisk = embeddedBackupDisk
		return NewBackuper(cfg)
	}
	ctx := context.Background()

	t.Run("token file without credentials", func(t *testing.T) {
		t.Setenv("AWS_ACCESS_KEY_ID", "")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "")
		_, err := newBackuper("/var/run/secrets/s3/token", "").getEmbeddedBackupLocation(ctx, "backup")
		if err == nil || !strings.Contains(err.Error(), tokenFileErr) || strings.Contains(err.Error(), "s3->access_key") {
			t.Fatalf("expected %q error, got: %v", tokenFileErr, err)
		}
		// restore of a backup with the `embedded` tag runs restoreEmbedded regardless of use_embedded_backup_restore
		err = newBackuper("/var/run/secrets/s3/token", "").restoreEmbedded(ctx, "backup", false, false, 0, nil, nil)
		if err == nil || !strings.Contains(err.Error(), tokenFileErr) {
			t.Fatalf("expected %q error from restoreEmbedded, got: %v", tokenFileErr, err)
		}
	})
	t.Run("token file with AWS_ACCESS_KEY_ID", func(t *testing.T) {
		t.Setenv("AWS_ACCESS_KEY_ID", "env_key")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "env_secret")
		location, err := newBackuper("/var/run/secrets/s3/token", "").getEmbeddedBackupLocation(ctx, "backup")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if expected := "S3('https://storage.example.com/bucket/embedded/backup/','env_key','env_secret')"; location != expected {
			t.Fatalf("expected %s, got %s", expected, location)
		}
	})
	t.Run("token file with embedded_backup_disk", func(t *testing.T) {
		t.Setenv("AWS_ACCESS_KEY_ID", "")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "")
		location, err := newBackuper("/var/run/secrets/s3/token", "backups_s3").getEmbeddedBackupLocation(ctx, "backup")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if expected := "Disk('backups_s3','backup')"; location != expected {
			t.Fatalf("expected %s, got %s", expected, location)
		}
	})
	t.Run("without token file", func(t *testing.T) {
		t.Setenv("AWS_ACCESS_KEY_ID", "")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "")
		_, err := newBackuper("", "").getEmbeddedBackupLocation(ctx, "backup")
		if err == nil || !strings.Contains(err.Error(), "provide s3->access_key and s3->secret_key") || strings.Contains(err.Error(), tokenFileErr) {
			t.Fatalf("expected the access_key error, got: %v", err)
		}
	})
}
