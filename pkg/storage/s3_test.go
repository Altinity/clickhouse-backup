package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Altinity/clickhouse-backup/v2/pkg/config"
	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	tmtypes "github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeS3MultipartAPI struct {
	uploaded   bytes.Buffer
	completed  bool
	aborted    bool
	createSSEC string
	partSSEC   []string
	completeSC string
	completeRP string
}

func (f *fakeS3MultipartAPI) CreateMultipartUpload(_ context.Context, params *s3.CreateMultipartUploadInput, _ ...func(*s3.Options)) (*s3.CreateMultipartUploadOutput, error) {
	f.createSSEC = aws.ToString(params.SSECustomerAlgorithm) + "/" + aws.ToString(params.SSECustomerKey) + "/" + aws.ToString(params.SSECustomerKeyMD5)
	return &s3.CreateMultipartUploadOutput{UploadId: aws.String("test-upload-id")}, nil
}

func (f *fakeS3MultipartAPI) UploadPart(_ context.Context, params *s3.UploadPartInput, _ ...func(*s3.Options)) (*s3.UploadPartOutput, error) {
	f.partSSEC = append(f.partSSEC, aws.ToString(params.SSECustomerAlgorithm)+"/"+aws.ToString(params.SSECustomerKey)+"/"+aws.ToString(params.SSECustomerKeyMD5))
	if _, err := f.uploaded.ReadFrom(params.Body); err != nil {
		return nil, err
	}
	return &s3.UploadPartOutput{
		ETag:          aws.String(fmt.Sprintf("etag-%d", *params.PartNumber)),
		ChecksumCRC32: params.ChecksumCRC32,
	}, nil
}

func (f *fakeS3MultipartAPI) CompleteMultipartUpload(_ context.Context, params *s3.CompleteMultipartUploadInput, _ ...func(*s3.Options)) (*s3.CompleteMultipartUploadOutput, error) {
	f.completed = true
	f.completeSC = aws.ToString(params.SSECustomerAlgorithm) + "/" + aws.ToString(params.SSECustomerKey) + "/" + aws.ToString(params.SSECustomerKeyMD5)
	f.completeRP = string(params.RequestPayer)
	return &s3.CompleteMultipartUploadOutput{}, nil
}

func (f *fakeS3MultipartAPI) AbortMultipartUpload(_ context.Context, _ *s3.AbortMultipartUploadInput, _ ...func(*s3.Options)) (*s3.AbortMultipartUploadOutput, error) {
	f.aborted = true
	return &s3.AbortMultipartUploadOutput{}, nil
}

// TestPutFileMultipartCRC32ReadsUntilEOF - https://github.com/Altinity/clickhouse-backup/issues/1471
// UploadCompressedStream declares localSize as the sum of raw on-disk file sizes, but the actual
// tar stream is larger (512-byte header per file, 512-byte content padding, 1024-byte trailer).
// The upload must consume the stream until EOF instead of stopping at the declared size,
// otherwise the archive tail is silently truncated.
func TestPutFileMultipartCRC32ReadsUntilEOF(t *testing.T) {
	const partSize = 8 * 1024
	const declaredSize = 3*partSize + 100 // sum of raw file sizes, what UploadCompressedStream computes
	const trueSize = declaredSize + 2560  // + tar headers/padding/trailer

	data := make([]byte, trueSize)
	for i := range data {
		data[i] = byte(i % 251)
	}

	fake := &fakeS3MultipartAPI{}
	s := &S3{Config: &config.S3Config{Bucket: "bucket"}}
	params := &s3.PutObjectInput{Bucket: aws.String("bucket"), Key: aws.String("backup/shadow/default/table/default_all_1_1_0.tar")}
	if err := s.putFileMultipartCRC32(context.Background(), fake, params, bytes.NewReader(data), declaredSize, partSize); err != nil {
		t.Fatalf("putFileMultipartCRC32 error: %v", err)
	}
	if !fake.completed {
		t.Fatal("CompleteMultipartUpload was not called")
	}
	if fake.aborted {
		t.Fatal("AbortMultipartUpload was called unexpectedly")
	}
	if !bytes.Equal(fake.uploaded.Bytes(), data) {
		t.Fatalf("uploaded %d bytes, want %d - the tail of the stream was truncated", fake.uploaded.Len(), trueSize)
	}
}

// TestPutFileMultipartCRC32SSECustomerKey - with s3.check_sum_algorithm: CRC32 and SSE-C, the upload is initiated
// with the customer key, so S3 rejects every UploadPart without it ("The multipart upload initiate requested
// encryption. Subsequent part requests must include the appropriate encryption parameters.")
func TestPutFileMultipartCRC32SSECustomerKey(t *testing.T) {
	const partSize = 8 * 1024
	data := make([]byte, 3*partSize+10)
	fake := &fakeS3MultipartAPI{}
	s := &S3{Config: &config.S3Config{Bucket: "bucket", SSECustomerAlgorithm: "AES256", SSECustomerKey: "key", SSECustomerKeyMD5: "md5"}}
	common := s.commonObjectParams()
	params := &s3.PutObjectInput{
		Bucket:               aws.String("bucket"),
		Key:                  aws.String("backup/shadow/db/table/default/all_1_1_0/data.bin"),
		SSECustomerAlgorithm: common.SSECustomerAlgorithm,
		SSECustomerKey:       common.SSECustomerKey,
		SSECustomerKeyMD5:    common.SSECustomerKeyMD5,
	}
	require.NoError(t, s.putFileMultipartCRC32(context.Background(), fake, params, bytes.NewReader(data), int64(len(data)), partSize))
	assert.Equal(t, "AES256/key/md5", fake.createSSEC)
	require.Len(t, fake.partSSEC, 4)
	for i, got := range fake.partSSEC {
		assert.Equal(t, "AES256/key/md5", got, "part %d", i+1)
	}
	assert.Equal(t, "AES256/key/md5", fake.completeSC)
}

// TestPutFileMultipartCRC32RequestPayer - requester pays buckets reject every request without x-amz-request-payer,
// CompleteMultipartUpload included
func TestPutFileMultipartCRC32RequestPayer(t *testing.T) {
	const partSize = 8 * 1024
	data := make([]byte, 2*partSize+10)
	fake := &fakeS3MultipartAPI{}
	s := &S3{Config: &config.S3Config{Bucket: "bucket", RequestPayer: "requester"}}
	params := &s3.PutObjectInput{
		Bucket: aws.String("bucket"),
		Key:    aws.String("backup/shadow/db/table/default/all_1_1_0/data.bin"),
	}
	require.NoError(t, s.putFileMultipartCRC32(context.Background(), fake, params, bytes.NewReader(data), int64(len(data)), partSize))
	assert.Equal(t, "requester", fake.completeRP)
}

// TestS3CopySource - `x-amz-copy-source` must be URL-encoded, keys with literal `%`/`#`/non-ASCII
// (TablePathEncode names in shadow paths) were decoded server side into a different key, so
// CopyObject failed with NoSuchKey while StatFile on the same key succeeded
func TestS3CopySource(t *testing.T) {
	tests := []struct {
		srcBucket string
		srcKey    string
		want      string
	}{
		{"bucket", "backup/shadow/db/table/default_part.tar", "bucket/backup/shadow/db/table/default_part.tar"},
		{"bucket", "backup/shadow/_test%23%24%2E%D0%94%D0%91/t/default_0_0_0_0.tar", "bucket/backup/shadow/_test%2523%2524%252E%25D0%2594%25D0%2591/t/default_0_0_0_0.tar"},
		{"bucket", "backup/shadow/db#1/part name.tar", "bucket/backup/shadow/db%231/part%20name.tar"},
	}
	for _, tt := range tests {
		if got := s3CopySource(tt.srcBucket, tt.srcKey); got != tt.want {
			t.Fatalf("s3CopySource(%q, %q) = %q, want %q", tt.srcBucket, tt.srcKey, got, tt.want)
		}
	}
}

func TestIsDeleteObjectsMissingContentMD5Error(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "smithy api error invalid request content md5",
			err: &smithy.GenericAPIError{
				Code:    "InvalidRequest",
				Message: "Missing required header for this request: Content-MD5",
			},
			want: true,
		},
		{
			name: "wrapped smithy api error invalid request content md5",
			err: fmt.Errorf("wrapped: %w", &smithy.GenericAPIError{
				Code:    "InvalidRequest",
				Message: "Missing required header for this request: Content-MD5",
			}),
			want: true,
		},
		{
			name: "generic wrapped string content md5",
			err:  errors.New("DeleteObjects API call failed: Missing required header for this request: Content-MD5"),
			want: true,
		},
		{
			name: "different invalid request",
			err: &smithy.GenericAPIError{
				Code:    "InvalidRequest",
				Message: "Request body malformed",
			},
			want: false,
		},
		{
			name: "different code",
			err: &smithy.GenericAPIError{
				Code:    "AccessDenied",
				Message: "Missing required header for this request: Content-MD5",
			},
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := isDeleteObjectsMissingContentMD5Error(tt.err)
			if got != tt.want {
				t.Fatalf("isDeleteObjectsMissingContentMD5Error() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestCommonObjectParams_PreservesAllSSEFields(t *testing.T) {
	s := &S3{Config: &config.S3Config{
		ACL:                     "bucket-owner-full-control",
		SSE:                     "aws:kms",
		SSEKMSKeyId:             "alias/my-key",
		SSECustomerAlgorithm:    "AES256",
		SSECustomerKey:          "raw-key-material",
		SSECustomerKeyMD5:       "key-md5",
		SSEKMSEncryptionContext: "ctx-base64",
		ObjectLabels:            map[string]string{"env": "prod"},
	}}
	p := s.commonObjectParams()

	if p.ACL != "bucket-owner-full-control" {
		t.Errorf("ACL: %q", p.ACL)
	}
	if p.ServerSideEncryption != "aws:kms" {
		t.Errorf("SSE: %q", p.ServerSideEncryption)
	}
	if p.SSEKMSKeyId == nil || *p.SSEKMSKeyId != "alias/my-key" {
		t.Errorf("SSEKMSKeyId: %v", p.SSEKMSKeyId)
	}
	if p.SSECustomerAlgorithm == nil || *p.SSECustomerAlgorithm != "AES256" {
		t.Errorf("SSECustomerAlgorithm: %v", p.SSECustomerAlgorithm)
	}
	if p.SSECustomerKey == nil || *p.SSECustomerKey != "raw-key-material" {
		t.Errorf("SSECustomerKey: %v", p.SSECustomerKey)
	}
	if p.SSECustomerKeyMD5 == nil || *p.SSECustomerKeyMD5 != "key-md5" {
		t.Errorf("SSECustomerKeyMD5: %v", p.SSECustomerKeyMD5)
	}
	if p.SSEKMSEncryptionContext == nil || *p.SSEKMSEncryptionContext != "ctx-base64" {
		t.Errorf("SSEKMSEncryptionContext: %v", p.SSEKMSEncryptionContext)
	}
	if p.Tagging == nil || *p.Tagging != "env=prod" {
		t.Errorf("Tagging: %v", p.Tagging)
	}
}

func TestCommonObjectParams_NilSafe(t *testing.T) {
	s := &S3{Config: &config.S3Config{}} // no fields set
	p := s.commonObjectParams()
	if p.SSEKMSKeyId != nil || p.SSECustomerKey != nil || p.Tagging != nil {
		t.Error("expected all fields to remain unset when config has no values")
	}
}

func TestBuildHTTPTransport(t *testing.T) {
	// defaults must stay on top of the AWS SDK transport, not http.DefaultTransport (MaxIdleConnsPerHost=2),
	// see https://github.com/Altinity/clickhouse-backup/issues/1376
	cfg := config.DefaultConfig().S3
	transport := buildHTTPTransport(&cfg)
	assert.Equal(t, awshttp.DefaultHTTPTransportMaxIdleConnsPerHost, transport.MaxIdleConnsPerHost)
	assert.Equal(t, awshttp.DefaultHTTPTransportMaxIdleConns, transport.MaxIdleConns)
	assert.Equal(t, awshttp.DefaultHTTPTransportMaxConnsPerHost, transport.MaxConnsPerHost)
	assert.Equal(t, awshttp.DefaultHTTPTransportIdleConnTimeout, transport.IdleConnTimeout)
	require.NotNil(t, transport.HTTP2)
	assert.Equal(t, 30*time.Second, transport.HTTP2.SendPingTimeout)
	assert.Equal(t, 15*time.Second, transport.HTTP2.PingTimeout)
	assert.Equal(t, 60*time.Second, transport.HTTP2.WriteByteTimeout)

	// explicit config values win, empty http2 durations disable the health checks
	cfg.HTTPMaxIdleConnsPerHost = 128
	cfg.HTTPMaxConnsPerHost = 256
	cfg.HTTPIdleConnTimeout = "120s"
	cfg.HTTP2SendPingTimeout = ""
	cfg.HTTP2WriteByteTimeout = ""
	transport = buildHTTPTransport(&cfg)
	assert.Equal(t, 128, transport.MaxIdleConnsPerHost)
	assert.Equal(t, 256, transport.MaxConnsPerHost)
	assert.Equal(t, 120*time.Second, transport.IdleConnTimeout)
	require.NotNil(t, transport.HTTP2)
	assert.Equal(t, time.Duration(0), transport.HTTP2.SendPingTimeout)
	assert.Equal(t, time.Duration(0), transport.HTTP2.WriteByteTimeout)
}

func TestMultipartDownloadObjectType(t *testing.T) {
	cases := []struct {
		kind string
		want tmtypes.GetObjectType
	}{
		{"part", tmtypes.GetObjectParts},
		{"PART", tmtypes.GetObjectParts},
		{" part ", tmtypes.GetObjectParts},
		{"range", tmtypes.GetObjectRanges},
		{"RANGE", tmtypes.GetObjectRanges},
		{" range ", tmtypes.GetObjectRanges},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("%q", tc.kind), func(t *testing.T) {
			if got := multipartDownloadObjectType(tc.kind); got != tc.want {
				t.Fatalf("multipartDownloadObjectType(%q) = %q, want %q", tc.kind, got, tc.want)
			}
		})
	}
}

// TestS3CalculatePartSizeChunkSize https://github.com/Altinity/clickhouse-backup/issues/1142
func TestS3CalculatePartSizeChunkSize(t *testing.T) {
	const mib = int64(1024 * 1024)
	const gib = 1024 * mib
	const fileSize = 10 * gib
	testCases := []struct {
		name          string
		chunkSize     int64
		maxPartsCount int64
		minPartSize   int64
		expected      int64
	}{
		{"zero chunk_size uses size/max_parts_count clamped to 5MiB", 0, 4000, 5 * mib, 5 * mib},
		// 1MiB minimum makes the size/max_parts_count branch and the chunk_size branch distinguishable
		{"zero chunk_size uses size/max_parts_count", 0, 4000, 1 * mib, fileSize/4000 + 1},
		{"default chunk_size uses chunk_size", config.DefaultConfig().S3.ChunkSize, 4000, 1 * mib, 5 * mib},
		{"512MiB chunk_size", 512 * mib, 4000, 5 * mib, 512 * mib},
		{"5GiB chunk_size", 5 * gib, 4000, 5 * mib, 5 * gib},
		{"10GiB chunk_size clamped to 5GiB", 10 * gib, 4000, 5 * mib, 5 * gib},
		{"parts count equal to max_parts_count uses chunk_size", 500 * mib, 21, 5 * mib, 500 * mib},
		{"parts count above max_parts_count falls back to size/max_parts_count", 512 * mib, 19, 5 * mib, fileSize/19 + 1},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			s := &S3{Config: &config.S3Config{ChunkSize: tc.chunkSize, MaxPartsCount: tc.maxPartsCount}}
			partSize := s.calculatePartSize(fileSize, tc.minPartSize)
			assert.Equal(t, tc.expected, partSize)
			assert.LessOrEqual(t, (fileSize+partSize-1)/partSize, tc.maxPartsCount)
		})
	}
}

// TestBuildHTTPTransportResponseHeaderTimeout - a server which accepted the request but never answers must not
// hang the client forever, see https://github.com/Altinity/clickhouse-backup/issues/1645
func TestBuildHTTPTransportResponseHeaderTimeout(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-release
	}))
	defer server.Close()
	defer close(release)

	cfg := config.DefaultConfig().S3
	assert.Equal(t, 30*time.Minute, buildHTTPTransport(&cfg).ResponseHeaderTimeout)
	cfg.Timeout = "3000"
	assert.Equal(t, 3000*time.Second, buildHTTPTransport(&cfg).ResponseHeaderTimeout)
	cfg.Timeout = ""
	assert.Equal(t, time.Duration(0), buildHTTPTransport(&cfg).ResponseHeaderTimeout)

	cfg.Timeout = "1s"
	client := &http.Client{Transport: buildHTTPTransport(&cfg)}
	start := time.Now()
	resp, err := client.Get(server.URL)
	if resp != nil {
		_ = resp.Body.Close()
	}
	require.Error(t, err)
	assert.Contains(t, err.Error(), "timeout awaiting response headers")
	assert.Less(t, time.Since(start), 10*time.Second)
}
