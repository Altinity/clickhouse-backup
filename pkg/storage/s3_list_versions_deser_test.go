package storage

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/require"
)

// Regression guard for the dependency pin in go.mod
// (github.com/aws/aws-sdk-go-v2/service/s3 v1.118.1 + exclude v1.119.0).
//
// service/s3 v1.119.0 enabled schema-based (de)serialization; combined with
// smithy-go >= v1.30.1 its restXml decoder silently dropped a <Version>
// element that immediately precedes a <DeleteMarker> in a ListObjectVersions
// response. Actual S3 responses interleave versions and delete markers by
// key, so the dropped versions were never deleted by DeleteKeysBatch and
// leaked on versioned buckets. Upstream issue:
// https://github.com/aws/smithy-go/issues/770
//
// If this test starts failing after a dependency bump, do not "fix" the
// expectation: keep service/s3 pinned until the upstream fix ships.
func TestS3ListObjectVersionsMarkerInterleaving(t *testing.T) {
	const (
		version1     = "<Version><Key>k</Key><VersionId>v1</VersionId></Version>"
		deleteMarker = "<DeleteMarker><Key>k</Key><VersionId>marker</VersionId></DeleteMarker>"
		version2     = "<Version><Key>k</Key><VersionId>v2</VersionId></Version>"
	)
	for _, tc := range []struct {
		name  string
		order string
	}{
		{"version_marker_version", version1 + deleteMarker + version2},
		{"version_version_marker", version1 + version2 + deleteMarker},
		{"marker_version_version", deleteMarker + version1 + version2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = fmt.Fprint(w, "<ListVersionsResult><IsTruncated>false</IsTruncated>"+tc.order+"</ListVersionsResult>")
			}))
			defer server.Close()
			cfg := aws.Config{
				Region:      "us-east-1",
				Credentials: credentials.StaticCredentialsProvider{Value: aws.Credentials{AccessKeyID: "test-access-key", SecretAccessKey: "test-secret-key"}},
			}
			client := s3.NewFromConfig(cfg, func(o *s3.Options) {
				o.BaseEndpoint = aws.String(server.URL)
				o.UsePathStyle = true
			})
			out, err := client.ListObjectVersions(context.Background(), &s3.ListObjectVersionsInput{
				Bucket: aws.String("test-bucket"),
				Prefix: aws.String("k"),
			})
			require.NoError(t, err)
			versionIDs := make([]string, 0, len(out.Versions))
			for _, v := range out.Versions {
				versionIDs = append(versionIDs, aws.ToString(v.VersionId))
			}
			require.ElementsMatch(t, []string{"v1", "v2"}, versionIDs,
				"every <Version> element must be decoded regardless of DeleteMarker position")
			require.Len(t, out.DeleteMarkers, 1)
			require.Equal(t, "marker", aws.ToString(out.DeleteMarkers[0].VersionId))
		})
	}
}
