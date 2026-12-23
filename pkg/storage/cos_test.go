package storage

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Altinity/clickhouse-backup/v2/pkg/config"
	"github.com/stretchr/testify/require"
)

// TestCOSWalkPagination - Bucket.Get returns at most 1000 keys per response, Walk has to follow NextMarker
func TestCOSWalkPagination(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			return
		}
		page := "1"
		truncated := "<IsTruncated>true</IsTruncated><NextMarker>next</NextMarker>"
		if r.URL.Query().Get("marker") == "next" {
			page = "2"
			truncated = "<IsTruncated>false</IsTruncated>"
		}
		if r.URL.Query().Get("delimiter") == "/" {
			_, _ = fmt.Fprintf(w, "<ListBucketResult>%s<CommonPrefixes><Prefix>root/backup%s/</Prefix></CommonPrefixes></ListBucketResult>", truncated, page)
			return
		}
		_, _ = fmt.Fprintf(w, "<ListBucketResult>%s<Contents><Key>root/backup/part%s.tar</Key><Size>1</Size></Contents></ListBucketResult>", truncated, page)
	}))
	defer server.Close()

	ctx := context.Background()
	c := &COS{Config: &config.COSConfig{RowURL: server.URL, Timeout: "10s", Path: "root"}}
	require.NoError(t, c.Connect(ctx))

	walk := func(prefix string, recursive bool) []string {
		var names []string
		require.NoError(t, c.Walk(ctx, prefix, recursive, func(_ context.Context, f RemoteFile) error {
			names = append(names, f.Name())
			return nil
		}))
		return names
	}
	require.Equal(t, []string{"backup1/", "backup2/"}, walk("/", false))
	require.Equal(t, []string{"part1.tar", "part2.tar"}, walk("backup/", true))
}
