package storage

import (
	"context"
	"encoding/xml"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/Altinity/clickhouse-backup/v2/pkg/config"
	"github.com/stretchr/testify/require"
)

func TestS3DeleteBatchVersioned(t *testing.T) {
	for _, outcome := range []string{"present", "already_absent", "listing_denied", "listing_forbidden_no_body", "listing_not_implemented", "versioning_denied"} {
		t.Run(outcome, func(t *testing.T) {
			var mu sync.Mutex
			var deleted []string
			var deleteCalls int
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodGet && r.URL.Query().Has("versioning"):
					if outcome == "versioning_denied" {
						w.WriteHeader(http.StatusForbidden)
						_, _ = w.Write([]byte(`<Error><Code>AccessDenied</Code><Message>denied</Message></Error>`))
						return
					}
					_, _ = w.Write([]byte(`<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>`))
				case r.Method == http.MethodGet && r.URL.Query().Has("versions"):
					switch outcome {
					case "listing_denied":
						w.WriteHeader(http.StatusForbidden)
						_, _ = w.Write([]byte(`<Error><Code>AccessDenied</Code><Message>denied</Message></Error>`))
						return
					case "listing_forbidden_no_body":
						w.WriteHeader(http.StatusForbidden)
						return
					case "listing_not_implemented":
						w.WriteHeader(http.StatusNotImplemented)
						_, _ = w.Write([]byte(`<Error><Code>NotImplemented</Code><Message>not implemented</Message></Error>`))
						return
					}
					key := r.URL.Query().Get("prefix")
					_, _ = fmt.Fprint(w, `<ListVersionsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IsTruncated>false</IsTruncated>`)
					if outcome == "present" {
						_, _ = fmt.Fprintf(w, `<Version><Key>%s</Key><VersionId>v1</VersionId></Version><DeleteMarker><Key>%s</Key><VersionId>marker</VersionId></DeleteMarker>`, key, key)
					}
					// A prefix match is not enough: this belongs to a different key.
					_, _ = fmt.Fprintf(w, `<Version><Key>%s-suffix</Key><VersionId>unrelated</VersionId></Version></ListVersionsResult>`, key)
				case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
					var request struct {
						Objects []struct{ Key, VersionId string } `xml:"Object"`
					}
					if err := xml.NewDecoder(r.Body).Decode(&request); err != nil {
						t.Errorf("decode delete: %v", err)
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					mu.Lock()
					deleteCalls++
					for _, object := range request.Objects {
						deleted = append(deleted, object.Key+":"+object.VersionId)
					}
					mu.Unlock()
					_, _ = w.Write([]byte(`<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"/>`))
				default:
					t.Errorf("unexpected request: %s %s", r.Method, r.URL)
					w.WriteHeader(http.StatusBadRequest)
				}
			}))
			defer server.Close()
			s3 := &S3{Config: &config.S3Config{
				Endpoint: server.URL, Region: "us-east-1", Bucket: "test-bucket",
				AccessKey: "test-access-key", SecretKey: "test-secret-key", ForcePathStyle: true,
				Path: "native", DeleteConcurrency: 2,
			}}
			require.NoError(t, s3.Connect(context.Background()))
			defer func() { require.NoError(t, s3.Close(context.Background())) }()
			err := s3.DeleteKeysBatch(context.Background(), []string{"a", "b"})
			require.NoError(t, err)
			mu.Lock()
			defer mu.Unlock()
			if outcome == "present" {
				require.Equal(t, 1, deleteCalls)
				require.ElementsMatch(t, []string{"native/a:v1", "native/a:marker", "native/b:v1", "native/b:marker"}, deleted)
			} else if outcome != "already_absent" {
				require.Equal(t, 1, deleteCalls)
				require.ElementsMatch(t, []string{"native/a:", "native/b:"}, deleted,
					"keep the existing key-only deletion behavior without version permissions")
			} else {
				require.Zero(t, deleteCalls, "do not add a delete marker for absent objects")
				require.Empty(t, deleted)
			}
		})
	}
}

func TestS3DeleteBatchVersionedListingFails(t *testing.T) {
	for _, outcome := range []string{"server_error", "expired_token", "canceled_context"} {
		t.Run(outcome, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var mu sync.Mutex
			var deleteCalls int
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodGet && r.URL.Query().Has("versioning"):
					_, _ = w.Write([]byte(`<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>`))
				case r.Method == http.MethodGet && r.URL.Query().Has("versions"):
					switch outcome {
					case "server_error":
						w.WriteHeader(http.StatusInternalServerError)
						_, _ = w.Write([]byte(`<Error><Code>InternalError</Code><Message>boom</Message></Error>`))
					case "expired_token":
						w.WriteHeader(http.StatusBadRequest)
						_, _ = w.Write([]byte(`<Error><Code>ExpiredToken</Code><Message>expired</Message></Error>`))
					default:
						cancel()
						w.WriteHeader(http.StatusServiceUnavailable)
					}
				case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
					mu.Lock()
					deleteCalls++
					mu.Unlock()
					_, _ = w.Write([]byte(`<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"/>`))
				default:
					t.Errorf("unexpected request: %s %s", r.Method, r.URL)
					w.WriteHeader(http.StatusBadRequest)
				}
			}))
			defer server.Close()
			s3 := &S3{Config: &config.S3Config{
				Endpoint: server.URL, Region: "us-east-1", Bucket: "test-bucket",
				AccessKey: "test-access-key", SecretKey: "test-secret-key", ForcePathStyle: true,
				Path: "native", DeleteConcurrency: 2,
			}}
			require.NoError(t, s3.Connect(context.Background()))
			defer func() { require.NoError(t, s3.Close(context.Background())) }()
			err := s3.DeleteKeysBatch(ctx, []string{"a", "b"})
			require.Error(t, err, "a failed version listing must not fall back to a key-only delete")
			if outcome == "canceled_context" {
				require.ErrorIs(t, err, context.Canceled)
			}
			mu.Lock()
			defer mu.Unlock()
			require.Zero(t, deleteCalls, "no DeleteObjects call, it would only add delete markers")
		})
	}
}

func TestS3DeleteFileVersionListingDenied(t *testing.T) {
	var deleted []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Query().Has("versioning"):
			_, _ = w.Write([]byte(`<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>`))
		case r.Method == http.MethodGet && r.URL.Query().Has("versions"):
			w.WriteHeader(http.StatusForbidden)
		case r.Method == http.MethodDelete:
			deleted = append(deleted, r.URL.Path+":"+r.URL.Query().Get("versionId"))
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer server.Close()
	s3 := &S3{Config: &config.S3Config{
		Endpoint: server.URL, Region: "us-east-1", Bucket: "test-bucket",
		AccessKey: "test-access-key", SecretKey: "test-secret-key", ForcePathStyle: true,
		Path: "native",
	}}
	require.NoError(t, s3.Connect(context.Background()))
	defer func() { require.NoError(t, s3.Close(context.Background())) }()
	require.NoError(t, s3.DeleteFile(context.Background(), "a"))
	require.Equal(t, []string{"/test-bucket/native/a:"}, deleted)
}
