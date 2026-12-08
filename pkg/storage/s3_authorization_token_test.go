package storage

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Altinity/clickhouse-backup/v2/pkg/config"
	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"github.com/stretchr/testify/require"
)

type bearerS3Request struct {
	method        string
	path          string
	query         string
	authorization []string
	attempt       string
	status        int
}

// bearerS3Server - minimal path-style S3 over TLS which accepts only `Authorization: Bearer <token>`
type bearerS3Server struct {
	t         *testing.T
	server    *httptest.Server
	mu        sync.Mutex
	token     string
	objects   map[string][]byte
	parts     map[string]map[int][]byte
	requests  []bearerS3Request
	nextID    int
	onRequest func(r *http.Request) int // non-zero status is returned as an S3 error before any processing
}

func newBearerS3Server(t *testing.T, token string) *bearerS3Server {
	srv := &bearerS3Server{t: t, token: token, objects: map[string][]byte{}, parts: map[string]map[int][]byte{}}
	srv.server = httptest.NewTLSServer(http.HandlerFunc(srv.handle))
	t.Cleanup(srv.server.Close)
	return srv
}

func (srv *bearerS3Server) setToken(token string) {
	srv.mu.Lock()
	srv.token = token
	srv.mu.Unlock()
}

func (srv *bearerS3Server) setOnRequest(onRequest func(r *http.Request) int) {
	srv.mu.Lock()
	srv.onRequest = onRequest
	srv.mu.Unlock()
}

func (srv *bearerS3Server) getObject(key string) []byte {
	srv.mu.Lock()
	defer srv.mu.Unlock()
	return srv.objects[key]
}

func (srv *bearerS3Server) getRequests() []bearerS3Request {
	srv.mu.Lock()
	defer srv.mu.Unlock()
	return append([]bearerS3Request(nil), srv.requests...)
}

func (srv *bearerS3Server) writeError(w http.ResponseWriter, r *http.Request, status int, code string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	if r.Method != http.MethodHead {
		_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>%s</Code><Message>%s</Message></Error>`, code, code)
	}
}

func (srv *bearerS3Server) handle(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		srv.writeError(w, r, http.StatusBadRequest, "IncompleteBody")
		return
	}
	authorization := r.Header.Values("Authorization")
	req := bearerS3Request{method: r.Method, path: r.URL.Path, query: r.URL.RawQuery, authorization: authorization, attempt: r.Header.Get("Amz-Sdk-Request")}
	status := 0
	srv.mu.Lock()
	onRequest := srv.onRequest
	expected := "Bearer " + srv.token
	srv.mu.Unlock()
	if onRequest != nil {
		status = onRequest(r)
	}
	if status == 0 && (len(authorization) != 1 || authorization[0] != expected) {
		status = http.StatusForbidden
	}
	if status == 0 && (r.Header.Get("X-Amz-Security-Token") != "" || strings.Contains(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256")) {
		srv.t.Errorf("unexpected SigV4 headers in %s %s", r.Method, r.URL)
		status = http.StatusBadRequest
	}
	req.status = status
	srv.mu.Lock()
	srv.requests = append(srv.requests, req)
	srv.mu.Unlock()
	switch status {
	case 0:
	case http.StatusForbidden:
		srv.writeError(w, r, status, "AccessDenied")
		return
	case http.StatusUnauthorized:
		srv.writeError(w, r, status, "Unauthorized")
		return
	default:
		srv.writeError(w, r, status, "InternalError")
		return
	}

	srv.mu.Lock()
	defer srv.mu.Unlock()
	pathParts := strings.SplitN(strings.TrimPrefix(r.URL.Path, "/"), "/", 2)
	bucket, key := pathParts[0], ""
	if len(pathParts) > 1 {
		key = pathParts[1]
	}
	q := r.URL.Query()
	w.Header().Set("Content-Type", "application/xml")
	switch {
	case key == "" && q.Has("versioning"):
		_, _ = fmt.Fprint(w, `<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"></VersioningConfiguration>`)
	case key == "" && q.Has("delete") && r.Method == http.MethodPost:
		for k := range srv.objects {
			if strings.Contains(string(body), "<Key>"+k+"</Key>") {
				delete(srv.objects, k)
			}
		}
		_, _ = fmt.Fprint(w, `<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"></DeleteResult>`)
	case key == "" && r.Method == http.MethodGet:
		prefix := q.Get("prefix")
		keys := make([]string, 0, len(srv.objects))
		for k := range srv.objects {
			if strings.HasPrefix(k, prefix) {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		var contents strings.Builder
		for _, k := range keys {
			_, _ = fmt.Fprintf(&contents, `<Contents><Key>%s</Key><LastModified>2026-01-01T00:00:00.000Z</LastModified><ETag>"etag"</ETag><Size>%d</Size><StorageClass>STANDARD</StorageClass></Contents>`, k, len(srv.objects[k]))
		}
		_, _ = fmt.Fprintf(w, `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>%s</Name><Prefix>%s</Prefix><KeyCount>%d</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>%s</ListBucketResult>`, bucket, prefix, len(keys), contents.String())
	case q.Has("uploads") && r.Method == http.MethodPost:
		srv.nextID++
		uploadID := strconv.Itoa(srv.nextID)
		srv.parts[uploadID] = map[int][]byte{}
		_, _ = fmt.Fprintf(w, `<InitiateMultipartUploadResult><Bucket>%s</Bucket><Key>%s</Key><UploadId>%s</UploadId></InitiateMultipartUploadResult>`, bucket, key, uploadID)
	case q.Has("uploadId") && r.Method == http.MethodPut:
		partNumber, _ := strconv.Atoi(q.Get("partNumber"))
		srv.parts[q.Get("uploadId")][partNumber] = body
		w.Header().Set("ETag", fmt.Sprintf(`"etag-%d"`, partNumber))
	case q.Has("uploadId") && r.Method == http.MethodPost:
		parts := srv.parts[q.Get("uploadId")]
		var data []byte
		for i := 1; i <= len(parts); i++ {
			data = append(data, parts[i]...)
		}
		srv.objects[key] = data
		_, _ = fmt.Fprintf(w, `<CompleteMultipartUploadResult><Bucket>%s</Bucket><Key>%s</Key><ETag>"etag"</ETag></CompleteMultipartUploadResult>`, bucket, key)
	case q.Has("uploadId") && r.Method == http.MethodDelete:
		delete(srv.parts, q.Get("uploadId"))
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodPut:
		srv.objects[key] = body
		w.Header().Set("ETag", `"etag"`)
	case r.Method == http.MethodGet || r.Method == http.MethodHead:
		data, ok := srv.objects[key]
		if !ok {
			srv.writeError(w, r, http.StatusNotFound, "NoSuchKey")
			return
		}
		w.Header().Set("ETag", `"etag"`)
		w.Header().Del("Content-Type")
		http.ServeContent(w, r, key, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), bytes.NewReader(data))
	case r.Method == http.MethodDelete:
		delete(srv.objects, key)
		w.WriteHeader(http.StatusNoContent)
	default:
		srv.writeError(w, r, http.StatusNotImplemented, "NotImplemented")
	}
}

// writeTokenFile - temp file + rename, the way the documentation asks a token rotator to do it
func writeTokenFile(t *testing.T, path, content string) {
	tmp := path + ".tmp"
	require.NoError(t, os.WriteFile(tmp, []byte(content), 0600))
	require.NoError(t, os.Rename(tmp, path))
}

func newBearerS3(t *testing.T, endpoint, tokenFile string) *S3 {
	cfg := config.DefaultConfig().S3
	cfg.Endpoint = endpoint
	cfg.Bucket = "bucket"
	cfg.Path = "backup"
	cfg.ForcePathStyle = true
	cfg.DisableCertVerification = true
	cfg.AuthorizationTokenFile = tokenFile
	cfg.Concurrency = 1
	cfg.StorageClass = ""
	s := &S3{Config: &cfg, Concurrency: 1}
	require.NoError(t, s.Connect(context.Background()))
	return s
}

func TestS3AuthorizationTokenFileOperations(t *testing.T) {
	tokenFile := filepath.Join(t.TempDir(), "token")
	writeTokenFile(t, tokenFile, "token-1\n")
	srv := newBearerS3Server(t, "token-1")
	s := newBearerS3(t, srv.server.URL, tokenFile)
	ctx := context.Background()

	small := []byte("small object")
	require.NoError(t, s.PutFile(ctx, "small", io.NopCloser(bytes.NewReader(small)), int64(len(small))))

	// rotate the token after the first UploadPart, later parts must be sent with the new token without any 403
	const partSize = 5 * 1024 * 1024
	big := bytes.Repeat([]byte("0123456789abcdef"), (3*partSize-1024)/16)
	srv.setOnRequest(func(r *http.Request) int {
		if r.Method == http.MethodPut && r.URL.Query().Get("partNumber") == "1" {
			writeTokenFile(t, tokenFile, "rotated-token-2\n")
			srv.setToken("rotated-token-2")
		}
		return 0
	})
	require.NoError(t, s.PutFile(ctx, "big", io.NopCloser(bytes.NewReader(big)), int64(len(big))))
	srv.setOnRequest(nil)

	var uploadParts []bearerS3Request
	for _, req := range srv.getRequests() {
		require.NotEqual(t, http.StatusForbidden, req.status, "%s %s?%s was rejected", req.method, req.path, req.query)
		if req.method == http.MethodPut && strings.Contains(req.query, "partNumber=") {
			uploadParts = append(uploadParts, req)
		}
	}
	require.Len(t, uploadParts, 3)
	require.Equal(t, []string{"Bearer token-1"}, uploadParts[0].authorization)
	require.Equal(t, []string{"Bearer rotated-token-2"}, uploadParts[1].authorization)
	require.Equal(t, []string{"Bearer rotated-token-2"}, uploadParts[2].authorization)

	reader, err := s.GetFileReader(ctx, "big")
	require.NoError(t, err)
	got, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.NoError(t, reader.Close())
	require.Equal(t, big, got)

	// multipart download goes through the transfer manager
	s.Config.AllowMultipartDownload = true
	reader, err = s.GetFileReaderWithLocalPath(ctx, "big", t.TempDir(), int64(len(big)))
	require.NoError(t, err)
	got, err = io.ReadAll(reader)
	require.NoError(t, err)
	require.NoError(t, reader.Close())
	require.Equal(t, big, got)
	s.Config.AllowMultipartDownload = false

	file, err := s.StatFile(ctx, "small")
	require.NoError(t, err)
	require.Equal(t, int64(len(small)), file.Size())

	var names []string
	require.NoError(t, s.Walk(ctx, "", true, func(_ context.Context, f RemoteFile) error {
		names = append(names, f.Name())
		return nil
	}))
	require.ElementsMatch(t, []string{"/big", "/small"}, names)

	require.NoError(t, s.DeleteKeysBatch(ctx, []string{"big", "small"}))
	require.NoError(t, s.DeleteFile(ctx, "missing"))
	_, err = s.StatFile(ctx, "small")
	require.True(t, IsNotFoundErr(err), "%v", err)

	for _, req := range srv.getRequests() {
		require.Len(t, req.authorization, 1, "%s %s?%s", req.method, req.path, req.query)
		require.True(t, strings.HasPrefix(req.authorization[0], "Bearer "), "%s %s?%s", req.method, req.path, req.query)
	}
}

func TestS3AuthorizationTokenFileRetryAttempts(t *testing.T) {
	tokenFile := filepath.Join(t.TempDir(), "token")
	writeTokenFile(t, tokenFile, "token-1")
	srv := newBearerS3Server(t, "token-1")
	s := newBearerS3(t, srv.server.URL, tokenFile)
	ctx := context.Background()
	data := []byte("data")
	require.NoError(t, s.PutFile(ctx, "key", io.NopCloser(bytes.NewReader(data)), int64(len(data))))

	failed := false
	srv.setOnRequest(func(r *http.Request) int {
		if r.Method == http.MethodGet && !failed {
			failed = true
			return http.StatusInternalServerError
		}
		return 0
	})
	reader, err := s.GetFileReader(ctx, "key")
	require.NoError(t, err)
	_, _ = io.Copy(io.Discard, reader)
	require.NoError(t, reader.Close())

	var attempts []bearerS3Request
	for _, req := range srv.getRequests() {
		if req.method == http.MethodGet && req.path == "/bucket/backup/key" {
			attempts = append(attempts, req)
		}
	}
	require.Len(t, attempts, 2)
	require.Equal(t, http.StatusInternalServerError, attempts[0].status)
	require.Contains(t, attempts[1].attempt, "attempt=2")
	for _, req := range attempts {
		require.Equal(t, []string{"Bearer token-1"}, req.authorization)
	}
}

func TestS3AuthorizationTokenFileRetryOnAuthError(t *testing.T) {
	for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			tokenFile := filepath.Join(t.TempDir(), "token")
			writeTokenFile(t, tokenFile, "token-1")
			srv := newBearerS3Server(t, "token-1")
			s := newBearerS3(t, srv.server.URL, tokenFile)
			ctx := context.Background()
			data := bytes.Repeat([]byte("x"), 1024)

			// the provider revokes the token right after the rotator wrote the new one into the file,
			// the request with the old token fails and is retried once with the new one, body included
			srv.setOnRequest(func(r *http.Request) int {
				if r.Header.Get("Authorization") == "Bearer token-1" {
					writeTokenFile(t, tokenFile, "token-2")
					srv.setToken("token-2")
					return status
				}
				return 0
			})
			before := len(srv.getRequests())
			require.NoError(t, s.PutFile(ctx, "key", io.NopCloser(bytes.NewReader(data)), int64(len(data))))
			requests := srv.getRequests()[before:]
			require.Len(t, requests, 2)
			require.Equal(t, []string{"Bearer token-1"}, requests[0].authorization)
			require.Equal(t, []string{"Bearer token-2"}, requests[1].authorization)
			require.Equal(t, data, srv.getObject("backup/key"))

			// the token is rotated again on every 401/403, still only one retry per attempt
			srv.setOnRequest(func(r *http.Request) int {
				next := fmt.Sprintf("token-%d", time.Now().UnixNano())
				writeTokenFile(t, tokenFile, next)
				return status
			})
			before = len(srv.getRequests())
			_, err := s.StatFile(ctx, "key")
			require.Error(t, err)
			require.Len(t, srv.getRequests()[before:], 2)

			// a not rotated token is not retried
			srv.setOnRequest(func(r *http.Request) int { return status })
			before = len(srv.getRequests())
			_, err = s.StatFile(ctx, "key")
			require.Error(t, err)
			require.Len(t, srv.getRequests()[before:], 1)
		})
	}
}

func TestS3AuthorizationTokenFileErrors(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	tokenFile := filepath.Join(dir, "token")
	writeTokenFile(t, tokenFile, "token-1")
	srv := newBearerS3Server(t, "token-1")
	s := newBearerS3(t, srv.server.URL, tokenFile)

	writeTokenFile(t, tokenFile, " \n\t")
	_, err := s.StatFile(ctx, "key")
	require.ErrorContains(t, err, "is empty")

	writeTokenFile(t, tokenFile, "token 1")
	_, err = s.StatFile(ctx, "key")
	require.ErrorContains(t, err, "whitespace")
	require.NotContains(t, err.Error(), "token 1")

	writeTokenFile(t, tokenFile, strings.Repeat("a", s3AuthorizationTokenFileMaxSize+1))
	_, err = s.StatFile(ctx, "key")
	require.ErrorContains(t, err, fmt.Sprintf("is bigger than %d bytes", s3AuthorizationTokenFileMaxSize))
	require.NotContains(t, err.Error(), "aaaa")

	require.NoError(t, os.Remove(tokenFile))
	_, err = s.StatFile(ctx, "key")
	require.ErrorContains(t, err, "authorization_token_file")
	require.ErrorIs(t, err, os.ErrNotExist)

	plain := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("token was sent over plain HTTP: %s %s", r.Method, r.URL)
	}))
	defer plain.Close()
	writeTokenFile(t, tokenFile, "token-1")
	s = newBearerS3(t, plain.URL, tokenFile)
	_, err = s.StatFile(ctx, "key")
	require.ErrorContains(t, err, "requires https")
}

func TestS3AuthorizationTokenFileDebugLogMasksToken(t *testing.T) {
	var logBuffer bytes.Buffer
	var logMu sync.Mutex
	origLogger := log.Logger
	log.Logger = zerolog.New(zerolog.SyncWriter(writerFunc(func(p []byte) (int, error) {
		logMu.Lock()
		defer logMu.Unlock()
		return logBuffer.Write(p)
	})))
	defer func() { log.Logger = origLogger }()

	tokenFile := filepath.Join(t.TempDir(), "token")
	writeTokenFile(t, tokenFile, "secret-token-value")
	srv := newBearerS3Server(t, "secret-token-value")
	cfg := config.DefaultConfig().S3
	cfg.Endpoint = srv.server.URL
	cfg.Bucket = "bucket"
	cfg.ForcePathStyle = true
	cfg.DisableCertVerification = true
	cfg.AuthorizationTokenFile = tokenFile
	cfg.Debug = true
	s := &S3{Config: &cfg, Concurrency: 1}
	require.NoError(t, s.Connect(context.Background()))
	_, _ = s.StatFile(context.Background(), "key")

	logMu.Lock()
	defer logMu.Unlock()
	require.Contains(t, logBuffer.String(), "Authorization: Bearer [MASKED]")
	require.NotContains(t, logBuffer.String(), "secret-token-value")
}

func TestS3AuthorizationTokenFileMaxSize(t *testing.T) {
	tokenFile := filepath.Join(t.TempDir(), "token")
	maxToken := strings.Repeat("a", s3AuthorizationTokenFileMaxSize-1)
	writeTokenFile(t, tokenFile, maxToken+"\n")
	token, err := (&s3AuthorizationTokenFile{path: tokenFile}).Token(false)
	require.NoError(t, err)
	require.Equal(t, maxToken, token)

	writeTokenFile(t, tokenFile, maxToken+"\n\n")
	_, err = (&s3AuthorizationTokenFile{path: tokenFile}).Token(false)
	require.ErrorContains(t, err, "is bigger than")
}

func TestS3AuthorizationTokenFileNotRewindableBody(t *testing.T) {
	var logBuffer bytes.Buffer
	origLogger, origLevel := log.Logger, zerolog.GlobalLevel()
	log.Logger = zerolog.New(&logBuffer)
	zerolog.SetGlobalLevel(zerolog.DebugLevel)
	defer func() {
		log.Logger = origLogger
		zerolog.SetGlobalLevel(origLevel)
	}()

	tokenFile := filepath.Join(t.TempDir(), "token")
	writeTokenFile(t, tokenFile, "token-1")
	req := smithyhttp.NewStackRequest().(*smithyhttp.Request)
	req.Method = http.MethodPut
	req.URL.Scheme, req.URL.Host, req.URL.Path = "https", "s3.example.com", "/bucket/key"
	req, err := req.SetStream(io.MultiReader(strings.NewReader("data")))
	require.NoError(t, err)

	calls := 0
	next := middleware.FinalizeHandlerFunc(func(ctx context.Context, in middleware.FinalizeInput) (middleware.FinalizeOutput, middleware.Metadata, error) {
		calls++
		writeTokenFile(t, tokenFile, "token-2")
		return middleware.FinalizeOutput{}, middleware.Metadata{}, &smithyhttp.ResponseError{
			Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusForbidden}},
			Err:      fmt.Errorf("AccessDenied"),
		}
	})
	m := &s3AuthorizationTokenMiddleware{tokenFile: &s3AuthorizationTokenFile{path: tokenFile}}
	_, _, err = m.HandleFinalize(context.Background(), middleware.FinalizeInput{Request: req}, next)
	require.ErrorContains(t, err, "AccessDenied")
	require.Equal(t, 1, calls)
	require.Contains(t, logBuffer.String(), "can't retry PUT /bucket/key with the new token")
	require.NotContains(t, logBuffer.String(), "token-2")
}

type writerFunc func(p []byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }
