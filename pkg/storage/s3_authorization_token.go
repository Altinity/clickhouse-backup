package storage

import (
	"context"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"

	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/pkg/errors"
	"github.com/rs/zerolog/log"
)

// s3AuthorizationTokenFileMaxSize - IAM tokens are a few KiB, a bigger file is a wrong path, not a token
const s3AuthorizationTokenFileMaxSize = 64 * 1024

// s3AuthorizationTokenFile - bearer token for s3.authorization_token_file, the file is written by an external
// process, so it is stat-ed before every request and re-read when it was replaced or its mtime or size changes
type s3AuthorizationTokenFile struct {
	path  string
	mu    sync.Mutex
	token string
	info  os.FileInfo
}

// Token - force skips the mtime+size cache, used after 401/403 when the token was rotated within the mtime resolution
func (f *s3AuthorizationTokenFile) Token(force bool) (string, error) {
	info, err := os.Stat(f.path)
	if err != nil {
		return "", errors.Wrap(err, "s3 authorization_token_file")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if !force && f.info != nil && os.SameFile(info, f.info) && info.ModTime().Equal(f.info.ModTime()) && info.Size() == f.info.Size() {
		return f.token, nil
	}
	data, err := readS3AuthorizationTokenFile(f.path)
	if err != nil {
		return "", err
	}
	token := strings.TrimSpace(string(data))
	if token == "" {
		return "", errors.Errorf("s3 authorization_token_file %s is empty", f.path)
	}
	if strings.IndexFunc(token, func(r rune) bool { return r <= ' ' || r == 0x7f }) >= 0 {
		return "", errors.Errorf("s3 authorization_token_file %s contains whitespace or control characters inside the token", f.path)
	}
	f.token, f.info = token, info
	return token, nil
}

func readS3AuthorizationTokenFile(path string) ([]byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, errors.Wrap(err, "s3 authorization_token_file")
	}
	defer func() {
		_ = file.Close()
	}()
	data, err := io.ReadAll(io.LimitReader(file, s3AuthorizationTokenFileMaxSize+1))
	if err != nil {
		return nil, errors.Wrap(err, "s3 authorization_token_file")
	}
	if len(data) > s3AuthorizationTokenFileMaxSize {
		return nil, errors.Errorf("s3 authorization_token_file %s is bigger than %d bytes", path, s3AuthorizationTokenFileMaxSize)
	}
	return data, nil
}

// s3AuthorizationTokenMiddleware - sets `Authorization: Bearer <token>` on every attempt, the client uses
// aws.AnonymousCredentials, so SigV4 signing is skipped, see https://github.com/Altinity/clickhouse-backup/issues/1705
type s3AuthorizationTokenMiddleware struct {
	tokenFile *s3AuthorizationTokenFile
}

func (m *s3AuthorizationTokenMiddleware) ID() string {
	return "S3AuthorizationTokenFile"
}

func (m *s3AuthorizationTokenMiddleware) HandleFinalize(ctx context.Context, in middleware.FinalizeInput, next middleware.FinalizeHandler) (middleware.FinalizeOutput, middleware.Metadata, error) {
	req, ok := in.Request.(*smithyhttp.Request)
	if !ok {
		return middleware.FinalizeOutput{}, middleware.Metadata{}, errors.Errorf("s3 authorization_token_file unknown transport type %T", in.Request)
	}
	if req.URL.Scheme != "https" {
		return middleware.FinalizeOutput{}, middleware.Metadata{}, errors.Errorf("s3 authorization_token_file requires https, can't send the token to %s://%s", req.URL.Scheme, req.URL.Host)
	}
	token, err := m.tokenFile.Token(false)
	if err != nil {
		return middleware.FinalizeOutput{}, middleware.Metadata{}, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	out, metadata, err := next.HandleFinalize(ctx, in)

	// the default retryer doesn't retry 401/403, when the provider revokes the old token on rotation
	// retry once with the new token, a not rotated token gets the same answer, so the error is returned as is
	var respErr *smithyhttp.ResponseError
	if err == nil || !errors.As(err, &respErr) || (respErr.HTTPStatusCode() != http.StatusUnauthorized && respErr.HTTPStatusCode() != http.StatusForbidden) {
		return out, metadata, err
	}
	newToken, tokenErr := m.tokenFile.Token(true)
	if tokenErr != nil || newToken == token {
		return out, metadata, err
	}
	if rewindErr := req.RewindStream(); rewindErr != nil {
		log.Debug().Msgf("s3 authorization_token_file %s changed after HTTP %d, can't retry %s %s with the new token: %v", m.tokenFile.path, respErr.HTTPStatusCode(), req.Method, req.URL.Path, rewindErr)
		return out, metadata, err
	}
	log.Debug().Msgf("s3 authorization_token_file %s changed after HTTP %d, retry %s %s with the new token", m.tokenFile.path, respErr.HTTPStatusCode(), req.Method, req.URL.Path)
	req.Header.Set("Authorization", "Bearer "+newToken)
	return next.HandleFinalize(ctx, in)
}

// addS3AuthorizationTokenMiddleware - the middleware is added at the end of the Finalize step, after Retry and Signing,
// so it runs for every retry attempt and nothing after it can overwrite the Authorization header
func addS3AuthorizationTokenMiddleware(tokenFile *s3AuthorizationTokenFile) func(*middleware.Stack) error {
	return func(stack *middleware.Stack) error {
		return stack.Finalize.Add(&s3AuthorizationTokenMiddleware{tokenFile: tokenFile}, middleware.After)
	}
}
