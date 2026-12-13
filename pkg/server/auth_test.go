package server

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"github.com/stretchr/testify/require"

	"github.com/Altinity/clickhouse-backup/v2/pkg/config"
)

// API requests must not write the API password to the log or to the response
func TestAPIAuthDoesNotLogPassword(t *testing.T) {
	const (
		apiUser       = "backup"
		apiPassword   = "correct-api-password"
		wrongPassword = "wrong-api-password"
	)

	var logs bytes.Buffer
	originalLogger := log.Logger
	originalGlobalLevel := zerolog.GlobalLevel()
	t.Cleanup(func() {
		log.Logger = originalLogger
		zerolog.SetGlobalLevel(originalGlobalLevel)
	})
	log.Logger = zerolog.New(&logs)
	// debug, so the check covers every message a request can log
	zerolog.SetGlobalLevel(zerolog.DebugLevel)

	newHandler := func(username, password string) http.Handler {
		cfg := config.DefaultConfig()
		cfg.API.Username = username
		cfg.API.Password = password
		cfg.API.EnablePprof = false
		return (&APIServer{config: cfg}).registerHTTPHandlers().Handler
	}
	withCredentials := newHandler(apiUser, apiPassword)
	// a server started before its credentials were configured, while a client already sends them
	withoutCredentials := newHandler("", "")

	testCases := []struct {
		name       string
		handler    http.Handler
		target     string
		basicUser  string
		basicPass  string
		wantStatus int
		wantLog    string
		secret     string
	}{
		{
			name:       "wrong password in basic auth",
			handler:    withCredentials,
			target:     "/backup/version",
			basicUser:  apiUser,
			basicPass:  wrongPassword,
			wantStatus: http.StatusUnauthorized,
			wantLog:    `GET /backup/version Authorization failed for user \"backup\"`,
			secret:     wrongPassword,
		},
		{
			name:       "wrong password in query",
			handler:    withCredentials,
			target:     "/backup/version?user=" + apiUser + "&pass=" + wrongPassword,
			wantStatus: http.StatusUnauthorized,
			wantLog:    `GET /backup/version Authorization failed for user \"backup\"`,
			secret:     wrongPassword,
		},
		{
			name:       "wrong user in basic auth",
			handler:    withCredentials,
			target:     "/backup/version",
			basicUser:  "someone",
			basicPass:  apiPassword,
			wantStatus: http.StatusUnauthorized,
			wantLog:    `GET /backup/version Authorization failed for user \"someone\"`,
			secret:     apiPassword,
		},
		{
			name:       "unknown path with password in query",
			handler:    withCredentials,
			target:     "/backup/unknown?user=" + apiUser + "&pass=" + apiPassword,
			wantStatus: http.StatusNotFound,
			wantLog:    "GET /backup/unknown 404 Not Found",
			secret:     apiPassword,
		},
		{
			name:       "credentials sent to a server without credentials",
			handler:    withoutCredentials,
			target:     "/backup/version",
			basicUser:  apiUser,
			basicPass:  apiPassword,
			wantStatus: http.StatusUnauthorized,
			wantLog:    `GET /backup/version Authorization failed for user \"backup\"`,
			secret:     apiPassword,
		},
		{
			name:       "right password in basic auth",
			handler:    withCredentials,
			target:     "/backup/version",
			basicUser:  apiUser,
			basicPass:  apiPassword,
			wantStatus: http.StatusOK,
			wantLog:    "API call GET /backup/version",
			secret:     apiPassword,
		},
		{
			name:       "right password in query",
			handler:    withCredentials,
			target:     "/backup/version?user=" + apiUser + "&pass=" + apiPassword,
			wantStatus: http.StatusOK,
			wantLog:    "API call GET /backup/version",
			secret:     apiPassword,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			r := require.New(t)
			logs.Reset()
			req := httptest.NewRequest(http.MethodGet, tc.target, nil)
			if tc.basicUser != "" || tc.basicPass != "" {
				req.SetBasicAuth(tc.basicUser, tc.basicPass)
			}
			rec := httptest.NewRecorder()
			tc.handler.ServeHTTP(rec, req)
			r.Equal(tc.wantStatus, rec.Code)
			r.Contains(logs.String(), tc.wantLog)
			r.NotContains(logs.String(), tc.secret)
			r.NotContains(rec.Body.String(), tc.secret)
		})
	}
}
