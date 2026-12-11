package server

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Altinity/clickhouse-backup/v2/pkg/config"

	"github.com/stretchr/testify/require"
)

func serveAPI(h http.Handler, path string, withAuth bool) int {
	req := httptest.NewRequest(http.MethodGet, path, nil)
	if withAuth {
		req.SetBasicAuth("user", "pass")
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec.Code
}

// /health, /metrics and /debug/pprof/* never require api.username/api.password, other routes do
func TestMetricsAndPprofWithoutAuth(t *testing.T) {
	r := require.New(t)
	cfg := config.DefaultConfig()
	cfg.API.Username = "user"
	cfg.API.Password = "pass"
	cfg.API.EnablePprof = true
	h := (&APIServer{config: cfg}).registerHTTPHandlers().Handler

	r.Equal(http.StatusOK, serveAPI(h, "/health", false))
	r.Equal(http.StatusOK, serveAPI(h, "/metrics", false))
	r.Equal(http.StatusOK, serveAPI(h, "/debug/pprof/", false))
	r.Equal(http.StatusOK, serveAPI(h, "/debug/pprof/heap", false))
	r.Equal(http.StatusUnauthorized, serveAPI(h, "/backup/version", false))
	r.Equal(http.StatusOK, serveAPI(h, "/backup/version", true))
}

// disabled endpoints stay unregistered, auth bypass doesn't expose them
func TestMetricsAndPprofDisabled(t *testing.T) {
	r := require.New(t)
	cfg := config.DefaultConfig()
	cfg.API.Username = "user"
	cfg.API.Password = "pass"
	cfg.API.EnableMetrics = false
	h := (&APIServer{config: cfg}).registerHTTPHandlers().Handler

	r.Equal(http.StatusNotFound, serveAPI(h, "/metrics", false))
	r.Equal(http.StatusNotFound, serveAPI(h, "/debug/pprof/", false))
}
