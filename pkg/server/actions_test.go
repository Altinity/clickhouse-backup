package server

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Altinity/clickhouse-backup/v2/pkg/config"
)

// `--config` inside a /backup/actions command replaced the server config file, a missing or empty file made
// general->disable_environment_override=false, so `--env` could set e.g. CUSTOM_*_COMMAND and run any shell command
func TestActionsRejectConfigFlag(t *testing.T) {
	api := &APIServer{config: config.DefaultConfig(), configPath: "/nonexistent/config.yml"}
	for _, command := range []string{
		`list remote --config /dev/null --env REMOTE_STORAGE=custom`,
		`list remote --config=/dev/null`,
		`list remote -config /dev/null`,
		`list remote -config=/dev/null`,
		`create -c /dev/null backup`,
		`create -c=/dev/null backup`,
		`create --c /dev/null backup`,
		`create --c=/dev/null backup`,
	} {
		w := httptest.NewRecorder()
		api.actions(w, httptest.NewRequest(http.MethodPost, "/backup/actions", strings.NewReader(`{"command":"`+command+`"}`)))
		require.Equal(t, http.StatusBadRequest, w.Code, command)
		require.Contains(t, w.Body.String(), "--config", command)
	}
}

func TestActionsConfigFlag(t *testing.T) {
	r := require.New(t)
	r.True(hasActionsConfigFlag([]string{"create", "--config", "/dev/null", "b"}))
	r.False(hasActionsConfigFlag([]string{"create", "--configs", "b"}))
	r.False(hasActionsConfigFlag([]string{"create", "--configs-only", "b"}))
	r.False(hasActionsConfigFlag([]string{"restore", "-c-backup"}))
	r.False(hasActionsConfigFlag([]string{"watch", "--watch-interval", "1h"}))
}

func TestActionsErrorStatus(t *testing.T) {
	r := require.New(t)
	r.Equal(http.StatusBadRequest, actionsErrorStatus(fmt.Errorf("actions Clean error: %w", config.ErrInvalidEnvOverride)))
	r.Equal(http.StatusInternalServerError, actionsErrorStatus(errors.New("other")))
}
