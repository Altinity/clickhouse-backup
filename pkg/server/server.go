package server

import (
	"bytes"
	"context"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/pprof"
	"net/url"
	"os"
	"os/signal"
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/google/shlex"
	"github.com/gorilla/mux"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/rs/zerolog/log"
	"github.com/urfave/cli/v3"

	"github.com/Altinity/clickhouse-backup/v2/pkg/backup"
	"github.com/Altinity/clickhouse-backup/v2/pkg/clickhouse"
	"github.com/Altinity/clickhouse-backup/v2/pkg/common"
	"github.com/Altinity/clickhouse-backup/v2/pkg/config"
	"github.com/Altinity/clickhouse-backup/v2/pkg/pidlock"
	"github.com/Altinity/clickhouse-backup/v2/pkg/resumable"
	"github.com/Altinity/clickhouse-backup/v2/pkg/server/metrics"
	"github.com/Altinity/clickhouse-backup/v2/pkg/status"
	"github.com/Altinity/clickhouse-backup/v2/pkg/utils"
	"github.com/google/uuid"
)

type APIServer struct {
	newCliApp               func() *cli.Command
	cliCtx                  *cli.Command
	configPath              string
	config                  *config.Config
	configMutex             sync.RWMutex
	server                  *http.Server
	metricsServer           *http.Server
	restart                 chan struct{}
	stop                    chan struct{}
	metrics                 *metrics.APIMetrics
	routes                  []string
	clickhouseBackupVersion string
	// casProbeState is shared across all per-request Backuper instances so the
	// conditional-put probe and unsafe-marker WARN banner fire at most once per
	// daemon lifetime rather than once per REST request.
	casProbeState *backup.CASProbeState
}

// GetConfig returns the current config with read lock protection
func (api *APIServer) GetConfig() *config.Config {
	api.configMutex.RLock()
	defer api.configMutex.RUnlock()
	return api.config
}

// setConfig sets the config with write lock protection
func (api *APIServer) setConfig(cfg *config.Config) {
	api.configMutex.Lock()
	defer api.configMutex.Unlock()
	api.config = cfg
}

var (
	ErrAPILocked = errors.New("another operation is currently running")
)

// Run - expose CLI commands as REST API
func Run(cliCtx *cli.Command, newCliApp func() *cli.Command, configPath string, clickhouseBackupVersion string) error {
	// from here on every re-entry into cliApp comes from an API handler which owns
	// its own status row, see status.SetAPIServerMode
	status.SetAPIServerMode()
	// applies --env to the process environment once, so every later ReloadConfig and cliApp re-entry sees it,
	// invalid config, including a bad --env value, is fatal, only ClickHouse connectivity is worth waiting for
	cfg := config.GetConfigFromCli(cliCtx)
	log.Debug().Msg("Wait for ClickHouse")
	for {
		ch := clickhouse.NewClickHouse(&cfg.ClickHouse)
		if connErr := ch.Connect(); connErr != nil {
			log.Error().Stack().Err(connErr).Send()
			time.Sleep(5 * time.Second)
			continue
		}
		if closeErr := ch.GetConn().Close(); closeErr != nil {
			log.Warn().Stack().Err(closeErr).Send()
		}
		break
	}
	api := APIServer{
		newCliApp:               newCliApp,
		cliCtx:                  cliCtx,
		configPath:              configPath,
		config:                  cfg,
		restart:                 make(chan struct{}),
		clickhouseBackupVersion: clickhouseBackupVersion,
		metrics:                 metrics.NewAPIMetrics(),
		stop:                    make(chan struct{}),
		casProbeState:           backup.NewCASProbeState(),
	}
	api.metrics.RegisterMetrics()

	log.Info().Msgf("Starting API server %s on %s", api.clickhouseBackupVersion, api.GetConfig().API.ListenAddr)
	sigterm := make(chan os.Signal, 1)
	signal.Notify(sigterm, os.Interrupt, syscall.SIGTERM)
	sighup := make(chan os.Signal, 1)
	signal.Notify(sighup, syscall.SIGHUP)
	if err := api.Restart(); err != nil {
		return err
	}
	if api.GetConfig().API.CompleteResumableAfterRestart {
		go func() {
			if err := api.ResumeOperationsAfterRestart(); err != nil {
				log.Error().Stack().Msgf("ResumeOperationsAfterRestart return error: %v", err)
			}
		}()
	}

	go func() {
		if metricsErr := api.UpdateBackupMetrics(context.Background(), false); metricsErr != nil {
			log.Error().Stack().Err(metricsErr).Msgf("UpdateBackupMetrics return error")
		}
	}()

	if cliCtx.Bool("watch") {
		go api.RunWatch(cliCtx)
	}

	for {
		select {
		case <-api.restart:
			if restartErr := api.Restart(); restartErr != nil {
				log.Error().Msgf("Failed to restarting API server: %v", restartErr)
				continue
			}
			log.Info().Msgf("Reloaded by HTTP")
		case <-sighup:
			if restartErr := api.Restart(); restartErr != nil {
				log.Error().Msgf("Failed to restarting API server: %v", restartErr)
				continue
			}
			log.Info().Msg("Reloaded by SIGHUP")
		case <-sigterm:
			log.Info().Msg("Stopping API server")
			return api.Stop()
		case <-api.stop:
			log.Info().Msg("Stopping API server. Stopped from the inside of the application")
			return api.Stop()
		}
	}
}

func (api *APIServer) GetMetrics() *metrics.APIMetrics {
	return api.metrics
}

func (api *APIServer) RunWatch(cliCtx *cli.Command) {
	log.Info().Msg("Starting API Server in watch mode")
	b := backup.NewBackuper(api.config)
	commandId, _ := status.Current.Start("watch")
	err := b.Watch(cliCtx.String("watch-interval"), cliCtx.String("full-interval"), cliCtx.String("watch-backup-name-template"), cliCtx.StringSlice("schedule"), "*.*", nil, nil, false, cliCtx.Bool("rbac"), cliCtx.Bool("configs"), cliCtx.Bool("named-collections"), false, cliCtx.Bool("watch-delete-source"), cliCtx.Bool("watch-streaming"), api.clickhouseBackupVersion, commandId, api.GetMetrics(), cliCtx)
	api.handleWatchResponse(commandId, err)
}

// Stop cancel all running commands, @todo think about graceful period
func (api *APIServer) Stop() error {
	for _, cmd := range status.Current.CancelAll("canceled during server stop") {
		pidlock.RemovePidFileForCommand(cmd)
	}
	if api.metricsServer != nil {
		_ = api.metricsServer.Close()
	}
	return api.server.Close()
}

func (api *APIServer) Restart() error {
	_, err := api.ReloadConfig(nil, "restart")
	if err != nil {
		return errors.Wrap(err, "Restart ReloadConfig")
	}
	if api.GetConfig().API.CreateIntegrationTables {
		if createErr := api.CreateIntegrationTables(); createErr != nil {
			log.Error().Err(createErr).Send()
		}
	}
	for _, cmd := range status.Current.CancelAll("canceled via API /restart") {
		pidlock.RemovePidFileForCommand(cmd)
	}
	if api.server != nil {
		_ = api.server.Close()
	}
	if api.metricsServer != nil {
		_ = api.metricsServer.Close()
	}
	api.server = api.registerHTTPHandlers()
	api.metricsServer = api.registerMetricsHTTPHandlers()
	api.serve(api.server)
	if api.metricsServer != nil {
		log.Info().Msgf("Starting metrics server on %s", api.metricsServer.Addr)
		api.serve(api.metricsServer)
	}
	return nil
}

// serve - run ListenAndServe or ListenAndServeTLS for srv in background, depends on api.secure
func (api *APIServer) serve(srv *http.Server) {
	if api.GetConfig().API.Secure {
		go func() {
			err := srv.ListenAndServeTLS(api.GetConfig().API.CertificateFile, api.GetConfig().API.PrivateKeyFile)
			if err != nil {
				if errors.Is(err, http.ErrServerClosed) {
					log.Warn().Msgf("ListenAndServeTLS get signal: %s", err.Error())
				} else {
					log.Fatal().Stack().Msgf("ListenAndServeTLS error: %s", err.Error())
				}
			}
		}()
		return
	}

	go func() {
		if err := srv.ListenAndServe(); err != nil {
			if errors.Is(err, http.ErrServerClosed) {
				log.Warn().Msgf("ListenAndServe get signal: %s", err.Error())
			} else {
				log.Fatal().Stack().Msgf("ListenAndServe error: %s", err.Error())
			}
		}
	}()
}

// registerHTTPHandlers - resister API routes
func (api *APIServer) registerHTTPHandlers() *http.Server {
	r := mux.NewRouter()
	r.Use(api.basicAuthMiddleware)
	r.NotFoundHandler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		api.writeError(w, http.StatusNotFound, r.URL.Path, errors.Errorf("%s %s 404 Not Found", r.Method, r.URL.Path))
	})
	r.MethodNotAllowedHandler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		api.writeError(w, http.StatusMethodNotAllowed, r.URL.Path, errors.Errorf("405 Method %s Not Allowed", r.Method))
	})

	r.HandleFunc("/", api.httpRootHandler).Methods("GET", "HEAD")
	r.HandleFunc("/", api.httpRestartHandler).Methods("POST")
	r.HandleFunc("/restart", api.httpRestartHandler).Methods("POST", "GET")
	r.HandleFunc("/backup/version", api.httpVersionHandler).Methods("GET", "HEAD")
	r.HandleFunc("/backup/kill", api.httpKillHandler).Methods("POST", "GET")
	r.HandleFunc("/backup/watch", api.httpWatchHandler).Methods("POST", "GET")
	r.HandleFunc("/backup/tables", api.httpTablesHandler).Methods("GET")
	r.HandleFunc("/backup/tables/all", api.httpTablesHandler).Methods("GET")
	r.HandleFunc("/backup/list", api.httpListHandler).Methods("GET", "HEAD")
	r.HandleFunc("/backup/list/{where}", api.httpListHandler).Methods("GET")
	r.HandleFunc("/backup/create", api.httpCreateHandler).Methods("POST")
	r.HandleFunc("/backup/create_remote", api.httpCreateRemoteHandler).Methods("POST")
	r.HandleFunc("/backup/clean", api.httpCleanHandler).Methods("POST")
	r.HandleFunc("/backup/clean/remote_broken", api.httpCleanRemoteBrokenHandler).Methods("POST")
	r.HandleFunc("/backup/clean/local_broken", api.httpCleanLocalBrokenHandler).Methods("POST")
	r.HandleFunc("/backup/upload/{name}", api.httpUploadHandler).Methods("POST")
	r.HandleFunc("/backup/cas-upload/{name}", api.httpCASUploadHandler).Methods("POST")
	r.HandleFunc("/backup/cas-download/{name}", api.httpCASDownloadHandler).Methods("POST")
	r.HandleFunc("/backup/cas-restore/{name}", api.httpCASRestoreHandler).Methods("POST")
	r.HandleFunc("/backup/cas-delete/{name}", api.httpCASDeleteHandler).Methods("POST")
	r.HandleFunc("/backup/cas-verify/{name}", api.httpCASVerifyHandler).Methods("POST")
	r.HandleFunc("/backup/cas-prune", api.httpCASPruneHandler).Methods("POST")
	r.HandleFunc("/backup/cas-status", api.httpCASStatusHandler).Methods("GET")
	r.HandleFunc("/backup/download/{name}", api.httpDownloadHandler).Methods("POST")
	r.HandleFunc("/backup/rebase/{name}", api.httpRebaseHandler).Methods("POST")
	r.HandleFunc("/backup/rebalance/{name}", api.httpRebalanceHandler).Methods("POST")
	r.HandleFunc("/backup/restore/{name}", api.httpRestoreHandler).Methods("POST")
	r.HandleFunc("/backup/restore_remote/{name}", api.httpRestoreRemoteHandler).Methods("POST")
	r.HandleFunc("/backup/restore_cloud", api.httpRestoreCloudHandler).Methods("POST")
	r.HandleFunc("/backup/delete/{where}/{name}", api.httpDeleteHandler).Methods("POST")
	r.HandleFunc("/backup/status", api.httpStatusHandler).Methods("GET")

	r.HandleFunc("/backup/actions", api.actionsLog).Methods("GET", "HEAD")
	r.HandleFunc("/backup/actions", api.actions).Methods("POST")

	var routes []string
	if err := r.Walk(func(route *mux.Route, router *mux.Router, ancestors []*mux.Route) error {
		t, err := route.GetPathTemplate()
		if err != nil {
			return errors.Wrap(err, "registerHTTPHandlers GetPathTemplate")
		}
		routes = append(routes, t)
		return nil
	}); err != nil {
		log.Error().Msgf("mux.Router.Walk return error: %v", err)
		return nil
	}

	api.routes = routes
	// when api.metrics_listen is set, /metrics is served only by the separate metrics server
	api.registerMetricsHandlers(r, api.GetConfig().API.EnableMetrics && api.GetConfig().API.MetricsListenAddr == "", api.GetConfig().API.EnablePprof)
	srv := &http.Server{
		Addr:    api.GetConfig().API.ListenAddr,
		Handler: r,
	}
	api.setTLSClientCA(srv)
	return srv
}

// registerMetricsHTTPHandlers - separate server for api.metrics_listen, serves only /metrics and /health, without basic auth, TLS the same as api.listen
// returns nil when api.metrics_listen is empty or metrics disabled, https://github.com/Altinity/clickhouse-backup/issues/1680
func (api *APIServer) registerMetricsHTTPHandlers() *http.Server {
	if api.GetConfig().API.MetricsListenAddr == "" || !api.GetConfig().API.EnableMetrics {
		return nil
	}
	r := mux.NewRouter()
	r.NotFoundHandler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		api.writeError(w, http.StatusNotFound, r.URL.Path, errors.Errorf("%s %s 404 Not Found", r.Method, r.URL.Path))
	})
	api.registerMetricsHandlers(r, true, false)
	srv := &http.Server{
		Addr:    api.GetConfig().API.MetricsListenAddr,
		Handler: r,
	}
	api.setTLSClientCA(srv)
	return srv
}

// setTLSClientCA - require client certificates signed by api.ca_cert_file
func (api *APIServer) setTLSClientCA(srv *http.Server) {
	if api.GetConfig().API.CACertFile != "" {
		caCert, err := os.ReadFile(api.GetConfig().API.CACertFile)
		if err != nil {
			log.Fatal().Stack().Msgf("api initialization error %s: %v", api.GetConfig().API.CAKeyFile, err)
		}
		caCertPool := x509.NewCertPool()
		caCertPool.AppendCertsFromPEM(caCert)
		srv.TLSConfig = &tls.Config{
			ClientCAs:  caCertPool,
			ClientAuth: tls.RequireAndVerifyClientCert,
		}
	}
}

func (api *APIServer) basicAuthMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/metrics" {
			log.Info().Msgf("API call %s %s", r.Method, r.URL.Path)
		} else {
			log.Debug().Msgf("API call %s %s", r.Method, r.URL.Path)
		}
		// /health, /metrics and /debug/pprof/* never require api.username/api.password, /metrics and /debug/pprof/* are registered only when enabled
		if r.URL.Path == "/health" || r.URL.Path == "/metrics" || strings.HasPrefix(r.URL.Path, "/debug/pprof/") {
			next.ServeHTTP(w, r)
			return
		}
		user, pass, _ := r.BasicAuth()
		query := r.URL.Query()
		if u, exist := query["user"]; exist {
			user = u[0]
		}
		if p, exist := query["pass"]; exist {
			pass = p[0]
		}
		// one config snapshot, so a concurrent config reload can't mix the old username with the new password
		apiCfg := api.GetConfig().API
		userOK := subtle.ConstantTimeCompare([]byte(user), []byte(apiCfg.Username)) == 1
		passOK := subtle.ConstantTimeCompare([]byte(pass), []byte(apiCfg.Password)) == 1
		if !userOK || !passOK {
			// never log the password, and log only the path, because the query string can carry ?pass=
			log.Warn().Msgf("%s %s Authorization failed for user %q", r.Method, r.URL.Path, user)
			w.Header().Set("WWW-Authenticate", "Basic realm=\"Provide username and password\"")
			w.WriteHeader(http.StatusUnauthorized)
			if _, err := w.Write([]byte("401 Unauthorized\n")); err != nil {
				log.Error().Msgf("RequestWriter.Write return error: %v", err)
			}
			return
		}
		next.ServeHTTP(w, r)
	})
}

type actionsResultsRow struct {
	Status    string `json:"status"`
	Operation string `json:"operation"`
}

// CREATE TABLE system.backup_actions (command String, start DateTime, finish DateTime, status String, error String, operation_id String, result String) ENGINE=URL('http://127.0.0.1:7171/backup/actions?user=user&pass=pass', JSONEachRow)
// INSERT INTO system.backup_actions (command) VALUES ('create backup_name')
// INSERT INTO system.backup_actions (command) VALUES ('upload backup_name')
func (api *APIServer) actions(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		api.writeError(w, http.StatusInternalServerError, "", err)
		return
	}
	if len(body) == 0 {
		api.writeError(w, http.StatusBadRequest, "", errors.New("empty request"))
		return
	}
	lines := bytes.Split(body, []byte("\n"))
	actionsResults := make([]actionsResultsRow, 0)
	for _, line := range lines {
		if len(line) == 0 {
			continue
		}
		row := status.ActionRow{}
		if err := json.Unmarshal(line, &row); err != nil {
			api.writeError(w, http.StatusBadRequest, string(line), err)
			return
		}
		// Parse args from the raw command first so the real (unmasked) --env
		// values are still applied on execution, then redact the command used
		// for logging, async status storage, and API responses so sensitive
		// --env overrides (passwords, keys, tokens) never leak.
		//See https://github.com/Altinity/clickhouse-backup/issues/1429
		args, err := shlex.Split(row.Command)
		if err != nil {
			api.writeError(w, http.StatusBadRequest, "", err)
			return
		}
		row.Command = config.MaskEnvOverrideCommand(row.Command)
		log.Info().Str("version", api.clickhouseBackupVersion).Msgf("/backup/actions call: %s", row.Command)
		command := args[0]
		switch command {
		// watch command can't be run via cli app.Run, need parsing args
		case "watch":
			actionsResults, err = api.actionsWatchHandler(w, row, args, actionsResults)
			if err != nil {
				api.writeError(w, http.StatusInternalServerError, row.Command, err)
				return
			}
		case "clean":
			actionsResults, err = api.actionsCleanHandler(row, args, actionsResults)
			if err != nil {
				api.writeError(w, http.StatusInternalServerError, row.Command, err)
				return
			}
		case "clean_local_broken":
			actionsResults, err = api.actionsCleanLocalBrokenHandler(w, row, command, actionsResults)
			if err != nil {
				api.writeError(w, http.StatusInternalServerError, row.Command, err)
				return
			}
		case "clean_remote_broken":
			actionsResults, err = api.actionsCleanRemoteBrokenHandler(w, row, command, actionsResults)
			if err != nil {
				api.writeError(w, http.StatusInternalServerError, row.Command, err)
				return
			}
		case "kill":
			actionsResults, err = api.actionsKillHandler(row, args, actionsResults)
			if err != nil {
				api.writeError(w, http.StatusInternalServerError, row.Command, err)
				return
			}
		case "create", "restore", "upload", "download", "create_remote", "restore_remote", "restore_cloud", "list", "rebase", "rebalance":
			actionsResults, err = api.actionsAsyncCommandsHandler(command, args, row, actionsResults)
			if err != nil {
				api.writeError(w, http.StatusInternalServerError, row.Command, err)
				return
			}
		case "tables":
			actionsResults, err = api.actionsTablesHandler(row, args, actionsResults)
			if err != nil {
				api.writeError(w, http.StatusInternalServerError, row.Command, err)
				return
			}
		case "delete":
			actionsResults, err = api.actionsDeleteHandler(row, args, actionsResults)
			if err != nil {
				api.writeError(w, http.StatusInternalServerError, row.Command, err)
				return
			}
		case "cas-upload", "cas-download", "cas-restore", "cas-delete", "cas-verify", "cas-prune", "cas-status":
			actionsResults, err = api.actionsCASHandler(command, args, row, actionsResults)
			if err != nil {
				api.writeError(w, http.StatusInternalServerError, row.Command, err)
				return
			}
		default:
			api.writeError(w, http.StatusBadRequest, row.Command, errors.New("unknown command"))
			return
		}
	}
	api.sendJSONEachRow(w, http.StatusOK, actionsResults)
}

func (api *APIServer) actionsDeleteHandler(row status.ActionRow, args []string, actionsResults []actionsResultsRow) ([]actionsResultsRow, error) {
	if !api.GetConfig().API.AllowParallel && status.Current.InProgress() {
		return actionsResults, ErrAPILocked
	}
	commandId, _ := status.Current.Start(row.Command)
	err, _ := api.metrics.ExecuteWithMetrics("delete", 0, func() error {
		return api.newCliApp().Run(context.Background(), append([]string{"clickhouse-backup", "-c", api.configPath, "--command-id", strconv.FormatInt(int64(commandId), 10)}, args...))
	})
	if err == nil {
		// refresh metrics before marking the operation as completed so /metrics observers see consistent state
		if metricsErr := api.UpdateBackupMetrics(context.Background(), args[1] == "local"); metricsErr != nil {
			log.Error().Stack().Err(metricsErr).Msgf("UpdateBackupMetrics return error")
		}
	}
	status.Current.Stop(commandId, err)
	if err != nil {
		return actionsResults, err
	}
	actionsResults = append(actionsResults, actionsResultsRow{
		Status:    "success",
		Operation: row.Command,
	})
	log.Info().Msg("DELETED")
	return actionsResults, nil
}

// actionsTablesHandler runs `tables` synchronously, the INSERT INTO system.backup_actions returns when the JSON of the tables
// is already in the result of the status row. `tables` only reads, so it runs even when another command is in progress,
// https://github.com/Altinity/clickhouse-backup/issues/1688
func (api *APIServer) actionsTablesHandler(row status.ActionRow, args []string, actionsResults []actionsResultsRow) ([]actionsResultsRow, error) {
	commandId, _ := status.Current.Start(row.Command)
	err := api.newCliApp().Run(context.Background(), append([]string{"clickhouse-backup", "-c", api.configPath, "--command-id", strconv.FormatInt(int64(commandId), 10)}, args...))
	status.Current.Stop(commandId, err)
	if err != nil {
		return actionsResults, err
	}
	actionsResults = append(actionsResults, actionsResultsRow{
		Status:    "success",
		Operation: row.Command,
	})
	return actionsResults, nil
}

func (api *APIServer) actionsAsyncCommandsHandler(command string, args []string, row status.ActionRow, actionsResults []actionsResultsRow) ([]actionsResultsRow, error) {
	if !api.GetConfig().API.AllowParallel && status.Current.InProgress() {
		return actionsResults, ErrAPILocked
	}
	skipActions := api.GetConfig().API.IsBackupActionsSkipCommand(command)
	// to avoid race condition between GET /backup/actions and POST /backup/actions
	commandId := status.NotFromAPI
	if !skipActions {
		commandId, _ = status.Current.Start(row.Command)
	}
	go func() {
		err, _ := api.metrics.ExecuteWithMetrics(command, 0, func() error {
			return api.newCliApp().Run(context.Background(), append([]string{"clickhouse-backup", "-c", api.configPath, "--command-id", strconv.FormatInt(int64(commandId), 10)}, args...))
		})
		if err == nil {
			// refresh metrics before marking the operation as completed so /metrics observers see consistent state
			if metricsErr := api.UpdateBackupMetrics(context.Background(), command == "create" || strings.HasPrefix(command, "restore") || command == "download"); metricsErr != nil {
				log.Error().Stack().Err(metricsErr).Msgf("UpdateBackupMetrics return error")
			}
		}
		if !skipActions {
			status.Current.Stop(commandId, err)
		}
		if err != nil {
			log.Error().Stack().Err(err).Msg("API /backup/actions error")
			return
		}
	}()
	actionsResults = append(actionsResults, actionsResultsRow{
		Status:    "acknowledged",
		Operation: row.Command,
	})
	return actionsResults, nil
}

func (api *APIServer) actionsKillHandler(row status.ActionRow, args []string, actionsResults []actionsResultsRow) ([]actionsResultsRow, error) {
	killCommand := ""
	if len(args) > 1 {
		killCommand = args[1]
	}
	commandId, _ := status.Current.Start(row.Command)
	canceledCommand, err := status.Current.Cancel(killCommand, errors.New("canceled from API /backup/actions"))
	defer status.Current.Stop(commandId, err)
	if err != nil {
		return actionsResults, err
	}
	pidlock.RemovePidFileForCommand(canceledCommand)
	actionsResults = append(actionsResults, actionsResultsRow{
		Status:    "success",
		Operation: row.Command,
	})
	return actionsResults, nil
}

// actionsCleanHandler re-enters the CLI so `clean --older-than=24h --all --dry-run` flags are parsed the same way as in the console
func (api *APIServer) actionsCleanHandler(row status.ActionRow, args []string, actionsResults []actionsResultsRow) ([]actionsResultsRow, error) {
	if !api.GetConfig().API.AllowParallel && status.Current.InProgress() {
		log.Warn().Msg(ErrAPILocked.Error())
		return actionsResults, ErrAPILocked
	}
	commandId, _ := status.Current.Start(row.Command)
	err := api.newCliApp().Run(context.Background(), append([]string{"clickhouse-backup", "-c", api.configPath, "--command-id", strconv.FormatInt(int64(commandId), 10)}, args...))
	if err != nil {
		log.Error().Msgf("actions Clean error: %v", err)
		status.Current.Stop(commandId, err)
		return actionsResults, err
	}
	log.Info().Msg("CLEANED")
	if metricsErr := api.UpdateBackupMetrics(context.Background(), true); metricsErr != nil {
		log.Error().Stack().Err(metricsErr).Msgf("UpdateBackupMetrics return error")
	}
	status.Current.Stop(commandId, nil)
	actionsResults = append(actionsResults, actionsResultsRow{
		Status:    "success",
		Operation: row.Command,
	})
	return actionsResults, nil
}

func (api *APIServer) actionsCleanLocalBrokenHandler(w http.ResponseWriter, row status.ActionRow, command string, actionsResults []actionsResultsRow) ([]actionsResultsRow, error) {
	if !api.GetConfig().API.AllowParallel && status.Current.InProgress() {
		log.Warn().Err(ErrAPILocked).Send()
		return actionsResults, ErrAPILocked
	}
	commandId, _ := status.Current.Start(command)
	cfg, err := api.ReloadConfig(w, "clean_local_broken")
	if err != nil {
		status.Current.Stop(commandId, err)
		return actionsResults, err
	}
	b := backup.NewBackuper(cfg)
	err = b.CleanLocalBroken(commandId)
	if err != nil {
		log.Error().Msgf("Clean local broken error: %v", err)
		status.Current.Stop(commandId, err)
		return actionsResults, err
	}
	log.Info().Msg("CLEANED")
	if metricsErr := api.UpdateBackupMetrics(context.Background(), true); metricsErr != nil {
		log.Error().Stack().Err(metricsErr).Msgf("UpdateBackupMetrics return error")
	}
	status.Current.Stop(commandId, nil)
	actionsResults = append(actionsResults, actionsResultsRow{
		Status:    "success",
		Operation: row.Command,
	})
	return actionsResults, nil
}

func (api *APIServer) actionsCleanRemoteBrokenHandler(w http.ResponseWriter, row status.ActionRow, command string, actionsResults []actionsResultsRow) ([]actionsResultsRow, error) {
	if !api.GetConfig().API.AllowParallel && status.Current.InProgress() {
		log.Warn().Err(ErrAPILocked).Send()
		return actionsResults, ErrAPILocked
	}
	commandId, _ := status.Current.Start(command)
	cfg, err := api.ReloadConfig(w, "clean_remote_broken")
	if err != nil {
		status.Current.Stop(commandId, err)
		return actionsResults, err
	}
	b := backup.NewBackuper(cfg)
	err = b.CleanRemoteBroken(commandId, nil)
	if err != nil {
		log.Error().Msgf("Clean remote broken error: %v", err)
		status.Current.Stop(commandId, err)
		return actionsResults, err
	}
	log.Info().Msg("CLEANED")
	if metricsErr := api.UpdateBackupMetrics(context.Background(), false); metricsErr != nil {
		log.Error().Stack().Err(metricsErr).Msgf("UpdateBackupMetrics return error")
	}
	status.Current.Stop(commandId, nil)
	actionsResults = append(actionsResults, actionsResultsRow{
		Status:    "success",
		Operation: row.Command,
	})
	return actionsResults, nil
}

func (api *APIServer) actionsWatchHandler(w http.ResponseWriter, row status.ActionRow, args []string, actionsResults []actionsResultsRow) ([]actionsResultsRow, error) {
	if (!api.GetConfig().API.AllowParallel && status.Current.InProgress()) || status.Current.CheckCommandInProgress(row.Command) {
		log.Warn().Err(ErrAPILocked).Send()
		return actionsResults, ErrAPILocked
	}
	cfg, err := api.ReloadConfig(w, "watch")
	if err != nil {
		return actionsResults, err
	}
	tablePattern := ""
	partitionsToBackup := make([]string, 0)
	skipProjections := make([]string, 0)
	schemaOnly := false
	backupRBAC := false
	backupConfigs := false
	backupNamedCollections := false
	skipCheckPartsColumns := false
	deleteSource := false
	streaming := false
	watchInterval := ""
	fullInterval := ""
	watchBackupNameTemplate := ""
	schedules := make([]string, 0)
	fullCommand := "watch"

	simpleParseArg := func(i int, args []string, paramName string) (bool, string) {
		if strings.HasPrefix(args[i], paramName) {
			if !strings.HasPrefix(args[i], paramName+"=") {
				if i < len(args)-1 && !strings.HasPrefix(args[i+1], "--") {
					return true, strings.ReplaceAll(args[i+1], "\"", "")
				}
				if i < len(args)-1 && strings.HasPrefix(args[i+1], "--") {
					return true, ""
				}
				if i == len(args)-1 {
					return true, ""
				}
			} else {
				return true, strings.ReplaceAll(strings.SplitN(args[i], "=", 2)[1], "\"", "")
			}
		}
		return false, ""
	}
	for i := range args {
		matchParam := false
		// assign only on match, unconditional `param = simpleParseArg(...)` resets the value back to "" on every non-matching arg
		if matchParam, watchIntervalFromArgs := simpleParseArg(i, args, "--watch-interval"); matchParam {
			watchInterval = watchIntervalFromArgs
			fullCommand = fmt.Sprintf("%s --watch-interval=\"%s\"", fullCommand, watchInterval)
		}
		if matchParam, fullIntervalFromArgs := simpleParseArg(i, args, "--full-interval"); matchParam {
			fullInterval = fullIntervalFromArgs
			fullCommand = fmt.Sprintf("%s --full-interval=\"%s\"", fullCommand, fullInterval)
		}
		if matchParam, watchBackupNameTemplateFromArgs := simpleParseArg(i, args, "--watch-backup-name-template"); matchParam {
			watchBackupNameTemplate = watchBackupNameTemplateFromArgs
			fullCommand = fmt.Sprintf("%s --watch-backup-name-template=\"%s\"", fullCommand, watchBackupNameTemplate)
		}
		if matchParam, scheduleFromArgs := simpleParseArg(i, args, "--schedule"); matchParam {
			schedules = append(schedules, scheduleFromArgs)
			fullCommand = fmt.Sprintf("%s --schedule=\"%s\"", fullCommand, scheduleFromArgs)
		}
		if matchParam, tablePatternFromArgs := simpleParseArg(i, args, "--tables"); matchParam {
			tablePattern = tablePatternFromArgs
			fullCommand = fmt.Sprintf("%s --tables=\"%s\"", fullCommand, tablePattern)
		}
		if matchParam, partitions := simpleParseArg(i, args, "--partitions"); matchParam {
			partitionsToBackup = append(partitionsToBackup, partitions)
			fullCommand = fmt.Sprintf("%s --partitions=\"%s\"", fullCommand, partitions)
		}
		if matchParam, _ = simpleParseArg(i, args, "--schema"); matchParam {
			schemaOnly = true
			fullCommand = fmt.Sprintf("%s --schema", fullCommand)
		}
		if matchParam, _ = simpleParseArg(i, args, "--rbac"); matchParam {
			backupRBAC = true
			fullCommand = fmt.Sprintf("%s --rbac", fullCommand)
		}
		if matchParam, _ = simpleParseArg(i, args, "--configs"); matchParam {
			backupConfigs = true
			fullCommand = fmt.Sprintf("%s --configs", fullCommand)
		}
		if matchParam, _ = simpleParseArg(i, args, "--named-collections"); matchParam {
			backupNamedCollections = true
			fullCommand = fmt.Sprintf("%s --named-collections", fullCommand)
		}
		if matchParam, _ = simpleParseArg(i, args, "--skip-check-parts-columns"); matchParam {
			skipCheckPartsColumns = true
			fullCommand = fmt.Sprintf("%s --skip-check-parts-columns", fullCommand)
		}
		if matchParam, _ = simpleParseArg(i, args, "--delete-source"); matchParam {
			deleteSource = true
			fullCommand = fmt.Sprintf("%s --delete-source", fullCommand)
		}
		if matchParam, _ = simpleParseArg(i, args, "--streaming"); matchParam {
			streaming = true
			fullCommand = fmt.Sprintf("%s --streaming", fullCommand)
		}
		if matchParam, skipProjectionsFromArgs := simpleParseArg(i, args, "--skip-projections"); matchParam {
			skipProjections = append(skipProjections, skipProjectionsFromArgs)
			fullCommand = fmt.Sprintf("%s --skip-projections=%s", fullCommand, skipProjectionsFromArgs)
		}
	}

	commandId, _ := status.Current.Start(fullCommand)
	go func() {
		b := backup.NewBackuper(cfg)
		err := b.Watch(watchInterval, fullInterval, watchBackupNameTemplate, schedules, tablePattern, partitionsToBackup, skipProjections, schemaOnly, backupRBAC, backupConfigs, backupNamedCollections, skipCheckPartsColumns, deleteSource, streaming, api.clickhouseBackupVersion, commandId, api.GetMetrics(), api.cliCtx)
		api.handleWatchResponse(commandId, err)
	}()

	actionsResults = append(actionsResults, actionsResultsRow{
		Status:    "acknowledged",
		Operation: row.Command,
	})
	return actionsResults, nil
}

func (api *APIServer) handleWatchResponse(watchCommandId int, err error) {
	status.Current.Stop(watchCommandId, err)
	if err != nil {
		log.Error().Stack().Err(err).Msg("Watch error")
	}
	if api.GetConfig().API.WatchIsMainProcess {
		// Do not stop server if 'watch' was canceled by the user command
		if errors.Is(err, context.Canceled) {
			return
		}
		log.Info().Msg("Stopping server since watch command is stopped")
		api.stop <- struct{}{}
	}
}

func (api *APIServer) actionsLog(w http.ResponseWriter, r *http.Request) {
	var last int64
	var err error
	if r.Method == http.MethodHead {
		api.sendJSONEachRow(w, http.StatusOK, "")
		return
	}
	q := r.URL.Query()
	if q.Get("last") != "" {
		last, err = strconv.ParseInt(q.Get("last"), 10, 16)
		if err != nil {
			log.Warn().Err(err).Send()
			api.writeError(w, http.StatusInternalServerError, "actions", err)
			return
		}
	}
	api.sendJSONEachRow(w, http.StatusOK, status.Current.GetStatus(false, q.Get("filter"), int(last)))
}

// httpRootHandler - display API index
func (api *APIServer) httpRootHandler(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=UTF-8")
	w.Header().Set("Cache-Control", "no-store, no-cache, must-revalidate")
	w.Header().Set("Pragma", "no-cache")

	_, _ = fmt.Fprintf(w, "Version: %s\nDocumentation: https://github.com/Altinity/clickhouse-backup#api\n", api.clickhouseBackupVersion)
	for _, r := range api.routes {
		_, _ = fmt.Fprintln(w, r)
	}
}

// httpRestartHandler - restart API server
func (api *APIServer) httpRestartHandler(w http.ResponseWriter, _ *http.Request) {
	api.sendJSONEachRow(w, http.StatusCreated, struct {
		Status    string `json:"status"`
		Operation string `json:"operation"`
	}{
		Status:    "acknowledged",
		Operation: "restart",
	})
	defer func() {
		api.restart <- struct{}{}
	}()
}

// httpVersionHandler
func (api *APIServer) httpVersionHandler(w http.ResponseWriter, _ *http.Request) {
	api.sendJSONEachRow(w, http.StatusOK, struct {
		Version string `json:"version"`
	}{
		Version: api.clickhouseBackupVersion,
	})
}

// httpKillHandler - kill selected command if it InProgress
func (api *APIServer) httpKillHandler(w http.ResponseWriter, r *http.Request) {
	var (
		err             error
		canceledCommand string
	)
	command, exists := r.URL.Query()["command"]
	if exists && len(command) > 0 {
		canceledCommand, err = status.Current.Cancel(command[0], errors.New("canceled from API /backup/kill"))
	} else {
		canceledCommand, err = status.Current.Cancel("", errors.New("canceled from API /backup/kill"))
	}
	if err != nil {
		api.sendJSONEachRow(w, http.StatusInternalServerError, struct {
			Status    string `json:"status"`
			Operation string `json:"operation"`
			Error     string `json:"error"`
		}{
			Status:    "error",
			Operation: "kill",
			Error:     err.Error(),
		})
		return
	}
	pidlock.RemovePidFileForCommand(canceledCommand)
	api.sendJSONEachRow(w, http.StatusOK, struct {
		Status    string `json:"status"`
		Operation string `json:"operation"`
		Command   string `json:"command"`
	}{
		Status:    "success",
		Operation: "kill",
		Command:   canceledCommand,
	})
}

// httpTablesHandler - display list of tables.
// Query parameters:
//   - table            - filter by db.table glob pattern (comma-separated)
//   - remote_backup    - list tables from a remote backup (per-table size and parts)
//   - local_backup     - list tables from a local backup (per-table size and parts), no live ClickHouse query needed
//   - list_parts (alias parts) - also attach every physical part (name, partition_id, and against the live
//     server also size) per table; works standalone against the live server or local_backup/remote_backup alike
//   - partitions (alias list_partitions) - also attach the distinct partitions (partition_id, partition, parts
//     count, size) per table, aggregated from parts; independent of list_parts, works the same way
//
// Against local_backup/remote_backup, partition_id is derived from each part's name (the `_`-delimited
// prefix), so the human-readable partition value and per-partition/per-part size aren't available there.
//
// /backup/tables/all also returns tables that match skip_tables.
func (api *APIServer) httpTablesHandler(w http.ResponseWriter, r *http.Request) {
	cfg, err := api.ReloadConfig(w, "tables")
	if err != nil {
		return
	}
	b := backup.NewBackuper(cfg)
	q := r.URL.Query()
	tablePattern := q.Get("table")
	printAll := r.URL.Path == "/backup/tables/all"
	listParts := boolQueryParameter(q, "list_parts", "parts")
	listPartitions := boolQueryParameter(q, "partitions", "list_partitions")

	// https://github.com/Altinity/clickhouse-backup/issues/1388
	if localBackup, exists := api.getQueryParameter(q, "local_backup"); exists {
		rows, err := b.GetTableRowsForLocalBackup(context.Background(), localBackup, tablePattern, printAll, listParts, listPartitions)
		if err != nil {
			api.writeError(w, http.StatusInternalServerError, "tables", err)
			return
		}
		api.sendJSONEachRow(w, http.StatusOK, rows)
		return
	}
	if remoteBackup, exists := api.getQueryParameter(q, "remote_backup"); exists {
		rows, err := b.GetTableRowsForRemoteBackup(context.Background(), remoteBackup, tablePattern, printAll, listParts, listPartitions)
		if err != nil {
			api.writeError(w, http.StatusInternalServerError, "tables", err)
			return
		}
		api.sendJSONEachRow(w, http.StatusOK, rows)
		return
	}
	if listParts || listPartitions {
		rows, err := b.GetTableRowsForLive(context.Background(), tablePattern, printAll, listParts, listPartitions)
		if err != nil {
			api.writeError(w, http.StatusInternalServerError, "tables", err)
			return
		}
		api.sendJSONEachRow(w, http.StatusOK, rows)
		return
	}
	tables, err := b.GetTables(context.Background(), tablePattern)
	if err != nil {
		api.writeError(w, http.StatusInternalServerError, "tables", err)
		return
	}
	if printAll {
		api.sendJSONEachRow(w, http.StatusOK, tables)
		return
	}
	tables = api.getTablesWithSkip(tables)
	api.sendJSONEachRow(w, http.StatusOK, tables)
}

func (api *APIServer) getTablesWithSkip(tables []clickhouse.Table) []clickhouse.Table {
	showCounts := 0
	for _, t := range tables {
		if !t.Skip {
			showCounts++
		}
	}
	showTables := make([]clickhouse.Table, showCounts)
	showCounts = 0
	for _, t := range tables {
		if !t.Skip {
			showTables[showCounts] = t
			showCounts++
		}
	}
	return showTables
}

// httpListHandler - display list of all backups stored locally and remotely, could run in parallel independent of allow_parallel=true
// CREATE TABLE system.backup_list (name String, created DateTime, size Int64, location String, desc String) ENGINE=URL('http://127.0.0.1:7171/backup/list?user=user&pass=pass', JSONEachRow)
// SELECT * FROM system.backup_list
func (api *APIServer) httpListHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodHead {
		api.sendJSONEachRow(w, http.StatusOK, "")
		return
	}

	type casListSummary struct {
		UploadedAt string `json:"uploaded_at,omitempty"`
	}
	type backupJSON struct {
		Name                string          `json:"name"`
		Kind                string          `json:"kind,omitempty"` // "v1" or "cas"; omitted on legacy clients for back-compat
		Created             string          `json:"created"`
		Size                uint64          `json:"size,omitempty"`
		DataSize            uint64          `json:"data_size,omitempty"`
		ObjectDiskSize      uint64          `json:"object_disk_size,omitempty"`
		MetadataSize        uint64          `json:"metadata_size"`
		RBACSize            uint64          `json:"rbac_size,omitempty"`
		ConfigSize          uint64          `json:"config_size,omitempty"`
		NamedCollectionSize uint64          `json:"named_collection_size,omitempty"`
		CompressedSize      uint64          `json:"compressed_size,omitempty"`
		Location            string          `json:"location"`
		RequiredBackup      string          `json:"required"`
		Desc                string          `json:"desc"`
		CAS                 *casListSummary `json:"cas,omitempty"`
	}
	backupsJSON := make([]backupJSON, 0)
	cfg, err := api.ReloadConfig(w, "list")
	if err != nil {
		api.writeError(w, http.StatusInternalServerError, "list", err)
		return
	}
	vars := mux.Vars(r)
	where, wherePresent := vars["where"]
	fullCommand := "list"
	if wherePresent {
		fullCommand += " " + where
	}
	skipActions := cfg.API.IsBackupActionsSkipCommand("list")
	var commandId int
	var ctx context.Context
	if skipActions {
		commandId = status.NotFromAPI
		ctx = context.Background()
	} else {
		commandId, ctx = status.Current.Start(fullCommand)
	}
	stopStatus := func(err error) {
		if !skipActions {
			status.Current.Stop(commandId, err)
		}
	}
	b := backup.NewBackuper(cfg)
	if where == "local" || !wherePresent {
		var localBackups []backup.LocalBackup
		localBackups, _, err = b.GetLocalBackups(ctx, nil)
		if err != nil && !os.IsNotExist(err) {
			stopStatus(err)
			api.writeError(w, http.StatusInternalServerError, "list", err)
			return
		}
		for _, item := range localBackups {
			description := item.DataFormat
			if item.Broken != "" {
				description = item.Broken
			}
			if item.Tags != "" {
				if description != "" {
					description += ", "
				}
				description += item.Tags
			}
			backupsJSON = append(backupsJSON, backupJSON{
				Name: item.BackupName,
				// Kind omitted for v1 entries (omitempty) so legacy ClickHouse
				// integration tables that don't set input_format_skip_unknown_fields
				// (CH < 21.1) keep parsing /backup/list output.
				Created:             item.CreationDate.In(time.Local).Format(common.TimeFormat),
				Size:                item.GetFullSize(),
				DataSize:            item.DataSize,
				ObjectDiskSize:      item.ObjectDiskSize,
				MetadataSize:        item.MetadataSize,
				RBACSize:            item.RBACSize,
				ConfigSize:          item.ConfigSize,
				NamedCollectionSize: item.NamedCollectionsSize,
				CompressedSize:      item.CompressedSize,
				Location:            "local",
				RequiredBackup:      item.RequiredBackup,
				Desc:                description,
			})
		}
		api.metrics.NumberBackupsLocal.Set(float64(len(localBackups)))
	}
	if cfg.General.RemoteStorage != "none" && (where == "remote" || !wherePresent) {
		brokenBackups := 0
		remoteBackups, listErr := b.GetRemoteBackups(ctx, true)
		if listErr != nil {
			stopStatus(listErr)
			api.writeError(w, http.StatusInternalServerError, "list", listErr)
			return
		}
		for i, item := range remoteBackups {
			description := item.DataFormat
			if item.Broken != "" {
				description = item.Broken
				brokenBackups++
			}
			if item.Tags != "" {
				if description != "" {
					description += ", "
				}
				description += item.Tags
			}
			fullSize := item.GetFullSize()
			backupsJSON = append(backupsJSON, backupJSON{
				Name: item.BackupName,
				// Kind omitted for v1 entries (omitempty) so legacy ClickHouse
				// integration tables that don't set input_format_skip_unknown_fields
				// (CH < 21.1) keep parsing /backup/list output.
				Created:             item.CreationDate.In(time.Local).Format(common.TimeFormat),
				Size:                fullSize,
				DataSize:            item.DataSize,
				ObjectDiskSize:      item.ObjectDiskSize,
				MetadataSize:        item.MetadataSize,
				RBACSize:            item.RBACSize,
				ConfigSize:          item.ConfigSize,
				NamedCollectionSize: item.NamedCollectionsSize,
				CompressedSize:      item.CompressedSize,
				Location:            "remote",
				RequiredBackup:      item.RequiredBackup,
				Desc:                description,
			})
			if i == len(remoteBackups)-1 {
				api.metrics.LastBackupSizeRemote.Set(float64(fullSize))
			}
		}
		api.metrics.NumberBackupsRemoteBroken.Set(float64(brokenBackups))
		api.metrics.NumberBackupsRemote.Set(float64(len(remoteBackups)))
	}
	// Merge CAS backups into the list when CAS is enabled and remote storage is
	// configured. Failures are logged and swallowed so that a CAS-side error
	// never prevents the v1 list from being returned.
	if cfg.CAS.Enabled && cfg.General.RemoteStorage != "none" && (where == "remote" || !wherePresent) {
		casB := backup.NewBackuper(cfg)
		for _, item := range casB.CollectRemoteCASBackups(ctx) {
			uploadedAt := item.CreationDate.In(time.Local).Format(common.TimeFormat)
			backupsJSON = append(backupsJSON, backupJSON{
				Name:     item.BackupName,
				Kind:     "cas",
				Created:  uploadedAt,
				Location: "remote",
				Desc:     item.Description,
				CAS: &casListSummary{
					UploadedAt: uploadedAt,
				},
			})
		}
	}
	api.sendJSONEachRow(w, http.StatusOK, backupsJSON)
	stopStatus(nil)
}

// sendDryRunReport - respond with the report calculated by a `dry-run` request, https://github.com/Altinity/clickhouse-backup/issues/1012
func (api *APIServer) sendDryRunReport(w http.ResponseWriter, operation string, b *backup.Backuper, err error) {
	if err != nil {
		log.Error().Msgf("API /backup/%s --dry-run error: %v", operation, err)
		api.writeError(w, http.StatusInternalServerError, operation, err)
		return
	}
	if b.DryRunResult == nil {
		api.writeError(w, http.StatusInternalServerError, operation, errors.Errorf("%s --dry-run returns empty report", operation))
		return
	}
	api.sendJSONEachRow(w, http.StatusOK, b.DryRunResult)
}

// httpCreateHandler - create a backup
func (api *APIServer) httpCreateHandler(w http.ResponseWriter, r *http.Request) {
	// dry-run has no side effects, so it doesn't respect API.AllowParallel
	_, dryRun := api.getQueryParameter(r.URL.Query(), "dry-run")
	if !dryRun && !api.GetConfig().API.AllowParallel && status.Current.InProgress() {
		log.Warn().Err(ErrAPILocked).Send()
		api.writeError(w, http.StatusLocked, "create", ErrAPILocked)
		return
	}
	cfg, err := api.ReloadConfig(w, "create")
	if err != nil {
		return
	}
	tablePattern := ""
	diffFromRemote := ""
	partitionsToBackup := make([]string, 0)
	backupName := backup.NewBackupName()
	schemaOnly := false
	createRBAC := false
	rbacOnly := false
	createConfigs := false
	configsOnly := false
	createNamedCollections := false
	namedCollectionsOnly := false
	checkPartsColumns := true
	skipProjections := make([]string, 0)
	resume := false
	fullCommand := "create"
	query := r.URL.Query()
	operationId, _ := uuid.NewUUID()

	if tp, exist := query["table"]; exist {
		tablePattern = tp[0]
		fullCommand = fmt.Sprintf("%s --tables=\"%s\"", fullCommand, tablePattern)
	}
	if baseBackup, exists := api.getQueryParameter(query, "diff-from-remote"); exists {
		diffFromRemote = baseBackup
	}
	if partitions, exist := query["partitions"]; exist {
		partitionsToBackup = append(partitionsToBackup, partitions...)
		fullCommand = fmt.Sprintf("%s --partitions=\"%s\"", fullCommand, strings.Join(partitions, "\" --partitions=\""))
	}
	if _, exist := query["schema"]; exist {
		schemaOnly = true
		fullCommand += " --schema"
	}
	if _, exist := query["rbac"]; exist {
		createRBAC = true
		fullCommand += " --rbac"
	}
	if _, exist := api.getQueryParameter(query, "rbac-only"); exist {
		rbacOnly = true
		fullCommand += " --rbac-only"
	}
	if _, exist := query["configs"]; exist {
		createConfigs = true
		fullCommand += " --configs"
	}
	if _, exist := api.getQueryParameter(query, "configs-only"); exist {
		configsOnly = true
		fullCommand += " --configs-only"
	}
	if _, exist := api.getQueryParameter(query, "named-collections"); exist {
		createNamedCollections = true
		fullCommand += " --named-collections"
	}
	if _, exist := api.getQueryParameter(query, "named-collections-only"); exist {
		namedCollectionsOnly = true
		fullCommand += " --named-collections-only"
	}

	if _, exist := api.getQueryParameter(query, "skip-check-parts-columns"); exist {
		checkPartsColumns = true
		fullCommand += " --skip-check-parts-columns"
	}

	if skipProjectionsFromQuery, exist := api.getQueryParameter(query, "skip-projections"); exist {
		skipProjections = append(skipProjections, skipProjectionsFromQuery)
		fullCommand += " --skip-projections=" + strings.Join(skipProjections, ",")
	}

	if _, exist := query["resume"]; exist {
		resume = true
		fullCommand += " --resume"
	}

	embeddedOnClusterWorker := false
	if _, exist := api.getQueryParameter(query, "embedded-on-cluster-worker"); exist {
		embeddedOnClusterWorker = true
		fullCommand += " --embedded-on-cluster-worker"
	}
	if dryRun {
		fullCommand += " --dry-run"
	}

	if name, exist := query["name"]; exist {
		backupName = utils.CleanBackupNameRE.ReplaceAllString(name[0], "")
		fullCommand = fmt.Sprintf("%s %s", fullCommand, backupName)
	}

	callback, err := parseCallback(query, cfg.General.CallbackURL, cfg.General.CallbackTimeoutDuration)
	if err != nil {
		log.Error().Err(err).Send()
		api.writeError(w, http.StatusBadRequest, "create", err)
		return
	}

	// dry-run runs synchronously and returns the report in the response body
	if dryRun {
		commandId, _ := status.Current.Start(fullCommand)
		b := backup.NewBackuper(cfg)
		b.EmbeddedOnClusterWorker = embeddedOnClusterWorker
		b.DryRun = true
		err = b.CreateBackup(backupName, diffFromRemote, tablePattern, partitionsToBackup, schemaOnly, createRBAC, rbacOnly, createConfigs, configsOnly, createNamedCollections, namedCollectionsOnly, checkPartsColumns, skipProjections, resume, api.clickhouseBackupVersion, commandId)
		status.Current.SetResult(commandId, b.DryRunResult.JSONString())
		status.Current.Stop(commandId, err)
		api.sendDryRunReport(w, "create", b, err)
		return
	}

	commandId, _ := status.Current.StartWithCallback(fullCommand, operationId.String(), callback)
	go func() {
		err, _ := api.metrics.ExecuteWithMetrics("create", 0, func() error {
			b := backup.NewBackuper(cfg)
			b.EmbeddedOnClusterWorker = embeddedOnClusterWorker
			return b.CreateBackup(backupName, diffFromRemote, tablePattern, partitionsToBackup, schemaOnly, createRBAC, rbacOnly, createConfigs, configsOnly, createNamedCollections, namedCollectionsOnly, checkPartsColumns, skipProjections, resume, api.clickhouseBackupVersion, commandId)
		})
		if err != nil {
			log.Error().Msgf("API /backup/create error: %v", err)
			status.Current.Stop(commandId, err)
			return
		}
		if metricsErr := api.UpdateBackupMetrics(context.Background(), true); metricsErr != nil {
			log.Error().Stack().Err(metricsErr).Msgf("UpdateBackupMetrics return error")
		}

		status.Current.Stop(commandId, nil)
	}()
	api.sendJSONEachRow(w, http.StatusCreated, struct {
		Status      string `json:"status"`
		Operation   string `json:"operation"`
		BackupName  string `json:"backup_name"`
		OperationId string `json:"operation_id"`
	}{
		Status:      "acknowledged",
		Operation:   "create",
		BackupName:  backupName,
		OperationId: operationId.String(),
	})
}

// httpCreateRemoteHandler - create and upload a backup
func (api *APIServer) httpCreateRemoteHandler(w http.ResponseWriter, r *http.Request) {
	// dry-run has no side effects, so it doesn't respect API.AllowParallel
	_, dryRun := api.getQueryParameter(r.URL.Query(), "dry-run")
	if !dryRun && !api.GetConfig().API.AllowParallel && status.Current.InProgress() {
		log.Warn().Err(ErrAPILocked).Send()
		api.writeError(w, http.StatusLocked, "create_remote", ErrAPILocked)
		return
	}
	cfg, err := api.ReloadConfig(w, "create_remote")
	if err != nil {
		return
	}
	tablePattern := ""
	diffFrom := ""
	diffFromRemote := ""
	partitionsToBackup := make([]string, 0)
	backupName := backup.NewBackupName()
	schemaOnly := false
	backupRBAC := false
	rbacOnly := false
	backupConfigs := false
	configsOnly := false
	backupNamedCollections := false
	namedCollectionsOnly := false
	skipCheckPartsColumns := false
	skipProjections := make([]string, 0)
	deleteSource := false
	resume := false
	streaming := false
	fullCommand := "create_remote"
	query := r.URL.Query()
	operationId, _ := uuid.NewUUID()

	if tp, exist := query["table"]; exist {
		tablePattern = tp[0]
		fullCommand = fmt.Sprintf("%s --tables=\"%s\"", fullCommand, tablePattern)
	}
	if df, exist := api.getQueryParameter(query, "diff-from"); exist {
		diffFrom = df
		fullCommand = fmt.Sprintf("%s --diff-from=\"%s\"", fullCommand, diffFrom)
	}
	if baseBackup, exists := api.getQueryParameter(query, "diff-from-remote"); exists {
		diffFromRemote = baseBackup
		fullCommand = fmt.Sprintf("%s --diff-from-remote=\"%s\"", fullCommand, diffFromRemote)
	}
	if partitions, exist := query["partitions"]; exist {
		partitionsToBackup = append(partitionsToBackup, partitions...)
		fullCommand = fmt.Sprintf("%s --partitions=\"%s\"", fullCommand, strings.Join(partitions, "\" --partitions=\""))
	}
	if _, exist := query["schema"]; exist {
		schemaOnly = true
		fullCommand += " --schema"
	}
	if _, exist := query["rbac"]; exist {
		backupRBAC = true
		fullCommand += " --rbac"
	}
	if _, exist := api.getQueryParameter(query, "rbac-only"); exist {
		rbacOnly = true
		fullCommand += " --rbac-only"
	}
	if _, exist := query["configs"]; exist {
		backupConfigs = true
		fullCommand += " --configs"
	}
	if _, exist := api.getQueryParameter(query, "configs-only"); exist {
		configsOnly = true
		fullCommand += " --configs-only"
	}
	if _, exist := api.getQueryParameter(query, "named-collections"); exist {
		backupNamedCollections = true
		fullCommand += " --named-collections"
	}
	if _, exist := api.getQueryParameter(query, "named-collections-only"); exist {
		namedCollectionsOnly = true
		fullCommand += " --named-collections-only"
	}

	if _, exist := api.getQueryParameter(query, "skip-check-parts-columns"); exist {
		skipCheckPartsColumns = true
		fullCommand += " --skip-check-parts-columns"
	}

	if skipProjectionsFromQuery, exist := api.getQueryParameter(query, "skip-projections"); exist {
		skipProjections = append(skipProjections, skipProjectionsFromQuery)
		fullCommand += " --skip-projections=" + strings.Join(skipProjections, ",")
	}
	if _, exist := api.getQueryParameter(query, "delete-source"); exist {
		deleteSource = true
		fullCommand += " --delete-source"
	}
	if _, exist := query["resume"]; exist {
		resume = true
		fullCommand += " --resume"
	}
	if _, exist := query["streaming"]; exist {
		streaming = true
		fullCommand += " --streaming"
	}
	embeddedOnClusterWorker := false
	if _, exist := api.getQueryParameter(query, "embedded-on-cluster-worker"); exist {
		embeddedOnClusterWorker = true
		fullCommand += " --embedded-on-cluster-worker"
	}
	if dryRun {
		fullCommand += " --dry-run"
	}
	if name, exist := query["name"]; exist {
		backupName = utils.CleanBackupNameRE.ReplaceAllString(name[0], "")
		fullCommand = fmt.Sprintf("%s %s", fullCommand, backupName)
	}

	callback, err := parseCallback(query, cfg.General.CallbackURL, cfg.General.CallbackTimeoutDuration)
	if err != nil {
		log.Error().Err(err).Send()
		api.writeError(w, http.StatusBadRequest, "create_remote", err)
		return
	}

	// dry-run runs synchronously and returns the report in the response body
	if dryRun {
		commandId, _ := status.Current.Start(fullCommand)
		b := backup.NewBackuper(cfg)
		b.EmbeddedOnClusterWorker = embeddedOnClusterWorker
		b.DryRun = true
		err = b.CreateToRemote(backupName, deleteSource, diffFrom, diffFromRemote, tablePattern, partitionsToBackup, skipProjections, schemaOnly, backupRBAC, rbacOnly, backupConfigs, configsOnly, backupNamedCollections, namedCollectionsOnly, skipCheckPartsColumns, resume, streaming, api.clickhouseBackupVersion, commandId)
		status.Current.SetResult(commandId, b.DryRunResult.JSONString())
		status.Current.Stop(commandId, err)
		api.sendDryRunReport(w, "create_remote", b, err)
		return
	}

	commandId, _ := status.Current.StartWithCallback(fullCommand, operationId.String(), callback)
	go func() {
		err, _ := api.metrics.ExecuteWithMetrics("create_remote", 0, func() error {
			b := backup.NewBackuper(cfg)
			b.EmbeddedOnClusterWorker = embeddedOnClusterWorker
			return b.CreateToRemote(backupName, deleteSource, diffFrom, diffFromRemote, tablePattern, partitionsToBackup, skipProjections, schemaOnly, backupRBAC, rbacOnly, backupConfigs, configsOnly, backupNamedCollections, namedCollectionsOnly, skipCheckPartsColumns, resume, streaming, api.clickhouseBackupVersion, commandId)
		})
		if err != nil {
			log.Error().Msgf("API /backup/create_remote error: %v", err)
			status.Current.Stop(commandId, err)
			return
		}
		if metricsErr := api.UpdateBackupMetrics(context.Background(), false); metricsErr != nil {
			log.Error().Stack().Err(metricsErr).Msgf("UpdateBackupMetrics return error")
		}

		status.Current.Stop(commandId, nil)
	}()
	api.sendJSONEachRow(w, http.StatusCreated, struct {
		Status      string `json:"status"`
		Operation   string `json:"operation"`
		BackupName  string `json:"backup_name"`
		OperationId string `json:"operation_id"`
	}{
		Status:      "acknowledged",
		Operation:   "create_remote",
		BackupName:  backupName,
		OperationId: operationId.String(),
	})
}

// httpWatchHandler - run watch command go routine, can't run the same watch command twice
func (api *APIServer) httpWatchHandler(w http.ResponseWriter, r *http.Request) {
	if !api.GetConfig().API.AllowParallel && status.Current.InProgress() {
		log.Warn().Err(ErrAPILocked).Send()
		api.writeError(w, http.StatusLocked, "watch", ErrAPILocked)
		return
	}
	cfg, err := api.ReloadConfig(w, "watch")
	if err != nil {
		return
	}
	tablePattern := ""
	partitionsToBackup := make([]string, 0)
	skipProjections := make([]string, 0)
	schemaOnly := false
	backupRBAC := false
	backupConfigs := false
	backupNamedCollections := false
	skipCheckPartsColumns := false
	deleteSource := false
	streaming := false
	watchInterval := ""
	fullInterval := ""
	watchBackupNameTemplate := ""
	schedules := make([]string, 0)
	fullCommand := "watch"
	query := r.URL.Query()
	if interval, exist := api.getQueryParameter(query, "watch_interval"); exist {
		watchInterval = interval
		fullCommand = fmt.Sprintf("%s --watch-interval=\"%s\"", fullCommand, watchInterval)
	}
	if interval, exist := api.getQueryParameter(query, "full_interval"); exist {
		fullInterval = interval
		fullCommand = fmt.Sprintf("%s --full-interval=\"%s\"", fullCommand, fullInterval)
	}
	if template, exist := api.getQueryParameter(query, "watch_backup_name_template"); exist {
		watchBackupNameTemplate = template
		fullCommand = fmt.Sprintf("%s --watch-backup-name-template=\"%s\"", fullCommand, watchBackupNameTemplate)
	}
	if scheduleParams, exist := query["schedule"]; exist {
		schedules = append(schedules, scheduleParams...)
		fullCommand = fmt.Sprintf("%s --schedule=\"%s\"", fullCommand, strings.Join(scheduleParams, "\" --schedule=\""))
	}
	if tp, exist := query["table"]; exist {
		tablePattern = tp[0]
		fullCommand = fmt.Sprintf("%s --tables=\"%s\"", fullCommand, tablePattern)
	}
	if partitions, exist := query["partitions"]; exist {
		partitionsToBackup = append(partitionsToBackup, partitions...)
		fullCommand = fmt.Sprintf("%s --partitions=\"%s\"", fullCommand, strings.Join(partitions, "\" --partitions=\""))
	}
	if schema, exist := query["schema"]; exist {
		schemaOnly, _ = strconv.ParseBool(schema[0])
		if schemaOnly {
			fullCommand = fmt.Sprintf("%s --schema", fullCommand)
		}
	}
	if rbac, exist := query["rbac"]; exist {
		backupRBAC, _ = strconv.ParseBool(rbac[0])
		if backupRBAC {
			fullCommand = fmt.Sprintf("%s --rbac", fullCommand)
		}
	}
	if configs, exist := query["configs"]; exist {
		backupConfigs, _ = strconv.ParseBool(configs[0])
		if backupConfigs {
			fullCommand = fmt.Sprintf("%s --configs", fullCommand)
		}
	}
	if namedCollections, exist := api.getQueryParameter(query, "named-collections"); exist {
		backupNamedCollections, _ = strconv.ParseBool(namedCollections)
		if backupNamedCollections {
			fullCommand = fmt.Sprintf("%s --named-collections", fullCommand)
		}
	}
	if _, exist := api.getQueryParameter(query, "skip_check_parts_columns"); exist {
		skipCheckPartsColumns = true
		fullCommand = fmt.Sprintf("%s --skip-check-parts-columns", fullCommand)
	}
	if _, exist := api.getQueryParameter(query, "delete_source"); exist {
		deleteSource = true
		fullCommand = fmt.Sprintf("%s --delete-source", fullCommand)
	}
	if _, exist := api.getQueryParameter(query, "streaming"); exist {
		streaming = true
		fullCommand = fmt.Sprintf("%s --streaming", fullCommand)
	}
	if skipProjectionsFromQuery, exist := api.getQueryParameter(query, "skip_projections"); exist {
		skipProjections = append(skipProjections, skipProjectionsFromQuery)
		fullCommand = fmt.Sprintf("%s --skip-projections=%s", fullCommand, skipProjectionsFromQuery)
	}

	if status.Current.CheckCommandInProgress(fullCommand) {
		log.Warn().Msgf("%s error: %v", fullCommand, ErrAPILocked)
		api.writeError(w, http.StatusLocked, "watch", ErrAPILocked)
		return
	}

	commandId, _ := status.Current.Start(fullCommand)
	go func() {
		b := backup.NewBackuper(cfg)
		err := b.Watch(watchInterval, fullInterval, watchBackupNameTemplate, schedules, tablePattern, partitionsToBackup, skipProjections, schemaOnly, backupRBAC, backupConfigs, backupNamedCollections, skipCheckPartsColumns, deleteSource, streaming, api.clickhouseBackupVersion, commandId, api.GetMetrics(), api.cliCtx)
		api.handleWatchResponse(commandId, err)
	}()
	api.sendJSONEachRow(w, http.StatusCreated, struct {
		Status    string `json:"status"`
		Operation string `json:"operation"`
		Command   string `json:"command"`
	}{
		Status:    "acknowledged",
		Operation: "watch",
		Command:   fullCommand,
	})
}

// httpCleanHandler - clean ./shadow directory
// httpCleanHandler - unfreeze orphaned shadow data, query parameters `older_than`, `all` and `dry_run` match the CLI flags
func (api *APIServer) httpCleanHandler(w http.ResponseWriter, r *http.Request) {
	var err error
	query := r.URL.Query()
	all := boolQueryParameter(query, "all")
	dryRun := boolQueryParameter(query, "dry_run", "dry-run")
	var olderThan time.Duration
	if olderThanValue := query.Get("older_than"); olderThanValue != "" {
		if olderThan, err = time.ParseDuration(olderThanValue); err != nil {
			api.writeError(w, http.StatusBadRequest, "clean", errors.Wrapf(err, "invalid older_than=%s", olderThanValue))
			return
		}
	}
	fullCommand := "clean"
	if olderThan > 0 {
		fullCommand += " --older-than=" + olderThan.String()
	}
	if all {
		fullCommand += " --all"
	}
	if dryRun {
		fullCommand += " --dry-run"
	}
	commandId, _ := status.Current.Start(fullCommand)
	defer func() { status.Current.Stop(commandId, err) }()
	cfg, err := api.ReloadConfig(w, "clean")
	if err != nil {
		return
	}
	b := backup.NewBackuper(cfg)
	b.DryRun = dryRun
	err = b.Clean(commandId, all, olderThan)
	if err != nil {
		log.Error().Msgf("Clean error: %v", err)
		api.writeError(w, http.StatusInternalServerError, "clean", err)
		return
	}
	api.sendJSONEachRow(w, http.StatusOK, struct {
		Status    string `json:"status"`
		Operation string `json:"operation"`
	}{
		Status:    "success",
		Operation: "clean",
	})
}

// httpCleanRemoteBrokenHandler - delete all remote backups with `broken` in description
func (api *APIServer) httpCleanLocalBrokenHandler(w http.ResponseWriter, _ *http.Request) {
	cfg, err := api.ReloadConfig(w, "clean_local_broken")
	if err != nil {
		return
	}
	commandId, _ := status.Current.Start("clean_local_broken")
	defer status.Current.Stop(commandId, err)

	b := backup.NewBackuper(cfg)
	err = b.CleanLocalBroken(commandId)
	if err != nil {
		log.Error().Msgf("Clean local broken error: %v", err)
		api.writeError(w, http.StatusInternalServerError, "clean_local_broken", err)
		return
	}
	if metricsErr := api.UpdateBackupMetrics(context.Background(), true); metricsErr != nil {
		log.Error().Stack().Err(metricsErr).Msgf("UpdateBackupMetrics return error")
	}

	api.sendJSONEachRow(w, http.StatusOK, struct {
		Status    string `json:"status"`
		Operation string `json:"operation"`
	}{
		Status:    "success",
		Operation: "clean_local_broken",
	})
}

func (api *APIServer) httpCleanRemoteBrokenHandler(w http.ResponseWriter, _ *http.Request) {
	cfg, err := api.ReloadConfig(w, "clean_remote_broken")
	if err != nil {
		return
	}
	commandId, _ := status.Current.Start("clean_remote_broken")
	defer status.Current.Stop(commandId, err)

	b := backup.NewBackuper(cfg)
	err = b.CleanRemoteBroken(commandId, nil)
	if err != nil {
		log.Error().Msgf("Clean remote broken error: %v", err)
		api.writeError(w, http.StatusInternalServerError, "clean_remote_broken", err)
		return
	}
	if metricsErr := api.UpdateBackupMetrics(context.Background(), false); metricsErr != nil {
		log.Error().Stack().Err(metricsErr).Msgf("UpdateBackupMetrics return error")
	}

	api.sendJSONEachRow(w, http.StatusOK, struct {
		Status    string `json:"status"`
		Operation string `json:"operation"`
	}{
		Status:    "success",
		Operation: "clean_remote_broken",
	})
}

// httpUploadHandler - upload a backup to remote storage
func (api *APIServer) httpUploadHandler(w http.ResponseWriter, r *http.Request) {
	// dry-run has no side effects, so it doesn't respect API.AllowParallel
	_, dryRun := api.getQueryParameter(r.URL.Query(), "dry-run")
	if !dryRun && !api.GetConfig().API.AllowParallel && status.Current.InProgress() {
		log.Warn().Err(ErrAPILocked).Send()
		api.writeError(w, http.StatusLocked, "upload", ErrAPILocked)
		return
	}
	cfg, err := api.ReloadConfig(w, "upload")
	if err != nil {
		return
	}
	vars := mux.Vars(r)
	query := r.URL.Query()
	deleteSource := false
	diffFrom := ""
	diffFromRemote := ""
	name := utils.CleanBackupNameRE.ReplaceAllString(vars["name"], "")
	tablePattern := ""
	partitionsToBackup := make([]string, 0)
	skipProjections := make([]string, 0)
	schemaOnly := false
	rbacOnly := false
	configsOnly := false
	namedCollectionsOnly := false
	resume := false
	fullCommand := "upload"
	operationId, _ := uuid.NewUUID()

	if _, exist := api.getQueryParameter(query, "delete-source"); exist {
		deleteSource = true
		fullCommand = fmt.Sprintf("%s --deleteSource", fullCommand)
	}

	if df, exist := api.getQueryParameter(query, "diff-from"); exist {
		diffFrom = df
		fullCommand = fmt.Sprintf("%s --diff-from=\"%s\"", fullCommand, diffFrom)
	}
	if df, exist := api.getQueryParameter(query, "diff-from-remote"); exist {
		diffFromRemote = df
		fullCommand = fmt.Sprintf("%s --diff-from-remote=\"%s\"", fullCommand, diffFromRemote)
	}
	if tp, exist := query["table"]; exist {
		tablePattern = tp[0]
		fullCommand = fmt.Sprintf("%s --tables=\"%s\"", fullCommand, tablePattern)
	}
	if partitions, exist := query["partitions"]; exist {
		partitionsToBackup = append(partitionsToBackup, partitions...)
		fullCommand = fmt.Sprintf("%s --partitions=\"%s\"", fullCommand, strings.Join(partitions, "\" --partitions=\""))
	}
	if _, exist := query["schema"]; exist {
		schemaOnly = true
		fullCommand += " --schema"
	}
	if _, exist := query["rbac-only"]; exist {
		rbacOnly = true
		fullCommand += " --rbac-only"
	}
	if _, exist := query["configs-only"]; exist {
		configsOnly = true
		fullCommand += " --configs-only"
	}
	if _, exist := api.getQueryParameter(query, "named-collections-only"); exist {
		namedCollectionsOnly = true
		fullCommand += " --named-collections-only"
	}
	if skipProjectionsFromQuery, exist := query["skip-projections"]; exist {
		skipProjections = skipProjectionsFromQuery
		fullCommand += " --skip-projections=" + strings.Join(skipProjectionsFromQuery, ",")
	}
	if _, exist := query["resume"]; exist {
		resume = true
	}
	if _, exist := query["resumable"]; exist {
		resume = true
	}
	if resume {
		fullCommand += " --resume"
	}
	embeddedOnClusterWorker := false
	if _, exist := api.getQueryParameter(query, "embedded-on-cluster-worker"); exist {
		embeddedOnClusterWorker = true
		fullCommand += " --embedded-on-cluster-worker"
	}
	if dryRun {
		fullCommand += " --dry-run"
	}

	fullCommand = fmt.Sprint(fullCommand, " ", name)

	callback, err := parseCallback(query, cfg.General.CallbackURL, cfg.General.CallbackTimeoutDuration)
	if err != nil {
		log.Error().Err(err).Send()
		api.writeError(w, http.StatusBadRequest, "upload", err)
		return
	}

	// dry-run runs synchronously and returns the report in the response body
	if dryRun {
		commandId, _ := status.Current.Start(fullCommand)
		b := backup.NewBackuper(cfg)
		b.EmbeddedOnClusterWorker = embeddedOnClusterWorker
		b.DryRun = true
		err = b.Upload(name, deleteSource, diffFrom, diffFromRemote, tablePattern, partitionsToBackup, skipProjections, schemaOnly, rbacOnly, configsOnly, namedCollectionsOnly, resume, api.clickhouseBackupVersion, commandId)
		status.Current.SetResult(commandId, b.DryRunResult.JSONString())
		status.Current.Stop(commandId, err)
		api.sendDryRunReport(w, "upload", b, err)
		return
	}

	commandId, _ := status.Current.StartWithCallback(fullCommand, operationId.String(), callback)
	go func() {
		err, _ := api.metrics.ExecuteWithMetrics("upload", 0, func() error {
			b := backup.NewBackuper(cfg)
			b.EmbeddedOnClusterWorker = embeddedOnClusterWorker
			return b.Upload(name, deleteSource, diffFrom, diffFromRemote, tablePattern, partitionsToBackup, skipProjections, schemaOnly, rbacOnly, configsOnly, namedCollectionsOnly, resume, api.clickhouseBackupVersion, commandId)
		})
		if err != nil {
			log.Error().Msgf("Upload error: %v", err)
			status.Current.Stop(commandId, err)
			return
		}
		if metricsErr := api.UpdateBackupMetrics(context.Background(), false); metricsErr != nil {
			log.Error().Stack().Err(metricsErr).Msgf("UpdateBackupMetrics return error")
		}
		status.Current.Stop(commandId, nil)
	}()
	api.sendJSONEachRow(w, http.StatusOK, struct {
		Status      string `json:"status"`
		Operation   string `json:"operation"`
		BackupName  string `json:"backup_name"`
		BackupFrom  string `json:"backup_from,omitempty"`
		Diff        bool   `json:"diff"`
		OperationId string `json:"operation_id"`
	}{
		Status:      "acknowledged",
		Operation:   "upload",
		BackupName:  name,
		BackupFrom:  diffFrom,
		Diff:        diffFrom != "",
		OperationId: operationId.String(),
	})
}

// httpRebaseHandler - copy required parts from `required_backup` chain into remote backup and remove `required_backup` dependency
func (api *APIServer) httpRebaseHandler(w http.ResponseWriter, r *http.Request) {
	if !api.GetConfig().API.AllowParallel && status.Current.InProgress() {
		log.Warn().Err(ErrAPILocked).Send()
		api.writeError(w, http.StatusLocked, "rebase", ErrAPILocked)
		return
	}
	cfg, err := api.ReloadConfig(w, "rebase")
	if err != nil {
		return
	}
	vars := mux.Vars(r)
	query := r.URL.Query()
	name := utils.CleanBackupNameRE.ReplaceAllString(vars["name"], "")
	fullCommand := fmt.Sprint("rebase ", name)
	operationId, _ := uuid.NewUUID()

	callback, err := parseCallback(query, cfg.General.CallbackURL, cfg.General.CallbackTimeoutDuration)
	if err != nil {
		log.Error().Err(err).Send()
		api.writeError(w, http.StatusBadRequest, "rebase", err)
		return
	}

	commandId, _ := status.Current.StartWithCallback(fullCommand, operationId.String(), callback)
	go func() {
		err, _ := api.metrics.ExecuteWithMetrics("rebase", 0, func() error {
			b := backup.NewBackuper(cfg)
			return b.Rebase(name, commandId)
		})
		if err != nil {
			log.Error().Msgf("Rebase error: %v", err)
			status.Current.Stop(commandId, err)
			return
		}
		if metricsErr := api.UpdateBackupMetrics(context.Background(), false); metricsErr != nil {
			log.Error().Stack().Err(metricsErr).Msgf("UpdateBackupMetrics return error")
		}
		status.Current.Stop(commandId, nil)
	}()
	api.sendJSONEachRow(w, http.StatusOK, struct {
		Status      string `json:"status"`
		Operation   string `json:"operation"`
		BackupName  string `json:"backup_name"`
		OperationId string `json:"operation_id"`
	}{
		Status:      "acknowledged",
		Operation:   "rebase",
		BackupName:  name,
		OperationId: operationId.String(),
	})
}

// httpRebalanceHandler - move data parts inside local backup between disks to match current system.parts layout and storage policy
func (api *APIServer) httpRebalanceHandler(w http.ResponseWriter, r *http.Request) {
	if !api.GetConfig().API.AllowParallel && status.Current.InProgress() {
		log.Warn().Err(ErrAPILocked).Send()
		api.writeError(w, http.StatusLocked, "rebalance", ErrAPILocked)
		return
	}
	cfg, err := api.ReloadConfig(w, "rebalance")
	if err != nil {
		return
	}
	vars := mux.Vars(r)
	query := r.URL.Query()
	name := utils.CleanBackupNameRE.ReplaceAllString(vars["name"], "")
	tablePattern := ""
	dryRun := false
	fullCommand := fmt.Sprint("rebalance ", name)
	if tp, exist := query["table"]; exist {
		tablePattern = tp[0]
		fullCommand = fmt.Sprintf("%s --tables=\"%s\"", fullCommand, tablePattern)
	}
	if _, exist := api.getQueryParameter(query, "dry-run"); exist {
		dryRun = true
		fullCommand += " --dry-run"
	}
	operationId, _ := uuid.NewUUID()

	callback, err := parseCallback(query, cfg.General.CallbackURL, cfg.General.CallbackTimeoutDuration)
	if err != nil {
		log.Error().Err(err).Send()
		api.writeError(w, http.StatusBadRequest, "rebalance", err)
		return
	}

	commandId, _ := status.Current.StartWithCallback(fullCommand, operationId.String(), callback)
	go func() {
		err, _ := api.metrics.ExecuteWithMetrics("rebalance", 0, func() error {
			b := backup.NewBackuper(cfg)
			return b.Rebalance(name, tablePattern, dryRun, commandId)
		})
		if err != nil {
			log.Error().Msgf("Rebalance error: %v", err)
			status.Current.Stop(commandId, err)
			return
		}
		if metricsErr := api.UpdateBackupMetrics(context.Background(), false); metricsErr != nil {
			log.Error().Stack().Err(metricsErr).Msgf("UpdateBackupMetrics return error")
		}
		status.Current.Stop(commandId, nil)
	}()
	api.sendJSONEachRow(w, http.StatusOK, struct {
		Status      string `json:"status"`
		Operation   string `json:"operation"`
		BackupName  string `json:"backup_name"`
		OperationId string `json:"operation_id"`
	}{
		Status:      "acknowledged",
		Operation:   "rebalance",
		BackupName:  name,
		OperationId: operationId.String(),
	})
}

// httpRestoreCloudHandler - restore ClickHouse Cloud native S3 backup with Shared engines rewritten to Replicated*MergeTree
func (api *APIServer) httpRestoreCloudHandler(w http.ResponseWriter, r *http.Request) {
	if !api.GetConfig().API.AllowParallel && status.Current.InProgress() {
		log.Warn().Err(ErrAPILocked).Send()
		api.writeError(w, http.StatusLocked, "restore_cloud", ErrAPILocked)
		return
	}
	cfg, err := api.ReloadConfig(w, "restore_cloud")
	if err != nil {
		return
	}
	query := r.URL.Query()
	opts := backup.RestoreCloudOptions{}
	fullCommand := "restore_cloud"
	dryRun := false
	stringParams := []struct {
		name string
		dest *string
	}{
		{"bucket", &opts.Bucket},
		{"region", &opts.Region},
		{"endpoint", &opts.Endpoint},
		{"container", &opts.Container},
		{"base-prefix", &opts.BasePrefix},
		{"s3-restore-url", &opts.S3RestoreURL},
		{"azblob-restore-url", &opts.AzblobRestoreURL},
		{"table", &opts.TablePattern},
		{"restore-on-cluster", &opts.RestoreOnCluster},
		{"replicated-zk-path", &opts.ReplicatedZkPath},
		{"replicated-replica", &opts.ReplicatedReplica},
	}
	for _, param := range stringParams {
		if value, exist := query[param.name]; exist {
			*param.dest = value[0]
			fullCommand = fmt.Sprintf("%s --%s=\"%s\"", fullCommand, param.name, value[0])
		}
	}
	if partitions, exist := query["partitions"]; exist {
		opts.Partitions = append(opts.Partitions, partitions...)
		fullCommand = fmt.Sprintf("%s --partitions=\"%s\"", fullCommand, strings.Join(partitions, "\" --partitions=\""))
	}
	if _, exist := api.getQueryParameter(query, "skip-empty-tables"); exist {
		opts.SkipEmptyTables = true
		fullCommand += " --skip-empty-tables"
	}
	if _, exist := api.getQueryParameter(query, "continue-on-error"); exist {
		opts.ContinueOnError = true
		fullCommand += " --continue-on-error"
	}
	if _, exist := api.getQueryParameter(query, "drop"); exist {
		opts.Drop = true
		fullCommand += " --drop"
	}
	if parallel, exist := query["parallel"]; exist {
		if opts.Parallel, err = strconv.Atoi(parallel[0]); err != nil {
			api.writeError(w, http.StatusBadRequest, "restore_cloud", errors.Wrapf(err, "invalid parallel=%s", parallel[0]))
			return
		}
		fullCommand = fmt.Sprintf("%s --parallel=%d", fullCommand, opts.Parallel)
	}
	if _, exist := api.getQueryParameter(query, "dry-run"); exist {
		dryRun = true
		fullCommand += " --dry-run"
	}
	if prefix, exist := query["prefix"]; exist {
		opts.Prefix = prefix[0]
		fullCommand = fmt.Sprint(fullCommand, " ", prefix[0])
	} else {
		err = errors.New("prefix query parameter is required")
		log.Error().Err(err).Send()
		api.writeError(w, http.StatusBadRequest, "restore_cloud", err)
		return
	}
	operationId, _ := uuid.NewUUID()

	callback, err := parseCallback(query, cfg.General.CallbackURL, cfg.General.CallbackTimeoutDuration)
	if err != nil {
		log.Error().Err(err).Send()
		api.writeError(w, http.StatusBadRequest, "restore_cloud", err)
		return
	}

	commandId, _ := status.Current.StartWithCallback(fullCommand, operationId.String(), callback)
	go func() {
		err, _ := api.metrics.ExecuteWithMetrics("restore_cloud", 0, func() error {
			b := backup.NewBackuper(cfg)
			b.DryRun = dryRun
			return b.RestoreCloud(opts, commandId)
		})
		if err != nil {
			log.Error().Msgf("RestoreCloud error: %v", err)
			status.Current.Stop(commandId, err)
			return
		}
		status.Current.Stop(commandId, nil)
	}()
	api.sendJSONEachRow(w, http.StatusOK, struct {
		Status      string `json:"status"`
		Operation   string `json:"operation"`
		BackupName  string `json:"backup_name"`
		OperationId string `json:"operation_id"`
	}{
		Status:      "acknowledged",
		Operation:   "restore_cloud",
		BackupName:  opts.Prefix,
		OperationId: operationId.String(),
	})
}

var databaseMappingRE = regexp.MustCompile(`[\w+]:[\w+]`)
var tableMappingRE = regexp.MustCompile(`[\w+]:[\w+]`)

// httpRestoreHandler - restore a backup from local storage
func (api *APIServer) httpRestoreHandler(w http.ResponseWriter, r *http.Request) {
	// dry-run has no side effects, so it doesn't respect API.AllowParallel
	_, dryRun := api.getQueryParameter(r.URL.Query(), "dry-run")
	if !dryRun && !api.GetConfig().API.AllowParallel && status.Current.InProgress() {
		log.Warn().Err(ErrAPILocked).Send()
		api.writeError(w, http.StatusLocked, "restore", ErrAPILocked)
		return
	}
	cfg, err := api.ReloadConfig(w, "restore")
	if err != nil {
		return
	}
	vars := mux.Vars(r)
	tablePattern := ""
	databaseMappingToRestore := make([]string, 0)
	tableMappingToRestore := make([]string, 0)
	partitionsToBackup := make([]string, 0)
	schemaOnly := false
	dataOnly := false
	dropExists := false
	ignoreDependencies := false
	restoreRBAC := false
	rbacOnly := false
	restoreConfigs := false
	configsOnly := false
	restoreNamedCollections := false
	namedCollectionsOnly := false
	skipProjections := make([]string, 0)
	resume := false
	restoreSchemaAsAttach := false
	replicatedCopyToDetached := false
	fullCommand := "restore"
	operationId, _ := uuid.NewUUID()

	query := r.URL.Query()
	if tp, exist := query["table"]; exist {
		tablePattern = tp[0]
		fullCommand = fmt.Sprintf("%s --tables=\"%s\"", fullCommand, tablePattern)
	}
	databaseMappingQueryParamName := "restore_database_mapping"
	databaseMappingQueryParamNames := []string{
		strings.Replace(databaseMappingQueryParamName, "_", "-", -1),
		strings.Replace(databaseMappingQueryParamName, "-", "_", -1),
	}
	for _, queryParamName := range databaseMappingQueryParamNames {
		if databaseMappingQuery, exist := query[queryParamName]; exist {
			for _, databaseMapping := range databaseMappingQuery {
				mappingItems := strings.Split(databaseMapping, ",")
				for _, m := range mappingItems {
					if strings.Count(m, ":") != 1 || !databaseMappingRE.MatchString(m) {
						api.writeError(w, http.StatusInternalServerError, "restore", errors.Errorf("invalid values in restore_database_mapping %s", m))
						return

					}
				}
				databaseMappingToRestore = append(databaseMappingToRestore, mappingItems...)
			}

			fullCommand = fmt.Sprintf("%s --restore-database-mapping=\"%s\"", fullCommand, strings.Join(databaseMappingToRestore, ","))
		}
	}

	// https://github.com/Altinity/clickhouse-backup/issues/937
	tableMappingQueryParamName := "restore_table_mapping"
	tableMappingQueryParamNames := []string{
		strings.Replace(tableMappingQueryParamName, "_", "-", -1),
		strings.Replace(tableMappingQueryParamName, "-", "_", -1),
	}
	for _, queryParamName := range tableMappingQueryParamNames {
		if tableMappingQuery, exist := query[queryParamName]; exist {
			for _, tableMapping := range tableMappingQuery {
				mappingItems := strings.Split(tableMapping, ",")
				for _, m := range mappingItems {
					if strings.Count(m, ":") != 1 || !tableMappingRE.MatchString(m) {
						api.writeError(w, http.StatusInternalServerError, "restore", errors.Errorf("invalid values in restore_table_mapping %s", m))
						return
					}
				}
				tableMappingToRestore = append(tableMappingToRestore, mappingItems...)
			}

			fullCommand = fmt.Sprintf("%s --restore-table-mapping=\"%s\"", fullCommand, strings.Join(tableMappingToRestore, ","))
		}
	}

	if partitions, exist := query["partitions"]; exist {
		partitionsToBackup = append(partitionsToBackup, partitions...)
		fullCommand = fmt.Sprintf("%s --partitions=\"%s\"", fullCommand, strings.Join(partitions, "\" --partitions=\""))
	}
	if _, exist := query["schema"]; exist {
		schemaOnly = true
		fullCommand += " --schema"
	}
	if _, exist := query["data"]; exist {
		dataOnly = true
		fullCommand += " --data"
	}
	if _, exist := query["drop"]; exist {
		dropExists = true
		fullCommand += " --drop"
	}
	if _, exist := query["rm"]; exist {
		dropExists = true
		fullCommand += " --rm"
	}
	if _, exists := api.getQueryParameter(query, "ignore_dependencies"); exists {
		ignoreDependencies = true
		fullCommand += " --ignore-dependencies"
	}
	if _, exist := query["rbac"]; exist {
		restoreRBAC = true
		fullCommand += " --rbac"
	}
	if _, exist := api.getQueryParameter(query, "rbac-only"); exist {
		rbacOnly = true
		fullCommand += " --rbac-only"
	}
	if _, exist := query["configs"]; exist {
		restoreConfigs = true
		fullCommand += " --configs"
	}
	if _, exist := api.getQueryParameter(query, "configs-only"); exist {
		configsOnly = true
		fullCommand += " --configs-only"
	}
	if _, exist := api.getQueryParameter(query, "named-collections"); exist {
		restoreNamedCollections = true
		fullCommand += " --named-collections"
	}
	if _, exist := api.getQueryParameter(query, "named-collections-only"); exist {
		namedCollectionsOnly = true
		fullCommand += " --named-collections-only"
	}
	if skipProjectionsFromQuery, exist := api.getQueryParameter(query, "skip-projections"); exist {
		skipProjections = append(skipProjections, skipProjectionsFromQuery)
		fullCommand += " --skip-projections=" + strings.Join(skipProjections, ",")
	}
	if _, exist := query["resumable"]; exist {
		resume = true
		fullCommand += " --resumable"
	}
	if _, exist := query["resume"]; exist {
		resume = true
		fullCommand += " --resume"
	}

	// https://github.com/Altinity/clickhouse-backup/issues/868
	restoreSchemAsAttachParamName := "restore_schema_as_attach"
	restoreSchemAsAttachParamNames := []string{
		strings.Replace(restoreSchemAsAttachParamName, "_", "-", -1),
		strings.Replace(restoreSchemAsAttachParamName, "-", "_", -1),
	}
	for _, paramName := range restoreSchemAsAttachParamNames {
		if _, exist := api.getQueryParameter(query, paramName); exist {
			restoreSchemaAsAttach = true
			fullCommand += " --restore-schema-as-attach"
		}
	}

	// Handle replicated-copy-to-detached parameter
	replicatedCopyToDetachedParamName := "replicated_copy_to_detached"
	replicatedCopyToDetachedParamNames := []string{
		strings.Replace(replicatedCopyToDetachedParamName, "_", "-", -1),
		strings.Replace(replicatedCopyToDetachedParamName, "-", "_", -1),
	}
	for _, paramName := range replicatedCopyToDetachedParamNames {
		if _, exist := api.getQueryParameter(query, paramName); exist {
			replicatedCopyToDetached = true
			fullCommand += " --replicated-copy-to-detached"
		}
	}

	// Handle skip-empty-tables parameter
	// https://github.com/Altinity/clickhouse-backup/issues/1265
	skipEmptyTables := false
	skipEmptyTablesParamName := "skip_empty_tables"
	skipEmptyTablesParamNames := []string{
		strings.Replace(skipEmptyTablesParamName, "_", "-", -1),
		strings.Replace(skipEmptyTablesParamName, "-", "_", -1),
	}
	for _, paramName := range skipEmptyTablesParamNames {
		if _, exist := api.getQueryParameter(query, paramName); exist {
			skipEmptyTables = true
			fullCommand += " --skip-empty-tables"
		}
	}

	// https://github.com/Altinity/clickhouse-backup/issues/1120
	skipKafkaKeeperHold := false
	if _, exist := api.getQueryParameter(query, "skip_kafka_keeper_hold"); exist {
		skipKafkaKeeperHold = true
		fullCommand += " --skip-kafka-keeper-hold"
	}

	// Handle rebind-replica-path-if-exists parameter, overrides clickhouse.rebind_replica_path_if_exists for this request only
	// https://github.com/Altinity/clickhouse-backup/issues/1428
	rebindReplicaPathParamName := "rebind_replica_path_if_exists"
	rebindReplicaPathParamNames := []string{
		strings.Replace(rebindReplicaPathParamName, "_", "-", -1),
		strings.Replace(rebindReplicaPathParamName, "-", "_", -1),
	}
	for _, paramName := range rebindReplicaPathParamNames {
		if _, exist := api.getQueryParameter(query, paramName); exist {
			cfg.ClickHouse.RebindReplicaPathIfExists = true
			fullCommand += " --rebind-replica-path-if-exists"
		}
	}

	// Handle drop-replica-if-exists parameter, overrides clickhouse.drop_replica_if_exists for this request only
	// https://github.com/Altinity/clickhouse-backup/issues/1162
	dropReplicaParamName := "drop_replica_if_exists"
	dropReplicaParamNames := []string{
		strings.Replace(dropReplicaParamName, "_", "-", -1),
		strings.Replace(dropReplicaParamName, "-", "_", -1),
	}
	for _, paramName := range dropReplicaParamNames {
		if _, exist := api.getQueryParameter(query, paramName); exist {
			cfg.ClickHouse.DropReplicaIfExists = true
			fullCommand += " --drop-replica-if-exists"
		}
	}

	embeddedOnClusterWorker := false
	if _, exist := api.getQueryParameter(query, "embedded-on-cluster-worker"); exist {
		embeddedOnClusterWorker = true
		fullCommand += " --embedded-on-cluster-worker"
	}
	if dryRun {
		fullCommand += " --dry-run"
	}

	name := utils.CleanBackupNameRE.ReplaceAllString(vars["name"], "")
	fullCommand += fmt.Sprintf(" %s", name)

	callback, err := parseCallback(query, cfg.General.CallbackURL, cfg.General.CallbackTimeoutDuration)
	if err != nil {
		log.Error().Err(err).Send()
		api.writeError(w, http.StatusBadRequest, "restore", err)
		return
	}

	// dry-run runs synchronously and returns the report in the response body
	if dryRun {
		commandId, _ := status.Current.Start(fullCommand)
		b := backup.NewBackuper(cfg)
		b.EmbeddedOnClusterWorker = embeddedOnClusterWorker
		b.SkipKafkaKeeperHold = skipKafkaKeeperHold
		b.DryRun = true
		err = b.Restore(name, tablePattern, databaseMappingToRestore, tableMappingToRestore, partitionsToBackup, skipProjections, schemaOnly, dataOnly, dropExists, ignoreDependencies, restoreRBAC, rbacOnly, restoreConfigs, configsOnly, restoreNamedCollections, namedCollectionsOnly, resume, restoreSchemaAsAttach, replicatedCopyToDetached, skipEmptyTables, api.clickhouseBackupVersion, commandId)
		status.Current.SetResult(commandId, b.DryRunResult.JSONString())
		status.Current.Stop(commandId, err)
		api.sendDryRunReport(w, "restore", b, err)
		return
	}

	commandId, _ := status.Current.StartWithCallback(fullCommand, operationId.String(), callback)
	go func() {
		err, _ := api.metrics.ExecuteWithMetrics("restore", 0, func() error {
			b := backup.NewBackuper(cfg)
			b.EmbeddedOnClusterWorker = embeddedOnClusterWorker
			b.SkipKafkaKeeperHold = skipKafkaKeeperHold
			return b.Restore(name, tablePattern, databaseMappingToRestore, tableMappingToRestore, partitionsToBackup, skipProjections, schemaOnly, dataOnly, dropExists, ignoreDependencies, restoreRBAC, rbacOnly, restoreConfigs, configsOnly, restoreNamedCollections, namedCollectionsOnly, resume, restoreSchemaAsAttach, replicatedCopyToDetached, skipEmptyTables, api.clickhouseBackupVersion, commandId)
		})
		if metricsErr := api.UpdateBackupMetrics(context.Background(), true); metricsErr != nil {
			log.Error().Stack().Err(metricsErr).Msgf("UpdateBackupMetrics return error")
		}
		status.Current.Stop(commandId, err)
		if err != nil {
			log.Error().Msgf("API /backup/restore error: %v", err)
			return
		}
	}()
	api.sendJSONEachRow(w, http.StatusOK, struct {
		Status      string `json:"status"`
		Operation   string `json:"operation"`
		BackupName  string `json:"backup_name"`
		OperationId string `json:"operation_id"`
	}{
		Status:      "acknowledged",
		Operation:   "restore",
		BackupName:  name,
		OperationId: operationId.String(),
	})
}

// httpRestoreRemoteHandler - download and restore a backup from remote storage
func (api *APIServer) httpRestoreRemoteHandler(w http.ResponseWriter, r *http.Request) {
	// dry-run has no side effects, so it doesn't respect API.AllowParallel
	_, dryRun := api.getQueryParameter(r.URL.Query(), "dry-run")
	if !dryRun && !api.GetConfig().API.AllowParallel && status.Current.InProgress() {
		log.Warn().Err(ErrAPILocked).Send()
		api.writeError(w, http.StatusLocked, "restore_remote", ErrAPILocked)
		return
	}
	cfg, err := api.ReloadConfig(w, "restore_remote")
	if err != nil {
		return
	}
	vars := mux.Vars(r)
	tablePattern := ""
	databaseMappingToRestore := make([]string, 0)
	tableMappingToRestore := make([]string, 0)
	partitionsToBackup := make([]string, 0)
	schemaOnly := false
	dataOnly := false
	dropExists := false
	ignoreDependencies := false
	restoreRBAC := false
	rbacOnly := false
	restoreConfigs := false
	configsOnly := false
	restoreNamedCollections := false
	namedCollectionsOnly := false
	skipProjections := make([]string, 0)
	resume := false
	restoreSchemaAsAttach := false
	replicatedCopyToDetached := false
	hardlinkExistsFiles := false
	fullCommand := "restore_remote"
	operationId, _ := uuid.NewUUID()

	query := r.URL.Query()
	if tp, exist := query["table"]; exist {
		tablePattern = tp[0]
		fullCommand = fmt.Sprintf("%s --tables=\"%s\"", fullCommand, tablePattern)
	}
	databaseMappingQueryParamName := "restore_database_mapping"
	databaseMappingQueryParamNames := []string{
		strings.Replace(databaseMappingQueryParamName, "_", "-", -1),
		strings.Replace(databaseMappingQueryParamName, "-", "_", -1),
	}
	for _, queryParamName := range databaseMappingQueryParamNames {
		if databaseMappingQuery, exist := query[queryParamName]; exist {
			for _, databaseMapping := range databaseMappingQuery {
				mappingItems := strings.Split(databaseMapping, ",")
				for _, m := range mappingItems {
					if strings.Count(m, ":") != 1 || !databaseMappingRE.MatchString(m) {
						api.writeError(w, http.StatusInternalServerError, "restore_remote", errors.Errorf("invalid values in restore_database_mapping %s", m))
						return

					}
				}
				databaseMappingToRestore = append(databaseMappingToRestore, mappingItems...)
			}

			fullCommand = fmt.Sprintf("%s --restore-database-mapping=\"%s\"", fullCommand, strings.Join(databaseMappingToRestore, ","))
		}
	}

	// https://github.com/Altinity/clickhouse-backup/issues/937
	tableMappingQueryParamName := "restore_table_mapping"
	tableMappingQueryParamNames := []string{
		strings.Replace(tableMappingQueryParamName, "_", "-", -1),
		strings.Replace(tableMappingQueryParamName, "-", "_", -1),
	}
	for _, queryParamName := range tableMappingQueryParamNames {
		if tableMappingQuery, exist := query[queryParamName]; exist {
			for _, tableMapping := range tableMappingQuery {
				mappingItems := strings.Split(tableMapping, ",")
				for _, m := range mappingItems {
					if strings.Count(m, ":") != 1 || !tableMappingRE.MatchString(m) {
						api.writeError(w, http.StatusInternalServerError, "restore_remote", errors.Errorf("invalid values in restore_table_mapping %s", m))
						return
					}
				}
				tableMappingToRestore = append(tableMappingToRestore, mappingItems...)
			}

			fullCommand = fmt.Sprintf("%s --restore-table-mapping=\"%s\"", fullCommand, strings.Join(tableMappingToRestore, ","))
		}
	}

	if partitions, exist := query["partitions"]; exist {
		partitionsToBackup = append(partitionsToBackup, partitions...)
		fullCommand = fmt.Sprintf("%s --partitions=\"%s\"", fullCommand, strings.Join(partitions, "\" --partitions=\""))
	}
	if _, exist := query["schema"]; exist {
		schemaOnly = true
		fullCommand += " --schema"
	}
	if _, exist := query["data"]; exist {
		dataOnly = true
		fullCommand += " --data"
	}
	if _, exist := query["drop"]; exist {
		dropExists = true
		fullCommand += " --drop"
	}
	if _, exist := query["rm"]; exist {
		dropExists = true
		fullCommand += " --rm"
	}
	if _, exists := api.getQueryParameter(query, "ignore_dependencies"); exists {
		ignoreDependencies = true
		fullCommand += " --ignore-dependencies"
	}
	if _, exist := query["rbac"]; exist {
		restoreRBAC = true
		fullCommand += " --rbac"
	}
	if _, exist := api.getQueryParameter(query, "rbac-only"); exist {
		rbacOnly = true
		fullCommand += " --rbac-only"
	}
	if _, exist := query["configs"]; exist {
		restoreConfigs = true
		fullCommand += " --configs"
	}
	if _, exist := api.getQueryParameter(query, "configs-only"); exist {
		configsOnly = true
		fullCommand += " --configs-only"
	}
	if _, exist := api.getQueryParameter(query, "named-collections"); exist {
		restoreNamedCollections = true
		fullCommand += " --named-collections"
	}
	if _, exist := api.getQueryParameter(query, "named-collections-only"); exist {
		namedCollectionsOnly = true
		fullCommand += " --named-collections-only"
	}
	if skipProjectionsFromQuery, exist := api.getQueryParameter(query, "skip-projections"); exist {
		skipProjections = append(skipProjections, skipProjectionsFromQuery)
		fullCommand += " --skip-projections=" + strings.Join(skipProjections, ",")
	}
	if _, exist := query["resumable"]; exist {
		resume = true
		fullCommand += " --resumable"
	}
	if _, exist := query["resume"]; exist {
		resume = true
		fullCommand += " --resume"
	}

	// https://github.com/Altinity/clickhouse-backup/issues/868
	restoreSchemAsAttachParamName := "restore_schema_as_attach"
	restoreSchemAsAttachParamNames := []string{
		strings.Replace(restoreSchemAsAttachParamName, "_", "-", -1),
		strings.Replace(restoreSchemAsAttachParamName, "-", "_", -1),
	}
	for _, paramName := range restoreSchemAsAttachParamNames {
		if _, exist := api.getQueryParameter(query, paramName); exist {
			restoreSchemaAsAttach = true
			fullCommand += " --restore-schema-as-attach"
		}
	}

	// Handle replicated-copy-to-detached parameter
	replicatedCopyToDetachedParamName := "replicated_copy_to_detached"
	replicatedCopyToDetachedParamNames := []string{
		strings.Replace(replicatedCopyToDetachedParamName, "_", "-", -1),
		strings.Replace(replicatedCopyToDetachedParamName, "-", "_", -1),
	}
	for _, paramName := range replicatedCopyToDetachedParamNames {
		if _, exist := api.getQueryParameter(query, paramName); exist {
			replicatedCopyToDetached = true
			fullCommand += " --replicated-copy-to-detached"
		}
	}

	if _, exist := api.getQueryParameter(query, "hardlink_exists_files"); exist {
		hardlinkExistsFiles = true
		fullCommand += " --hardlink-exists-files"
	}
	// https://github.com/Altinity/clickhouse-backup/issues/1456
	if _, exist := api.getQueryParameter(query, "allow_missing_files"); exist {
		cfg.General.AllowMissingFilesOnDownload = true
		fullCommand += " --allow-missing-files"
	}
	// https://github.com/Altinity/clickhouse-backup/issues/1458
	diskLimit := 0
	if v, exist := api.getQueryParameter(query, "disk_limit"); exist {
		parsedDiskLimit, parseErr := strconv.Atoi(v)
		if parseErr != nil || parsedDiskLimit < 1 || parsedDiskLimit > 100 {
			err := errors.Errorf("disk_limit shall be an integer between 1 and 100 percent, got %q", v)
			log.Error().Err(err).Send()
			api.writeError(w, http.StatusBadRequest, "restore_remote", err)
			return
		}
		diskLimit = parsedDiskLimit
		fullCommand += fmt.Sprintf(" --disk-limit=%d", diskLimit)
	}

	// https://github.com/Altinity/clickhouse-backup/issues/780
	streaming := false
	if _, exist := api.getQueryParameter(query, "streaming"); exist {
		streaming = true
		fullCommand += " --streaming"
	}

	// Handle skip-empty-tables parameter
	// https://github.com/Altinity/clickhouse-backup/issues/1265
	skipEmptyTables := false
	skipEmptyTablesParamName := "skip_empty_tables"
	skipEmptyTablesParamNames := []string{
		strings.Replace(skipEmptyTablesParamName, "_", "-", -1),
		strings.Replace(skipEmptyTablesParamName, "-", "_", -1),
	}
	for _, paramName := range skipEmptyTablesParamNames {
		if _, exist := api.getQueryParameter(query, paramName); exist {
			skipEmptyTables = true
			fullCommand += " --skip-empty-tables"
		}
	}

	// https://github.com/Altinity/clickhouse-backup/issues/1120
	skipKafkaKeeperHold := false
	if _, exist := api.getQueryParameter(query, "skip_kafka_keeper_hold"); exist {
		skipKafkaKeeperHold = true
		fullCommand += " --skip-kafka-keeper-hold"
	}

	// Handle rebind-replica-path-if-exists parameter, overrides clickhouse.rebind_replica_path_if_exists for this request only
	// https://github.com/Altinity/clickhouse-backup/issues/1428
	rebindReplicaPathParamName := "rebind_replica_path_if_exists"
	rebindReplicaPathParamNames := []string{
		strings.Replace(rebindReplicaPathParamName, "_", "-", -1),
		strings.Replace(rebindReplicaPathParamName, "-", "_", -1),
	}
	for _, paramName := range rebindReplicaPathParamNames {
		if _, exist := api.getQueryParameter(query, paramName); exist {
			cfg.ClickHouse.RebindReplicaPathIfExists = true
			fullCommand += " --rebind-replica-path-if-exists"
		}
	}

	// Handle drop-replica-if-exists parameter, overrides clickhouse.drop_replica_if_exists for this request only
	// https://github.com/Altinity/clickhouse-backup/issues/1162
	dropReplicaParamName := "drop_replica_if_exists"
	dropReplicaParamNames := []string{
		strings.Replace(dropReplicaParamName, "_", "-", -1),
		strings.Replace(dropReplicaParamName, "-", "_", -1),
	}
	for _, paramName := range dropReplicaParamNames {
		if _, exist := api.getQueryParameter(query, paramName); exist {
			cfg.ClickHouse.DropReplicaIfExists = true
			fullCommand += " --drop-replica-if-exists"
		}
	}

	embeddedOnClusterWorker := false
	if _, exist := api.getQueryParameter(query, "embedded-on-cluster-worker"); exist {
		embeddedOnClusterWorker = true
		fullCommand += " --embedded-on-cluster-worker"
	}
	if dryRun {
		fullCommand += " --dry-run"
	}

	name := utils.CleanBackupNameRE.ReplaceAllString(vars["name"], "")
	fullCommand += fmt.Sprintf(" %s", name)

	callback, err := parseCallback(query, cfg.General.CallbackURL, cfg.General.CallbackTimeoutDuration)
	if err != nil {
		log.Error().Err(err).Send()
		api.writeError(w, http.StatusBadRequest, "restore_remote", err)
		return
	}

	// dry-run runs synchronously and returns the report in the response body
	if dryRun {
		commandId, _ := status.Current.Start(fullCommand)
		b := backup.NewBackuper(cfg)
		b.EmbeddedOnClusterWorker = embeddedOnClusterWorker
		b.SkipKafkaKeeperHold = skipKafkaKeeperHold
		b.DryRun = true
		b.DiskLimit = diskLimit
		err = b.RestoreFromRemote(name, tablePattern, databaseMappingToRestore, tableMappingToRestore, partitionsToBackup, skipProjections, schemaOnly, dataOnly, dropExists, ignoreDependencies, restoreRBAC, rbacOnly, restoreConfigs, configsOnly, restoreNamedCollections, namedCollectionsOnly, resume, restoreSchemaAsAttach, replicatedCopyToDetached, skipEmptyTables, hardlinkExistsFiles, streaming, api.clickhouseBackupVersion, commandId)
		status.Current.SetResult(commandId, b.DryRunResult.JSONString())
		status.Current.Stop(commandId, err)
		api.sendDryRunReport(w, "restore_remote", b, err)
		return
	}

	commandId, _ := status.Current.StartWithCallback(fullCommand, operationId.String(), callback)
	go func() {
		err, _ := api.metrics.ExecuteWithMetrics("restore_remote", 0, func() error {
			b := backup.NewBackuper(cfg)
			b.EmbeddedOnClusterWorker = embeddedOnClusterWorker
			b.SkipKafkaKeeperHold = skipKafkaKeeperHold
			b.DiskLimit = diskLimit
			return b.RestoreFromRemote(name, tablePattern, databaseMappingToRestore, tableMappingToRestore, partitionsToBackup, skipProjections, schemaOnly, dataOnly, dropExists, ignoreDependencies, restoreRBAC, rbacOnly, restoreConfigs, configsOnly, restoreNamedCollections, namedCollectionsOnly, resume, restoreSchemaAsAttach, replicatedCopyToDetached, skipEmptyTables, hardlinkExistsFiles, streaming, api.clickhouseBackupVersion, commandId)
		})
		if metricsErr := api.UpdateBackupMetrics(context.Background(), true); metricsErr != nil {
			log.Error().Stack().Err(metricsErr).Msgf("UpdateBackupMetrics return error")
		}
		status.Current.Stop(commandId, err)
		if err != nil {
			log.Error().Msgf("API /backup/restore_remote error: %v", err)
			return
		}
	}()
	api.sendJSONEachRow(w, http.StatusOK, struct {
		Status      string `json:"status"`
		Operation   string `json:"operation"`
		BackupName  string `json:"backup_name"`
		OperationId string `json:"operation_id"`
	}{
		Status:      "acknowledged",
		Operation:   "restore_remote",
		BackupName:  name,
		OperationId: operationId.String(),
	})
}

// httpDownloadHandler - download a backup from remote to local storage
func (api *APIServer) httpDownloadHandler(w http.ResponseWriter, r *http.Request) {
	// dry-run has no side effects, so it doesn't respect API.AllowParallel
	_, dryRun := api.getQueryParameter(r.URL.Query(), "dry-run")
	if !dryRun && !api.GetConfig().API.AllowParallel && status.Current.InProgress() {
		log.Warn().Err(ErrAPILocked).Send()
		api.writeError(w, http.StatusLocked, "download", ErrAPILocked)
		return
	}
	cfg, err := api.ReloadConfig(w, "download")
	if err != nil {
		return
	}
	vars := mux.Vars(r)
	name := strings.ReplaceAll(vars["name"], "/", "")
	name = strings.ReplaceAll(name, "/", "")
	query := r.URL.Query()
	tablePattern := ""
	partitionsToBackup := make([]string, 0)
	schemaOnly := false
	rbacOnly := false
	configsOnly := false
	namedCollectionsOnly := false
	resume := false
	hardlinkExistsFiles := false
	fullCommand := "download"
	operationId, _ := uuid.NewUUID()

	if tp, exist := query["table"]; exist {
		tablePattern = tp[0]
		fullCommand = fmt.Sprintf("%s --tables=\"%s\"", fullCommand, tablePattern)
	}
	if partitions, exist := query["partitions"]; exist {
		partitionsToBackup = append(partitionsToBackup, partitions...)
		fullCommand = fmt.Sprintf("%s --partitions=\"%s\"", fullCommand, strings.Join(partitions, "\" --partitions=\""))
	}
	if _, exist := query["schema"]; exist {
		schemaOnly = true
		fullCommand += " --schema"
	}
	if _, exist := query["rbac-only"]; exist {
		rbacOnly = true
		fullCommand += " --rbac-only"
	}
	if _, exist := query["configs-only"]; exist {
		configsOnly = true
		fullCommand += " --configs-only"
	}
	if _, exist := api.getQueryParameter(query, "named-collections-only"); exist {
		namedCollectionsOnly = true
		fullCommand += " --named-collections-only"
	}
	if _, exist := query["resumable"]; exist {
		resume = true
		fullCommand += " --resumable"
	}
	if _, exist := query["resume"]; exist {
		resume = true
		fullCommand += " --resume"
	}

	if _, exist := api.getQueryParameter(query, "hardlink_exists_files"); exist {
		hardlinkExistsFiles = true
		fullCommand += " --hardlink-exists-files"
	}
	// https://github.com/Altinity/clickhouse-backup/issues/1456
	if _, exist := api.getQueryParameter(query, "allow_missing_files"); exist {
		cfg.General.AllowMissingFilesOnDownload = true
		fullCommand += " --allow-missing-files"
	}
	// https://github.com/Altinity/clickhouse-backup/issues/1458
	diskLimit := 0
	if v, exist := api.getQueryParameter(query, "disk_limit"); exist {
		parsedDiskLimit, parseErr := strconv.Atoi(v)
		if parseErr != nil || parsedDiskLimit < 1 || parsedDiskLimit > 100 {
			err := errors.Errorf("disk_limit shall be an integer between 1 and 100 percent, got %q", v)
			log.Error().Err(err).Send()
			api.writeError(w, http.StatusBadRequest, "download", err)
			return
		}
		diskLimit = parsedDiskLimit
		fullCommand += fmt.Sprintf(" --disk-limit=%d", diskLimit)
	}
	embeddedOnClusterWorker := false
	if _, exist := api.getQueryParameter(query, "embedded-on-cluster-worker"); exist {
		embeddedOnClusterWorker = true
		fullCommand += " --embedded-on-cluster-worker"
	}
	if dryRun {
		fullCommand += " --dry-run"
	}

	fullCommand += fmt.Sprintf(" %s", name)

	callback, err := parseCallback(query, cfg.General.CallbackURL, cfg.General.CallbackTimeoutDuration)
	if err != nil {
		log.Error().Err(err).Send()
		api.writeError(w, http.StatusBadRequest, "download", err)
		return
	}

	// dry-run runs synchronously and returns the report in the response body
	if dryRun {
		commandId, _ := status.Current.Start(fullCommand)
		b := backup.NewBackuper(cfg)
		b.EmbeddedOnClusterWorker = embeddedOnClusterWorker
		b.DryRun = true
		b.DiskLimit = diskLimit
		err = b.Download(name, tablePattern, partitionsToBackup, schemaOnly, rbacOnly, configsOnly, namedCollectionsOnly, resume, hardlinkExistsFiles, api.clickhouseBackupVersion, commandId)
		status.Current.SetResult(commandId, b.DryRunResult.JSONString())
		status.Current.Stop(commandId, err)
		api.sendDryRunReport(w, "download", b, err)
		return
	}

	commandId, _ := status.Current.StartWithCallback(fullCommand, operationId.String(), callback)
	go func() {
		err, _ := api.metrics.ExecuteWithMetrics("download", 0, func() error {
			b := backup.NewBackuper(cfg)
			b.EmbeddedOnClusterWorker = embeddedOnClusterWorker
			b.DiskLimit = diskLimit
			return b.Download(name, tablePattern, partitionsToBackup, schemaOnly, rbacOnly, configsOnly, namedCollectionsOnly, resume, hardlinkExistsFiles, api.clickhouseBackupVersion, commandId)
		})
		if err != nil {
			log.Error().Msgf("API /backup/download error: %v", err)
			status.Current.Stop(commandId, err)
			return
		}
		if metricsErr := api.UpdateBackupMetrics(context.Background(), true); metricsErr != nil {
			log.Error().Stack().Err(metricsErr).Msgf("UpdateBackupMetrics return error")
		}
		status.Current.Stop(commandId, nil)
	}()
	api.sendJSONEachRow(w, http.StatusOK, struct {
		Status      string `json:"status"`
		Operation   string `json:"operation"`
		BackupName  string `json:"backup_name"`
		OperationId string `json:"operation_id"`
	}{
		Status:      "acknowledged",
		Operation:   "download",
		BackupName:  name,
		OperationId: operationId.String(),
	})
}

// httpDeleteHandler - delete a backup from local or remote storage
func (api *APIServer) httpDeleteHandler(w http.ResponseWriter, r *http.Request) {
	// dry-run has no side effects, so it doesn't respect API.AllowParallel
	_, dryRun := api.getQueryParameter(r.URL.Query(), "dry-run")
	if !dryRun && !api.GetConfig().API.AllowParallel && status.Current.InProgress() {
		log.Warn().Err(ErrAPILocked).Send()
		api.writeError(w, http.StatusLocked, "delete", ErrAPILocked)
		return
	}
	cfg, err := api.ReloadConfig(w, "delete")
	if err != nil {
		return
	}
	vars := mux.Vars(r)
	force := boolQueryParameter(r.URL.Query(), "force")
	fullCommand := fmt.Sprintf("delete %s %s", vars["where"], vars["name"])
	if force {
		fullCommand += " --force"
	}
	_, embeddedOnClusterWorker := api.getQueryParameter(r.URL.Query(), "embedded-on-cluster-worker")
	if embeddedOnClusterWorker {
		fullCommand += " --embedded-on-cluster-worker"
	}
	// dry-run returns the report in the response body, without metrics update
	if dryRun {
		fullCommand += " --dry-run"
		commandId, ctx := status.Current.Start(fullCommand)
		b := backup.NewBackuper(cfg)
		b.DryRun = true
		switch vars["where"] {
		case "local":
			err = b.RemoveBackupLocal(ctx, vars["name"], nil, force)
		case "remote":
			err = b.RemoveBackupRemote(ctx, vars["name"], force)
		default:
			err = errors.New("backup location must be 'local' or 'remote'")
		}
		status.Current.SetResult(commandId, b.DryRunResult.JSONString())
		status.Current.Stop(commandId, err)
		api.sendDryRunReport(w, "delete", b, err)
		return
	}
	commandId, ctx := status.Current.Start(fullCommand)
	b := backup.NewBackuper(cfg)
	b.EmbeddedOnClusterWorker = embeddedOnClusterWorker
	switch vars["where"] {
	case "local":
		err, _ = api.metrics.ExecuteWithMetrics("delete", 0, func() error {
			return b.RemoveBackupLocalOnCluster(ctx, vars["name"], force)
		})
	case "remote":
		err, _ = api.metrics.ExecuteWithMetrics("delete", 0, func() error {
			return b.RemoveBackupRemote(ctx, vars["name"], force)
		})
	default:
		err = errors.New("backup location must be 'local' or 'remote'")
	}
	status.Current.Stop(commandId, err)
	if err != nil {
		log.Error().Msgf("delete backup error: %v", err)
		api.writeError(w, http.StatusInternalServerError, "delete", err)
		return
	}
	if metricsErr := api.UpdateBackupMetrics(context.Background(), vars["where"] == "local"); metricsErr != nil {
		log.Error().Stack().Err(metricsErr).Msgf("UpdateBackupMetrics return error")
	}
	api.sendJSONEachRow(w, http.StatusOK, struct {
		Status     string `json:"status"`
		Operation  string `json:"operation"`
		BackupName string `json:"backup_name"`
		Location   string `json:"location"`
	}{
		Status:     "success",
		Operation:  "delete",
		BackupName: vars["name"],
		Location:   vars["where"],
	})
}

func (api *APIServer) httpStatusHandler(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	if operationId := query.Get("operationid"); operationId != "" {
		api.sendJSONEachRow(w, http.StatusOK, status.Current.GetStatusByOperationId(operationId))
		return
	}

	api.sendJSONEachRow(w, http.StatusOK, status.Current.GetStatus(true, "", 0))
}

func (api *APIServer) UpdateBackupMetrics(ctx context.Context, onlyLocal bool) error {
	// calc lastXXX metrics, fix https://github.com/Altinity/clickhouse-backup/issues/515
	var lastBackupCreateLocal *time.Time
	startTime := time.Now()
	lastSizeLocal := uint64(0)
	numberBackupsLocal := 0
	localDataSize := float64(0)

	log.Info().Msgf("Update backup metrics start (onlyLocal=%v)", onlyLocal)
	if !api.GetConfig().API.EnableMetrics {
		return nil
	}
	b := backup.NewBackuper(api.config)

	localBackups, _, err := b.GetLocalBackups(ctx, nil)
	if err != nil {
		return errors.Wrap(err, "UpdateBackupMetrics GetLocalBackups")
	}
	if len(localBackups) > 0 {
		numberBackupsLocal = len(localBackups)
		lastBackup := localBackups[numberBackupsLocal-1]
		lastSizeLocal = lastBackup.DataSize + lastBackup.MetadataSize + lastBackup.ConfigSize + lastBackup.RBACSize
		lastBackupCreateLocal = &lastBackup.CreationDate
		api.metrics.LastBackupSizeLocal.Set(float64(lastSizeLocal))
		api.metrics.NumberBackupsLocal.Set(float64(numberBackupsLocal))
	} else {
		api.metrics.LastBackupSizeLocal.Set(0)
		api.metrics.NumberBackupsLocal.Set(0)
	}
	if localDataSize, err = b.GetLocalDataSize(ctx); err != nil {
		return errors.Wrap(err, "UpdateBackupMetrics GetLocalDataSize")
	}
	if localDataSize > 0 {
		api.metrics.LocalDataSize.Set(localDataSize)
	}
	if api.GetConfig().General.RemoteStorage == "none" || onlyLocal {
		log.Info().Fields(map[string]interface{}{
			"duration":              utils.HumanizeDuration(time.Since(startTime)),
			"LastBackupCreateLocal": lastBackupCreateLocal,
			"LastBackupSizeLocal":   lastSizeLocal,
			"NumberBackupsLocal":    numberBackupsLocal,
			"LocalDataSize":         utils.FormatBytes(uint64(localDataSize)),
		}).Msg("Update backup metrics finish")
		return nil
	}
	//onlyLocal false
	var lastBackupCreateRemote *time.Time
	var lastBackupUpload *time.Time
	lastSizeRemote := uint64(0)
	numberBackupsRemote := 0
	numberBackupsRemoteBroken := 0

	remoteBackups, err := b.GetRemoteBackups(ctx, false)
	if err != nil {
		return errors.WithStack(err)
	}
	if len(remoteBackups) > 0 {
		numberBackupsRemote = len(remoteBackups)
		for _, b := range remoteBackups {
			if b.Broken != "" {
				numberBackupsRemoteBroken++
			}
		}
		lastBackup := remoteBackups[numberBackupsRemote-1]
		lastSizeRemote = lastBackup.GetFullSize()
		lastBackupCreateRemote = &lastBackup.CreationDate
		lastBackupUpload = &lastBackup.UploadDate
		api.metrics.LastBackupSizeRemote.Set(float64(lastSizeRemote))
		api.metrics.NumberBackupsRemote.Set(float64(numberBackupsRemote))
		api.metrics.NumberBackupsRemoteBroken.Set(float64(numberBackupsRemoteBroken))
	} else {
		api.metrics.LastBackupSizeRemote.Set(0)
		api.metrics.NumberBackupsRemote.Set(0)
		api.metrics.NumberBackupsRemoteBroken.Set(0)
	}

	// Update CAS backup count gauge (fail-open: errors are logged and swallowed
	// so that a CAS-side error never prevents v1 metric updates from completing).
	cfg := api.GetConfig()
	if cfg.CAS.Enabled && cfg.General.RemoteStorage != "none" {
		casBackups := b.CollectRemoteCASBackups(ctx)
		api.metrics.NumberCASBackupsRemote.Set(float64(len(casBackups)))
	} else {
		api.metrics.NumberCASBackupsRemote.Set(0)
	}

	if lastBackupCreateLocal != nil {
		api.metrics.LastFinish["create"].Set(float64(lastBackupCreateLocal.Unix()))
	}
	if lastBackupCreateRemote != nil {
		api.metrics.LastFinish["create_remote"].Set(float64(lastBackupCreateRemote.Unix()))
		if lastBackupCreateLocal == nil || lastBackupCreateRemote.Unix() > lastBackupCreateLocal.Unix() {
			api.metrics.LastFinish["create"].Set(float64(lastBackupCreateRemote.Unix()))
		}
	}
	if lastBackupUpload != nil {
		if lastBackupCreateRemote == nil || lastBackupUpload.Unix() > lastBackupCreateRemote.Unix() {
			api.metrics.LastFinish["create_remote"].Set(float64(lastBackupUpload.Unix()))
		} else {
			api.metrics.LastFinish["upload"].Set(float64(lastBackupCreateRemote.Unix()))
		}
	}

	log.Info().Fields(map[string]interface{}{
		"duration":               utils.HumanizeDuration(time.Since(startTime)),
		"LastBackupCreateLocal":  lastBackupCreateLocal,
		"LastBackupCreateRemote": lastBackupCreateRemote,
		"LastBackupUpload":       lastBackupUpload,
		"LastBackupSizeRemote":   lastSizeRemote,
		"LastBackupSizeLocal":    lastSizeLocal,
		"NumberBackupsLocal":     numberBackupsLocal,
		"NumberBackupsRemote":    numberBackupsRemote,
		"LocalDataSize":          utils.FormatBytes(uint64(localDataSize)),
	}).Msg("Update backup metrics finish")

	return nil
}

func (api *APIServer) registerMetricsHandlers(r *mux.Router, enableMetrics bool, enablePprof bool) {
	r.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		api.sendJSONEachRow(w, http.StatusOK, struct {
			Status string `json:"status"`
		}{
			Status: "OK",
		})
	})
	if enableMetrics {
		r.Handle("/metrics", promhttp.Handler())
	}
	if enablePprof {
		r.HandleFunc("/debug/pprof/", pprof.Index)
		r.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		r.HandleFunc("/debug/pprof/profile", pprof.Profile)
		r.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		r.HandleFunc("/debug/pprof/trace", pprof.Trace)
		r.Handle("/debug/pprof/block", pprof.Handler("block"))
		r.Handle("/debug/pprof/goroutine", pprof.Handler("goroutine"))
		r.Handle("/debug/pprof/heap", pprof.Handler("heap"))
		r.Handle("/debug/pprof/threadcreate", pprof.Handler("threadcreate"))
	}
}

func (api *APIServer) CreateIntegrationTables() error {
	log.Info().Msgf("Create integration tables")
	ch := clickhouse.NewClickHouse(&api.GetConfig().ClickHouse)
	if err := ch.Connect(); err != nil {
		return errors.Wrap(err, "can't connect to clickhouse")
	}
	defer ch.Close()
	port := "80"
	if strings.Contains(api.GetConfig().API.ListenAddr, ":") {
		port = api.GetConfig().API.ListenAddr[strings.Index(api.GetConfig().API.ListenAddr, ":")+1:]
	}
	auth := ""
	if api.GetConfig().API.Username != "" || api.GetConfig().API.Password != "" {
		params := url.Values{}
		params.Add("user", api.GetConfig().API.Username)
		params.Add("pass", api.GetConfig().API.Password)
		auth = fmt.Sprintf("?%s", params.Encode())
	}
	schema := "http"
	if api.GetConfig().API.Secure {
		schema = "https"
	}
	host := "127.0.0.1"
	if api.GetConfig().API.IntegrationTablesHost != "" {
		host = api.GetConfig().API.IntegrationTablesHost
	}
	settings := ""
	version, err := ch.GetVersion(context.Background())
	if err != nil {
		return errors.Wrap(err, "CreateIntegrationTables GetVersion")
	}
	if version >= 21001000 {
		settings = "SETTINGS input_format_skip_unknown_fields=1"
	}
	disks, err := ch.GetDisks(context.Background(), true)
	if err != nil {
		return errors.Wrap(err, "CreateIntegrationTables GetDisks")
	}
	defaultDataPath, err := ch.GetDefaultPath(disks)
	if err != nil {
		return errors.Wrap(err, "CreateIntegrationTables GetDefaultPath")
	}
	query := fmt.Sprintf("CREATE TABLE system.backup_actions (command String, start DateTime, finish DateTime, status String, error String, operation_id String, result String) ENGINE=URL('%s://%s:%s/backup/actions%s', JSONEachRow) %s", schema, host, port, auth, settings)
	if err := ch.CreateTable(clickhouse.Table{Database: "system", Name: "backup_actions"}, query, true, false, "", 0, defaultDataPath, false, ""); err != nil {
		return errors.Wrap(err, "CreateIntegrationTables backup_actions")
	}
	query = fmt.Sprintf("CREATE TABLE system.backup_list (name String, created DateTime, size UInt64, data_size UInt64, object_disk_size UInt64,metadata_size UInt64,rbac_size UInt64,config_size UInt64, named_collection_size UInt64, compressed_size UInt64, location String, required String, desc String) ENGINE=URL('%s://%s:%s/backup/list%s', JSONEachRow) %s", schema, host, port, auth, settings)
	if err := ch.CreateTable(clickhouse.Table{Database: "system", Name: "backup_list"}, query, true, false, "", 0, defaultDataPath, false, ""); err != nil {
		return errors.Wrap(err, "CreateIntegrationTables backup_list")
	}
	query = fmt.Sprintf("CREATE TABLE system.backup_version (version String) ENGINE=URL('%s://%s:%s/backup/version%s', JSONEachRow) %s", schema, host, port, auth, settings)
	if err := ch.CreateTable(clickhouse.Table{Database: "system", Name: "backup_version"}, query, true, false, "", 0, defaultDataPath, false, ""); err != nil {
		return errors.Wrap(err, "CreateIntegrationTables backup_version")
	}
	return nil
}

func (api *APIServer) ReloadConfig(w http.ResponseWriter, command string) (*config.Config, error) {
	cfg, err := config.LoadConfig(api.configPath)
	if err != nil {
		log.Error().Msgf("config.LoadConfig(%s) return error: %v", api.configPath, err)
		if w != nil {
			api.writeError(w, http.StatusInternalServerError, command, err)
		}
		return nil, err
	}
	api.setConfig(cfg)
	api.metrics.NumberBackupsRemoteExpected.Set(float64(cfg.General.BackupsToKeepRemote))
	api.metrics.NumberBackupsLocalExpected.Set(float64(cfg.General.BackupsToKeepLocal))
	status.SetCancelWaitTimeout(cfg.API.CancelOperationTimeoutDuration)
	status.SetMaxFinishedRows(cfg.General.StatusHistorySize)
	return cfg, nil
}

func (api *APIServer) ResumeOperationsAfterRestart() error {
	ch := clickhouse.NewClickHouse(&api.GetConfig().ClickHouse)
	if err := ch.Connect(); err != nil {
		return errors.WithStack(err)
	}
	defer func() {
		if err := ch.GetConn().Close(); err != nil {
			log.Error().Msgf("ResumeOperationsAfterRestart can't close clickhouse connection: %v", err)
		}
	}()
	disks, err := ch.GetDisks(context.Background(), true)
	if err != nil {
		return errors.WithStack(err)
	}
	defaultDiskPath, err := ch.GetDefaultPath(disks)
	if err != nil {
		return errors.WithStack(err)
	}
	embeddedBackupDiskPath, err := ch.GetEmbeddedBackupPath(disks)
	if err != nil {
		return errors.WithStack(err)
	}
	backupList, err := os.ReadDir(path.Join(defaultDiskPath, "backup"))
	if err != nil {
		return errors.WithStack(err)
	}
	for _, backupItem := range backupList {
		if backupItem.IsDir() {
			backupName := backupItem.Name()
			stateFiles, globErr := filepath.Glob(path.Join(defaultDiskPath, "backup", backupName, "*.state2"))
			if globErr != nil {
				return errors.WithStack(globErr)
			}
			embeddedStateFiles, embeddedGlobErr := filepath.Glob(path.Join(embeddedBackupDiskPath, "backup", backupName, "*.state2"))
			if embeddedGlobErr != nil {
				return errors.WithStack(embeddedGlobErr)
			}
			stateFiles = append(stateFiles, embeddedStateFiles...)
			for _, stateFile := range stateFiles {
				command := strings.TrimSuffix(filepath.Base(stateFile), ".state2")
				if !api.GetConfig().API.IsCompleteResumableAfterRestartCommand(command) {
					log.Warn().Str("operation", "ResumeOperationsAfterRestart").Msgf("skip %s: command %q is not allowed by api.complete_resumable_after_restart_commands", stateFile, command)
					continue
				}
				state := resumable.NewState(strings.TrimSuffix(filepath.Dir(stateFile), filepath.Join("backup", backupName)), backupName, command, nil)
				params := state.GetParams()
				state.Close()
				if !api.GetConfig().API.AllowParallel && status.Current.InProgress() {
					return errors.New("another commands in progress")
				}
				args := []string{command}
				// streaming state files are produced by create_remote --streaming / restore_remote --streaming,
				// https://github.com/Altinity/clickhouse-backup/issues/780
				metricsCommand := command
				switch command {
				case "create_upload_streaming":
					metricsCommand = "create_remote"
					args = []string{"create_remote", "--streaming"}
					if diffFrom := resumableStringParam(params, "diffFrom"); diffFrom != "" {
						args = append(args, fmt.Sprintf("--diff-from=%s", diffFrom))
					}
					if diffFromRemote := resumableStringParam(params, "diffFromRemote"); diffFromRemote != "" {
						args = append(args, fmt.Sprintf("--diff-from-remote=%s", diffFromRemote))
					}
					if tablePattern := resumableStringParam(params, "tablePattern"); tablePattern != "" {
						args = append(args, fmt.Sprintf("--tables=%s", tablePattern))
					}
					if resumableBoolParam(params, "schemaOnly") {
						args = append(args, "--schema=1")
					}
					if partitions := resumableStringSliceParam(params, "partitions"); len(partitions) > 0 {
						for _, v := range partitions {
							args = append(args, fmt.Sprintf("--partitions=%s", v))
						}
					}
				case "download_restore_streaming":
					// the state stores only the download side params, see downloadTablesMetadata
					metricsCommand = "restore_remote"
					args = []string{"restore_remote", "--streaming"}
					args = append(args, resumableRestoreMappingArgs(params)...)
					if tablePattern := resumableStringParam(params, "tablePattern"); tablePattern != "" {
						args = append(args, fmt.Sprintf("--tables=%s", tablePattern))
					}
					if resumableBoolParam(params, "schemaOnly") {
						args = append(args, "--schema=1")
					}
					if partitions := resumableStringSliceParam(params, "partitions"); len(partitions) > 0 {
						for _, v := range partitions {
							args = append(args, fmt.Sprintf("--partitions=%s", v))
						}
					}
				case "create":
					if diffFromRemote := resumableStringParam(params, "diffFromRemote"); diffFromRemote != "" {
						args = append(args, fmt.Sprintf("--diff-from-remote=%s", diffFromRemote))
					}

					if tablePattern := resumableStringParam(params, "tablePattern"); tablePattern != "" {
						args = append(args, fmt.Sprintf("--tables=%s", tablePattern))
					}

					if resumableBoolParam(params, "schemaOnly") {
						args = append(args, "--schema=1")
					}

					if partitions := resumableStringSliceParam(params, "partitions"); len(partitions) > 0 {
						partitionsStr := make([]string, len(partitions))
						for j, v := range partitions {
							partitionsStr[j] = fmt.Sprintf("--partitions=%s", v)
						}
						args = append(args, partitionsStr...)
					}
				case "download":
				case "upload":
					if diffFrom := resumableStringParam(params, "diffFrom"); diffFrom != "" {
						args = append(args, fmt.Sprintf("--diff-from=%s", diffFrom))
					}
					if diffFromRemote := resumableStringParam(params, "diffFromRemote"); diffFromRemote != "" {
						args = append(args, fmt.Sprintf("--diff-from-remote=%s", diffFromRemote))
					}

					if tablePattern := resumableStringParam(params, "tablePattern"); tablePattern != "" {
						args = append(args, fmt.Sprintf("--tables=%s", tablePattern))
					}

					if resumableBoolParam(params, "schemaOnly") {
						args = append(args, "--schema=1")
					}

					if partitions := resumableStringSliceParam(params, "partitions"); len(partitions) > 0 {
						partitionsStr := make([]string, len(partitions))
						for j, v := range partitions {
							partitionsStr[j] = fmt.Sprintf("--partitions=%s", v)
						}
						args = append(args, partitionsStr...)
					}
				case "restore":
					args = append(args, resumableRestoreMappingArgs(params)...)
					if tablePattern := resumableStringParam(params, "tablePattern"); tablePattern != "" {
						args = append(args, fmt.Sprintf("--tables=%s", tablePattern))
					}

					if resumableBoolParam(params, "schemaOnly") {
						args = append(args, "--schema=1")
					}

					if resumableBoolParam(params, "dataOnly") {
						args = append(args, "--data=1")
					}

					if resumableBoolParam(params, "dropExists") {
						args = append(args, "--drop=1")
					}

					if partitions := resumableStringSliceParam(params, "partitions"); len(partitions) > 0 {
						partitionsStr := make([]string, len(partitions))
						for j, v := range partitions {
							partitionsStr[j] = fmt.Sprintf("--partitions=%s", v)
						}
						args = append(args, partitionsStr...)
					}
				default:
					return errors.Errorf("unknown command for state file %s", stateFile)
				}
				args = append(args, "--resumable=1", backupName)
				fullCommand := strings.Join(args, " ")
				log.Info().Str("operation", "ResumeOperationsAfterRestart").Send()
				commandId, _ := status.Current.Start(fullCommand)
				err, _ = api.metrics.ExecuteWithMetrics(metricsCommand, 0, func() error {
					return api.newCliApp().Run(context.Background(), append([]string{"clickhouse-backup", "-c", api.configPath, "--command-id", strconv.FormatInt(int64(commandId), 10)}, args...))
				})
				status.Current.Stop(commandId, err)
				if err != nil {
					return errors.WithStack(err)
				}

				if err = os.Remove(stateFile); err != nil {
					if api.GetConfig().General.BackupsToKeepLocal >= 0 {
						return errors.WithStack(err)
					}
					log.Warn().Str("operation", "ResumeOperationsAfterRestart").Msgf("remove %s return error: ", err)
				}
			}
		}
	}

	return nil
}

func resumableStringParam(params map[string]interface{}, key string) string {
	if params == nil {
		return ""
	}
	v, ok := params[key]
	if !ok {
		return ""
	}
	s, _ := v.(string)
	return s
}

func resumableBoolParam(params map[string]interface{}, key string) bool {
	if params == nil {
		return false
	}
	v, ok := params[key]
	if !ok {
		return false
	}
	b, _ := v.(bool)
	return b
}

func resumableStringSliceParam(params map[string]interface{}, key string) []string {
	if params == nil {
		return nil
	}
	v, ok := params[key]
	if !ok {
		return nil
	}
	values, ok := v.([]interface{})
	if !ok {
		return nil
	}
	result := make([]string, 0, len(values))
	for _, value := range values {
		s, ok := value.(string)
		if ok {
			result = append(result, s)
		}
	}
	return result
}

// resumableRestoreMappingArgs returns --restore-database-mapping / --restore-table-mapping arguments stored in the resumable state params,
// the mappings are part of the state config hash, so a resumed restore without them would discard the state and restore into the original tables,
// see https://github.com/Altinity/clickhouse-backup/issues/1010
func resumableRestoreMappingArgs(params map[string]interface{}) []string {
	args := make([]string, 0)
	for _, rule := range resumableStringSliceParam(params, "databaseMapping") {
		args = append(args, fmt.Sprintf("--restore-database-mapping=%s", rule))
	}
	for _, rule := range resumableStringSliceParam(params, "tableMapping") {
		args = append(args, fmt.Sprintf("--restore-table-mapping=%s", rule))
	}
	return args
}

func (api *APIServer) getQueryParameter(q url.Values, paramName string) (string, bool) {
	paramNames := []string{strings.Replace(paramName, "-", "_", -1), strings.Replace(paramName, "_", "-", -1)}
	for _, name := range paramNames {
		if v, exists := q[name]; exists {
			return v[0], exists
		}
	}
	return "", false
}

// boolQueryParameter reports whether any of the given query parameter aliases is set to "1" or "true".
func boolQueryParameter(q url.Values, names ...string) bool {
	for _, name := range names {
		if v := q.Get(name); v == "1" || v == "true" {
			return true
		}
	}
	return false
}
