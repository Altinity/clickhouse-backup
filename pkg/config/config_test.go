package config

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"github.com/urfave/cli/v3"
)

func TestMaskSensitiveEnvValue(t *testing.T) {
	cases := []struct {
		name  string
		value string
		want  string
	}{
		{"S3_SECRET_KEY", "secret", maskedEnvValue},
		{"CLICKHOUSE_PASSWORD", "password", maskedEnvValue},
		{"AZBLOB_SAS_TOKEN", "sas-token", maskedEnvValue},
		{"AZBLOB_ACCOUNT_KEY", "account-key", maskedEnvValue},
		{"AZBLOB_SSE_KEY", "sse-key", maskedEnvValue},
		{"S3_SSE_CUSTOMER_KEY", "customer-key", maskedEnvValue},
		{"GCS_ENCRYPTION_KEY", "encryption-key", maskedEnvValue},
		{"GCS_CREDENTIALS_JSON", "{}", maskedEnvValue},
		{"s3_secret_key", "secret", maskedEnvValue},
		{"S3_BUCKET", "backup-bucket", "backup-bucket"},
		{"REMOTE_STORAGE", "s3", "s3"},
		{"LOG_LEVEL", "debug", "debug"},
		{"UPLOAD_CONCURRENCY", "4", "4"},
		{"FOO", "", ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := maskSensitiveEnvValue(tc.name, tc.value); got != tc.want {
				t.Fatalf("expected %q, got %q", tc.want, got)
			}
		})
	}
}

func TestMaskEnvOverrideCommand(t *testing.T) {
	cases := []struct {
		name    string
		command string
		want    string
	}{
		{"no env flag", "create my_backup", "create my_backup"},
		{
			"sensitive --env=",
			"create --env=S3_SECRET_KEY=super-secret my_backup",
			"create --env=S3_SECRET_KEY=[MASKED] my_backup",
		},
		{
			"sensitive --env space",
			"create --env S3_SECRET_KEY=super-secret my_backup",
			"create --env S3_SECRET_KEY=[MASKED] my_backup",
		},
		{
			"sensitive --environment-override=",
			"upload --environment-override=CLICKHOUSE_PASSWORD=p@ss backup",
			"upload --environment-override=CLICKHOUSE_PASSWORD=[MASKED] backup",
		},
		{
			"non-sensitive left intact",
			"create --env=REMOTE_STORAGE=s3 my_backup",
			"create --env=REMOTE_STORAGE=s3 my_backup",
		},
		{
			"mixed sensitive and non-sensitive",
			"create --env=REMOTE_STORAGE=s3 --env=S3_SECRET_KEY=abc123 my_backup",
			"create --env=REMOTE_STORAGE=s3 --env=S3_SECRET_KEY=[MASKED] my_backup",
		},
		{
			"quoted sensitive value",
			`create --env="AZBLOB_ACCOUNT_KEY=a b c" my_backup`,
			`create --env="AZBLOB_ACCOUNT_KEY=[MASKED]" my_backup`,
		},
		{
			`double-quoted --env="VAR=value"`,
			`create --env="S3_SECRET_KEY=super-secret" my_backup`,
			`create --env="S3_SECRET_KEY=[MASKED]" my_backup`,
		},
		{
			`single-quoted --env='VAR=value'`,
			`create --env='S3_SECRET_KEY=super-secret' my_backup`,
			`create --env='S3_SECRET_KEY=[MASKED]' my_backup`,
		},
		{
			`quoted non-sensitive left intact`,
			`create --env="REMOTE_STORAGE=s3" my_backup`,
			`create --env="REMOTE_STORAGE=s3" my_backup`,
		},
		{
			`double-quoted space form --env "VAR=value"`,
			`create --env "S3_SECRET_KEY=super-secret" my_backup`,
			`create --env "S3_SECRET_KEY=[MASKED]" my_backup`,
		},
		{
			"empty value not masked",
			"create --env=S3_SECRET_KEY= my_backup",
			"create --env=S3_SECRET_KEY= my_backup",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := MaskEnvOverrideCommand(tc.command)
			if got != tc.want {
				t.Fatalf("expected %q, got %q", tc.want, got)
			}
			if strings.Contains(got, "super-secret") || strings.Contains(got, "p@ss") || strings.Contains(got, "abc123") || strings.Contains(got, "a b c") {
				t.Fatalf("sensitive value leaked in masked command: %q", got)
			}
		})
	}
}

func TestOverrideEnvVarsMasksSensitiveValuesOnlyInLogs(t *testing.T) {
	const (
		sensitiveName     = "CLICKHOUSE_BACKUP_TEST_SECRET_KEY"
		sensitiveValue    = "plain-secret"
		nonSensitiveName  = "CLICKHOUSE_BACKUP_TEST_REMOTE_STORAGE"
		nonSensitiveValue = "s3"
		nameOnlyFlag      = "CLICKHOUSE_BACKUP_TEST_FLAG"
	)

	t.Setenv(sensitiveName, "original-secret")
	t.Setenv(nonSensitiveName, "original-storage")
	t.Setenv(nameOnlyFlag, "false")
	// Pin LOG_LEVEL so OverrideEnvVars, which resets the global zerolog level
	// from this variable, does not drop below info and suppress the override
	// logs this test asserts on when the outer process sets LOG_LEVEL=warn/error.
	t.Setenv("LOG_LEVEL", "info")

	var buf bytes.Buffer
	originalLogger := log.Logger
	originalGlobalLevel := zerolog.GlobalLevel()
	t.Cleanup(func() {
		log.Logger = originalLogger
		zerolog.SetGlobalLevel(originalGlobalLevel)
	})
	zerolog.SetGlobalLevel(zerolog.InfoLevel)
	log.Logger = zerolog.New(&buf)

	oldValues := OverrideEnvVars(newEnvContext(t,
		sensitiveName+"="+sensitiveValue,
		nonSensitiveName+"="+nonSensitiveValue,
		nameOnlyFlag,
	))
	defer RestoreEnvVars(oldValues)

	if got := os.Getenv(sensitiveName); got != sensitiveValue {
		t.Fatalf("expected sensitive env override value %q, got %q", sensitiveValue, got)
	}
	if got := os.Getenv(nonSensitiveName); got != nonSensitiveValue {
		t.Fatalf("expected non-sensitive env override value %q, got %q", nonSensitiveValue, got)
	}
	if got := os.Getenv(nameOnlyFlag); got != "true" {
		t.Fatalf("expected name-only env override value %q, got %q", "true", got)
	}

	output := buf.String()
	if strings.Contains(output, sensitiveValue) {
		t.Fatalf("sensitive value leaked in log output: %s", output)
	}
	if !strings.Contains(output, "override "+sensitiveName+"="+maskedEnvValue) {
		t.Fatalf("expected masked sensitive override in log output, got: %s", output)
	}
	if !strings.Contains(output, "override "+nonSensitiveName+"="+nonSensitiveValue) {
		t.Fatalf("expected non-sensitive override value in log output, got: %s", output)
	}
	if !strings.Contains(output, "override "+nameOnlyFlag+"=true") {
		t.Fatalf("expected name-only override value in log output, got: %s", output)
	}
}

func TestDisableEnvironmentOverride(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yml")
	writeConfig := func(disable bool) {
		content := fmt.Sprintf("general:\n  remote_storage: \"s3\"\n  disable_environment_override: %v\ns3:\n  bucket: \"from-file\"\n", disable)
		if err := os.WriteFile(configPath, []byte(content), 0644); err != nil {
			t.Fatalf("can't write config file: %v", err)
		}
	}
	newCliContext := func(envValues ...string) *cli.Command {
		return parseTestFlags(t, append([]string{"--config", configPath}, envArgs(envValues)...)...)
	}

	// envconfig overrides config file values by default
	t.Setenv("S3_BUCKET", "from-env")
	writeConfig(false)
	cfg, err := LoadConfig(configPath)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.S3.Bucket != "from-env" {
		t.Fatalf("expected S3_BUCKET env override %q, got %q", "from-env", cfg.S3.Bucket)
	}

	// disable_environment_override: true skips envconfig
	writeConfig(true)
	cfg, err = LoadConfig(configPath)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.S3.Bucket != "from-file" {
		t.Fatalf("expected config file value %q, got %q", "from-file", cfg.S3.Bucket)
	}

	// the option itself can't be enabled from the environment
	if err = os.Unsetenv("S3_BUCKET"); err != nil {
		t.Fatalf("can't unset S3_BUCKET: %v", err)
	}
	t.Setenv("DISABLE_ENVIRONMENT_OVERRIDE", "true")
	t.Setenv("DISABLEENVIRONMENTOVERRIDE", "true")
	writeConfig(false)
	cfg, err = LoadConfig(configPath)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.General.DisableEnvironmentOverride {
		t.Fatal("disable_environment_override must be settable only from the config file, not from the environment")
	}

	// --env overrides config file values by default
	writeConfig(false)
	cfg = GetConfigFromCli(newCliContext("S3_BUCKET=from-cli"))
	if cfg.S3.Bucket != "from-cli" {
		t.Fatalf("expected --env override %q, got %q", "from-cli", cfg.S3.Bucket)
	}

	// disable_environment_override: true ignores --env and doesn't touch the process environment,
	// the --env above stays in the process environment by design, see TestGetConfigFromCliKeepsEnvOverride
	if err = os.Unsetenv("S3_BUCKET"); err != nil {
		t.Fatalf("can't unset S3_BUCKET: %v", err)
	}
	writeConfig(true)
	cfg = GetConfigFromCli(newCliContext("S3_BUCKET=from-cli"))
	if cfg.S3.Bucket != "from-file" {
		t.Fatalf("expected config file value %q, got %q", "from-file", cfg.S3.Bucket)
	}
	if _, present := os.LookupEnv("S3_BUCKET"); present {
		t.Fatal("--env leaked into the process environment while disable_environment_override is enabled")
	}
}

// TestGetConfigFromCliKeepsEnvOverride - `watch` and `server` reload config with plain LoadConfig on every iteration / API call,
// --env stays in the process environment after GetConfigFromCli, so reloads keep it
func TestGetConfigFromCliKeepsEnvOverride(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yml")
	writeConfig := func(disable bool) {
		content := fmt.Sprintf("general:\n  remote_storage: \"s3\"\n  backups_to_keep_remote: 3\n  disable_environment_override: %v\ns3:\n  bucket: \"from-file\"\n", disable)
		if err := os.WriteFile(configPath, []byte(content), 0644); err != nil {
			t.Fatalf("can't write config file: %v", err)
		}
	}
	// t.Setenv snapshots the ambient values and restores them after the test
	resetEnv := func() {
		for _, name := range []string{"REMOTE_STORAGE", "BACKUPS_TO_KEEP_REMOTE"} {
			t.Setenv(name, "")
			if err := os.Unsetenv(name); err != nil {
				t.Fatalf("can't unset %s: %v", name, err)
			}
		}
		t.Setenv("S3_BUCKET", "ambient")
	}
	// duplicated key, the last value wins
	envArgs := []string{"--env", "REMOTE_STORAGE=none", "--env", "BACKUPS_TO_KEEP_REMOTE=7", "--env", "S3_BUCKET=first", "--env", "S3_BUCKET=last"}
	ctx := parseTestFlags(t, append([]string{"--config", configPath}, envArgs...)...)
	assertOverridden := func(cfg *Config, step string) {
		t.Helper()
		if cfg.General.RemoteStorage != "none" || cfg.General.BackupsToKeepRemote != 7 || cfg.S3.Bucket != "last" {
			t.Fatalf("%s expected --env overrides, got remote_storage=%q backups_to_keep_remote=%d s3->bucket=%q", step, cfg.General.RemoteStorage, cfg.General.BackupsToKeepRemote, cfg.S3.Bucket)
		}
	}

	resetEnv()
	writeConfig(false)
	assertOverridden(GetConfigFromCli(ctx), "GetConfigFromCli")
	for i := 0; i < 2; i++ {
		cfg, err := LoadConfig(GetConfigPath(ctx))
		if err != nil {
			t.Fatalf("LoadConfig: %v", err)
		}
		assertOverridden(cfg, fmt.Sprintf("reload %d", i))
	}

	// commands re-entered from the API server restore the environment, their --env shall not leak into the server process
	resetEnv()
	cfg := GetConfigFromCli(parseTestFlags(t, append([]string{"--config", configPath, "--command-id", "5"}, envArgs...)...))
	assertOverridden(cfg, "re-entered GetConfigFromCli")
	for _, name := range []string{"REMOTE_STORAGE", "BACKUPS_TO_KEEP_REMOTE"} {
		if _, present := os.LookupEnv(name); present {
			t.Fatalf("--env %s of the re-entered command leaked into the process environment", name)
		}
	}
	if got := os.Getenv("S3_BUCKET"); got != "ambient" {
		t.Fatalf("expected ambient S3_BUCKET restored after duplicated --env, got %q", got)
	}

	// disable_environment_override: true ignores --env and doesn't touch the process environment
	resetEnv()
	writeConfig(true)
	cfg = GetConfigFromCli(ctx)
	if cfg.General.RemoteStorage != "s3" || cfg.General.BackupsToKeepRemote != 3 || cfg.S3.Bucket != "from-file" {
		t.Fatalf("expected config file values with disable_environment_override, got remote_storage=%q backups_to_keep_remote=%d s3->bucket=%q", cfg.General.RemoteStorage, cfg.General.BackupsToKeepRemote, cfg.S3.Bucket)
	}
	if _, present := os.LookupEnv("REMOTE_STORAGE"); present {
		t.Fatal("--env leaked into the process environment while disable_environment_override is enabled")
	}
}

func newEnvContext(t *testing.T, values ...string) *cli.Command {
	t.Helper()
	return parseTestFlags(t, envArgs(values)...)
}

func envArgs(values []string) []string {
	args := make([]string, 0, len(values)*2)
	for _, value := range values {
		args = append(args, "--env", value)
	}
	return args
}

// parseTestFlags runs a root command declaring the same global flags as main.go
// and returns it after parsing, so the config helpers see real urfave/cli v3 state.
func parseTestFlags(t *testing.T, args ...string) *cli.Command {
	t.Helper()

	var parsed *cli.Command
	cmd := &cli.Command{
		Name: "clickhouse-backup",
		// same as main.go, so an --env value keeps its commas
		DisableSliceFlagSeparator: true,
		Flags: []cli.Flag{
			&cli.StringFlag{Name: "config", Aliases: []string{"c"}, Value: DefaultConfigPath},
			&cli.StringSliceFlag{Name: "environment-override", Aliases: []string{"env"}},
			&cli.IntFlag{Name: "command-id", Value: -1},
		},
		Action: func(_ context.Context, c *cli.Command) error {
			parsed = c
			return nil
		},
	}
	if err := cmd.Run(context.Background(), append([]string{"clickhouse-backup"}, args...)); err != nil {
		t.Fatalf("failed to parse test flags %v: %v", args, err)
	}
	return parsed
}

func TestValidateConfigCompressionTuning(t *testing.T) {
	// validCompressionConfig returns a DefaultConfig wired to s3 with the given compression_format,
	// so ValidateConfig only fails on the compression tuning options under test.
	validCompressionConfig := func(format string) *Config {
		cfg := DefaultConfig()
		cfg.General.RemoteStorage = "s3"
		cfg.S3.CompressionFormat = format
		return cfg
	}
	cases := []struct {
		name           string
		format         string
		useMultiThread bool
		threads        int
		bufferSize     int
		wantErr        bool
	}{
		{"zstd defaults", "zstd", false, 0, 0, false},
		{"zstd multi-thread 4 threads 4MB window", "zstd", true, 4, 4 << 20, false},
		{"zstd window not power of two", "zstd", true, 0, 4<<20 - 1, true},
		{"zstd window too small", "zstd", false, 0, 512, true},
		{"zstd window too large", "zstd", false, 0, 1 << 30, true},
		{"gzip multi-thread 1MB block", "gzip", true, 0, 1 << 20, false},
		{"gzip multi-thread block too small", "gzip", true, 0, 16384, true},
		{"gzip single-thread 32KB window", "gzip", false, 0, 32768, false},
		{"gzip single-thread window too large", "gzip", false, 0, 65536, true},
		// unsupported formats relax instead of failing: the default compression_use_multi_thread=true
		// must not break them, and the knobs are no-ops there, see https://github.com/Altinity/clickhouse-backup/issues/1378
		{"multi_thread on unsupported format", "brotli", true, 0, 0, false},
		{"buffer_size on unsupported format", "brotli", false, 0, 1024, false},
		{"negative threads", "zstd", true, -1, 0, true},
		{"threads set without multi_thread", "zstd", false, 4, 0, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validCompressionConfig(tc.format)
			cfg.General.CompressionUseMultiThread = tc.useMultiThread
			cfg.General.CompressionThreads = tc.threads
			cfg.General.CompressionBufferSize = tc.bufferSize
			err := ValidateConfig(cfg)
			if tc.wantErr && err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("unexpected error for %s: %v", tc.name, err)
			}
			// on formats that don't support multi-thread the knob must be silently disabled, not honored
			multiThreadSupported := tc.format == "zstd" || tc.format == "gzip" || tc.format == "gz"
			if !multiThreadSupported && cfg.General.CompressionUseMultiThread {
				t.Fatalf("expected compression_use_multi_thread to be disabled for unsupported format %s", tc.format)
			}
		})
	}
}

func TestLoadConfigErrors(t *testing.T) {
	writeConfig := func(t *testing.T, content string) string {
		configPath := filepath.Join(t.TempDir(), "config.yml")
		if err := os.WriteFile(configPath, []byte(content), 0644); err != nil {
			t.Fatalf("can't write config file: %v", err)
		}
		return configPath
	}
	requireErrContains := func(t *testing.T, err error, want string) {
		if err == nil {
			t.Fatalf("expected error containing %q, got nil", want)
		}
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("expected error containing %q, got: %v", want, err)
		}
	}

	t.Run("missing file is tolerated", func(t *testing.T) {
		cfg, err := LoadConfig(filepath.Join(t.TempDir(), "nonexistent.yml"))
		if err != nil {
			t.Fatalf("missing config file must fall back to defaults, got: %v", err)
		}
		if cfg.General.RemoteStorage != "none" {
			t.Fatalf("expected default remote_storage none, got %q", cfg.General.RemoteStorage)
		}
	})
	t.Run("unreadable file", func(t *testing.T) {
		// a directory exists but can't be read as a file
		_, err := LoadConfig(t.TempDir())
		requireErrContains(t, err, "can't open config file")
	})
	t.Run("invalid yaml", func(t *testing.T) {
		_, err := LoadConfig(writeConfig(t, "general: [unclosed\n\tbroken"))
		requireErrContains(t, err, "can't parse config file")
	})
	t.Run("envconfig type mismatch", func(t *testing.T) {
		t.Setenv("UPLOAD_CONCURRENCY", "not-a-number")
		_, err := LoadConfig(writeConfig(t, "general:\n  remote_storage: \"none\"\n"))
		requireErrContains(t, err, "envconfig.Process")
	})
	t.Run("validation failure propagated", func(t *testing.T) {
		_, err := LoadConfig(writeConfig(t, "general:\n  remote_storage: \"banana\"\n"))
		requireErrContains(t, err, "LoadConfig ValidateConfig")
		requireErrContains(t, err, "unknown remote storage")
	})
}

func TestLoadConfigMultipartDownloadType(t *testing.T) {
	writeConfig := func(content string) string {
		configPath := filepath.Join(t.TempDir(), "config.yml")
		if err := os.WriteFile(configPath, []byte(content), 0644); err != nil {
			t.Fatalf("can't write config file: %v", err)
		}
		return configPath
	}
	omitted := "general:\n  remote_storage: \"none\"\n"
	cfg, err := LoadConfig(writeConfig(omitted))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.S3.MultipartDownloadType != "range" {
		t.Fatalf("expected omitted multipart_download_type to stay %q, got %q", "range", cfg.S3.MultipartDownloadType)
	}

	cfg, err = LoadConfig(writeConfig(omitted + "s3:\n  multipart_download_type: part\n"))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.S3.MultipartDownloadType != "part" {
		t.Fatalf("expected multipart_download_type %q, got %q", "part", cfg.S3.MultipartDownloadType)
	}

	t.Setenv("S3_MULTIPART_DOWNLOAD_TYPE", "part")
	cfg, err = LoadConfig(writeConfig(omitted))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.S3.MultipartDownloadType != "part" {
		t.Fatalf("expected S3_MULTIPART_DOWNLOAD_TYPE to override omitted yaml key to %q, got %q", "part", cfg.S3.MultipartDownloadType)
	}
}

func TestValidateConfigErrors(t *testing.T) {
	if got := DefaultConfig().S3.MultipartDownloadType; got != "range" {
		t.Fatalf("expected default multipart_download_type %q, got %q", "range", got)
	}
	cases := []struct {
		name    string
		mutate  func(cfg *Config)
		wantErr string
	}{
		{"valid default config", func(cfg *Config) {}, ""},
		{"absolute disk_mapping", func(cfg *Config) {
			cfg.ClickHouse.DiskMapping = map[string]string{"default": "/var/lib/clickhouse"}
		}, ""},
		{"relative disk_mapping", func(cfg *Config) {
			cfg.ClickHouse.DiskMapping = map[string]string{"default": "var/lib/clickhouse"}
		}, `clickhouse->disk_mapping["default"]="var/lib/clickhouse" is invalid, it must be an absolute path`},
		{"bad s3 retry_mode", func(cfg *Config) {
			cfg.General.RemoteStorage = "s3"
			cfg.S3.RetryMode = "aggressive"
		}, "ValidateConfig ParseRetryMode"},
		{"bad s3 http_idle_conn_timeout", func(cfg *Config) {
			cfg.General.RemoteStorage = "s3"
			cfg.S3.HTTPIdleConnTimeout = "1parsec"
		}, "invalid s3 http_idle_conn_timeout"},
		{"gcs allow_multipart_upload with default config", func(cfg *Config) {
			cfg.General.RemoteStorage = "gcs"
			cfg.GCS.AllowMultipartUpload = true
		}, ""},
		{"gcs allow_multipart_upload incompatible with endpoint", func(cfg *Config) {
			cfg.General.RemoteStorage = "gcs"
			cfg.GCS.AllowMultipartUpload = true
			cfg.GCS.Endpoint = "http://gcs:8080/storage/v1/"
		}, "gcs `allow_multipart_upload` requires gRPC client and is not compatible with `endpoint`"},
		{"gcs allow_multipart_upload incompatible with force_http", func(cfg *Config) {
			cfg.General.RemoteStorage = "gcs"
			cfg.GCS.AllowMultipartUpload = true
			cfg.GCS.ForceHttp = true
		}, "gcs `allow_multipart_upload` requires gRPC client and is not compatible with `force_http`"},
		{"gcs allow_multipart_upload incompatible with encryption_key", func(cfg *Config) {
			cfg.General.RemoteStorage = "gcs"
			cfg.GCS.AllowMultipartUpload = true
			cfg.GCS.EncryptionKey = "dGVzdC1rZXktdGVzdC1rZXktdGVzdC1rZXktdGVzdA=="
		}, "gcs `allow_multipart_upload` is not compatible with `encryption_key`"},
		{"gcs allow_multipart_download with default config", func(cfg *Config) {
			cfg.General.RemoteStorage = "gcs"
			cfg.GCS.AllowMultipartDownload = true
		}, ""},
		{"gcs allow_multipart_download requires download_concurrency > 1", func(cfg *Config) {
			cfg.General.RemoteStorage = "gcs"
			cfg.GCS.AllowMultipartDownload = true
			cfg.GCS.DownloadConcurrency = 1
		}, "`allow_multipart_download` require `download_concurrency` in `gcs` section more than 1"},
		{"unknown remote storage", func(cfg *Config) {
			cfg.General.RemoteStorage = "banana"
		}, "'banana' is unknown remote storage"},
		{"ftp concurrency below download concurrency", func(cfg *Config) {
			cfg.General.RemoteStorage = "ftp"
			cfg.General.DownloadConcurrency = 4
			cfg.FTP.Concurrency = 1
		}, "FTP_CONCURRENCY=1 should be great or equal"},
		{"lz4 compression rejected", func(cfg *Config) {
			cfg.General.RemoteStorage = "s3"
			cfg.S3.CompressionFormat = "lz4"
		}, "clickhouse already compressed data by lz4"},
		{"unsupported compression format", func(cfg *Config) {
			cfg.General.RemoteStorage = "s3"
			cfg.S3.CompressionFormat = "rar"
		}, "'rar' is unsupported compression format"},
		{"bad clickhouse timeout", func(cfg *Config) {
			cfg.ClickHouse.Timeout = "1parsec"
		}, "invalid clickhouse timeout"},
		{"embedded backup restore requires timeout >= 4h", func(cfg *Config) {
			cfg.ClickHouse.UseEmbeddedBackupRestore = true
			cfg.ClickHouse.Timeout = "1h"
		}, "not enough for `use_embedded_backup_restore: true`"},
		{"freeze_by_part incompatible with embedded backup restore", func(cfg *Config) {
			cfg.ClickHouse.UseEmbeddedBackupRestore = true
			cfg.ClickHouse.Timeout = "5h"
			cfg.ClickHouse.FreezeByPart = true
		}, "`freeze_by_part: true` is not compatible with `use_embedded_backup_restore: true`"},
		{"bad cos timeout", func(cfg *Config) {
			cfg.COS.Timeout = "1parsec"
		}, "invalid cos timeout"},
		{"bad ftp timeout", func(cfg *Config) {
			cfg.FTP.Timeout = "1parsec"
		}, "invalid ftp timeout"},
		{"bad azblob timeout", func(cfg *Config) {
			cfg.AzureBlob.Timeout = "1parsec"
		}, "invalid azblob timeout"},
		{"bad s3 storage class", func(cfg *Config) {
			cfg.S3.StorageClass = "SUPER_FAST"
		}, "'SUPER_FAST' is bad S3_STORAGE_CLASS"},
		{"custom s3 storage class allowed with use_custom_storage_class", func(cfg *Config) {
			cfg.S3.UseCustomStorageClass = true
			cfg.S3.StorageClass = "SUPER_FAST"
		}, ""},
		{"multipart download requires s3 concurrency > 1", func(cfg *Config) {
			cfg.S3.AllowMultipartDownload = true
			cfg.S3.Concurrency = 1
		}, "`allow_multipart_download` require `concurrency`"},
		{"s3 multipart_download_type part", func(cfg *Config) {
			cfg.S3.MultipartDownloadType = "part"
		}, ""},
		{"s3 multipart_download_type range", func(cfg *Config) {
			cfg.S3.AllowMultipartDownload = true
			cfg.S3.Concurrency = 2
			cfg.S3.MultipartDownloadType = "range"
		}, ""},
		{"s3 multipart_download_type RANGE", func(cfg *Config) {
			cfg.S3.AllowMultipartDownload = true
			cfg.S3.Concurrency = 2
			cfg.S3.MultipartDownloadType = "RANGE"
		}, ""},
		{"s3 multipart_download_type empty", func(cfg *Config) {
			cfg.S3.MultipartDownloadType = ""
		}, "`multipart_download_type`"},
		{"s3 multipart_download_type banana", func(cfg *Config) {
			cfg.S3.MultipartDownloadType = "banana"
		}, "`multipart_download_type`"},
		{"s3 multipart_download_type parts", func(cfg *Config) {
			cfg.S3.MultipartDownloadType = "parts"
		}, "`multipart_download_type`"},
		{"api secure without certificate", func(cfg *Config) {
			cfg.API.Secure = true
		}, "api.certificate_file must be defined"},
		{"api secure without private key", func(cfg *Config) {
			cfg.API.Secure = true
			cfg.API.CertificateFile = "/nonexistent/cert.pem"
		}, "api.private_key_file must be defined"},
		{"api secure with unreadable key pair", func(cfg *Config) {
			cfg.API.Secure = true
			cfg.API.CertificateFile = "/nonexistent/cert.pem"
			cfg.API.PrivateKeyFile = "/nonexistent/key.pem"
		}, "ValidateConfig LoadX509KeyPair"},
		{"bad custom command timeout", func(cfg *Config) {
			cfg.Custom.CommandTimeout = "1parsec"
		}, "invalid custom command timeout"},
		{"empty custom command timeout", func(cfg *Config) {
			cfg.Custom.CommandTimeout = ""
		}, "empty custom command timeout"},
		{"bad retries pause", func(cfg *Config) {
			cfg.General.RetriesPause = "1parsec"
		}, "invalid retries pause"},
		{"empty retries pause", func(cfg *Config) {
			cfg.General.RetriesPause = ""
		}, "empty retries pause"},
		{"bad watch interval", func(cfg *Config) {
			cfg.General.WatchInterval = "1parsec"
		}, "invalid watch interval"},
		{"bad full interval", func(cfg *Config) {
			cfg.General.FullInterval = "1parsec"
		}, "invalid full interval for watch"},
		{"watch schedule without name", func(cfg *Config) {
			cfg.General.WatchSchedules = WatchSchedules{{Full: "@daily"}}
		}, "watch schedule requires non-empty `name`"},
		{"watch schedule invalid name", func(cfg *Config) {
			cfg.General.WatchSchedules = WatchSchedules{{Name: "bad name!", Full: "@daily"}}
		}, "only [a-zA-Z0-9_-] allowed"},
		{"watch schedule without full cron", func(cfg *Config) {
			cfg.General.WatchSchedules = WatchSchedules{{Name: "nightly"}}
		}, "requires `full` cron expression"},
		{"watch schedule bad full cron", func(cfg *Config) {
			cfg.General.WatchSchedules = WatchSchedules{{Name: "nightly", Full: "not-a-cron"}}
		}, "invalid `full` cron expression"},
		{"watch schedule bad increment cron", func(cfg *Config) {
			cfg.General.WatchSchedules = WatchSchedules{{Name: "nightly", Full: "@daily", Increment: "not-a-cron"}}
		}, "invalid `increment` cron expression"},
		{"watch schedule bad full_type", func(cfg *Config) {
			cfg.General.WatchSchedules = WatchSchedules{{Name: "nightly", Full: "@daily", FullType: "merge"}}
		}, "invalid `full_type` `merge`"},
		{"duplicate watch schedule name", func(cfg *Config) {
			cfg.General.WatchSchedules = WatchSchedules{
				{Name: "nightly", Full: "@daily"},
				{Name: "nightly", Full: "@weekly"},
			}
		}, "duplicate watch schedule name `nightly`"},
		{"watch schedule name prefix overlap", func(cfg *Config) {
			cfg.General.WatchSchedules = WatchSchedules{
				{Name: "prod", Full: "@daily"},
				{Name: "prod-eu", Full: "@daily"},
			}
		}, "backup chains will overlap"},
		{"bad api cancel_operation_timeout", func(cfg *Config) {
			cfg.API.CancelOperationTimeout = "1parsec"
		}, "invalid api.cancel_operation_timeout"},
		{"delete_batch_size zero", func(cfg *Config) {
			cfg.General.DeleteBatchSize = 0
		}, "delete_batch_size=0 is invalid"},
		{"delete_batch_size above s3 limit", func(cfg *Config) {
			cfg.General.RemoteStorage = "s3"
			cfg.General.DeleteBatchSize = 1001
		}, "delete_batch_size=1001 is invalid for s3"},
		{"delete_batch_size above 1000 allowed for gcs", func(cfg *Config) {
			cfg.General.RemoteStorage = "gcs"
			cfg.General.DeleteBatchSize = 5000
		}, ""},
		{"s3 delete_batch_min_size above delete_batch_size", func(cfg *Config) {
			cfg.General.RemoteStorage = "s3"
			cfg.General.DeleteBatchSize = 100
			cfg.S3.DeleteBatchMinSize = 101
		}, "s3->delete_batch_min_size=101 is invalid"},
		{"s3 delete_batch_min_size negative", func(cfg *Config) {
			cfg.General.RemoteStorage = "s3"
			cfg.S3.DeleteBatchMinSize = -1
		}, "s3->delete_batch_min_size=-1 is invalid"},
		{"s3 delete_batch_min_size valid", func(cfg *Config) {
			cfg.General.RemoteStorage = "s3"
			cfg.S3.DeleteBatchMinSize = 100
		}, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultConfig()
			tc.mutate(cfg)
			err := ValidateConfig(cfg)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("expected error containing %q, got: %v", tc.wantErr, err)
			}
		})
	}
}

func TestValidateObjectDiskConfig(t *testing.T) {
	storages := []struct {
		name string
		set  func(cfg *Config, path, objectDiskPath string)
	}{
		{"s3", func(cfg *Config, p, o string) { cfg.S3.Path, cfg.S3.ObjectDiskPath = p, o }},
		{"gcs", func(cfg *Config, p, o string) { cfg.GCS.Path, cfg.GCS.ObjectDiskPath = p, o }},
		{"azblob", func(cfg *Config, p, o string) { cfg.AzureBlob.Path, cfg.AzureBlob.ObjectDiskPath = p, o }},
		{"cos", func(cfg *Config, p, o string) { cfg.COS.Path, cfg.COS.ObjectDiskPath = p, o }},
		{"ftp", func(cfg *Config, p, o string) { cfg.FTP.Path, cfg.FTP.ObjectDiskPath = p, o }},
		{"sftp", func(cfg *Config, p, o string) { cfg.SFTP.Path, cfg.SFTP.ObjectDiskPath = p, o }},
	}
	cases := []struct {
		name           string
		path           string
		objectDiskPath string
		wantErr        bool
	}{
		{"both empty", "", "", true},
		{"object_disk_path without path", "", "object_disk", true},
		{"path without object_disk_path", "backup", "", true},
		{"object_disk_path is prefix of path", "object_disk/backup", "object_disk", true},
		{"equal paths", "backup", "backup", true},
		{"disjoint paths", "backup", "object_disk", false},
	}
	for _, storage := range storages {
		for _, tc := range cases {
			t.Run(storage.name+" "+tc.name, func(t *testing.T) {
				cfg := DefaultConfig()
				cfg.General.RemoteStorage = storage.name
				storage.set(cfg, tc.path, tc.objectDiskPath)
				err := ValidateObjectDiskConfig(cfg)
				if !tc.wantErr {
					if err != nil {
						t.Fatalf("unexpected error: %v", err)
					}
					return
				}
				if err == nil {
					t.Fatal("expected error, got nil")
				}
				if !strings.Contains(err.Error(), "invalid "+storage.name+"->object_disk_path") {
					t.Fatalf("expected error to mention %s->object_disk_path, got: %v", storage.name, err)
				}
			})
		}
	}
	t.Run("use_embedded_backup_restore skips validation", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.General.RemoteStorage = "s3"
		cfg.ClickHouse.UseEmbeddedBackupRestore = true
		cfg.S3.Path, cfg.S3.ObjectDiskPath = "", ""
		if err := ValidateObjectDiskConfig(cfg); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})
	t.Run("non-object-disk remote storage skips validation", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.General.RemoteStorage = "none"
		if err := ValidateObjectDiskConfig(cfg); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})
}

func TestDefaultMaxBrokenPartRatio(t *testing.T) {
	if got := DefaultConfig().General.MaxBrokenPartRatio; got != 0 {
		t.Fatalf("expected default max_broken_part_ratio to be 0, got %v", got)
	}
}

func TestValidateMaxBrokenPartRatio(t *testing.T) {
	cases := []struct {
		name    string
		ratio   float64
		wantErr bool
	}{
		{"default zero", 0, false},
		{"mid", 0.5, false},
		{"one", 1, false},
		{"negative", -0.1, true},
		{"above one", 1.5, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultConfig()
			cfg.General.RemoteStorage = "s3"
			cfg.General.MaxBrokenPartRatio = tc.ratio
			err := ValidateConfig(cfg)
			if tc.wantErr && err == nil {
				t.Fatalf("expected error for ratio %v, got nil", tc.ratio)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("unexpected error for ratio %v: %v", tc.ratio, err)
			}
		})
	}
}

func TestAllowPartialBackup(t *testing.T) {
	cases := []struct {
		name        string
		ratio       float64
		broken      int
		total       int
		wantAllowed bool
	}{
		{"no broken parts always allowed", 0, 0, 10, true},
		{"default ratio rejects any broken part", 0, 1, 10, false},
		{"broken under threshold allowed", 0.5, 4, 10, true},
		{"broken exactly at threshold allowed", 0.5, 5, 10, true},
		{"broken over threshold rejected", 0.5, 6, 10, false},
		{"zero total parts rejected when broken", 0.5, 1, 0, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := GeneralConfig{MaxBrokenPartRatio: tc.ratio}
			if got := cfg.AllowPartialBackup(tc.broken, tc.total); got != tc.wantAllowed {
				t.Fatalf("AllowPartialBackup(%d,%d) with ratio %v = %v, want %v", tc.broken, tc.total, tc.ratio, got, tc.wantAllowed)
			}
		})
	}
}

func TestDefaultCompleteResumableAfterRestartCommands(t *testing.T) {
	cfg := DefaultConfig()

	for _, command := range []string{"upload", "download"} {
		if !cfg.API.IsCompleteResumableAfterRestartCommand(command) {
			t.Fatalf("expected %q to be allowed for automatic resume after restart", command)
		}
	}

	for _, command := range []string{"create", "restore"} {
		if cfg.API.IsCompleteResumableAfterRestartCommand(command) {
			t.Fatalf("expected %q to require explicit opt-in for automatic resume after restart", command)
		}
	}
}

func TestConfig_ParseCallbackURL_FromYAML(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yml")
	content := "general:\n  callback_url: \"http://example.com/webhook\"\n"
	if err := os.WriteFile(configPath, []byte(content), 0644); err != nil {
		t.Fatalf("can't write config file: %v", err)
	}
	cfg, err := LoadConfig(configPath)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.General.CallbackURL != "http://example.com/webhook" {
		t.Fatalf("expected CallbackURL %q, got %q", "http://example.com/webhook", cfg.General.CallbackURL)
	}
}

func TestConfig_ParseCallbackURL_FromENV(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yml")
	content := "general:\n  callback_url: \"http://from-yaml.example/webhook\"\n"
	if err := os.WriteFile(configPath, []byte(content), 0644); err != nil {
		t.Fatalf("can't write config file: %v", err)
	}
	t.Setenv("CALLBACK_URL", "http://from-env.example/webhook")
	cfg, err := LoadConfig(configPath)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.General.CallbackURL != "http://from-env.example/webhook" {
		t.Fatalf("expected CALLBACK_URL env override %q, got %q", "http://from-env.example/webhook", cfg.General.CallbackURL)
	}
}

func TestConfig_ParseCallbackTimeout_Default(t *testing.T) {
	cfg := DefaultConfig()
	if err := ValidateConfig(cfg); err != nil {
		t.Fatalf("ValidateConfig: %v", err)
	}
	if cfg.General.CallbackTimeout != "5s" {
		t.Fatalf("expected default CallbackTimeout %q, got %q", "5s", cfg.General.CallbackTimeout)
	}
	if cfg.General.CallbackTimeoutDuration != 5*time.Second {
		t.Fatalf("expected default CallbackTimeoutDuration %v, got %v", 5*time.Second, cfg.General.CallbackTimeoutDuration)
	}
}

func TestConfig_ParseCallbackTimeout_FromYAML(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yml")
	content := "general:\n  callback_timeout: \"10s\"\n"
	if err := os.WriteFile(configPath, []byte(content), 0644); err != nil {
		t.Fatalf("can't write config file: %v", err)
	}
	cfg, err := LoadConfig(configPath)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.General.CallbackTimeout != "10s" {
		t.Fatalf("expected CallbackTimeout %q, got %q", "10s", cfg.General.CallbackTimeout)
	}
	if cfg.General.CallbackTimeoutDuration != 10*time.Second {
		t.Fatalf("expected CallbackTimeoutDuration %v, got %v", 10*time.Second, cfg.General.CallbackTimeoutDuration)
	}
}

func TestConfig_ParseCallbackTimeout_RejectsNonPositive(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yml")
	content := "general:\n  callback_timeout: \"0s\"\n"
	if err := os.WriteFile(configPath, []byte(content), 0644); err != nil {
		t.Fatalf("can't write config file: %v", err)
	}
	_, err := LoadConfig(configPath)
	if err == nil {
		t.Fatal("expected LoadConfig to reject callback_timeout: 0s")
	}
	if !strings.Contains(err.Error(), "callback timeout") {
		t.Fatalf("expected callback timeout validation error, got: %v", err)
	}
}

func TestConfig_SkipRestoreNonShardedReplicatedTables_Default(t *testing.T) {
	if cfg := DefaultConfig(); cfg.ClickHouse.SkipRestoreNonShardedReplicatedTables || cfg.ClickHouse.SkipCheckNonShardedReplicatedTablesCluster != "{cluster}" {
		t.Fatalf("expected DefaultConfig false / {cluster}, got %v / %q", cfg.ClickHouse.SkipRestoreNonShardedReplicatedTables, cfg.ClickHouse.SkipCheckNonShardedReplicatedTablesCluster)
	}
	configPath := filepath.Join(t.TempDir(), "config.yml")
	if err := os.WriteFile(configPath, []byte("general:\n  remote_storage: none\n"), 0644); err != nil {
		t.Fatalf("can't write config file: %v", err)
	}
	cfg, err := LoadConfig(configPath)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.ClickHouse.SkipRestoreNonShardedReplicatedTables {
		t.Fatal("expected default SkipRestoreNonShardedReplicatedTables false")
	}
	if cfg.ClickHouse.SkipCheckNonShardedReplicatedTablesCluster != "{cluster}" {
		t.Fatalf("expected default SkipCheckNonShardedReplicatedTablesCluster %q, got %q", "{cluster}", cfg.ClickHouse.SkipCheckNonShardedReplicatedTablesCluster)
	}
}

func TestConfig_SkipRestoreNonShardedReplicatedTables_FromYAML(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yml")
	content := "clickhouse:\n  skip_restore_non_sharded_replicated_tables: true\n  skip_check_non_sharded_replicated_tables_cluster: prod\n"
	if err := os.WriteFile(configPath, []byte(content), 0644); err != nil {
		t.Fatalf("can't write config file: %v", err)
	}
	cfg, err := LoadConfig(configPath)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if !cfg.ClickHouse.SkipRestoreNonShardedReplicatedTables {
		t.Fatal("expected SkipRestoreNonShardedReplicatedTables true")
	}
	if cfg.ClickHouse.SkipCheckNonShardedReplicatedTablesCluster != "prod" {
		t.Fatalf("expected cluster %q, got %q", "prod", cfg.ClickHouse.SkipCheckNonShardedReplicatedTablesCluster)
	}
}

func TestConfig_SkipRestoreNonShardedReplicatedTables_FromENV(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yml")
	content := "clickhouse:\n  skip_restore_non_sharded_replicated_tables: false\n  skip_check_non_sharded_replicated_tables_cluster: yaml-cluster\n"
	if err := os.WriteFile(configPath, []byte(content), 0644); err != nil {
		t.Fatalf("can't write config file: %v", err)
	}
	t.Setenv("CLICKHOUSE_SKIP_RESTORE_NON_SHARDED_REPLICATED_TABLES", "1")
	t.Setenv("CLICKHOUSE_SKIP_CHECK_NON_SHARDED_REPLICATED_TABLES_CLUSTER", "analytics")
	cfg, err := LoadConfig(configPath)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if !cfg.ClickHouse.SkipRestoreNonShardedReplicatedTables {
		t.Fatal("expected env override SkipRestoreNonShardedReplicatedTables true")
	}
	if cfg.ClickHouse.SkipCheckNonShardedReplicatedTablesCluster != "analytics" {
		t.Fatalf("expected env override cluster %q, got %q", "analytics", cfg.ClickHouse.SkipCheckNonShardedReplicatedTablesCluster)
	}
}

func TestConfig_SkipRestoreNonShardedReplicatedTables_FromENVZero(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yml")
	content := "clickhouse:\n  skip_restore_non_sharded_replicated_tables: true\n  skip_check_non_sharded_replicated_tables_cluster: prod\n"
	if err := os.WriteFile(configPath, []byte(content), 0644); err != nil {
		t.Fatalf("can't write config file: %v", err)
	}
	t.Setenv("CLICKHOUSE_SKIP_RESTORE_NON_SHARDED_REPLICATED_TABLES", "0")
	cfg, err := LoadConfig(configPath)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.ClickHouse.SkipRestoreNonShardedReplicatedTables {
		t.Fatal("expected env 0 to store SkipRestoreNonShardedReplicatedTables false")
	}
	if cfg.ClickHouse.SkipCheckNonShardedReplicatedTablesCluster != "prod" {
		t.Fatalf("expected yaml cluster %q, got %q", "prod", cfg.ClickHouse.SkipCheckNonShardedReplicatedTablesCluster)
	}
}

func TestConfig_AlwaysShardedMacros(t *testing.T) {
	if macros := DefaultConfig().ClickHouse.AlwaysShardedMacros; len(macros) != 1 || macros[0] != "shard" {
		t.Fatalf("expected DefaultConfig [shard], got %v", macros)
	}
	configPath := filepath.Join(t.TempDir(), "config.yml")
	if err := os.WriteFile(configPath, []byte("general:\n  remote_storage: none\n"), 0644); err != nil {
		t.Fatalf("can't write config file: %v", err)
	}
	t.Setenv("CLICKHOUSE_ALWAYS_SHARDED_MACROS", "shard,{layer}")
	cfg, err := LoadConfig(configPath)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if macros := cfg.ClickHouse.AlwaysShardedMacros; len(macros) != 2 || macros[0] != "shard" || macros[1] != "{layer}" {
		t.Fatalf("expected env override [shard {layer}], got %v", macros)
	}
}

func TestConfig_StatusHistorySize_Default(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yml")
	if err := os.WriteFile(configPath, []byte("general:\n  remote_storage: none\n"), 0644); err != nil {
		t.Fatalf("can't write config file: %v", err)
	}
	cfg, err := LoadConfig(configPath)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.General.StatusHistorySize != 1000 {
		t.Fatalf("expected default StatusHistorySize 1000, got %d", cfg.General.StatusHistorySize)
	}
}

func TestConfig_StatusHistorySize_FromYAML(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yml")
	if err := os.WriteFile(configPath, []byte("general:\n  status_history_size: 25\n"), 0644); err != nil {
		t.Fatalf("can't write config file: %v", err)
	}
	cfg, err := LoadConfig(configPath)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.General.StatusHistorySize != 25 {
		t.Fatalf("expected StatusHistorySize 25, got %d", cfg.General.StatusHistorySize)
	}
}

func TestConfig_StatusHistorySize_RejectsNonPositive(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yml")
	if err := os.WriteFile(configPath, []byte("general:\n  status_history_size: 0\n"), 0644); err != nil {
		t.Fatalf("can't write config file: %v", err)
	}
	_, err := LoadConfig(configPath)
	if err == nil {
		t.Fatal("expected LoadConfig to reject status_history_size: 0")
	}
	if !strings.Contains(err.Error(), "status_history_size") {
		t.Fatalf("expected status_history_size validation error, got: %v", err)
	}
}

func TestValidateConfigHTTPTimeouts(t *testing.T) {
	cases := []struct {
		name    string
		apply   func(cfg *Config)
		wantErr bool
	}{
		{"defaults", func(cfg *Config) {}, false},
		{"http2 timeouts disabled", func(cfg *Config) {
			cfg.S3.HTTP2SendPingTimeout = ""
			cfg.S3.HTTP2PingTimeout = ""
			cfg.S3.HTTP2WriteByteTimeout = ""
		}, false},
		{"invalid http_idle_conn_timeout", func(cfg *Config) { cfg.S3.HTTPIdleConnTimeout = "30" }, true},
		{"invalid http2_send_ping_timeout", func(cfg *Config) { cfg.S3.HTTP2SendPingTimeout = "wrong" }, true},
		{"invalid http2_ping_timeout", func(cfg *Config) { cfg.S3.HTTP2PingTimeout = "wrong" }, true},
		{"invalid http2_write_byte_timeout", func(cfg *Config) { cfg.S3.HTTP2WriteByteTimeout = "wrong" }, true},
		{"timeout as bare seconds", func(cfg *Config) { cfg.S3.Timeout = "3000" }, false},
		{"timeout disabled", func(cfg *Config) { cfg.S3.Timeout = "" }, false},
		{"invalid timeout", func(cfg *Config) { cfg.S3.Timeout = "wrong" }, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultConfig()
			cfg.General.RemoteStorage = "s3"
			tc.apply(cfg)
			err := ValidateConfig(cfg)
			if tc.wantErr && err == nil {
				t.Fatalf("expected error, got nil")
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestValidateConfigS3AuthorizationTokenFile(t *testing.T) {
	cases := []struct {
		name    string
		env     map[string]string
		apply   func(cfg *Config)
		wantErr string
	}{
		{"token file alone", nil, func(cfg *Config) {}, ""},
		{"https endpoint", nil, func(cfg *Config) { cfg.S3.Endpoint = "https://storage.example.com" }, ""},
		{"disable_cert_verification", nil, func(cfg *Config) { cfg.S3.DisableCertVerification = true }, ""},
		{"access_key", nil, func(cfg *Config) { cfg.S3.AccessKey = "key" }, "not compatible with `access_key` and `secret_key`"},
		{"secret_key", nil, func(cfg *Config) { cfg.S3.SecretKey = "secret" }, "not compatible with `access_key` and `secret_key`"},
		{"assume_role_arn", nil, func(cfg *Config) { cfg.S3.AssumeRoleARN = "arn:aws:iam::123456789012:role/backup" }, "not compatible with `assume_role_arn`"},
		{"AWS_ROLE_ARN", map[string]string{"AWS_ROLE_ARN": "arn:aws:iam::123456789012:role/backup"}, func(cfg *Config) {}, "not compatible with AWS_ROLE_ARN and AWS_WEB_IDENTITY_TOKEN_FILE"},
		{"AWS_WEB_IDENTITY_TOKEN_FILE", map[string]string{"AWS_WEB_IDENTITY_TOKEN_FILE": "/var/run/secrets/token"}, func(cfg *Config) {}, "not compatible with AWS_ROLE_ARN and AWS_WEB_IDENTITY_TOKEN_FILE"},
		{"disable_ssl", nil, func(cfg *Config) { cfg.S3.DisableSSL = true }, "requires HTTPS and is not compatible with `disable_ssl: true`"},
		{"http endpoint", nil, func(cfg *Config) { cfg.S3.Endpoint = "HTTP://minio:9000" }, "requires HTTPS and is not compatible with `endpoint: HTTP://minio:9000`"},
		{"without token file", map[string]string{"AWS_ROLE_ARN": "arn:aws:iam::123456789012:role/backup"}, func(cfg *Config) {
			cfg.S3.AuthorizationTokenFile = ""
			cfg.S3.AccessKey = "key"
			cfg.S3.DisableSSL = true
		}, ""},
		{"use_embedded_backup_restore", nil, func(cfg *Config) {
			cfg.ClickHouse.UseEmbeddedBackupRestore = true
			cfg.ClickHouse.Timeout = "4h"
		}, ""},
		{"not s3 remote_storage", nil, func(cfg *Config) {
			cfg.General.RemoteStorage = "gcs"
			cfg.S3.AccessKey = "key"
			cfg.S3.DisableSSL = true
		}, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("AWS_ROLE_ARN", "")
			t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", "")
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			cfg := DefaultConfig()
			cfg.General.RemoteStorage = "s3"
			cfg.S3.AuthorizationTokenFile = "/var/run/secrets/s3/token"
			tc.apply(cfg)
			err := ValidateConfig(cfg)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("expected error containing %q, got: %v", tc.wantErr, err)
			}
		})
	}
}

func TestValidateConfigS3AuthorizationTokenFileDisableCertVerificationWarning(t *testing.T) {
	t.Setenv("AWS_ROLE_ARN", "")
	t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", "")
	var buf bytes.Buffer
	originalLogger := log.Logger
	originalGlobalLevel := zerolog.GlobalLevel()
	t.Cleanup(func() {
		log.Logger = originalLogger
		zerolog.SetGlobalLevel(originalGlobalLevel)
	})
	zerolog.SetGlobalLevel(zerolog.InfoLevel)
	log.Logger = zerolog.New(&buf)

	cfg := DefaultConfig()
	cfg.General.RemoteStorage = "s3"
	cfg.S3.AuthorizationTokenFile = "/var/run/secrets/s3/token"
	if err := ValidateConfig(cfg); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if strings.Contains(buf.String(), "disable_cert_verification") {
		t.Fatalf("unexpected warning: %s", buf.String())
	}
	cfg.S3.DisableCertVerification = true
	if err := ValidateConfig(cfg); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(buf.String(), `"level":"warn"`) || !strings.Contains(buf.String(), "`authorization_token_file` with `disable_cert_verification: true`") {
		t.Fatalf("expected disable_cert_verification warning, got: %s", buf.String())
	}
}

func TestLoadConfigS3AuthorizationTokenFileFromEnv(t *testing.T) {
	t.Setenv("AWS_ROLE_ARN", "")
	t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", "")
	t.Setenv("S3_AUTHORIZATION_TOKEN_FILE", "/var/run/secrets/s3/token")
	cfg, err := LoadConfig(filepath.Join(t.TempDir(), "nonexistent.yml"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.S3.AuthorizationTokenFile != "/var/run/secrets/s3/token" {
		t.Fatalf("expected authorization_token_file from S3_AUTHORIZATION_TOKEN_FILE, got %q", cfg.S3.AuthorizationTokenFile)
	}
}

func TestParseDurationOrSeconds(t *testing.T) {
	for value, expected := range map[string]time.Duration{
		"3000": 3000 * time.Second,
		"0":    0,
		"30m":  30 * time.Minute,
		"90s":  90 * time.Second,
	} {
		d, err := ParseDurationOrSeconds(value)
		if err != nil {
			t.Fatalf("%s: unexpected error: %v", value, err)
		}
		if d != expected {
			t.Fatalf("%s: expected %s, got %s", value, expected, d)
		}
	}
	if _, err := ParseDurationOrSeconds("3000ms_wrong"); err == nil {
		t.Fatalf("expected error, got nil")
	}
}
