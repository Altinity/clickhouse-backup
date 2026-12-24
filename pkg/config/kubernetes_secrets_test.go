package config

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func fakeSecretClient(objs ...runtime.Object) *fake.Clientset {
	return fake.NewSimpleClientset(objs...)
}

func credentialsSecret() *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "clickhouse-credentials"},
		Data: map[string][]byte{
			"username": []byte("backup_user"),
			"password": []byte("s3cret\n"),
		},
	}
}

func TestParseKubernetesSecretRef(t *testing.T) {
	cases := []struct {
		value                     string
		wantNs, wantName, wantKey string
		wantErr                   bool
	}{
		{"kubernetes/s/k", "default", "s", "k", false},
		{"kubernetes/ns1/s/k", "ns1", "s", "k", false},
		{"kubernetes/onlyone", "", "", "", true},
		{"kubernetes/a/b/c/d", "", "", "", true},
		{"kubernetes//k", "", "", "", true},
		{"kubernetes/s/", "", "", "", true},
	}
	for _, tc := range cases {
		ns, name, key, err := parseKubernetesSecretRef(tc.value, "default")
		if tc.wantErr {
			if err == nil {
				t.Errorf("parseKubernetesSecretRef(%q): expected error, got none", tc.value)
				continue
			}
			if !strings.Contains(err.Error(), tc.value) {
				t.Errorf("parseKubernetesSecretRef(%q): error %q must mention the value", tc.value, err)
			}
			continue
		}
		if err != nil {
			t.Errorf("parseKubernetesSecretRef(%q): unexpected error %v", tc.value, err)
			continue
		}
		if ns != tc.wantNs || name != tc.wantName || key != tc.wantKey {
			t.Errorf("parseKubernetesSecretRef(%q) = (%q,%q,%q), want (%q,%q,%q)",
				tc.value, ns, name, key, tc.wantNs, tc.wantName, tc.wantKey)
		}
	}
}

func TestResolveKubernetesSecrets(t *testing.T) {
	stringDataSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "other-ns", Name: "acc"},
		StringData: map[string]string{"user": "u2"},
	}
	ctx := context.Background()

	t.Run("resolves Data refs verbatim", func(t *testing.T) {
		client := fakeSecretClient(credentialsSecret())
		cfg := DefaultConfig()
		cfg.ClickHouse.Username = "kubernetes/clickhouse-credentials/username"
		cfg.ClickHouse.Password = "kubernetes/clickhouse-credentials/password"
		if err := resolveKubernetesSecrets(ctx, cfg, client, "default"); err != nil {
			t.Fatalf("resolveKubernetesSecrets: %v", err)
		}
		if cfg.ClickHouse.Username != "backup_user" {
			t.Errorf("username = %q, want %q", cfg.ClickHouse.Username, "backup_user")
		}
		if cfg.ClickHouse.Password != "s3cret\n" {
			t.Errorf("password = %q, want verbatim %q", cfg.ClickHouse.Password, "s3cret\n")
		}
	})

	t.Run("StringData fallback with explicit namespace", func(t *testing.T) {
		client := fakeSecretClient(stringDataSecret)
		cfg := DefaultConfig()
		cfg.API.Username = "kubernetes/other-ns/acc/user"
		if err := resolveKubernetesSecrets(ctx, cfg, client, "default"); err != nil {
			t.Fatalf("resolveKubernetesSecrets: %v", err)
		}
		if cfg.API.Username != "u2" {
			t.Errorf("api username = %q, want %q", cfg.API.Username, "u2")
		}
	})

	t.Run("missing secret is an error mentioning not found", func(t *testing.T) {
		client := fakeSecretClient()
		cfg := DefaultConfig()
		cfg.ClickHouse.Password = "kubernetes/absent/key"
		err := resolveKubernetesSecrets(ctx, cfg, client, "default")
		if err == nil || !strings.Contains(err.Error(), "not found") {
			t.Fatalf("want 'not found' error, got %v", err)
		}
	})

	t.Run("missing key is an error mentioning the key", func(t *testing.T) {
		client := fakeSecretClient(credentialsSecret())
		cfg := DefaultConfig()
		cfg.ClickHouse.Password = "kubernetes/clickhouse-credentials/nope"
		err := resolveKubernetesSecrets(ctx, cfg, client, "default")
		if err == nil || !strings.Contains(err.Error(), "nope") {
			t.Fatalf("want error mentioning key 'nope', got %v", err)
		}
	})

	t.Run("non-ref values untouched", func(t *testing.T) {
		client := fakeSecretClient(credentialsSecret())
		cfg := DefaultConfig()
		cfg.ClickHouse.Username = "plain_user"
		cfg.ClickHouse.Password = ""
		cfg.ClickHouse.Host = "localhost"
		if err := resolveKubernetesSecrets(ctx, cfg, client, "default"); err != nil {
			t.Fatalf("resolveKubernetesSecrets: %v", err)
		}
		if cfg.ClickHouse.Username != "plain_user" || cfg.ClickHouse.Password != "" || cfg.ClickHouse.Host != "localhost" {
			t.Errorf("non-ref values changed: %+v", cfg.ClickHouse)
		}
	})

	t.Run("same secret fetched once", func(t *testing.T) {
		client := fakeSecretClient(credentialsSecret())
		gets := 0
		client.PrependReactor("get", "secrets", func(action k8stesting.Action) (bool, runtime.Object, error) {
			gets++
			return false, nil, nil
		})
		cfg := DefaultConfig()
		cfg.ClickHouse.Username = "kubernetes/clickhouse-credentials/username"
		cfg.ClickHouse.Password = "kubernetes/clickhouse-credentials/password"
		if err := resolveKubernetesSecrets(ctx, cfg, client, "default"); err != nil {
			t.Fatalf("resolveKubernetesSecrets: %v", err)
		}
		if gets != 1 {
			t.Errorf("secret GET count = %d, want 1", gets)
		}
	})

	t.Run("map and slice elements are not scanned", func(t *testing.T) {
		client := fakeSecretClient(credentialsSecret())
		cfg := DefaultConfig()
		cfg.ClickHouse.DiskMapping = map[string]string{"x": "kubernetes/clickhouse-credentials/username"}
		cfg.ClickHouse.SkipTables = []string{"kubernetes/clickhouse-credentials/username"}
		if err := resolveKubernetesSecrets(ctx, cfg, client, "default"); err != nil {
			t.Fatalf("resolveKubernetesSecrets: %v", err)
		}
		if cfg.ClickHouse.DiskMapping["x"] != "kubernetes/clickhouse-credentials/username" {
			t.Errorf("map value was modified: %v", cfg.ClickHouse.DiskMapping)
		}
		if cfg.ClickHouse.SkipTables[0] != "kubernetes/clickhouse-credentials/username" {
			t.Errorf("slice element was modified: %v", cfg.ClickHouse.SkipTables)
		}
	})
}

// stubK8sFactory replaces the client factory for the duration of the test.
func stubK8sFactory(t *testing.T, factory func(ctx context.Context) (kubernetes.Interface, string, error)) {
	t.Helper()
	orig := newKubernetesClient
	newKubernetesClient = factory
	t.Cleanup(func() { newKubernetesClient = orig })
}

func fakeCredentialsFactory(t *testing.T) func(context.Context) (kubernetes.Interface, string, error) {
	t.Helper()
	return func(context.Context) (kubernetes.Interface, string, error) {
		return fakeSecretClient(credentialsSecret(), &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "acc"},
			StringData: map[string]string{"user": "u2"},
		}), "default", nil
	}
}

func writeTempConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

const baseYaml = "general:\n  remote_storage: none\n  disable_environment_override: true\n"

func TestLoadConfigKubernetesSecretRef(t *testing.T) {
	stubK8sFactory(t, fakeCredentialsFactory(t))
	path := writeTempConfig(t, baseYaml+"clickhouse:\n  username: kubernetes/clickhouse-credentials/username\n")
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.ClickHouse.Username != "backup_user" {
		t.Errorf("clickhouse username = %q, want %q", cfg.ClickHouse.Username, "backup_user")
	}
}

func TestLoadConfigKubernetesSecretRefMissing(t *testing.T) {
	stubK8sFactory(t, fakeCredentialsFactory(t))
	path := writeTempConfig(t, baseYaml+"clickhouse:\n  username: kubernetes/absent/key\n")
	_, err := LoadConfig(path)
	if err == nil || !strings.Contains(err.Error(), "kubernetes/absent/key") {
		t.Fatalf("want error mentioning the ref, got %v", err)
	}
}

func TestLoadConfigNoSecretRefsSkipsClient(t *testing.T) {
	stubK8sFactory(t, func(context.Context) (kubernetes.Interface, string, error) {
		t.Error("kubernetes client factory called without any secret ref in config")
		return nil, "", nil
	})
	path := writeTempConfig(t, baseYaml)
	if _, err := LoadConfig(path); err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
}

func TestLoadConfigSecretRefFromEnv(t *testing.T) {
	stubK8sFactory(t, fakeCredentialsFactory(t))
	t.Setenv("CLICKHOUSE_PASSWORD", "kubernetes/clickhouse-credentials/password")
	path := writeTempConfig(t, "general:\n  remote_storage: none\n")
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.ClickHouse.Password != "s3cret\n" {
		t.Errorf("clickhouse password = %q, want verbatim secret value", cfg.ClickHouse.Password)
	}
}

func TestDefaultPodNamespace(t *testing.T) {
	t.Setenv("POD_NAMESPACE", "")
	dir := t.TempDir()
	nsFile := filepath.Join(dir, "namespace")
	if err := os.WriteFile(nsFile, []byte("my-ns\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	origFile, origEnv := k8sNamespaceFile, os.Getenv("POD_NAMESPACE")
	k8sNamespaceFile = nsFile
	t.Cleanup(func() { k8sNamespaceFile = origFile; os.Setenv("POD_NAMESPACE", origEnv) })
	ns, err := defaultPodNamespace()
	if err != nil || ns != "my-ns" {
		t.Errorf("defaultPodNamespace() = %q, %v; want my-ns", ns, err)
	}
	t.Setenv("POD_NAMESPACE", "env-ns")
	if ns, err = defaultPodNamespace(); err != nil || ns != "env-ns" {
		t.Errorf("defaultPodNamespace() = %q, %v; want env-ns (POD_NAMESPACE wins)", ns, err)
	}
}
