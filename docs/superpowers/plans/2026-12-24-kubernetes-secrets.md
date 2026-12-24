# Kubernetes secret references in config (issue #1145) — Implementation Plan

**Goal:** let any string config value reference a Kubernetes Secret (`kubernetes/[ns/]<secret>/<key>`), resolved via client-go on every `config.LoadConfig`.

**Architecture:** generic reflection scan inside `LoadConfig` (pkg/config/config.go:638, after `envconfig.Process`), lazy client construction behind an overridable package-level factory; unit tests inject `k8s.io/client-go/kubernetes/fake`.

**Tech Stack:** Go 1.27, k8s.io/client-go + k8s.io/api + k8s.io/apimachinery, standard `testing`.

**Spec:** `docs/superpowers/specs/2026-12-24-kubernetes-secrets-design.md`

## Global constraints

- Tests: unit tests only, fake clientset, no cluster, no envtest, no new test frameworks.
- Secret values are written to config fields **verbatim** — never trimmed.
- Missing secret, missing key, bad ref syntax, unreachable API → `LoadConfig` returns wrapped error.
- No k8s client is ever constructed when the config contains no `kubernetes/` reference.
- Commit messages in English (user AGENTS.md).

## Review Focus

- Reload keeps old config on failure: resolver error must surface as a `LoadConfig` error (existing callers log and continue) — pinned by Task 2 error-path test.
- Broken/absent cluster with a ref configured must fail fast, not hang: 10 s timeout context in the lazy entry point — pinned by Task 2 (timeout constant checked in code, behavior covered by factory-error test).
- Same secret referenced by two fields → exactly one API GET, both fields set — Task 1 memo test.
- Env-provided value (`CLICKHOUSE_PASSWORD=kubernetes/s/k`) resolves too (hook placed after envconfig) — Task 2 env test.
- `print-config` prints resolved value (accepted, matches current plaintext-password behavior) — no test, documented in ReadMe.

---

### Task 1: Secret-ref parser + resolver with fake clientset

**Files:**
- Create: `pkg/config/kubernetes_secrets.go`
- Test: `pkg/config/kubernetes_secrets_test.go`
- Modify: `go.mod`/`go.sum` (`go get k8s.io/client-go@latest k8s.io/api@latest k8s.io/apimachinery@latest`)

**Interfaces:**
- Consumes: nothing from other tasks.
- Produces (used by Task 2):
  - `const k8sSecretPrefix = "kubernetes/"`
  - `func parseKubernetesSecretRef(value, defaultNamespace string) (namespace, secretName, secretKey string, err error)`
  - `func resolveKubernetesSecrets(ctx context.Context, cfg *Config, client kubernetes.Interface, defaultNamespace string) error`

- [ ] **Step 1: add the three k8s modules** — `go get k8s.io/client-go@latest k8s.io/api@latest k8s.io/apimachinery@latest && go mod tidy`; expect versions in `go.mod` require block, `go build ./...` still green.

- [ ] **Step 2: write failing tests** in `pkg/config/kubernetes_secrets_test.go`:
  - `TestParseKubernetesSecretRef`: `kubernetes/s/k` + ns `"default"` → `("default","s","k",nil)`; `kubernetes/ns1/s/k` → `("ns1","s","k",nil)`; `kubernetes/onlyone`, `kubernetes/a/b/c/d`, `kubernetes//k`, empty segments → error mentioning the value.
  - `TestResolveKubernetesSecrets` with `fake.NewSimpleClientset` seeded with Secret `default/clickhouse-credentials` `Data:{"username":"backup_user","password":"s3cret\n"}` and Secret `other-ns/acc` `StringData:{"user":"u2"}`:
    - cfg fixture: `cfg := DefaultConfig(); cfg.ClickHouse.Username = "kubernetes/clickhouse-credentials/username"; cfg.ClickHouse.Password = "kubernetes/clickhouse-credentials/password"` → after resolve: `"backup_user"`, `"s3cret\n"` (verbatim, trailing `\n` kept).
    - 3-segment ref on nested struct field (e.g. `cfg.API.Username = "kubernetes/other-ns/acc/user"`) → `"u2"` (StringData fallback).
    - missing secret → error text contains `not found`; missing key → error text contains the key name.
    - non-ref values and empty strings untouched.
    - memoization: both username+password refs, fake clientset built from a reactor counting `Get` on `secrets` resource → exactly 1 GET (use `fakeClient.PrependReactor("get","secrets",f)` counter).
    - map/slice fields are not scanned: set `cfg.ClickHouse.Settings["x"] = "kubernetes/clickhouse-credentials/username"` (or another map field) and assert it stays unchanged.

- [ ] **Step 3: run to verify failure** — `go test ./pkg/config/ -run 'Kubernetes'` → compile failure (undefined symbols).

- [ ] **Step 4: implement** `pkg/config/kubernetes_secrets.go`:
  - `parseKubernetesSecretRef`: `strings.TrimPrefix(value, k8sSecretPrefix)` then `strings.Split(rest,"/")`; len 2 → `(defaultNamespace, parts[0], parts[1])`, len 3 → `(parts[0],parts[1],parts[2])`; any empty segment or other lengths → error.
  - `resolveKubernetesSecrets`: walk `reflect.ValueOf(cfg).Elem()`, recursing into struct fields; deref pointers; `Kind()==String && strings.HasPrefix(v,k8sSecretPrefix)` → parse, fetch via `client.CoreV1().Secrets(ns).Get(ctx, name, metav1.GetOptions{})` with a local `map[string]*corev1.Secret` memo keyed `ns/name`; value = `Data[key]`, fallback `StringData[key]`; missing → `fmt.Errorf("kubernetes secret ref %q: ...")`; settable check before `SetString`. Skip Map/Slice/Array fields entirely (do not descend).
  - Wrap client Get errors: `fmt.Errorf("kubernetes secret ref %q: %w", v, err)`.

- [ ] **Step 5: run tests green** — `go test ./pkg/config/ -run 'Kubernetes' -v`; also `go vet ./pkg/config/`.

- [ ] **Step 6: commit** — `git add go.mod go.sum pkg/config/kubernetes_secrets.go pkg/config/kubernetes_secrets_test.go && git commit -m "Add kubernetes secret ref parser and resolver for config values"` (docs/ files committed separately in Task 3).

### Task 2: Lazy factory + LoadConfig wiring

**Files:**
- Modify: `pkg/config/kubernetes_secrets.go` (append)
- Modify: `pkg/config/config.go` (LoadConfig, ~line 653 after the envconfig block)
- Test: `pkg/config/kubernetes_secrets_test.go` (append)

**Interfaces:**
- Consumes: Task 1 symbols verbatim.
- Produces:
  - `var newKubernetesClient = defaultKubernetesClientFactory` — `func(ctx context.Context) (kubernetes.Interface, string, error)` (client, default namespace)
  - `var k8sNamespaceFile = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"`
  - `func applyKubernetesSecretRefs(cfg *Config) error`

- [ ] **Step 1: write failing LoadConfig tests**:
  - `TestLoadConfigKubernetesSecretRef`: `t.TempDir()` yaml with `general:\n  remote_storage: none\n` + `clickhouse:\n  username: kubernetes/clickhouse-credentials/username`; override `newKubernetesClient` to return `fake.NewSimpleClientset(<secret default/clickhouse-credentials username=backup_user, password=pw>)`, `"default"`, nil → `LoadConfig` returns `cfg.ClickHouse.Username == "backup_user"`.
  - `TestLoadConfigKubernetesSecretRefMissing`: ref to absent secret → `LoadConfig` returns error mentioning the ref.
  - `TestLoadConfigNoSecretRefsSkipsClient`: yaml without refs; factory stub that calls `t.Fatal` → `LoadConfig` succeeds.
  - `TestLoadConfigSecretRefFromEnv`: `t.Setenv("CLICKHOUSE_PASSWORD", "kubernetes/clickhouse-credentials/password")`, yaml has no clickhouse section → password resolved from fake (proves hook runs after envconfig).
  - `TestResolveNamespaceFile`: point `k8sNamespaceFile` (save/restore) at temp file containing `my-ns`, unset `POD_NAMESPACE`, call the namespace-defaulting helper (extract it as `func defaultPodNamespace() (string, error)`) → `"my-ns"`; `t.Setenv("POD_NAMESPACE","env-ns")` → `"env-ns"`.
- [ ] **Step 2: run, verify they fail** (undefined symbols).
- [ ] **Step 3: implement** in kubernetes_secrets.go:
  - `defaultKubernetesClientFactory`: `rest.InClusterConfig()`; on error fall back to `clientcmd.NewNonInteractiveDeferredLoadingClientConfig(clientcmd.NewDefaultClientConfigLoadingRules(), &clientcmd.ConfigOverrides{})`; `kubernetes.NewForConfig`; default ns = `defaultPodNamespace()`.
  - `defaultPodNamespace`: `$POD_NAMESPACE` → else read `k8sNamespaceFile` (trimmed) → else `"default"`.
  - `applyKubernetesSecretRefs`: reflect-scan cfg for any string field with the prefix (same walk shape as resolver, scan-only); zero refs → return nil; else `ctx,cancel := context.WithTimeout(context.Background(), 10*time.Second)`, `client, ns, err := newKubernetesClient(ctx)` (wrap error: `"can't init kubernetes client to resolve secret refs: %w"`) → `resolveKubernetesSecrets(ctx, cfg, client, ns)`.
- [ ] **Step 4: wire into LoadConfig** — in `pkg/config/config.go`, immediately after the second `envconfig.Process` block (before the upload-concurrency auto-tune comment): `if err := applyKubernetesSecretRefs(cfg); err != nil { return nil, errors.Wrap(err, "LoadConfig") }`.
- [ ] **Step 5: `go test ./pkg/config/ -v` all green**, `go build ./...`.
- [ ] **Step 6: commit** `git add pkg/config/ && git commit -m "Resolve kubernetes secret references during config load"`.

### Task 3: Docs + ChangeLog

**Files:** Modify `ReadMe.md`, `ChangeLog.md`.

- [ ] **Step 1: ReadMe** — add a subsection (near the config/credentials discussion) documenting the two syntaxes, default namespace (pod's own; `$POD_NAMESPACE` / SA file override), Data-then-StringData lookup, verbatim value (no trim), `kubernetes/` reserved prefix, lazy client (zero cost when unused), resolution on every reload → secret rotation picked up, and that `print-config` prints resolved values.
- [ ] **Step 2: ChangeLog** — unreleased entry: `add support for kubernetes secrets references in config strings (kubernetes/[namespace/]secret/key), resolved via client-go on every config reload (#1145)`.
- [ ] **Step 3: commit** `git add ReadMe.md ChangeLog.md && git commit -m "Document kubernetes secret references in config (#1145)"`.

## Self-review notes

- Spec coverage: syntax✓(T1) resolution+memo✓(T1) lazy entry+10s✓(T2) LoadConfig hook✓(T2) namespace rules✓(T2) docs✓(T3). Envtest/HTTP-fake rejected by spec → none.
- Type consistency: Task 2 consumes Task 1 symbols with identical signatures.
