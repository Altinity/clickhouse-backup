# Kubernetes secret references in config — design (issue #1145)

## Intent

Allow credentials (and any other string config value) to be stored in Kubernetes
Secrets and referenced from the YAML config instead of being written inline:

```yaml
clickhouse:
  username: kubernetes/clickhouse-credentials/username
  password: kubernetes/clickhouse-credentials/password
```

The tool fetches the secret via the Kubernetes API on every config load/reload,
so rotated secrets are picked up by the long-running `server`/`watch` commands
on their next reload. All reload paths (server.go:3069, backup/watch.go:148,
backup/watch_schedule.go:176) already funnel through `config.LoadConfig()`
(pkg/config/config.go:638), so hooking there covers every reload for free.

## Goals

- Any **string field** of the config struct may hold a secret reference
  (generic reflection scan — no per-field whitelist to maintain).
- Syntax: `kubernetes/<secretName>/<keyName>` (namespace = pod's own) or
  `kubernetes/<namespace>/<secretName>/<keyName>`. The prefix `kubernetes/` is
  reserved in config string values.
- Value comes from `Secret.Data[key]`, falling back to `Secret.StringData[key]`;
  stored into the config **verbatim** (no trimming).
- Zero impact when no reference is present: the k8s client is built lazily, only
  after the scan finds at least one `kubernetes/` value.
- Failure to fetch (no cluster, RBAC denied, secret/key missing) → `LoadConfig`
  returns an error; existing reload code logs and keeps the previous config.
- Unit tests only, using `k8s.io/client-go/kubernetes/fake` (no cluster, no envtest).

## Non-goals / limitations (accepted for v1)

- Map and slice element values are not scanned (no credential fields live there).
- No cache TTL logic — one fetch per `LoadConfig` call, with an in-call memo so
  the same secret referenced by several fields is fetched once.
- `print-config` will print the resolved secret (it already prints inline
  passwords in plaintext today — behavior unchanged).
- No ConfigMap support, no automatic client cert reload (out of scope of #1145).

## Approach (chosen: 1 of 3 considered)

1. **client-go generic resolver** — chosen. `k8s.io/client-go` gives the real
   client (`rest.InClusterConfig()` with kubeconfig fallback for local runs) and
   the off-the-shelf fake clientset for unit tests.
2. Per-field whitelist — more code to maintain, same mechanism; rejected.
3. Hand-rolled minimal HTTPS client to the k8s API — lighter dependency but the
   fake API for tests must be hand-built; user asked for the library-native way.

## Design decisions

- New file `pkg/config/kubernetes_secrets.go` (package `config`).
- Parse helper: `parseKubernetesSecretRef(value, defaultNamespace string) (ns, secret, key string, err error)`
  — splits on `/`, requires exactly 2 or 3 segments after the prefix.
- Resolver: `resolveKubernetesSecrets(ctx, cfg *Config, client kubernetes.Interface, defaultNamespace string) error`
  — recursive reflect walk over settable string fields (deref pointers); for each
  ref: parse → `client.CoreV1().Secrets(ns).Get(ctx, name, metav1.GetOptions{})`
  (memoized per call) → key lookup (missing key/secret → error wrapping the
  reference) → field set.
- Lazy entry point: `applyKubernetesSecretRefs(cfg *Config) error` — one scan
  collects refs; if none, returns nil without touching the factory; otherwise
  builds the client via a package-level factory variable under a 10 s timeout
  context (long-running reloads and `print-config` on a broken cluster fail fast
  instead of hanging).
- Factory: `var newKubernetesClient func(ctx) (kubernetes.Interface, string, error)`;
  default impl: InClusterConfig → fallback `clientcmd` deferred loading rules;
  default namespace: `$POD_NAMESPACE` env, else the SA namespace file
  (`/var/run/secrets/kubernetes.io/serviceaccount/namespace`, path behind a
  package var so tests can point it at a temp file), else `"default"`.
  Tests override the factory to return `fake.NewSimpleClientset(...)`.
- Hook site: inside `LoadConfig`, right after the `envconfig.Process` block, so
  env overrides may themselves be secret refs.
- Dependencies: `k8s.io/client-go`, `k8s.io/api`, `k8s.io/apimachinery` at
  `@latest` (Go 1.27 floor in go.mod is fine for current client-go).

## Testing (unit only)

- Parser: 2-segment, 3-segment, wrong segment counts, embedded slashes error.
- Resolver with fake clientset: Data, StringData fallback, default-ns and
  explicit-ns, missing secret, missing key, memoized duplicate fetch, non-ref
  strings untouched, nested structs reached.
- `LoadConfig`: temp YAML with a ref + fake factory → resolved value; missing
  secret → error; no refs → factory never called (assert via panicking factory).
- Namespace file override; `POD_NAMESPACE` precedence.
