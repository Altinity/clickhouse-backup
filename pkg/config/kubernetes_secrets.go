package config

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

// k8sSecretPrefix marks a config string value as a reference to a Kubernetes Secret.
// The prefix is reserved: any string config value starting with it must be a valid
// "kubernetes/[namespace/]secretName/keyName" reference.
const k8sSecretPrefix = "kubernetes/"

// errKubernetesSecretUnavailable - secret can't be fetched, unlike an invalid ref it is not an error in the config itself
var errKubernetesSecretUnavailable = errors.New("kubernetes secret unavailable")

// parseKubernetesSecretRef splits a "kubernetes/[namespace/]secretName/keyName" value,
// using defaultNamespace when the reference omits the namespace.
func parseKubernetesSecretRef(value, defaultNamespace string) (namespace, secretName, secretKey string, err error) {
	parts := strings.Split(strings.TrimPrefix(value, k8sSecretPrefix), "/")
	switch len(parts) {
	case 2:
		namespace, secretName, secretKey = defaultNamespace, parts[0], parts[1]
	case 3:
		namespace, secretName, secretKey = parts[0], parts[1], parts[2]
	default:
		return "", "", "", fmt.Errorf("invalid kubernetes secret ref %q: expected kubernetes/[namespace/]secretName/keyName", value)
	}
	if slices.Contains([]string{namespace, secretName, secretKey}, "") {
		return "", "", "", fmt.Errorf("invalid kubernetes secret ref %q: empty segment", value)
	}
	return namespace, secretName, secretKey, nil
}

// resolveKubernetesSecrets walks every settable string field of cfg (recursing into
// nested structs, skipping maps and slices) and replaces values referencing a
// Kubernetes Secret with the secret data, verbatim. Each secret is fetched once per call.
func resolveKubernetesSecrets(ctx context.Context, cfg *Config, client kubernetes.Interface, defaultNamespace string) error {
	memo := map[string]*corev1.Secret{}
	return walkSecretRefs(ctx, reflect.ValueOf(cfg).Elem(), client, defaultNamespace, memo)
}

func walkSecretRefs(ctx context.Context, v reflect.Value, client kubernetes.Interface, defaultNamespace string, memo map[string]*corev1.Secret) error {
	switch v.Kind() {
	case reflect.Pointer:
		if v.IsNil() {
			return nil
		}
		return walkSecretRefs(ctx, v.Elem(), client, defaultNamespace, memo)
	case reflect.Struct:
		for i := v.NumField() - 1; i >= 0; i-- {
			field := v.Type().Field(i)
			if field.IsExported() {
				if err := walkSecretRefs(ctx, v.Field(i), client, defaultNamespace, memo); err != nil {
					return err
				}
			}
		}
	case reflect.String:
		value := v.String()
		if !strings.HasPrefix(value, k8sSecretPrefix) {
			return nil
		}
		namespace, secretName, secretKey, err := parseKubernetesSecretRef(value, defaultNamespace)
		if err != nil {
			return err
		}
		secret, err := getSecretMemoized(ctx, client, memo, namespace, secretName)
		if err != nil {
			return fmt.Errorf("kubernetes secret ref %q: %w: %w", value, errKubernetesSecretUnavailable, err)
		}
		data, ok := secret.Data[secretKey]
		if !ok {
			var stringValue string
			stringValue, ok = secret.StringData[secretKey]
			if !ok {
				return fmt.Errorf("kubernetes secret ref %q: key %q not found in secret %s/%s", value, secretKey, namespace, secretName)
			}
			data = []byte(stringValue)
		}
		if !v.CanSet() {
			return fmt.Errorf("kubernetes secret ref %q: target field is not settable", value)
		}
		v.SetString(string(data)) // verbatim, no trimming
	}
	// Map/Slice/Array/other kinds: not scanned, see design doc limitations.
	return nil
}

func getSecretMemoized(ctx context.Context, client kubernetes.Interface, memo map[string]*corev1.Secret, namespace, name string) (*corev1.Secret, error) {
	key := namespace + "/" + name
	if secret, ok := memo[key]; ok {
		return secret, nil
	}
	secret, err := client.CoreV1().Secrets(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	memo[key] = secret
	return secret, nil
}

// newKubernetesClient builds the client used to resolve secret refs and reports the
// default namespace for refs that omit one. Overridden in tests with a fake clientset.
var newKubernetesClient = defaultKubernetesClientFactory

// k8sNamespaceFile is the in-cluster namespace file, a var so tests can point it elsewhere.
var k8sNamespaceFile = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"

// k8sClientTimeout bounds secret resolution so config reloads and `print-config` on a
// broken cluster fail fast instead of hanging.
const k8sClientTimeout = 10 * time.Second

func defaultKubernetesClientFactory(ctx context.Context) (kubernetes.Interface, string, error) {
	restCfg, err := rest.InClusterConfig()
	if err != nil {
		loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
		restCfg, err = clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
			loadingRules, &clientcmd.ConfigOverrides{},
		).ClientConfig()
		if err != nil {
			return nil, "", err
		}
	}
	client, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		return nil, "", err
	}
	namespace, err := defaultPodNamespace()
	if err != nil {
		return nil, "", err
	}
	return client, namespace, nil
}

// defaultPodNamespace returns $POD_NAMESPACE, then the in-cluster namespace file, then "default".
func defaultPodNamespace() (string, error) {
	if ns := os.Getenv("POD_NAMESPACE"); ns != "" {
		return ns, nil
	}
	data, err := os.ReadFile(k8sNamespaceFile)
	if err != nil {
		if os.IsNotExist(err) {
			return "default", nil
		}
		return "", err
	}
	return strings.TrimSpace(string(data)), nil
}

// applyKubernetesSecretRefs resolves every kubernetes/ secret ref in cfg.
// The k8s client is built lazily: a config without refs never touches the factory.
func applyKubernetesSecretRefs(cfg *Config) error {
	if !hasKubernetesSecretRef(reflect.ValueOf(cfg).Elem()) {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), k8sClientTimeout)
	defer cancel()
	client, defaultNamespace, err := newKubernetesClient(ctx)
	if err != nil {
		return fmt.Errorf("can't init kubernetes client to resolve secret refs: %w: %w", errKubernetesSecretUnavailable, err)
	}
	return resolveKubernetesSecrets(ctx, cfg, client, defaultNamespace)
}

// hasKubernetesSecretRef scans string fields for the reserved prefix without resolving anything.
func hasKubernetesSecretRef(v reflect.Value) bool {
	switch v.Kind() {
	case reflect.Pointer:
		return !v.IsNil() && hasKubernetesSecretRef(v.Elem())
	case reflect.Struct:
		for i := v.NumField() - 1; i >= 0; i-- {
			if v.Type().Field(i).IsExported() && hasKubernetesSecretRef(v.Field(i)) {
				return true
			}
		}
	case reflect.String:
		return strings.HasPrefix(v.String(), k8sSecretPrefix)
	}
	return false
}
