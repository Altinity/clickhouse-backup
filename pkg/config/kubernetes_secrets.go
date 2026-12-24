package config

import (
	"context"
	"fmt"
	"reflect"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// k8sSecretPrefix marks a config string value as a reference to a Kubernetes Secret.
// The prefix is reserved: any string config value starting with it must be a valid
// "kubernetes/[namespace/]secretName/keyName" reference.
const k8sSecretPrefix = "kubernetes/"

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
	for _, segment := range []string{namespace, secretName, secretKey} {
		if segment == "" {
			return "", "", "", fmt.Errorf("invalid kubernetes secret ref %q: empty segment", value)
		}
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
			return fmt.Errorf("kubernetes secret ref %q: %w", value, err)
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
