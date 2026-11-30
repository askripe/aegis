package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"gopkg.in/yaml.v3"
)

func (c *V2Config) loadIngress(root *yaml.Node) error {
	values, missing, err := requiredV2(root, []string{"http", "listen"})
	if err != nil {
		return err
	}
	if len(missing) > 0 {
		return missingV2(missing...)
	}
	if !validListen(values["http.listen"]) {
		return fmt.Errorf("%w: http.listen is not of the form host:port with a decimal port 0-65535", ErrInvalid)
	}
	dedup, err := optionalDuration(root, 10*time.Minute, 2*time.Minute, 60*time.Minute, "ingress", "dedup_window")
	if err != nil {
		return err
	}
	if dedup > c.NATS.DuplicateWindow {
		return fmt.Errorf("%w: ingress.dedup_window exceeds nats.duplicate_window", ErrInvalid)
	}
	drain, err := optionalDuration(root, 5*time.Second, time.Nanosecond, 0, "ingress", "drain")
	if err != nil {
		return err
	}
	prefix, err := optionalEnum(root, "aegis.", []string{"aegis.", "aegis.shadow."}, "ingress", "subject_prefix")
	if err != nil {
		return err
	}
	ingress := &IngressConfig{
		HTTPListen: values["http.listen"], DedupWindow: dedup, Drain: drain,
		SubjectPrefix: prefix, Sources: make(map[string]SourceConfig),
	}
	sources, err := mappingAt(root, "ingress", "sources")
	if err != nil {
		return err
	}
	for _, source := range mapNames(sources) {
		if source != "alertmanager" && source != "youtrack" {
			return fmt.Errorf("%w: ingress.sources.%s is not a supported source", ErrInvalid, source)
		}
		config, err := loadIngressSource(root, source)
		if err != nil {
			return err
		}
		ingress.Sources[source] = config
	}
	c.Ingress = ingress
	return nil
}

func loadIngressSource(root *yaml.Node, source string) (SourceConfig, error) {
	base := []string{"ingress", "sources", source}
	kindPath := append(append([]string{}, base...), "auth", "kind")
	kind, present, err := scalarAt(root, kindPath...)
	if err != nil {
		return SourceConfig{}, err
	}
	if !present || strings.TrimSpace(kind) == "" {
		return SourceConfig{}, missingV2(keyAt(kindPath...))
	}
	if kind != "bearer" && kind != "header" && kind != "basic" && kind != "none" {
		return SourceConfig{}, fmt.Errorf("%w: %s has an unsupported value", ErrInvalid, keyAt(kindPath...))
	}
	result := SourceConfig{AuthKind: kind, SecretFiles: make(map[string]string), Secrets: make(map[string]string)}
	if kind == "header" {
		headerPath := append(append([]string{}, base...), "auth", "header")
		header, present, err := scalarAt(root, headerPath...)
		if err != nil {
			return SourceConfig{}, err
		}
		if !present || strings.TrimSpace(header) == "" {
			return SourceConfig{}, missingV2(keyAt(headerPath...))
		}
		if strings.ContainsAny(header, "\r\n:") {
			return SourceConfig{}, fmt.Errorf("%w: %s is not a valid HTTP header name", ErrInvalid, keyAt(headerPath...))
		}
		result.AuthHeader = header
	}
	maxBody, err := optionalSize(root, 4*1024*1024, append(append([]string{}, base...), "max_body")...)
	if err != nil {
		return SourceConfig{}, err
	}
	result.MaxBody = maxBody
	if kind == "none" {
		return result, nil
	}
	files, err := mappingAt(root, append(append([]string{}, base...), "auth", "secret_files")...)
	if err != nil {
		return SourceConfig{}, err
	}
	names := mapNames(files)
	if len(names) == 0 {
		return SourceConfig{}, missingV2(keyAt(append(append([]string{}, base...), "auth", "secret_files")...))
	}
	for _, principal := range names {
		if !principalPattern.MatchString(principal) {
			return SourceConfig{}, fmt.Errorf("%w: %s.auth.secret_files has an invalid principal name", ErrInvalid, keyAt(base...))
		}
		path, present, err := scalarAt(files, principal)
		if err != nil {
			return SourceConfig{}, err
		}
		key := keyAt(append(append([]string{}, base...), "auth", "secret_files", principal)...)
		if !present || strings.TrimSpace(path) == "" {
			return SourceConfig{}, missingV2(key)
		}
		secretValue, err := readIngressCredential(path, key)
		if err != nil {
			return SourceConfig{}, err
		}
		result.SecretFiles[principal] = path
		result.Secrets[principal] = secretValue
	}
	return result, nil
}

// Ingress credentials are startup-only and do not use the rotating upstream
// token-source contract. Header secrets still must be nonempty and one line.
func readIngressCredential(path, key string) (string, error) {
	if !filepath.IsAbs(path) {
		return "", fmt.Errorf("%w: %s is not an absolute path", ErrInvalid, key)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("%w: %s is not readable", ErrInvalid, key)
	}
	value := strings.TrimSuffix(string(data), "\n")
	if value == "" {
		return "", fmt.Errorf("%w: %s is empty", ErrInvalid, key)
	}
	if !utf8.ValidString(value) || strings.ContainsAny(value, "\r\n") {
		return "", fmt.Errorf("%w: %s is not a single-line UTF-8 secret", ErrInvalid, key)
	}
	return value, nil
}
