package config

import (
	"fmt"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// LoadV2 reads path once and validates the union of the selected role
// contracts. It does not alter or delegate to the preserved v1 Load API.
// Configuration and environment credentials are captured at startup only.
func LoadV2(path string, roles []Role, getenv func(string) string) (V2Config, error) {
	if len(roles) == 0 {
		return V2Config{}, fmt.Errorf("%w: --roles is missing or empty", ErrInvalid)
	}
	if getenv == nil {
		getenv = func(string) string { return "" }
	}
	root, err := readV2Document(path)
	if err != nil {
		return V2Config{}, err
	}
	seen := make(map[Role]bool, len(roles))
	selected := make([]Role, 0, len(roles))
	for _, role := range roles {
		if err := validateRole(role); err != nil {
			return V2Config{}, err
		}
		if !seen[role] {
			seen[role] = true
			selected = append(selected, role)
		}
	}
	effectorCount := 0
	for _, role := range selected {
		if strings.HasPrefix(string(role), "effector:") {
			effectorCount++
		}
	}
	if effectorCount > 0 {
		configuredTarget, present, err := scalarAt(root, "effector", "target")
		if err != nil {
			return V2Config{}, err
		}
		matchesSelection := false
		for _, role := range selected {
			if string(role) == "effector:"+configuredTarget {
				matchesSelection = true
				break
			}
		}
		if !present || !matchesSelection {
			return V2Config{}, fmt.Errorf("%w: effector.target does not match the selected role", ErrInvalid)
		}
	}

	var c V2Config
	if err := c.loadCommon(root, getenv); err != nil {
		return V2Config{}, err
	}
	if effectorCount > 0 {
		c.Effectors = make(map[string]*EffectorConfig, effectorCount)
	}
	for _, role := range selected {
		switch {
		case role == RoleIngress:
			if err := c.loadIngress(root); err != nil {
				return V2Config{}, err
			}
		case role == RoleHost:
			if err := c.loadHost(root); err != nil {
				return V2Config{}, err
			}
		default:
			target := strings.TrimPrefix(string(role), "effector:")
			if err := c.loadEffector(root, target, getenv, effectorCount == 1); err != nil {
				return V2Config{}, err
			}
			c.Effectors[target] = c.Effector
		}
	}
	return c, nil
}

func (c *V2Config) loadCommon(root *yaml.Node, getenv func(string) string) error {
	values, missing, err := requiredV2(root,
		[]string{"nats", "url"}, []string{"nats", "user"}, []string{"nats", "stream"},
		[]string{"admin", "listen"},
	)
	if err != nil {
		return err
	}
	password := getenv(PasswordEnv)
	if strings.TrimSpace(password) == "" {
		missing = append(missing, PasswordEnv)
	}
	if len(missing) > 0 {
		return missingV2(missing...)
	}
	if !validNATSURL(values["nats.url"]) {
		return fmt.Errorf("%w: nats.url is not a URL with scheme nats or tls and a host", ErrInvalid)
	}
	if !validListen(values["admin.listen"]) {
		return fmt.Errorf("%w: admin.listen is not of the form host:port with a decimal port 0-65535", ErrInvalid)
	}
	replicas, err := optionalInt(root, 3, 1, 5, "nats", "replicas")
	if err != nil {
		return err
	}
	if replicas != 1 && replicas != 3 && replicas != 5 {
		return fmt.Errorf("%w: nats.replicas is not 1, 3 or 5", ErrInvalid)
	}
	duplicateWindow, err := optionalDuration(root, 10*time.Minute, 2*time.Minute, 60*time.Minute, "nats", "duplicate_window")
	if err != nil {
		return err
	}
	// STR-8: the per-key TTL of member.* writes, default 120 d, range 30-365 d;
	// a value outside the range is a startup error, like every other bound key.
	memberTTL, err := optionalDuration(root, 120*24*time.Hour, 30*24*time.Hour, 365*24*time.Hour, "nats", "member_ttl")
	if err != nil {
		return err
	}
	c.NATS = NATSConfig{
		URL: values["nats.url"], User: values["nats.user"], Stream: values["nats.stream"],
		Replicas: replicas, DuplicateWindow: duplicateWindow, MemberTTL: memberTTL, Password: password,
	}
	c.AdminListen = values["admin.listen"]
	return c.loadTelemetry(root)
}

func (c *V2Config) loadTelemetry(root *yaml.Node) error {
	exporter, err := optionalEnum(root, "none", []string{"none", "otlp"}, "telemetry", "traces", "exporter")
	if err != nil {
		return err
	}
	protocol, err := optionalEnum(root, "grpc", []string{"grpc", "http"}, "telemetry", "traces", "protocol")
	if err != nil {
		return err
	}
	ratio, err := optionalFloat(root, 1, 0, 1, "telemetry", "traces", "sample_ratio")
	if err != nil {
		return err
	}
	serviceName, err := optionalString(root, "aegis", "telemetry", "service_name")
	if err != nil {
		return err
	}
	endpoint, present, err := scalarAt(root, "telemetry", "traces", "endpoint")
	if err != nil {
		return err
	}
	if exporter == "otlp" && (!present || strings.TrimSpace(endpoint) == "") {
		return missingV2("telemetry.traces.endpoint")
	}
	if exporter == "otlp" && !validOTLPEndpoint(endpoint) {
		return fmt.Errorf("%w: telemetry.traces.endpoint is not a valid OTLP endpoint", ErrInvalid)
	}
	c.Telemetry = TelemetryConfig{
		Exporter: exporter, Endpoint: endpoint, Protocol: protocol,
		SampleRatio: ratio, ServiceName: serviceName,
	}
	return nil
}

func loadRegistry(root *yaml.Node) (*RegistryConfig, error) {
	heartbeat, err := optionalDuration(root, 10*time.Second, 2*time.Second, 30*time.Second, "registry", "heartbeat")
	if err != nil {
		return nil, err
	}
	ttl, err := optionalDuration(root, 30*time.Second, 3*heartbeat, 0, "registry", "ttl")
	if err != nil {
		return nil, err
	}
	return &RegistryConfig{Heartbeat: heartbeat, TTL: ttl}, nil
}
