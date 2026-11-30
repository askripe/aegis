package config

import (
	"fmt"
	"regexp"
	"strings"
	"time"
)

// Role identifies one independently configured v2 role. Effector roles use the
// form "effector:<target>", matching the --roles command-line syntax.
type Role string

const (
	RoleIngress Role = "ingress"
	RoleHost    Role = "host"

	// GrafanaTokenEnv is the environment token used only by Grafana-family
	// effectors. Hosts and ingress never require it.
	GrafanaTokenEnv = "GRAFANA_TOKEN"
)

// EffectorRole returns the role selector for one effector target.
func EffectorRole(target string) Role { return Role("effector:" + target) }

var (
	namePattern      = regexp.MustCompile(`^[a-z][a-z0-9_]{0,30}$`)
	principalPattern = regexp.MustCompile(`^[^\x00-\x20\x7f]{1,128}$`)
)

// ParseRoles parses a comma-separated --roles value. Duplicate entries are
// collapsed while preserving first occurrence order.
func ParseRoles(value string) ([]Role, error) {
	parts := strings.Split(value, ",")
	seen := make(map[Role]bool, len(parts))
	roles := make([]Role, 0, len(parts))
	for _, part := range parts {
		role := Role(strings.TrimSpace(part))
		if err := validateRole(role); err != nil {
			return nil, err
		}
		if !seen[role] {
			seen[role] = true
			roles = append(roles, role)
		}
	}
	if len(roles) == 0 {
		return nil, fmt.Errorf("%w: --roles is missing or empty", ErrInvalid)
	}
	return roles, nil
}

func validateRole(role Role) error {
	if role == RoleIngress || role == RoleHost {
		return nil
	}
	target, ok := strings.CutPrefix(string(role), "effector:")
	if !ok || !validTarget(target) {
		return fmt.Errorf("%w: --roles contains an invalid role", ErrInvalid)
	}
	return nil
}

func validTarget(target string) bool {
	return namePattern.MatchString(target) && target != "proc" && target != "store" && target != "objects"
}

// NATSConfig contains the startup inputs shared by every v2 role.
type NATSConfig struct {
	URL             string
	User            string
	Stream          string
	Replicas        int
	DuplicateWindow time.Duration
	// MemberTTL is the per-key TTL of member.* writes (STR-8): default 120 d,
	// range 30-365 d, a Go duration string as every other duration key.
	MemberTTL time.Duration
	Password  string
}

// TelemetryConfig contains the only tracing configuration keys read by roles.
type TelemetryConfig struct {
	Exporter    string
	Endpoint    string
	Protocol    string
	SampleRatio float64
	ServiceName string
}

// RegistryConfig contains heartbeat inputs shared by hosts and effectors.
type RegistryConfig struct {
	Heartbeat time.Duration
	TTL       time.Duration
}

// SourceConfig enables one ingress source and holds its startup-read secrets.
type SourceConfig struct {
	AuthKind    string
	AuthHeader  string
	SecretFiles map[string]string
	Secrets     map[string]string
	MaxBody     int64
}

// IngressConfig contains settings read only by ingress.
type IngressConfig struct {
	HTTPListen    string
	DedupWindow   time.Duration
	Drain         time.Duration
	SubjectPrefix string
	Sources       map[string]SourceConfig
}

// HostTypeConfig contains per-instance and consumer-wide process bounds.
type HostTypeConfig struct {
	Concurrency int
	MaxInFlight int
}

// HostConfig contains settings read only by hosts.
type HostConfig struct {
	KVBucket          string
	RecordsBucket     string
	ProceduresDir     string
	Enable            []string
	Types             map[string]HostTypeConfig
	Drain             time.Duration
	Mode              string
	ShadowBuckets     map[string]string
	MaxBytes          map[string]int64
	OutboxOrphanAfter time.Duration
	RegistryLoadGrace time.Duration
	// GroupStepWait and GroupHaltAfter are runtime.group.step_wait (default
	// 10 min, 1-60 min, EFR-28) and runtime.group.halt_after (default 3, 1-20,
	// EFR-29) of the runtime group operation (owner Q-2951).
	GroupStepWait  time.Duration
	GroupHaltAfter int
	// AllowedStates and AllowedLinkTypes are the host copies of the YouTrack
	// effector lists (IF-18 as amended by P-46, owner answer E-35, F-536): the
	// host checks settings/commands.yaml against them at load (CMD-15).
	AllowedStates    []string
	AllowedLinkTypes []string
	// GrafanaBaseURL and GrafanaDatasources are the host copy of the base
	// datasources of the Grafana effectors, without the token (owner answer
	// E-41, S-74): the host checks enrichment settings and variables modules
	// against them.
	GrafanaBaseURL     string
	GrafanaDatasources map[string]string
}

// Type returns the configured bounds for name, applying HST-2 defaults when no
// per-type block exists.
func (c *HostConfig) Type(name string) HostTypeConfig {
	if c != nil {
		if v, ok := c.Types[name]; ok {
			return v
		}
	}
	return HostTypeConfig{Concurrency: 4, MaxInFlight: 32}
}

// OperationConfig is the sole per-operation v2 configuration override. Every
// other consumer and execution limit comes from the effector manifest.
type OperationConfig struct {
	Concurrency int
}

// YouTrackConfig belongs exclusively to the YouTrack effector.
type YouTrackConfig struct {
	BaseURL          string
	TokenFile        string
	Token            string
	Projects         []string
	StateField       string
	ReadableFields   []string
	WritableFields   []string
	AllowedStates    []string
	AllowedLinkTypes []string
	// GrafanaBaseURL and GrafanaDatasources are the host copy of the base
	// datasources of the Grafana effectors, without the token (owner answer
	// E-41, S-74): the host checks enrichment settings and variables modules
	// against them.
	GrafanaBaseURL     string
	GrafanaDatasources map[string]string
	AllowedTags        []string
	CommentCaps        map[string]int
	CreateGrace        time.Duration
	RepeatMax          int
	ReplicasMax        int
}

// GrafanaConfig belongs exclusively to Grafana-family effectors.
type GrafanaConfig struct {
	BaseURL     string
	OrgID       int
	TokenFile   string
	Token       string
	RenderScale int
	Datasources map[string]string
}

// PreflightConfig contains optional effector-local probe settings.
type PreflightConfig struct {
	Interval      time.Duration
	DashboardUID  string
	PanelID       int
	YouTrackIssue string
}

// DryRunConfig contains target-qualified local output fixtures. Values are
// startup-only data and are never resolved through an upstream client.
type DryRunConfig struct {
	Outputs map[string]map[string]any
}

// EffectorConfig contains settings read only by one effector target.
type EffectorConfig struct {
	Target     string
	Operations map[string]OperationConfig
	YouTrack   *YouTrackConfig
	Grafana    *GrafanaConfig
	DryRun     *DryRunConfig
	Preflight  PreflightConfig
}

// Concurrency returns the local override for op, or manifestDefault when the
// operation has no configuration block.
func (c *EffectorConfig) Concurrency(op string, manifestDefault int) int {
	if c != nil {
		if v, ok := c.Operations[op]; ok {
			return v.Concurrency
		}
	}
	return manifestDefault
}

// V2Config is the startup-only, role-aware configuration. Role pointers are
// non-nil only for selected roles. Effector is retained as the single-role (or
// last selected) view; Effectors carries every target in a development run.
type V2Config struct {
	NATS        NATSConfig
	Telemetry   TelemetryConfig
	AdminListen string
	Registry    *RegistryConfig
	Ingress     *IngressConfig
	Host        *HostConfig
	Effector    *EffectorConfig
	Effectors   map[string]*EffectorConfig
}

// EffectorFor returns the immutable target configuration selected by role. It
// also accepts the single-target shape used by embedders predating Effectors.
func (c V2Config) EffectorFor(target string) *EffectorConfig {
	if configured := c.Effectors[target]; configured != nil {
		return configured
	}
	if c.Effector != nil && c.Effector.Target == target {
		return c.Effector
	}
	return nil
}

// StoreNames is the closed store-label and nats.max_bytes key set of IF-14.
var StoreNames = []string{
	"stream", "data", "records", "aegis_proc", "aegis_effects", "aegis_outbox",
	"aegis_timers", "aegis_locks", "aegis_rate", "aegis_registry", "aegis_catalog", "aegis_blobs",
}

// DefaultMaxBytes returns a fresh copy of the IF-14 creation defaults.
func DefaultMaxBytes() map[string]int64 {
	const kib = int64(1024)
	return map[string]int64{
		"stream": 6 * kib * kib * kib, "data": 4 * kib * kib * kib,
		"records": kib * kib * kib, "aegis_proc": 2 * kib * kib * kib,
		"aegis_effects": kib * kib * kib, "aegis_outbox": 256 * kib * kib,
		"aegis_timers": 64 * kib * kib, "aegis_locks": 16 * kib * kib,
		"aegis_rate": 16 * kib * kib, "aegis_registry": 16 * kib * kib,
		"aegis_catalog": 16 * kib * kib, "aegis_blobs": 2 * kib * kib * kib,
	}
}
