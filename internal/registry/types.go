// Package registry implements effector and module registration, server-time
// liveness, target resolution, load/commit admission, and host core targets.
// KV access is expressed through internal/store so natsx remains the only
// JetStream adapter.
package registry

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/askripe/aegis/internal/store"
)

const (
	BlobBucket = "aegis_blobs"

	DefaultHeartbeat = 10 * time.Second
	DefaultTTL       = 30 * time.Second
	DefaultLoadGrace = 60 * time.Second
	DefaultObjectTTL = 7 * 24 * time.Hour

	MaxManifestBytes = 256 * 1024
	MaxInlineBytes   = 192 * 1024
)

var (
	ErrManifestInvalid = errors.New("registry: manifest invalid")
	ErrInstanceIDInUse = errors.New("registry: instance id in use")
	ErrArgsSchema      = errors.New("registry: arguments do not match schema")
	ErrObjectNotFound  = errors.New("registry: object not found")
)

var (
	namePattern     = regexp.MustCompile(`^[a-z][a-z0-9_]{0,30}$`)
	instancePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
	gatePattern     = regexp.MustCompile(`^[a-z][a-z0-9_]{0,30}$`)
	keyPattern      = regexp.MustCompile(`^[A-Za-z0-9._:=-]{1,256}$`)
	limiterPattern  = regexp.MustCompile(`^[a-z][a-z0-9_]{0,30}\.[a-z][a-z0-9_]{0,30}(\.[a-z0-9_-]{1,64})?$`)
	snakePattern    = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)
)

// StartError carries the stable start-failed reason consumed by cmd/aegis.
type StartError struct {
	Reason string
	Err    error
}

func (e *StartError) Error() string { return "start failed: " + e.Reason }
func (e *StartError) Unwrap() error { return e.Err }

// CallError is a final, safe core-operation failure. Message never contains
// argument bodies or stored values.
type CallError struct {
	Class   string `json:"class"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (e *CallError) Error() string { return e.Class + "/" + e.Code }

// Duration is encoded as integer milliseconds in manifests and call arguments.
// Decoding also accepts a Go duration string for configuration-produced data.
type Duration struct {
	time.Duration
}

func NewDuration(d time.Duration) Duration { return Duration{Duration: d} }

func (d Duration) MarshalJSON() ([]byte, error) {
	return []byte(strconv.FormatInt(d.Milliseconds(), 10)), nil
}

func (d *Duration) UnmarshalJSON(data []byte) error {
	if len(data) == 0 {
		return errors.New("empty duration")
	}
	if data[0] == '"' {
		var text string
		if err := json.Unmarshal(data, &text); err != nil {
			return err
		}
		value, err := time.ParseDuration(text)
		if err != nil {
			return err
		}
		d.Duration = value
		return nil
	}
	var millis json.Number
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := decoder.Decode(&millis); err != nil {
		return err
	}
	value, err := strconv.ParseInt(millis.String(), 10, 64)
	if err != nil {
		return errors.New("duration must be integer milliseconds")
	}
	if value > math.MaxInt64/int64(time.Millisecond) || value < math.MinInt64/int64(time.Millisecond) {
		return errors.New("duration milliseconds overflow time.Duration")
	}
	d.Duration = time.Duration(value) * time.Millisecond
	return nil
}

// Identity permits both the generic {kind,value} form and the YouTrack-specific
// {youtrack_login:value} form. Keys that conventionally carry credentials fail.
type Identity map[string]string

type Manifest struct {
	V           int                  `json:"v"`
	Target      string               `json:"target"`
	Version     string               `json:"version"`
	Instance    string               `json:"instance"`
	StartedAt   time.Time            `json:"started_at"`
	ReplicasMax int                  `json:"replicas_max"`
	Identity    Identity             `json:"identity"`
	Gates       map[string]string    `json:"gates"`
	Ops         map[string]Operation `json:"ops"`
}

type Operation struct {
	Class        Class              `json:"class"`
	ArgsSchema   json.RawMessage    `json:"args_schema"`
	OutputSchema json.RawMessage    `json:"output_schema"`
	Outcomes     []string           `json:"outcomes"`
	Errors       []ErrorDeclaration `json:"errors"`
	Limits       Limits             `json:"limits"`
	Reconcile    *Reconcile         `json:"reconcile,omitempty"`
}

type Class string

const (
	ClassRead               Class = "read"
	ClassWriteIdempotent    Class = "write_idempotent"
	ClassWriteNonidempotent Class = "write_nonidempotent"
)

type ErrorDeclaration struct {
	Class string `json:"class"`
	Code  string `json:"code"`
}

type Limits struct {
	Concurrency    int           `json:"concurrency"`
	MaxInFlight    int           `json:"max_in_flight"`
	AttemptTimeout Duration      `json:"attempt_timeout"`
	MaxAttempts    int           `json:"max_attempts"`
	Backoff        Duration      `json:"backoff"`
	BackoffMax     Duration      `json:"backoff_max"`
	DeferMax       int           `json:"defer_max"`
	LockMax        int           `json:"lock_max"`
	RepeatMax      int           `json:"repeat_max"`
	HoldMax        Duration      `json:"hold_max"`
	RateKeys       []string      `json:"rate_keys"`
	Rate           *RatePolicies `json:"rate"`
}

type RatePolicies struct {
	Policies   []RatePolicy `json:"policies"`
	PauseGroup []string     `json:"pause_group"`
}

type RatePolicy struct {
	KeyTemplate string  `json:"key_template"`
	Rate        float64 `json:"rate"`
	Burst       int     `json:"burst"`
	ReserveMax  int     `json:"reserve_max"`
}

type Reconcile struct {
	Grace Duration `json:"grace"`
}

// RegistrationStatus is the effector-local acceptance report for one host
// settings registration. Reports live only in heartbeats, never in the catalog
// manifest from which target schemas are resolved.
type RegistrationStatus struct {
	SettingsRevision string `json:"settings_revision"`
	Status           string `json:"status"`
	Path             string `json:"path"`
}

// LiveManifest is the registry representation. Catalog records contain only the
// embedded Manifest and therefore never acquire heartbeat or registration fields.
type LiveManifest struct {
	Manifest
	HeartbeatSeq  uint64                        `json:"heartbeat_seq"`
	Heartbeat     int64                         `json:"heartbeat"`
	Registrations map[string]RegistrationStatus `json:"registrations,omitempty"`
}

type Module struct {
	V                int             `json:"v"`
	Type             string          `json:"type"`
	Instance         string          `json:"instance"`
	DefRev           string          `json:"def_rev"`
	SettingsRevision string          `json:"settings_revision"`
	Callable         bool            `json:"callable"`
	Keyed            bool            `json:"keyed"`
	Targets          []string        `json:"targets"`
	DynamicTargets   []string        `json:"dynamic_targets"`
	ArgsSchema       json.RawMessage `json:"args_schema,omitempty"`
	OutputSchema     json.RawMessage `json:"output_schema,omitempty"`
}

type LiveModule struct {
	Module
	HeartbeatSeq uint64 `json:"heartbeat_seq"`
	Heartbeat    int64  `json:"heartbeat"`
}

type CatalogModule struct {
	V              int             `json:"v"`
	Type           string          `json:"type"`
	DefRev         string          `json:"def_rev"`
	Callable       bool            `json:"callable"`
	Keyed          bool            `json:"keyed"`
	Targets        []string        `json:"targets"`
	DynamicTargets []string        `json:"dynamic_targets"`
	ArgsSchema     json.RawMessage `json:"args_schema,omitempty"`
	OutputSchema   json.RawMessage `json:"output_schema,omitempty"`
}

func (m Module) Catalog() CatalogModule {
	return CatalogModule{
		V: m.V, Type: m.Type, DefRev: m.DefRev, Callable: m.Callable,
		Keyed: m.Keyed, Targets: cloneStrings(m.Targets), DynamicTargets: cloneStrings(m.DynamicTargets),
		ArgsSchema: cloneRaw(m.ArgsSchema), OutputSchema: cloneRaw(m.OutputSchema),
	}
}

// Clock observes server revision timestamps and estimates current server time.
type Clock interface {
	Observe(time.Time)
	Now() time.Time
}

// Config controls readers and writers. TTL must cover three local heartbeats.
type Config struct {
	Heartbeat time.Duration
	TTL       time.Duration
	LoadGrace time.Duration
	Clock     Clock
	Logger    *slog.Logger
}

func (c *Config) defaults() error {
	if c.Heartbeat == 0 {
		c.Heartbeat = DefaultHeartbeat
	}
	if c.TTL == 0 {
		c.TTL = DefaultTTL
	}
	if c.LoadGrace == 0 {
		c.LoadGrace = DefaultLoadGrace
	}
	if c.Clock == nil {
		c.Clock = store.NewServerClock()
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	if c.Heartbeat < 2*time.Second || c.Heartbeat > 30*time.Second {
		return fmt.Errorf("registry: heartbeat %s outside 2s..30s", c.Heartbeat)
	}
	if c.TTL < 3*c.Heartbeat {
		return fmt.Errorf("registry: ttl %s below three heartbeats", c.TTL)
	}
	if c.LoadGrace < 0 {
		return errors.New("registry: negative load grace")
	}
	return nil
}

func decodeStrict(data []byte, out any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	decoder.UseNumber()
	if err := decoder.Decode(out); err != nil {
		return err
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return errors.New("multiple JSON values")
		}
		return err
	}
	return nil
}

func cloneStrings(in []string) []string {
	if in == nil {
		return nil
	}
	return append([]string(nil), in...)
}

func cloneRaw(in json.RawMessage) json.RawMessage {
	if in == nil {
		return nil
	}
	return append(json.RawMessage(nil), in...)
}

func validTargetName(name string) bool {
	return namePattern.MatchString(name) && name != "proc" && name != "store" && name != "objects"
}

func validTargetReference(target string) bool {
	if namePattern.MatchString(target) {
		return true
	}
	parts := strings.Split(target, ".")
	return len(parts) == 2 && namePattern.MatchString(parts[0]) && namePattern.MatchString(parts[1])
}
