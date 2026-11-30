// Package effector implements the transport-independent v2 effector contract.
// External operations are supplied by target packages; this package owns
// envelopes, delivery accounting, final outcomes, reconciliation and settlement.
package effector

import (
	"regexp"
	"strconv"
	"time"
)

const (
	MaxCommandBytes = 256 * 1024
	MaxResultBytes  = 256 * 1024
	MaxArgsBytes    = 64 * 1024
	MaxWaitingBytes = 4 * 1024
)

var (
	namePattern     = regexp.MustCompile(`^[a-z][a-z0-9_]{0,30}$`)
	codePattern     = regexp.MustCompile(`^[a-z][a-z0-9]*(?:_[a-z0-9]+)*$`)
	localIDPattern  = regexp.MustCompile(`^[a-z0-9_.-]{1,64}$`)
	utcMillisLayout = "2006-01-02T15:04:05.000Z"
)

// Caller identifies the armed process slot that receives the final result.
type Caller struct {
	Type  string `json:"type"`
	PID   string `json:"pid"`
	Slot  string `json:"slot"`
	Gen   int    `json:"gen"`
	Depth int    `json:"depth"`
}

// Retry bounds ordinary attempts. Durations are encoded as integer milliseconds.
type Retry struct {
	MaxAttempts int           `json:"max_attempts"`
	Backoff     time.Duration `json:"-"`
	BackoffMax  time.Duration `json:"-"`
}

// CommandOptions changes waiting observation only; it never enters either ID.
type CommandOptions struct {
	WaitSignalAfterMS int `json:"wait_signal_after_ms"`
}

// Command is the complete EFC-2 envelope. Args contains operation data only.
type Command struct {
	V         int             `json:"v"`
	Kind      string          `json:"kind"`
	CmdID     string          `json:"cmd_id"`
	EffectKey string          `json:"effect_key"`
	Corr      string          `json:"corr"`
	Target    string          `json:"target"`
	Op        string          `json:"op"`
	Caller    Caller          `json:"caller"`
	ReplyTo   string          `json:"reply_to"`
	Args      map[string]any  `json:"args"`
	IssuedAt  time.Time       `json:"-"`
	NotAfter  time.Time       `json:"-"`
	Retry     Retry           `json:"-"`
	Opts      *CommandOptions `json:"opts,omitempty"`
}

// Status is the closed final-result status set.
type Status string

const (
	StatusOK        Status = "ok"
	StatusFailed    Status = "failed"
	StatusExpired   Status = "expired"
	StatusExhausted Status = "exhausted"
	StatusCancelled Status = "cancelled"
)

// ErrorClass is the base EFC taxonomy. Uncertain is accepted only when reading
// an enrichment-era stored record; v2 processors never create it.
type ErrorClass string

const (
	ClassTransient       ErrorClass = "transient"
	ClassTimeout         ErrorClass = "timeout"
	ClassPermanent       ErrorClass = "permanent"
	ClassInvalid         ErrorClass = "invalid"
	ClassUnauthorized    ErrorClass = "unauthorized"
	ClassLimit           ErrorClass = "limit"
	ClassPrecondition    ErrorClass = "precondition"
	ClassUncertain       ErrorClass = "uncertain"
	ClassExpired         ErrorClass = "expired"
	ClassExhausted       ErrorClass = "exhausted"
	ClassTransitionError ErrorClass = "transition_error"
)

const (
	CodeArgsSchema        = "args_schema"
	CodeDepthExceeded     = "depth_exceeded"
	CodeInvalidEnvelope   = "invalid_envelope"
	CodeExpired           = "expired"
	CodeCancelled         = "cancelled"
	CodeTooLarge          = "too_large"
	CodeBadBlob           = "bad_blob"
	CodeRateLimited       = "rate_limited"
	CodeHTTP401           = "http_401"
	CodeHTTP403           = "http_403"
	CodeHTTP4xx           = "http_4xx"
	CodeHTTP5xx           = "http_5xx"
	CodeRedirect          = "redirect"
	CodeConnect           = "connect"
	CodeTimeout           = "timeout"
	CodeWriteNotConfirmed = "write_not_confirmed"
	CodeStoreUnavailable  = "store_unavailable"
	CodeOperationFailed   = "operation_failed"
	CodeUnknownOperation  = "unknown_operation"
	CodeDeliveryExhausted = "delivery_exhausted"
)

// Error is safe to serialize. RetryAfter, FixedDelay, Defer, Definite,
// NotSent, Method, Route, Status and Issue are transport metadata and never
// become result or dead-letter fields. NotSent marks a failure decided by the
// operation's own checks before any write request left the effector. Method,
// Route (an allowlisted route template, never a request path), Status and
// Issue (a validated issue key) feed only the PRIM-18 upstream failure log.
type Error struct {
	Class      ErrorClass    `json:"class"`
	Code       string        `json:"code"`
	Message    string        `json:"message"`
	RetryAfter time.Duration `json:"-"`
	FixedDelay time.Duration `json:"-"`
	Defer      bool          `json:"-"`
	Definite   bool          `json:"-"`
	NotSent    bool          `json:"-"`
	Method     string        `json:"-"`
	Route      string        `json:"-"`
	Status     int           `json:"-"`
	Issue      string        `json:"-"`
}

func (e *Error) Error() string {
	if e == nil {
		return ""
	}
	return e.Message
}

// Failure constructs a fixed, secret-safe error message.
func Failure(class ErrorClass, code string) *Error {
	return &Error{Class: class, Code: code, Message: code}
}

// Result is the complete EFC-3 envelope.
type Result struct {
	V          int            `json:"v"`
	Kind       string         `json:"kind"`
	CmdID      string         `json:"cmd_id"`
	EffectKey  string         `json:"effect_key"`
	Corr       string         `json:"corr"`
	Target     string         `json:"target"`
	Op         string         `json:"op"`
	Caller     Caller         `json:"caller"`
	Status     Status         `json:"status"`
	Output     map[string]any `json:"output"`
	Error      *Error         `json:"error"`
	Attempts   int            `json:"attempts"`
	FinishedAt time.Time      `json:"-"`
}

// OperationClass controls external-write ownership and marker behavior.
type OperationClass string

const (
	Read               OperationClass = "read"
	WriteIdempotent    OperationClass = "write_idempotent"
	WriteNonIdempotent OperationClass = "write_nonidempotent"
)

// RatePolicy is one manifest-owned limiter policy.
type RatePolicy struct {
	KeyTemplate string  `json:"key_template"`
	Rate        float64 `json:"rate"`
	Burst       int     `json:"burst"`
	ReserveMax  int     `json:"reserve_max"`
}

// RateManifest carries target policies and the common waiting-threshold setting.
type RateManifest struct {
	Policies          []RatePolicy `json:"policies"`
	PauseGroup        []string     `json:"pause_group"`
	WaitSignalAfterMS *int         `json:"wait_signal_after_ms,omitempty"`
}

// Limits are manifest-owned. Per-instance configuration may replace only
// Concurrency in the consumer runner, never the durable consumer settings.
type Limits struct {
	Concurrency    int           `json:"concurrency"`
	MaxInFlight    int           `json:"max_in_flight"`
	AttemptTimeout time.Duration `json:"-"`
	MaxAttempts    int           `json:"max_attempts"`
	Backoff        time.Duration `json:"-"`
	BackoffMax     time.Duration `json:"-"`
	RepeatMax      int           `json:"repeat_max"`
	DeferMax       int           `json:"defer_max"`
	LockMax        int           `json:"lock_max"`
	HoldMax        time.Duration `json:"-"`
	RateKeys       []string      `json:"rate_keys,omitempty"`
	Rate           *RateManifest `json:"rate,omitempty"`
}

// ReconcileSpec declares the post-send visibility lag.
type ReconcileSpec struct {
	Grace time.Duration `json:"-"`
}

// ErrorDescriptor declares one operation error in its manifest.
type ErrorDescriptor struct {
	Class ErrorClass `json:"class"`
	Code  string     `json:"code"`
}

// OperationManifest is the closed schema and execution configuration for an op.
type OperationManifest struct {
	Class        OperationClass    `json:"class"`
	ArgsSchema   map[string]any    `json:"args_schema"`
	OutputSchema map[string]any    `json:"output_schema"`
	Outcomes     []string          `json:"outcomes"`
	Errors       []ErrorDescriptor `json:"errors"`
	Limits       Limits            `json:"limits"`
	Reconcile    *ReconcileSpec    `json:"reconcile,omitempty"`
}

// Manifest is the single-target process manifest needed by the framework.
type Manifest struct {
	V           int                          `json:"v"`
	Target      string                       `json:"target"`
	Version     string                       `json:"version"`
	Instance    string                       `json:"instance"`
	StartedAt   time.Time                    `json:"-"`
	ReplicasMax int                          `json:"replicas_max"`
	Identity    any                          `json:"identity"`
	Gates       map[string]string            `json:"gates"`
	Ops         map[string]OperationManifest `json:"ops"`
}

// Identity contains semantic external identities, never a command-derived
// substitute when an operation supplies a name or marker.
type Identity struct {
	Issue   string `json:"issue,omitempty"`
	Project string `json:"project,omitempty"`
	Name    string `json:"name,omitempty"`
	Marker  string `json:"marker,omitempty"`
	Derived string `json:"derived,omitempty"`
}

// WaitSignalAfter applies command option, manifest default, then two seconds.
func WaitSignalAfter(cmd Command, op OperationManifest) time.Duration {
	if cmd.Opts != nil {
		return time.Duration(cmd.Opts.WaitSignalAfterMS) * time.Millisecond
	}
	if op.Limits.Rate != nil && op.Limits.Rate.WaitSignalAfterMS != nil {
		return time.Duration(*op.Limits.Rate.WaitSignalAfterMS) * time.Millisecond
	}
	return 2 * time.Second
}

func normalizeLimits(l Limits) Limits {
	if l.Concurrency == 0 {
		l.Concurrency = 1
	}
	if l.MaxInFlight == 0 {
		l.MaxInFlight = l.Concurrency
	}
	if l.AttemptTimeout == 0 {
		l.AttemptTimeout = 10 * time.Second
	}
	if l.MaxAttempts == 0 {
		l.MaxAttempts = 5
	}
	if l.Backoff == 0 {
		l.Backoff = 2 * time.Second
	}
	if l.BackoffMax == 0 {
		l.BackoffMax = 60 * time.Second
	}
	return l
}

func effectiveRetry(cmd Command, op OperationManifest) Retry {
	limits := normalizeLimits(op.Limits)
	retry := Retry{MaxAttempts: limits.MaxAttempts, Backoff: limits.Backoff, BackoffMax: limits.BackoffMax}
	// Retry is a required command member, so zero backoff values are explicit
	// minima rather than missing configuration.
	if cmd.Retry.MaxAttempts > 0 && cmd.Retry.MaxAttempts < retry.MaxAttempts {
		retry.MaxAttempts = cmd.Retry.MaxAttempts
	}
	if cmd.Retry.Backoff >= 0 && cmd.Retry.Backoff < retry.Backoff {
		retry.Backoff = cmd.Retry.Backoff
	}
	if cmd.Retry.BackoffMax >= 0 && cmd.Retry.BackoffMax < retry.BackoffMax {
		retry.BackoffMax = cmd.Retry.BackoffMax
	}
	return retry
}

func commandSubject(target, op string) string { return "aegis.cmd." + target + "." + op }
func resultSubject(callerType string) string  { return "aegis.res." + callerType }
func dlqSubject(target, op string) string     { return "aegis.dlq." + target + "." + op }
func doneKey(cmdID string) string             { return "done." + cmdID }
func sentKey(cmdID string) string             { return "sent." + cmdID }
func deferKey(cmdID string) string            { return "defer." + cmdID }

// ResultMessageID returns the single deduplication identity of a final result.
func ResultMessageID(cmdID string) string { return "res:" + cmdID }

// DeadLetterMessageID returns the command or malformed-sequence DLQ identity.
func DeadLetterMessageID(cmdID string, streamSequence uint64) string {
	if cmdID != "" {
		return "dlq:" + cmdID
	}
	return "dlq:seq:" + strconv.FormatUint(streamSequence, 10)
}

// RecheckSubject and RecheckConsumerName define EFC-19 transport names.
func RecheckSubject(target string) string      { return "aegis.effect.recheck." + target }
func RecheckConsumerName(target string) string { return "eff-" + target + "-recheck" }
