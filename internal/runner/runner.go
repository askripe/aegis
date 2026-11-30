// Package runner executes the current closed procedure step set on store.Store,
// bus.Bus, bus.Message and the YouTrack client. A bus-triggered procedure runs
// as a bus.Handler (BusHandler), an HTTP-triggered one as an http.Handler
// (HTTPHandler). The runner hard-codes no procedure, subject, or path; all
// orchestration comes from the loaded files.
// See openspec/specs/procedure-runtime/design.md, "Implementation map".
// See openspec/specs/procedure-runtime/spec.md, PRC-9 through PRC-18.
package runner

import (
	"context"
	"crypto/rand"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/procedure"
	"github.com/askripe/aegis/internal/store"
)

// These timeouts bound each external call made by a procedure step.
// See openspec/specs/procedure-runtime/spec.md, PRC-16.
const (
	// StoreTimeout bounds each store and bus call.
	StoreTimeout = 5 * time.Second
	// YouTrackTimeout bounds each YouTrack call.
	YouTrackTimeout = 10 * time.Second
)

// YouTrack is the YouTrack client the steps create_ticket, comment and
// get_ticket call. The core supplies the production adapter and tests may use
// a fake. Each method preserves the client's own error text.
// See openspec/specs/procedure-runtime/spec.md, PRC-15.
type YouTrack interface {
	// Resolve returns the internal id of the project with the short name.
	Resolve(ctx context.Context, shortName string) (string, error)
	// Create creates an issue and returns its readable id.
	Create(ctx context.Context, projectID, summary, description string) (string, error)
	// Comment adds one comment to the issue.
	Comment(ctx context.Context, issue, text string) error
	// Poll reports whether the issue is resolved.
	// See openspec/specs/ticketing/spec.md, RV-17.
	Poll(ctx context.Context, issue string) (bool, error)
}

// Deps are what the runner runs the procedures on.
type Deps struct {
	Records  store.Store // the store "records" = bucket aegis_records
	Data     store.Store // the store "data" = bucket aegis
	Bus      bus.Bus
	YouTrack YouTrack     // may be nil when no loaded procedure has a YouTrack step
	Outbox   Outbox       // required only by emit steps
	Logger   *slog.Logger // nil = slog.Default()
	// Now supplies created_at for newly staged emit entries; nil = time.Now.
	Now func() time.Time
	// Entropy is the entropy source of the HTTP trigger's input.id ULID;
	// nil = crypto/rand.Reader. Tests set it to make the id fail.
	Entropy io.Reader
}

// Runner runs the procedures of one loaded set. It is safe for concurrent
// use: bus runs of different procedures and HTTP runs share it.
type Runner struct {
	set *procedure.Set
	d   Deps
	lg  *slog.Logger

	mu         sync.Mutex
	projects   map[string]string // project short name -> internal id after successful resolution
	retireHTTP bool
}

// New returns the runner of the set.
func New(set *procedure.Set, d Deps) *Runner {
	lg := d.Logger
	if lg == nil {
		lg = slog.Default()
	}
	if d.Entropy == nil {
		d.Entropy = rand.Reader
	}
	if d.Now == nil {
		d.Now = time.Now
	}
	return &Runner{set: set, d: d, lg: lg, projects: map[string]string{}}
}

// NewHost returns the v2 host runner. Its HTTPHandler is permanently retired;
// bus execution and the v1 migration path of New remain unchanged.
func NewHost(set *procedure.Set, d Deps) *Runner {
	runner := New(set, d)
	runner.retireHTTP = true
	return runner
}

// Error is a failure of a run worded by the procedure (an error-text argument,
// payload_error or the error of a check entry), after its error_prefix. Its
// cause, when there is one, stays reachable by errors.Is and errors.As.
type Error struct {
	Text  string
	Cause error
}

func (e *Error) Error() string { return e.Text }

// Unwrap returns the cause.
func (e *Error) Unwrap() error { return e.Cause }

func (r *Runner) cachedProject(name string) (string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	id, ok := r.projects[name]
	return id, ok
}

func (r *Runner) cacheProject(name, id string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.projects[name] = id
}
