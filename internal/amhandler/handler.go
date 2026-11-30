// Package amhandler implements the Alertmanager ingestion endpoint and its
// exact-path HTTP router. It persists webhook records and publishes one event
// per alert through the store and bus interfaces.
// See openspec/specs/ingestion/design.md, "Implementation map".
// See openspec/specs/ingestion/spec.md, MOD-1 through MOD-4, MOD-7 through MOD-22, and IF-23.
// See openspec/specs/process-lifecycle/spec.md, IF-19.
package amhandler

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/store"
	"github.com/oklog/ulid/v2"
)

const (
	// Path is the exact Alertmanager webhook path.
	Path = "/v1/alertmanager"
	// Subject is the subject of every per-alert event.
	Subject = "aegis.alert"
	// KeyPrefix starts every persisted webhook record key.
	KeyPrefix = "record."
	// MaxBody is the 4 MiB webhook-body limit.
	MaxBody = 4 << 20
	// msgIDPrefix starts each event's alertmanager:<id>:<alert> message id.
	msgIDPrefix = "alertmanager:"
)

// New returns an exact-path router. POST /v1/alertmanager runs ingestion,
// another method on that path gets 405 with Allow: POST, and another escaped
// path gets 404 without cleaning or percent-decoding.
// See openspec/specs/ingestion/design.md, "HTTP composition".
// See openspec/specs/process-lifecycle/spec.md, IF-19.
func New(records store.Store, b bus.Bus, log *slog.Logger) http.Handler {
	if log == nil {
		log = slog.Default()
	}
	return &router{h: &handler{records: records, bus: b, log: log, now: time.Now}}
}

// router performs exact escaped-path matching without cleaning or redirecting.
type router struct{ h *handler }

func (rt *router) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.EscapedPath() != Path { // A percent-encoded form is a different path.
		rt.h.refuse(w, http.StatusNotFound, "", errors.New("no handler for this path"))
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		rt.h.refuse(w, http.StatusMethodNotAllowed, "", errors.New("method not allowed"))
		return
	}
	rt.h.ServeHTTP(w, r)
}

// handler owns the complete persistence-before-publication request flow.
// See openspec/specs/ingestion/design.md, "Request flow".
type handler struct {
	records store.Store
	bus     bus.Bus
	log     *slog.Logger
	now     func() time.Time
}

// value is the complete persisted record schema.
// See openspec/specs/ingestion/spec.md, MOD-7 and MOD-8.
type value struct {
	ID         string          `json:"id"`
	ReceivedAt time.Time       `json:"received_at"` // RFC 3339 with up to nine fractional digits
	Path       string          `json:"path"`
	Body       json.RawMessage `json:"body"`
}

// event is the per-alert payload of the legacy HTTP handler. MOD-15 in
// openspec/specs/ingestion/spec.md is the historical format; MOD-24 specifies the payload emitted
// by the native v2 stage.
type event struct {
	Record string `json:"record"`
	Alert  int    `json:"alert"`
}

// answer is the successful response body.
// See openspec/specs/ingestion/spec.md, MOD-21.
type answer struct {
	Record string   `json:"record"`
	Events []uint64 `json:"events"`
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	receivedAt := h.now().UTC() // Capture one receive time when handling starts.

	// Stop reading at the body limit and answer 413 when it is exceeded.
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxBody))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			h.refuse(w, http.StatusRequestEntityTooLarge, "", fmt.Errorf("body over %d bytes", MaxBody))
			return
		}
		// Another body-read failure is a 400 response with no persisted record.
		h.refuse(w, http.StatusBadRequest, "", fmt.Errorf("body read: %w", err))
		return
	}
	// Invalid UTF-8 or JSON, including a BOM-prefixed document, is a 400 response.
	if !utf8.Valid(body) {
		h.refuse(w, http.StatusBadRequest, "", errors.New("body is not valid UTF-8"))
		return
	}
	if !json.Valid(body) {
		h.refuse(w, http.StatusBadRequest, "", errors.New("body is not valid JSON"))
		return
	}
	n := countAlerts(body)

	// Once the body is read, bounded NATS work survives client cancellation.
	// See openspec/specs/ingestion/spec.md, IF-23 and MOD-22.
	ctx := context.WithoutCancel(r.Context())

	// Create under a new ULID and retry once with a fresh id after a collision.
	// See openspec/specs/ingestion/spec.md, MOD-3 and MOD-4.
	var key, id string
	for try := 1; ; try++ {
		id, err = newID(receivedAt)
		if err != nil {
			h.refuse(w, http.StatusInternalServerError, "", err)
			return
		}
		key = KeyPrefix + id
		val, err := json.Marshal(value{ID: id, ReceivedAt: receivedAt, Path: r.URL.Path, Body: json.RawMessage(body)})
		if err != nil {
			h.refuse(w, http.StatusInternalServerError, "", fmt.Errorf("encode record: %w", err))
			return
		}
		_, err = h.records.Create(ctx, key, val)
		if err == nil {
			break
		}
		switch {
		case errors.Is(err, store.ErrTooLarge):
			// An oversized encoded record is rejected with 413 and remains absent.
			h.refuse(w, http.StatusRequestEntityTooLarge, "", err)
			return
		case errors.Is(err, store.ErrExists) && try == 1:
			continue // Retry once with a new id.
		default:
			// A store failure, including a second collision, returns 500 without an event.
			h.refuse(w, http.StatusInternalServerError, "", err)
			return
		}
	}

	// Publish one event per alert in index order after persistence, waiting for
	// each acknowledgement before publishing the next.
	// See openspec/specs/ingestion/spec.md, MOD-13 and MOD-18.
	seqs := make([]uint64, 0, n)
	for i := range n {
		data, err := json.Marshal(event{Record: key, Alert: i})
		if err != nil {
			h.refuse(w, http.StatusInternalServerError, key, fmt.Errorf("encode event %d: %w", i, err))
			return
		}
		seq, err := h.bus.Publish(ctx, Subject, msgIDPrefix+id+":"+strconv.Itoa(i), data)
		if err != nil {
			// Stop after a publish failure; the record and earlier events remain.
			h.refuse(w, http.StatusInternalServerError, key, fmt.Errorf("publish event %d: %w", i, err))
			return
		}
		seqs = append(seqs, seq)
	}

	out, err := json.Marshal(answer{Record: key, Events: seqs})
	if err != nil {
		h.refuse(w, http.StatusInternalServerError, key, fmt.Errorf("encode answer: %w", err))
		return
	}
	h.log.Info("webhook stored", "status", http.StatusOK, "record", key, "alerts", n, "events", seqs)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(out)
}

// refuse returns only the plain status text and writes a structured refusal
// record with status, error, and an optional record key, never body or headers.
// See openspec/specs/process-lifecycle/spec.md, IF-20.
func (h *handler) refuse(w http.ResponseWriter, status int, key string, err error) {
	args := []any{"status", status, "error", err.Error()}
	if key != "" {
		args = append(args, "record", key)
	}
	h.log.Warn("webhook refused", args...)
	http.Error(w, http.StatusText(status), status)
}

// newID returns a ULID whose timestamp is t and whose entropy is crypto/rand.
// See openspec/specs/ingestion/spec.md, MOD-3.
func newID(t time.Time) (string, error) {
	id, err := ulid.New(ulid.Timestamp(t), rand.Reader)
	if err != nil {
		return "", fmt.Errorf("amhandler: record id: %w", err)
	}
	return id.String(), nil
}

// countAlerts returns the length of the top-level alerts array. A non-object,
// absent/null/non-array alerts value counts as zero; the last duplicate key wins.
// See openspec/specs/ingestion/spec.md, MOD-9.
func countAlerts(body []byte) int {
	var top map[string]json.RawMessage
	if err := json.Unmarshal(body, &top); err != nil {
		return 0
	}
	raw, ok := top["alerts"]
	if !ok {
		return 0
	}
	var alerts []json.RawMessage
	if err := json.Unmarshal(raw, &alerts); err != nil {
		return 0
	}
	return len(alerts)
}
