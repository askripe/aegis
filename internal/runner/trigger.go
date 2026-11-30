package runner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"unicode/utf8"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/celenv"
	"github.com/askripe/aegis/internal/procedure"
	"github.com/oklog/ulid/v2"
)

// MaxBody is the body limit of every procedure HTTP trigger.
// See openspec/specs/reverse-channel/spec.md, RV-1.
const MaxBody = 4 << 20

// maxPayloadText is the text of the NATS refusal of a message over the
// maximum payload; a run failing with it in its chain answers 413.
// See openspec/specs/reverse-channel/spec.md, RV-2.
const maxPayloadText = "nats: maximum payload exceeded"

// BusHandler returns the handler of the bus-triggered procedure p for
// bus.Consume: nil = ack, an error = redelivery (the natsx loop writes the
// failure lines).
func (r *Runner) BusHandler(p *procedure.Procedure) bus.Handler {
	return func(ctx context.Context, m bus.Message) error { return r.RunBus(ctx, p, m) }
}

// RunBus executes one bus-triggered procedure delivery.
// See openspec/specs/procedure-runtime/spec.md, PRC-17.
func (r *Runner) RunBus(ctx context.Context, p *procedure.Procedure, m bus.Message) error {
	id := strconv.FormatUint(m.Seq(), 10)
	rn := &run{r: r, p: p, msg: m, frame: []any{"consumer", p.Name, "seq", m.Seq()}, inputID: id}
	data, err := celenv.DecodeJSON(m.Data())
	if err != nil {
		return rn.wordPayload(p.PayloadError, err)
	}
	return rn.exec(ctx, celenv.Vars{celenv.RootInput: celenv.Input(id, data, string(m.Data()))})
}

// HTTPHandler returns the request validation, input construction, and execution
// handler for an HTTP-triggered procedure.
// See openspec/specs/procedure-runtime/spec.md, PRC-18.
func (r *Runner) HTTPHandler(p *procedure.Procedure) http.Handler {
	if r.retireHTTP {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.NotFound(w, nil)
		})
	}
	return &httpTrigger{r: r, p: p}
}

type httpTrigger struct {
	r *Runner
	p *procedure.Procedure
}

func (h *httpTrigger) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		h.refuse(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, req.Body, MaxBody))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			h.refuse(w, http.StatusRequestEntityTooLarge, fmt.Errorf("body over %d bytes", MaxBody))
			return
		}
		h.refuse(w, http.StatusBadRequest, fmt.Errorf("body read: %w", err))
		return
	}
	if !utf8.Valid(body) {
		h.refuse(w, http.StatusBadRequest, errors.New("body is not valid UTF-8"))
		return
	}
	if !json.Valid(body) {
		h.refuse(w, http.StatusBadRequest, errors.New("body is not valid JSON"))
		return
	}
	data, err := celenv.DecodeJSON(body)
	if err != nil {
		h.refuse(w, http.StatusBadRequest, err)
		return
	}
	ctx := context.WithoutCancel(req.Context())
	id, err := ulid.New(ulid.Now(), h.r.d.Entropy)
	if err != nil {
		h.refuse(w, http.StatusInternalServerError, fmt.Errorf("%s: input id: %w", h.p.Name, err))
		return
	}
	rn := &run{r: h.r, p: h.p, inputID: id.String()}
	if err := rn.exec(ctx, celenv.Vars{celenv.RootInput: celenv.Input(id.String(), data, string(body))}); err != nil {
		if tooLargeRefusal(err) {
			h.refuse(w, http.StatusRequestEntityTooLarge, err)
			return
		}
		h.refuse(w, http.StatusInternalServerError, err)
		return
	}
	w.WriteHeader(http.StatusOK)
}

// tooLargeRefusal reports whether the chain of err holds the NATS refusal of a
// message over the maximum payload.
func tooLargeRefusal(err error) bool {
	if err == nil {
		return false
	}
	if err.Error() == maxPayloadText {
		return true
	}
	switch u := err.(type) {
	case interface{ Unwrap() error }:
		return tooLargeRefusal(u.Unwrap())
	case interface{ Unwrap() []error }:
		for _, e := range u.Unwrap() {
			if tooLargeRefusal(e) {
				return true
			}
		}
	}
	return false
}

// refuse answers with plain status text and writes a structured refusal record.
// See openspec/specs/process-lifecycle/spec.md, IF-20.
// See openspec/specs/reverse-channel/spec.md, RV-28.
func (h *httpTrigger) refuse(w http.ResponseWriter, status int, err error) {
	// Request and input-id failures are core-generated texts and therefore use
	// the procedure's error_prefix when configured.
	err = ownText(h.p, err)
	h.r.lg.Warn("webhook refused", "status", status, "error", err.Error())
	http.Error(w, http.StatusText(status), status)
}
