package effectrt

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/askripe/aegis/internal/store"
)

// MaxRecentHaltOps bounds the halt replay window (D-33): the op ids of the
// last 16 applied group operations, oldest dropped first.
const MaxRecentHaltOps = 16

// HaltRecord is the per-process-type consecutive group failure counter.
// RecentOps makes a halt pending item replay-safe after another operation of
// the same type was applied in between (D-33); records written before it
// existed read as empty.
type HaltRecord struct {
	Failures  int      `json:"failures"`
	Halted    bool     `json:"halted"`
	Since     string   `json:"since,omitempty"`
	LastOp    string   `json:"last_op"`
	RecentOps []string `json:"recent_ops,omitempty"`
}

// HaltState is one immutable snapshot for fetch supervisors and admin views.
type HaltState struct {
	Failures int
	Halted   bool
	LastOp   string
}

// HaltSet fans catalog watches out to every host fetch gate. Waiting here does
// not acknowledge or fetch held start/signal messages.
type HaltSet struct {
	mu        sync.Mutex
	states    map[string]HaltState
	resumed   map[string]chan struct{}
	observers map[string]haltObserver
}

type haltObserver struct {
	logger  *slog.Logger
	metrics Metrics
}

// NewHaltSet constructs an empty, unhalted gate set.
func NewHaltSet() *HaltSet {
	return &HaltSet{states: map[string]HaltState{}, resumed: map[string]chan struct{}{}, observers: map[string]haltObserver{}}
}

// Halted reports the current watch snapshot.
func (s *HaltSet) Halted(processType string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.states[processType].Halted
}

// State returns one consistent counter snapshot.
func (s *HaltSet) State(processType string) HaltState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.states[processType]
}

func (s *HaltSet) observe(processType string, logger *slog.Logger, metrics Metrics) {
	s.mu.Lock()
	_, exists := s.observers[processType]
	if !exists {
		s.observers[processType] = haltObserver{logger: logger, metrics: metrics}
	}
	state := s.states[processType]
	observer := s.observers[processType]
	s.mu.Unlock()
	// A host can construct its engines after loading the initial catalog view.
	// Publish the current observation immediately instead of waiting for a new
	// watch revision that may never arrive.
	observer.metrics.ModuleHalted(processType, state.Halted)
	if state.Halted && state.LastOp != "" && !exists {
		observer.logger.Error("module halted", "type", processType, "failures", state.Failures, "last_op", state.LastOp)
	}
}

func (s *HaltSet) notifyWatch(processType string, previous HaltState, record HaltRecord) {
	s.mu.Lock()
	observer, exists := s.observers[processType]
	s.mu.Unlock()
	if !exists {
		return
	}
	// The log precedes the gauge, so that whoever observes the gauge also finds
	// the record that explains it.
	if record.Halted && previous.LastOp != record.LastOp {
		observer.logger.Error("module halted", "type", processType, "failures", record.Failures, "last_op", record.LastOp)
	}
	observer.metrics.ModuleHalted(processType, record.Halted)
}

// Set applies a catalog snapshot and wakes fetchers on resume.
func (s *HaltSet) Set(processType string, halted bool, failures int, lastOp string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	previous := s.states[processType]
	s.states[processType] = HaltState{Failures: failures, Halted: halted, LastOp: lastOp}
	if previous.Halted && !halted {
		if ch := s.resumed[processType]; ch != nil {
			close(ch)
			delete(s.resumed, processType)
		}
	}
}

// BeforeFetch blocks while the type is halted and returns nil immediately for
// every other type, keeping the host and alert path alive.
func (s *HaltSet) BeforeFetch(ctx context.Context, processType string) error {
	s.mu.Lock()
	if !s.states[processType].Halted {
		s.mu.Unlock()
		return nil
	}
	ch := s.resumed[processType]
	if ch == nil {
		ch = make(chan struct{})
		s.resumed[processType] = ch
	}
	s.mu.Unlock()
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-ch:
		return nil
	}
}

// WatchHalts applies initial values and subsequent revisions until ctx ends.
// A closed watch is re-established with a short bounded backoff.
func (s *HaltSet) WatchHalts(ctx context.Context, catalog store.Store) error {
	for {
		watch, err := store.StartWatch(ctx, catalog, "halt.")
		if err != nil {
			return err
		}
		for {
			select {
			case <-ctx.Done():
				_ = watch.Stop()
				return context.Cause(ctx)
			case entry, ok := <-watch.Updates():
				if !ok {
					_ = watch.Stop()
					goto reconnect
				}
				if entry == nil {
					continue
				}
				var record HaltRecord
				if len(entry.Value) != 0 {
					if err := json.Unmarshal(entry.Value, &record); err == nil {
						name := ""
						if len(entry.Key) > len("halt.") {
							name = entry.Key[len("halt."):]
						}
						previous := s.State(name)
						s.Set(name, record.Halted && entry.Operation == store.OperationPut, record.Failures, record.LastOp)
						s.notifyWatch(name, previous, record)
					}
				}
			}
		}
	reconnect:
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return context.Cause(ctx)
		case <-timer.C:
		}
	}
}

// ForceValues are the commands settings values a force reconciliation run
// writes (E-25 / F-166, amendment P-32): close_state, relink_state and
// relink_link_type travel in the force request itself; the command takes them
// from its own settings (CMD-15) and `aegis module resume` from
// settings/commands.yaml. A force request without them is refused.
type ForceValues struct {
	CloseState     string
	RelinkState    string
	RelinkLinkType string
}

// ResumeModule is the operator action: reset the type counter by CAS and publish
// the mandatory force/scope-all reconciliation request. The request ID makes a
// retry after a lost publication safe.
func ResumeModule(ctx context.Context, catalog store.Store, publisher Publisher, halts *HaltSet, processType, requestID string, force ForceValues) error {
	if !nameRE.MatchString(processType) || processType == "proc" {
		return fmt.Errorf("effectrt: invalid process type %q", processType)
	}
	if requestID == "" {
		return errors.New("effectrt: resume request_id is required")
	}
	if catalog == nil || publisher == nil || halts == nil {
		return errors.New("effectrt: resume requires catalog, publisher and halt gate")
	}
	key := "halt." + processType
	state := HaltRecord{Failures: 0, Halted: false, LastOp: "resume:" + requestID}
	for attempt := 0; attempt <= MaxCASReevaluations; attempt++ {
		entry, err := catalog.Get(ctx, key)
		// E-23 / amendment P-15: resume resets failures and halted but keeps
		// recent_ops, so a pending group step replayed after the resume is
		// still recognised as a replay and does not count twice (F-108).
		if err == nil {
			var previous HaltRecord
			if json.Unmarshal(entry.Value, &previous) == nil {
				state.RecentOps = previous.RecentOps
			}
		} else if !errors.Is(err, store.ErrNotFound) {
			return err
		}
		encoded, _ := json.Marshal(state)
		if errors.Is(err, store.ErrNotFound) {
			_, err = catalog.Create(ctx, key, encoded)
		} else {
			_, err = catalog.Update(ctx, key, encoded, entry.Revision)
		}
		if err == nil {
			break
		}
		if !errors.Is(err, store.ErrRevision) && !errors.Is(err, store.ErrExists) {
			return err
		}
		if attempt == MaxCASReevaluations {
			return store.ErrRevision
		}
	}
	halts.Set(processType, false, 0, state.LastOp)
	request := map[string]any{
		"scope": "all", "mode": "force", "by": "resume:" + processType, "request_id": requestID,
	}
	// E-25 / F-166 (P-32): the resume-published force request carries the
	// commands values so the gate and the run accept it.
	if force.CloseState != "" {
		request["close_state"] = force.CloseState
	}
	if force.RelinkState != "" {
		request["relink_state"] = force.RelinkState
	}
	if force.RelinkLinkType != "" {
		request["relink_link_type"] = force.RelinkLinkType
	}
	payload, _ := json.Marshal(request)
	return publisher.Publish(ctx, Publication{Subject: "aegis.reconcile.request", MsgID: "rcnreq:op:" + requestID, Data: payload})
}
