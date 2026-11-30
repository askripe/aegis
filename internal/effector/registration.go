package effector

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"

	"github.com/askripe/aegis/internal/store"
)

// RegistrationRecord is the host-written catalog value for one process type.
type RegistrationRecord struct {
	Type             string                     `json:"type"`
	SettingsRevision string                     `json:"settings_revision"`
	Entries          map[string]json.RawMessage `json:"entries"`
}

// RegistrationStatus is reported in each effector heartbeat.
type RegistrationStatus struct {
	SettingsRevision string `json:"settings_revision"`
	Status           string `json:"status"`
	Path             string `json:"path"`
}

// EntryValidator applies the target's own documented registration grammar.
type EntryValidator func(fullID string, entry json.RawMessage) (path string, err error)

// RevisionEntryValidator is an EntryValidator that also learns the settings
// revision of the record the entry belongs to (owner answer E-71 to F-1061,
// option b: the uid of an additional datasource is kept per process type and
// settings revision).
type RevisionEntryValidator func(settingsRevision, fullID string, entry json.RawMessage) (path string, err error)

// BuildRegistration prefixes local ids after settings expansion and validation.
func BuildRegistration(processType, settingsRevision string, local map[string]json.RawMessage) (RegistrationRecord, error) {
	if !namePattern.MatchString(processType) || settingsRevision == "" || local == nil {
		return RegistrationRecord{}, fmt.Errorf("effector: invalid registration")
	}
	record := RegistrationRecord{Type: processType, SettingsRevision: settingsRevision, Entries: make(map[string]json.RawMessage, len(local))}
	for id, entry := range local {
		if !localIDPattern.MatchString(id) || !json.Valid(entry) {
			return RegistrationRecord{}, fmt.Errorf("effector: invalid local registration id or entry")
		}
		record.Entries[processType+"."+id] = bytes.Clone(entry)
	}
	return record, nil
}

// WriteTargetRegistration writes reg.<target>.<process type> by create or CAS.
func WriteTargetRegistration(ctx context.Context, catalog store.Store, target string, record RegistrationRecord) error {
	if catalog == nil || !namePattern.MatchString(target) || !namePattern.MatchString(record.Type) || record.SettingsRevision == "" || record.Entries == nil {
		return fmt.Errorf("effector: invalid registration write")
	}
	for id, entry := range record.Entries {
		local := strings.TrimPrefix(id, record.Type+".")
		if local == id || !localIDPattern.MatchString(local) || !json.Valid(entry) {
			return fmt.Errorf("effector: invalid full registration id")
		}
	}
	encoded, err := json.Marshal(record)
	if err != nil {
		return err
	}
	key := "reg." + target + "." + record.Type
	for attempt := 0; attempt < 32; attempt++ {
		existing, err := catalog.Get(ctx, key)
		if errors.Is(err, store.ErrNotFound) {
			if _, err = catalog.Create(ctx, key, encoded); err == nil {
				return nil
			} else if !errors.Is(err, store.ErrExists) {
				return err
			}
			continue
		}
		if err != nil {
			return err
		}
		var current RegistrationRecord
		if json.Unmarshal(existing.Value, &current) == nil && jsonEqual(current, record) {
			return nil
		}
		if _, err = catalog.Update(ctx, key, encoded, existing.Revision); err == nil {
			return nil
		} else if !errors.Is(err, store.ErrRevision) && !errors.Is(err, store.ErrNotFound) {
			return err
		}
	}
	return fmt.Errorf("effector: registration CAS did not converge")
}

// RegistrationManager loads and watches all registrations of one target.
type RegistrationManager struct {
	Target    string
	Catalog   store.Store
	Validator EntryValidator
	// RevisionValidator, when set, is used instead of Validator.
	RevisionValidator RevisionEntryValidator
	// Applied, when set, learns the outcome of every applied record (type,
	// settings revision, accepted) before the manager publishes the record's
	// status (Statuses) and calls Report, so a status «accepted» is never
	// visible before the target's table serves the revision; Removed learns
	// that the type's registration key was deleted.
	Applied func(processType, settingsRevision string, accepted bool)
	Removed func(processType string)
	Report  func(context.Context, string, RegistrationStatus)
	Log     *slog.Logger

	// The manager keeps no entries: the accepted entries of every retained
	// settings revision live in the target's own table (for metrics and logs
	// the primitive.TemplateRegistry, fed through Applied and Removed), which
	// is what queries read (P-149, D-237 (a)).
	mu       sync.RWMutex
	statuses map[string]RegistrationStatus
	watch    store.Watch
	cancel   context.CancelFunc
}

func NewRegistrationManager(target string, catalog store.Store, validator EntryValidator) *RegistrationManager {
	return &RegistrationManager{Target: target, Catalog: catalog, Validator: validator,
		statuses: make(map[string]RegistrationStatus), Log: slog.Default()}
}

// Start performs the initial load before returning, then follows every change.
func (m *RegistrationManager) Start(ctx context.Context) error {
	if !namePattern.MatchString(m.Target) || m.Catalog == nil || (m.Validator == nil && m.RevisionValidator == nil) {
		return fmt.Errorf("effector: registration target, catalog and validator are required")
	}
	watch, err := store.StartWatch(ctx, m.Catalog, "reg."+m.Target+".")
	if err != nil {
		return err
	}
	watchCtx, cancel := context.WithCancel(ctx)
	ready := make(chan error, 1)
	go m.run(watchCtx, watch, ready)
	select {
	case err := <-ready:
		if err != nil {
			cancel()
			_ = watch.Stop()
			return err
		}
	case <-ctx.Done():
		cancel()
		_ = watch.Stop()
		return context.Cause(ctx)
	}
	m.mu.Lock()
	m.watch, m.cancel = watch, cancel
	m.mu.Unlock()
	return nil
}

func (m *RegistrationManager) run(ctx context.Context, watch store.Watch, ready chan<- error) {
	initial := true
	for {
		select {
		case <-ctx.Done():
			return
		case entry, ok := <-watch.Updates():
			if !ok {
				if initial {
					ready <- store.ErrWatchClosed
				}
				return
			}
			if entry == nil {
				initial = false
				ready <- nil
				continue
			}
			if entry.Operation != store.OperationPut {
				m.remove(entry.Key)
				continue
			}
			if err := m.apply(ctx, *entry); err != nil && initial {
				ready <- err
				return
			}
		}
	}
}

func (m *RegistrationManager) apply(ctx context.Context, entry store.Entry) error {
	prefix := "reg." + m.Target + "."
	processType := strings.TrimPrefix(entry.Key, prefix)
	var record RegistrationRecord
	if !namePattern.MatchString(processType) || json.Unmarshal(entry.Value, &record) != nil || record.Type != processType || record.SettingsRevision == "" {
		return fmt.Errorf("effector: malformed registration catalog record")
	}
	status := RegistrationStatus{SettingsRevision: record.SettingsRevision, Status: "accepted", Path: ""}
	ids := make([]string, 0, len(record.Entries))
	for id := range record.Entries {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		local := strings.TrimPrefix(id, processType+".")
		if local == id || !localIDPattern.MatchString(local) {
			status.Status, status.Path = "rejected", "entries."+id
			break
		}
		var path string
		var err error
		if m.RevisionValidator != nil {
			path, err = m.RevisionValidator(record.SettingsRevision, id, record.Entries[id])
		} else {
			path, err = m.Validator(id, record.Entries[id])
		}
		if err != nil {
			status.Status = "rejected"
			status.Path = path
			if status.Path == "" {
				status.Path = "entries." + strings.TrimPrefix(id, processType+".")
			}
			break
		}
	}
	// Applied runs before the status is published: the target's table serves
	// an accepted revision before Statuses (read by the periodic heartbeat)
	// can report it «accepted» (F-1227). Applied learns a rejection too: a
	// rejected replacement must never keep serving an earlier payload that
	// happens to carry the same settings revision, nor the entries registered
	// before the failing one.
	if m.Applied != nil {
		m.Applied(processType, record.SettingsRevision, status.Status == "accepted")
	}
	m.mu.Lock()
	m.statuses[processType] = status
	m.mu.Unlock()
	if m.Report != nil {
		m.Report(ctx, processType, status)
	}
	return nil
}

func (m *RegistrationManager) remove(key string) {
	processType := strings.TrimPrefix(key, "reg."+m.Target+".")
	m.mu.Lock()
	delete(m.statuses, processType)
	m.mu.Unlock()
	if m.Removed != nil {
		m.Removed(processType)
	}
}

// Statuses returns a copy suitable for the next registry heartbeat.
func (m *RegistrationManager) Statuses() map[string]RegistrationStatus {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make(map[string]RegistrationStatus, len(m.statuses))
	for processType, status := range m.statuses {
		out[processType] = status
	}
	return out
}

// Stop ends only the registration watch; the statuses and the target's own
// table of accepted entries remain readable.
func (m *RegistrationManager) Stop() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.cancel != nil {
		m.cancel()
	}
	if m.watch != nil {
		_ = m.watch.Stop()
	}
	m.cancel, m.watch = nil, nil
}

// InstanceRegistrationReport is the host's live view of one effector heartbeat.
type InstanceRegistrationReport struct {
	Instance      string
	Version       string
	Live          bool
	Registrations map[string]RegistrationStatus
}

// RegistrationDecision is the EFC-15 host gate for one settings revision.
type RegistrationDecision struct {
	Start    bool
	Rejected bool
	Path     string
	LogOnly  []InstanceRegistrationReport
}

// DecideRegistration applies manifest-version and liveness filtering. Any
// deciding rejection wins; an old-version report is explicitly log-only.
func DecideRegistration(processType, manifestVersion, settingsRevision string, reports []InstanceRegistrationReport) RegistrationDecision {
	decision := RegistrationDecision{}
	accepted := false
	for _, report := range reports {
		status, present := report.Registrations[processType]
		if !report.Live || report.Version != manifestVersion {
			if present && status.Status == "rejected" {
				decision.LogOnly = append(decision.LogOnly, report)
			}
			continue
		}
		if !present || status.SettingsRevision != settingsRevision {
			continue
		}
		if status.Status == "rejected" {
			decision.Rejected = true
			decision.Path = status.Path
		}
		if status.Status == "accepted" {
			accepted = true
		}
	}
	decision.Start = accepted && !decision.Rejected
	return decision
}

// LogRegistrationDecision emits the required safe host records.
func LogRegistrationDecision(logger *slog.Logger, processType string, decision RegistrationDecision) {
	if logger == nil {
		logger = slog.Default()
	}
	if decision.Rejected {
		logger.Error("process settings rejected", "type", processType, "path", decision.Path)
	}
	for _, report := range decision.LogOnly {
		logger.Warn("older effector rejected registration", "type", processType, "instance", report.Instance, "version", report.Version)
	}
}
