// Package host implements the shared module-host lifecycle. Domain evaluation
// stays in the process runtime; this package owns selection, durable consumer
// coordination, readiness, drain, and the host-only administrative surface.
package host

import (
	"fmt"
	"strings"

	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/store"
)

const (
	NormalMode = "normal"
	ShadowMode = "shadow"

	normalPrefix = "aegis."
	shadowPrefix = "aegis.shadow."
)

// SubjectMapper applies HST-9 once, at the composition boundary. Definitions
// and message identifiers are never modified by this type.
type SubjectMapper struct {
	mode string
}

// NewSubjectMapper validates a host.mode value.
func NewSubjectMapper(mode string) (SubjectMapper, error) {
	if mode == "" {
		mode = NormalMode
	}
	if mode != NormalMode && mode != ShadowMode {
		return SubjectMapper{}, fmt.Errorf("host: invalid host.mode")
	}
	return SubjectMapper{mode: mode}, nil
}

// Mode returns normal or shadow.
func (m SubjectMapper) Mode() string {
	if m.mode == "" {
		return NormalMode
	}
	return m.mode
}

// Subject maps one declared subject. A definition that already carries the
// shadow prefix is invalid in either mode, preventing accidental double
// rewriting and preventing normal hosts from touching shadow traffic.
func (m SubjectMapper) Subject(subject string) (string, error) {
	if strings.HasPrefix(subject, shadowPrefix) {
		return "", fmt.Errorf("host: definition subject uses reserved prefix aegis.shadow.")
	}
	if !strings.HasPrefix(subject, normalPrefix) {
		return "", fmt.Errorf("host: subject is outside aegis.")
	}
	if m.Mode() == ShadowMode {
		return shadowPrefix + strings.TrimPrefix(subject, normalPrefix), nil
	}
	return subject, nil
}

// MustSubject is Subject for subjects already validated by the definition
// loader. It panics only on a programming error in that validation pipeline.
func (m SubjectMapper) MustSubject(subject string) string {
	mapped, err := m.Subject(subject)
	if err != nil {
		panic(err)
	}
	return mapped
}

// ProcessConsumer derives the durable name from the selected mode and type.
func (m SubjectMapper) ProcessConsumer(processType string) string {
	if m.Mode() == ShadowMode {
		return "shadow-" + processType
	}
	return "proc-" + processType
}

// IngestConsumer derives the shared ingest durable name.
func (m SubjectMapper) IngestConsumer() string {
	if m.Mode() == ShadowMode {
		return "shadow-stage-ingest"
	}
	return "stage-ingest"
}

// ValidateDefinition checks all subject fields after the loader has collected
// them. The returned error always names the source file, as HST-9 requires.
func (m SubjectMapper) ValidateDefinition(file string, subjects ...string) error {
	for _, subject := range subjects {
		if strings.HasPrefix(subject, shadowPrefix) {
			return fmt.Errorf("host: definition %s declares reserved shadow subject", file)
		}
		if _, err := m.Subject(subject); err != nil {
			return fmt.Errorf("host: definition %s: %w", file, err)
		}
	}
	return nil
}

// BucketOverrides translates host.shadow.buckets to natsx's stable store-kind
// names. All defaults come from the single config table
// config.ShadowBucketDefaults (MIG-4); this function keeps no defaults of its
// own. Registry resolution from production is a separate read-only concern of
// the registry adapter.
func BucketOverrides(cfg *config.HostConfig) map[string]string {
	out := make(map[string]string)
	if cfg == nil || cfg.Mode != ShadowMode {
		return out
	}
	aliases := map[string]string{
		"data": store.KindData, "records": store.KindRecords,
		"aegis_proc": store.KindProc, "proc": store.KindProc,
		"aegis_effects": store.KindEffects, "effects": store.KindEffects,
		"aegis_outbox": store.KindOutbox, "outbox": store.KindOutbox,
		"aegis_timers": store.KindTimers, "timers": store.KindTimers,
		"aegis_locks": store.KindLocks, "locks": store.KindLocks,
		"aegis_rate": store.KindRate, "rate": store.KindRate,
		"aegis_registry": store.KindRegistry, "registry": store.KindRegistry,
		"aegis_catalog": store.KindCatalog, "catalog": store.KindCatalog,
		"aegis_blobs": store.KindBlobs, "blobs": store.KindBlobs,
	}
	for configured, bucket := range cfg.ShadowBuckets {
		if kind, ok := aliases[configured]; ok && bucket != "" {
			out[kind] = bucket
		}
	}
	for alias, fallback := range config.ShadowBucketDefaults(cfg.KVBucket, cfg.RecordsBucket) {
		if kind, ok := aliases[alias]; ok && out[kind] == "" {
			out[kind] = fallback
		}
	}
	return out
}
