package main

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/youtrack"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/host"
	"github.com/askripe/aegis/internal/limiter"
	"github.com/askripe/aegis/internal/metrics"
	"github.com/askripe/aegis/internal/modules/command"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/store"
)

// hostRuntimeMetrics adapts the host role emitter to the process runtime and
// derives the operator command metric of the command module from the domain
// outcome of its start transition (CMD-14, OBS-10).
type hostRuntimeMetrics struct{ *metrics.Role }

var _ effectrt.Metrics = hostRuntimeMetrics{}

func (m hostRuntimeMetrics) DomainOutcome(processType string, outcome effectrt.DomainOutcome) {
	if processType != "command" {
		return
	}
	if verb, result, ok := operatorCommandOutcome(outcome); ok {
		m.Role.OperatorCommand(verb, result)
	}
}

// operatorCommandOutcome maps the CMD-14 outcome records of the command
// module to the verb and outcome labels of aegis_operator_commands_total. A
// verb outside the closed set is reported as unknown by the registry.
func operatorCommandOutcome(outcome effectrt.DomainOutcome) (verb, result string, ok bool) {
	if outcome.Decline != "" {
		verb = "unknown"
		if outcome.Decline != command.ReasonNotCommand {
			body, _ := outcome.Event["body"].(map[string]any)
			text, _ := body["text"].(string)
			if parsed, _, parsedOK := command.ParseFirstLine(text); parsedOK {
				verb = parsed
			}
		}
		return verb, "declined", true
	}
	verb, _ = outcome.Data["verb"].(string)
	if verb == "" {
		verb = "unknown"
	}
	switch outcome.Outcome {
	case "command accepted":
		return verb, "accepted", true
	case "command denied":
		return verb, "denied", true
	case "command rejected":
		if outcome.Note == command.ReasonBadArgument {
			return verb, "rejected_bad_argument", true
		}
		return "unknown", "rejected_unknown_verb", true
	default:
		return "", "", false
	}
}

// allowHostLabels registers the bounded label values that come from the
// loaded definitions of a host (OBS-13).
func allowHostLabels(registry *metrics.Registry, loaded *effectrt.LoadResult, mapper host.SubjectMapper) {
	if registry == nil || loaded == nil {
		return
	}
	_ = registry.Allow("consumer", mapper.IngestConsumer())
	for name, definition := range loaded.Definitions {
		if registry.Allow("type", name) != nil {
			continue
		}
		_ = registry.Allow("unit", name)
		_ = registry.Allow("consumer", mapper.ProcessConsumer(name))
		for _, target := range definition.Targets {
			if targetName, op, found := strings.Cut(target, "."); found {
				_ = registry.AllowOperation(targetName, op)
			}
		}
	}
}

// allowEffectorLabels registers the target, operations and consumer names of
// an effector manifest (OBS-13).
func allowEffectorLabels(registry *metrics.Registry, manifest effector.Manifest) {
	if registry == nil {
		return
	}
	for name, operation := range manifest.Ops {
		_ = registry.AllowOperation(manifest.Target, name)
		_ = registry.Allow("consumer", effector.OperationConsumerSpec(manifest.Target, name, operation).Name)
	}
	_ = registry.Allow("consumer", effector.RecheckConsumerSpec(manifest.Target, manifest).Name)
}

// upstreamObserver attributes every upstream call made while handling an
// operation delivery to that operation (OBS-9).
func upstreamObserver(role *metrics.Role) func(context.Context, int, error, time.Duration) {
	if role == nil {
		return nil
	}
	return func(ctx context.Context, status int, err error, duration time.Duration) {
		if target, op, _, ok := metrics.OperationFrom(ctx); ok {
			role.Upstream(target, op, status, err, duration)
		}
	}
}

// duplicateMetrics returns the YTE-14 duplicate counter of the process
// registry, or nil (no counting) when the process has no registry.
func duplicateMetrics(registry *metrics.Registry) youtrack.DuplicateMetrics {
	if registry == nil {
		return nil
	}
	return registry
}

// limiterMetrics returns limiter inputs mirrored into the process registry.
func limiterMetrics(registry *metrics.Registry) *limiter.Metrics {
	if registry == nil {
		return limiter.NewMetrics()
	}
	return limiter.NewMetricsWithSink(metrics.LimiterSink{Registry: registry})
}

// observeFinalResult records the final result an effector publishes: the
// executed command, its delivery-to-result duration, when it is not ok its
// error class and code, and for a command of a hook path the hook acceptance
// to final result time (OBS-9 to OBS-11, D-24).
func observeFinalResult(ctx context.Context, role *metrics.Role, subject string, data []byte) {
	if role == nil {
		return
	}
	rest, ok := strings.CutPrefix(subject, "aegis.shadow.")
	if !ok {
		rest, ok = strings.CutPrefix(subject, "aegis.")
	}
	if !ok || !strings.HasPrefix(rest, "res.") {
		return
	}
	var frame struct {
		Target string `json:"target"`
		Op     string `json:"op"`
		Status string `json:"status"`
		Error  *struct {
			Class string `json:"class"`
			Code  string `json:"code"`
		} `json:"error"`
	}
	if json.Unmarshal(data, &frame) != nil || frame.Target == "" || frame.Status == "" {
		return
	}
	class, code := "", ""
	if frame.Error != nil {
		class, code = frame.Error.Class, frame.Error.Code
	}
	target, op, started, timed := metrics.OperationFrom(ctx)
	timed = timed && target == frame.Target && op == frame.Op
	role.EffectorFinal(frame.Target, frame.Op, frame.Status, class, code, time.Since(started), timed)
	// The one final result an effector publishes is the final event of the
	// hook path of its command (OBS-9, D-24).
	role.HookFinal(hookSourceFromContext(ctx), frame.Target+"."+frame.Op, hookAtFromContext(ctx), time.Now())
}

// infoSource contributes the consumers and stores one role reads for the
// cached consumer and store gauges (OBS-8, OBS-12). A host source also names
// its aegis_proc bucket and loaded process types, from which the waiting slot
// gauge is computed (D-24).
type infoSource struct {
	kind      string
	conn      *natsx.Conn
	stream    string
	consumers func() []string
	proc      store.Store
	types     func() []string
}

// infoProvider merges the sources of every role of this process. A store
// ensured by several roles of a combined process is reported once.
type infoProvider struct {
	mu      sync.Mutex
	sources []infoSource
}

func (p *infoProvider) add(source infoSource) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.sources = append(p.sources, source)
}

func (p *infoProvider) snapshot(ctx context.Context) (metrics.Snapshot, error) {
	p.mu.Lock()
	sources := append([]infoSource(nil), p.sources...)
	p.mu.Unlock()
	out := metrics.Snapshot{}
	seenStores := map[string]bool{}
	scannedProc := false
	for _, source := range sources {
		if source.conn == nil {
			continue
		}
		var names []string
		if source.consumers != nil {
			names = source.consumers()
		}
		counts, err := source.conn.ConsumerCounts(ctx, source.stream, names)
		if err != nil {
			return metrics.Snapshot{}, err
		}
		for _, count := range counts {
			out.Consumers = append(out.Consumers, metrics.ConsumerInfo{Kind: source.kind, Consumer: count.Consumer, Pending: count.Pending, AckPending: count.AckPending})
		}
		sizes, err := source.conn.StoreSizes(ctx, source.stream)
		if err != nil {
			return metrics.Snapshot{}, err
		}
		for _, size := range sizes {
			if seenStores[size.Store] {
				continue
			}
			seenStores[size.Store] = true
			out.Stores = append(out.Stores, metrics.StoreInfo{Store: size.Store, Bytes: size.Bytes, MaxBytes: size.MaxBytes})
		}
		if source.proc != nil && !scannedProc {
			scannedProc = true
			var types []string
			if source.types != nil {
				types = source.types()
			}
			// Ticket and link processes keep their records at declared
			// data-bucket locations (STR-7), so the scan needs the data store
			// next to aegis_proc; a role without it reports only the
			// default-location records it can see.
			data, _ := source.conn.Store(store.KindData)
			waiting, err := waitingSlots(ctx, source.proc, data, types)
			if err != nil {
				return metrics.Snapshot{}, err
			}
			out.WaitingSlots = waiting
		}
	}
	return out, nil
}

type hookAtKey struct{}

// contextWithHookAt marks ctx with the Aegis-Hook-At value of the delivery
// being handled; an empty value leaves ctx unchanged.
func contextWithHookAt(ctx context.Context, hookAt string) context.Context {
	if hookAt == "" {
		return ctx
	}
	return context.WithValue(ctx, hookAtKey{}, hookAt)
}

// hookAtFromContext returns the Aegis-Hook-At value marked on ctx.
func hookAtFromContext(ctx context.Context) string {
	value, _ := ctx.Value(hookAtKey{}).(string)
	return value
}

type hookSourceKey struct{}

// contextWithHookSource marks ctx with the Aegis-Hook-Source value of the
// delivery being handled; an empty value leaves ctx unchanged (D-24).
func contextWithHookSource(ctx context.Context, source string) context.Context {
	if source == "" {
		return ctx
	}
	return context.WithValue(ctx, hookSourceKey{}, source)
}

// hookSourceFromContext returns the Aegis-Hook-Source value marked on ctx.
func hookSourceFromContext(ctx context.Context) string {
	value, _ := ctx.Value(hookSourceKey{}).(string)
	return value
}

// contextWithDeliveryHook marks ctx with the hook-path headers a delivery
// carries, so that everything published while handling it carries them on.
func contextWithDeliveryHook(ctx context.Context, delivery any) context.Context {
	if hooked, ok := delivery.(interface{ HookAt() string }); ok {
		ctx = contextWithHookAt(ctx, hooked.HookAt())
	}
	if sourced, ok := delivery.(interface{ HookSource() string }); ok {
		ctx = contextWithHookSource(ctx, sourced.HookSource())
	}
	return ctx
}

// hookHeadersFromContext returns the hook-path headers marked on ctx, or nil
// outside a hook path.
func hookHeadersFromContext(ctx context.Context) map[string]string {
	var headers map[string]string
	if hookAt := hookAtFromContext(ctx); hookAt != "" {
		headers = map[string]string{natsx.HookAtHeader: hookAt}
	}
	if source := hookSourceFromContext(ctx); source != "" {
		if headers == nil {
			headers = map[string]string{}
		}
		headers[natsx.HookSourceHeader] = source
	}
	return headers
}

// waitingSlots counts per process type the armed slots of the process records
// that hold a waiting signal under RLM-8 (D-24). Every host scans the same
// buckets, so each reports the same, cluster-wide value: default-location
// records proc.<type>.<pid> in aegis_proc and declared-location records of the
// data bucket (STR-7: ticket records at tkr.<link>.<episode>, link records at
// link.<key>). A nil data store skips the declared locations. Every loaded type
// is reported, with zero when none of its slots waits; a record of a type that
// is not loaded is counted under its own type name.
func waitingSlots(ctx context.Context, proc store.Store, data store.Store, types []string) ([]metrics.WaitingSlotsInfo, error) {
	counts := make(map[string]int64, len(types))
	for _, name := range types {
		counts[name] = 0
	}
	scan := func(bucket store.Store, prefixes ...string) error {
		lister, ok := bucket.(store.Lister)
		if !ok {
			return fmt.Errorf("aegis: process store cannot be listed for waiting slots")
		}
		for _, prefix := range prefixes {
			entries, err := lister.List(ctx, prefix)
			if err != nil {
				return err
			}
			for _, entry := range entries {
				countWaitingSlots(entry, counts)
			}
		}
		return nil
	}
	if err := scan(proc, "proc."); err != nil {
		return nil, err
	}
	if data != nil {
		if err := scan(data, "tkr.", "link."); err != nil {
			return nil, err
		}
	}
	out := make([]metrics.WaitingSlotsInfo, 0, len(counts))
	for name, count := range counts {
		if name == "" {
			continue
		}
		out = append(out, metrics.WaitingSlotsInfo{Type: name, Slots: count})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Type < out[j].Type })
	return out, nil
}

// countWaitingSlots adds the armed waiting slots of one process record to the
// per-type counts. Records whose type member is absent take the type from the
// record key: proc.<type>.<pid>, tkr.<link>.<episode> and link.<key> are all
// type-bearing locations.
func countWaitingSlots(entry store.Entry, counts map[string]int64) {
	var record struct {
		Type  string `json:"type"`
		Slots map[string]struct {
			Status  string         `json:"status"`
			Waiting map[string]any `json:"waiting"`
		} `json:"slots"`
	}
	if json.Unmarshal(entry.Value, &record) != nil {
		return
	}
	processType := record.Type
	if processType == "" {
		processType = recordKeyType(entry.Key)
	}
	for _, slot := range record.Slots {
		if slot.Status == "armed" && len(slot.Waiting) != 0 {
			counts[processType]++
		}
	}
}

// recordKeyType returns the type token of a record key of any type-bearing
// location: proc.<type>.<pid> keeps its own type, ticket records
// tkr.<link>.<episode> are of type ticket and link records link.<key> of type
// link (STR-7). Keys of any other shape carry no type.
func recordKeyType(key string) string {
	if rest, ok := strings.CutPrefix(key, "proc."); ok {
		name, _, found := strings.Cut(rest, ".")
		if !found {
			return ""
		}
		return name
	}
	if strings.HasPrefix(key, "tkr.") {
		return "ticket"
	}
	if strings.HasPrefix(key, "link.") {
		return "link"
	}
	return ""
}
