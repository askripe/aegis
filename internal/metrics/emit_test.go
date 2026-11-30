package metrics

import (
	"context"
	"errors"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
)

// metricValue returns the value of the series of name whose labels equal want:
// the counter or gauge value, or the sample count of a histogram.
func metricValue(t *testing.T, registry *Registry, name string, want map[string]string) (float64, bool) {
	t.Helper()
	family := gatherFamilies(t, registry)[name]
	if family == nil {
		return 0, false
	}
	for _, metric := range family.GetMetric() {
		if !labelsEqual(metric.GetLabel(), want) {
			continue
		}
		switch {
		case metric.GetCounter() != nil:
			return metric.GetCounter().GetValue(), true
		case metric.GetGauge() != nil:
			return metric.GetGauge().GetValue(), true
		case metric.GetHistogram() != nil:
			return float64(metric.GetHistogram().GetSampleCount()), true
		}
	}
	return 0, false
}

func labelsEqual(labels []*dto.LabelPair, want map[string]string) bool {
	if len(labels) != len(want) {
		return false
	}
	for _, pair := range labels {
		if want[pair.GetName()] != pair.GetValue() {
			return false
		}
	}
	return true
}

func expectValue(t *testing.T, registry *Registry, name string, labels map[string]string, want float64) {
	t.Helper()
	got, ok := metricValue(t, registry, name, labels)
	if !ok {
		t.Fatalf("%s%v is absent", name, labels)
	}
	if got != want {
		t.Fatalf("%s%v = %v, want %v", name, labels, got, want)
	}
}

func expectAbsent(t *testing.T, registry *Registry, name string, labels map[string]string) {
	t.Helper()
	if got, ok := metricValue(t, registry, name, labels); ok {
		t.Fatalf("%s%v = %v, want absent", name, labels, got)
	}
}

func TestOBS_RoleNilIsNoOp(t *testing.T) {
	var registry *Registry
	role := registry.Role("host")
	if role != nil || role.Kind() != "" || role.Registry() != nil {
		t.Fatal("a nil registry must give a nil emitter")
	}
	role.Published("aegis.alert", nil)
	role.Consumed("proc-link", "ack")
	role.QueueWait("proc-link", 1, time.Now(), time.Now())
	role.HookAge("link", "1", time.Now())
	role.InFlight("link", 1)
	role.InFlightLimit("link", 1)
	role.IngressRequest("alertmanager", 200, time.Second)
	role.IngressRejected("alertmanager", "auth")
	role.Transition("link", "start", "committed", time.Second)
	role.TransitionError("link", "cel_error")
	role.GroupOutcome("closure", "close", "committed")
	role.ModuleHalted("closure", true)
	role.OperatorCommand("close", "denied")
	role.TargetCheckRejected("link", "run", "youtrack.comment")
	role.OutboxPending(1)
	role.EffectorFinal("youtrack", "comment", "ok", "", "", time.Second, true)
	role.Upstream("youtrack", "comment", 200, nil, time.Second)
	LimiterSink{}.LimiterAdd(LimiterHolds, "youtrack.write", "", 1)
	LimiterSink{}.LimiterSet(LimiterBlockUntil, "youtrack.write", 1)
	LimiterSink{}.LimiterObserve(LimiterWait, "youtrack.write", 1)
}

func TestOBS_RoleIdentity(t *testing.T) {
	registry := newTestRegistry(t, 0)
	role := registry.Role("effector")
	if role.Kind() != "effector" || role.Registry() != registry {
		t.Fatalf("role = %q %p", role.Kind(), role.Registry())
	}
}

func TestOBS6_FamilyKeepsBoundedTokensAndHidesIdentifiers(t *testing.T) {
	registry := newTestRegistry(t, 0)
	for subject, want := range map[string]string{
		"aegis.cmd.youtrack.comment":            "aegis.cmd.youtrack.comment",
		"aegis.res.link":                        "aegis.res.link",
		"aegis.shadow.res.link":                 "aegis.shadow.res.link",
		"aegis.dlq.proc.enrich":                 "aegis.dlq.proc.enrich",
		"aegis.in.alertmanager.notification":    "aegis.in.alertmanager.notification",
		"aegis.sig.SRE-12":                      "aegis.sig.<id>",
		"aegis.cmd.youtrack.SRE-1":              "aegis.cmd.youtrack.<id>",
		"aegis.shadow.res.SRE-1":                "aegis.shadow.res.<id>",
		"aegis.sig.0f3a9c":                      "aegis.sig.<id>",
		"aegis.timer.<type>":                    "aegis.timer.<type>",
		"aegis.cmd.unregistered_target.comment": "aegis.cmd.<id>.comment",
		"other.subject":                         "other",
		"aegis.":                                "other",
	} {
		if got := registry.Family(subject); got != want {
			t.Errorf("Family(%q) = %q, want %q", subject, got, want)
		}
	}
	if err := registry.Allow("type", "my_module"); err != nil {
		t.Fatal(err)
	}
	if got := registry.Family("aegis.res.my_module"); got != "aegis.res.my_module" {
		t.Fatalf("configured type family = %q", got)
	}
}

func TestOBS10_PublishedCountsEveryFamilyAndDerivedCounters(t *testing.T) {
	registry := newTestRegistry(t, 0)
	host := registry.Role("host")
	effectorRole := registry.Role("effector")
	host.Published("aegis.cmd.youtrack.comment", []byte(`{}`))
	host.Published("aegis.cmd.youtrack.comment", []byte(`{}`))
	effectorRole.Published("aegis.res.link", []byte(`{"kind":"result","target":"youtrack","op":"comment","status":"failed"}`))
	effectorRole.Published("aegis.res.link", []byte(`not json`))
	effectorRole.Published("aegis.wait.link", []byte(`{"kind":"waiting","target":"grafana","op":"render_panel"}`))
	host.Published("aegis.dlq.proc.enrich", nil)
	host.Published("aegis.dlq.stage.ingest", nil)
	host.Published("aegis.dlq.youtrack.comment", nil)
	effectorRole.Published("aegis.dlq.youtrack.comment", nil)
	host.Published("aegis.dlq.x", nil)
	host.Published("not.aegis", nil)

	expectValue(t, registry, MessagesPublished, map[string]string{"kind": "host", "family": "aegis.cmd.youtrack.comment"}, 2)
	expectValue(t, registry, CommandsSent, map[string]string{"kind": "host", "target": "youtrack", "op": "comment"}, 2)
	expectValue(t, registry, MessagesPublished, map[string]string{"kind": "effector", "family": "aegis.res.link"}, 2)
	expectValue(t, registry, Results, map[string]string{"kind": "effector", "target": "youtrack", "op": "comment", "status": "failed"}, 1)
	expectValue(t, registry, WaitingSignals, map[string]string{"target": "grafana", "op": "render_panel"}, 1)
	expectValue(t, registry, DeadLetters, map[string]string{"kind": "host", "family": "proc", "unit": "enrich"}, 1)
	expectValue(t, registry, DeadLetters, map[string]string{"kind": "host", "family": "stage", "unit": "ingest"}, 1)
	expectValue(t, registry, DeadLetters, map[string]string{"kind": "host", "family": "advisory", "unit": "youtrack.comment"}, 1)
	expectValue(t, registry, DeadLetters, map[string]string{"kind": "effector", "family": "effector", "unit": "youtrack.comment"}, 1)
	expectValue(t, registry, DeadLetters, map[string]string{"kind": "host", "family": "other", "unit": "other"}, 1)
	expectValue(t, registry, MessagesPublished, map[string]string{"kind": "host", "family": "other"}, 1)
}

func TestOBS10_ConsumedAndQueueWait(t *testing.T) {
	registry := newTestRegistry(t, 0)
	role := registry.Role("host")
	for _, outcome := range []string{"ack", "nak", "term", "in_progress", "bogus"} {
		role.Consumed("proc-link", outcome)
	}
	for _, outcome := range []string{"ack", "nak", "term", "in_progress", "other"} {
		expectValue(t, registry, MessagesConsumed, map[string]string{"kind": "host", "consumer": "proc-link", "outcome": outcome}, 1)
	}
	published := time.Unix(1_800_000_000, 0)
	role.QueueWait("proc-link", 1, published, published.Add(4*time.Second))
	role.QueueWait("proc-link", 2, published, published.Add(400*time.Second))
	role.QueueWait("proc-link", 1, time.Time{}, published)
	expectValue(t, registry, QueueWait, map[string]string{"kind": "host", "consumer": "proc-link"}, 1)
}

func TestOBS9_HookAgeParsesTheCarriedHeader(t *testing.T) {
	registry := newTestRegistry(t, 0)
	role := registry.Role("effector")
	accepted := time.UnixMilli(1_800_000_000_000)
	role.HookAge("youtrack.comment", "1800000000000", accepted.Add(3*time.Second))
	role.HookAge("youtrack.comment", "", accepted)
	role.HookAge("youtrack.comment", "not-a-number", accepted)
	role.HookAge("youtrack.comment", "-5", accepted)
	expectValue(t, registry, HookAge, map[string]string{"kind": "effector", "unit": "youtrack.comment"}, 1)
	family := gatherFamilies(t, registry)[HookAge]
	if sum := family.GetMetric()[0].GetHistogram().GetSampleSum(); sum != 3 {
		t.Fatalf("hook age sum = %v, want 3", sum)
	}
}

func TestOBS12_InFlightAndLimit(t *testing.T) {
	registry := newTestRegistry(t, 0)
	role := registry.Role("host")
	role.InFlightLimit("link", 32)
	role.InFlight("link", 3)
	role.InFlight("link", 2)
	expectValue(t, registry, InFlightLimit, map[string]string{"kind": "host", "unit": "link"}, 32)
	expectValue(t, registry, InFlight, map[string]string{"kind": "host", "unit": "link"}, 2)
}

func TestOBS9_10_11_IngressMetrics(t *testing.T) {
	registry := newTestRegistry(t, 0, Build{Kind: "ingress", Version: "2.0.0"})
	role := registry.Role("ingress")
	role.IngressRequest("alertmanager", 200, 4*time.Second)
	role.IngressRequest("alertmanager", 400, -time.Second)
	role.IngressRejected("alertmanager", "invalid")
	role.IngressRejected("alertmanager", "made_up")
	expectValue(t, registry, IngressRequests, map[string]string{"source": "alertmanager", "code": "200"}, 1)
	expectValue(t, registry, IngressRequests, map[string]string{"source": "alertmanager", "code": "400"}, 1)
	expectValue(t, registry, IngressRequestDuration, map[string]string{"source": "alertmanager", "code": "200"}, 1)
	expectAbsent(t, registry, IngressRequestDuration, map[string]string{"source": "alertmanager", "code": "400"})
	expectValue(t, registry, IngressRejections, map[string]string{"source": "alertmanager", "reason": "invalid"}, 1)
	expectValue(t, registry, IngressRejections, map[string]string{"source": "alertmanager", "reason": "other"}, 1)
}

func TestOBS9_10_11_12_HostMetrics(t *testing.T) {
	registry := newTestRegistry(t, 0)
	role := registry.Role("host")
	role.Transition("link", "start", "committed", time.Second)
	role.Transition("link", "start", "committed", -time.Second)
	role.TransitionError("link", "cel_error")
	role.GroupOutcome("closure", "close", "compensated")
	role.ModuleHalted("closure", true)
	role.ModuleHalted("link", false)
	role.OperatorCommand("foo", "rejected_unknown_verb")
	role.OperatorCommand("close", "denied")
	role.TargetCheckRejected("link", "run", "youtrack.comment")
	role.TargetCheckRejected("ticket", "load", "grafana")
	role.OutboxPending(7)
	expectValue(t, registry, Transitions, map[string]string{"type": "link", "entry": "start", "outcome": "committed"}, 2)
	expectValue(t, registry, TransitionDuration, map[string]string{"type": "link", "entry": "start", "outcome": "committed"}, 1)
	expectValue(t, registry, TransitionErrors, map[string]string{"type": "link", "class": "cel_error"}, 1)
	expectValue(t, registry, GroupOps, map[string]string{"type": "closure", "kind": "close", "outcome": "compensated"}, 1)
	expectValue(t, registry, ModuleHalted, map[string]string{"type": "closure"}, 1)
	expectValue(t, registry, ModuleHalted, map[string]string{"type": "link"}, 0)
	expectValue(t, registry, OperatorCommands, map[string]string{"verb": "unknown", "outcome": "rejected_unknown_verb"}, 1)
	expectValue(t, registry, OperatorCommands, map[string]string{"verb": "close", "outcome": "denied"}, 1)
	expectValue(t, registry, TargetCheckRejections, map[string]string{"type": "link", "phase": "run", "target": "youtrack"}, 1)
	expectValue(t, registry, TargetCheckRejections, map[string]string{"type": "ticket", "phase": "load", "target": "grafana"}, 1)
	expectValue(t, registry, OutboxPending, map[string]string{"kind": "host"}, 7)
}

func TestOBS9_10_11_EffectorMetrics(t *testing.T) {
	registry := newTestRegistry(t, 0, Build{Kind: "effector", Version: "2.0.0"})
	role := registry.Role("effector")
	role.EffectorFinal("youtrack", "comment", "ok", "", "", 2*time.Second, true)
	role.EffectorFinal("youtrack", "comment", "failed", "transient", "http_5xx", time.Second, false)
	role.EffectorFinal("youtrack", "comment", "failed", "", "", time.Second, true)
	role.Upstream("youtrack", "comment", 503, nil, 4*time.Second)
	role.Upstream("youtrack", "comment", 0, context.DeadlineExceeded, time.Second)
	expectValue(t, registry, CommandsExecuted, map[string]string{"target": "youtrack", "op": "comment"}, 3)
	expectValue(t, registry, EffectorOpDuration, map[string]string{"target": "youtrack", "op": "comment", "outcome": "ok"}, 1)
	expectValue(t, registry, EffectorOpDuration, map[string]string{"target": "youtrack", "op": "comment", "outcome": "failed"}, 1)
	expectValue(t, registry, EffectorErrors, map[string]string{"target": "youtrack", "op": "comment", "class": "transient", "code": "http_5xx"}, 1)
	expectValue(t, registry, UpstreamRequestDuration, map[string]string{"target": "youtrack", "op": "comment", "status_class": "5xx"}, 1)
	expectValue(t, registry, UpstreamRequestDuration, map[string]string{"target": "youtrack", "op": "comment", "status_class": "timeout"}, 1)
}

func TestOBS9_OperationContext(t *testing.T) {
	if _, _, _, ok := OperationFrom(context.Background()); ok {
		t.Fatal("an unmarked context has no operation")
	}
	//nolint:staticcheck // a nil context must not panic
	if _, _, _, ok := OperationFrom(nil); ok {
		t.Fatal("a nil context has no operation")
	}
	start := time.Unix(1_800_000_000, 0)
	target, op, started, ok := OperationFrom(WithOperation(context.Background(), "grafana", "render_panel", start))
	if !ok || target != "grafana" || op != "render_panel" || !started.Equal(start) {
		t.Fatalf("operation = %q %q %v %v", target, op, started, ok)
	}
}

func TestRLM11_LimiterSinkMapsLabels(t *testing.T) {
	registry := newTestRegistry(t, 0, Build{Kind: "effector", Version: "2.0.0"})
	sink := LimiterSink{Registry: registry}
	sink.LimiterAdd(LimiterRefusals, "youtrack.write", "concurrency", 1)
	sink.LimiterAdd(LimiterHolds, "youtrack.write", "", 2)
	sink.LimiterAdd(LimiterTokensGranted, "youtrack.write", "", 3)
	sink.LimiterSet(LimiterClockSkew, "", 1.5)
	sink.LimiterSet(LimiterBlockUntil, "youtrack.write", 1_800_000_000)
	sink.LimiterSet(LimiterBucketFillRatio, "youtrack.write", 0.25)
	sink.LimiterSet(RateDegraded, "youtrack.write", 1)
	sink.LimiterObserve(LimiterWait, "youtrack.write", 0.7)
	expectValue(t, registry, LimiterRefusals, map[string]string{"key": "youtrack.write", "reason": "concurrency"}, 1)
	expectValue(t, registry, LimiterHolds, map[string]string{"key": "youtrack.write"}, 2)
	expectValue(t, registry, LimiterTokensGranted, map[string]string{"key": "youtrack.write"}, 3)
	expectValue(t, registry, LimiterClockSkew, map[string]string{}, 1.5)
	expectValue(t, registry, LimiterBlockUntil, map[string]string{"key": "youtrack.write"}, 1_800_000_000)
	expectValue(t, registry, LimiterBucketFillRatio, map[string]string{"key": "youtrack.write"}, 0.25)
	expectValue(t, registry, RateDegraded, map[string]string{"key": "youtrack.write"}, 1)
	expectValue(t, registry, LimiterWait, map[string]string{"key": "youtrack.write"}, 1)
}

func TestOBS9_UpstreamClassOfWrappedTimeout(t *testing.T) {
	wrapped := errors.Join(errors.New("call failed"), context.DeadlineExceeded)
	if got := UpstreamStatusClass(0, wrapped); got != "timeout" {
		t.Fatalf("class = %q", got)
	}
}
