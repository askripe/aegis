package metrics

import (
	"strings"
	"testing"
)

func TestOBS10TrafficMetrics(t *testing.T) {
	registry := newTestRegistry(t, 0)
	names := []string{
		IngressRequests, MessagesPublished, MessagesConsumed, Transitions, CommandsSent,
		CommandsExecuted, Results, WaitingSignals, GroupOps, OperatorCommands,
		LimiterTokensGranted, LimiterHolds, LimiterDeferrals, LimiterWaitingSignals,
	}
	for _, name := range names {
		if !recordSample(t, registry, name) {
			t.Errorf("record %s failed", name)
		}
	}
	families := gatherFamilies(t, registry)
	for _, name := range names {
		if families[name] == nil || len(families[name].Metric) == 0 {
			t.Errorf("required traffic counter %s is absent", name)
		}
	}

	t.Run("denied command counted silently", func(t *testing.T) {
		registry := newTestRegistry(t, 0)
		if !registry.Inc(OperatorCommands, "close", "denied") {
			t.Fatal("denied command was not counted")
		}
		family := gatherFamilies(t, registry)[OperatorCommands]
		if got := counterValue(family, map[string]string{"verb": "close", "outcome": "denied"}); got != 1 {
			t.Fatalf("denied counter = %g, want 1", got)
		}
	})

	t.Run("all consumed and group outcomes", func(t *testing.T) {
		registry := newTestRegistry(t, 0)
		for _, outcome := range []string{"ack", "nak", "term", "in_progress"} {
			if !registry.Inc(MessagesConsumed, "host", "proc-link", outcome) {
				t.Errorf("consumed outcome %s was rejected", outcome)
			}
		}
		for _, kind := range []string{"close", "relink"} {
			for _, outcome := range []string{"committed", "skipped", "compensated", "compensation_failed"} {
				if !registry.Inc(GroupOps, "link", kind, outcome) {
					t.Errorf("group outcome %s/%s was rejected", kind, outcome)
				}
			}
		}
		for _, outcome := range []string{"accepted", "rejected_unknown_verb", "rejected_bad_argument", "denied", "declined"} {
			if !registry.Inc(OperatorCommands, "close", outcome) {
				t.Errorf("operator outcome %s was rejected", outcome)
			}
		}
		families := gatherFamilies(t, registry)
		if len(families[MessagesConsumed].Metric) != 4 || len(families[GroupOps].Metric) != 8 || len(families[OperatorCommands].Metric) != 5 {
			t.Fatalf("outcome cardinalities: consumed %d, group %d, operator %d", len(families[MessagesConsumed].Metric), len(families[GroupOps].Metric), len(families[OperatorCommands].Metric))
		}
	})

	t.Run("rates are query derived", func(t *testing.T) {
		body := requestAdmin(t, adminHandler(t, registry, nil, nil), "GET", "/metrics").Body.String()
		for _, forbidden := range []string{"aegis_messages_published_per_second", "aegis_requests_rate", "aegis_operator_commands_rate"} {
			if strings.Contains(body, forbidden) {
				t.Errorf("unexpected exported rate %s", forbidden)
			}
		}
	})
}

func TestOBS11ErrorMetricsByClass(t *testing.T) {
	registry := newTestRegistry(t, 0)
	names := []string{IngressRejections, TransitionErrors, EffectorErrors, DeadLetters, TargetCheckRejections, TraceSpansDropped, LimiterRefusals, LimiterCASConflicts, LimiterPauses}
	for _, name := range names {
		if !recordSample(t, registry, name) {
			t.Errorf("record %s failed", name)
		}
	}
	families := gatherFamilies(t, registry)
	for _, name := range names {
		if families[name] == nil || len(families[name].Metric) == 0 {
			t.Errorf("required error counter %s is absent", name)
		}
	}

	t.Run("dead letter counted", func(t *testing.T) {
		registry := newTestRegistry(t, 0)
		if !registry.Inc(DeadLetters, "host", "proc", "enrich") {
			t.Fatal("dead letter was not counted")
		}
		family := gatherFamilies(t, registry)[DeadLetters]
		if got := counterValue(family, map[string]string{"kind": "host", "family": "proc", "unit": "enrich"}); got != 1 {
			t.Fatalf("dead-letter counter = %g, want 1", got)
		}
	})

	t.Run("closed reason phase and family sets", func(t *testing.T) {
		registry := newTestRegistry(t, 0)
		for _, reason := range []string{"auth", "body_too_large", "invalid", "not_ready", "publish_failed"} {
			registry.Inc(IngressRejections, "alertmanager", reason)
		}
		for _, class := range []string{"cel_error", "limit_exceeded", "invalid_output", "cas_conflict", "store_error", "timeout"} {
			registry.Inc(TransitionErrors, "ticket", class)
		}
		for _, family := range []string{"stage", "proc", "effector", "advisory"} {
			registry.Inc(DeadLetters, "host", family, "enrich")
		}
		for _, phase := range []string{"load", "run"} {
			registry.Inc(TargetCheckRejections, "ticket", phase, "youtrack")
		}
		for _, reason := range []string{"local_limit", "upstream_pause", "contention"} {
			registry.Inc(LimiterRefusals, "youtrack.write", reason)
		}
		families := gatherFamilies(t, registry)
		if len(families[IngressRejections].Metric) != 5 || len(families[TransitionErrors].Metric) != 6 || len(families[DeadLetters].Metric) != 4 || len(families[TargetCheckRejections].Metric) != 2 || len(families[LimiterRefusals].Metric) != 3 {
			t.Fatalf("closed-set metric counts differ: %+v", families)
		}
	})

	t.Run("all effector classes and documented codes are accepted", func(t *testing.T) {
		registry := newTestRegistry(t, 0)
		for class := range classLabel.fixed {
			for code := range errorCodes {
				if !registry.Inc(EffectorErrors, "youtrack", "comment", class, code) {
					t.Fatalf("effector class/code %s/%s was rejected", class, code)
				}
			}
		}
		family := gatherFamilies(t, registry)[EffectorErrors]
		if got, want := len(family.Metric), len(classLabel.fixed)*len(errorCodes); got != want {
			t.Fatalf("effector class/code series = %d, want %d", got, want)
		}
	})
}
