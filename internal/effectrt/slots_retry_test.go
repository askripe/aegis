package effectrt

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestProcessCommandRetryResolution(t *testing.T) {
	t.Run("External operation uses resolved manifest retry", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","calls":[{"slot":"q","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'`))
		manifestRetry := RetryPolicy{MaxAttempts: 7, Backoff: 3 * time.Second, BackoffMax: 90 * time.Second}
		r.engine.resolver = ResolverFunc(func(context.Context, string) (TargetResolution, error) {
			return TargetResolution{Status: "available", Queue: true, Retry: manifestRetry}, nil
		})
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		command := latestCommand(t, r)
		if command.Retry != manifestRetry {
			t.Fatalf("command retry = %#v, want resolved manifest %#v", command.Retry, manifestRetry)
		}
	})

	t.Run("Explicit zero backoff values are preserved", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","calls":[{"slot":"q","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'`))
		r.engine.resolver = ResolverFunc(func(context.Context, string) (TargetResolution, error) {
			return TargetResolution{Status: "available", Retry: RetryPolicy{MaxAttempts: 7}}, nil
		})
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		command := latestCommand(t, r)
		if command.Retry.MaxAttempts != 7 || command.Retry.Backoff != 0 || command.Retry.BackoffMax != 0 {
			t.Fatalf("zero manifest backoff was replaced: %#v", command.Retry)
		}
	})

	t.Run("Unset manifest attempts defaults to five", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working","calls":[{"slot":"q","target":"grafana.render_panel","args":{},"timeout":"1m"}]}'`))
		r.engine.resolver = ResolverFunc(func(context.Context, string) (TargetResolution, error) {
			return TargetResolution{Status: "available", Retry: RetryPolicy{Backoff: 3 * time.Second, BackoffMax: 90 * time.Second}}, nil
		})
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		command := latestCommand(t, r)
		if command.Retry.MaxAttempts != 5 || command.Retry.Backoff != 3*time.Second || command.Retry.BackoffMax != 90*time.Second {
			t.Fatalf("retry = %#v, want default max_attempts 5 with explicit backoff", command.Retry)
		}
	})

	t.Run("Process module uses only explicit embedding fallback", func(t *testing.T) {
		text := strings.Replace(rootYAML(`  start: '{"state":"working","calls":[{"slot":"q","target":"child","args":{},"timeout":"1m"}]}'`), "targets: [grafana.render_panel]", "targets: [child]", 1)
		r := newRig(t, text)
		child := newRig(t, callableYAML("child", "grafana.render_panel", `  start: '{"state":"done","result":{"status":"ok"}}'`))
		r.modules[child.def.Name] = child.def
		fallback := RetryPolicy{MaxAttempts: 5, Backoff: 2 * time.Second, BackoffMax: 60 * time.Second}
		r.engine.retry = fallback
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		if got := latestCommand(t, r).Retry; got != fallback {
			t.Fatalf("module retry = %#v, want explicit fallback %#v", got, fallback)
		}
	})

	// F-910: an engine built without Dependencies.Retry has no implicit
	// 3 / 1s / 30s default; a process module command carries the zero policy.
	t.Run("no implicit retry default", func(t *testing.T) {
		text := strings.Replace(rootYAML(`  start: '{"state":"working","calls":[{"slot":"q","target":"child","args":{},"timeout":"1m"}]}'`), "targets: [grafana.render_panel]", "targets: [child]", 1)
		r := newRig(t, text)
		child := newRig(t, callableYAML("child", "grafana.render_panel", `  start: '{"state":"done","result":{"status":"ok"}}'`))
		r.modules[child.def.Name] = child.def
		if r.engine.retry != (RetryPolicy{}) {
			t.Fatalf("engine retry without Dependencies.Retry = %#v, want zero", r.engine.retry)
		}
		startEvent(t, r.engine, "SRE-12", "m1", nil)
		if got := latestCommand(t, r).Retry; got != (RetryPolicy{}) {
			t.Fatalf("module retry = %#v, want the zero policy", got)
		}
	})

	t.Run("Definition retry member is rejected", func(t *testing.T) {
		text := rootYAML(`  start: '{"state":"idle"}'`) + "retry: {max_attempts: 9, backoff: 3s, backoff_max: 90s}\n"
		if _, err := ParseDefinition([]byte(text), "retry.yaml"); err == nil || !strings.Contains(err.Error(), "retry") {
			t.Fatalf("definition retry was accepted: %v", err)
		}
	})
}
