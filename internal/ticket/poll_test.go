package ticket

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/logcheck"
)

// publishCall is the synthetic closure event publish for seq.
func publishCall(seq uint64) call {
	return call{kind: "publish", subject: "aegis.youtrack", msgID: fmt.Sprintf("ticket:%d", seq)}
}

// wantPublish is the call list of the resolved branch.
func wantPublish(seq uint64) []call {
	return []call{inProgress, getLink, inProgress, getRecords, inProgress, pollCall, inProgress, publishCall(seq)}
}

// noLines fails unless the handler wrote no line.
func noLines(t *testing.T, e *env) {
	t.Helper()
	if msgs := logcheck.Msgs(e.log.String()); len(msgs) != 0 {
		t.Fatalf("lines %v, want none from the handler", msgs)
	}
}

// TestPollUnresolved verifies that an unresolved issue proceeds to comment.
// See openspec/specs/ticketing/spec.md, RV-16 and RV-18.
func TestPollBranches(t *testing.T) {
	for _, link := range []string{linkTwoField, linkEmptyID} {
		t.Run("create_"+link, func(t *testing.T) {
			e := newEnv(t)
			seedRecord(e, alertPlain("firing", N1))
			seedLink(e, link)
			if err := e.run(t, e.message(eventPayload(linkKey(N1), keyA, 0), 42)); err != nil {
				t.Fatalf("handler: %v", err)
			}
			wantCalls(t, e.calls, wantCreate())
		})
	}
	for _, link := range []string{linkClosed, linkPending} {
		t.Run("skip_"+link, func(t *testing.T) {
			e := newEnv(t)
			seedRecord(e, alertPlain("firing", N1))
			seedLink(e, link)
			if err := e.run(t, e.message(eventPayload(linkKey(N1), keyA, 0), 42)); err != nil {
				t.Fatalf("handler: %v", err)
			}
			wantCalls(t, e.calls, []call{inProgress, getLink, inProgress, getRecords})
			if n := len(logcheck.Find(e.log.String(), "ticket skipped")); n != 1 {
				t.Fatalf("%d ticket skipped lines, want 1", n)
			}
		})
	}
	t.Run("ticketed_polls_after_the_reads", func(t *testing.T) {
		e := newEnv(t)
		seedRecord(e, alertPlain("firing", N1))
		seedLink(e, linkTicketed)
		if err := e.run(t, e.message(eventPayload(linkKey(N1), keyA, 0), 42)); err != nil {
			t.Fatalf("handler: %v", err)
		}
		got := e.calls.list()
		want := []call{inProgress, getLink, inProgress, getRecords, inProgress, pollCall}
		for i, w := range want {
			if !callsEqual(got[i], w) {
				t.Fatalf("call %d = %s, want %s:\n%s", i, got[i], w, e.calls)
			}
		}
	})
	t.Run("record_absent", func(t *testing.T) {
		e := newEnv(t)
		seedLink(e, linkTicketed)
		if err := e.run(t, e.message(eventPayload(linkKey(N1), keyA, 0), 42)); err == nil {
			t.Fatal("handler returned nil for an absent record")
		}
		wantCalls(t, e.calls, []call{inProgress, getLink, inProgress, getRecords})
	})
	t.Run("alerts_too_short", func(t *testing.T) {
		e := newEnv(t)
		seedRecord(e, alertPlain("firing", N1))
		seedLink(e, linkTicketed)
		if err := e.run(t, e.message(eventPayload(linkKey(N1), keyA, 1), 42)); err == nil {
			t.Fatal("handler returned nil for an alert index beyond body.alerts")
		}
		wantCalls(t, e.calls, []call{inProgress, getLink, inProgress, getRecords})
	})
}

// Alerts that lack a field required only by the comment text.
// See openspec/specs/ticketing/spec.md, YT-10.
var incompleteAlerts = map[string]string{
	"no_status":    `{"startsAt":"` + startsAt + `","labels":{"alertname":"` + N1 + `"}}`,
	"no_labels":    `{"status":"firing","startsAt":"` + startsAt + `"}`,
	"no_alertname": `{"status":"firing","startsAt":"` + startsAt + `","labels":{}}`,
	"no_startsAt":  `{"status":"firing","labels":{"alertname":"` + N1 + `"}}`,
}

// TestPollResolved verifies that a resolved issue publishes closure instead of commenting.
// See openspec/specs/ticketing/spec.md, RV-18 and RV-19.
func TestPollComment(t *testing.T) {
	t.Run("not_resolved_comments", func(t *testing.T) {
		e := newEnv(t)
		seedRecord(e, alertPlain("firing", N1))
		seedLink(e, linkTicketed)
		e.client.set["poll"] = []ytResult{pollNotResolvedAnswer}
		if err := e.run(t, e.message(eventPayload(linkKey(N1), keyA, 0), 43)); err != nil {
			t.Fatalf("handler: %v", err)
		}
		wantCalls(t, e.calls, wantComment(43))
		if n := len(logcheck.Find(e.log.String(), "comment added")); n != 1 {
			t.Fatalf("%d comment added lines, want 1", n)
		}
	})
	for name, alert := range incompleteAlerts {
		t.Run(name+"_not_resolved", func(t *testing.T) {
			e := newEnv(t)
			e.records.seed(keyA, []byte(recordValue(recA, alert)))
			seedLink(e, linkTicketed)
			if err := e.run(t, e.message(eventPayload(linkKey(N1), keyA, 0), 43)); err == nil {
				t.Fatal("handler returned nil for an alert without a text field")
			}
			wantCalls(t, e.calls, []call{inProgress, getLink, inProgress, getRecords, inProgress, pollCall})
		})
		t.Run(name+"_resolved", func(t *testing.T) {
			e := newEnv(t)
			e.records.seed(keyA, []byte(recordValue(recA, alert)))
			seedLink(e, linkTicketed)
			e.client.set["poll"] = []ytResult{pollResolvedAnswer}
			if err := e.run(t, e.message(eventPayload(linkKey(N1), keyA, 0), 43)); err != nil {
				t.Fatalf("handler: %v, want the publish and nil", err)
			}
			wantCalls(t, e.calls, wantPublish(43))
		})
	}
}

// TestPollResolvedLog verifies the synthetic closure outcome record.
// See openspec/specs/ticketing/spec.md, RV-19.
// See openspec/specs/reverse-channel/spec.md, RV-28.
func TestPollPublish(t *testing.T) {
	t.Run("resolved", func(t *testing.T) {
		e := newEnv(t)
		seedRecord(e, alertJSON("firing", N1))
		seedLink(e, linkTicketed)
		e.client.set["poll"] = []ytResult{pollResolvedAnswer}
		if err := e.run(t, e.message(eventPayload(linkKey(N1), keyA, 0), 42)); err != nil {
			t.Fatalf("handler: %v", err)
		}
		wantCalls(t, e.calls, wantPublish(42))
		jsonEqual(t, "event", callValue(t, e.calls, "publish", ""), []byte(fmt.Sprintf(`{"issue":%q,"resolved":true}`, T1)))
		for _, c := range e.calls.list() {
			if c.kind == "comment" || c.kind == "put" || c.kind == "create" {
				t.Fatalf("the resolved branch made %s", c)
			}
		}
		if n := len(logcheck.Find(e.log.String(), "comment added")); n != 0 {
			t.Fatalf("%d comment added lines, want 0", n)
		}
		lines := logcheck.Find(e.log.String(), "closure published")
		if len(lines) != 1 {
			t.Fatalf("%d closure published lines, want 1:\n%s", len(lines), e.log)
		}
		l := lines[0]
		if l.Level != "INFO" || l.String("consumer") != ConsumerName || l.String("seq") != "42" ||
			l.String("link") != linkKey(N1) || l.String("episode") != "7" || l.String("ticket") != T1 {
			t.Fatalf("closure published line %v", l.Fields)
		}
		if got := l.Keys(); fmt.Sprint(got) != "[consumer episode link seq ticket]" {
			t.Fatalf("closure published keys %v", got)
		}
	})
	t.Run("publish_blocks", func(t *testing.T) {
		e := newEnv(t)
		seedRecord(e, alertPlain("firing", N1))
		seedLink(e, linkTicketed)
		e.client.set["poll"] = []ytResult{pollResolvedAnswer}
		e.bus.block = func(string, string) bool { return true }
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- e.h(ctx, e.message(eventPayload(linkKey(N1), keyA, 0), 42)) }()
		select {
		case err := <-done:
			t.Fatalf("handler returned %v while the publish blocks", err)
		case <-time.After(300 * time.Millisecond):
		}
		cancel()
		if err := <-done; err == nil {
			t.Fatal("handler returned nil without the publish acknowledgement")
		}
		noLines(t, e)
	})
}

// TestPollFailures verifies poll failure and progress boundaries.
// See openspec/specs/ticketing/spec.md, RV-20.
func TestPollErrors(t *testing.T) {
	pollFails := map[string]ytResult{
		"poll_500":       {status: 500},
		"poll_transport": {err: errors.New("rb19 transport error")},
		"poll_deadline":  {err: fmt.Errorf("fake: %w", context.DeadlineExceeded)},
		"poll_2xx_empty": {status: 200, body: `{}`},
		"poll_2xx_text":  {status: 200, body: `{"resolved":"x"}`},
	}
	for name, r := range pollFails {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			seedRecord(e, alertPlain("firing", N1))
			seedLink(e, linkTicketed)
			e.client.set["poll"] = []ytResult{r}
			if err := e.run(t, e.message(eventPayload(linkKey(N1), keyA, 0), 42)); err == nil {
				t.Fatal("handler returned nil for a failed poll")
			}
			wantCalls(t, e.calls, []call{inProgress, getLink, inProgress, getRecords, inProgress, pollCall})
			noLines(t, e)
		})
	}
	for name, perr := range map[string]error{"publish_error": errors.New("test: publish failed"), "publish_deadline": context.DeadlineExceeded} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			seedRecord(e, alertPlain("firing", N1))
			seedLink(e, linkTicketed)
			e.client.set["poll"] = []ytResult{pollResolvedAnswer}
			e.bus.fail = func(string, string) error { return perr }
			err := e.run(t, e.message(eventPayload(linkKey(N1), keyA, 0), 42))
			if !errors.Is(err, perr) {
				t.Fatalf("handler error %v, want %v", err, perr)
			}
			wantCalls(t, e.calls, wantPublish(42))
			noLines(t, e)
		})
	}
}

// TestPollResultForms verifies all accepted and refused resolved-field forms.
// See openspec/specs/ticketing/spec.md, RV-20.
func TestPollInProgress(t *testing.T) {
	branches := map[string]struct {
		answer ytResult
		want   []call
	}{
		"not_resolved": {pollNotResolvedAnswer, wantComment()},
		"resolved":     {pollResolvedAnswer, wantPublish(42)},
	}
	for name, b := range branches {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			seedRecord(e, alertPlain("firing", N1))
			seedLink(e, linkTicketed)
			e.client.set["poll"] = []ytResult{b.answer}
			if err := e.run(t, e.message(eventPayload(linkKey(N1), keyA, 0), 42)); err != nil {
				t.Fatalf("handler: %v", err)
			}
			wantCalls(t, e.calls, b.want)
			got := e.calls.list()
			n := 0
			for _, c := range b.want {
				if c.kind == "in_progress" {
					n++
				}
			}
			// The post-commit OBX-4 calls have no progress point; every ordered
			// step through the staged emit keeps the old direct-preceding check.
			for i, c := range got[:2*n] {
				if c.kind != "in_progress" && (i == 0 || got[i-1].kind != "in_progress") {
					t.Fatalf("call %s is not directly preceded by InProgress:\n%s", c, e.calls)
				}
			}
			for k := 1; k <= n; k++ {
				fail := fmt.Errorf("rb20 in progress %d failed", k)
				e := newEnv(t)
				seedRecord(e, alertPlain("firing", N1))
				seedLink(e, linkTicketed)
				e.client.set["poll"] = []ytResult{b.answer}
				m := e.message(eventPayload(linkKey(N1), keyA, 0), 42)
				m.failAt, m.failErr = k, fail
				if err := e.run(t, m); !errors.Is(err, fail) {
					t.Fatalf("k = %d: handler error %v, want the InProgress error", k, err)
				}
				wantCalls(t, e.calls, b.want[:2*k-1])
			}
		})
	}
}
