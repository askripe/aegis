package youtrack

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/testyt"
)

// TestEFC_4_ProductionErrorSettlement drives the production YouTrack processor
// (NewProcessor, the processor cmd/aegis wires for the youtrack effector role)
// against a 127.0.0.1 YouTrack double answering an HTTP error status. The
// answer is classified by primitive.ClassifyHTTP and converted by the
// effector's own conversion, so the EFC-3/EFC-4 scenarios are asserted on the
// path the binary runs, with literal expected classes, codes and delays.
func TestEFC_4_ProductionErrorSettlement(t *testing.T) {
	run := func(t *testing.T, answer testyt.Answer) (*testRig, effector.Command, *testDelivery) {
		t.Helper()
		rig := newTestRig(t)
		rig.server.Set(issuePath("ITI-1"), answer, answer)
		processor := rig.processor(t, rig.effector(t), "get_issue")
		cmd := rig.command(t, "get_issue", 1, map[string]any{"issue": "ITI-1"})
		// EFC-4 "Rate limited": attempt 1 with backoff 2 s, backoff_max 60 s
		// and not_after 5 min away.
		cmd.Retry = effector.Retry{MaxAttempts: 5, Backoff: 2 * time.Second, BackoffMax: 60 * time.Second}
		cmd.NotAfter = rig.now.Add(5 * time.Minute)
		delivery := rig.delivery(t, cmd, 1)
		if err := processor.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		return rig, cmd, delivery
	}
	requireFinished := func(t *testing.T, rig *testRig, delivery *testDelivery, class effector.ErrorClass, code string) {
		t.Helper()
		results := rig.pub.results(t)
		if len(results) != 1 {
			t.Fatalf("results = %#v, want one", results)
		}
		result := results[0]
		if result.Status != effector.StatusFailed || result.Error == nil || result.Error.Class != class || result.Error.Code != code ||
			result.Output != nil || result.Attempts != 1 {
			t.Fatalf("result = status %s error %#v output %#v attempts %d, want failed %s/%s with null output after attempt 1",
				result.Status, result.Error, result.Output, result.Attempts, class, code)
		}
		ack, term, naks := delivery.state()
		if ack+term != 1 || len(naks) != 0 {
			t.Fatalf("settlement ack=%d term=%d naks=%v, want one final settlement and no retry", ack, term, naks)
		}
		if requests := rig.server.RequestsOf(issuePath("ITI-1")); len(requests) != 1 {
			t.Fatalf("upstream requests = %d, want 1", len(requests))
		}
	}

	t.Run("Failed result", func(t *testing.T) {
		// EFC-3: command C fails on attempt 1 with HTTP 400.
		rig, _, delivery := run(t, testAnswerWithStatus(http.StatusBadRequest, `{"error":"bad"}`))
		requireFinished(t, rig, delivery, "permanent", "http_4xx")
	})

	t.Run("Unauthorized is not retried", func(t *testing.T) {
		// EFC-4: attempt 1 of 5, unchanged credential, the request answers 401.
		rig, _, delivery := run(t, testAnswerWithStatus(http.StatusUnauthorized, `{}`))
		requireFinished(t, rig, delivery, "unauthorized", "http_401")
	})

	t.Run("Forbidden is terminal unauthorized", func(t *testing.T) {
		rig, _, delivery := run(t, testAnswerWithStatus(http.StatusForbidden, `{}`))
		requireFinished(t, rig, delivery, "unauthorized", "http_403")
	})

	t.Run("Rate limited", func(t *testing.T) {
		// EFC-4: the upstream answers 429 with Retry-After: 7; the effector
		// negatively acknowledges C with a delay of 7 s and publishes no result.
		answer := testyt.Answer{Status: http.StatusTooManyRequests, Body: `{}`, Header: http.Header{"Retry-After": []string{"7"}}}
		rig, _, delivery := run(t, answer)
		ack, term, naks := delivery.state()
		if ack != 0 || term != 0 || len(naks) != 1 || naks[0] != 7*time.Second {
			t.Fatalf("settlement ack=%d term=%d naks=%v, want one NAK of 7s", ack, term, naks)
		}
		if results := rig.pub.results(t); len(results) != 0 {
			t.Fatalf("a rate-limited attempt published %#v", results)
		}
	})
}
