package youtrack

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/primitive"
	"github.com/askripe/aegis/internal/limiter"
)

type rotatingToken struct {
	mu      sync.Mutex
	current string
	next    string
	reloads int
}

func (t *rotatingToken) Token() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.current
}

func (t *rotatingToken) Reload() (bool, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.reloads++
	if t.next == "" || t.next == t.current {
		return false, nil
	}
	t.current = t.next
	return true, nil
}

func pageRatePolicies() []limiter.Policy {
	return []limiter.Policy{
		{KeyTemplate: ReadRateKey, Rate: 0.001, Burst: 100, ReserveMax: 100},
		{KeyTemplate: WriteRateKey, Rate: 0.001, Burst: 100, ReserveMax: 100},
	}
}

func rateTokensMilli(t *testing.T, rig *testRig, key string) int64 {
	t.Helper()
	var record limiter.BucketRecord
	if err := json.Unmarshal(rig.rate.value(t, "rl."+key), &record); err != nil {
		t.Fatal(err)
	}
	return record.TokensMilli
}

func fullSearchPage(marker string) []any {
	page := make([]any, 100)
	for i := range page {
		page[i] = ownSearchIssue("ITI-"+itoa(i+1), marker, int64(i+1))
	}
	return page
}

func fullCommentPage(marker string) []any {
	page := make([]any, 100)
	for i := range page {
		page[i] = rawOwnComment("c-"+itoa(i), marker, int64(i+1))
	}
	return page
}

func fullPlainCommentPage() []any {
	page := make([]any, 100)
	for i := range page {
		page[i] = map[string]any{"id": "plain-" + itoa(i), "text": "ordinary discussion", "created": int64(i + 1), "deleted": false, "author": map[string]any{"login": "aegis-bot"}}
	}
	return page
}

func TestPRIM22ProductionRetryUsesCurrentOperationToken(t *testing.T) {
	for _, test := range []struct {
		name         string
		seed         bool
		wantRequests int
		wantOK       bool
	}{
		{name: "Free read token retries", wantRequests: 2, wantOK: true},
		{name: "Refused read token returns original 401", seed: true, wantRequests: 1, wantOK: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			rig := newTestRig(t)
			tokens := &rotatingToken{current: "old-token", next: "new-token"}
			e := rig.effector(t, func(cfg *Config) {
				cfg.Tokens = tokens
				cfg.Rate = rig.rate
				cfg.RatePolicies = pageRatePolicies()
				cfg.Sleep = func(context.Context, time.Duration) error {
					t.Error("non-blocking retry acquisition slept")
					return nil
				}
			})
			rig.server.Set(issuePath("ITI-1"),
				testAnswerWithStatus(http.StatusUnauthorized, `{}`),
				testAnswer(jsonBody(t, issueWithFields("ITI-1", "Open", "Normal"))))
			if test.seed {
				seedRateRecord(t, rig, ReadRateKey, 1000, 0)
			}
			processor := rig.processor(t, e, "get_issue")
			cmd := rig.command(t, "get_issue", 1, map[string]any{"issue": "ITI-1"})
			delivery := rig.delivery(t, cmd, 1)
			if err := processor.Handle(context.Background(), delivery); err != nil {
				t.Fatal(err)
			}
			requests := rig.server.RequestsOf(issuePath("ITI-1"))
			if len(requests) != test.wantRequests || tokens.reloads != 1 {
				t.Fatalf("requests=%d reloads=%d", len(requests), tokens.reloads)
			}
			results := rig.pub.results(t)
			if test.wantOK {
				if len(results) != 1 || results[0].Status != effector.StatusOK || requests[1].Header.Get("Authorization") != "Bearer new-token" {
					t.Fatalf("results=%#v requests=%#v", results, requests)
				}
			} else {
				if len(results) != 1 || results[0].Error == nil || results[0].Error.Class != effector.ClassUnauthorized || results[0].Error.Code != primitive.CodeHTTP401 {
					t.Fatalf("results=%#v", results)
				}
			}
		})
	}
}

func TestD150SearchAndCommentPagesTakeOneTokenEach(t *testing.T) {
	t.Run("Search page after zero takes one read token", func(t *testing.T) {
		rig := newTestRig(t)
		marker := validMarker()
		rig.server.Set(searchPath("ITI", marker, 0), testAnswer(jsonBody(t, fullSearchPage(marker))))
		rig.server.Set(searchPath("ITI", marker, 100), testAnswer("[]"))
		e := rig.effector(t, func(cfg *Config) { cfg.Rate = rig.rate; cfg.RatePolicies = pageRatePolicies() })
		processor := rig.processor(t, e, "search_issues")
		cmd := rig.command(t, "search_issues", 1, map[string]any{"marker": marker, "project": "ITI", "limit": 500})
		if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 1)); err != nil {
			t.Fatal(err)
		}
		if got := rateTokensMilli(t, rig, ReadRateKey); got != 98000 {
			t.Fatalf("read tokens=%d, want 98000 after two pages", got)
		}
		if len(rig.server.RequestsOf(searchPath("ITI", marker, 100))) != 1 || len(rig.pub.results(t)) != 1 {
			t.Fatal("the second search page did not complete")
		}
	})

	t.Run("Raw comment page after zero takes one read token", func(t *testing.T) {
		rig := newTestRig(t)
		marker := "v2:agg:paged"
		rig.server.Set(commentsPath("ITI-1", 0), testAnswer(jsonBody(t, fullCommentPage(marker))))
		rig.server.Set(commentsPath("ITI-1", 100), testAnswer("[]"))
		e := rig.effector(t, func(cfg *Config) { cfg.Rate = rig.rate; cfg.RatePolicies = pageRatePolicies() })
		processor := rig.processor(t, e, "count_comments")
		cmd := rig.command(t, "count_comments", 1, map[string]any{"issue": "ITI-1"})
		if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 1)); err != nil {
			t.Fatal(err)
		}
		if got := rateTokensMilli(t, rig, ReadRateKey); got != 98000 {
			t.Fatalf("read tokens=%d, want 98000 after two pages", got)
		}
		if len(rig.server.RequestsOf(commentsPath("ITI-1", 100))) != 1 || len(rig.pub.results(t)) != 1 {
			t.Fatal("the second raw comment page did not complete")
		}
	})

	t.Run("Primitive write pre-read page after zero takes one write token", func(t *testing.T) {
		rig := newTestRig(t)
		marker := "v2:cmd:paged-write"
		rig.server.Set(primitiveCommentsPath("ITI-1", 0), testAnswer(jsonBody(t, fullPlainCommentPage())))
		rig.server.Set(primitiveCommentsPath("ITI-1", 100), testAnswer("[]"))
		rig.server.Set(primitivePostCommentPath("ITI-1"), testAnswer(commentPostBody("c-new", marker)))
		e := rig.effector(t, func(cfg *Config) { cfg.Rate = rig.rate; cfg.RatePolicies = pageRatePolicies() })
		processor := rig.processor(t, e, "comment")
		cmd := rig.command(t, "comment", 1, commentArgs(marker))
		if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 1)); err != nil {
			t.Fatal(err)
		}
		if got := rateTokensMilli(t, rig, WriteRateKey); got != 97000 {
			t.Fatalf("write tokens=%d, want 97000 after two pre-read pages and the write", got)
		}
		if len(rig.server.RequestsOf(primitiveCommentsPath("ITI-1", 100))) != 1 || len(rig.server.RequestsOf(primitivePostCommentPath("ITI-1"))) != 1 {
			t.Fatal("paged comment write did not complete")
		}
	})
}

func TestD150PageRefusalEndsRateLimitedWithoutSendingPage(t *testing.T) {
	t.Run("Search", func(t *testing.T) {
		rig := newTestRig(t)
		marker := validMarker()
		rig.server.Set(searchPath("ITI", marker, 0), testAnswer(jsonBody(t, fullSearchPage(marker))))
		e := rig.effector(t, func(cfg *Config) { cfg.Rate = rig.rate; cfg.RatePolicies = pageRatePolicies() })
		seedRateRecord(t, rig, ReadRateKey, 1000, 0)
		processor := rig.processor(t, e, "search_issues")
		cmd := rig.command(t, "search_issues", 1, map[string]any{"marker": marker, "project": "ITI", "limit": 500})
		delivery := rig.delivery(t, cmd, 1)
		if err := processor.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		_, _, naks := delivery.state()
		if len(naks) != 1 || len(rig.pub.results(t)) != 0 || len(rig.server.RequestsOf(searchPath("ITI", marker, 100))) != 0 {
			t.Fatalf("naks=%v results=%#v later pages=%d", naks, rig.pub.results(t), len(rig.server.RequestsOf(searchPath("ITI", marker, 100))))
		}
	})

	t.Run("Raw comment list", func(t *testing.T) {
		rig := newTestRig(t)
		rig.server.Set(commentsPath("ITI-1", 0), testAnswer(jsonBody(t, fullCommentPage("v2:agg:paged"))))
		e := rig.effector(t, func(cfg *Config) { cfg.Rate = rig.rate; cfg.RatePolicies = pageRatePolicies() })
		seedRateRecord(t, rig, ReadRateKey, 1000, 0)
		processor := rig.processor(t, e, "count_comments")
		cmd := rig.command(t, "count_comments", 1, map[string]any{"issue": "ITI-1"})
		delivery := rig.delivery(t, cmd, 1)
		if err := processor.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		_, _, naks := delivery.state()
		if len(naks) != 1 || len(rig.pub.results(t)) != 0 || len(rig.server.RequestsOf(commentsPath("ITI-1", 100))) != 0 {
			t.Fatalf("naks=%v results=%#v later pages=%d", naks, rig.pub.results(t), len(rig.server.RequestsOf(commentsPath("ITI-1", 100))))
		}
	})

	t.Run("Primitive write pre-read", func(t *testing.T) {
		rig := newTestRig(t)
		marker := "v2:cmd:refused-page"
		rig.server.Set(primitiveCommentsPath("ITI-1", 0), testAnswer(jsonBody(t, fullPlainCommentPage())))
		e := rig.effector(t, func(cfg *Config) { cfg.Rate = rig.rate; cfg.RatePolicies = pageRatePolicies() })
		seedRateRecord(t, rig, WriteRateKey, 2000, 0)
		processor := rig.processor(t, e, "comment")
		cmd := rig.command(t, "comment", 1, commentArgs(marker))
		delivery := rig.delivery(t, cmd, 1)
		if err := processor.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		_, _, naks := delivery.state()
		if len(naks) != 1 || len(rig.pub.results(t)) != 0 || len(rig.server.RequestsOf(primitiveCommentsPath("ITI-1", 100))) != 0 || len(rig.server.RequestsOf(primitivePostCommentPath("ITI-1"))) != 0 {
			t.Fatalf("naks=%v results=%#v requests=%#v", naks, rig.pub.results(t), rig.server.Requests())
		}
	})
}

func pollA32(t *testing.T, condition func() bool, description string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("bounded poll timed out: %s", description)
}

func TestD150LaterPageHoldPublishesMetadataBeforeSending(t *testing.T) {
	rig := newTestRig(t)
	marker := validMarker()
	rig.server.Set(searchPath("ITI", marker, 0), testAnswer(jsonBody(t, fullSearchPage(marker))))
	rig.server.Set(searchPath("ITI", marker, 100), testAnswer("[]"))
	fakeNow := *rig.now
	rig.rate.now = func() time.Time { return fakeNow }
	sleepStarted := make(chan time.Duration, 1)
	release := make(chan struct{})
	e := rig.effector(t, func(cfg *Config) {
		cfg.Rate = rig.rate
		cfg.Publisher = rig.pub
		cfg.AttemptTimeout = 30 * time.Second
		cfg.RatePolicies = []limiter.Policy{{KeyTemplate: ReadRateKey, Rate: 0.25, Burst: 100, ReserveMax: 100}}
		cfg.Now = func() time.Time { return fakeNow }
		cfg.Sleep = func(ctx context.Context, delay time.Duration) error {
			select {
			case sleepStarted <- delay:
			default:
			}
			select {
			case <-release:
				fakeNow = fakeNow.Add(delay)
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	})
	seedRateRecord(t, rig, ReadRateKey, 1000, 0)
	processor := rig.processor(t, e, "search_issues")
	processor.manifest.Limits.HoldMax = 10 * time.Second
	cmd := rig.command(t, "search_issues", 1, map[string]any{"marker": marker, "project": "ITI", "limit": 500})
	done := make(chan error, 1)
	go func() { done <- processor.Handle(context.Background(), rig.delivery(t, cmd, 1)) }()
	select {
	case delay := <-sleepStarted:
		if delay != 4*time.Second {
			t.Fatalf("hold delay=%s, want 4s", delay)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("later page did not enter its limiter hold")
	}
	pollA32(t, func() bool { return len(waitingMessages(t, rig.pub)) == 1 }, "held-page waiting signal")
	if got := len(rig.server.RequestsOf(searchPath("ITI", marker, 100))); got != 0 {
		t.Fatalf("later page was sent during its hold: %d requests", got)
	}
	messages := waitingMessages(t, rig.pub)
	var frame struct {
		Reason        string   `json:"reason"`
		LimiterKeys   []string `json:"limiter_keys"`
		ExpectedStart string   `json:"expected_start"`
		WaitMS        int64    `json:"wait_ms"`
	}
	if err := json.Unmarshal(messages[0].data, &frame); err != nil {
		t.Fatal(err)
	}
	if frame.Reason != limiter.ReasonLocalLimit || len(frame.LimiterKeys) != 1 || frame.LimiterKeys[0] != ReadRateKey || frame.ExpectedStart == "" || frame.WaitMS != 4000 {
		t.Fatalf("waiting metadata=%+v", frame)
	}
	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("held operation did not finish after token release")
	}
	if got := len(rig.server.RequestsOf(searchPath("ITI", marker, 100))); got != 1 {
		t.Fatalf("later page requests after release=%d, want 1", got)
	}
}
