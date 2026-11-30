package youtrack

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/primitive"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testyt"
)

// TestD150RecheckLaterPageTakesOneToken proves F-931: the recheck path runs
// with the operation admission of the processor, so a later page of the
// pre-read of a rechecked comment takes one youtrack.write token right before
// it is sent, and a refused later page is not sent and the recheck defers.
func TestD150RecheckLaterPageTakesOneToken(t *testing.T) {
	for _, test := range []struct {
		name       string
		seedMilli  int64
		wantTokens int64
		wantPage2  int
	}{
		{name: "Later page takes one token", wantTokens: 98000, wantPage2: 1},
		{name: "Refused later page is not sent", seedMilli: 1000, wantPage2: 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			rig := newTestRig(t)
			e := rig.effector(t, withPageRate(rig))
			if test.seedMilli > 0 {
				seedRateRecord(t, rig, WriteRateKey, test.seedMilli, 0)
			}
			processor := rig.processor(t, e, "comment")
			marker := "v2:cmd:recheck-paged"
			cmd := rig.command(t, "comment", 1, commentArgs(marker))
			createSentRevisionForTest(t, rig, cmd, effector.Identity{Issue: "ITI-1", Marker: marker}, rig.now.Add(-11*time.Second), rig.now.Add(-11*time.Second))
			rig.server.Set(primitiveCommentsPath("ITI-1", 0), testAnswer(jsonBody(t, fullPlainCommentPage())))
			rig.server.Set(primitiveCommentsPath("ITI-1", 100), testAnswer("[]"))
			rechecker, err := NewRechecker(e, map[string]*Processor{"comment": processor}, nil)
			if err != nil {
				t.Fatal(err)
			}
			frame, err := recheckFrame(cmd.CmdID, "paged-recheck", *rig.now)
			if err != nil {
				t.Fatal(err)
			}
			delivery := &testDelivery{data: frame, delivered: 1}
			if err := rechecker.Handle(context.Background(), delivery); err != nil {
				t.Fatal(err)
			}
			if got := len(rig.server.RequestsOf(primitiveCommentsPath("ITI-1", 0))); got != 1 {
				t.Fatalf("first page requests = %d, want 1", got)
			}
			if got := len(rig.server.RequestsOf(primitiveCommentsPath("ITI-1", 100))); got != test.wantPage2 {
				t.Fatalf("later page requests = %d, want %d", got, test.wantPage2)
			}
			if test.seedMilli == 0 {
				if got := rateTokensMilli(t, rig, WriteRateKey); got != test.wantTokens {
					t.Fatalf("write tokens = %d, want %d (admission and one later page)", got, test.wantTokens)
				}
				return
			}
			if _, _, naks := delivery.state(); len(naks) != 1 || len(rig.pub.results(t)) != 0 {
				t.Fatalf("naks=%v results=%#v, want one NAK and no result", naks, rig.pub.results(t))
			}
		})
	}
}

// failingRate answers every bucket read after the admission's first write
// with a malformed record, as a limiter store that breaks between two pages
// (the limiter's AcquireHeld then returns an error).
type failingRate struct {
	*testStore
	writes atomic.Int32
}

func (s *failingRate) Create(ctx context.Context, key string, value []byte) (uint64, error) {
	s.writes.Add(1)
	return s.testStore.Create(ctx, key, value)
}

func (s *failingRate) Update(ctx context.Context, key string, value []byte, revision uint64) (uint64, error) {
	s.writes.Add(1)
	return s.testStore.Update(ctx, key, value, revision)
}

func (s *failingRate) Get(ctx context.Context, key string) (store.Entry, error) {
	if key == "rl."+ReadRateKey && s.writes.Load() > 0 {
		return store.Entry{Key: key, Value: []byte("{"), Revision: 1}, nil
	}
	return s.testStore.Get(ctx, key)
}

// TestD150PageAcquirerDelayAndStoreFailure proves F-932: a refused later page
// carries the delay of the limiter decision into the negative
// acknowledgement, and a limiter store failure on a later page ends the attempt
// transient store_unavailable without sending the page.
func TestD150PageAcquirerDelayAndStoreFailure(t *testing.T) {
	t.Run("Refusal NAK carries the limiter decision delay", func(t *testing.T) {
		rig := newTestRig(t)
		marker := validMarker()
		rig.server.Set(searchPath("ITI", marker, 0), testAnswer(jsonBody(t, fullSearchPage(marker))))
		e := rig.effector(t, withPageRate(rig))
		seedRateRecord(t, rig, ReadRateKey, 1000, 0)
		processor := rig.processor(t, e, "search_issues")
		cmd := rig.command(t, "search_issues", 1, map[string]any{"marker": marker, "project": "ITI", "limit": 500})
		probe := rig.delivery(t, cmd, 1)
		// The limiter's own decision for the later page in this bucket state
		// (admission token taken, then one more token): the processor must
		// settle the delivery with exactly this delay.
		seedState := rig.rate.value(t, "rl."+ReadRateKey)
		admissionAfterSeed, err := e.Limiter().Acquire(context.Background(), processor.limiterRequest(cmd, probe, 1))
		if err != nil || admissionAfterSeed.Grant == nil {
			t.Fatalf("admission token: %+v %v", admissionAfterSeed, err)
		}
		waiting := processor.waitingInput(context.Background(), cmd, 1, true)
		decision, err := e.Limiter().AcquireHeld(context.Background(), processor.limiterRequest(cmd, probe, 1), probe.InProgress, &waiting)
		if err != nil || decision.Grant != nil || decision.Decision.Delay <= 0 {
			t.Fatalf("later-page decision = %+v err=%v, want a refusal with a delay", decision, err)
		}
		want := decision.Decision.Delay
		if _, err := rig.rate.Put(context.Background(), "rl."+ReadRateKey, seedState); err != nil {
			t.Fatal(err)
		}
		delivery := rig.delivery(t, cmd, 1)
		if err := processor.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		_, _, naks := delivery.state()
		if len(naks) != 1 || naks[0] != want || len(rig.server.RequestsOf(searchPath("ITI", marker, 100))) != 0 {
			t.Fatalf("naks=%v, want [%s] from the limiter decision and no later page", naks, want)
		}
	})

	t.Run("Limiter store failure is store_unavailable", func(t *testing.T) {
		rig := newTestRig(t)
		marker := validMarker()
		rig.server.Set(searchPath("ITI", marker, 0), testAnswer(jsonBody(t, fullSearchPage(marker))))
		rate := &failingRate{testStore: rig.rate}
		e := rig.effector(t, func(cfg *Config) { cfg.Rate = rate; cfg.RatePolicies = pageRatePolicies() })
		processor := rig.processor(t, e, "search_issues")
		cmd := rig.command(t, "search_issues", 1, map[string]any{"marker": marker, "project": "ITI", "limit": 500})
		delivery := rig.delivery(t, cmd, 1)
		if err := processor.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		_, _, naks := delivery.state()
		if len(naks) != 1 || len(rig.pub.results(t)) != 0 || len(rig.server.RequestsOf(searchPath("ITI", marker, 100))) != 0 {
			t.Fatalf("naks=%v results=%#v later pages=%d, want one NAK, no result, no later page", naks, rig.pub.results(t), len(rig.server.RequestsOf(searchPath("ITI", marker, 100))))
		}
		waiting := processor.waitingInput(context.Background(), cmd, 2, true)
		ctx := context.WithValue(context.Background(), waitingInputContext{}, &waiting)
		ctx = processor.withOperationAdmission(ctx, cmd, rig.delivery(t, cmd, 2))
		failure := primitive.AcquirePage(ctx)
		if failure == nil || failure.Class != primitive.ClassTransient || failure.Code != effector.CodeStoreUnavailable {
			t.Fatalf("page acquirer failure = %#v, want transient store_unavailable", failure)
		}
	})
}

// TestD150NoLimiterPagesAndRetry proves F-933: without a limiter the page and
// retry acquirers grant at once, so a two-page search and a two-page comment
// count complete through Handle, and a rotated token is retried.
func TestD150NoLimiterPagesAndRetry(t *testing.T) {
	t.Run("Two-page search", func(t *testing.T) {
		rig := newTestRig(t)
		marker := validMarker()
		rig.server.Set(searchPath("ITI", marker, 0), testAnswer(jsonBody(t, fullSearchPage(marker))))
		rig.server.Set(searchPath("ITI", marker, 100), testAnswer("[]"))
		e := rig.effector(t)
		processor := rig.processor(t, e, "search_issues")
		cmd := rig.command(t, "search_issues", 1, map[string]any{"marker": marker, "project": "ITI", "limit": 500})
		if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 1)); err != nil {
			t.Fatal(err)
		}
		if len(rig.server.Requests()) != 2 || len(rig.pub.results(t)) != 1 {
			t.Fatalf("requests=%d results=%d, want 2 and 1", len(rig.server.Requests()), len(rig.pub.results(t)))
		}
	})
	t.Run("Two-page comment count", func(t *testing.T) {
		rig := newTestRig(t)
		rig.server.Set(commentsPath("ITI-1", 0), testAnswer(jsonBody(t, fullCommentPage("v2:agg:paged"))))
		rig.server.Set(commentsPath("ITI-1", 100), testAnswer("[]"))
		e := rig.effector(t)
		processor := rig.processor(t, e, "count_comments")
		cmd := rig.command(t, "count_comments", 1, map[string]any{"issue": "ITI-1"})
		if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 1)); err != nil {
			t.Fatal(err)
		}
		if len(rig.server.Requests()) != 2 || len(rig.pub.results(t)) != 1 {
			t.Fatalf("requests=%d results=%d, want 2 and 1", len(rig.server.Requests()), len(rig.pub.results(t)))
		}
	})
	t.Run("Rotated token retry", func(t *testing.T) {
		rig := newTestRig(t)
		tokens := &rotatingToken{current: "old-token", next: "new-token"}
		e := rig.effector(t, func(cfg *Config) { cfg.Tokens = tokens })
		rig.server.Set(issuePath("ITI-1"),
			testAnswerWithStatus(http.StatusUnauthorized, `{}`),
			testAnswer(jsonBody(t, issueWithFields("ITI-1", "Open", "Normal"))))
		processor := rig.processor(t, e, "get_issue")
		cmd := rig.command(t, "get_issue", 1, map[string]any{"issue": "ITI-1"})
		if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 1)); err != nil {
			t.Fatal(err)
		}
		results := rig.pub.results(t)
		if len(rig.server.RequestsOf(issuePath("ITI-1"))) != 2 || len(results) != 1 || results[0].Status != effector.StatusOK {
			t.Fatalf("requests=%d results=%#v, want 2 and ok", len(rig.server.RequestsOf(issuePath("ITI-1"))), results)
		}
	})
}

// intentStore wraps the effects store of a rig to break the intent re-reads.
type intentStore struct {
	*testStore
	afterUpdate func(store.Entry) (store.Entry, error)
	afterCreate func() error
	created     bool
	updated     bool
}

func (s *intentStore) Create(ctx context.Context, key string, value []byte) (uint64, error) {
	revision, err := s.testStore.Create(ctx, key, value)
	if err == nil && len(key) > 5 && key[:5] == "mark." {
		s.created = true
	}
	return revision, err
}

func (s *intentStore) Update(ctx context.Context, key string, value []byte, revision uint64) (uint64, error) {
	next, err := s.testStore.Update(ctx, key, value, revision)
	if err == nil && len(key) > 5 && key[:5] == "mark." {
		s.updated = true
	}
	return next, err
}

func (s *intentStore) Get(ctx context.Context, key string) (store.Entry, error) {
	entry, err := s.testStore.Get(ctx, key)
	if len(key) > 5 && key[:5] == "mark." {
		if s.updated && s.afterUpdate != nil {
			return s.afterUpdate(entry)
		}
		if s.created && s.afterCreate != nil {
			return store.Entry{}, s.afterCreate()
		}
	}
	return entry, err
}

// TestYTE7IntentReReadsStoredRevision proves F-934: intent creation and
// takeover return the entry the store holds (its revision and server
// timestamp), and a racing revision or a lost re-read fails
// transient store_unavailable.
func TestYTE7IntentReReadsStoredRevision(t *testing.T) {
	if intentKey(validMarker())[:5] != "mark." {
		t.Fatalf("intent key %q does not start with mark.", intentKey(validMarker()))
	}
	orphan := func(t *testing.T, rig *testRig, marker string) {
		t.Helper()
		intent := createIntent{V: 1, Marker: marker, CmdID: "old-command", Project: "ITI", CreatedAt: rig.now.Add(-time.Hour).UTC().Format("2006-01-02T15:04:05.000Z")}
		createIntentRevisionForTest(t, rig, intent, rig.now.Add(-31*time.Second))
	}
	t.Run("Takeover returns the stored revision", func(t *testing.T) {
		rig := newTestRig(t)
		marker := validMarker()
		orphan(t, rig, marker)
		e := rig.effector(t)
		storeTime := rig.now.Add(5 * time.Second)
		rig.effects.now = func() time.Time { return storeTime }
		cmd := rig.command(t, "create_issue", 2, createArgsForTest(marker))
		args, _ := parseCreateArgs(cmd.Args)
		intent, entry, failure := e.acquireIntent(context.Background(), cmd, args)
		if failure != nil || intent.CmdID != cmd.CmdID {
			t.Fatalf("intent=%#v failure=%#v, want the takeover", intent, failure)
		}
		stored, err := rig.effects.Get(context.Background(), intentKey(marker))
		if err != nil {
			t.Fatal(err)
		}
		if !entry.Created.Equal(storeTime) || entry.Revision != stored.Revision || !entry.Created.Equal(stored.Created) {
			t.Fatalf("returned entry rev=%d created=%v, stored rev=%d created=%v", entry.Revision, entry.Created, stored.Revision, stored.Created)
		}
	})
	t.Run("Racing revision after takeover update", func(t *testing.T) {
		rig := newTestRig(t)
		marker := validMarker()
		orphan(t, rig, marker)
		wrapped := &intentStore{testStore: rig.effects, afterUpdate: func(entry store.Entry) (store.Entry, error) {
			entry.Revision++
			return entry, nil
		}}
		e := rig.effector(t, func(cfg *Config) { cfg.Effects = wrapped })
		cmd := rig.command(t, "create_issue", 2, createArgsForTest(marker))
		args, _ := parseCreateArgs(cmd.Args)
		_, _, failure := e.acquireIntent(context.Background(), cmd, args)
		if failure == nil || failure.Class != effector.ClassTransient || failure.Code != effector.CodeStoreUnavailable {
			t.Fatalf("failure = %#v, want transient store_unavailable", failure)
		}
	})
	t.Run("Lost re-read after fresh create", func(t *testing.T) {
		rig := newTestRig(t)
		marker := validMarker()
		wrapped := &intentStore{testStore: rig.effects, afterCreate: func() error { return store.ErrNotFound }}
		e := rig.effector(t, func(cfg *Config) { cfg.Effects = wrapped })
		cmd := rig.command(t, "create_issue", 1, createArgsForTest(marker))
		args, _ := parseCreateArgs(cmd.Args)
		_, _, failure := e.acquireIntent(context.Background(), cmd, args)
		if failure == nil || failure.Class != effector.ClassTransient || failure.Code != effector.CodeStoreUnavailable {
			t.Fatalf("failure = %#v, want transient store_unavailable", failure)
		}
	})
	t.Run("Fresh intent returns the stored revision", func(t *testing.T) {
		rig := newTestRig(t)
		marker := validMarker()
		e := rig.effector(t)
		storeTime := rig.now.Add(7 * time.Second)
		rig.effects.now = func() time.Time { return storeTime }
		cmd := rig.command(t, "create_issue", 1, createArgsForTest(marker))
		args, _ := parseCreateArgs(cmd.Args)
		_, entry, failure := e.acquireIntent(context.Background(), cmd, args)
		if failure != nil || !entry.Created.Equal(storeTime) {
			t.Fatalf("entry created=%v failure=%#v, want the store time %v", entry.Created, failure, storeTime)
		}
	})
}

// TestYTE7FirstSend429CleansBothRecords proves the other half of F-830
// (F-935): a 429 to the first create removes the intent and the sent record,
// and a later command with the marker sends its own create.
func TestYTE7FirstSend429CleansBothRecords(t *testing.T) {
	rig, _, processor, cmd, marker := lostCreateProcessor(t, 3)
	postPath := uri("/api/issues", map[string][]string{"fields": {"id,idReadable"}})
	rig.server.Set(postPath,
		testyt.Answer{Status: http.StatusTooManyRequests, Body: `{}`, Header: http.Header{"Retry-After": []string{"5"}}},
		testyt.Answer{Body: `{"id":"2-80","idReadable":"ITI-80"}`})
	delivery := rig.delivery(t, cmd, 1)
	if err := processor.Handle(context.Background(), delivery); err != nil {
		t.Fatal(err)
	}
	if rig.effects.exists("sent."+cmd.CmdID) || rig.effects.exists(intentKey(marker)) {
		t.Fatalf("first-send 429 kept records: sent=%t intent=%t", rig.effects.exists("sent."+cmd.CmdID), rig.effects.exists(intentKey(marker)))
	}
	if _, _, naks := delivery.state(); len(naks) != 1 || len(rig.pub.results(t)) != 0 {
		t.Fatalf("naks=%v results=%#v, want one NAK and no result", naks, rig.pub.results(t))
	}
	next := rig.command(t, "create_issue", 2, createArgsForTest(marker))
	if err := processor.Handle(context.Background(), rig.delivery(t, next, 1)); err != nil {
		t.Fatal(err)
	}
	if got := len(rig.server.RequestsOf(postPath)); got != 2 {
		t.Fatalf("create posts = %d, want 2 (the later command creates on its own)", got)
	}
}

// TestYTE9MalformedWritableScalarIsBadAnswer proves F-938: a malformed value
// of a wanted writable field is transient bad_answer without a write, while a
// malformed value of a field the command does not change does not fail it.
func TestYTE9MalformedWritableScalarIsBadAnswer(t *testing.T) {
	malformed := func(field string) map[string]any {
		body := issueWithFields("ITI-1", "Open", "Normal")
		body["customFields"] = []any{
			map[string]any{"name": "State", "value": map[string]any{"name": "Open"}},
			map[string]any{"name": field, "value": []any{1, 2}},
		}
		return body
	}
	t.Run("Wanted field malformed", func(t *testing.T) {
		rig := newTestRig(t)
		rig.server.Set(issuePath("ITI-1"), testAnswer(jsonBody(t, malformed("Priority"))))
		e := rig.effector(t, func(cfg *Config) { cfg.ReadableFields = []string{} })
		cmd := rig.command(t, "update_fields", 1, map[string]any{"issue": "ITI-1", "fields": map[string]any{"Priority": "Normal"}})
		requireFailure(t, executeOperation(t, e, cmd), effector.ClassTransient, primitive.CodeBadAnswer)
		if writes := len(rig.server.RequestsOf(updatePath("ITI-1"))); writes != 0 {
			t.Fatalf("malformed scalar sent %d writes", writes)
		}
	})
	t.Run("Other field malformed", func(t *testing.T) {
		rig := newTestRig(t)
		body := malformed("Severity")
		fields := body["customFields"].([]any)
		body["customFields"] = append(fields, map[string]any{"name": "Priority", "value": map[string]any{"name": "Normal"}})
		rig.server.Set(issuePath("ITI-1"), testAnswer(jsonBody(t, body)))
		e := rig.effector(t, func(cfg *Config) { cfg.ReadableFields = []string{} })
		cmd := rig.command(t, "update_fields", 1, map[string]any{"issue": "ITI-1", "fields": map[string]any{"Priority": "Normal"}})
		output := requireOK(t, executeOperation(t, e, cmd))
		if changed := output["changed"].([]string); len(changed) != 0 {
			t.Fatalf("output=%#v, want a no-op", output)
		}
	})
}
