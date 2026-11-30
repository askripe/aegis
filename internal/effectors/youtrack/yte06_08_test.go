package youtrack

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/primitive"
	"github.com/askripe/aegis/internal/limiter"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testyt"
)

func openCreateGate(e *Effector, projects ...string) {
	e.manifestMu.Lock()
	e.gateKnown, e.gateOpen = true, true
	e.manifestMu.Unlock()
	e.projectMu.Lock()
	for _, project := range projects {
		e.projectGates[project] = projectGate{open: true, expires: e.now().Add(time.Hour)}
	}
	e.projectMu.Unlock()
}

func createArgsForTest(marker string) map[string]any {
	return map[string]any{"project": "ITI", "summary": "firing AegisRoute", "description": "http://am/x\n\nfiring  AegisRoute  since noon", "marker": marker}
}

func setCreateDefaults(t *testing.T, rig *testRig, marker string, post testyt.Answer) {
	t.Helper()
	rig.server.Set(searchPath("ITI", marker, 0), testAnswer("[]"))
	rig.server.Set(uri("/api/admin/projects/ITI", map[string][]string{"fields": {"id"}}), testAnswer(`{"id":"project-1"}`))
	rig.server.Set(uri("/api/issues", map[string][]string{"fields": {"id,idReadable"}}), post)
}

func TestYTE_6_CreateIssueArgumentsAndRequest(t *testing.T) {
	t.Run("Field carries the marker", func(t *testing.T) {
		rig := newTestRig(t)
		e := rig.effector(t)
		openCreateGate(e, "ITI")
		marker := validMarker()
		setCreateDefaults(t, rig, marker, testAnswer(`{"id":"2-77","idReadable":"ITI-77"}`))
		args := createArgsForTest(marker)
		args["fields"] = map[string]any{"Priority": "Major"}
		args["tags"] = []any{"aegis"}
		output := requireOK(t, executeOperation(t, e, rig.command(t, "create_issue", 1, args)))
		if output["issue"] != "ITI-77" || output["id"] != "2-77" || output["reused"] != false {
			t.Fatalf("create output = %#v", output)
		}
		postPath := uri("/api/issues", map[string][]string{"fields": {"id,idReadable"}})
		posts := rig.server.RequestsOf(postPath)
		if len(posts) != 1 {
			t.Fatalf("create posts = %d", len(posts))
		}
		var body struct {
			Project      map[string]any `json:"project"`
			Summary      string         `json:"summary"`
			Description  string         `json:"description"`
			CustomFields []struct {
				Name  string `json:"name"`
				Type  string `json:"$type"`
				Value any    `json:"value"`
			} `json:"customFields"`
			Tags []map[string]string `json:"tags"`
		}
		if err := json.Unmarshal(posts[0].Body, &body); err != nil {
			t.Fatal(err)
		}
		if body.Project["id"] != "project-1" || body.Description != args["description"] || strings.Contains(body.Description, marker) || body.Tags[0]["name"] != "aegis" {
			t.Fatalf("create body = %#v", body)
		}
		foundMarker := false
		for _, field := range body.CustomFields {
			if field.Name == AegisIDField {
				foundMarker = field.Type == "SimpleIssueCustomField" && field.Value == marker
			}
		}
		if !foundMarker {
			t.Fatalf("Aegis ID missing from %#v", body.CustomFields)
		}
		if !rig.effects.exists(intentKey(marker)) {
			t.Fatal("create intent was not retained")
		}
	})

	t.Run("Empty fields map is the optional argument", func(t *testing.T) {
		// YTE-8 makes fields optional: the shipped ticket settings carry
		// "fields": {}, which requests no custom field beyond the Aegis ID
		// marker and SHALL NOT finish invalid bad_field.
		rig := newTestRig(t)
		e := rig.effector(t)
		openCreateGate(e, "ITI")
		marker := validMarker()
		setCreateDefaults(t, rig, marker, testAnswer(`{"id":"2-78","idReadable":"ITI-78"}`))
		args := createArgsForTest(marker)
		args["fields"] = map[string]any{}
		output := requireOK(t, executeOperation(t, e, rig.command(t, "create_issue", 1, args)))
		if output["issue"] != "ITI-78" || output["reused"] != false {
			t.Fatalf("create output = %#v", output)
		}
		postPath := uri("/api/issues", map[string][]string{"fields": {"id,idReadable"}})
		posts := rig.server.RequestsOf(postPath)
		if len(posts) != 1 {
			t.Fatalf("create posts = %d", len(posts))
		}
		var body struct {
			CustomFields []struct {
				Name  string `json:"name"`
				Value any    `json:"value"`
			} `json:"customFields"`
		}
		if err := json.Unmarshal(posts[0].Body, &body); err != nil {
			t.Fatal(err)
		}
		if len(body.CustomFields) != 1 || body.CustomFields[0].Name != AegisIDField || body.CustomFields[0].Value != marker {
			t.Fatalf("empty fields posted %#v, want only the Aegis ID marker", body.CustomFields)
		}
	})

	t.Run("Project without the field", func(t *testing.T) {
		rig := newTestRig(t)
		rig.server.Set(fieldCheckPath("ITI"), testAnswer(`[{"field":{"name":"Other"}}]`))
		e := rig.effector(t)
		e.Preflight(context.Background())
		marker := validMarker()
		processor := rig.processor(t, e, "create_issue")
		delivery := rig.delivery(t, rig.command(t, "create_issue", 1, createArgsForTest(marker)), 1)
		if err := processor.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		results := rig.pub.results(t)
		if len(results) != 1 || results[0].Error == nil || results[0].Error.Class != effector.ClassPrecondition || results[0].Error.Code != primitive.CodeCreateGateClosed {
			t.Fatalf("results = %#v", results)
		}
		if len(rig.server.Requests()) != 1 || rig.effects.exists(intentKey(marker)) || rig.effects.exists("sent."+rig.command(t, "create_issue", 1, createArgsForTest(marker)).CmdID) || rig.locks.exists("ytc."+markerHash(marker)) {
			t.Fatalf("closed gate caused side effects: requests=%#v", rig.server.Requests())
		}
	})
	t.Run("Invalid arguments never reach upstream", func(t *testing.T) {
		rig := newTestRig(t)
		e := rig.effector(t)
		cases := []struct {
			name   string
			mutate func(map[string]any)
			code   string
		}{
			{"project", func(args map[string]any) { args["project"] = "iti" }, primitive.CodeBadProject},
			{"summary", func(args map[string]any) { args["summary"] = "two\nlines" }, primitive.CodeBadSummary},
			{"description marker", func(args map[string]any) { args["description"] = "Aegis-Fake-ID: forged" }, primitive.CodeMarkerInText},
			{"field", func(args map[string]any) { args["fields"] = map[string]any{"Assignee": "aegis-bot"} }, primitive.CodeBadField},
			{"tags", func(args map[string]any) { args["tags"] = []any{"aegis", "aegis", "aegis", "aegis", "aegis", "aegis"} }, primitive.CodeBadTag},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				args := createArgsForTest(validMarker())
				tc.mutate(args)
				result := executeOperation(t, e, rig.command(t, "create_issue", 1, args))
				requireFailure(t, result, effector.ClassInvalid, tc.code)
			})
		}
		if len(rig.server.Requests()) != 0 {
			t.Fatal("invalid create arguments reached YouTrack")
		}
	})
	t.Run("Processor rejects invalid arguments before gate probes", testInvalidCreateIsRejectedBeforeGateProbe)
}

func TestYTE_7_CreateIssueDuplicateProtection(t *testing.T) {
	t.Run("Two commands with one marker on two instances", func(t *testing.T) {
		rig := newTestRig(t)
		marker := validMarker()
		search := searchPath("ITI", marker, 0)
		rig.server.Set(search, testAnswer("[]"), testAnswer(jsonBody(t, []any{ownSearchIssue("ITI-77", marker, 100)})))
		rig.server.Set(uri("/api/admin/projects/ITI", map[string][]string{"fields": {"id"}}), testAnswer(`{"id":"project-1"}`))
		postPath := uri("/api/issues", map[string][]string{"fields": {"id,idReadable"}})
		rig.server.Set(postPath, testyt.Answer{Body: `{"id":"2-77","idReadable":"ITI-77"}`, Delay: 100 * time.Millisecond})
		e1 := rig.effector(t, func(cfg *Config) { cfg.Instance = "yt-a" })
		e2 := rig.effector(t, func(cfg *Config) { cfg.Instance = "yt-b" })
		openCreateGate(e1, "ITI")
		openCreateGate(e2, "ITI")
		p1, p2 := rig.processor(t, e1, "create_issue"), rig.processor(t, e2, "create_issue")
		c1 := rig.command(t, "create_issue", 1, createArgsForTest(marker))
		c2 := rig.command(t, "create_issue", 2, createArgsForTest(marker))
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := p1.Handle(context.Background(), rig.delivery(t, c1, 1)); err != nil {
				t.Errorf("first create: %v", err)
			}
		}()
		deadline := time.Now().Add(time.Second)
		for len(rig.server.RequestsOf(postPath)) == 0 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		if err := p2.Handle(context.Background(), rig.delivery(t, c2, 1)); err != nil {
			t.Fatal(err)
		}
		wg.Wait()
		if len(rig.server.RequestsOf(postPath)) != 1 {
			t.Fatalf("same marker sent %d creates", len(rig.server.RequestsOf(postPath)))
		}
		results := rig.pub.results(t)
		if len(results) != 2 {
			t.Fatalf("results = %d, want 2", len(results))
		}
		reused := 0
		for _, result := range results {
			if result.Status != effector.StatusOK || result.Error != nil {
				t.Fatalf("non-ok duplicate outcome: %#v", result)
			}
			if result.Output["reused"] == true {
				reused++
			}
		}
		if reused != 1 {
			t.Fatalf("reused results = %d, want 1", reused)
		}
	})

	t.Run("Orphaned intent record", func(t *testing.T) {
		rig := newTestRig(t)
		e := rig.effector(t)
		openCreateGate(e, "ITI")
		marker := validMarker()
		orphan := createIntent{V: 1, Marker: marker, CmdID: "old-command", Project: "ITI", CreatedAt: rig.now.Add(-40 * time.Second).UTC().Format("2006-01-02T15:04:05.000Z")}
		rig.effects.now = func() time.Time { return rig.now.Add(-40 * time.Second) }
		if _, err := rig.effects.Create(context.Background(), intentKey(marker), encodeIntent(orphan)); err != nil {
			t.Fatal(err)
		}
		rig.effects.now = func() time.Time { return *rig.now }
		setCreateDefaults(t, rig, marker, testAnswer(`{"id":"2-78","idReadable":"ITI-78"}`))
		cmd := rig.command(t, "create_issue", 2, createArgsForTest(marker))
		output := requireOK(t, executeOperation(t, e, cmd))
		if output["issue"] != "ITI-78" {
			t.Fatalf("output = %#v", output)
		}
		var stored createIntent
		if err := json.Unmarshal(rig.effects.value(t, intentKey(marker)), &stored); err != nil {
			t.Fatal(err)
		}
		if stored.CmdID != cmd.CmdID {
			t.Fatalf("intent owner = %s, want %s", stored.CmdID, cmd.CmdID)
		}
	})

	t.Run("Young orphan defers without a search", func(t *testing.T) {
		rig := newTestRig(t)
		e := rig.effector(t)
		openCreateGate(e, "ITI")
		marker := validMarker()
		orphan := createIntent{V: 1, Marker: marker, CmdID: "old-command", Project: "ITI", CreatedAt: rig.now.Add(-10 * time.Second).UTC().Format("2006-01-02T15:04:05.000Z")}
		if _, err := rig.effects.Create(context.Background(), intentKey(marker), encodeIntent(orphan)); err != nil {
			t.Fatal(err)
		}
		result := executeOperation(t, e, rig.command(t, "create_issue", 2, createArgsForTest(marker)))
		requireFailure(t, result, effector.ClassTransient, primitive.CodeLockBusy)
		if !result.Failure.Defer || len(rig.server.Requests()) != 0 {
			t.Fatal("young orphan was taken over or searched")
		}
	})

	t.Run("Issue already exists after a re-arm days later", func(t *testing.T) {
		rig := newTestRig(t)
		e := rig.effector(t)
		openCreateGate(e, "ITI")
		marker := validMarker()
		rig.server.Set(searchPath("ITI", marker, 0), testAnswer(jsonBody(t, []any{ownSearchIssue("ITI-79", marker, 100)})))
		output := requireOK(t, executeOperation(t, e, rig.command(t, "create_issue", 4, createArgsForTest(marker))))
		if output["issue"] != "ITI-79" || output["reused"] != true {
			t.Fatalf("reuse output = %#v", output)
		}
		postPath := uri("/api/issues", map[string][]string{"fields": {"id,idReadable"}})
		if len(rig.server.RequestsOf(postPath)) != 0 {
			t.Fatal("existing issue was created again")
		}
	})
	t.Run("Issue moved to another configured project is reused, not duplicated", func(t *testing.T) {
		rig := newTestRig(t)
		e := rig.effector(t, func(cfg *Config) { cfg.Projects = []string{"ITI", "OPS"} })
		openCreateGate(e, "ITI")
		marker := validMarker()
		// The issue created in ITI was moved to OPS; the YTE-7 marker search
		// covers ITI together with every configured project (YTE-5).
		union := markerSearchPath("project: {ITI, OPS} "+AegisIDField+": "+marker, 0)
		rig.server.Set(union, testAnswer(jsonBody(t, []any{ownSearchIssue("OPS-79", marker, 100)})))
		output := requireOK(t, executeOperation(t, e, rig.command(t, "create_issue", 4, createArgsForTest(marker))))
		if output["issue"] != "OPS-79" || output["reused"] != true {
			t.Fatalf("reuse output = %#v", output)
		}
		postPath := uri("/api/issues", map[string][]string{"fields": {"id,idReadable"}})
		if len(rig.server.RequestsOf(postPath)) != 0 {
			t.Fatal("moved issue was created again as a duplicate")
		}
		if len(rig.server.RequestsOf(union)) != 1 {
			t.Fatalf("union marker search not sent: %#v", rig.server.Requests())
		}
	})
	t.Run("Definite 429 removes the create intent", testCreateRateLimitRemovesIntent)
	t.Run("Second command reconciles on the owner send time", testSecondCreateCommandUsesOwnerSendTime)
	t.Run("Search reuse does not create a sent marker", testReusedCreateDoesNotCreateSentMarker)
}

// postedAegisID decodes the value of the Aegis ID custom field of one create
// request body, so tests can compare the markers of repeated creates.
func postedAegisID(t *testing.T, body []byte) string {
	t.Helper()
	var decoded struct {
		CustomFields []struct {
			Name  string `json:"name"`
			Value any    `json:"value"`
		} `json:"customFields"`
	}
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatalf("create body: %v", err)
	}
	for _, field := range decoded.CustomFields {
		if field.Name != AegisIDField {
			continue
		}
		value, ok := field.Value.(string)
		if !ok {
			t.Fatalf("Aegis ID value = %#v", field.Value)
		}
		return value
	}
	t.Fatalf("create body carries no %s field: %s", AegisIDField, body)
	return ""
}

func lostCreateProcessor(t *testing.T, repeatMax int) (*testRig, *Effector, *Processor, effector.Command, string) {
	t.Helper()
	rig := newTestRig(t)
	marker := validMarker()
	rig.server.Set(searchPath("ITI", marker, 0), testAnswer("[]"))
	rig.server.Set(uri("/api/admin/projects/ITI", map[string][]string{"fields": {"id"}}), testAnswer(`{"id":"project-1"}`))
	rig.server.Set(uri("/api/issues", map[string][]string{"fields": {"id,idReadable"}}), testyt.Answer{Body: `{"id":"2-77","idReadable":"ITI-77"}`, Delay: 80 * time.Millisecond})
	e := rig.effector(t, func(cfg *Config) {
		cfg.Client = boundOnly(20*time.Millisecond, uri("/api/issues", map[string][]string{"fields": {"id,idReadable"}}))
		cfg.RepeatMax, cfg.RepeatMaxSet = repeatMax, true
	})
	openCreateGate(e, "ITI")
	processor := rig.processor(t, e, "create_issue")
	cmd := rig.command(t, "create_issue", 1, createArgsForTest(marker))
	return rig, e, processor, cmd, marker
}

func lostCreateProcessorWithRate(t *testing.T, mutate ...func(*Config)) (*testRig, *Effector, *Processor, effector.Command, string) {
	t.Helper()
	rig := newTestRig(t)
	marker := validMarker()
	rig.server.Set(searchPath("ITI", marker, 0), testAnswer("[]"))
	rig.server.Set(uri("/api/admin/projects/ITI", map[string][]string{"fields": {"id"}}), testAnswer(`{"id":"project-1"}`))
	rig.server.Set(uri("/api/issues", map[string][]string{"fields": {"id,idReadable"}}), testyt.Answer{Body: `{"id":"2-77","idReadable":"ITI-77"}`, Delay: 80 * time.Millisecond})
	e := rig.effector(t, func(cfg *Config) {
		cfg.Client = boundOnly(20*time.Millisecond, uri("/api/issues", map[string][]string{"fields": {"id,idReadable"}}))
		cfg.RepeatMax, cfg.RepeatMaxSet = 3, true
		cfg.Rate = rig.rate
		cfg.RatePolicies = []limiter.Policy{
			{KeyTemplate: ReadRateKey, Rate: 0.001, Burst: 100, ReserveMax: 100},
			{KeyTemplate: WriteRateKey, Rate: 0.001, Burst: 100, ReserveMax: 100},
		}
		for _, change := range mutate {
			change(cfg)
		}
	})
	openCreateGate(e, "ITI")
	processor := rig.processor(t, e, "create_issue")
	cmd := rig.command(t, "create_issue", 1, createArgsForTest(marker))
	return rig, e, processor, cmd, marker
}

// repeatAdmissionErrorStore returns a malformed limiter record only for the
// repeat token's read. The test arms it after the first reconciliation miss:
// outer admission still observes Misses == 1, while the reliable-miss path has
// reset Misses to zero immediately before taking the second token. Keying the
// injection to that state avoids depending on clock-sample read counts.
type repeatAdmissionErrorStore struct {
	store.Store
	mu        sync.Mutex
	effects   store.Store
	intentKey string
	armed     bool
	failed    bool
}

func (s *repeatAdmissionErrorStore) arm(effects store.Store, intentKey string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.effects, s.intentKey, s.armed = effects, intentKey, true
}

func (s *repeatAdmissionErrorStore) Get(ctx context.Context, key string) (store.Entry, error) {
	if key == "rl."+WriteRateKey {
		s.mu.Lock()
		if s.armed && !s.failed {
			entry, err := s.effects.Get(ctx, s.intentKey)
			intent, valid := decodeIntent(entry)
			if err == nil && valid && intent.Misses == 0 {
				s.failed = true
				s.mu.Unlock()
				return store.Entry{Key: key, Value: []byte("{"), Revision: 1}, nil
			}
		}
		s.mu.Unlock()
	}
	return s.Store.Get(ctx, key)
}

func (s *repeatAdmissionErrorStore) injected() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.failed
}

func setWriteTokensMilli(t *testing.T, rig *testRig, tokens int64) {
	t.Helper()
	key := "rl." + WriteRateKey
	entry, err := rig.rate.Get(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	var record limiter.BucketRecord
	if err := json.Unmarshal(entry.Value, &record); err != nil {
		t.Fatal(err)
	}
	record.TokensMilli = tokens
	record.TSMS = rig.now.UnixMilli()
	record.BlockUntilMS = 0
	encoded, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rig.rate.Update(context.Background(), key, encoded, entry.Revision); err != nil {
		t.Fatal(err)
	}
}

func writeTokensMilli(t *testing.T, rig *testRig) int64 {
	t.Helper()
	var record limiter.BucketRecord
	if err := json.Unmarshal(rig.rate.value(t, "rl."+WriteRateKey), &record); err != nil {
		t.Fatal(err)
	}
	return record.TokensMilli
}

func TestYTE_8_RepeatAdmissionPrecedesSentUpdate(t *testing.T) {
	t.Run("Second token refusal", func(t *testing.T) {
		exerciseRepeatAdmissionFailure(t, "refusal")
	})
	t.Run("Second token store error", func(t *testing.T) {
		exerciseRepeatAdmissionFailure(t, "store_error")
	})
}

func exerciseRepeatAdmissionFailure(t *testing.T, kind string) {
	t.Helper()
	var failingStore *repeatAdmissionErrorStore
	rig, _, processor, cmd, marker := lostCreateProcessorWithRate(t, func(cfg *Config) {
		switch kind {
		case "refusal":
			// One token per second makes the forced second-token refusal short,
			// while the deterministic test clock avoids any real sleep.
			cfg.RatePolicies = []limiter.Policy{
				{KeyTemplate: ReadRateKey, Rate: 0.001, Burst: 100, ReserveMax: 100},
				{KeyTemplate: WriteRateKey, Rate: 1, Burst: 100, ReserveMax: 100},
			}
		case "store_error":
			failingStore = &repeatAdmissionErrorStore{Store: cfg.Rate}
			cfg.Rate = failingStore
		default:
			t.Fatalf("unknown repeat admission failure %q", kind)
		}
	})
	postPath := uri("/api/issues", map[string][]string{"fields": {"id,idReadable"}})
	if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 1)); err != nil {
		t.Fatal(err)
	}
	*rig.now = rig.now.Add(10 * time.Second)
	if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 2)); err != nil {
		t.Fatal(err)
	}
	if kind == "refusal" {
		// The outer admission can take its one search token, but no token remains
		// for the repeat acquisition after the second reliable miss.
		setWriteTokensMilli(t, rig, 1000)
	}
	sentKey := "sent." + cmd.CmdID
	beforeEntry, err := rig.effects.Get(context.Background(), sentKey)
	if err != nil {
		t.Fatal(err)
	}
	beforeMarker, err := effector.DecodeSent(beforeEntry.Value)
	if err != nil {
		t.Fatal(err)
	}
	beforeBytes := bytes.Clone(beforeEntry.Value)
	if beforeMarker.SendSeq != 1 {
		t.Fatalf("initial send_seq = %d, want 1", beforeMarker.SendSeq)
	}

	refused := rig.delivery(t, cmd, 3)
	if failingStore != nil {
		intentEntry, getErr := rig.effects.Get(context.Background(), intentKey(marker))
		intent, valid := decodeIntent(intentEntry)
		if getErr != nil || !valid || intent.Misses != 1 {
			t.Fatalf("repeat admission precondition: intent = %#v, valid = %v, err = %v; want first miss recorded", intent, valid, getErr)
		}
		failingStore.arm(rig.effects, intentKey(marker))
	}
	if err := processor.Handle(context.Background(), refused); err != nil {
		t.Fatal(err)
	}
	assertSentUnchanged := func(number uint64) {
		t.Helper()
		afterEntry, getErr := rig.effects.Get(context.Background(), sentKey)
		if getErr != nil {
			t.Fatal(getErr)
		}
		afterMarker, decodeErr := effector.DecodeSent(afterEntry.Value)
		if decodeErr != nil {
			t.Fatal(decodeErr)
		}
		if !bytes.Equal(afterEntry.Value, beforeBytes) || afterEntry.Revision != beforeEntry.Revision {
			t.Fatalf("delivery %d changed sent: revision %d -> %d, bytes %s -> %s", number, beforeEntry.Revision, afterEntry.Revision, beforeBytes, afterEntry.Value)
		}
		if afterMarker.SendSeq != beforeMarker.SendSeq || !afterMarker.SentAt.Equal(beforeMarker.SentAt) {
			t.Fatalf("delivery %d changed send_seq/sent_at: %#v -> %#v", number, beforeMarker, afterMarker)
		}
	}
	if failingStore != nil && !failingStore.injected() {
		t.Fatal("repeat admission did not inject the limiter store error after the reliable miss")
	}
	assertSentUnchanged(3)
	if ack, term, naks := refused.state(); ack != 0 || term != 0 || len(naks) != 1 || naks[0] <= 0 {
		t.Fatalf("refused settlement = ack %d term %d naks %#v", ack, term, naks)
	}
	if posts := rig.server.RequestsOf(postPath); len(posts) != 1 {
		t.Fatalf("refused repeat sent %d total POSTs, want only the initial one", len(posts))
	}
	if results := rig.pub.results(t); len(results) != 0 {
		t.Fatalf("refused repeat published %#v", results)
	}
	var accounting limiter.DeferRecord
	if err := json.Unmarshal(rig.effects.value(t, "defer."+cmd.CmdID), &accounting); err != nil {
		t.Fatal(err)
	}
	if accounting.Count != 1 {
		t.Fatalf("RLM-5 defer count = %d, want 1", accounting.Count)
	}

	// The reliable-miss search cycle restarts after the refusal. The next miss
	// takes another grace, and the following miss successfully admits and sends
	// the repeat, proving that the refusal did not consume the repeat budget.
	*rig.now = rig.now.Add(10 * time.Second)
	firstLaterMiss := rig.delivery(t, cmd, 4)
	if err := processor.Handle(context.Background(), firstLaterMiss); err != nil {
		t.Fatal(err)
	}
	assertSentUnchanged(4)
	if posts := rig.server.RequestsOf(postPath); len(posts) != 1 {
		t.Fatalf("first later miss sent %d total POSTs", len(posts))
	}
	*rig.now = rig.now.Add(10 * time.Second)
	repeated := rig.delivery(t, cmd, 5)
	if err := processor.Handle(context.Background(), repeated); err != nil {
		t.Fatal(err)
	}
	afterMarker, err := effector.DecodeSent(rig.effects.value(t, sentKey))
	if err != nil {
		t.Fatal(err)
	}
	if afterMarker.SendSeq != 2 || !afterMarker.SentAt.After(beforeMarker.SentAt) {
		t.Fatalf("later successful repeat sent = %#v, before = %#v", afterMarker, beforeMarker)
	}
	if posts := rig.server.RequestsOf(postPath); len(posts) != 2 {
		t.Fatalf("later successful repeat sent %d total POSTs, want 2", len(posts))
	}
	if results := rig.pub.results(t); len(results) != 0 {
		t.Fatalf("successful repeated write published before reconciliation: %#v", results)
	}
}

func TestYTE_8_LostCreateAnswerFieldSearchAndRepeat(t *testing.T) {
	t.Run("Lost answer issue stored", func(t *testing.T) {
		rig, _, processor, cmd, marker := lostCreateProcessor(t, 3)
		first := rig.delivery(t, cmd, 1)
		if err := processor.Handle(context.Background(), first); err != nil {
			t.Fatal(err)
		}
		_, _, naks := first.state()
		if len(naks) != 1 || naks[0] != 10*time.Second || len(rig.pub.results(t)) != 0 {
			t.Fatalf("first settlement = %#v", naks)
		}
		rig.server.Set(searchPath("ITI", marker, 0), testAnswer(jsonBody(t, []any{ownSearchIssue("ITI-77", marker, 100)})))
		*rig.now = rig.now.Add(10 * time.Second)
		if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 2)); err != nil {
			t.Fatal(err)
		}
		results := rig.pub.results(t)
		if len(results) != 1 || results[0].Status != effector.StatusOK || results[0].Output["issue"] != "ITI-77" || results[0].Output["reused"] != true {
			t.Fatalf("results = %#v", results)
		}
		postPath := uri("/api/issues", map[string][]string{"fields": {"id,idReadable"}})
		if len(rig.server.RequestsOf(postPath)) != 1 {
			t.Fatal("stored issue was created again")
		}
	})

	t.Run("Lost answer nothing visible twice", func(t *testing.T) {
		rig, _, processor, cmd, marker := lostCreateProcessor(t, 3)
		if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 1)); err != nil {
			t.Fatal(err)
		}
		*rig.now = rig.now.Add(10 * time.Second)
		second := rig.delivery(t, cmd, 2)
		if err := processor.Handle(context.Background(), second); err != nil {
			t.Fatal(err)
		}
		_, _, secondNaks := second.state()
		if len(secondNaks) != 1 || secondNaks[0] != 10*time.Second {
			t.Fatalf("first miss did not take a second grace: %#v", secondNaks)
		}
		*rig.now = rig.now.Add(10 * time.Second)
		third := rig.delivery(t, cmd, 3)
		if err := processor.Handle(context.Background(), third); err != nil {
			t.Fatal(err)
		}
		sent, err := effector.DecodeSent(rig.effects.value(t, "sent."+cmd.CmdID))
		if err != nil {
			t.Fatal(err)
		}
		if sent.SendSeq != 2 {
			t.Fatalf("send_seq = %d, want 2", sent.SendSeq)
		}
		if len(rig.pub.results(t)) != 0 {
			t.Fatal("repeat published an intermediate result")
		}
		postPath := uri("/api/issues", map[string][]string{"fields": {"id,idReadable"}})
		posts := rig.server.RequestsOf(postPath)
		if len(posts) != 2 {
			t.Fatalf("create sends = %d, want 2", len(posts))
		}
		postedIDs := []string{postedAegisID(t, posts[0].Body), postedAegisID(t, posts[1].Body)}
		if postedIDs[0] != marker || postedIDs[1] != marker {
			t.Fatalf("repeated create Aegis ID values = %#v, want %s on both posts", postedIDs, marker)
		}
	})

	t.Run("Reconcile-only delivery takes one write token", func(t *testing.T) {
		rig, _, processor, cmd, marker := lostCreateProcessorWithRate(t)
		if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 1)); err != nil {
			t.Fatal(err)
		}
		if got := writeTokensMilli(t, rig); got != 98000 {
			t.Fatalf("tokens after initial search and create = %d, want 98000", got)
		}
		rig.server.Set(searchPath("ITI", marker, 0), testAnswer(jsonBody(t, []any{ownSearchIssue("ITI-77", marker, 100)})))
		*rig.now = rig.now.Add(10 * time.Second)
		before := writeTokensMilli(t, rig)
		if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 2)); err != nil {
			t.Fatal(err)
		}
		after := writeTokensMilli(t, rig)
		// Ten seconds at 0.001 token/s replenishes 10 milli-tokens. The
		// reconcile-only delivery consumes exactly one token and never repeats.
		if got, want := after-before, int64(-990); got != want {
			t.Fatalf("reconcile-only token delta = %d, want %d (before=%d after=%d)", got, want, before, after)
		}
		results := rig.pub.results(t)
		if len(results) != 1 || results[0].Status != effector.StatusOK || results[0].Output["reused"] != true {
			t.Fatalf("reconcile-only results = %#v", results)
		}
	})

	t.Run("Actual repeat takes a second write token", func(t *testing.T) {
		rig, _, processor, cmd, _ := lostCreateProcessorWithRate(t)
		if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 1)); err != nil {
			t.Fatal(err)
		}
		*rig.now = rig.now.Add(10 * time.Second)
		if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 2)); err != nil {
			t.Fatal(err)
		}
		*rig.now = rig.now.Add(10 * time.Second)
		before := writeTokensMilli(t, rig)
		if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 3)); err != nil {
			t.Fatal(err)
		}
		after := writeTokensMilli(t, rig)
		// The second search takes one token and the actual repeated create takes
		// one more; 10 milli-tokens are replenished during the same interval.
		if got, want := after-before, int64(-1990); got != want {
			t.Fatalf("repeat-delivery token delta = %d, want %d (before=%d after=%d)", got, want, before, after)
		}
		sent, err := effector.DecodeSent(rig.effects.value(t, "sent."+cmd.CmdID))
		if err != nil || sent.SendSeq != 2 {
			t.Fatalf("sent = %#v, %v; want actual repeat send_seq 2", sent, err)
		}
		postPath := uri("/api/issues", map[string][]string{"fields": {"id,idReadable"}})
		if posts := rig.server.RequestsOf(postPath); len(posts) != 2 {
			t.Fatalf("create sends = %d, want 2", len(posts))
		}
	})

	t.Run("Truncated search is not a reliable miss", func(t *testing.T) {
		rig, _, processor, cmd, marker := lostCreateProcessor(t, 3)
		if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 1)); err != nil {
			t.Fatal(err)
		}
		full := make([]any, 100)
		for i := range full {
			full[i] = ownSearchIssue("ITI-77", marker, int64(i+1))
		}
		for skip := 0; skip < 500; skip += 100 {
			rig.server.Set(searchPath("ITI", marker, skip), testAnswer(jsonBody(t, full)))
		}
		*rig.now = rig.now.Add(10 * time.Second)
		delivery := rig.delivery(t, cmd, 2)
		if err := processor.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		_, _, naks := delivery.state()
		if len(naks) != 1 || len(rig.pub.results(t)) != 0 {
			t.Fatal("truncated search produced a final result")
		}
		sent, err := effector.DecodeSent(rig.effects.value(t, "sent."+cmd.CmdID))
		if err != nil {
			t.Fatal(err)
		}
		var intent createIntent
		if err := json.Unmarshal(rig.effects.value(t, intentKey(marker)), &intent); err != nil {
			t.Fatal(err)
		}
		if sent.SendSeq != 1 || intent.Misses != 0 {
			t.Fatalf("truncation advanced repeat state: sent=%d misses=%d", sent.SendSeq, intent.Misses)
		}
	})

	t.Run("Repeat budget used up", func(t *testing.T) {
		rig, _, processor, cmd, marker := lostCreateProcessor(t, 3)
		if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 1)); err != nil {
			t.Fatal(err)
		}
		deliveryNumber := uint64(1)
		for send := 1; send <= 4; send++ {
			for miss := 0; miss < 2; miss++ {
				*rig.now = rig.now.Add(10 * time.Second)
				deliveryNumber++
				if err := processor.Handle(context.Background(), rig.delivery(t, cmd, deliveryNumber)); err != nil {
					t.Fatal(err)
				}
			}
		}
		results := rig.pub.results(t)
		if len(results) != 1 || results[0].Error == nil || results[0].Error.Class != effector.ClassPermanent || results[0].Error.Code != effector.CodeWriteNotConfirmed {
			t.Fatalf("budget result = %#v", results)
		}
		if !rig.effects.exists(intentKey(marker)) {
			t.Fatal("intent was removed after write_not_confirmed")
		}
		postPath := uri("/api/issues", map[string][]string{"fields": {"id,idReadable"}})
		if len(rig.server.RequestsOf(postPath)) != 4 {
			t.Fatalf("create sends = %d, want 4", len(rig.server.RequestsOf(postPath)))
		}
	})

	t.Run("Crash redelivery loop preserves one intent", func(t *testing.T) {
		rig, _, processor, cmd, marker := lostCreateProcessor(t, 3)
		if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 1)); err != nil {
			t.Fatal(err)
		}
		for number := uint64(2); number <= 6; number++ {
			if err := processor.Handle(context.Background(), rig.delivery(t, cmd, number)); err != nil {
				t.Fatal(err)
			}
		}
		postPath := uri("/api/issues", map[string][]string{"fields": {"id,idReadable"}})
		if len(rig.server.RequestsOf(postPath)) != 1 || len(rig.server.RequestsOf(searchPath("ITI", marker, 0))) != 1 {
			t.Fatal("crash loop sent work before the grace")
		}
		for number := uint64(7); number <= 8; number++ {
			*rig.now = rig.now.Add(10 * time.Second)
			if err := processor.Handle(context.Background(), rig.delivery(t, cmd, number)); err != nil {
				t.Fatal(err)
			}
		}
		if len(rig.server.RequestsOf(postPath)) != 2 || len(rig.pub.results(t)) != 0 {
			t.Fatal("reliable miss did not produce exactly one repeat")
		}
		rig.server.Set(searchPath("ITI", marker, 0), testAnswer(jsonBody(t, []any{ownSearchIssue("ITI-77", marker, 100)})))
		*rig.now = rig.now.Add(10 * time.Second)
		if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 9)); err != nil {
			t.Fatal(err)
		}
		results := rig.pub.results(t)
		if len(results) != 1 || results[0].Status != effector.StatusOK {
			t.Fatalf("crash-loop results = %#v", results)
		}
		if !rig.effects.exists(intentKey(marker)) {
			t.Fatal("create intent disappeared")
		}
	})

	t.Run("Recheck crash bridge reloads and repeats under admission", func(t *testing.T) {
		rig, e, processor, cmd, marker := lostCreateProcessor(t, 3)
		postPath := uri("/api/issues", map[string][]string{"fields": {"id,idReadable"}})
		rig.server.Set(postPath, testyt.Answer{Body: `{"id":"2-77","idReadable":"ITI-77"}`, Delay: 80 * time.Millisecond}, testAnswer(`{"id":"2-77","idReadable":"ITI-77"}`))
		if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 1)); err != nil {
			t.Fatal(err)
		}
		original, err := effector.EncodeCommand(cmd)
		if err != nil {
			t.Fatal(err)
		}
		loader := effector.CommandLoaderFunc(func(_ context.Context, sequence uint64) ([]byte, error) {
			if sequence != 1 {
				t.Fatalf("command sequence = %d, want 1", sequence)
			}
			return original, nil
		})
		rechecker, err := NewRechecker(e, map[string]*Processor{"create_issue": processor}, loader)
		if err != nil {
			t.Fatal(err)
		}
		handle := func(number uint64) {
			t.Helper()
			frame, err := recheckFrame(cmd.CmdID, "crash-test", *rig.now)
			if err != nil {
				t.Fatal(err)
			}
			if err := rechecker.Handle(context.Background(), &testDelivery{data: frame, delivered: number}); err != nil {
				t.Fatal(err)
			}
		}
		*rig.now = rig.now.Add(10 * time.Second)
		handle(1)
		*rig.now = rig.now.Add(10 * time.Second)
		handle(2)
		if len(rig.pub.results(t)) != 0 || len(rig.server.RequestsOf(postPath)) != 2 {
			t.Fatal("recheck did not perform the reliable-miss repeat")
		}
		sent, err := effector.DecodeSent(rig.effects.value(t, "sent."+cmd.CmdID))
		if err != nil || sent.SendSeq != 2 || sent.CommandSeq != 1 {
			t.Fatalf("recheck sent = %#v, %v", sent, err)
		}
		rig.server.Set(searchPath("ITI", marker, 0), testAnswer(jsonBody(t, []any{ownSearchIssue("ITI-77", marker, 100)})))
		*rig.now = rig.now.Add(10 * time.Second)
		handle(3)
		results := rig.pub.results(t)
		if len(results) != 1 || results[0].Status != effector.StatusOK || results[0].Output["issue"] != "ITI-77" {
			t.Fatalf("recheck results = %#v", results)
		}
		if rig.locks.exists("ytc." + markerHash(marker)) {
			t.Fatal("recheck retained the create-marker lock")
		}
	})
}
