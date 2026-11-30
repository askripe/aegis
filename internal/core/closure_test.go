package core

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/askripe/aegis/internal/testyt"
	"github.com/nats-io/nats-server/v2/server"
)

const rb8Token = "test-youtrack-token-rb8-not-secret"

// bucketKeySet returns the keys of a KV bucket, read through the test's own
// server reads (the subjects of its backing stream).
func bucketKeySet(t *testing.T, s *testnats.Server, bucket string) map[string]bool {
	t.Helper()
	var out struct {
		State struct {
			Subjects map[string]uint64 `json:"subjects"`
		} `json:"state"`
	}
	prefix := "$KV." + bucket + "."
	if err := s.JS("STREAM.INFO.KV_"+bucket, map[string]any{"subjects_filter": prefix + ">"}, &out); err != nil {
		t.Fatalf("stream info KV_%s: %v", bucket, err)
	}
	keys := map[string]bool{}
	for k := range out.State.Subjects {
		keys[strings.TrimPrefix(k, prefix)] = true
	}
	return keys
}

// TestCoreClosure verifies closure readiness, reverse-event processing, link
// closure, graceful stop, and outcome records.
// See openspec/specs/process-lifecycle/spec.md, RV-7, RV-27, IF-21 and RV-25.
// See openspec/specs/reverse-channel/spec.md, RV-3, RV-10 and RV-28.
func TestCoreClosure(t *testing.T) {
	s := testnats.Start(t)
	yt := testyt.Start(t)
	yt.Set("/api/admin/projects/SRE?fields=id", testyt.Answer{Status: 200, Body: `{"id":"0-7-7"}`})
	yt.Set("/api/issues?fields=idReadable",
		testyt.Answer{Status: 200, Body: `{"idReadable":"T1"}`},
		testyt.Answer{Status: 200, Body: `{"idReadable":"T2"}`})
	cfg := testConfig(s, "127.0.0.1:0")
	cfg.YouTrackBaseURL = yt.URL()
	cfg.YouTrackToken = rb8Token
	var r *running
	t.Cleanup(func() {
		if r != nil && strings.Contains(r.log.String(), rb8Token) {
			t.Errorf("the log holds the YouTrack token:\n%s", r.log)
		}
	})
	r = startCore(t, cfg, Options{})
	eventually(t, 10*time.Second, "the listening line", func() bool { return r.log.has("listening") })

	// Three consumer started lines, closure before ticket, all before listening.
	want := map[string]string{"linking": "aegis.alert", "closure": "aegis.youtrack", "ticket": "aegis.link"}
	pos := map[string]int{}
	listening := -1
	for i, line := range logcheck.Lines(r.log.String()) {
		l, err := logcheck.Parse([]byte(line))
		if err != nil {
			continue
		}
		switch l.Msg {
		case "consumer started":
			if want[l.String("consumer")] != l.String("subject") {
				t.Fatalf("consumer started line %v", l.Fields)
			}
			if _, dup := pos[l.String("consumer")]; dup {
				t.Fatalf("two consumer started lines for %s", l.String("consumer"))
			}
			pos[l.String("consumer")] = i
		case "listening":
			listening = i
		}
	}
	if len(pos) != 3 {
		t.Fatalf("consumer started lines %v, want linking, closure and ticket", pos)
	}
	if pos["closure"] > pos["ticket"] {
		t.Fatalf("closure started after ticket:\n%s", r.log)
	}
	for c, p := range pos {
		if p > listening {
			t.Fatalf("consumer %s started after listening", c)
		}
	}

	// A firing alert of N1 gives ticket T1.
	webhook := `{"version":"4","externalURL":"http://am-rb8.invalid","alerts":[{"status":"firing","labels":{"alertname":"rb8-n1"},"startsAt":"2026-11-08T08:04:38Z"}]}`
	status, b := post(t, r.base, webhook)
	if status != 200 {
		t.Fatalf("webhook: %d %q", status, b)
	}
	episode := strconv.FormatUint(decodeAnswer(t, b).Events[0], 10)
	linkKey := "link." + ticketTestHash("rb8-n1")
	reader, err := natsx.Open(context.Background(), natsx.Config{URL: s.URL(), User: testnats.User, Password: testnats.Password,
		Stream: "AEGIS", KVBucket: "aegis", RecordsBucket: "aegis_records", Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatalf("reader Open: %v", err)
	}
	t.Cleanup(reader.Close)
	eventually(t, 20*time.Second, "the ticket T1 in the link", func() bool {
		e, err := reader.Data().Get(context.Background(), linkKey)
		return err == nil && strings.Contains(string(e.Value), `"ticket":"T1"`)
	})

	recordsBefore := bucketKeySet(t, s, "aegis_records")
	dataBefore := bucketKeySet(t, s, "aegis")
	a := rawRequest(t, strings.TrimPrefix(r.base, "http://"), "POST", "/v1/youtrack", `{"issue":"T1","resolved":true}`)
	if a.status != 200 {
		t.Fatalf("POST /v1/youtrack: %d, want 200", a.status)
	}
	eventually(t, 20*time.Second, "the link closed line", func() bool { return r.log.has("link closed") })
	linkValue(t, reader, linkKey, "closed", "T1", episode)
	if n := len(logcheck.Find(r.log.String(), "link closed")); n != 1 {
		t.Fatalf("%d link closed lines, want 1", n)
	}
	if after := bucketKeySet(t, s, "aegis_records"); !maps.Equal(after, recordsBefore) {
		t.Fatalf("aegis_records keys %v, want unchanged %v", after, recordsBefore)
	}
	if after := bucketKeySet(t, s, "aegis"); !maps.Equal(after, dataBefore) {
		t.Fatalf("aegis keys %v, want unchanged %v (the link Put adds no key)", after, dataBefore)
	}

	// The same alert again opens a new episode and a create answered T2.
	status, b = post(t, r.base, webhook)
	if status != 200 {
		t.Fatalf("second webhook: %d %q", status, b)
	}
	episode2 := strconv.FormatUint(decodeAnswer(t, b).Events[0], 10)
	eventually(t, 20*time.Second, "the ticket T2 in the new link", func() bool {
		e, err := reader.Data().Get(context.Background(), linkKey)
		return err == nil && strings.Contains(string(e.Value), `"ticket":"T2"`)
	})
	linkValue(t, reader, linkKey, "open", "T2", episode2)
	if episode2 == episode {
		t.Fatalf("the reopened link kept the episode %s", episode)
	}

	t.Run("closure_create_denied", func(t *testing.T) {
		deny := &server.Permissions{Publish: &server.SubjectPermission{Deny: []string{
			"$JS.API.CONSUMER.CREATE.AEGIS.closure",
			"$JS.API.CONSUMER.CREATE.AEGIS.closure.>",
			"$JS.API.CONSUMER.DURABLE.CREATE.AEGIS.closure",
		}}}
		ds := testnats.StartWith(t, server.Options{Users: testnats.Users(testnats.Password, deny)})
		dcfg := testConfig(ds, "127.0.0.1:0")
		dcfg.YouTrackBaseURL = yt.URL()
		dcfg.YouTrackToken = rb8Token
		lb := &logBuf{}
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
		defer cancel()
		err := Run(ctx, dcfg, Options{Logger: slog.New(slog.NewJSONHandler(lb, nil))})
		var se *StartError
		if !errors.As(err, &se) {
			t.Fatalf("Run returned %v (%T), want a *StartError", err, err)
		}
		if lb.has("listening") {
			t.Fatalf("a listening line after the denied closure consumer:\n%s", lb)
		}
		if !strings.Contains(err.Error(), "closure") {
			t.Fatalf("start error %q does not name the closure consumer", err.Error())
		}
		if strings.Contains(lb.String(), rb8Token) || strings.Contains(err.Error(), rb8Token) {
			t.Fatal("the token appears in a line or the error")
		}
		checkLog(t, lb)
	})
}
