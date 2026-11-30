package core

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/askripe/aegis/internal/testyt"
)

// Fixed inputs: the alertname, the record body's externalURL, the
// alert's startsAt, the readable issue id the fake YouTrack answers the create
// with and the internal project id of its resolve answer. The token fixture is
// synthetic and not a secret.
const (
	ticketTestName        = "bt-n1"
	ticketTestExternalURL = "http://alertmanager-bt12.invalid:9093"
	ticketTestStartsAt    = "2026-11-08T08:04:38.131039403Z"
	ticketTestIssue       = "SRE-201"
	ticketTestProjectID   = "0-9-9"
	ticketTestToken       = "test-youtrack-token-not-secret"
)

// ticketTestHash is H(N), the lowercase hexadecimal SHA-256 of the identity.
func ticketTestHash(name string) string {
	sum := sha256.Sum256([]byte(name))
	return hex.EncodeToString(sum[:])
}

// ticketTestSummary is the exact issue summary: the episode is zero-padded to eight
// digits.
// See openspec/specs/ticketing/spec.md, YT-7.
func ticketTestSummary(episode string) string {
	for len(episode) < 8 {
		episode = "0" + episode
	}
	return "test AEGIS-" + episode + " " + ticketTestName
}

// ticketTestDescription is the exact issue description.
func ticketTestDescription(status string) string {
	return ticketTestExternalURL + "\n\n" + status + "  " + ticketTestName + "  since " + ticketTestStartsAt
}

// ticketTestComment is the exact existing-ticket comment text.
func ticketTestComment(status string) string {
	return "Alertmanager: " + status + "  " + ticketTestName + "  since " + ticketTestStartsAt
}

// TestCoreTicket verifies the complete create-then-comment ticket flow, ticket
// indexing, startup readiness, and secret-safe outcome logs.
// See openspec/specs/ticketing/spec.md, YT-1, YT-4, YT-5, YT-7, YT-8, YT-9, YT-11 and YT-19.
// See openspec/specs/process-lifecycle/spec.md, IF-15 and IF-20.
func TestCoreTicket(t *testing.T) {
	s := testnats.Start(t)
	yt := testyt.Start(t)
	yt.Set("/api/admin/projects/SRE?fields=id", testyt.Answer{Status: 200, Body: fmt.Sprintf(`{"id":%q}`, ticketTestProjectID)})
	yt.Set("/api/issues?fields=idReadable", testyt.Answer{Status: 200, Body: fmt.Sprintf(`{"idReadable":%q}`, ticketTestIssue)})
	yt.Set("/api/issues/"+ticketTestIssue+"/comments", testyt.Answer{Status: 200, Body: `{}`})

	// core.Run receives the fake server's HTTP base URL and token and owns the
	// ticket consumer; the test injects no extra consumer.
	// See openspec/specs/ticketing/spec.md, YT-1 and YT-18.
	cfg := testConfig(s, "127.0.0.1:0")
	cfg.YouTrackBaseURL = yt.URL()
	cfg.YouTrackToken = ticketTestToken
	// The token check of the whole log, the stop-phase lines included: this
	// cleanup is registered BEFORE startCore registers its own stop+checkLog
	// cleanup, and t.Cleanup runs last-registered-first, so it runs AFTER the
	// core has been stopped and its stop-phase lines are in the log it reads
	// (the core package's checkLog checks the structured-log table and NATS
	// password; this cleanup additionally checks the YouTrack token).
	var r *running
	t.Cleanup(func() {
		if r != nil && strings.Contains(r.log.String(), ticketTestToken) {
			t.Errorf("the log holds the YouTrack token:\n%s", r.log)
		}
	})
	r = startCore(t, cfg, Options{})

	// The consumer started lines name linking on aegis.alert and ticket on
	// aegis.link before the listener accepts.
	// See openspec/specs/ticketing/spec.md, YT-1.
	// See openspec/specs/process-lifecycle/spec.md, IF-15.
	eventually(t, 10*time.Second, "the listening line", func() bool { return r.log.has("listening") })
	started := logcheck.Find(r.log.String(), "consumer started")
	wantConsumers := map[string]string{"linking": "aegis.alert", "ticket": "aegis.link", "closure": "aegis.youtrack"}
	if len(started) != 3 {
		t.Fatalf("%d consumer started lines, want 3:\n%s", len(started), r.log)
	}
	// The three lines name linking on aegis.alert, ticket on aegis.link, and
	// closure on aegis.youtrack exactly once each.
	startedConsumers := map[string]int{}
	for _, l := range started {
		c := l.String("consumer")
		if wantConsumers[c] != l.String("subject") {
			t.Fatalf("consumer started line %v, want one of %v", l.Fields, wantConsumers)
		}
		startedConsumers[c]++
	}
	if len(startedConsumers) != 3 || startedConsumers["linking"] != 1 || startedConsumers["ticket"] != 1 || startedConsumers["closure"] != 1 {
		t.Fatalf("consumer started lines hold %v, want one line each of linking, closure and ticket:\n%s", startedConsumers, r.log)
	}
	// All three lines stand before the listening line — the "before `listening`"
	// readiness contract.
	listeningLine := -1
	for i, m := range logcheck.Msgs(r.log.String()) {
		if m == "listening" {
			listeningLine = i
		}
	}
	if listeningLine < 0 {
		t.Fatalf("no listening line:\n%s", r.log)
	}
	for i, m := range logcheck.Msgs(r.log.String()) {
		if m == "consumer started" && i > listeningLine {
			t.Fatalf("a consumer started after listening:\n%s", r.log)
		}
	}

	// A webhook with one firing alert of the alertname, answered 200: the
	// handler of internal/ticket runs the creation branch end to end.
	webhook := fmt.Sprintf(`{"version":"4","externalURL":%q,"alerts":[{"status":"firing","labels":{"alertname":%q},"startsAt":%q}]}`,
		ticketTestExternalURL, ticketTestName, ticketTestStartsAt)
	status, b := post(t, r.base, webhook)
	if status != 200 {
		t.Fatalf("webhook: %d %q, want 200", status, b)
	}
	a := decodeAnswer(t, b)
	if len(a.Events) != 1 {
		t.Fatalf("answer %+v, want one event", a)
	}
	// The episode is the sequence of the 200 answer's event — the alert
	// event's sequence, not the aegis.link event's own.
	// See openspec/specs/linking/spec.md, LNK-7.
	// See openspec/specs/ticketing/spec.md, YT-7.
	episode := strconv.FormatUint(a.Events[0], 10)
	linkKey := "link." + ticketTestHash(ticketTestName)
	indexKey := "ticket." + ticketTestIssue

	// A second connection reads results through its own stores.
	reader, err := natsx.Open(context.Background(), natsx.Config{
		URL:           s.URL(),
		User:          testnats.User,
		Password:      testnats.Password,
		Stream:        "AEGIS",
		KVBucket:      "aegis",
		RecordsBucket: "aegis_records",
		Logger:        slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatalf("reader Open: %v", err)
	}
	t.Cleanup(reader.Close)

	// The bucket aegis holds the three-field link and an index pointing to it.
	// The two-field value
	// linking writes comes first; the ticket id follows the create, so the
	// wait is on the three-field value itself.
	eventually(t, 20*time.Second, "the link write", func() bool {
		e, err := reader.Data().Get(context.Background(), linkKey)
		return err == nil && strings.Contains(string(e.Value), `"ticket":"`+ticketTestIssue+`"`)
	})
	linkValue(t, reader, linkKey, "open", ticketTestIssue, episode)
	eventually(t, 20*time.Second, "the index key", func() bool {
		_, err := reader.Data().Get(context.Background(), indexKey)
		return err == nil
	})
	jsonEqualStr(t, indexKey+" value", value(t, reader, indexKey), fmt.Sprintf(`{"link":%q}`, linkKey))

	// The fake YouTrack recorded one resolve and one create: method POST, path
	// /api/issues?fields=idReadable, a Bearer Authorization header, and the
	// exact required summary and description.
	// See openspec/specs/ticketing/spec.md, YT-7, YT-8 and YT-18.
	if n := len(yt.RequestsOf("/api/admin/projects/SRE?fields=id")); n != 1 {
		t.Fatalf("%d resolve requests, want 1", n)
	}
	creates := yt.RequestsOf("/api/issues?fields=idReadable")
	if len(creates) != 1 {
		t.Fatalf("%d create requests, want 1", len(creates))
	}
	if creates[0].Method != "POST" {
		t.Fatalf("create method %s, want POST", creates[0].Method)
	}
	if auth := creates[0].Header.Get("Authorization"); auth != "Bearer "+ticketTestToken {
		t.Fatalf("create Authorization %q, want Bearer %q", auth, ticketTestToken)
	}
	jsonEqualStr(t, "create body", string(creates[0].Body), fmt.Sprintf(`{"project":{"id":%q},"summary":%q,"description":%q}`,
		ticketTestProjectID, ticketTestSummary(episode), ticketTestDescription("firing")))

	// The log holds one ticket-created outcome with the required keys.
	created := logcheck.Find(r.log.String(), "ticket created")
	if len(created) != 1 {
		t.Fatalf("%d ticket created lines, want 1:\n%s", len(created), r.log)
	}
	if created[0].String("consumer") != "ticket" || created[0].String("link") != linkKey ||
		created[0].String("episode") != episode || created[0].String("ticket") != ticketTestIssue {
		t.Fatalf("ticket created line %v", created[0].Fields)
	}

	// A second webhook of the same alert gives one comment call with the text
	// required by the comment branch, with no further create.
	// Ticketing polls first; an unresolved answer still permits the comment.
	// See openspec/specs/ticketing/spec.md, RV-16 and RV-18.
	yt.Set("/api/issues/"+ticketTestIssue+"?fields=resolved", testyt.Answer{Status: 200, Body: `{"resolved":null}`})
	status, b = post(t, r.base, webhook)
	if status != 200 {
		t.Fatalf("second webhook: %d %q, want 200", status, b)
	}
	eventually(t, 20*time.Second, "the comment request", func() bool {
		return len(yt.RequestsOf("/api/issues/"+ticketTestIssue+"/comments")) == 1
	})
	comments := yt.RequestsOf("/api/issues/" + ticketTestIssue + "/comments")
	if comments[0].Method != "POST" {
		t.Fatalf("comment method %s, want POST", comments[0].Method)
	}
	jsonEqualStr(t, "comment body", string(comments[0].Body), fmt.Sprintf(`{"text":%q}`, ticketTestComment("firing")))
	if n := len(yt.RequestsOf("/api/issues?fields=idReadable")); n != 1 {
		t.Fatalf("%d create requests after the comment, want still 1", n)
	}
	var added []logcheck.Line
	eventually(t, 20*time.Second, "the comment added line", func() bool {
		added = logcheck.Find(r.log.String(), "comment added")
		return len(added) > 0
	})
	if len(added) != 1 {
		t.Fatalf("%d comment added lines, want 1:\n%s", len(added), r.log)
	}
	if added[0].String("consumer") != "ticket" || added[0].String("link") != linkKey ||
		added[0].String("episode") != episode || added[0].String("ticket") != ticketTestIssue {
		t.Fatalf("comment added line %v", added[0].Fields)
	}

	// The token value appears in no log line; the whole
	// log — the stop-phase lines this test writes after this check included —
	// is checked once more by the cleanup registered before startCore, which
	// runs after the core has stopped.
	if strings.Contains(r.log.String(), ticketTestToken) {
		t.Fatalf("the log holds the token:\n%s", r.log)
	}
}

// value returns the stored value of key through the reader's data store.
func value(t *testing.T, reader *natsx.Conn, key string) string {
	t.Helper()
	e, err := reader.Data().Get(context.Background(), key)
	if err != nil {
		t.Fatalf("read %s: %v", key, err)
	}
	return string(e.Value)
}

// linkValue fails unless the link key holds exactly the wanted three-field
// ticket-bearing open-link value.
func linkValue(t *testing.T, reader *natsx.Conn, key, state, ticket, episode string) {
	t.Helper()
	jsonEqualStr(t, key+" value", value(t, reader, key),
		fmt.Sprintf(`{"state":%q,"ticket":%q,"episode":%q}`, state, ticket, episode))
}

// jsonEqualStr fails the test unless got and want are the same JSON value.
func jsonEqualStr(t *testing.T, what, got, want string) {
	t.Helper()
	var g, w any
	if err := json.Unmarshal([]byte(got), &g); err != nil {
		t.Fatalf("%s is not JSON %q: %v", what, got, err)
	}
	if err := json.Unmarshal([]byte(want), &w); err != nil {
		t.Fatalf("%s want-value is not JSON %q: %v", what, want, err)
	}
	if !equalJSON(g, w) {
		t.Fatalf("%s = %s, want the JSON value %s", what, got, want)
	}
}

// equalJSON compares two decoded JSON values.
func equalJSON(a, b any) bool {
	ab, err1 := json.Marshal(a)
	bb, err2 := json.Marshal(b)
	return err1 == nil && err2 == nil && string(ab) == string(bb)
}
