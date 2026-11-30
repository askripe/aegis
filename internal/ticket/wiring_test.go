package ticket

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/askripe/aegis/internal/testyt"
)

// shortAck keeps redelivery checks fast through bus.ConsumerSpec.
const shortAck = time.Second

// linkSubject is the ticket consumer's input subject.
const linkSubject = "aegis.link"

// openTicket starts an embedded server, a fake YouTrack server on 127.0.0.1
// and one Conn on the embedded server; at the
// end of the test the connection is closed and every log line is checked
// against the structured-log table.
func openTicket(t *testing.T) (*natsx.Conn, *testnats.Server, *testyt.Server, *logBuf) {
	t.Helper()
	s := testnats.Start(t)
	yt := testyt.Start(t)
	yt.Set(resolvePath(), answerJSON(200, fmt.Sprintf(`{"id":%q}`, PID)))
	lb := &logBuf{}
	c, err := natsx.Open(context.Background(), natsx.Config{
		URL:           s.URL(),
		User:          testnats.User,
		Password:      testnats.Password,
		Stream:        "AEGIS",
		KVBucket:      "aegis",
		RecordsBucket: "aegis_records",
		Logger:        lb.logger(),
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		c.Close()
		for _, err := range logcheck.CheckAll(lb.String()) {
			t.Errorf("log line not in the IF-20 table: %v", err)
		}
		if strings.Contains(lb.String(), testnats.Password) || strings.Contains(lb.String(), ytToken) {
			t.Errorf("the log holds a password or the token")
		}
	})
	return c, s, yt, lb
}

// answerJSON is one answer of the fake YouTrack server.
func answerJSON(status int, body string) testyt.Answer {
	return testyt.Answer{Status: status, Body: body}
}

// resolvePath is the path of the project resolution request.
func resolvePath() string {
	_, path := resolveRequest(project)
	return path
}

// createPath is the path of the create request for a readable issue id such as A-5.
func createPath() string {
	_, path := createRequest()
	return path
}

// pollPath is the issue poll request path.
func pollPath(issue string) string {
	_, path := pollRequest(issue)
	return path
}

// commentPath is the comment request path for a readable issue id such as A-5.
func commentPath(issue string) string {
	_, path := commentRequest(issue)
	return path
}

// consumeTicket starts the ticket consumer on c with the real client pointed
// at ytURL; ackWait and maxDeliver override production settings where needed,
// and zero selects 30 seconds and 20 deliveries.
func consumeTicket(t *testing.T, c *natsx.Conn, lb *logBuf, ytURL string, ackWait time.Duration, maxDeliver int) context.CancelFunc {
	t.Helper()
	return consumeTicketOn(t, c, c.Data(), lb, ytURL, ackWait, maxDeliver)
}

// consumeTicketOn is consumeTicket with a wrapped data store for failing
// writes).
func consumeTicketOn(t *testing.T, c *natsx.Conn, data store.Store, lb *logBuf, ytURL string, ackWait time.Duration, maxDeliver int) context.CancelFunc {
	t.Helper()
	return consumeTicketWith(t, c, data, c.Bus(), lb, ytURL, ackWait, maxDeliver)
}

// consumeTicketWith is consumeTicketOn with the bus the handler publishes the
// synthetic closure event on; the consumer
// itself always runs on the connection's bus.
func consumeTicketWith(t *testing.T, c *natsx.Conn, data store.Store, b bus.Bus, lb *logBuf, ytURL string, ackWait time.Duration, maxDeliver int) context.CancelFunc {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	h := newHandler(t, c.Records(), data, b, NewClient(ytURL, ytToken), lb.logger())
	spec := bus.ConsumerSpec{Name: ConsumerName, Subject: linkSubject, AckWait: ackWait, MaxDeliver: maxDeliver}
	if err := c.Bus().Consume(ctx, spec, h); err != nil {
		cancel()
		t.Fatalf("Consume: %v", err)
	}
	return cancel
}

// putRecord writes one record under record.<id> in aegis_records and
// returns its key.
func putRecord(t *testing.T, c *natsx.Conn, id, alerts string) string {
	t.Helper()
	key := "record." + id
	if _, err := c.Records().Create(context.Background(), key, []byte(recordValue(id, alerts))); err != nil {
		t.Fatalf("create %s: %v", key, err)
	}
	return key
}

// publishLink publishes one aegis.link event and returns its sequence.
func publishLink(t *testing.T, c *natsx.Conn, id, link, record string, alert int) uint64 {
	t.Helper()
	seq, err := c.Bus().Publish(context.Background(), linkSubject, id, []byte(eventPayload(link, record, alert)))
	if err != nil {
		t.Fatalf("publish %s: %v", id, err)
	}
	return seq
}

// subjects returns the subjects of the stream's messages that match filter,
// each with its message count: the keys of a bucket are the subjects of its
// backing stream, read through the raw JetStream API.
func subjects(t *testing.T, s *testnats.Server, stream, filter string) map[string]uint64 {
	t.Helper()
	var out struct {
		State struct {
			Subjects map[string]uint64 `json:"subjects"`
		} `json:"state"`
	}
	if err := s.JS("STREAM.INFO."+stream, map[string]any{"subjects_filter": filter}, &out); err != nil {
		t.Fatalf("stream info %s (%s): %v", stream, filter, err)
	}
	return out.State.Subjects
}

// bucketKeys returns the keys of a KV bucket that match filter, each with its
// message count.
func bucketKeys(t *testing.T, s *testnats.Server, bucket, filter string) map[string]uint64 {
	t.Helper()
	prefix := "$KV." + bucket + "."
	out := map[string]uint64{}
	for k, n := range subjects(t, s, "KV_"+bucket, prefix+filter) {
		out[strings.TrimPrefix(k, prefix)] = n
	}
	return out
}

// consumerState is the part of a consumer's info the checks read.
type consumerState struct {
	Config struct {
		Durable       string        `json:"durable_name"`
		FilterSubject string        `json:"filter_subject"`
		AckPolicy     string        `json:"ack_policy"`
		MaxAckPending int           `json:"max_ack_pending"`
		AckWait       time.Duration `json:"ack_wait"`
		MaxDeliver    int           `json:"max_deliver"`
		DeliverPolicy string        `json:"deliver_policy"`
	} `json:"config"`
	NumAckPending  int `json:"num_ack_pending"`
	NumPending     int `json:"num_pending"`
	NumRedelivered int `json:"num_redelivered"`
	Delivered      struct {
		Stream uint64 `json:"stream_seq"`
	} `json:"delivered"`
}

// consumer reads the consumer's info from the server (raw JetStream API).
func consumer(t *testing.T, s *testnats.Server, name string) consumerState {
	t.Helper()
	var out consumerState
	if err := s.JS("CONSUMER.INFO.AEGIS."+name, nil, &out); err != nil {
		t.Fatalf("consumer info %s: %v", name, err)
	}
	return out
}

// eventually polls cond until it holds or fails the test at the deadline.
func eventually(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("not reached within %s: %s", d, what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// wantLinkValue fails unless the value of key in the data store is exactly the
// wanted link value.
func wantLinkValue(t *testing.T, c *natsx.Conn, key, state, ticket, episode string) {
	t.Helper()
	e, err := c.Data().Get(context.Background(), key)
	if err != nil {
		t.Fatalf("read %s: %v", key, err)
	}
	want := fmt.Sprintf(`{"state":%q,"ticket":%q,"episode":%q}`, state, ticket, episode)
	jsonEqual(t, key+" value", e.Value, []byte(want))
}

// linkHasTicket reports whether the link value of key names ticket. The
// handler logs "ticket created" before it writes the index key and the link,
// so a check that waits on that line waits on this too before it
// reads the link once.
func linkHasTicket(c *natsx.Conn, key, ticket string) bool {
	e, err := c.Data().Get(context.Background(), key)
	if err != nil {
		return false
	}
	var v struct {
		Ticket string `json:"ticket"`
	}
	return json.Unmarshal(e.Value, &v) == nil && v.Ticket == ticket
}

// createdLines returns the ticket created lines of the log.
func createdLines(lb *logBuf) []logcheck.Line {
	return logcheck.Find(lb.String(), "ticket created")
}

// TestTicketWiringRedelivery verifies commit ordering, retry safety, and outcomes.
// See openspec/specs/ticketing/spec.md, YT-4, YT-5, YT-11, YT-12, YT-13 and YT-19.
func TestTicketRedelivery(t *testing.T) {
	t.Run("index_create_lost", func(t *testing.T) {
		c, s, yt, lb := openTicket(t)
		// The first create answers T1 and the redelivery answers T2.
		yt.Set(createPath(), answerJSON(200, fmt.Sprintf(`{"idReadable":%q}`, T1)), answerJSON(200, fmt.Sprintf(`{"idReadable":%q}`, T2)))
		yt.Set(commentPath(T2), answerJSON(200, `{}`))
		key := putRecord(t, c, recA, alertPlain("firing", N1))
		// The data store is wrapped so the index Create of T1 is stored and
		// then reported as failed.
		seedTwoField(t, c)
		d := &failFirst{Store: c.Data(), op: "create", key: indexPrefix + T1}
		consumeTicketOn(t, c, d, lb, yt.URL(), shortAck, 0)
		seq := publishLink(t, c, "bt9a:1", linkKey(N1), key, 0)
		eventually(t, 30*time.Second, "the redelivery settles", func() bool {
			return len(createdLines(lb)) == 2
		})
		// Two ticket created lines with one link and episode and two ticket
		// values: the duplicate is logged without changing the committed link.
		// See openspec/specs/ticketing/spec.md, YT-13 and YT-19.
		lines := createdLines(lb)
		if lines[0].String("ticket") != T1 || lines[1].String("ticket") != T2 {
			t.Fatalf("ticket values %q and %q, want %q and %q", lines[0].String("ticket"), lines[1].String("ticket"), T1, T2)
		}
		for _, l := range lines {
			if l.String("link") != linkKey(N1) || l.String("episode") != "7" {
				t.Fatalf("ticket created line %v", l.Fields)
			}
		}
		// The stale key ticket.T1 stays in place because ticket indexes are not deleted;
		// the index remains first-writer-wins and the link ends with ticket T2.
		want := map[string]uint64{indexPrefix + T1: 1, indexPrefix + T2: 1}
		eventually(t, 10*time.Second, "the two index keys", func() bool {
			return sameKeys(bucketKeys(t, s, "aegis", "ticket.>"), want)
		})
		// The link is written after the index key: wait for it before the
		// one read of its value.
		eventually(t, 10*time.Second, "the link names "+T2, func() bool {
			return linkHasTicket(c, linkKey(N1), T2)
		})
		wantLinkValue(t, c, linkKey(N1), "open", T2, "7")
		if failures := logcheck.Find(lb.String(), "handler failed, message will be redelivered"); len(failures) != 1 || failures[0].String("seq") != strconv.FormatUint(seq, 10) {
			t.Fatalf("handler failed lines %v, want 1 for seq %d", failures, seq)
		}
	})
	t.Run("link_put_lost", func(t *testing.T) {
		c, _, yt, lb := openTicket(t)
		yt.Set(createPath(), answerJSON(200, fmt.Sprintf(`{"idReadable":%q}`, T1)))
		yt.Set(commentPath(T1), answerJSON(200, `{}`))
		yt.Set(pollPath(T1), answerJSON(200, `{"resolved":null}`)) // unresolved: the comment follows
		key := putRecord(t, c, recA, alertPlain("firing", N1))
		// The data store is wrapped so the link Put is stored and then
		// reported as failed.
		seedTwoField(t, c)
		d := &failFirst{Store: c.Data(), op: "put", key: linkKey(N1)}
		consumeTicketOn(t, c, d, lb, yt.URL(), shortAck, 0)
		publishLink(t, c, "bt9b:1", linkKey(N1), key, 0)
		eventually(t, 30*time.Second, "the comment is added", func() bool {
			return len(logcheck.Find(lb.String(), "comment added")) == 1
		})
		// The next delivery finds T1 in the link and comments once, no second
		// create.
		if len(createdLines(lb)) != 1 {
			t.Fatalf("%d ticket created lines, want 1:\n%s", len(createdLines(lb)), lb)
		}
		if n := len(yt.RequestsOf(createPath())); n != 1 {
			t.Fatalf("%d create requests, want 1", n)
		}
		if n := len(yt.RequestsOf(commentPath(T1))); n != 1 {
			t.Fatalf("%d comment requests, want 1", n)
		}
		eventually(t, 10*time.Second, "the link names T1", func() bool {
			return linkHasTicket(c, linkKey(N1), T1)
		})
		wantLinkValue(t, c, linkKey(N1), "open", T1, "7")
		if failures := logcheck.Find(lb.String(), "handler failed, message will be redelivered"); len(failures) != 1 {
			t.Fatalf("%d handler failed lines, want 1:\n%s", len(failures), lb)
		}
	})
	t.Run("comment_lost", func(t *testing.T) {
		c, _, yt, lb := openTicket(t)
		// The link is planted with the ticket id already in it, so every
		// delivery runs the comment branch; the comment is stored (recorded)
		// and then reported failed: the first answer is an error answer, the
		// redelivery's a success.
		yt.Set(commentPath(T1), answerJSON(500, `{}`), answerJSON(200, `{}`))
		yt.Set(pollPath(T1), answerJSON(200, `{"resolved":null}`)) // unresolved: the comment follows
		key := putRecord(t, c, recA, alertPlain("firing", N1))
		if _, err := c.Data().Create(context.Background(), linkKey(N1), []byte(linkTicketed)); err != nil {
			t.Fatalf("seed %s: %v", linkKey(N1), err)
		}
		consumeTicket(t, c, lb, yt.URL(), shortAck, 0)
		publishLink(t, c, "bt9c:1", linkKey(N1), key, 0)
		eventually(t, 30*time.Second, "the comment is added", func() bool {
			return len(logcheck.Find(lb.String(), "comment added")) == 1
		})
		// The next delivery comments again — the same comment twice, accepted
		// after the committed state is rediscovered.
		reqs := yt.RequestsOf(commentPath(T1))
		if len(reqs) != 2 {
			t.Fatalf("%d comment requests, want 2", len(reqs))
		}
		if string(reqs[0].Body) != string(reqs[1].Body) {
			t.Fatalf("the two comments differ: %s and %s", reqs[0].Body, reqs[1].Body)
		}
		if want := comment("firing", N1); string(reqs[0].Body) != fmt.Sprintf(`{"text":%q}`, want) {
			t.Fatalf("comment body %s, want the YT-9 text %q", reqs[0].Body, want)
		}
	})
	t.Run("create_answer_lost", func(t *testing.T) {
		c, s, yt, lb := openTicket(t)
		// The first create request is answered only after the 10-second request
		// deadline, so the handler never learns T1; the redelivery answers T2.
		yt.Set(createPath(),
			testyt.Answer{Status: 200, Body: fmt.Sprintf(`{"idReadable":%q}`, T1), Delay: 12 * time.Second},
			answerJSON(200, fmt.Sprintf(`{"idReadable":%q}`, T2)))
		key := putRecord(t, c, recA, alertPlain("firing", N1))
		seedTwoField(t, c)
		consumeTicket(t, c, lb, yt.URL(), shortAck, 0)
		publishLink(t, c, "bt9d:1", linkKey(N1), key, 0)
		eventually(t, 40*time.Second, "the redelivery settles", func() bool {
			return len(createdLines(lb)) == 1
		})
		// One ticket-created line names only T2, while the fake YouTrack records
		// two create requests; the orphan issue has no outcome line.
		lines := createdLines(lb)
		if lines[0].String("ticket") != T2 {
			t.Fatalf("ticket created line %v, want ticket %s", lines[0].Fields, T2)
		}
		if n := len(yt.RequestsOf(createPath())); n != 2 {
			t.Fatalf("%d create requests, want 2", n)
		}
		eventually(t, 10*time.Second, "the link names T2 and the index key", func() bool {
			return linkHasTicket(c, linkKey(N1), T2) && len(bucketKeys(t, s, "aegis", "ticket.>")) > 0
		})
		wantLinkValue(t, c, linkKey(N1), "open", T2, "7")
		if want := map[string]uint64{indexPrefix + T2: 1}; !sameKeys(bucketKeys(t, s, "aegis", "ticket.>"), want) {
			t.Fatalf("index keys %v, want only %s", bucketKeys(t, s, "aegis", "ticket.>"), indexPrefix+T2)
		}
	})
}

// seedTwoField seeds the two-field link of N1 — used by the checks that need
// the link present before the event (the embedded form of the fake seed).
func seedTwoField(t *testing.T, c *natsx.Conn) {
	t.Helper()
	if _, err := c.Data().Create(context.Background(), linkKey(N1), []byte(linkTwoField)); err != nil && !errors.Is(err, store.ErrExists) {
		t.Fatalf("seed %s: %v", linkKey(N1), err)
	}
}

// failFirst wraps a store so the first call of op on key is stored and then
// reported as failed.
type failFirst struct {
	store.Store
	op   string
	key  string
	once sync.Once
}

func (s *failFirst) Create(ctx context.Context, key string, value []byte) (uint64, error) {
	rev, err := s.Store.Create(ctx, key, value)
	if err == nil && s.op == "create" && key == s.key {
		var failed bool
		s.once.Do(func() { failed = true })
		if failed {
			return rev, errors.New("test: create stored but lost")
		}
	}
	return rev, err
}

func (s *failFirst) Put(ctx context.Context, key string, value []byte) (uint64, error) {
	rev, err := s.Store.Put(ctx, key, value)
	if err == nil && s.op == "put" && key == s.key {
		var failed bool
		s.once.Do(func() { failed = true })
		if failed {
			return rev, errors.New("test: put stored but lost")
		}
	}
	return rev, err
}

// TestTicketWiringAbandon verifies retry exhaustion and subsequent recovery.
// See openspec/specs/ticketing/spec.md, YT-11, YT-12 and YT-13.
// See openspec/specs/event-bus/spec.md, IF-12.
func TestTicketAbandon(t *testing.T) {
	c, s, yt, lb := openTicket(t)
	yt.Set(createPath(), answerJSON(200, fmt.Sprintf(`{"idReadable":%q}`, T1)))
	seedTwoField(t, c)
	consumeTicket(t, c, lb, yt.URL(), shortAck, 3)

	// An event naming a record that does not exist fails on every delivery.
	absent := "record.01JTZ" + strings.Repeat("Z", 20) + "0"
	seq := publishLink(t, c, "bt10:bad", linkKey(N1), absent, 0)
	eventually(t, 30*time.Second, "the message is abandoned", func() bool {
		for _, l := range logcheck.Find(lb.String(), "message abandoned") {
			if l.String("seq") == strconv.FormatUint(seq, 10) && l.String("delivery") == "3" {
				return true
			}
		}
		return false
	})
	failed := logcheck.Find(lb.String(), "handler failed, message will be redelivered")
	if len(failed) != 2 || failed[0].String("delivery") != "1" || failed[1].String("delivery") != "2" {
		t.Fatalf("%d handler failed lines, want 2 (deliveries 1 and 2):\n%s", len(failed), lb)
	}
	// The bucket aegis holds no ticket.* key and the link keeps its two-field
	// value (the failed run wrote nothing).
	if got := bucketKeys(t, s, "aegis", "ticket.>"); len(got) != 0 {
		t.Fatalf("ticket keys %v, want none", got)
	}
	e, err := c.Data().Get(context.Background(), linkKey(N1))
	if err != nil {
		t.Fatalf("read %s: %v", linkKey(N1), err)
	}
	jsonEqual(t, "link value", e.Value, []byte(linkTwoField))
	// The next event (a valid one) creates the ticket — the abandoned event is
	// self-healing.
	key := putRecord(t, c, recA, alertPlain("firing", N1))
	publishLink(t, c, "bt10:good", linkKey(N1), key, 0)
	eventually(t, 20*time.Second, "the ticket is created", func() bool {
		return len(createdLines(lb)) == 1
	})
	eventually(t, 10*time.Second, "the link names T1 and the index key", func() bool {
		return linkHasTicket(c, linkKey(N1), T1) && len(bucketKeys(t, s, "aegis", "ticket.>")) > 0
	})
	wantLinkValue(t, c, linkKey(N1), "open", T1, "7")
	if want := map[string]uint64{indexPrefix + T1: 1}; !sameKeys(bucketKeys(t, s, "aegis", "ticket.>"), want) {
		t.Fatalf("index keys %v, want %v", bucketKeys(t, s, "aegis", "ticket.>"), want)
	}
}

// TestTicketWiringSerial verifies one-at-a-time ticket processing.
// See openspec/specs/ticketing/spec.md, YT-1.
// See openspec/specs/event-bus/spec.md, IF-9.
func TestTicketConsumer(t *testing.T) {
	c, s, yt, lb := openTicket(t)
	consumeTicket(t, c, lb, yt.URL(), 0, 0) // use the configured default consumer settings
	// The consumer info of the durable ticket on stream AEGIS, read through
	// the test's own server reads.
	cfg := consumer(t, s, ConsumerName).Config
	if cfg.Durable != ConsumerName || cfg.FilterSubject != linkSubject || cfg.AckPolicy != "explicit" ||
		cfg.MaxAckPending != 1 || cfg.AckWait != 30*time.Second || cfg.MaxDeliver != 20 || cfg.DeliverPolicy != "new" {
		t.Fatalf("consumer config %+v: want durable %s, filter %s, explicit ack, max ack pending 1, ack wait 30s, max deliver 20, deliver new",
			cfg, ConsumerName, linkSubject)
	}
}

// TestTicketHTTPClient verifies real YouTrack requests, cache use, and failure mapping.
// See openspec/specs/ticketing/spec.md, YT-9, YT-12, YT-16 and YT-18.
func TestTicketClient(t *testing.T) {
	c, _, yt, lb := openTicket(t)
	yt.Set(createPath(), answerJSON(200, fmt.Sprintf(`{"idReadable":%q}`, T1)))
	yt.Set(commentPath(T1), answerJSON(200, `{}`))
	yt.Set(pollPath(T1), answerJSON(200, `{"resolved":null}`)) // the comment run polls first
	key := putRecord(t, c, recA, alertPlain("firing", N1))
	seedTwoField(t, c)
	consumeTicket(t, c, lb, yt.URL(), 0, 0)

	// The creation run: one resolve and one create, the request forms the
	// handler sends.
	publishLink(t, c, "bt14:1", linkKey(N1), key, 0)
	eventually(t, 20*time.Second, "the ticket is created", func() bool {
		return len(createdLines(lb)) == 1
	})
	resolves := yt.RequestsOf(resolvePath())
	if len(resolves) != 1 {
		t.Fatalf("%d resolve requests, want 1", len(resolves))
	}
	if resolves[0].Method != "GET" {
		t.Fatalf("resolve method %s, want GET", resolves[0].Method)
	}
	if resolves[0].Header.Get("Authorization") != "Bearer "+ytToken {
		t.Fatalf("resolve Authorization %q, want Bearer %q", resolves[0].Header.Get("Authorization"), ytToken)
	}
	creates := yt.RequestsOf(createPath())
	if len(creates) != 1 {
		t.Fatalf("%d create requests, want 1", len(creates))
	}
	if creates[0].Method != "POST" {
		t.Fatalf("create method %s, want POST", creates[0].Method)
	}
	if creates[0].Header.Get("Authorization") != "Bearer "+ytToken {
		t.Fatalf("create Authorization %q, want Bearer %q", creates[0].Header.Get("Authorization"), ytToken)
	}
	jsonEqual(t, "create body", creates[0].Body, []byte(fmt.Sprintf(`{"project":{"id":%q},"summary":%q,"description":%q}`,
		PID, summary("7", N1), description("firing", N1))))

	// The comment run: POST on /api/issues/T1/comments with the exact body of
	// required comment request.
	publishLink(t, c, "bt14:2", linkKey(N1), key, 0)
	eventually(t, 20*time.Second, "the comment is added", func() bool {
		return len(logcheck.Find(lb.String(), "comment added")) == 1
	})
	comments := yt.RequestsOf(commentPath(T1))
	if len(comments) != 1 {
		t.Fatalf("%d comment requests, want 1", len(comments))
	}
	if comments[0].Method != "POST" {
		t.Fatalf("comment method %s, want POST", comments[0].Method)
	}
	jsonEqual(t, "comment body", comments[0].Body, []byte(fmt.Sprintf(`{"text":%q}`, comment("firing", N1))))

	// A second creation run of another link in the same process does not
	// resolve again because only successful resolution is cached.
	keyB := putRecord(t, c, recB, alertPlain("firing", N2))
	if _, err := c.Data().Create(context.Background(), linkKey(N2), []byte(`{"state":"open","episode":"8"}`)); err != nil {
		t.Fatalf("seed %s: %v", linkKey(N2), err)
	}
	// The next create is never answered within the 10-second request deadline, so
	// an answer that never comes fails the handler within the deadline.
	yt.Set(createPath(), testyt.Answer{Status: 200, Body: `{}`, Delay: time.Minute})
	seq3 := publishLink(t, c, "bt14:3", linkKey(N2), keyB, 0)
	start := time.Now()
	eventually(t, 20*time.Second, "the unanswered create fails the handler", func() bool {
		for _, l := range logcheck.Find(lb.String(), "handler failed, message will be redelivered") {
			if l.String("seq") == strconv.FormatUint(seq3, 10) && strings.Contains(l.String("error"), "context deadline exceeded") {
				return true
			}
		}
		return false
	})
	if d := time.Since(start); d > 11*time.Second {
		t.Fatalf("the handler failed %s after the event, want within the 10 s deadline", d)
	}
	if n := len(yt.RequestsOf(resolvePath())); n != 1 {
		t.Fatalf("%d resolve requests after the third run, want still 1", n)
	}
	// The token appears in no log line (checked again at
	// cleanup).
	for _, line := range logcheck.Lines(lb.String()) {
		if strings.Contains(line, ytToken) {
			t.Fatalf("the log holds the token: %s", line)
		}
	}
}

// sameKeys reports whether the two key maps hold the same keys with the same
// counts.
func sameKeys(got, want map[string]uint64) bool {
	if len(got) != len(want) {
		return false
	}
	for k, v := range want {
		if got[k] != v {
			return false
		}
	}
	return true
}
