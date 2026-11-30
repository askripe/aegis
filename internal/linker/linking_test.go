package linker

import (
	"context"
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
)

// shortAck keeps redelivery checks fast through bus.ConsumerSpec.
const shortAck = time.Second

// alertSubject is the linking consumer's input subject.
const alertSubject = "aegis.alert"

// openLinker starts an embedded server and opens a Conn on it; at test end the
// connection closes and every log line is checked against the structured-log table.
func openLinker(t *testing.T) (*natsx.Conn, *testnats.Server, *logBuf) {
	t.Helper()
	s := testnats.Start(t)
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
		if strings.Contains(lb.String(), testnats.Password) {
			t.Errorf("the log holds the NATS password")
		}
	})
	return c, s, lb
}

// consumeLinker starts the linking consumer on c with the handler of
// newHandler; ackWait and maxDeliver override production settings where a check
// needs them; zero selects the production defaults, 30 seconds and 20 deliveries.
func consumeLinker(t *testing.T, c *natsx.Conn, lb *logBuf, ackWait time.Duration, maxDeliver int) context.CancelFunc {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	h := newHandler(t, c.Records(), c.Data(), c.Bus(), lb.logger())
	spec := bus.ConsumerSpec{Name: ConsumerName, Subject: alertSubject, AckWait: ackWait, MaxDeliver: maxDeliver}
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

// publishAlert publishes one aegis.alert event and returns its sequence.
func publishAlert(t *testing.T, c *natsx.Conn, id, record string, alert int) uint64 {
	t.Helper()
	seq, err := c.Bus().Publish(context.Background(), alertSubject, id, []byte(eventPayload(record, alert)))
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
// message count: the keys of a bucket are the subjects of its backing stream
// KV_<bucket>, which the server prefixes with $KV.<bucket>. (the prefix is
// stripped here), read through the raw JetStream API.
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

// msgIDs returns the Nats-Msg-Id header of every message of subject, in stream
// order (read through the raw JetStream API).
func msgIDs(t *testing.T, s *testnats.Server, subject string) []string {
	t.Helper()
	si, err := s.Stream("AEGIS")
	if err != nil {
		t.Fatalf("stream info AEGIS: %v", err)
	}
	var ids []string
	for seq := uint64(1); seq <= si.State.LastSeq; seq++ {
		var resp struct {
			Message *struct {
				Subject string `json:"subject"`
				Header  []byte `json:"hdrs"`
			} `json:"message"`
		}
		if err := s.JS("STREAM.MSG.GET.AEGIS", map[string]any{"seq": seq}, &resp); err != nil {
			t.Fatalf("msg get AEGIS seq %d: %v", seq, err)
		}
		if resp.Message == nil || resp.Message.Subject != subject {
			continue
		}
		ids = append(ids, headerValue(resp.Message.Header, "Nats-Msg-Id"))
	}
	return ids
}

// headerValue returns the value of key in raw NATS header bytes.
func headerValue(hdr []byte, key string) string {
	for _, line := range strings.Split(string(hdr), "\r\n") {
		if v, ok := strings.CutPrefix(line, key+":"); ok {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

// link reads the link key of an alertname through the data store of the Conn.
func link(t *testing.T, c *natsx.Conn, name string) store.Entry {
	t.Helper()
	e, err := c.Data().Get(context.Background(), linkKey(name))
	if err != nil {
		t.Fatalf("read %s: %v", linkKey(name), err)
	}
	return e
}

// wantLinkValue fails unless e holds exactly the wanted link value.
func wantLinkValue(t *testing.T, e store.Entry, state, episode string) {
	t.Helper()
	jsonEqual(t, e.Key+" value", e.Value, []byte(fmt.Sprintf(`{"state":%q,"episode":%q}`, state, episode)))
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

// settled waits until the consumer holds no pending message and the event of
// seq has been linked by a later delivery (opened false: the link was already
// open), which is how the checks see the redelivery succeed.
func settled(t *testing.T, s *testnats.Server, lb *logBuf, seq uint64) {
	t.Helper()
	str := strconv.FormatUint(seq, 10)
	eventually(t, 20*time.Second, "the redelivery settles", func() bool {
		cs := consumer(t, s, ConsumerName)
		if cs.NumAckPending != 0 || cs.NumPending != 0 {
			return false
		}
		for _, l := range logcheck.Find(lb.String(), "alert linked") {
			if l.String("seq") == str && l.String("opened") == "false" {
				return true
			}
		}
		return false
	})
}

// TestLinkingEndToEnd verifies linking, membership, link
// ownership, event publication, and consumer settings.
// See openspec/specs/linking/spec.md, LNK-1, LNK-4, LNK-6, LNK-7, LNK-8, LNK-9 and LNK-11.
func TestLinkingEndToEnd(t *testing.T) {
	c, s, lb := openLinker(t)
	consumeLinker(t, c, lb, 0, 0) // configured defaults: ack wait 30 s, max deliver 20
	key := putRecord(t, c, recA, alertPlain("firing", N1))

	// The first firing opens exactly one link with a new
	// episode and emits a link event.
	s1 := publishAlert(t, c, "lt9:e1", key, 0)
	eventually(t, 10*time.Second, "the link of "+N1, func() bool {
		_, err := c.Data().Get(context.Background(), linkKey(N1))
		return err == nil
	})
	e1 := link(t, c, N1)
	wantLinkValue(t, e1, "open", strconv.FormatUint(s1, 10))
	r1 := e1.Revision
	if want := map[string]uint64{linkKey(N1): 1}; !sameSubjects(bucketKeys(t, s, "aegis", "link.>"), want) {
		t.Fatalf("link keys %v, want exactly %v", bucketKeys(t, s, "aegis", "link.>"), want)
	}
	// The membership write and the publish follow the link write of the same
	// run, so each is waited for before it is checked, as the checks
	// after the third event below wait for that event: under the full parallel
	// load of ./... the window between the three steps is real, and a failure
	// in any repeat is a failed step.
	wantMember1 := map[string]uint64{memberKey(N1, strconv.FormatUint(s1, 10), key, 0): 1}
	eventually(t, 10*time.Second, "the membership of "+N1, func() bool {
		return sameSubjects(bucketKeys(t, s, "aegis", "member.>"), wantMember1)
	})
	if got := bucketKeys(t, s, "aegis", "member.>"); !sameSubjects(got, wantMember1) {
		t.Fatalf("member keys %v, want %v", got, wantMember1)
	}
	eventually(t, 10*time.Second, "one link event", func() bool {
		return subjects(t, s, "AEGIS", "aegis.link")["aegis.link"] == 1
	})
	if n := subjects(t, s, "AEGIS", "aegis.link")["aegis.link"]; n != 1 {
		t.Fatalf("%d messages on aegis.link, want 1", n)
	}

	// A repeat and a resolve find the open link, write
	// membership and emit an event without opening a second link.
	s2 := publishAlert(t, c, "lt9:e2", key, 0)
	keyB := putRecord(t, c, recB, alertPlain("resolved", N1))
	s3 := publishAlert(t, c, "lt9:e3", keyB, 0)
	eventually(t, 10*time.Second, "three link events", func() bool {
		return subjects(t, s, "AEGIS", "aegis.link")["aegis.link"] == 3
	})
	// The open link was never overwritten, so its revision is
	// still the revision of the first Get (every write of a key stores a new
	// message and returns its sequence as the new revision).
	e := link(t, c, N1)
	if e.Revision != r1 {
		t.Fatalf("the link revision changed: %d -> %d, want %d", r1, e.Revision, r1)
	}
	wantLinkValue(t, e, "open", strconv.FormatUint(s1, 10))
	if want := map[string]uint64{linkKey(N1): 1}; !sameSubjects(bucketKeys(t, s, "aegis", "link.>"), want) {
		t.Fatalf("link keys %v, want still exactly %v", bucketKeys(t, s, "aegis", "link.>"), want)
	}
	wantMembers := map[string]uint64{
		memberKey(N1, strconv.FormatUint(s1, 10), key, 0):  1,
		memberKey(N1, strconv.FormatUint(s1, 10), keyB, 0): 1,
	}
	if got := bucketKeys(t, s, "aegis", "member.>"); !sameSubjects(got, wantMembers) {
		t.Fatalf("member keys %v, want %v", got, wantMembers)
	}
	wantIDs := []string{"linking:" + strconv.FormatUint(s1, 10), "linking:" + strconv.FormatUint(s2, 10), "linking:" + strconv.FormatUint(s3, 10)}
	if ids := msgIDs(t, s, Subject); !sameStrings(ids, wantIDs) {
		t.Fatalf("link event ids %v, want %v", ids, wantIDs)
	}

	// An event with alertname N2 resolved first opens no link; firing then
	// opens a second key.
	keyC := putRecord(t, c, recC, alertPlain("resolved", N2))
	s4 := publishAlert(t, c, "lt9:e4", keyC, 0)
	eventually(t, 10*time.Second, "the consumer has seen the resolved event", func() bool {
		return consumer(t, s, ConsumerName).Delivered.Stream >= s4
	})
	if _, err := c.Data().Get(context.Background(), linkKey(N2)); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("the resolved %s event opened a link: %v", N2, err)
	}
	keyD := putRecord(t, c, recD, alertPlain("firing", N2))
	s5 := publishAlert(t, c, "lt9:e5", keyD, 0)
	eventually(t, 10*time.Second, "the link of "+N2, func() bool {
		_, err := c.Data().Get(context.Background(), linkKey(N2))
		return err == nil
	})
	e2 := link(t, c, N2)
	wantLinkValue(t, e2, "open", strconv.FormatUint(s5, 10))
	wantLinks := map[string]uint64{linkKey(N1): 1, linkKey(N2): 1}
	if got := bucketKeys(t, s, "aegis", "link.>"); !sameSubjects(got, wantLinks) {
		t.Fatalf("link keys %v, want %v", got, wantLinks)
	}

	// Consumer info exposes the required durable settings.
	// See openspec/specs/event-bus/spec.md, IF-8.
	cfg := consumer(t, s, ConsumerName).Config
	if cfg.Durable != ConsumerName || cfg.FilterSubject != alertSubject || cfg.AckPolicy != "explicit" ||
		cfg.MaxAckPending != 1 || cfg.AckWait != 30*time.Second || cfg.MaxDeliver != 20 || cfg.DeliverPolicy != "new" {
		t.Fatalf("consumer config %+v: want durable %s, filter %s, explicit ack, max ack pending 1, ack wait 30s, max deliver 20, deliver new",
			cfg, ConsumerName, alertSubject)
	}
}

// TestLinkingRedelivery verifies commit ordering and idempotent retry after a lost result.
// See openspec/specs/linking/spec.md, LNK-6, LNK-9, LNK-10 and LNK-13.
func TestLinkingRedelivery(t *testing.T) {
	t.Run("publish_lost", func(t *testing.T) {
		c, s, lb := openLinker(t)
		key := putRecord(t, c, recA, alertPlain("firing", N1))
		// The bus given to the linker is wrapped so the first publish is
		// stored and then reported as failed.
		b := &failFirstPublish{Bus: c.Bus()}
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		h := newHandler(t, c.Records(), c.Data(), b, lb.logger())
		if err := c.Bus().Consume(ctx, bus.ConsumerSpec{Name: ConsumerName, Subject: alertSubject, AckWait: shortAck}, h); err != nil {
			t.Fatalf("Consume: %v", err)
		}
		seq := publishAlert(t, c, "lt10a:1", key, 0)
		// The first delivery fails on the reported publish; the message comes
		// again with NumDelivered 2 (the redelivery is seen in the consumer
		// state) and is then linked.
		eventually(t, 10*time.Second, "the failed delivery is logged", func() bool {
			for _, l := range logcheck.Find(lb.String(), "handler failed, message will be redelivered") {
				if l.String("delivery") == "1" {
					return true
				}
			}
			return false
		})
		r := link(t, c, N1).Revision
		wantLinkValue(t, link(t, c, N1), "open", strconv.FormatUint(seq, 10))
		settled(t, s, lb, seq)
		if failed := logcheck.Find(lb.String(), "handler failed, message will be redelivered"); len(failed) != 1 {
			t.Fatalf("%d handler failed lines, want 1:\n%s", len(failed), lb)
		}
		// The link keeps the revision and the episode of the first delivery,
		// there is one member key and one aegis.link message: the second
		// Publishing with the same Nats-Msg-Id is dropped as a duplicate.
		e := link(t, c, N1)
		if e.Revision != r {
			t.Fatalf("the link revision changed: %d -> %d", r, e.Revision)
		}
		wantLinkValue(t, e, "open", strconv.FormatUint(seq, 10))
		if want := map[string]uint64{memberKey(N1, strconv.FormatUint(seq, 10), key, 0): 1}; !sameSubjects(bucketKeys(t, s, "aegis", "member.>"), want) {
			t.Fatalf("member keys %v, want %v", bucketKeys(t, s, "aegis", "member.>"), want)
		}
		if n := subjects(t, s, "AEGIS", "aegis.link")["aegis.link"]; n != 1 {
			t.Fatalf("%d messages on aegis.link, want 1 (the duplicate dropped)", n)
		}
		if ids := msgIDs(t, s, Subject); !sameStrings(ids, []string{"linking:" + strconv.FormatUint(seq, 10)}) {
			t.Fatalf("link event ids %v", ids)
		}
	})
	t.Run("create_lost", func(t *testing.T) {
		c, s, lb := openLinker(t)
		key := putRecord(t, c, recA, alertPlain("firing", N1))
		// The data store is wrapped so the first link Create is stored and
		// then reported as failed.
		d := &failFirstCreate{Store: c.Data(), key: linkKey(N1)}
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		h := newHandler(t, c.Records(), d, c.Bus(), lb.logger())
		if err := c.Bus().Consume(ctx, bus.ConsumerSpec{Name: ConsumerName, Subject: alertSubject, AckWait: shortAck}, h); err != nil {
			t.Fatalf("Consume: %v", err)
		}
		seq := publishAlert(t, c, "lt10b:1", key, 0)
		eventually(t, 10*time.Second, "the failed delivery is logged", func() bool {
			for _, l := range logcheck.Find(lb.String(), "handler failed, message will be redelivered") {
				if l.String("delivery") == "1" {
					return true
				}
			}
			return false
		})
		// The stored link exists; the second delivery finds it open with this
		// event's episode, makes no link write, writes the member key and
		// publishes once.
		r := link(t, c, N1).Revision
		wantLinkValue(t, link(t, c, N1), "open", strconv.FormatUint(seq, 10))
		settled(t, s, lb, seq)
		if failed := logcheck.Find(lb.String(), "handler failed, message will be redelivered"); len(failed) != 1 {
			t.Fatalf("%d handler failed lines, want 1:\n%s", len(failed), lb)
		}
		e := link(t, c, N1)
		if e.Revision != r {
			t.Fatalf("the link was written again: revision %d -> %d", r, e.Revision)
		}
		wantLinkValue(t, e, "open", strconv.FormatUint(seq, 10))
		if want := map[string]uint64{memberKey(N1, strconv.FormatUint(seq, 10), key, 0): 1}; !sameSubjects(bucketKeys(t, s, "aegis", "member.>"), want) {
			t.Fatalf("member keys %v, want %v", bucketKeys(t, s, "aegis", "member.>"), want)
		}
		if n := subjects(t, s, "AEGIS", "aegis.link")["aegis.link"]; n != 1 {
			t.Fatalf("%d messages on aegis.link, want 1", n)
		}
	})
}

// failFirstPublish wraps a bus so the first aegis.link publish is stored and
// then reported as failed.
type failFirstPublish struct {
	bus.Bus
	once sync.Once
}

func (b *failFirstPublish) Publish(ctx context.Context, subject, msgID string, data []byte) (uint64, error) {
	seq, err := b.Bus.Publish(ctx, subject, msgID, data)
	if err == nil && subject == Subject {
		var failed bool
		b.once.Do(func() { failed = true })
		if failed {
			return seq, errors.New("test: publish stored but lost")
		}
	}
	return seq, err
}

// failFirstCreate wraps a store so the first Create of key is stored and then
// reported as failed.
type failFirstCreate struct {
	store.Store
	key  string
	once sync.Once
}

func (s *failFirstCreate) Create(ctx context.Context, key string, value []byte) (uint64, error) {
	rev, err := s.Store.Create(ctx, key, value)
	if err == nil && key == s.key {
		var failed bool
		s.once.Do(func() { failed = true })
		if failed {
			return rev, errors.New("test: create stored but lost")
		}
	}
	return rev, err
}

// TestLinkingAbandon verifies retry exhaustion and continued processing.
// See openspec/specs/linking/spec.md, LNK-11 and LNK-12.
func TestLinkingAbandon(t *testing.T) {
	c, s, lb := openLinker(t)
	consumeLinker(t, c, lb, shortAck, 3) // ack wait 1 s, MaxDeliver 3

	// An event naming a record that does not exist fails on every delivery.
	absent := "record.01JTZ" + strings.Repeat("Z", 20) + "0"
	seq := publishAlert(t, c, "lt11:bad", absent, 0)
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
	// The bucket aegis holds no key.
	if n := msgs(t, s, "KV_aegis"); n != 0 {
		t.Fatalf("the bucket aegis holds %d messages after the abandon, want 0", n)
	}
	// The next event (a valid firing alert) is linked.
	key := putRecord(t, c, recA, alertPlain("firing", N1))
	s2 := publishAlert(t, c, "lt11:good", key, 0)
	eventually(t, 10*time.Second, "the link of "+N1, func() bool {
		_, err := c.Data().Get(context.Background(), linkKey(N1))
		return err == nil
	})
	wantLinkValue(t, link(t, c, N1), "open", strconv.FormatUint(s2, 10))
}

// msgs is the number of messages of a stream on the server.
func msgs(t *testing.T, s *testnats.Server, stream string) uint64 {
	t.Helper()
	si, err := s.Stream(stream)
	if err != nil {
		t.Fatalf("stream %s: %v", stream, err)
	}
	return si.State.Msgs
}

// TestLinkingProcessDeath verifies interruption and redelivery after restart.
// See openspec/specs/linking/spec.md, LNK-13.
// See openspec/specs/process-lifecycle/spec.md, LNK-15.
// See openspec/specs/event-bus/spec.md, IF-24.
func TestLinkingProcessDeath(t *testing.T) {
	c, s, lb := openLinker(t)
	// The data store is wrapped so the link Get blocks; while the handler
	// blocks, the test cancels the context given to Consume and then calls
	// Close on the first Conn, the order of core.Run's closeNATS.
	b := &blockGet{Store: c.Data(), key: linkKey(N1), entered: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	h := newHandler(t, c.Records(), b, c.Bus(), lb.logger())
	if err := c.Bus().Consume(ctx, bus.ConsumerSpec{Name: ConsumerName, Subject: alertSubject, AckWait: shortAck}, h); err != nil {
		t.Fatalf("Consume: %v", err)
	}
	key := putRecord(t, c, recA, alertPlain("firing", N1))
	seq := publishAlert(t, c, "lt12:1", key, 0)
	select {
	case <-b.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the handler never reached the link read")
	}
	cancel()
	c.Close()

	// No handler failed line is written by the first loop for the stop.
	if n := len(logcheck.Find(lb.String(), "handler failed, message will be redelivered")); n != 0 {
		t.Fatalf("the stop was logged as a failure:\n%s", lb)
	}

	// A second Conn on the same server starts the linking consumer again; the
	// event is redelivered and linked exactly once.
	lb2 := &logBuf{}
	c2, err := natsx.Open(context.Background(), natsx.Config{
		URL:           s.URL(),
		User:          testnats.User,
		Password:      testnats.Password,
		Stream:        "AEGIS",
		KVBucket:      "aegis",
		RecordsBucket: "aegis_records",
		Logger:        lb2.logger(),
	})
	if err != nil {
		t.Fatalf("second Open: %v", err)
	}
	t.Cleanup(func() {
		c2.Close()
		for _, err := range logcheck.CheckAll(lb2.String()) {
			t.Errorf("log line not in the IF-20 table: %v", err)
		}
	})
	ctx2, cancel2 := context.WithCancel(context.Background())
	t.Cleanup(cancel2)
	h2 := newHandler(t, c2.Records(), c2.Data(), c2.Bus(), lb2.logger())
	if err := c2.Bus().Consume(ctx2, bus.ConsumerSpec{Name: ConsumerName, Subject: alertSubject, AckWait: shortAck}, h2); err != nil {
		t.Fatalf("second Consume: %v", err)
	}
	eventually(t, 20*time.Second, "the link of "+N1, func() bool {
		_, err := c2.Data().Get(context.Background(), linkKey(N1))
		return err == nil
	})
	wantLinkValue(t, link(t, c2, N1), "open", strconv.FormatUint(seq, 10))
	if want := map[string]uint64{linkKey(N1): 1}; !sameSubjects(bucketKeys(t, s, "aegis", "link.>"), want) {
		t.Fatalf("link keys %v, want exactly %v", bucketKeys(t, s, "aegis", "link.>"), want)
	}
	if want := map[string]uint64{memberKey(N1, strconv.FormatUint(seq, 10), key, 0): 1}; !sameSubjects(bucketKeys(t, s, "aegis", "member.>"), want) {
		t.Fatalf("member keys %v, want %v", bucketKeys(t, s, "aegis", "member.>"), want)
	}
	if n := subjects(t, s, "AEGIS", "aegis.link")["aegis.link"]; n != 1 {
		t.Fatalf("%d messages on aegis.link, want 1", n)
	}
	if ids := msgIDs(t, s, Subject); !sameStrings(ids, []string{"linking:" + strconv.FormatUint(seq, 10)}) {
		t.Fatalf("link event ids %v", ids)
	}
}

// blockGet wraps a store so the Get of key blocks until its context ends and
// signals that it has.
type blockGet struct {
	store.Store
	key     string
	entered chan struct{}
	once    sync.Once
}

func (b *blockGet) Get(ctx context.Context, key string) (store.Entry, error) {
	if key != b.key {
		return b.Store.Get(ctx, key)
	}
	b.once.Do(func() { close(b.entered) })
	<-ctx.Done()
	return store.Entry{}, fmt.Errorf("test: blocked read of %s: %w", key, context.Cause(ctx))
}

// sameSubjects reports whether the two subject maps are equal.
func sameSubjects(got, want map[string]uint64) bool {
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

// sameStrings reports whether two string slices are equal.
func sameStrings(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}
