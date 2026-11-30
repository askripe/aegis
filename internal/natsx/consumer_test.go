package natsx

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// shortAck keeps redelivery checks fast through ConsumerSpec.
const shortAck = time.Second

// TestConsumerSettings verifies the durable consumer configuration.
// See openspec/specs/event-bus/spec.md, IF-8.
func TestConsumerConfig(t *testing.T) {
	c, s, _ := openTest(t)
	js := inspect(t, s)
	spec := bus.ConsumerSpec{Name: "bc5", Subject: "aegis.bc5"}

	// Deliver policy new: a message published before the first Consume is not delivered.
	publish(t, c, "aegis.bc5", "bc5:old", "old")
	r1 := &recorder{}
	cancel1 := consume(t, c, spec, r1.handler)

	info := consumerInfo(t, js, "bc5")
	cfg := info.Config
	if cfg.Durable != "bc5" || cfg.FilterSubject != "aegis.bc5" || cfg.AckPolicy != jetstream.AckExplicitPolicy ||
		cfg.MaxAckPending != 1 || cfg.AckWait != 30*time.Second || cfg.MaxDeliver != 20 || cfg.DeliverPolicy != jetstream.DeliverNewPolicy {
		t.Fatalf("consumer config %+v: want durable bc5, filter aegis.bc5, explicit ack, max ack pending 1, ack wait 30s, max deliver 20, deliver new", cfg)
	}

	s1 := publish(t, c, "aegis.bc5", "bc5:1", "one")
	s2 := publish(t, c, "aegis.bc5", "bc5:2", "two")
	eventually(t, 5*time.Second, "two deliveries", func() bool { return r1.count() == 2 })
	for _, d := range r1.list() {
		if d.data == "old" {
			t.Fatal("the message published before the consumer existed was delivered")
		}
	}
	eventually(t, 5*time.Second, "ack floor at the second message", func() bool {
		return consumerInfo(t, js, "bc5").AckFloor.Stream == s2
	})
	cancel1()
	time.Sleep(300 * time.Millisecond) // the first loop stops its iterator

	// A second Consume with the same name keeps the position.
	r2 := &recorder{}
	consume(t, c, spec, r2.handler)
	info = consumerInfo(t, js, "bc5")
	if info.AckFloor.Stream != s2 || info.Delivered.Stream != s2 {
		t.Fatalf("after the second Consume: ack floor %d, delivered %d, want both %d", info.AckFloor.Stream, info.Delivered.Stream, s2)
	}
	s3 := publish(t, c, "aegis.bc5", "bc5:3", "three")
	eventually(t, 5*time.Second, "the third message", func() bool { return r2.count() >= 1 })
	time.Sleep(200 * time.Millisecond)
	got := r2.list()
	if len(got) != 1 || got[0].seq != s3 || got[0].delivered != 1 {
		t.Fatalf("second consumer loop got %+v, want only seq %d (after %d, %d) delivered once", got, s3, s1, s2)
	}
}

// TestConsumerSerial verifies ordered single-message handling.
// See openspec/specs/event-bus/spec.md, IF-9.
func TestConsumerOneAtATime(t *testing.T) {
	c, _, _ := openTest(t)
	release := make(chan struct{})
	var running, maxRunning atomic.Int32
	r := &recorder{fail: func(d delivery) error {
		n := running.Add(1)
		defer running.Add(-1)
		if n > maxRunning.Load() {
			maxRunning.Store(n)
		}
		if d.data == "first" {
			<-release
		}
		return nil
	}}
	consume(t, c, bus.ConsumerSpec{Name: "bc6", Subject: "aegis.bc6"}, r.handler)
	s1 := publish(t, c, "aegis.bc6", "bc6:1", "first")
	s2 := publish(t, c, "aegis.bc6", "bc6:2", "second")
	eventually(t, 5*time.Second, "first delivery", func() bool { return r.count() == 1 })
	time.Sleep(time.Second)
	if n := r.count(); n != 1 {
		t.Fatalf("%d deliveries while the first handler runs, want 1", n)
	}
	close(release)
	eventually(t, 5*time.Second, "second delivery", func() bool { return r.count() == 2 })
	got := r.list()
	if got[0].seq != s1 || got[1].seq != s2 || got[0].data != "first" || got[1].data != "second" {
		t.Fatalf("deliveries %+v, want stream order %d, %d", got, s1, s2)
	}
	if maxRunning.Load() != 1 {
		t.Fatalf("%d handlers ran at once, want 1", maxRunning.Load())
	}
}

// TestConsumerAck verifies acknowledgement after successful handling.
// See openspec/specs/event-bus/spec.md, IF-10.
func TestConsumerAck(t *testing.T) {
	c, s, _ := openTest(t)
	js := inspect(t, s)
	r := &recorder{}
	consume(t, c, bus.ConsumerSpec{Name: "bc7", Subject: "aegis.bc7", AckWait: shortAck}, r.handler)
	seq := publish(t, c, "aegis.bc7", "bc7:1", "one")
	eventually(t, 5*time.Second, "delivery", func() bool { return r.count() == 1 })
	eventually(t, 5*time.Second, "no pending message", func() bool {
		info := consumerInfo(t, js, "bc7")
		return info.NumAckPending == 0 && info.NumPending == 0 && info.AckFloor.Stream == seq
	})
	time.Sleep(2 * shortAck) // nothing comes back after the ack wait
	if n := r.count(); n != 1 {
		t.Fatalf("%d deliveries of an acknowledged message, want 1", n)
	}
}

// TestConsumerRetry verifies failed-delivery retry, event sequence identity,
// and the corresponding structured outcome record.
// See openspec/specs/event-bus/spec.md, MOD-17 and IF-11.
// See openspec/specs/process-lifecycle/spec.md, IF-20.
func TestConsumerRetry(t *testing.T) {
	c, _, lb := openTest(t)
	errBoom := errors.New("bc8 handler error")
	r := &recorder{fail: func(d delivery) error {
		if d.delivered == 1 {
			return errBoom
		}
		return nil
	}}
	consume(t, c, bus.ConsumerSpec{Name: "bc8", Subject: "aegis.bc8", AckWait: shortAck}, r.handler)
	seq := publish(t, c, "aegis.bc8", "bc8:1", "one")
	eventually(t, 10*time.Second, "redelivery", func() bool { return r.count() == 2 })
	time.Sleep(2 * shortAck)
	got := r.list()
	if len(got) != 2 {
		t.Fatalf("%d deliveries, want 2: %+v", len(got), got)
	}
	for i, d := range got {
		if d.seq != seq {
			t.Fatalf("delivery %d has Seq %d, want the sequence %d that Publish returned (MOD-17)", i, d.seq, seq)
		}
		if d.delivered != uint64(i+1) {
			t.Fatalf("delivery %d has NumDelivered %d, want %d", i, d.delivered, i+1)
		}
	}
	if gap := got[1].at.Sub(got[0].at); gap < shortAck-100*time.Millisecond {
		t.Fatalf("redelivered after %s, before the ack wait %s", gap, shortAck)
	}
	lines := lb.find("handler failed, message will be redelivered")
	if len(lines) != 1 {
		t.Fatalf("%d handler failed lines, want 1:\n%s", len(lines), lb)
	}
	wantKeys(t, lines, "consumer", "seq", "delivery", "error")
	l := lines[0]
	if l.Level != "WARN" || l.String("consumer") != "bc8" || l.String("seq") != fmt.Sprint(seq) || l.String("delivery") != "1" || l.String("error") != errBoom.Error() {
		t.Fatalf("handler failed line %v", l.Fields)
	}
}

// TestConsumerMaxDeliver verifies abandonment after the delivery limit.
// See openspec/specs/event-bus/spec.md, IF-12.
func TestConsumerMaxDeliver(t *testing.T) {
	c, s, lb := openTest(t)
	js := inspect(t, s)
	const maxDeliver = 3
	r := &recorder{fail: func(d delivery) error {
		if d.data == "bad" {
			return fmt.Errorf("bc9 failure %d", d.delivered)
		}
		return nil
	}}
	consume(t, c, bus.ConsumerSpec{Name: "bc9", Subject: "aegis.bc9", AckWait: shortAck, MaxDeliver: maxDeliver}, r.handler)
	bad := publish(t, c, "aegis.bc9", "bc9:bad", "bad")
	next := publish(t, c, "aegis.bc9", "bc9:next", "next")
	eventually(t, 20*time.Second, "the next message", func() bool {
		for _, d := range r.list() {
			if d.data == "next" {
				return true
			}
		}
		return false
	})
	time.Sleep(3 * shortAck)
	var badCalls int
	for _, d := range r.list() {
		if d.data == "bad" {
			badCalls++
		}
		if d.data == "next" && d.seq != next {
			t.Fatalf("next delivered with seq %d, want %d", d.seq, next)
		}
	}
	if badCalls != maxDeliver {
		t.Fatalf("the failing handler was called %d times, want MaxDeliver %d", badCalls, maxDeliver)
	}
	lines := lb.find("message abandoned")
	if len(lines) != 1 {
		t.Fatalf("%d message abandoned lines, want 1:\n%s", len(lines), lb)
	}
	wantKeys(t, lines, "consumer", "seq", "delivery", "error")
	l := lines[0]
	if l.Level != "ERROR" || l.String("consumer") != "bc9" || l.String("seq") != fmt.Sprint(bad) || l.String("delivery") != fmt.Sprint(maxDeliver) || l.String("error") != "bc9 failure 3" {
		t.Fatalf("message abandoned line %v", l.Fields)
	}
	// Terminated: nothing pending; and no dead-letter: the stream holds only the two messages.
	info := consumerInfo(t, js, "bc9")
	if info.NumAckPending != 0 || info.NumRedelivered != 0 {
		t.Fatalf("after Term: ack pending %d, redelivered %d", info.NumAckPending, info.NumRedelivered)
	}
	if si := streamInfo(t, js, "AEGIS"); si.State.Msgs != 2 {
		t.Fatalf("stream AEGIS holds %d messages, want 2", si.State.Msgs)
	}
}

// TestInProgress verifies acknowledgement-progress signalling.
// See openspec/specs/event-bus/spec.md, IF-13.
func TestConsumerInProgress(t *testing.T) {
	c, _, _ := openTest(t)
	var inProgressErr atomic.Value
	r := &recorder{}
	h := func(ctx context.Context, m bus.Message) error {
		_ = r.handler(ctx, m)
		end := time.Now().Add(2 * shortAck)
		for time.Now().Before(end) {
			time.Sleep(shortAck / 4)
			if err := m.InProgress(ctx); err != nil {
				inProgressErr.Store(err)
			}
		}
		return nil
	}
	consume(t, c, bus.ConsumerSpec{Name: "bc10", Subject: "aegis.bc10", AckWait: shortAck}, h)
	publish(t, c, "aegis.bc10", "bc10:1", "one")
	eventually(t, 5*time.Second, "delivery", func() bool { return r.count() == 1 })
	time.Sleep(2*shortAck + 2*shortAck)
	if err, _ := inProgressErr.Load().(error); err != nil {
		t.Fatalf("InProgress: %v", err)
	}
	got := r.list()
	if len(got) != 1 || got[0].delivered != 1 {
		t.Fatalf("deliveries %+v, want one with NumDelivered 1", got)
	}
}

// fakeIter is a jetstream.MessagesContext that returns scripted results.
type fakeIter struct {
	mu      sync.Mutex
	results []iterResult
	stopped chan struct{}
	once    sync.Once
}

type iterResult struct {
	msg jetstream.Msg
	err error
	// before runs before the result is returned (for example to move the clock).
	before func()
}

func newFakeIter(results ...iterResult) *fakeIter {
	return &fakeIter{results: results, stopped: make(chan struct{})}
}

func (f *fakeIter) Next(...jetstream.NextOpt) (jetstream.Msg, error) {
	f.mu.Lock()
	if len(f.results) == 0 {
		f.mu.Unlock()
		<-f.stopped
		return nil, jetstream.ErrMsgIteratorClosed
	}
	r := f.results[0]
	f.results = f.results[1:]
	f.mu.Unlock()
	if r.before != nil {
		r.before()
	}
	return r.msg, r.err
}

func (f *fakeIter) Stop()  { f.once.Do(func() { close(f.stopped) }) }
func (f *fakeIter) Drain() { f.Stop() }

// fakeMsg is a jetstream.Msg without metadata whose Term returns termErr.
type fakeMsg struct {
	subject string
	termErr error
	terms   atomic.Int32
}

func (m *fakeMsg) Metadata() (*jetstream.MsgMetadata, error) { return nil, jetstream.ErrNotJSMessage }
func (m *fakeMsg) Data() []byte                              { return []byte("x") }
func (m *fakeMsg) Headers() nats.Header                      { return nil }
func (m *fakeMsg) Subject() string                           { return m.subject }
func (m *fakeMsg) Reply() string                             { return "" }
func (m *fakeMsg) Ack() error                                { return nil }
func (m *fakeMsg) DoubleAck(context.Context) error           { return nil }
func (m *fakeMsg) Nak() error                                { return nil }
func (m *fakeMsg) NakWithDelay(time.Duration) error          { return nil }
func (m *fakeMsg) InProgress() error                         { return nil }
func (m *fakeMsg) Term() error                               { m.terms.Add(1); return m.termErr }
func (m *fakeMsg) TermWithReason(string) error               { return m.Term() }

// failAckIter wraps a real iterator; the Ack of the first delivery of each
// message fails without reaching the server.
type failAckIter struct{ jetstream.MessagesContext }

func (f failAckIter) Next(opts ...jetstream.NextOpt) (jetstream.Msg, error) {
	m, err := f.MessagesContext.Next(opts...)
	if err != nil {
		return m, err
	}
	return failAckMsg{m}, nil
}

type failAckMsg struct{ jetstream.Msg }

var errAckLost = errors.New("bc22 ack lost")

func (m failAckMsg) Ack() error {
	md, err := m.Metadata()
	if err == nil && md.NumDelivered == 1 {
		return errAckLost
	}
	return m.Msg.Ack()
}

// TestConsumerStopDuringHandler verifies that shutdown neither retries nor
// acknowledges an interrupted handler call.
// See openspec/specs/event-bus/spec.md, IF-11 and IF-24.
func TestConsumerLoopDetails(t *testing.T) {
	t.Run("a_pull_errors_rate_limited", func(t *testing.T) {
		lb := &logBuf{}
		c := &Conn{log: lb.logger(), failed: make(chan error, 1)}
		now := time.Unix(1_000_000, 0)
		var results []iterResult
		errA, errB := errors.New("pull error A"), errors.New("pull error B")
		for range 50 {
			results = append(results, iterResult{err: errA})
		}
		for range 50 {
			results = append(results, iterResult{err: errB}) // a state change: one more line
		}
		results = append(results, iterResult{err: errB, before: func() { now = now.Add(59 * time.Second) }})
		results = append(results, iterResult{err: errB, before: func() { now = now.Add(2 * time.Second) }}) // 61 s since the B line
		results = append(results, iterResult{err: jetstream.ErrMsgIteratorClosed})
		l := newLoop(c, "bc22a", 20, newFakeIter(results...), func(context.Context, bus.Message) error { return nil })
		l.now = func() time.Time { return now }
		l.run(context.Background())
		lines := lb.find("consumer pull error")
		var got []string
		for _, ln := range lines {
			got = append(got, ln.String("error"))
		}
		if strings.Join(got, "|") != "pull error A|pull error B|pull error B" {
			t.Fatalf("consumer pull error lines %q, want A, B, B (after 60 s)", got)
		}
		wantKeys(t, lines, "consumer", "error")
		// An error that ends the loop is logged with its cause.
		stopped := lb.find("consumer loop stopped")
		if len(stopped) != 1 || stopped[0].String("error") != "pull error B" || stopped[0].Level != "ERROR" {
			t.Fatalf("consumer loop stopped lines %v, want one naming the cause %q", stopped, errB)
		}
		select {
		case err := <-c.Failed():
			if !strings.Contains(err.Error(), "pull error B") {
				t.Fatalf("terminal failure %v does not name the cause", err)
			}
		default:
			t.Fatal("no terminal failure reported (IF-22)")
		}
		lb.checkTable(t)
	})

	for _, tc := range []struct {
		name    string
		termErr error
	}{{"b_no_metadata_term", nil}, {"f_term_failed", nats.ErrConnectionClosed}} {
		t.Run(tc.name, func(t *testing.T) {
			lb := &logBuf{}
			c := &Conn{log: lb.logger(), failed: make(chan error, 1)}
			m := &fakeMsg{subject: "aegis.bc22", termErr: tc.termErr}
			var handled atomic.Int32
			it := newFakeIter(iterResult{msg: m})
			l := newLoop(c, "bc22b", 20, it, func(context.Context, bus.Message) error { handled.Add(1); return nil })
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan struct{})
			go func() { l.run(ctx); close(done) }()
			eventually(t, 5*time.Second, "Term", func() bool { return m.terms.Load() == 1 })
			cancel()
			it.Stop()
			<-done
			if handled.Load() != 0 {
				t.Fatal("the handler ran for a message without metadata")
			}
			lines := lb.find("consumer message without metadata")
			if len(lines) != 1 || lines[0].Level != "ERROR" {
				t.Fatalf("lines %v, want one ERROR consumer message without metadata", lines)
			}
			wantKeys(t, lines, "consumer", "subject")
			failed := lb.find("consumer term failed")
			if tc.termErr == nil {
				if len(failed) != 0 {
					t.Fatalf("consumer term failed lines %v after a Term that worked", failed)
				}
			} else {
				if len(failed) != 1 || failed[0].Level != "WARN" || failed[0].String("error") != tc.termErr.Error() {
					t.Fatalf("consumer term failed lines %v, want one WARN with %q", failed, tc.termErr)
				}
				wantKeys(t, failed, "consumer", "seq", "error")
			}
			if lines := lb.find("consumer loop stopped"); len(lines) != 0 {
				t.Fatalf("a stopped loop logged %v", lines)
			}
			lb.checkTable(t)
		})
	}

	t.Run("c_ack_failed", func(t *testing.T) {
		c, s, lb := openTest(t)
		js := inspect(t, s)
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		cons, err := c.js.CreateOrUpdateConsumer(ctx, "AEGIS", jetstream.ConsumerConfig{
			Durable: "bc22c", FilterSubject: "aegis.bc22c", AckPolicy: jetstream.AckExplicitPolicy,
			AckWait: shortAck, MaxDeliver: 20, MaxAckPending: 1, DeliverPolicy: jetstream.DeliverNewPolicy,
		})
		if err != nil {
			t.Fatal(err)
		}
		it, err := cons.Messages()
		if err != nil {
			t.Fatal(err)
		}
		r := &recorder{}
		c.startLoop(ctx, newLoop(c, "bc22c", 20, failAckIter{it}, r.handler))
		seq := publish(t, c, "aegis.bc22c", "bc22c:1", "one")
		eventually(t, 10*time.Second, "the message back after the ack wait", func() bool { return r.count() == 2 })
		got := r.list()
		if got[0].seq != seq || got[1].seq != seq || got[1].delivered != 2 {
			t.Fatalf("deliveries %+v, want seq %d twice, the second with NumDelivered 2", got, seq)
		}
		eventually(t, 5*time.Second, "acknowledged on the second delivery", func() bool {
			return consumerInfo(t, js, "bc22c").AckFloor.Stream == seq
		})
		lines := lb.find("consumer ack failed")
		if len(lines) != 1 || lines[0].Level != "WARN" || lines[0].String("seq") != fmt.Sprint(seq) || lines[0].String("error") != errAckLost.Error() {
			t.Fatalf("consumer ack failed lines %v, want one WARN for seq %d", lines, seq)
		}
		wantKeys(t, lines, "consumer", "seq", "error")
	})

	t.Run("d_error_caused_by_stop", func(t *testing.T) {
		c, s, lb := openTest(t)
		js := inspect(t, s)
		entered := make(chan struct{})
		h := func(ctx context.Context, _ bus.Message) error {
			close(entered)
			<-ctx.Done()
			return ctx.Err()
		}
		cancel := consume(t, c, bus.ConsumerSpec{Name: "bc22d", Subject: "aegis.bc22d"}, h)
		publish(t, c, "aegis.bc22d", "bc22d:1", "one")
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("no delivery")
		}
		cancel()
		time.Sleep(500 * time.Millisecond)
		if lines := lb.find("handler failed, message will be redelivered"); len(lines) != 0 {
			t.Fatalf("an error caused by the stop was logged as a failure: %v", lines)
		}
		if lines := lb.find("consumer loop stopped"); len(lines) != 0 {
			t.Fatalf("the stop was logged as a loop failure: %v", lines)
		}
		// Left to redelivery: neither acknowledged nor terminated.
		if info := consumerInfo(t, js, "bc22d"); info.NumAckPending != 1 || info.AckFloor.Stream != 0 {
			t.Fatalf("after the stop: ack pending %d, ack floor %d; want 1 and 0", info.NumAckPending, info.AckFloor.Stream)
		}
	})

	t.Run("e_second_consume_updates", func(t *testing.T) {
		c, s, _ := openTest(t)
		js := inspect(t, s)
		r1 := &recorder{}
		cancel1 := consume(t, c, bus.ConsumerSpec{Name: "bc22e", Subject: "aegis.bc22e"}, r1.handler)
		seq := publish(t, c, "aegis.bc22e", "bc22e:1", "one")
		eventually(t, 5*time.Second, "acknowledged", func() bool { return consumerInfo(t, js, "bc22e").AckFloor.Stream == seq })
		cancel1()
		time.Sleep(300 * time.Millisecond)
		consume(t, c, bus.ConsumerSpec{Name: "bc22e", Subject: "aegis.bc22e", AckWait: 7 * time.Second, MaxDeliver: 4}, (&recorder{}).handler)
		info := consumerInfo(t, js, "bc22e")
		if info.Config.AckWait != 7*time.Second || info.Config.MaxDeliver != 4 || info.Config.FilterSubject != "aegis.bc22e" {
			t.Fatalf("after the second Consume: ack wait %s, max deliver %d, filter %q; want 7s, 4, aegis.bc22e",
				info.Config.AckWait, info.Config.MaxDeliver, info.Config.FilterSubject)
		}
		if info.AckFloor.Stream != seq || info.Delivered.Stream != seq {
			t.Fatalf("position lost: ack floor %d, delivered %d, want %d", info.AckFloor.Stream, info.Delivered.Stream, seq)
		}
	})
}

// TestConnServerVersion pins the connected-server version accessor the host
// role feeds into effectrt.CheckNATSVersion for the EFR-2 floor (F-183). The
// embedded test server is 2.11.x, so the accessor must report that version
// while connected and the empty string after an intentional close.
func TestConnServerVersion(t *testing.T) {
	c, s, _ := openTest(t)
	version := c.ServerVersion()
	if !strings.HasPrefix(version, "2.") {
		t.Fatalf("connected server version = %q, want the server's 2.x version", version)
	}
	if s == nil {
		t.Fatal("missing embedded server")
	}
	c.Close()
	if c.ServerVersion() != "" {
		t.Fatalf("closed connection reported version %q, want the empty string", c.ServerVersion())
	}
}
