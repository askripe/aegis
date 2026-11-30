package natsx

import (
	"bytes"
	"context"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// logBuf is a concurrency-safe sink of JSON log lines.
type logBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logBuf) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// logger is the binary's JSON logger writing into l.
func (l *logBuf) logger() *slog.Logger { return slog.New(slog.NewJSONHandler(l, nil)) }

// find returns the lines with msg.
func (l *logBuf) find(msg string) []logcheck.Line { return logcheck.Find(l.String(), msg) }

// checkTable fails for every line outside the closed structured-log table.
func (l *logBuf) checkTable(t *testing.T) {
	t.Helper()
	for _, err := range logcheck.CheckAll(l.String()) {
		t.Errorf("log line not in the IF-20 table: %v", err)
	}
	if strings.Contains(l.String(), testnats.Password) {
		t.Errorf("the log holds the NATS password:\n%s", l.String())
	}
}

// wantKeys fails unless every line has exactly keys besides time, level and msg.
func wantKeys(t *testing.T, lines []logcheck.Line, keys ...string) {
	t.Helper()
	for _, l := range lines {
		got := strings.Join(l.Keys(), ",")
		want := strings.Join(sortedCopy(keys), ",")
		if got != want {
			t.Errorf("line %q has keys %s, want %s", l.Msg, got, want)
		}
	}
}

func sortedCopy(s []string) []string {
	c := append([]string(nil), s...)
	sort.Strings(c)
	return c
}

func testConfig(s *testnats.Server, lb *logBuf) Config {
	return Config{
		URL:           s.URL(),
		User:          testnats.User,
		Password:      testnats.Password,
		Stream:        "AEGIS",
		KVBucket:      "aegis",
		RecordsBucket: "aegis_records",
		Logger:        lb.logger(),
	}
}

// openTest starts a server and opens a Conn on it; both end with the test, and
// the structured log is checked at the end.
func openTest(t *testing.T) (*Conn, *testnats.Server, *logBuf) {
	t.Helper()
	s := testnats.Start(t)
	lb := &logBuf{}
	c, err := Open(context.Background(), testConfig(s, lb))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		c.Close()
		lb.checkTable(t)
	})
	return c, s, lb
}

// inspect opens a separate client connection for reading and changing server state.
func inspect(t *testing.T, s *testnats.Server) jetstream.JetStream {
	t.Helper()
	nc, err := nats.Connect(s.URL(), nats.UserInfo(testnats.User, testnats.Password))
	if err != nil {
		t.Fatalf("inspect connect: %v", err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("inspect jetstream: %v", err)
	}
	return js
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

// consume starts Consume under a context that ends with the test or earlier
// through the returned cancel.
func consume(t *testing.T, c *Conn, spec bus.ConsumerSpec, h bus.Handler) context.CancelFunc {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if err := c.Bus().Consume(ctx, spec, h); err != nil {
		cancel()
		t.Fatalf("Consume: %v", err)
	}
	return cancel
}

// publish publishes data on subject with a unique message id and returns the sequence.
func publish(t *testing.T, c *Conn, subject, id, data string) uint64 {
	t.Helper()
	seq, err := c.Bus().Publish(context.Background(), subject, id, []byte(data))
	if err != nil {
		t.Fatalf("Publish %s: %v", id, err)
	}
	return seq
}

// consumerInfo reads the consumer's info from the server.
func consumerInfo(t *testing.T, js jetstream.JetStream, name string) *jetstream.ConsumerInfo {
	t.Helper()
	ctx := context.Background()
	cons, err := js.Consumer(ctx, "AEGIS", name)
	if err != nil {
		t.Fatalf("consumer %s: %v", name, err)
	}
	info, err := cons.Info(ctx)
	if err != nil {
		t.Fatalf("consumer info %s: %v", name, err)
	}
	return info
}

// delivery is what a handler saw of one delivery.
type delivery struct {
	seq       uint64
	delivered uint64
	data      string
	at        time.Time
}

// recorder records deliveries; its handler returns the result of fail.
type recorder struct {
	mu   sync.Mutex
	got  []delivery
	fail func(d delivery) error
}

func (r *recorder) handler(_ context.Context, m bus.Message) error {
	d := delivery{seq: m.Seq(), delivered: m.NumDelivered(), data: string(m.Data()), at: time.Now()}
	r.mu.Lock()
	r.got = append(r.got, d)
	fail := r.fail
	r.mu.Unlock()
	if fail != nil {
		return fail(d)
	}
	return nil
}

func (r *recorder) list() []delivery {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]delivery(nil), r.got...)
}

func (r *recorder) count() int { return len(r.list()) }
