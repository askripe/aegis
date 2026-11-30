package closure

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

// subject is the closure consumer's input subject.
const subject = "aegis.youtrack"

// openEmbedded starts an embedded server and one Conn on it; at the end every
// line is checked against the structured-log contract.
func openEmbedded(t *testing.T) (*natsx.Conn, *testnats.Server, *logBuf) {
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

// consumeClosure starts the closure consumer on c with data as its store.
func consumeClosure(t *testing.T, c *natsx.Conn, data store.Store, lb *logBuf, ackWait time.Duration, maxDeliver int) context.CancelFunc {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	spec := bus.ConsumerSpec{Name: ConsumerName, Subject: subject, AckWait: ackWait, MaxDeliver: maxDeliver}
	if err := c.Bus().Consume(ctx, spec, newHandler(t, data, c.Bus(), lb.logger())); err != nil {
		cancel()
		t.Fatalf("Consume: %v", err)
	}
	return cancel
}

func seedKV(t *testing.T, c *natsx.Conn, key, value string) {
	t.Helper()
	if _, err := c.Data().Put(context.Background(), key, []byte(value)); err != nil {
		t.Fatalf("seed %s: %v", key, err)
	}
}

func publish(t *testing.T, c *natsx.Conn, id, payload string) uint64 {
	t.Helper()
	seq, err := c.Bus().Publish(context.Background(), subject, id, []byte(payload))
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	return seq
}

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

type consumerInfo struct {
	Config struct {
		Durable       string        `json:"durable_name"`
		FilterSubject string        `json:"filter_subject"`
		AckPolicy     string        `json:"ack_policy"`
		MaxAckPending int           `json:"max_ack_pending"`
		AckWait       time.Duration `json:"ack_wait"`
		MaxDeliver    int           `json:"max_deliver"`
		DeliverPolicy string        `json:"deliver_policy"`
	} `json:"config"`
	NumAckPending int `json:"num_ack_pending"`
	NumPending    int `json:"num_pending"`
}

func info(t *testing.T, s *testnats.Server) consumerInfo {
	t.Helper()
	var out consumerInfo
	if err := s.JS("CONSUMER.INFO.AEGIS."+ConsumerName, nil, &out); err != nil {
		t.Fatalf("consumer info: %v", err)
	}
	return out
}

func linkValue(t *testing.T, c *natsx.Conn) []byte {
	t.Helper()
	e, err := c.Data().Get(context.Background(), linkKey)
	if err != nil {
		t.Fatalf("read link: %v", err)
	}
	return e.Value
}

// TestClosureReadiness verifies closure consumer composition and startup order.
// See openspec/specs/process-lifecycle/spec.md, RV-7 and RV-27.
func TestClosureConsumer(t *testing.T) {
	c, s, lb := openEmbedded(t)
	consumeClosure(t, c, c.Data(), lb, 0, 0)
	cfg := info(t, s).Config
	if cfg.Durable != ConsumerName || cfg.FilterSubject != subject || cfg.AckPolicy != "explicit" ||
		cfg.MaxAckPending != 1 || cfg.AckWait != 30*time.Second || cfg.MaxDeliver != 20 || cfg.DeliverPolicy != "new" {
		t.Fatalf("consumer config %+v: want durable closure, filter aegis.youtrack, explicit ack, max ack pending 1, ack wait 30s, max deliver 20, deliver new", cfg)
	}
}

// putLost wraps a store so the first Put of the link is stored and then
// reported failed.
type putLost struct {
	store.Store
	once sync.Once
}

func (s *putLost) Put(ctx context.Context, key string, value []byte) (uint64, error) {
	rev, err := s.Store.Put(ctx, key, value)
	if err == nil && key == linkKey {
		var lost bool
		s.once.Do(func() { lost = true })
		if lost {
			return rev, errors.New("test: put stored but lost")
		}
	}
	return rev, err
}

func skipped(lb *logBuf, state string) int {
	n := 0
	for _, l := range logcheck.Find(lb.String(), "closure skipped") {
		if l.String("state") == state {
			n++
		}
	}
	return n
}

// TestClosureRedelivery verifies retry, abandonment, idempotence, and safe outcome logs.
// See openspec/specs/reverse-channel/spec.md, RV-12 and RV-28.
// See openspec/specs/event-bus/spec.md, IF-11 and IF-12.
// See openspec/specs/process-lifecycle/spec.md, IF-20.
func TestClosureRedelivery(t *testing.T) {
	t.Run("a_put_lost", func(t *testing.T) {
		c, s, lb := openEmbedded(t)
		seedKV(t, c, indexKey, indexT1)
		seedKV(t, c, linkKey, openLink)
		consumeClosure(t, c, &putLost{Store: c.Data()}, lb, time.Second, 0)
		seq := publish(t, c, "rb12a:1", eventT1)
		eventually(t, 20*time.Second, "the closed skip of the redelivery", func() bool { return skipped(lb, "closed") == 1 })
		eventually(t, 10*time.Second, "no message pending", func() bool {
			ci := info(t, s)
			return ci.NumAckPending == 0 && ci.NumPending == 0
		})
		if n := len(logcheck.Find(lb.String(), "link closed")); n != 0 {
			t.Fatalf("%d link closed lines, want 0 (the Put was never acknowledged)", n)
		}
		failed := logcheck.Find(lb.String(), "handler failed, message will be redelivered")
		if len(failed) != 1 || failed[0].String("consumer") != ConsumerName || failed[0].String("seq") != strconv.FormatUint(seq, 10) {
			t.Fatalf("handler failed lines %v, want one for consumer closure", failed)
		}
		jsonEqual(t, "link", linkValue(t, c), `{"state":"closed","ticket":"T1","episode":"7"}`)
	})
	t.Run("b_two_events", func(t *testing.T) {
		c, _, lb := openEmbedded(t)
		seedKV(t, c, indexKey, indexT1)
		seedKV(t, c, linkKey, openLink)
		consumeClosure(t, c, c.Data(), lb, time.Second, 0)
		publish(t, c, "rb12b:1", eventT1)
		publish(t, c, "rb12b:2", eventT1)
		eventually(t, 20*time.Second, "the second event's skip", func() bool { return skipped(lb, "closed") == 1 })
		if n := len(logcheck.Find(lb.String(), "link closed")); n != 1 {
			t.Fatalf("%d link closed lines, want 1", n)
		}
	})
	t.Run("c_reopened", func(t *testing.T) {
		c, _, lb := openEmbedded(t)
		seedKV(t, c, indexKey, indexT1)
		seedKV(t, c, linkKey, `{"state":"open","episode":"50"}`)
		consumeClosure(t, c, c.Data(), lb, time.Second, 0)
		publish(t, c, "rb12c:1", eventT1)
		eventually(t, 20*time.Second, "the no ticket skip", func() bool { return skipped(lb, "no ticket") == 1 })
		jsonEqual(t, "link", linkValue(t, c), `{"state":"open","episode":"50"}`)
	})
	t.Run("d_abandoned", func(t *testing.T) {
		c, _, lb := openEmbedded(t)
		seedKV(t, c, indexKey, `"x"`)
		seedKV(t, c, linkKey, openLink)
		consumeClosure(t, c, c.Data(), lb, time.Second, 3)
		publish(t, c, "rb12d:1", eventT1)
		eventually(t, 20*time.Second, "message abandoned", func() bool {
			return len(logcheck.Find(lb.String(), "message abandoned")) == 1
		})
		ab := logcheck.Find(lb.String(), "message abandoned")[0]
		if ab.String("consumer") != ConsumerName || ab.String("delivery") != "3" {
			t.Fatalf("message abandoned line %v, want consumer closure, delivery 3", ab.Fields)
		}
		jsonEqual(t, "link", linkValue(t, c), openLink)
	})
}

// blockIndex wraps a store so the index Get blocks until its context ends,
// and reports when it was entered.
type blockIndex struct {
	store.Store
	entered chan struct{}
	once    sync.Once
}

func (s *blockIndex) Get(ctx context.Context, key string) (store.Entry, error) {
	if key == indexKey {
		s.once.Do(func() { close(s.entered) })
		<-ctx.Done()
		return store.Entry{}, fmt.Errorf("test: blocked index read: %w", ctx.Err())
	}
	return s.Store.Get(ctx, key)
}

// TestClosureStop verifies closure consumer interruption and loop lifecycle.
// See openspec/specs/process-lifecycle/spec.md, RV-14.
// See openspec/specs/event-bus/spec.md, IF-24.
func TestClosureStop(t *testing.T) {
	t.Run("fake_cancel", func(t *testing.T) {
		e := newEnv(t)
		e.data.seed(indexKey, indexT1)
		e.data.seed(linkKey, openLink)
		e.data.block = func(op, key string) bool { return op == "get" && key == indexKey }
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- e.h(ctx, e.message(eventT1, 1)) }()
		time.Sleep(100 * time.Millisecond)
		cancel()
		err := <-done
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("handler error %v, want one wrapping context.Canceled", err)
		}
		wantCalls(t, e.calls, []call{ipCall, getIndex})
	})
	t.Run("embedded_failing", func(t *testing.T) {
		c, _, lb := openEmbedded(t)
		seedKV(t, c, indexKey, `"x"`)
		consumeClosure(t, c, c.Data(), lb, time.Second, 0)
		publish(t, c, "rb14:1", eventT1)
		eventually(t, 20*time.Second, "two failures", func() bool {
			return len(logcheck.Find(lb.String(), "handler failed, message will be redelivered")) >= 2
		})
		for _, l := range logcheck.Find(lb.String(), "handler failed, message will be redelivered") {
			if l.String("consumer") != ConsumerName || !strings.Contains(l.String("error"), "closure: index value") {
				t.Fatalf("handler failed line %v, want consumer closure and the handler's error text", l.Fields)
			}
		}
		for _, m := range logcheck.Msgs(lb.String()) {
			switch m {
			case "handler failed, message will be redelivered", "consumer started", "NATS connected", "store ready":
			default:
				t.Fatalf("line %q beside the failure lines:\n%s", m, lb)
			}
		}
	})
	t.Run("embedded_stop", func(t *testing.T) {
		c, _, lb := openEmbedded(t)
		seedKV(t, c, indexKey, indexT1)
		seedKV(t, c, linkKey, openLink)
		bi := &blockIndex{Store: c.Data(), entered: make(chan struct{})}
		cancel := consumeClosure(t, c, bi, lb, 0, 0)
		publish(t, c, "rb14:2", eventT1)
		select {
		case <-bi.entered:
		case <-time.After(10 * time.Second):
			t.Fatal("the handler never read the index")
		}
		cancel()
		time.Sleep(500 * time.Millisecond)
		for _, m := range []string{"handler failed, message will be redelivered", "message abandoned"} {
			if n := len(logcheck.Find(lb.String(), m)); n != 0 {
				t.Fatalf("%d %q lines for the cancelled run, want 0:\n%s", n, m, lb)
			}
		}
	})
}
