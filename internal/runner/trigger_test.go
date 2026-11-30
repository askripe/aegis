package runner

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
)

// busProc is a bus procedure on aegis.<name>: a payload_error (when
// payloadError), a require entry, a read, then a check.
func busProc(name string, payloadError bool) string {
	pe := ""
	if payloadError {
		pe = "error_prefix: bt\npayload_error: '\"payload: \" + cause'\n"
	}
	return "name: " + name + "\nlisten:\n  subject: aegis." + name + "\n" + pe + `require:
  - that: 'input.data.req'
    error: '"require failed"'
steps:
  - name: g
    do: store_get
    store: data
    key: '"k" + input.id'
  - do: assert
    checks:
      - that: 'input.data.ok'
        error: '"not ok"'
`
}

// TestBusTrigger verifies bus-trigger retry, acknowledgement, and payload handling.
// See openspec/specs/procedure-runtime/spec.md, PRC-17.
func TestBusTrigger(t *testing.T) {
	files := map[string]string{
		"parse.yaml":   busProc("parse", true),
		"bare.yaml":    busProc("bare", false),
		"req.yaml":     busProc("req", true),
		"ok.yaml":      busProc("ok", true),
		"step.yaml":    busProc("step", true),
		"blocked.yaml": busProc("blocked", true),
		"order.yaml":   busProc("order", true),
	}
	set := loadFiles(t, files)
	em := startEmbedded(t)
	em.watchNaks(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	type consumer struct {
		data   *fakeStore
		mu     sync.Mutex
		times  []time.Time
		seqs   []uint64
		cancel context.CancelFunc
	}
	cons := map[string]*consumer{}
	for _, p := range set.Procedures {
		r := &recorder{}
		c := &consumer{data: newFakeStore("data", r)}
		cons[p.Name] = c
		rn := New(set, Deps{Records: newFakeStore("records", r), Data: c.data, Bus: em.conn.Bus(), Logger: newLogger(em.logs)})
		h := rn.BusHandler(p)
		cctx, ccancel := context.WithCancel(ctx)
		c.cancel = ccancel
		err := em.conn.Bus().Consume(cctx, bus.ConsumerSpec{Name: p.Name, Subject: p.Subject, AckWait: time.Second, MaxDeliver: 3},
			func(ctx context.Context, m bus.Message) error {
				c.mu.Lock()
				c.times = append(c.times, time.Now())
				c.seqs = append(c.seqs, m.Seq())
				c.mu.Unlock()
				return h(ctx, m)
			})
		if err != nil {
			t.Fatal(err)
		}
	}
	cons["blocked"].data.block = true
	cons["order"].data.delay = 200 * time.Millisecond
	seqOf := map[string]uint64{}
	publish := func(name, payload string) uint64 {
		t.Helper()
		seq, err := em.conn.Bus().Publish(ctx, "aegis."+name, fmt.Sprintf("test:%s:%d", name, time.Now().UnixNano()), []byte(payload))
		if err != nil {
			t.Fatal(err)
		}
		seqOf[name] = seq
		return seq
	}
	publish("parse", `{}x`)
	publish("bare", `{"req":true,"ok":true}x`)
	publish("req", `{"req":false,"ok":true}`)
	publish("ok", `{"req":true,"ok":true}`)
	publish("step", `{"req":true,"ok":false}`)
	publish("blocked", `{"req":true,"ok":true}`)
	var order []uint64
	for i := 0; i < 3; i++ {
		order = append(order, publish("order", `{"req":true,"ok":true}`))
	}

	// The blocked run waits on its read; the stop of its consumer context
	// ends it (well inside the 5 s store bound).
	waitFor(t, 5*time.Second, "the blocked read", func() bool { return len(cons["blocked"].data.r.events()) == 1 })
	cons["blocked"].cancel()

	abandoned := func(name, text string) string {
		return fmt.Sprintf(`"level":"ERROR","msg":"message abandoned","consumer":%q,"seq":%d,"delivery":3,"error":%q}`, name, seqOf[name], text)
	}
	failed := func(name string, delivery int, text string) string {
		return fmt.Sprintf(`"level":"WARN","msg":"handler failed, message will be redelivered","consumer":%q,"seq":%d,"delivery":%d,"error":%q}`, name, seqOf[name], delivery, text)
	}
	texts := map[string]string{
		"parse": "bt: payload: invalid character 'x' after top-level value",
		"bare":  "invalid character 'x' after top-level value",
		"req":   "bt: require failed",
		"step":  "bt: not ok",
	}
	waitFor(t, 20*time.Second, "the abandon lines", func() bool {
		for n, text := range texts {
			if !strings.Contains(em.logs.String(), abandoned(n, text)) {
				return false
			}
		}
		return true
	})
	logs := em.logs.String()
	for n, text := range texts {
		for d := 1; d <= 2; d++ {
			if !strings.Contains(logs, failed(n, d, text)) {
				t.Errorf("no failure line %s", failed(n, d, text))
			}
		}
		if strings.Contains(logs, failed(n, 3, text)) {
			t.Errorf("%s: the third failure is not terminated", n)
		}
		c := cons[n]
		c.mu.Lock()
		if len(c.times) != 3 {
			t.Errorf("%s: %d deliveries", n, len(c.times))
		}
		c.mu.Unlock()
		// No nak: each redelivery comes only after the ack wait. Measured on
		// the server's clock: the first delivery is sent no earlier
		// than the message is stored, and without a nak each of the two
		// redeliveries waits a full ack wait (1 s) after the previous send,
		// so the third send is at least 2 s after the store. A nak makes the
		// server redeliver at once, whatever the load of the test process.
		stored, sent, delivered := em.serverDeliveries(t, n, seqOf[n])
		if delivered != 3 {
			t.Errorf("%s: the server sent %d deliveries", n, delivered)
		}
		if gap := sent.Sub(stored); gap < 1900*time.Millisecond {
			t.Errorf("%s: third delivery sent %s after the store: redelivered before the ack wait (nak)", n, gap)
		}
	}
	// No nak at all, also none with a delay: the server publishes an
	// advisory for every nak, and none was stored.
	if n := em.naks(t); n != 0 {
		t.Errorf("the server saw %d naks", n)
	}
	// The payload is parsed and require runs before the first step.
	for _, n := range []string{"parse", "bare", "req"} {
		if ev := cons[n].data.r.events(); len(ev) != 0 {
			t.Errorf("%s: a step ran: %v", n, ev)
		}
	}
	if ev := cons["step"].data.r.events(); len(ev) != 3 {
		t.Errorf("step: reads %v", ev)
	}
	// A success acks: one delivery, no failure line.
	c := cons["ok"]
	c.mu.Lock()
	if len(c.times) != 1 {
		t.Errorf("ok: %d deliveries", len(c.times))
	}
	c.mu.Unlock()
	if strings.Contains(logs, `"consumer":"ok"`+`,"seq"`) {
		t.Errorf("a line for the successful run: %s", logs)
	}
	var info struct {
		NumAckPending int `json:"num_ack_pending"`
		AckFloor      struct {
			StreamSeq uint64 `json:"stream_seq"`
		} `json:"ack_floor"`
	}
	if err := em.srv.JS("CONSUMER.INFO."+streamName+".ok", nil, &info); err != nil {
		t.Fatal(err)
	}
	if info.NumAckPending != 0 || info.AckFloor.StreamSeq != seqOf["ok"] {
		t.Errorf("ok consumer %+v, want acked %d", info, seqOf["ok"])
	}
	// One message at a time per procedure, in order.
	waitFor(t, 10*time.Second, "the ordered reads", func() bool { return len(cons["order"].data.r.events()) == 3 })
	want := []string{}
	for _, s := range order {
		want = append(want, fmt.Sprintf("get data k%d", s))
	}
	if got := cons["order"].data.r.events(); strings.Join(got, "|") != strings.Join(want, "|") {
		t.Errorf("order %v, want %v", got, want)
	}
	cons["order"].data.mu.Lock()
	if cons["order"].data.maxActive != 1 {
		t.Errorf("%d runs at once", cons["order"].data.maxActive)
	}
	cons["order"].data.mu.Unlock()
	// A stop of the consumer context ends the blocked run with no failure line.
	if strings.Contains(em.logs.String(), `"consumer":"blocked","seq"`) {
		t.Errorf("a failure line after the stop: %s", em.logs.String())
	}
}
