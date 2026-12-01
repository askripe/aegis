package runner

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
)

// parse1e400 is the parse text of a number outside the float range.
const parse1e400 = "json: cannot unmarshal number 1e400 into Go value of type float64"

// TestNumberOutOfRange verifies the documented numeric-range rejection on each input.
// See openspec/specs/procedure-runtime/spec.md, PRC-6 and PRC-8.
func TestNumberOutOfRange(t *testing.T) {
	set := loadNow(t)
	for _, c := range []textCase{
		{"linking payload", "linking", `{"record":"N1","alert":0,"n":1e400}`, prepLinking, "linker: payload: " + parse1e400},
		{"linking payload alert", "linking", `{"record":"N1","alert":1e400}`, prepLinking, "linker: payload: " + parse1e400},
		{"ticket payload", "ticket", `{"link":"` + linkKey + `","record":"N1","alert":0,"n":1e400}`, prepTicket, "ticket: payload: " + parse1e400},
		{"closure payload", "closure", `{"resolved":true,"issue":"T1","n":1e400}`, prepClosure, "closure: payload is not a JSON object"},
		{"linking record", "linking", linkingPayload, then(prepLinking, record(alertRecord(`{"status":"firing","labels":{"alertname":"Disk"},"n":1e400}`))), "linker: record value: " + parse1e400},
		{"linking link", "linking", linkingPayload, then(prepLinking, link(`{"state":"open","episode":"7","n":1e400}`)), "linker: link value: " + parse1e400},
		{"ticket record", "ticket", ticketPayload, then(prepTicket, record(recordWith(`{"n":1e400}`))), "ticket: record value: " + parse1e400},
		{"ticket link", "ticket", ticketPayload, then(prepTicket, link(`{"state":"open","episode":"7","n":-1e400}`)), "ticket: link value: json: cannot unmarshal number -1e400 into Go value of type float64"},
		{"closure index", "closure", closurePayload, then(prepClosure, func(e *env) { e.data.set("ticket.T1", `{"link":"`+linkKey+`","n":1e400}`) }), "closure: index value is not a JSON object"},
		{"closure link", "closure", closurePayload, then(prepClosure, link(`{"state":"open","ticket":"T1","episode":"7","n":1e400}`)), "closure: link value is not a JSON object"},
	} {
		e := newEnv(t, set)
		c.prep(e)
		before := map[string]string{}
		for k, v := range e.data.m {
			before[k] = string(v)
		}
		_, err := e.run(c.proc, c.payload, 5)
		wantErr(t, c.name, err, c.text)
		for k, v := range e.data.m {
			if before[k] != string(v) {
				t.Errorf("%s: %s written", c.name, k)
			}
		}
		if len(e.data.m) != len(before) || len(e.bus.published()) != 0 {
			t.Errorf("%s: a write or an event", c.name)
		}
	}

	t.Run("youtrack listener", func(t *testing.T) {
		e := newEnv(t, set)
		srv := httptest.NewServer(e.rn.HTTPHandler(e.proc("youtrack")))
		defer srv.Close()
		resp, err := http.Post(srv.URL+"/v1/youtrack", "application/json", strings.NewReader(`{"issue":"T1","resolved":true,"n":1e400}`))
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != 400 || string(body) != "Bad Request\n" {
			t.Errorf("answer %d %q", resp.StatusCode, body)
		}
		if l := e.logs.String(); l != `{"level":"WARN","msg":"webhook refused","status":400,"error":"`+parse1e400+`"}` {
			t.Errorf("line %s", l)
		}
		if len(e.bus.published()) != 0 {
			t.Errorf("published")
		}
	})

	// The active linking and ticket procedures on the embedded server with
	// MaxDeliver 3: abandoned after the last delivery, no key written in
	// either bucket, and no event is published.
	for _, c := range []struct{ name, subject, payload, text string }{
		{"linking", "aegis.alert", `{"record":"N1","alert":1e400}`, "linker: payload: " + parse1e400},
		{"ticket", "aegis.link", `{"link":"` + linkKey + `","record":"N1","alert":0,"n":1e400}`, "ticket: payload: " + parse1e400},
	} {
		t.Run(c.name+" abandoned with no write", func(t *testing.T) {
			em := startEmbedded(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if _, err := em.conn.Records().Put(ctx, recordKey, []byte(goodRecord)); err != nil {
				t.Fatal(err)
			}
			if c.name == "ticket" {
				if _, err := em.conn.Data().Put(ctx, linkKey, []byte(`{"state":"open","episode":"7"}`)); err != nil {
					t.Fatal(err)
				}
			}
			before := map[string]uint64{}
			for _, s := range []string{"KV_" + dataBucket, "KV_" + recordsBucket} {
				before[s] = streamLastSeq(t, em, s)
			}
			rn := New(set, Deps{Records: em.conn.Records(), Data: em.conn.Data(), Bus: em.conn.Bus(), Logger: newLogger(em.logs), Outbox: newFakeOutbox()})
			p := set.Procedure(c.name)
			if err := em.conn.Bus().Consume(ctx, bus.ConsumerSpec{Name: p.Name, Subject: p.Subject, AckWait: time.Second, MaxDeliver: 3}, rn.BusHandler(p)); err != nil {
				t.Fatal(err)
			}
			seq, err := em.conn.Bus().Publish(ctx, c.subject, "test:1", []byte(c.payload))
			if err != nil {
				t.Fatal(err)
			}
			line := fmt.Sprintf(`"msg":"message abandoned","consumer":%q,"seq":%d,"delivery":3,"error":%q}`, c.name, seq, c.text)
			waitFor(t, 15*time.Second, "the abandon line", func() bool { return strings.Contains(em.logs.String(), line) })
			for s, n := range before {
				if got := streamLastSeq(t, em, s); got != n {
					t.Errorf("%s: last seq %d, want %d (a key was written)", s, got, n)
				}
			}
			if got := streamLastSeq(t, em, streamName); got != seq {
				t.Errorf("stream last seq %d, want %d (an event was published)", got, seq)
			}
		})
	}

	t.Run("closure abandoned with no write", func(t *testing.T) {
		em := startEmbedded(t)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		data := em.conn.Data()
		if _, err := data.Put(ctx, "ticket.T1", []byte(`{"link":"`+linkKey+`"}`)); err != nil {
			t.Fatal(err)
		}
		if _, err := data.Put(ctx, linkKey, []byte(openLinkT1)); err != nil {
			t.Fatal(err)
		}
		rn := New(set, Deps{Records: em.conn.Records(), Data: data, Bus: em.conn.Bus(), Logger: newLogger(em.logs), Outbox: newFakeOutbox()})
		p := set.Procedure("closure")
		if err := em.conn.Bus().Consume(ctx, bus.ConsumerSpec{Name: p.Name, Subject: p.Subject, AckWait: time.Second, MaxDeliver: 3}, rn.BusHandler(p)); err != nil {
			t.Fatal(err)
		}
		seq, err := em.conn.Bus().Publish(ctx, "aegis.youtrack", "test:1", []byte(`{"resolved":true,"issue":"T1","n":1e400}`))
		if err != nil {
			t.Fatal(err)
		}
		line := fmt.Sprintf(`"msg":"message abandoned","consumer":"closure","seq":%d,"delivery":3,"error":"closure: payload is not a JSON object"}`, seq)
		waitFor(t, 15*time.Second, "the abandon line", func() bool { return strings.Contains(em.logs.String(), line) })
		v, err := data.Get(ctx, linkKey)
		if err != nil || string(v.Value) != openLinkT1 {
			t.Errorf("link %s %v", v.Value, err)
		}
		if strings.Contains(em.logs.String(), "link closed") {
			t.Errorf("closed: %s", em.logs.String())
		}
	})
}

// TestProcedureEdgeResults verifies the required procedure results across edge paths.
// See openspec/specs/procedure-runtime/spec.md, PRC-8 and PRC-20.
func TestProcedureEdgeResults(t *testing.T) {
	set := loadNow(t)
	h := hash(alertName)
	t.Run("1 written bytes", func(t *testing.T) {
		e := newEnv(t, set)
		rec := "N<1>&"
		e.records.set(rec, goodRecord)
		if _, err := e.run("linking", `{"record":"N<1>&","alert":0}`, 7); err != nil {
			t.Fatal(err)
		}
		// Literals preserve the JSON encoding of link values, including escaped
		// angle brackets and ampersands.
		want := map[string]string{
			linkKey:                      `{"state":"open","episode":"7"}`,
			"member." + h + ".7.N<1>&.0": `{"link":"` + linkKey + `","episode":"7","record":"N\u003c1\u003e\u0026","alert":0}`,
		}
		for k, v := range want {
			if got, _ := e.data.value(k); got != v {
				t.Errorf("%s = %s, want %s", k, got, v)
			}
		}
		ev := pub{"aegis.link", "linking:7", `{"link":"` + linkKey + `","record":"N\u003c1\u003e\u0026","alert":0}`}
		if p := e.bus.published(); len(p) != 1 || p[0] != ev {
			t.Errorf("event %+v", p)
		}
		// ticket: index and link (ticket.go:102-111), then the closure event (:284-287).
		if _, err := e.run("ticket", ev.data, 8); err != nil {
			t.Fatal(err)
		}
		if got, _ := e.data.value("ticket.OPS-1"); got != `{"link":"`+linkKey+`"}` {
			t.Errorf("index %s", got)
		}
		if got, _ := e.data.value(linkKey); got != `{"state":"open","ticket":"OPS-1","episode":"7"}` {
			t.Errorf("link with ticket %s", got)
		}
		e.yt.resolved = true
		if _, err := e.run("ticket", ev.data, 9); err != nil {
			t.Fatal(err)
		}
		cev := pub{"aegis.youtrack", "ticket:9", `{"issue":"OPS-1","resolved":true}`}
		if p := e.bus.published(); len(p) != 2 || p[1] != cev {
			t.Errorf("closure event %+v", p)
		}
		// closure: the closed link (closure.go:48-52).
		if _, err := e.run("closure", cev.data, 10); err != nil {
			t.Fatal(err)
		}
		if got, _ := e.data.value(linkKey); got != `{"state":"closed","ticket":"OPS-1","episode":"7"}` {
			t.Errorf("closed link %s", got)
		}
		// linking again on the closed link: overwrite with the new episode.
		if _, err := e.run("linking", `{"record":"N<1>&","alert":0}`, 11); err != nil {
			t.Fatal(err)
		}
		if got, _ := e.data.value(linkKey); got != `{"state":"open","episode":"11"}` {
			t.Errorf("reopened link %s", got)
		}
		// youtrack: the received bytes.
		srv := httptest.NewServer(e.rn.HTTPHandler(e.proc("youtrack")))
		defer srv.Close()
		body := "{\"issue\": \"OPS-1\" ,\n\"resolved\":true}"
		resp, err := http.Post(srv.URL, "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if p := e.bus.published(); resp.StatusCode != 200 || len(p) != 4 || p[3].data != body || !strings.HasPrefix(p[3].id, "youtrack:") || len(p[3].id) != len("youtrack:")+26 {
			t.Errorf("youtrack event %d %+v", resp.StatusCode, p)
		}
	})
	t.Run("2 alert 1.0 and 1e0", func(t *testing.T) {
		for _, n := range []string{"1.0", "1e0"} {
			e := newEnv(t, set)
			prepLinking(e)
			_, err := e.run("linking", `{"record":"N1","alert":`+n+`}`, 5)
			wantErr(t, n, err, "linker: payload alert "+n+" is not an integer")
			_, err = e.run("ticket", `{"link":"`+linkKey+`","record":"N1","alert":`+n+`}`, 5)
			wantErr(t, n, err, "ticket: payload alert "+n+" is not an integer")
		}
	})
	t.Run("4 stored null", func(t *testing.T) {
		for _, c := range []textCase{
			{"record", "linking", linkingPayload, then(prepLinking, record("null")), "linker: record value has no body"},
			{"record", "ticket", ticketPayload, then(prepTicket, record("null")), "ticket: record value has no body"},
			{"link", "linking", linkingPayload, then(prepLinking, link("null")), "linker: link value has no string state"},
			{"link", "ticket", ticketPayload, then(prepTicket, link("null")), "ticket: link value has no string state"},
			{"index", "closure", closurePayload, then(prepClosure, func(e *env) { e.data.set("ticket.T1", "null") }), "closure: index value is not a JSON object"},
			{"link", "closure", closurePayload, then(prepClosure, link("null")), "closure: link value is not a JSON object"},
		} {
			e := newEnv(t, set)
			c.prep(e)
			_, err := e.run(c.proc, c.payload, 5)
			wantErr(t, c.proc+" "+c.name, err, c.text)
		}
	})
	t.Run("5 episode padded by bytes", func(t *testing.T) {
		for _, c := range []struct{ episode, summary string }{
			{"é", "test AEGIS-000000é Disk"},
			{"7", "test AEGIS-00000007 Disk"},
			{"123456789", "test AEGIS-123456789 Disk"},
		} {
			e := newEnv(t, set)
			prepTicket(e)
			e.data.set(linkKey, `{"state":"open","episode":"`+c.episode+`"}`)
			if _, err := e.run("ticket", ticketPayload, 5); err != nil {
				t.Fatal(err)
			}
			// Required summary and description.
			want := c.summary + "\n--\n" + externalU + "\n\nfiring  " + alertName + "  since " + startsAt
			if len(e.yt.created) != 1 || e.yt.created[0] != want {
				t.Errorf("created %q, want %q", e.yt.created, want)
			}
		}
	})
	t.Run("8 data after the value", func(t *testing.T) {
		for _, c := range []textCase{
			{"payload", "linking", linkingPayload + "x", prepLinking, "linker: payload: invalid character 'x' after top-level value"},
			{"payload", "ticket", ticketPayload + " x", prepTicket, "ticket: payload: invalid character 'x' after top-level value"},
			{"payload", "closure", closurePayload + "x", prepClosure, "closure: payload is not a JSON object"},
			{"record", "linking", linkingPayload, then(prepLinking, record(goodRecord+"x")), "linker: record value: invalid character 'x' after top-level value"},
			{"link", "ticket", ticketPayload, then(prepTicket, link(`{"state":"open","episode":"7"}{}`)), "ticket: link value: invalid character '{' after top-level value"},
			{"index", "closure", closurePayload, then(prepClosure, func(e *env) { e.data.set("ticket.T1", `{"link":"x"} 1`) }), "closure: index value is not a JSON object"},
		} {
			e := newEnv(t, set)
			c.prep(e)
			_, err := e.run(c.proc, c.payload, 5)
			wantErr(t, c.proc+" "+c.name, err, c.text)
		}
	})
}

// streamLastSeq returns the last sequence of the stream on em's server.
func streamLastSeq(t *testing.T, em *embedded, stream string) uint64 {
	t.Helper()
	var out struct {
		State struct {
			LastSeq uint64 `json:"last_seq"`
		} `json:"state"`
	}
	if err := em.srv.JS("STREAM.INFO."+stream, nil, &out); err != nil {
		t.Fatal(err)
	}
	return out.State.LastSeq
}
