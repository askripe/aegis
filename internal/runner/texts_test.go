package runner

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testyt"
	"github.com/askripe/aegis/internal/ticket"
)

// textCase is one failure point of an active procedure with its exact expected
// error text.
type textCase struct {
	name, proc, payload string
	prep                func(e *env)
	text                string
}

const (
	linkingPayload = `{"record":"N1","alert":0}`
	closurePayload = `{"issue":"T1","resolved":true}`
)

var ticketPayload = `{"link":"` + linkKey + `","record":"N1","alert":0}`

// The default state of each procedure: the run succeeds without a change.
func prepLinking(e *env) { e.records.set(recordKey, goodRecord) }

func prepTicket(e *env) {
	e.records.set(recordKey, goodRecord)
	e.data.set(linkKey, `{"state":"open","episode":"7"}`)
}

func prepTicketT1(e *env) {
	e.records.set(recordKey, goodRecord)
	e.data.set(linkKey, openLinkT1)
}

func prepClosure(e *env) {
	e.data.set("ticket.T1", `{"link":"`+linkKey+`"}`)
	e.data.set(linkKey, openLinkT1)
}

// then runs the default prep, then more.
func then(base func(*env), more func(*env)) func(*env) {
	return func(e *env) { base(e); more(e) }
}

func record(v string) func(*env) { return func(e *env) { e.records.set(recordKey, v) } }
func link(v string) func(*env)   { return func(e *env) { e.data.set(linkKey, v) } }

// textCases cover every failure point of the active linking, ticket, and
// closure procedures; YouTrack calls preserve the adapter's error text.
// See openspec/specs/procedure-runtime/spec.md, PRC-20.
func textCases() []textCase {
	unmarshal := func(kind string) string {
		return "json: cannot unmarshal " + kind + " into Go value of type map[string]json.RawMessage"
	}
	cs := []textCase{}
	// Payload checks of linking (linker.go:256-286) and ticket (ticket.go:328-362).
	for _, p := range []struct{ proc, prefix, base, extra, sizeText string }{
		{"linking", "linker: ", `"record":"N1","alert":`, "", "payload is not a MOD-15 object"},
		{"ticket", "ticket: ", `"link":"` + linkKey + `","record":"N1","alert":`, "", "payload is not an LNK-9 object"},
	} {
		prep := prepLinking
		if p.proc == "ticket" {
			prep = prepTicket
		}
		add := func(name, payload, text string) {
			cs = append(cs, textCase{p.proc + ": " + name, p.proc, payload, prep, p.prefix + text})
		}
		add("payload not JSON", `{"record":`, "payload: unexpected end of JSON input")
		add("payload data after the value", `{}x`, "payload: invalid character 'x' after top-level value")
		add("payload array", `[1]`, "payload: "+unmarshal("array"))
		add("payload string", `"s"`, "payload: "+unmarshal("string"))
		add("payload number", `5`, "payload: "+unmarshal("number"))
		add("payload float", `1.5`, "payload: "+unmarshal("number"))
		add("payload bool", `true`, "payload: "+unmarshal("bool"))
		if p.proc == "ticket" {
			add("payload null", `null`, "payload link is not a string")
			add("payload link absent", `{"record":"N1","alert":0}`, "payload link is not a string")
			add("payload link not a string", `{"link":1,"record":"N1","alert":0}`, "payload link is not a string")
			add("payload record absent", `{"link":"l","alert":0}`, "payload record is not a string")
			add("payload record not a string", `{"link":"l","record":1,"alert":0}`, "payload record is not a string")
			add("payload alert absent", `{"link":"l","record":"N1"}`, "payload has no alert")
			add("payload extra key", `{"link":"l","record":"N1","alert":0,"x":1}`, p.sizeText)
		} else {
			add("payload null", `null`, "payload record is not a string")
			add("payload record absent", `{"alert":0}`, "payload record is not a string")
			add("payload record not a string", `{"record":null,"alert":0}`, "payload record is not a string")
			add("payload alert absent", `{"record":"N1"}`, "payload has no alert")
			add("payload extra key", `{"record":"N1","alert":0,"x":1}`, p.sizeText)
		}
		add("payload alert string", `{`+p.base+`"0"}`, "payload alert is not a number")
		add("payload alert bool", `{`+p.base+`true}`, "payload alert is not a number")
		add("payload alert null", `{`+p.base+`null}`, "payload alert  is not an integer")
		add("payload alert 1.5", `{`+p.base+`1.5}`, "payload alert 1.5 is not an integer")
		add("payload alert 1.0 with spaces", `{`+p.base+` 1.0 }`, "payload alert 1.0 is not an integer")
		add("payload alert 2e0", `{`+p.base+`2e0}`, "payload alert 2e0 is not an integer")
		add("payload alert over int64", `{`+p.base+`9223372036854775808}`, "payload alert 9223372036854775808 is not an integer")
		add("payload alert negative", `{`+p.base+`-1}`, "payload alert -1 is negative")
	}
	// The record (linker.go:129-139, :293-339; ticket.go:135-141, :366-406).
	for _, p := range []struct{ proc, prefix, payload string }{
		{"linking", "linker: ", linkingPayload},
		{"ticket", "ticket: ", ticketPayload},
	} {
		prep := prepLinking
		if p.proc == "ticket" {
			prep = prepTicket
		}
		add := func(name string, more func(*env), text string) {
			cs = append(cs, textCase{p.proc + ": " + name, p.proc, p.payload, then(prep, more), p.prefix + text})
		}
		add("record absent", func(e *env) { delete(e.records.m, recordKey) }, "read N1: store: key not found")
		add("record read fails", func(e *env) { e.records.err["get N1"] = errBoom }, "read N1: boom")
		add("record not JSON", record(`x`), "record value: invalid character 'x' looking for beginning of value")
		add("record data after the value", record(`{}x`), "record value: invalid character 'x' after top-level value")
		add("record array", record(`[1]`), "record value: "+unmarshal("array"))
		add("record string", record(`"s"`), "record value: "+unmarshal("string"))
		add("record null", record(`null`), "record value has no body")
		add("record without body", record(`{}`), "record value has no body")
		add("record body not an object", record(`{"body":[1]}`), "record body is not an object")
		add("record body null", record(`{"body":null}`), "record body has no alerts")
		add("record without alerts", record(`{"body":{}}`), "record body has no alerts")
		add("record alerts not an array", record(`{"body":{"alerts":{}}}`), "record alerts is not an array")
		add("record alerts null", record(`{"body":{"alerts":null}}`), "record has no alert 0")
		add("record without the alert", record(`{"body":{"alerts":[]}}`), "record has no alert 0")
		add("alert not an object", record(alertRecord(`1`)), "alert 0 is not an object")
		if p.proc == "ticket" {
			add("alert null", record(alertRecord(`null`)), "alert 0 is not an object")
		} else {
			add("alert null", record(alertRecord(`null`)), "alert 0 has no string status")
			add("alert without status", record(alertRecord(`{"labels":{"alertname":"Disk"}}`)), "alert 0 has no string status")
			add("alert status not a string", record(alertRecord(`{"status":1,"labels":{"alertname":"Disk"}}`)), "alert 0 has no string status")
			add("alert without labels", record(alertRecord(`{"status":"firing"}`)), "alert 0 has no labels")
			add("alert labels not an object", record(alertRecord(`{"status":"firing","labels":[]}`)), "alert 0 labels is not an object")
			add("alert labels null", record(alertRecord(`{"status":"firing","labels":null}`)), "alert 0 has no string alertname")
			add("alert without alertname", record(alertRecord(`{"status":"firing","labels":{}}`)), "alert 0 has no string alertname")
		}
	}
	// The link of linking (linker.go:148-232, :341-358).
	lk := func(name string, more func(*env), text string) {
		cs = append(cs, textCase{"linking: " + name, "linking", linkingPayload, then(prepLinking, more), "linker: " + text})
	}
	member := "member." + hash(alertName) + ".5.N1.0"
	lk("link read fails", func(e *env) { e.data.err["get "+linkKey] = errBoom }, "read "+linkKey+": boom")
	lk("link not JSON", link(`x`), "link value: invalid character 'x' looking for beginning of value")
	lk("link array", link(`[1]`), "link value: "+unmarshal("array"))
	lk("link null", link(`null`), "link value has no string state")
	lk("link without state", link(`{}`), "link value has no string state")
	lk("link state not a string", link(`{"state":1}`), "link value has no string state")
	lk("open link without episode", link(`{"state":"open"}`), "open link has no string episode")
	lk("link create fails", func(e *env) { e.data.err["create "+linkKey] = errBoom }, "create "+linkKey+": boom")
	lk("link put fails", then(link(`{"state":"closed","episode":"3"}`), func(e *env) { e.data.err["put "+linkKey] = errBoom }), "put "+linkKey+": boom")
	lk("member create fails", func(e *env) { e.data.err["create "+member] = errBoom }, "create "+member+": boom")
	lk("publish fails", func(e *env) { e.bus.err = errBoom }, "publish on aegis.link: boom")
	// The link and the YouTrack calls of ticket (ticket.go:120-303, :410-483).
	none := func(*env) {}
	tk := func(name string, base, more func(*env), text string) {
		cs = append(cs, textCase{"ticket: " + name, "ticket", ticketPayload, then(base, more), "ticket: " + text})
	}
	tk("link read fails", prepTicket, func(e *env) { e.data.err["get "+linkKey] = errBoom }, "read "+linkKey+": boom")
	tk("link absent", prepTicket, func(e *env) { delete(e.data.m, linkKey) }, "link "+linkKey+" not found")
	tk("link not JSON", prepTicket, link(`x`), "link value: invalid character 'x' looking for beginning of value")
	tk("link array", prepTicket, link(`[1]`), "link value: "+unmarshal("array"))
	tk("link null", prepTicket, link(`null`), "link value has no string state")
	tk("link without state", prepTicket, link(`{"episode":"7"}`), "link value has no string state")
	tk("open link without episode", prepTicket, link(`{"state":"open"}`), "open link has no string episode")
	tk("open link ticket not a string", prepTicket, link(`{"state":"open","ticket":1,"episode":"7"}`), "open link has a ticket that is not a string")
	ca := func(alert string) func(*env) { return record(alertRecord(alert)) }
	tk("create: alert without status", prepTicket, ca(`{"labels":{"alertname":"Disk"},"startsAt":"s"}`), "alert has no string status")
	tk("create: alert without labels", prepTicket, ca(`{"status":"firing","startsAt":"s"}`), "alert has no labels")
	tk("create: alert labels not an object", prepTicket, ca(`{"status":"firing","labels":"x","startsAt":"s"}`), "alert labels is not an object")
	tk("create: alert without alertname", prepTicket, ca(`{"status":"firing","labels":{},"startsAt":"s"}`), "alert has no string alertname")
	tk("create: alert without startsAt", prepTicket, ca(`{"status":"firing","labels":{"alertname":"Disk"}}`), "alert has no string startsAt")
	tk("create: body without externalURL", prepTicket, record(recordWith(`{"alerts":[{"status":"firing","labels":{"alertname":"Disk"},"startsAt":"s"}]}`)), "record body has no string externalURL")
	tk("create: index write fails", prepTicket, func(e *env) { e.data.err["create ticket.SRE-1"] = errBoom }, "create ticket.SRE-1: boom")
	tk("create: link write fails", prepTicket, func(e *env) { e.data.err["put "+linkKey] = errBoom }, "put "+linkKey+": boom")
	tk("comment: alert without status", prepTicketT1, ca(`{"labels":{"alertname":"Disk"},"startsAt":"s"}`), "alert has no string status")
	tk("comment: alert without labels", prepTicketT1, ca(`{"status":"firing","startsAt":"s"}`), "alert has no labels")
	tk("comment: alert labels not an object", prepTicketT1, ca(`{"status":"firing","labels":"x","startsAt":"s"}`), "alert labels is not an object")
	tk("comment: alert without alertname", prepTicketT1, ca(`{"status":"firing","labels":{},"startsAt":"s"}`), "alert has no string alertname")
	tk("comment: alert without startsAt", prepTicketT1, ca(`{"status":"firing","labels":{"alertname":"Disk"}}`), "alert has no string startsAt")
	tk("closure: publish fails", prepTicketT1, func(e *env) { e.yt.resolved = true; e.bus.err = errBoom }, "publish the closure event: boom")
	// The YouTrack call failures run the real client of internal/ticket on
	// internal/testyt answering 500 on one path; the expected texts are the
	// literal wording of the client ("ticket: %s %s: HTTP %d"), not from an
	// injected error.
	for _, y := range []struct{ name, path, text string }{
		{"resolve fails", "/api/admin/projects/SRE?fields=id", "ticket: GET /api/admin/projects/SRE?fields=id: HTTP 500"},
		{"create fails", "/api/issues?fields=idReadable", "ticket: POST /api/issues?fields=idReadable: HTTP 500"},
		{"poll fails", "/api/issues/T1?fields=resolved", "ticket: GET /api/issues/T1?fields=resolved: HTTP 500"},
		{"comment fails", "/api/issues/T1/comments", "ticket: POST /api/issues/T1/comments: HTTP 500"},
	} {
		base := prepTicket
		if strings.Contains(y.path, "T1") {
			base = prepTicketT1
		}
		y := y
		cs = append(cs, textCase{"ticket: " + y.name, "ticket", ticketPayload,
			then(base, func(e *env) { realYouTrack(e, y.path) }), y.text})
	}
	// closure (closure.go:55-141).
	cl := func(name, payload string, more func(*env), text string) {
		cs = append(cs, textCase{"closure: " + name, "closure", payload, then(prepClosure, more), "closure: " + text})
	}
	idx := func(v string) func(*env) { return func(e *env) { e.data.set("ticket.T1", v) } }
	cl("payload not JSON", `{"issue":`, none, "payload is not a JSON object")
	cl("payload array", `[1]`, none, "payload is not a JSON object")
	cl("payload null", `null`, none, "payload is not a JSON object")
	cl("payload string", `"x"`, none, "payload is not a JSON object")
	cl("payload issue absent", `{"resolved":true}`, none, "payload issue is not a string")
	cl("payload issue not a string", `{"resolved":true,"issue":1}`, none, "payload issue is not a string")
	cl("index read fails", closurePayload, func(e *env) { e.data.err["get ticket.T1"] = errBoom }, "read the index: boom")
	cl("index not JSON", closurePayload, idx(`x`), "index value is not a JSON object")
	cl("index array", closurePayload, idx(`[1]`), "index value is not a JSON object")
	cl("index null", closurePayload, idx(`null`), "index value is not a JSON object")
	cl("index without link", closurePayload, idx(`{}`), "index value has no string link")
	cl("index link not a string", closurePayload, idx(`{"link":1}`), "index value has no string link")
	cl("link read fails", closurePayload, func(e *env) { e.data.err["get "+linkKey] = errBoom }, "read the link: boom")
	cl("link not JSON", closurePayload, link(`x`), "link value is not a JSON object")
	cl("link array", closurePayload, link(`[1]`), "link value is not a JSON object")
	cl("link null", closurePayload, link(`null`), "link value is not a JSON object")
	cl("link without state", closurePayload, link(`{}`), "link value has no string state")
	cl("open link without episode", closurePayload, link(`{"state":"open","ticket":"T1"}`), "open link has no string episode")
	cl("open link ticket not a string", closurePayload, link(`{"state":"open","ticket":1,"episode":"7"}`), "open link has a ticket that is not a string")
	cl("link write fails", closurePayload, func(e *env) { e.data.err["put "+linkKey] = errBoom }, "put the closed link: boom")
	return cs
}

// TestProcedureErrorTexts verifies the exact error text at each failure point
// of the four active procedures.
// See openspec/specs/procedure-runtime/spec.md, PRC-20.
func TestProcedureErrorTexts(t *testing.T) {
	set := loadNow(t)
	for _, c := range textCases() {
		e := newEnv(t, set)
		c.prep(e)
		_, err := e.run(c.proc, c.payload, 5)
		wantErr(t, c.name, err, c.text)
		if strings.HasSuffix(c.text, ": boom") && !errors.Is(err, errBoom) {
			t.Errorf("%s: the cause is lost", c.name)
		}
		if strings.HasPrefix(c.name, "ticket: comment: alert") && len(e.yt.comments) != 0 {
			t.Errorf("%s: a comment was posted: %v", c.name, e.yt.comments)
		}
		if c.name == c.proc+": record absent" && !errors.Is(err, store.ErrNotFound) {
			t.Errorf("%s: not ErrNotFound", c.name)
		}
	}
	// Each InProgress failure.
	for _, c := range inProgressCases() {
		for k, text := range c.texts {
			e := newEnv(t, set)
			c.prep(e)
			m := &fakeMsg{r: e.r, data: []byte(c.payload), seq: 5, failAt: k + 1, failErr: errBoom}
			wantErr(t, c.name, e.rn.RunBus(t.Context(), e.proc(c.proc), m), text)
		}
	}
	// The listener's publish failure: no prefix (youtrack.go:92, :96).
	e := newEnv(t, set)
	e.bus.err = errBoom
	srv := httptest.NewServer(e.rn.HTTPHandler(e.proc("youtrack")))
	defer srv.Close()
	resp, err := http.Post(srv.URL, "application/json", strings.NewReader(closurePayload))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 500 {
		t.Errorf("status %d", resp.StatusCode)
	}
	if l := e.logs.String(); l != `{"level":"WARN","msg":"webhook refused","status":500,"error":"publish: boom"}` {
		t.Errorf("line %s", l)
	}
}

// realYouTrack puts the real YouTrack client of internal/ticket in e's
// runner, on an internal/testyt server that answers every call of the
// ticket procedure and 500 on failPath.
func realYouTrack(e *env, failPath string) {
	yt := testyt.Start(e.t)
	yt.Set("/api/admin/projects/SRE?fields=id", testyt.Answer{Body: `{"id":"0-7"}`})
	yt.Set("/api/issues?fields=idReadable", testyt.Answer{Body: `{"idReadable":"SRE-1"}`})
	yt.Set("/api/issues/T1?fields=resolved", testyt.Answer{Body: `{"resolved":null}`})
	yt.Set(failPath, testyt.Answer{Status: 500})
	e.rn = New(e.set, Deps{Records: e.records, Data: e.data, Bus: e.bus,
		YouTrack: ticket.Export(ticket.NewClient(yt.URL(), "yt-token-not-secret")), Logger: newLogger(e.logs)})
}
