package effectrt

import (
	"context"
	"strings"
	"testing"
)

func fanoutDefinition(t *testing.T, keys string) string {
	t.Helper()
	text := rootYAML(`  start: '{"state":"working","data":{"seen":1}}'
  signal: '{"state":"working","data":{"seen":data.seen+1}}'`)
	return strings.Replace(text,
		"  - {subject: aegis.ticket.closed, key: 'data.ticket'}",
		"  - {subject: aegis.ticket.closed, keys: '"+keys+"'}", 1)
}

func TestSignalKeysDeclaration(t *testing.T) {
	valid := fanoutDefinition(t, `["A", "B"]`)
	if _, err := ParseDefinition([]byte(valid), "signal-keys.yaml"); err != nil {
		t.Fatalf("signals.keys was rejected: %v", err)
	}
	cases := map[string]struct{ text, want string }{
		"key and keys": {strings.Replace(valid, "keys: '[\"A\", \"B\"]'", "key: 'data.ticket', keys: '[\"A\", \"B\"]'", 1), "exactly one of key or keys"},
		"neither":      {strings.Replace(valid, ", keys: '[\"A\", \"B\"]'", "", 1), "exactly one of key or keys"},
		"start keys": {strings.Replace(valid,
			"start: [{subject: aegis.ticket, key: 'data.ticket'}]",
			"start: [{subject: aegis.ticket, keys: '[data.ticket]'}]", 1), "must declare key"},
		// F-908: the start guard rejects keys even next to a key.
		"start key and keys": {strings.Replace(valid,
			"start: [{subject: aegis.ticket, key: 'data.ticket'}]",
			"start: [{subject: aegis.ticket, key: 'data.ticket', keys: '[data.ticket]'}]", 1), "must not declare keys"},
	}
	for name, testCase := range cases {
		t.Run(name, func(t *testing.T) {
			if testCase.text == valid {
				t.Fatal("the case patch did not apply")
			}
			_, err := ParseDefinition([]byte(testCase.text), name+".yaml")
			if err == nil || !strings.Contains(err.Error(), testCase.want) {
				t.Fatalf("invalid trigger declaration = %v, want an error containing %q", err, testCase.want)
			}
		})
	}
}

func TestSignalKeysFanout(t *testing.T) {
	t.Run("distinct nonempty keys in expression order", func(t *testing.T) {
		r := newRig(t, fanoutDefinition(t, `["A", "B", "", "A", "C"]`))
		for _, key := range []string{"A", "B", "C"} {
			startEvent(t, r.engine, key, "start-"+key, nil)
		}
		if err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.ticket.closed", Data: []byte(`{"ticket":"ignored"}`), MsgID: "fanout-1", Seq: 10}); err != nil {
			t.Fatal(err)
		}
		for _, key := range []string{"A", "B", "C"} {
			if got := currentRecord(t, r, key).Data["seen"]; got != int64(2) {
				t.Fatalf("record %s seen = %#v, want two transitions", key, got)
			}
		}
	})

	t.Run("empty result is acknowledged without a recipient", func(t *testing.T) {
		r := newRig(t, fanoutDefinition(t, `["", ""]`))
		startEvent(t, r.engine, "A", "start-A", nil)
		if err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.ticket.closed", Data: []byte(`{}`), MsgID: "fanout-empty", Seq: 10}); err != nil {
			t.Fatal(err)
		}
		if got := currentRecord(t, r, "A").Data["seen"]; got != int64(1) {
			t.Fatalf("empty fanout reached record A: seen = %#v", got)
		}
	})

	t.Run("non-list and non-string results require redelivery", func(t *testing.T) {
		for _, expression := range []string{`"A"`, `["A", 1]`} {
			r := newRig(t, fanoutDefinition(t, expression))
			startEvent(t, r.engine, "A", "start-A", nil)
			err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.ticket.closed", Data: []byte(`{}`), MsgID: "fanout-invalid", Seq: 10})
			if err == nil {
				t.Fatalf("keys expression %s was accepted", expression)
			}
			if got := currentRecord(t, r, "A").Data["seen"]; got != int64(1) {
				t.Fatalf("invalid fanout partly applied: seen = %#v", got)
			}
		}
	})
}
