package main

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/host"
)

type dryrunReplyTestMessage struct {
	bus.Message
	data []byte
}

func (m dryrunReplyTestMessage) Data() []byte { return bytes.Clone(m.data) }

func TestDryrunReplyMessageUsesShadowSubjectMapper(t *testing.T) {
	mapper, err := host.NewSubjectMapper(host.ShadowMode)
	if err != nil {
		t.Fatal(err)
	}
	original := []byte(`{"v":1,"kind":"command","reply_to":"aegis.res.ticket","args":{"project":"SRE"}}`)
	adapted := dryrunReplyMessage(dryrunReplyTestMessage{data: original})

	var got, want map[string]json.RawMessage
	if err := json.Unmarshal(adapted.Data(), &got); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(original, &want); err != nil {
		t.Fatal(err)
	}
	want["reply_to"], _ = json.Marshal(mapper.MustSubject("aegis.res.ticket"))
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("adapted command = %v, want %v", got, want)
	}
}

func TestDryrunReplyMessageLeavesOtherRepliesUntouched(t *testing.T) {
	for _, test := range []struct {
		name string
		data string
	}{
		{name: "non_aegis_result", data: `{"reply_to":"example.res.ticket","args":{"project":"SRE"}}`},
		{name: "already_shadow", data: `{"reply_to":"aegis.shadow.res.ticket","args":{"project":"SRE"}}`},
		{name: "missing_reply", data: `{"args":{"project":"SRE"}}`},
		{name: "malformed_json", data: `{`},
	} {
		t.Run(test.name, func(t *testing.T) {
			original := []byte(test.data)
			adapted := dryrunReplyMessage(dryrunReplyTestMessage{data: original})
			if !bytes.Equal(adapted.Data(), original) {
				t.Fatalf("adapted command = %s, want unchanged %s", adapted.Data(), original)
			}
		})
	}
}
