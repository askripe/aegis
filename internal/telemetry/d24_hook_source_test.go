package telemetry

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

// TestOBS9_D24_HookSourceMetadataRoundTrip checks that the durable metadata
// copies Aegis-Hook-Source exactly where it copies Aegis-Hook-At (D-24).
func TestOBS9_D24_HookSourceMetadataRoundTrip(t *testing.T) {
	if _, ok := HookSource(context.Background()); ok {
		t.Fatal("an unmarked context carries no hook source")
	}
	if _, ok := HookSource(WithHookSource(context.Background(), "")); ok {
		t.Fatal("an empty source must not mark the context")
	}
	ctx := WithHookSource(WithHookAccepted(context.Background(), time.UnixMilli(1_800_000_000_123)), "youtrack")
	metadata := Capture(ctx)
	if metadata.HookSource != "youtrack" || metadata.HookAtMS != 1_800_000_000_123 {
		t.Fatalf("captured metadata = %+v", metadata)
	}
	encoded, err := json.Marshal(metadata)
	if err != nil {
		t.Fatal(err)
	}
	var stored Metadata
	if err := json.Unmarshal(encoded, &stored); err != nil {
		t.Fatal(err)
	}
	headers := stored.Headers()
	if headers[HookSourceHeader] != "youtrack" || headers[HookAtHeader] != "1800000000123" {
		t.Fatalf("deferred headers = %v", headers)
	}
	restored := Restore(context.Background(), stored)
	if source, ok := HookSource(restored); !ok || source != "youtrack" {
		t.Fatalf("restored source = %q, %v", source, ok)
	}
	wire := nats.Header{}
	for key, value := range headers {
		wire.Set(key, value)
	}
	if got := MetadataFromHeaders(wire); got.HookSource != "youtrack" || got.HookAtMS != 1_800_000_000_123 {
		t.Fatalf("metadata from headers = %+v", got)
	}
	if got := (Metadata{HookAtMS: 1}).Headers(); got[HookSourceHeader] != "" {
		t.Fatalf("a missing source must not produce a header: %v", got)
	}
	if got := Capture(context.Background()); got.HookSource != "" {
		t.Fatalf("capture outside a hook path = %+v", got)
	}
}
