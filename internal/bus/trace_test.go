package bus

import (
	"context"
	"strings"
	"testing"
)

func TestIF25W3CTraceContextValidation(t *testing.T) {
	valid := "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"
	for _, tc := range []struct {
		name  string
		value string
		want  bool
	}{
		{"valid", valid, true},
		{"empty", "", false},
		{"wrong_version", "01-0123456789abcdef0123456789abcdef-0123456789abcdef-01", false},
		{"future_version_ff", "ff-0123456789abcdef0123456789abcdef-0123456789abcdef-01", false},
		{"uppercase", strings.ToUpper(valid), false},
		{"zero_trace", "00-00000000000000000000000000000000-0123456789abcdef-01", false},
		{"zero_parent", "00-0123456789abcdef0123456789abcdef-0000000000000000-01", false},
		{"short", "00-abc-def-01", false},
		{"extra_field", valid + "-extra", false},
		{"bad_flags", "00-0123456789abcdef0123456789abcdef-0123456789abcdef-zz", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := ValidTraceparent(tc.value); got != tc.want {
				t.Fatalf("ValidTraceparent(%q) = %v, want %v", tc.value, got, tc.want)
			}
		})
	}

	parent := TraceContext{Traceparent: valid, Tracestate: "one=1,two=2"}
	child := NewTraceContext(parent)
	if child.TraceID() != parent.TraceID() || child.Traceparent == parent.Traceparent || child.Tracestate != parent.Tracestate || !ValidTraceparent(child.Traceparent) {
		t.Fatalf("child = %+v, parent = %+v", child, parent)
	}
	for _, malformed := range []TraceContext{{}, {Traceparent: "garbage", Tracestate: "unrelated=1"}, {Traceparent: strings.ToUpper(valid), Tracestate: "unrelated=1"}} {
		fresh := NewTraceContext(malformed)
		if !ValidTraceparent(fresh.Traceparent) || fresh.TraceID() == "" || fresh.Tracestate != "" {
			t.Fatalf("NewTraceContext(%+v) = %+v, want valid fresh trace without state", malformed, fresh)
		}
	}
	ctx := ContextWithTrace(context.Background(), child)
	if got := TraceFromContext(ctx); got != child {
		t.Fatalf("TraceFromContext = %+v, want %+v", got, child)
	}
	if got := TraceFromContext(nil); got != (TraceContext{}) {
		t.Fatalf("TraceFromContext(nil) = %+v", got)
	}
}
