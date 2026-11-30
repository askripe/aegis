package bus

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"strings"
	"sync/atomic"
	"time"
)

// TraceContext is the W3C propagation state carried by NATS headers.
type TraceContext struct {
	Traceparent string
	Tracestate  string
}

// ValidTraceparent validates the W3C version-00 parent format, including
// all-zero identifiers, version ff, and mixed-case identifiers.
func ValidTraceparent(value string) bool {
	_, _, _, ok := parseTraceparent(value)
	return ok
}

func parseTraceparent(value string) (traceID, parentID, flags string, ok bool) {
	parts := strings.Split(value, "-")
	if len(parts) != 4 || parts[0] != "00" || len(parts[1]) != 32 || len(parts[2]) != 16 || len(parts[3]) != 2 {
		return "", "", "", false
	}
	for _, part := range parts[1:] {
		for _, r := range part {
			if !((r >= '0' && r <= '9') || (r >= 'a' && r <= 'f')) {
				return "", "", "", false
			}
		}
	}
	if strings.Trim(parts[1], "0") == "" || strings.Trim(parts[2], "0") == "" {
		return "", "", "", false
	}
	return parts[1], parts[2], parts[3], true
}

// TraceID returns the 32-character trace identifier, or an empty string for an
// invalid traceparent.
func (t TraceContext) TraceID() string {
	traceID, _, _, ok := parseTraceparent(t.Traceparent)
	if !ok {
		return ""
	}
	return traceID
}

var fallbackTraceCounter atomic.Uint64

func randomTraceBytes(size int) []byte {
	out := make([]byte, size)
	if _, err := rand.Read(out); err == nil {
		return out
	}
	// Trace continuity must not fail a bus publication if the system random
	// source is temporarily unavailable. Include time and a process-unique counter.
	seed := make([]byte, 16)
	binary.BigEndian.PutUint64(seed, uint64(time.Now().UnixNano()))
	binary.BigEndian.PutUint64(seed[8:], fallbackTraceCounter.Add(1))
	sum := sha256.Sum256(seed)
	copy(out, sum[:])
	return out
}

// NewTraceContext starts a child of a valid parent. Missing and malformed parent
// values start a new trace and drop an unrelated tracestate. No telemetry SDK is
// required, and propagation works when span export is disabled.
func NewTraceContext(parent TraceContext) TraceContext {
	traceID, _, flags, ok := parseTraceparent(parent.Traceparent)
	if !ok {
		traceID = hex.EncodeToString(randomTraceBytes(16))
		flags = "01"
		parent.Tracestate = ""
	}
	spanID := hex.EncodeToString(randomTraceBytes(8))
	return TraceContext{
		Traceparent: "00-" + traceID + "-" + spanID + "-" + flags,
		Tracestate:  parent.Tracestate,
	}
}

type traceContextKey struct{}

// ContextWithTrace attaches the current handling span's propagation state.
func ContextWithTrace(ctx context.Context, trace TraceContext) context.Context {
	return context.WithValue(ctx, traceContextKey{}, trace)
}

// TraceFromContext returns the current handling span's propagation state.
func TraceFromContext(ctx context.Context) TraceContext {
	if ctx == nil {
		return TraceContext{}
	}
	trace, _ := ctx.Value(traceContextKey{}).(TraceContext)
	return trace
}
