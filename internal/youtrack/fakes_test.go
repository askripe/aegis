package youtrack

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/logcheck"
)

// Fakes for the listener: a fake bus whose every
// call is recorded (Publish with subject, message id and data) and whose
// Publish can return a settable error, block until its context ends, or
// return its result or a settable error after a delay.

// published is one recorded Publish call.
type published struct {
	subject string
	msgID   string
	data    []byte
	ctx     context.Context
}

// fakeBus is the bus.Bus of the listener tests.
type fakeBus struct {
	mu       sync.Mutex
	calls    []published
	other    int // calls other than Publish
	seq      uint64
	err      error         // returned by every Publish (after the delay)
	delay    time.Duration // served before the result
	block    bool          // block until the context ends
	inside   int           // Publish calls in progress
	maxIn    int           // the most Publish calls in progress at once
	ctxErrAt []error       // the context's error when each Publish returned
}

func (b *fakeBus) Publish(ctx context.Context, subject, msgID string, data []byte) (uint64, error) {
	b.mu.Lock()
	b.calls = append(b.calls, published{subject: subject, msgID: msgID, data: bytes.Clone(data), ctx: ctx})
	b.inside++
	if b.inside > b.maxIn {
		b.maxIn = b.inside
	}
	delay, block, err := b.delay, b.block, b.err
	b.mu.Unlock()
	defer func() {
		b.mu.Lock()
		b.inside--
		b.ctxErrAt = append(b.ctxErrAt, ctx.Err())
		b.mu.Unlock()
	}()
	if block {
		<-ctx.Done()
		return 0, ctx.Err()
	}
	if delay > 0 {
		t := time.NewTimer(delay)
		defer t.Stop()
		select {
		case <-t.C:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	if err != nil {
		return 0, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.seq++
	return b.seq + 100, nil
}

func (b *fakeBus) Consume(context.Context, bus.ConsumerSpec, bus.Handler) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.other++
	return errors.New("fake bus: consume")
}

func (b *fakeBus) list() []published {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]published(nil), b.calls...)
}

func (b *fakeBus) max() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.maxIn
}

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

func (l *logBuf) logger() *slog.Logger { return slog.New(slog.NewJSONHandler(l, nil)) }

// marker is put into a header, a basic-auth value and a body; no line may
// hold it.
// See openspec/specs/reverse-channel/spec.md, RV-28.
const marker = "yt-marker-5c19"

// newListener builds the listener on a fake bus; at the end of the test every
// line is checked against the structured-log table and for the marker.
func newListener(t *testing.T) (*fakeBus, *logBuf, http.Handler) {
	t.Helper()
	b := &fakeBus{}
	lb := &logBuf{}
	l := newHandler(t, b, lb.logger())
	t.Cleanup(func() {
		for _, err := range logcheck.CheckAll(lb.String()) {
			t.Errorf("log line not in the IF-20 table: %v", err)
		}
		if strings.Contains(lb.String(), marker) {
			t.Errorf("the log holds the marker:\n%s", lb)
		}
	})
	return b, lb, l
}

// wantRefusedLines fails unless the log holds exactly n webhook refused lines,
// each WARN with the status and no record key.
func wantRefusedLines(t *testing.T, lb *logBuf, n int, status string) {
	t.Helper()
	lines := logcheck.Find(lb.String(), "webhook refused")
	if len(lines) != n {
		t.Fatalf("%d webhook refused lines, want %d:\n%s", len(lines), n, lb)
	}
	for _, l := range lines {
		if l.Level != "WARN" || l.String("status") != status {
			t.Fatalf("webhook refused line %v, want WARN status %s", l.Fields, status)
		}
		if _, ok := l.Fields["record"]; ok {
			t.Fatalf("webhook refused line %v has a record key", l.Fields)
		}
	}
}

// wantPlain fails unless body is exactly the plain-text status text.
func wantPlain(t *testing.T, status int, contentType, body string) {
	t.Helper()
	if !strings.HasPrefix(contentType, "text/plain") {
		t.Fatalf("Content-Type %q, want text/plain", contentType)
	}
	if strings.TrimSpace(body) != http.StatusText(status) {
		t.Fatalf("body %q, want the status text %q only", body, http.StatusText(status))
	}
}
