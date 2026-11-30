package bus

import (
	"context"
	"errors"
	"testing"
	"time"
)

type workTestKey struct{}

// TestHandlerContextFollowsWork checks the HST-6 (P-117) handler context: it
// keeps the values of the fetch context, survives the fetch context's end,
// and ends with the attached work context and its cause; without a work
// context it is the fetch context itself.
func TestHandlerContextFollowsWork(t *testing.T) {
	plain := context.WithValue(context.Background(), workTestKey{}, "v")
	if got, cancel := HandlerContext(plain); got != plain {
		cancel()
		t.Fatal("without a work context the handler context must be the fetch context")
	}
	work, endWork := context.WithCancelCause(context.Background())
	fetch, endFetch := context.WithCancel(ContextWithWork(plain, work))
	handlerCtx, cancel := HandlerContext(fetch)
	defer cancel()
	if handlerCtx.Value(workTestKey{}) != "v" {
		t.Fatal("the handler context lost the fetch context's values")
	}
	endFetch()
	select {
	case <-handlerCtx.Done():
		t.Fatal("the end of the fetch context ended the handler context")
	case <-time.After(20 * time.Millisecond):
	}
	drained := errors.New("drain ended")
	endWork(drained)
	select {
	case <-handlerCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("the end of the work context did not end the handler context")
	}
	if !errors.Is(context.Cause(handlerCtx), drained) {
		t.Fatalf("cause = %v, want the work context's cause", context.Cause(handlerCtx))
	}
	late, lateCancel := HandlerContext(fetch)
	defer lateCancel()
	if late.Err() == nil {
		t.Fatal("a handler context taken after the work context ended is not done")
	}
}
