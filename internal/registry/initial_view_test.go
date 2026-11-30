package registry

import (
	"context"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/store"
)

// silentWatchStore delays every watch until unblock is closed, so neither
// watch delivers its initial snapshot before then.
type silentWatchStore struct {
	*memoryStore
	unblock chan struct{}
}

func (s *silentWatchStore) Watch(ctx context.Context, prefix string) (store.Watch, error) {
	select {
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	case <-s.unblock:
	}
	return s.memoryStore.Watch(ctx, prefix)
}

// TestHST6InitialViewDeliveryAfterLoadGrace checks the delivery signal the
// host's readiness waits for (HST-6, F-966): with both stores silent, Start
// returns once LoadGrace ends (IF-15) while InitialView stays open; when the
// watches then deliver their initial snapshots, InitialView closes.
func TestHST6InitialViewDeliveryAfterLoadGrace(t *testing.T) {
	unblock := make(chan struct{})
	registryStore := &silentWatchStore{memoryStore: newMemoryStore(), unblock: unblock}
	catalogStore := &silentWatchStore{memoryStore: newMemoryStore(), unblock: unblock}
	cfg := testConfig(newTestClock(testStarted))
	cfg.LoadGrace = 50 * time.Millisecond
	view, err := NewView(registryStore, catalogStore, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	began := time.Now()
	if err := view.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(began); elapsed < 40*time.Millisecond {
		t.Fatalf("Start returned after %s, before LoadGrace", elapsed)
	}
	select {
	case <-view.InitialView():
		t.Fatal("InitialView closed although no watch delivered its snapshot")
	case <-time.After(100 * time.Millisecond):
	}
	close(unblock)
	select {
	case <-view.InitialView():
	case <-time.After(5 * time.Second):
		t.Fatal("InitialView did not close after both watches delivered")
	}
}
