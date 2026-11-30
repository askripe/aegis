package host

import (
	"testing"
	"time"

	"github.com/askripe/aegis/internal/registry"
)

func TestRegistryRuntimeResolverRetry(t *testing.T) {
	manifest := registry.OperationRetry{MaxAttempts: 7, Backoff: 3 * time.Second, BackoffMax: 90 * time.Second}
	got := resolvedRetry(manifest)
	if got.MaxAttempts != 7 || got.Backoff != 3*time.Second || got.BackoffMax != 90*time.Second {
		t.Fatalf("resolved retry = %#v, want manifest values %#v", got, manifest)
	}
	zero := resolvedRetry(registry.OperationRetry{MaxAttempts: 7})
	if zero.MaxAttempts != 7 || zero.Backoff != 0 || zero.BackoffMax != 0 {
		t.Fatalf("explicit zero backoff changed during host mapping: %#v", zero)
	}
}
