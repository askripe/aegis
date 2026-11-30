package natsx

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go/jetstream"
)

// TestV2AdministrativeOpenSkipsStageConsumer pins the F-38 behaviour: an
// administrative host open that sets SkipStageConsumer checks the stores
// without requiring stage-ingest, so aegis provision reaches migrate.Provision
// on the MIG-3 step 5 state (every store present, no consumer). A check-only
// open without the flag keeps requiring the consumer.
func TestV2AdministrativeOpenSkipsStageConsumer(t *testing.T) {
	c, s, _ := openV2Test(t, RoleHost, nil)
	if err := s.DeleteConsumer("AEGIS", DefaultStageConsumer); err != nil {
		t.Fatalf("delete stage consumer: %v", err)
	}
	c.Close()

	strict := testConfig(s, &logBuf{})
	strict.Role, strict.Replicas, strict.CheckOnly = RoleHost, 1, true
	if conn, err := Open(context.Background(), strict); err == nil {
		conn.Close()
		t.Fatal("check-only host open without the flag succeeded with stage-ingest absent")
	} else if !strings.Contains(err.Error(), "stage consumer") {
		t.Fatalf("error %q does not name the stage consumer", err)
	}

	skipping := testConfig(s, &logBuf{})
	skipping.Role, skipping.Replicas, skipping.CheckOnly, skipping.SkipStageConsumer = RoleHost, 1, true, true
	conn, err := Open(context.Background(), skipping)
	if err != nil {
		t.Fatalf("administrative host open with SkipStageConsumer on the no-consumer state: %v", err)
	}
	conn.Close()
	if s.ConsumerExists("AEGIS", DefaultStageConsumer) {
		t.Fatal("administrative open created the stage consumer it was told to skip")
	}

	empty := testnats.Start(t)
	storesChecked := testConfig(empty, &logBuf{})
	storesChecked.Role, storesChecked.Replicas, storesChecked.CheckOnly, storesChecked.SkipStageConsumer = RoleHost, 1, true, true
	if conn, err := Open(context.Background(), storesChecked); err == nil {
		conn.Close()
		t.Fatal("administrative open skipped the store checks as well")
	} else if !strings.Contains(err.Error(), "absent in check-only mode") {
		t.Fatalf("error %q does not name the absent store", err)
	}
}

// TestV2IngressDedupWindowMustEqualStreamDuplicateWindow pins the D-30/F-94
// decision: on the ingress role path the stream duplicate window must equal
// ingress.dedup_window exactly, and the start failure names both values
// (ING-5, ING-12).
func TestV2IngressDedupWindowMustEqualStreamDuplicateWindow(t *testing.T) {
	t.Run("stream_window_above_dedup_window_fails", func(t *testing.T) {
		_, _, cfg := prepareIngress(t, func(_ *Config, sc *jetstream.StreamConfig) {
			sc.Duplicates = 20 * time.Minute
		})
		conn, err := Open(context.Background(), cfg)
		if err == nil {
			conn.Close()
			t.Fatal("ingress started with a stream window above ingress.dedup_window")
		}
		message := err.Error()
		for _, fragment := range []string{"duplicate_window", "20m0s", "10m0s"} {
			if !strings.Contains(message, fragment) {
				t.Fatalf("error %q does not name %q", message, fragment)
			}
		}
	})
	t.Run("stream_window_below_dedup_window_fails", func(t *testing.T) {
		_, _, cfg := prepareIngress(t, func(_ *Config, sc *jetstream.StreamConfig) {
			sc.Duplicates = 4 * time.Minute
		})
		conn, err := Open(context.Background(), cfg)
		if err == nil {
			conn.Close()
			t.Fatal("ingress started with a stream window below ingress.dedup_window")
		}
		for _, fragment := range []string{"duplicate_window", "4m0s", "10m0s"} {
			if !strings.Contains(err.Error(), fragment) {
				t.Fatalf("error %q does not name %q", err.Error(), fragment)
			}
		}
	})
	t.Run("equal_windows_start", func(t *testing.T) {
		_, lb, cfg := prepareIngress(t, func(c *Config, sc *jetstream.StreamConfig) {
			sc.Duplicates = 4 * time.Minute
			c.IngressDedupWindow = 4 * time.Minute
		})
		conn, err := Open(context.Background(), cfg)
		if err != nil {
			t.Fatalf("ingress with equal windows: %v\n%s", err, lb.String())
		}
		conn.Close()
	})
}
