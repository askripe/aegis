package grafanalib

import (
	"fmt"
	"reflect"
	"sort"
	"strings"
)

func ledgerRow(runbook, catalog, alert, profile string) Runbook {
	return Runbook{Runbook: runbook, CatalogID: catalog, Alertnames: []string{alert}, Profile: profile}
}

func disabledLedgerRow(runbook, catalog, alert, reason string) Runbook {
	return Runbook{Runbook: runbook, CatalogID: catalog, Alertnames: []string{alert}, Disabled: reason}
}

// coverageLedger is the fixed synthetic inventory for GRL-21.
var coverageLedger = []Runbook{
	ledgerRow("example-latency", "sample-01", "ExampleRouterOrderExecutionLatencyMajor", "example-rt-order-exec-latency"),
	ledgerRow("example-errors", "sample-02", "ExampleRouterOrderRejectRateMajor", "example-rt-reject-rate"),
	ledgerRow("example-disconnects", "sample-03", "ExampleRouterClientDisconnectionsMajor", "example-rt-client-disconnects"),
	disabledLedgerRow("example-disabled", "sample-08", "ExampleGatewayOrderRejectRateMajor", "metric_unverified"),
	ledgerRow("example-processing", "sample-07", "ExampleCollectorMessageProcessingLatencyMajor", "example-collector-latency"),
	ledgerRow("example-availability", "sample-06", "CpServerConfigOffline", "example-cp-server"),
	ledgerRow("example-throughput", "sample-04", "ExampleGatewayIncomingQuotesRateMajor", "example-gw-quote-rate"),
	ledgerRow("example-storage", "sample-05", "ExampleGatewayRedisSavingLatencyMajor", "example-gw-redis-saving"),
}

// ValidateRunbookLedger compares the runbook-keyed inventory exactly and
// diagnoses duplicates, missing rows and extra rows in deterministic order.
func ValidateRunbookLedger(got, expected []Runbook) error {
	want := map[string]int{}
	for _, r := range expected {
		want[r.Runbook]++
	}
	seen := map[string]int{}
	for _, r := range got {
		seen[r.Runbook]++
		if seen[r.Runbook] == 2 {
			return fmt.Errorf("runbooks: duplicate runbook %s", r.Runbook)
		}
	}
	missing, extra := []string{}, []string{}
	for id := range want {
		if seen[id] == 0 {
			missing = append(missing, id)
		}
	}
	for id := range seen {
		if want[id] == 0 {
			extra = append(extra, id)
		}
	}
	sort.Strings(missing)
	sort.Strings(extra)
	if len(missing) != 0 {
		return fmt.Errorf("runbooks: missing runbook(s) %s", strings.Join(missing, ","))
	}
	if len(extra) != 0 {
		return fmt.Errorf("runbooks: extra runbook(s) %s", strings.Join(extra, ","))
	}
	return nil
}

// ValidateShippedLedger additionally checks catalog IDs, alert names and the
// selected profile/disable reason against the fixed synthetic inventory.
func ValidateShippedLedger(got []Runbook) error {
	if err := ValidateRunbookLedger(got, coverageLedger); err != nil {
		return err
	}
	want := map[string]Runbook{}
	for _, r := range coverageLedger {
		want[r.Runbook] = r
	}
	for _, r := range got {
		if !reflect.DeepEqual(r, want[r.Runbook]) {
			return fmt.Errorf("runbooks.%s: ledger row differs from the fixed synthetic inventory", r.Runbook)
		}
	}
	return nil
}
