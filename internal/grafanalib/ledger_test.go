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

// coverageLedger is the reviewed ITI-A-448 child list. It is deliberately
// frozen for offline CI; no test or startup path acquires children over HTTP.
var coverageLedger = []Runbook{
	ledgerRow("ITI-A-449", "CB-RT-05", "cBridgeRouterOrderExecutionLatencyMajor", "cb-rt-order-exec-latency"),
	ledgerRow("ITI-A-450", "CB-RT-06", "cBridgeRouterOrderExecutionLatencyCritical", "cb-rt-order-exec-latency"),
	ledgerRow("ITI-A-451", "CB-RT-07", "cBridgeRouterOrderReceivingLatencyMajor", "cb-rt-order-recv-latency"),
	ledgerRow("ITI-A-452", "CB-RT-08", "cBridgeRouterOrderReceivingLatencyCritical", "cb-rt-order-recv-latency"),
	ledgerRow("ITI-A-453", "CB-RT-09", "cBridgeRouterOrderRejectRateMajor", "cb-rt-reject-rate"),
	ledgerRow("ITI-A-454", "CB-RT-10", "cBridgeRouterOrderRejectRateCritical", "cb-rt-reject-rate"),
	ledgerRow("ITI-A-455", "CB-RT-15", "cBridgeRouterClientDisconnectionsMajor", "cb-rt-client-disconnects"),
	ledgerRow("ITI-A-456", "CB-RT-16", "cBridgeRouterClientDisconnectionsCritical", "cb-rt-client-disconnects"),
	ledgerRow("ITI-A-457", "CB-PA-01", "cBridgePriceAggregatorClientDisconnectionsMajor", "cb-pa-client-disconnects"),
	ledgerRow("ITI-A-458", "CB-PA-02", "cBridgePriceAggregatorClientDisconnectionsCritical", "cb-pa-client-disconnects"),
	ledgerRow("ITI-A-459", "CB-GW-05", "cBridgeGatewayOrderExecutionLatencyMajor", "cb-gw-order-exec-latency"),
	ledgerRow("ITI-A-460", "CB-GW-06", "cBridgeGatewayOrderExecutionLatencyCritical", "cb-gw-order-exec-latency"),
	ledgerRow("ITI-A-461", "CB-GW-07", "cBridgeGatewayOrderReceivingLatencyMajor", "cb-gw-order-recv-latency"),
	ledgerRow("ITI-A-462", "CB-GW-08", "cBridgeGatewayOrderReceivingLatencyCritical", "cb-gw-order-recv-latency"),
	disabledLedgerRow("ITI-A-463", "CB-GW-09", "cBridgeGatewayOrderRejectRateMajor", "metric_unverified"),
	disabledLedgerRow("ITI-A-464", "CB-GW-10", "cBridgeGatewayOrderRejectRateCritical", "metric_unverified"),
	ledgerRow("ITI-A-465", "CB-GW-15", "cBridgeGatewayLpDisconnectionsMajor", "cb-gw-lp-disconnects"),
	ledgerRow("ITI-A-466", "CB-GW-16", "cBridgeGatewayLpDisconnectionsCritical", "cb-gw-lp-disconnects"),
	ledgerRow("ITI-A-467", "CB-CP-04", "CpLpTradingConnectionUnhealthy", "cb-cp-lp"),
	ledgerRow("ITI-A-468", "CB-CP-05", "CpLpPricingConnectionUnhealthy", "cb-cp-lp"),
	ledgerRow("ITI-A-469", "CB-WH-05", "cBridgeWarehouseOrderExecutionLatencyMajor", "cb-wh-order-exec-latency"),
	ledgerRow("ITI-A-470", "CB-WH-06", "cBridgeWarehouseOrderExecutionLatencyCritical", "cb-wh-order-exec-latency"),
	ledgerRow("ITI-A-471", "CB-WH-07", "cBridgeWarehouseOrderReceivingLatencyMajor", "cb-wh-order-recv-latency"),
	ledgerRow("ITI-A-472", "CB-WH-08", "cBridgeWarehouseOrderReceivingLatencyCritical", "cb-wh-order-recv-latency"),
	disabledLedgerRow("ITI-A-473", "CB-WH-09", "cBridgeWarehouseOrderRejectRateMajor", "metric_unverified"),
	disabledLedgerRow("ITI-A-474", "CB-WH-10", "cBridgeWarehouseOrderRejectRateCritical", "metric_unverified"),
	disabledLedgerRow("ITI-A-475", "CB-WH-15", "cBridgeWarehouseTraderDisconnectionsMajor", "metric_unverified"),
	disabledLedgerRow("ITI-A-476", "CB-WH-16", "cBridgeWarehouseTraderDisconnectionsCritical", "metric_unverified"),
	disabledLedgerRow("ITI-A-477", "CB-WH-17", "cBridgeWarehouseManagerDisconnectionsMajor", "metric_unverified"),
	disabledLedgerRow("ITI-A-478", "CB-WH-18", "cBridgeWarehouseManagerDisconnectionsCritical", "metric_unverified"),
	ledgerRow("ITI-A-482", "CB-COLLECTOR-01", "cBridgeCollectorMessageProcessingLatencyMajor", "cb-collector-latency"),
	ledgerRow("ITI-A-483", "CB-COLLECTOR-02", "cBridgeCollectorMessageProcessingLatencyCritical", "cb-collector-latency"),
	ledgerRow("ITI-A-484", "CB-COLLECTOR-03", "cBridgeCollectorMessageRepublishingLatencyMajor", "cb-collector-latency"),
	ledgerRow("ITI-A-485", "CB-COLLECTOR-04", "cBridgeCollectorMessageRepublishingLatencyCritical", "cb-collector-latency"),
	ledgerRow("ITI-A-486", "CB-COLLECTOR-07", "cBridgeCollectorMessageReadingDelayMajor", "cb-collector-reading-delay"),
	ledgerRow("ITI-A-487", "CB-COLLECTOR-08", "cBridgeCollectorMessageReadingDelayCritical", "cb-collector-reading-delay"),
	ledgerRow("ITI-A-488", "CB-CP-01", "CpServerConfigOffline", "cb-cp-server"),
	ledgerRow("ITI-A-489", "CB-CP-02", "CpServerTradingOffline", "cb-cp-server"),
	ledgerRow("ITI-A-490", "CB-CP-03", "CpServerPricingOffline", "cb-cp-server"),
	ledgerRow("ITI-A-491", "CB-GW-13", "cBridgeGatewayIncomingQuotesRateMajor", "cb-gw-quote-rate"),
	ledgerRow("ITI-A-492", "CB-GW-14", "cBridgeGatewayIncomingQuotesRateCritical", "cb-gw-quote-rate"),
	ledgerRow("ITI-A-493", "CB-GW-17", "cBridgeGatewayRedisSavingLatencyMajor", "cb-gw-redis-saving"),
	ledgerRow("ITI-A-494", "CB-GW-18", "cBridgeGatewayRedisSavingLatencyCritical", "cb-gw-redis-saving"),
	ledgerRow("ITI-A-495", "CB-WH-13", "cBridgeWarehouseIncomingQuotesRateMajor", "cb-wh-quote-rate"),
	ledgerRow("ITI-A-496", "CB-WH-14", "cBridgeWarehouseIncomingQuotesRateCritical", "cb-wh-quote-rate"),
	ledgerRow("ITI-A-497", "CB-WH-19", "cBridgeWarehouseRedisSavingLatencyMajor", "cb-wh-redis-saving"),
	ledgerRow("ITI-A-498", "CB-WH-20", "cBridgeWarehouseRedisSavingLatencyCritical", "cb-wh-redis-saving"),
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
// selected profile/disable reason against the reviewed frozen inventory.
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
			return fmt.Errorf("runbooks.%s: ledger row differs from the frozen ITI-A-448 equality record", r.Runbook)
		}
	}
	return nil
}
