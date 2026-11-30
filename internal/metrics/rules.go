package metrics

import "time"

// StormObjective is the queue-wait and hook-final latency objective of OBS-14:
// the 0.99 quantile over the five-minute rate window SHALL stay at or below
// 300 seconds. The alert and dashboard assets that enforce it live once, in
// deploy/monitoring.yaml, deploy/dashboard-configmap.yaml and deploy/dashboard.json (E-24 / F-153: the former
// embedded copies internal/metrics/storm_rules.yaml and storm_dashboard.json
// are removed; deploy.TestStormObjectiveConstantMatchesRules pins the constant
// against the shipped rules).
const StormObjective = 300 * time.Second
