package primitive

import "time"

// CallBudget returns the normative per-upstream-call bound. Lock-held YouTrack
// calls are additionally capped at twenty seconds.
func CallBudget(target, op string, lockHeld bool) time.Duration {
	var budget time.Duration
	switch {
	case op == "render_panel":
		budget = 25 * time.Second
	case op == "attach":
		budget = 20 * time.Second
	case op == "query_range" || op == "logs.query_range":
		budget = 15 * time.Second
	case target == "youtrack" || target == "metrics" || target == "logs" || target == "alerts" || target == "grafana":
		budget = 10 * time.Second
	default:
		budget = 10 * time.Second
	}
	if lockHeld && target == "youtrack" && budget > 20*time.Second {
		budget = 20 * time.Second
	}
	return budget
}

// The YouTrack call kinds are the PRIM-13 budget table rows: read or list page, write, and
// attachment upload. YTE-12 constrains the calls that hold an issue or marker lock.
const (
	YouTrackReadCall   = "read"
	YouTrackWriteCall  = "write"
	YouTrackAttachCall = "attach"
)

// YouTrackCallKinds lists every YouTrack call kind; the YouTrack effector
// checks each of them against the 20 s lock-held bound at start (YTE-12).
var YouTrackCallKinds = []string{YouTrackReadCall, YouTrackWriteCall, YouTrackAttachCall}

// YouTrackCallBound returns the lock-held CallBudget bound of one YouTrack call
// of the kind.
func YouTrackCallBound(kind string) time.Duration { return CallBudget("youtrack", kind, true) }

// UpstreamRequests gives the admission call count used by PRIM-13 and RLM-3. Each upstream
// request needs its operation's limiter keys.
func UpstreamRequests(target, op string) int {
	if target == "alerts" && op == "snapshot" {
		return 2
	}
	return 1
}
