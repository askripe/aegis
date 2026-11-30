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

// YouTrack call kinds are the rows of the CallBudget table that every YouTrack
// upstream call takes its bound from (YTE-12, PRIM-13; owner answer E-56 to
// F-668, option c'): a read or one list page, a write (create, field, state,
// link, comment, delete) and an attachment upload. Each kind may be sent
// while a yt./ytc. lock is held, so its bound is the lock-held one.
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

// UpstreamRequests is the number of upstream requests one attempt of an
// operation may send. Every one of them is preceded by tokens of all its
// limiter keys (PRIM-13), so an attempt takes this many tokens per key before
// its first request: alerts.snapshot reads ALERTS and then ALERTS_FOR_STATE
// (QueryService.Alerts); every other Grafana-family operation sends one.
// The count covers the requests of the operation itself (owner answer E-55 to
// F-646/F-843, option a). It does not count the single same-attempt retry of
// PRIM-22 that HTTPClient.Do sends after a 401 when the re-read token changed:
// that retry takes its own token of each key, without waiting, right before it
// is sent (HTTPRetryAcquirer, D-149), and is not sent when no token is there.
func UpstreamRequests(target, op string) int {
	if target == "alerts" && op == "snapshot" {
		return 2
	}
	return 1
}
