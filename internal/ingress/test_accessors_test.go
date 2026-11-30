package ingress

// Test-only accessors (F-959): the binary never reads them; they stay with
// the tests of this package that assert through them.

// EffectiveBodyLimit exposes the startup-computed limit for health diagnostics.
func (s *Server) EffectiveBodyLimit(source string) (int64, bool) {
	limit, ok := s.limits[source]
	return limit, ok
}

// Subject oracles of the ingress tests (F-960): the binary derives these
// subjects through the stage configuration, never from these names.
const (
	AlertmanagerSubject = "aegis.in.alertmanager.notification"
	CommentSubject      = "aegis.in.youtrack.comment"
)
