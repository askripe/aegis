package primitive

import (
	"log/slog"

	"github.com/askripe/aegis/internal/secret"
)

// TokenSource is the narrow authentication boundary used by every HTTP client.
// Reload performs an immediate reread and reports a valid-token change.
type TokenSource interface {
	Token() string
	Reload() (bool, error)
}

// TokenOptions exposes refresh controls without adding another token policy.
type TokenOptions = secret.Options

// NewTokenSource constructs a source from an environment value captured by the
// caller. A nonempty file path takes precedence over the environment value.
func NewTokenSource(key, environmentValue, filePath string, logger *slog.Logger, opts TokenOptions) (TokenSource, error) {
	return secret.NewSource(key, environmentValue, filePath, logger, opts)
}
