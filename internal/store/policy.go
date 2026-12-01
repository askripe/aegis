package store

import (
	"fmt"
	"strings"
)

// Store kinds are stable configuration keys, independent of physical bucket
// names. They are also the keys accepted by natsx.Config.MaxBytes and Buckets.
const (
	KindStream   = "stream"
	KindData     = "data"
	KindRecords  = "records"
	KindProc     = "proc"
	KindEffects  = "effects"
	KindOutbox   = "outbox"
	KindTimers   = "timers"
	KindLocks    = "locks"
	KindRate     = "rate"
	KindRegistry = "registry"
	KindCatalog  = "catalog"
	KindBlobs    = "blobs"
)

// KeyPolicy is the programming-error boundary for one bucket. A nil policy
// preserves the legacy adapter, which accepts every syntactically valid KV key.
type KeyPolicy struct {
	Prefixes   []string
	Exact      []string
	AnyWithDot bool
	CreateOnly []string
	CASOnly    bool
}

// PolicyForKind returns the v2 allowlist for a store kind.
func PolicyForKind(kind string) (KeyPolicy, bool) {
	p, ok := map[string]KeyPolicy{
		KindData: {
			Prefixes:   []string{"link.", "member.", "memberc.", "ticket.", "tkr.", "ingest."},
			CreateOnly: []string{"member.", "memberc."},
			CASOnly:    true,
		},
		KindRecords:  {Prefixes: []string{"record."}, CreateOnly: []string{"record."}},
		KindProc:     {Prefixes: []string{"proc."}},
		KindEffects:  {Prefixes: []string{"done.", "sent.", "mark.", "defer.", "pre.", "cancel.", "bridge."}},
		KindOutbox:   {AnyWithDot: true},
		KindTimers:   {Prefixes: []string{"t.", "cron."}},
		KindLocks:    {Prefixes: []string{"yt.", "ytc."}, Exact: []string{"scheduler", "outbox-sweep"}},
		KindRate:     {Prefixes: []string{"rl."}},
		KindRegistry: {Prefixes: []string{"eff.", "mod."}},
		KindCatalog:  {Prefixes: []string{"manifest.", "module.", "reg.", "halt."}},
	}[kind]
	return p, ok
}

// CheckKey rejects a key outside p before any NATS write is attempted.
func (p KeyPolicy) CheckKey(key string) error {
	allowed := p.AnyWithDot && hasDottedTokens(key)
	if !allowed {
		for _, exact := range p.Exact {
			if key == exact {
				allowed = true
				break
			}
		}
	}
	if !allowed {
		for _, prefix := range p.Prefixes {
			if strings.HasPrefix(key, prefix) && len(key) > len(prefix) {
				allowed = true
				break
			}
		}
	}
	if !allowed {
		return fmt.Errorf("%w: %q", ErrKeyNotAllowed, key)
	}
	return nil
}

func hasDottedTokens(key string) bool {
	if !strings.Contains(key, ".") {
		return false
	}
	for _, token := range strings.Split(key, ".") {
		if token == "" {
			return false
		}
	}
	return true
}

// CreateOnlyKey reports whether key must be written with Create and never Put,
// Update, or a TTL-renewing rewrite.
func (p KeyPolicy) CreateOnlyKey(key string) bool {
	for _, prefix := range p.CreateOnly {
		if strings.HasPrefix(key, prefix) {
			return true
		}
	}
	return false
}

// MembershipKey reports the only two data-bucket key families that may carry a
// per-message TTL.
func MembershipKey(key string) bool {
	return strings.HasPrefix(key, "member.") || strings.HasPrefix(key, "memberc.")
}
