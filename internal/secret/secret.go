// Package secret provides startup and rotating file-backed token sources.
// Token contents are never included in errors or log records.
package secret

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

const (
	// MaxTokenBytes is the largest accepted token-file content, including a
	// trailing newline when one is present.
	MaxTokenBytes = 4 * 1024
	// DefaultReloadInterval is the longest interval between complete file
	// re-reads. Modification and inode changes are detected between re-reads.
	DefaultReloadInterval = 30 * time.Second
	// DefaultStatInterval is the background modification-check interval.
	DefaultStatInterval = time.Second
)

// ErrInvalid identifies an unreadable or malformed token source. Its text names
// the configuration key and a fixed reason, never the token or file contents.
var ErrInvalid = errors.New("secret: invalid token source")

// SourceError describes a token-source failure without exposing a value.
type SourceError struct {
	Key    string
	Reason string
}

func (e *SourceError) Error() string {
	return fmt.Sprintf("%s: %s %s", ErrInvalid, e.Key, e.Reason)
}

// Unwrap makes every source failure match ErrInvalid.
func (e *SourceError) Unwrap() error { return ErrInvalid }

func sourceError(key, reason string) error {
	return &SourceError{Key: key, Reason: reason}
}

// ReadFile validates and reads one token file at startup. Exactly one trailing
// LF is removed. Empty, multiline and over-4-KiB content is rejected.
func ReadFile(path, key string) (string, error) {
	if !filepath.IsAbs(path) {
		return "", sourceError(key, "is not an absolute path")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return "", sourceError(key, "is not readable")
	}
	return parse(data, key)
}

func parse(data []byte, key string) (string, error) {
	if len(data) > MaxTokenBytes {
		return "", sourceError(key, "is over 4 KiB")
	}
	data = []byte(strings.TrimSuffix(string(data), "\n"))
	if len(data) == 0 {
		return "", sourceError(key, "is empty")
	}
	if strings.ContainsAny(string(data), "\r\n") {
		return "", sourceError(key, "is multi-line")
	}
	if !utf8.Valid(data) {
		return "", sourceError(key, "is not UTF-8")
	}
	return string(data), nil
}

// Options customizes a Source. The zero value is suitable for production.
type Options struct {
	// ReloadInterval bounds complete file re-reads. It defaults to 30 seconds.
	ReloadInterval time.Duration
	// StatInterval controls Run's modification checks. It defaults to one second.
	StatInterval time.Duration
	// Now is intended for deterministic tests. It defaults to time.Now.
	Now func() time.Time
}

// Source holds one upstream credential. The environment value is captured once
// by NewSource. When path is nonempty, the file always wins over that value.
type Source struct {
	key    string
	path   string
	env    string
	logger *slog.Logger
	reload time.Duration
	stat   time.Duration
	now    func() time.Time

	reloadMu sync.Mutex
	mu       sync.RWMutex
	token    string
	info     os.FileInfo
	lastRead time.Time
}

// NewSource constructs a token source. A configured file must be absolute,
// readable and valid at startup; the environment is not a fallback for an
// invalid file. With no file, a non-blank environment token is required.
func NewSource(key, environment, path string, logger *slog.Logger, opts Options) (*Source, error) {
	if strings.TrimSpace(key) == "" {
		return nil, sourceError("token", "has no configuration key")
	}
	if opts.ReloadInterval == 0 {
		opts.ReloadInterval = DefaultReloadInterval
	}
	if opts.StatInterval == 0 {
		opts.StatInterval = DefaultStatInterval
	}
	if opts.ReloadInterval < 0 || opts.StatInterval < 0 {
		return nil, sourceError(key, "has an invalid refresh interval")
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	s := &Source{
		key: key, path: path, env: environment, logger: logger,
		reload: opts.ReloadInterval, stat: opts.StatInterval, now: opts.Now,
	}
	if path == "" {
		if strings.TrimSpace(environment) == "" {
			return nil, sourceError(key, "is missing or empty")
		}
		s.token = environment
		return s, nil
	}
	if !filepath.IsAbs(path) {
		return nil, sourceError(key, "is not an absolute path")
	}
	if _, err := s.refreshLocked(true); err != nil {
		return nil, err
	}
	return s, nil
}

// Token returns the last valid token. For a file source it first checks the
// file identity and modification time, and performs the periodic complete
// re-read when due. Invalid replacements leave the previous token in use.
func (s *Source) Token() string {
	if s.path == "" {
		return s.env
	}
	s.reloadMu.Lock()
	s.refreshLocked(false)
	s.reloadMu.Unlock()
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.token
}

// Reload immediately re-reads the file and reports whether the valid token
// changed. On failure it keeps the last valid token, emits a value-safe warning
// and returns an error naming only the configuration key and fixed reason.
func (s *Source) Reload() (bool, error) {
	if s.path == "" {
		return false, nil
	}
	s.reloadMu.Lock()
	defer s.reloadMu.Unlock()
	return s.refreshLocked(true)
}

func (s *Source) refreshLocked(force bool) (bool, error) {
	info, err := os.Stat(s.path)
	if err != nil {
		return s.fail("is not readable")
	}
	s.mu.RLock()
	previousInfo := s.info
	lastRead := s.lastRead
	s.mu.RUnlock()
	identityChanged := previousInfo == nil || !os.SameFile(previousInfo, info) || !previousInfo.ModTime().Equal(info.ModTime()) || previousInfo.Size() != info.Size()
	if !force && !identityChanged && s.now().Sub(lastRead) < s.reload {
		return false, nil
	}
	data, err := os.ReadFile(s.path)
	if err != nil {
		return s.fail("is not readable")
	}
	token, err := parse(data, s.key)
	s.mu.Lock()
	s.lastRead = s.now()
	// Remember the attempted identity even for invalid content. This avoids a
	// warning on every lookup while the same bad replacement remains in place;
	// the valid token itself is updated only below after successful validation.
	s.info = info
	s.mu.Unlock()
	if err != nil {
		// parse has already produced a value-safe error. Convert it to the same
		// fixed warning path used for read failures.
		reason := "has invalid content"
		var sourceErr *SourceError
		if errors.As(err, &sourceErr) {
			reason = sourceErr.Reason
		}
		return s.fail(reason)
	}
	s.mu.Lock()
	changed := s.token != token
	s.token = token
	s.mu.Unlock()
	return changed, nil
}

func (s *Source) fail(reason string) (bool, error) {
	s.mu.Lock()
	s.lastRead = s.now()
	s.mu.Unlock()
	s.logger.Warn("token reload failed", "key", s.key, "reason", reason)
	return false, sourceError(s.key, reason)
}

// Run checks for modification and inode changes until ctx ends. Complete file
// re-reads still occur at ReloadInterval even when metadata is unchanged.
func (s *Source) Run(ctx context.Context) {
	if s.path == "" {
		<-ctx.Done()
		return
	}
	ticker := time.NewTicker(s.stat)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.reloadMu.Lock()
			_, _ = s.refreshLocked(false)
			s.reloadMu.Unlock()
		}
	}
}
