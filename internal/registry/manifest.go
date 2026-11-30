package registry

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
)

var definitionRevisionPattern = regexp.MustCompile(`^[0-9a-f]{16}$`)

// DecodeManifest performs closed-envelope decoding before validation. Unknown
// members, including any effector-written live instance count, are rejected.
func DecodeManifest(data []byte) (Manifest, error) {
	return decodeManifest(data, false)
}

func decodeManifest(data []byte, allowCore bool) (Manifest, error) {
	var manifest Manifest
	if len(data) > MaxManifestBytes {
		return manifest, fmt.Errorf("%w: encoded manifest exceeds 256 KiB", ErrManifestInvalid)
	}
	if err := decodeStrict(data, &manifest); err != nil {
		return manifest, fmt.Errorf("%w: %v", ErrManifestInvalid, err)
	}
	if err := validateManifest(manifest, allowCore); err != nil {
		return Manifest{}, err
	}
	return manifest, nil
}

func validateManifest(manifest Manifest, allowCore bool) error {
	encoded, err := json.Marshal(manifest)
	if err != nil {
		return fmt.Errorf("%w: encoding failed", ErrManifestInvalid)
	}
	if len(encoded) > MaxManifestBytes {
		return fmt.Errorf("%w: encoded manifest exceeds 256 KiB", ErrManifestInvalid)
	}
	if manifest.V != 1 {
		return manifestFieldError("v must be 1")
	}
	if allowCore {
		if !namePattern.MatchString(manifest.Target) || manifest.Target == "proc" {
			return manifestFieldError("target is invalid")
		}
	} else if !validTargetName(manifest.Target) {
		return manifestFieldError("target is invalid or reserved")
	}
	if _, err := ParseVersion(manifest.Version); err != nil {
		return manifestFieldError("version is not semantic")
	}
	if !instancePattern.MatchString(manifest.Instance) {
		return manifestFieldError("instance is invalid")
	}
	if manifest.StartedAt.IsZero() {
		return manifestFieldError("started_at is required")
	}
	if manifest.ReplicasMax < 1 || manifest.ReplicasMax > 64 {
		return manifestFieldError("replicas_max outside 1..64")
	}
	for key, value := range manifest.Identity {
		lower := strings.ToLower(key)
		if key == "" || len(value) > 1024 || strings.ContainsAny(key, "\x00\r\n") || strings.ContainsAny(value, "\x00\r\n") {
			return manifestFieldError("identity contains an invalid member")
		}
		for _, forbidden := range []string{"secret", "password", "token", "authorization", "credential"} {
			if strings.Contains(lower, forbidden) {
				return manifestFieldError("identity key may carry a secret")
			}
		}
	}
	if manifest.Gates == nil {
		return manifestFieldError("gates is required, possibly empty")
	}
	for name, state := range manifest.Gates {
		if !gatePattern.MatchString(name) || !oneOf(state, "open", "closed", "known", "unknown") {
			return manifestFieldError("gates contains an invalid name or state")
		}
	}
	if manifest.Ops == nil {
		return manifestFieldError("ops is required")
	}
	for name, operation := range manifest.Ops {
		if !namePattern.MatchString(name) {
			return manifestFieldError("operation name is invalid")
		}
		if err := validateOperation(manifest.Target, name, operation); err != nil {
			return err
		}
	}
	return nil
}

func validateOperation(target, name string, operation Operation) error {
	if !oneOf(string(operation.Class), string(ClassRead), string(ClassWriteIdempotent), string(ClassWriteNonidempotent)) {
		return manifestFieldError("operation " + name + " has invalid class")
	}
	if err := ValidateSchema(operation.ArgsSchema); err != nil {
		return err
	}
	if err := ValidateSchema(operation.OutputSchema); err != nil {
		return err
	}
	if operation.Outcomes == nil || operation.Errors == nil {
		return manifestFieldError("operation " + name + " requires outcomes and errors arrays")
	}
	for _, outcome := range operation.Outcomes {
		if !snakePattern.MatchString(outcome) || outcome == "uncertain" {
			return manifestFieldError("operation " + name + " declares an invalid outcome")
		}
	}
	for _, declared := range operation.Errors {
		if !snakePattern.MatchString(declared.Class) || !snakePattern.MatchString(declared.Code) || declared.Class == "uncertain" {
			return manifestFieldError("operation " + name + " declares an invalid error")
		}
	}
	if operation.Class == ClassRead && operation.Reconcile != nil {
		return manifestFieldError("read operation " + name + " declares reconcile")
	}
	if operation.Class != ClassRead {
		if operation.Reconcile == nil || operation.Reconcile.Grace.Duration <= 0 {
			return manifestFieldError("write operation " + name + " requires reconcile.grace")
		}
	}
	return validateLimits(target, name, operation)
}

func validateLimits(target, name string, operation Operation) error {
	limits := operation.Limits
	if limits.Concurrency < 1 || limits.Concurrency > 32 || limits.MaxInFlight < 1 || limits.MaxInFlight > 256 {
		return manifestFieldError("operation " + name + " concurrency bounds are invalid")
	}
	if limits.AttemptTimeout.Duration < time.Second || limits.AttemptTimeout.Duration > 10*time.Minute {
		return manifestFieldError("operation " + name + " attempt_timeout outside 1s..10m")
	}
	if limits.MaxAttempts < 1 || limits.MaxAttempts > 20 || limits.DeferMax < 0 || limits.DeferMax > 5 || limits.LockMax < 0 || limits.LockMax > 50 {
		return manifestFieldError("operation " + name + " delivery bounds are invalid")
	}
	if limits.Backoff.Duration < 0 || limits.BackoffMax.Duration < limits.Backoff.Duration {
		return manifestFieldError("operation " + name + " retry backoff is invalid")
	}
	if limits.RepeatMax < 0 || limits.RepeatMax > 10 || (operation.Class == ClassRead && limits.RepeatMax != 0) {
		return manifestFieldError("operation " + name + " repeat_max is invalid")
	}
	if limits.HoldMax.Duration < 0 || limits.HoldMax.Duration > 30*time.Second {
		return manifestFieldError("operation " + name + " hold_max outside 0s..30s")
	}
	if limits.RateKeys == nil {
		return manifestFieldError("operation " + name + " requires rate_keys as an array")
	}
	if len(limits.RateKeys) == 0 && limits.HoldMax.Duration != 0 {
		return manifestFieldError("operation " + name + " has hold_max without rate keys")
	}
	if err := validateRateKeys(target, limits.RateKeys); err != nil {
		return manifestFieldError("operation " + name + " has invalid rate_keys")
	}
	if limits.Rate == nil {
		if len(limits.RateKeys) > 0 {
			return manifestFieldError("operation " + name + " has rate keys without policies")
		}
		return nil
	}
	if len(limits.Rate.Policies) == 0 && len(limits.RateKeys) > 0 {
		return manifestFieldError("operation " + name + " has rate keys without policies")
	}
	seenPolicies := make(map[string]bool)
	for _, policy := range limits.Rate.Policies {
		if !validLimiterKey(target, policy.KeyTemplate) || seenPolicies[policy.KeyTemplate] ||
			!finiteNumber(policy.Rate) || policy.Rate < 0.001 || policy.Rate > 1000 ||
			policy.Burst < 1 || policy.Burst > 1000 || policy.ReserveMax < 0 || policy.ReserveMax > 1000 {
			return manifestFieldError("operation " + name + " has an invalid rate policy")
		}
		seenPolicies[policy.KeyTemplate] = true
	}
	for _, key := range limits.RateKeys {
		if !seenPolicies[key] {
			return manifestFieldError("operation " + name + " has no policy for a rate key")
		}
	}
	if err := validateRateKeys(target, limits.Rate.PauseGroup); err != nil {
		return manifestFieldError("operation " + name + " has an invalid pause_group")
	}
	return nil
}

func validateRateKeys(target string, keys []string) error {
	seen := make(map[string]bool)
	for _, key := range keys {
		if !validLimiterKey(target, key) || seen[key] {
			return errors.New("invalid or duplicate limiter key")
		}
		seen[key] = true
	}
	return nil
}

func validLimiterKey(target, key string) bool {
	// alerts.snapshot shares the metrics instant-query budget; all other keys
	// remain scoped to their declaring target.
	if target == "alerts" && key == "metrics.query" {
		return true
	}
	placeholder := strings.Count(key, "<sub>")
	if placeholder > 1 {
		return false
	}
	concrete := strings.ReplaceAll(key, "<sub>", "sub")
	if !limiterPattern.MatchString(concrete) || !strings.HasPrefix(concrete, target+".") {
		return false
	}
	parts := strings.Split(concrete, ".")
	return placeholder == 0 || (len(parts) == 3 && strings.HasSuffix(key, ".<sub>"))
}

func ValidateModule(module Module) error {
	if module.V != 1 || !namePattern.MatchString(module.Type) || !instancePattern.MatchString(module.Instance) ||
		!definitionRevisionPattern.MatchString(module.DefRev) {
		return fmt.Errorf("%w: invalid module identity or revision", ErrManifestInvalid)
	}
	if module.Targets == nil || module.DynamicTargets == nil {
		return fmt.Errorf("%w: module targets must be arrays", ErrManifestInvalid)
	}
	for _, target := range append(cloneStrings(module.Targets), module.DynamicTargets...) {
		if target == "" {
			return fmt.Errorf("%w: empty module target", ErrManifestInvalid)
		}
	}
	for _, schema := range []json.RawMessage{module.ArgsSchema, module.OutputSchema} {
		if len(schema) > 0 {
			if err := ValidateSchema(schema); err != nil {
				return err
			}
		}
	}
	return nil
}

func manifestFieldError(message string) error {
	return fmt.Errorf("%w: %s", ErrManifestInvalid, message)
}

func oneOf(value string, choices ...string) bool {
	for _, choice := range choices {
		if value == choice {
			return true
		}
	}
	return false
}
