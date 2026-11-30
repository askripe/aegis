package config

import (
	"fmt"
	"math"
	"net/url"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

func missingV2(keys ...string) error {
	seen := make(map[string]bool, len(keys))
	lines := make([]string, 0, len(keys))
	for _, key := range keys {
		if !seen[key] {
			seen[key] = true
			lines = append(lines, key+" is missing or empty")
		}
	}
	return missingError(strings.Join(lines, "\n"))
}

func requiredV2(root *yaml.Node, paths ...[]string) (map[string]string, []string, error) {
	values := make(map[string]string, len(paths))
	var missing []string
	for _, path := range paths {
		key := keyAt(path...)
		value, present, err := scalarAt(root, path...)
		if err != nil {
			return nil, nil, err
		}
		values[key] = value
		if !present || strings.TrimSpace(value) == "" {
			missing = append(missing, key)
		}
	}
	return values, missing, nil
}

func optionalString(root *yaml.Node, fallback string, parts ...string) (string, error) {
	value, present, err := scalarAt(root, parts...)
	if err != nil {
		return "", err
	}
	if !present {
		return fallback, nil
	}
	if strings.TrimSpace(value) == "" {
		return "", fmt.Errorf("%w: %s is empty", ErrInvalid, keyAt(parts...))
	}
	return value, nil
}

func optionalEnum(root *yaml.Node, fallback string, allowed []string, parts ...string) (string, error) {
	value, err := optionalString(root, fallback, parts...)
	if err != nil {
		return "", err
	}
	for _, candidate := range allowed {
		if value == candidate {
			return value, nil
		}
	}
	return "", fmt.Errorf("%w: %s has an unsupported value", ErrInvalid, keyAt(parts...))
}

func optionalInt(root *yaml.Node, fallback, minimum, maximum int, parts ...string) (int, error) {
	value, present, err := scalarAt(root, parts...)
	if err != nil {
		return 0, err
	}
	if !present {
		return fallback, nil
	}
	n, err := strconv.Atoi(value)
	if err != nil || n < minimum || n > maximum {
		return 0, fmt.Errorf("%w: %s is outside its integer range", ErrInvalid, keyAt(parts...))
	}
	return n, nil
}

func optionalFloat(root *yaml.Node, fallback, minimum, maximum float64, parts ...string) (float64, error) {
	value, present, err := scalarAt(root, parts...)
	if err != nil {
		return 0, err
	}
	if !present {
		return fallback, nil
	}
	n, err := strconv.ParseFloat(value, 64)
	if err != nil || math.IsNaN(n) || math.IsInf(n, 0) || n < minimum || n > maximum {
		return 0, fmt.Errorf("%w: %s is outside its numeric range", ErrInvalid, keyAt(parts...))
	}
	return n, nil
}

func optionalDuration(root *yaml.Node, fallback, minimum, maximum time.Duration, parts ...string) (time.Duration, error) {
	value, present, err := scalarAt(root, parts...)
	if err != nil {
		return 0, err
	}
	if !present {
		return fallback, nil
	}
	d, err := time.ParseDuration(value)
	if err != nil || d < minimum || (maximum > 0 && d > maximum) {
		return 0, fmt.Errorf("%w: %s is outside its duration range", ErrInvalid, keyAt(parts...))
	}
	return d, nil
}

func optionalSize(root *yaml.Node, fallback int64, parts ...string) (int64, error) {
	value, present, err := scalarAt(root, parts...)
	if err != nil {
		return 0, err
	}
	if !present {
		return fallback, nil
	}
	n, err := parseSize(value)
	if err != nil {
		return 0, fmt.Errorf("%w: %s is not a positive byte size", ErrInvalid, keyAt(parts...))
	}
	return n, nil
}

func parseSize(value string) (int64, error) {
	multiplier := int64(1)
	for _, suffix := range []struct {
		text string
		mul  int64
	}{{"GiB", 1 << 30}, {"MiB", 1 << 20}, {"KiB", 1 << 10}, {"B", 1}} {
		if strings.HasSuffix(value, suffix.text) {
			multiplier = suffix.mul
			value = strings.TrimSuffix(value, suffix.text)
			break
		}
	}
	if value == "" || strings.Trim(value, "0123456789") != "" {
		return 0, fmt.Errorf("not a byte size")
	}
	n, err := strconv.ParseUint(value, 10, 63)
	if err != nil || n == 0 || n > uint64(math.MaxInt64/multiplier) {
		return 0, fmt.Errorf("byte size out of range")
	}
	return int64(n) * multiplier, nil
}

func validOTLPEndpoint(value string) bool {
	if strings.TrimSpace(value) != value || value == "" || strings.ContainsAny(value, "\r\n\t") {
		return false
	}
	candidate := value
	if !strings.Contains(candidate, "://") {
		candidate = "http://" + candidate
	}
	u, err := url.Parse(candidate)
	return err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Hostname() != "" && u.User == nil
}
