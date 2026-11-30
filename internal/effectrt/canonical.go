package effectrt

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// This file owns the one canonical document model (EFR-11) of process
// definitions and their settings: decoded YAML values are normalized onto it,
// canonical revisions are derived from it, and the JSON Schema validator
// accepts only values already living on it.

// normalize maps a decoded YAML or JSON value onto the canonical document
// model: mapping keys must be strings, integers become int64, integers above
// int64 become float64 doubles, timestamps become RFC3339Nano strings, and a
// value without a JSON representation is rejected. Normalization is total, so
// the canonical encoding of a value never depends on how it was decoded.
func normalize(value any) (any, error) {
	switch v := value.(type) {
	case nil, bool, string:
		return value, nil
	case json.Number:
		text := v.String()
		if !strings.ContainsAny(text, ".eE") {
			if n, err := strconv.ParseInt(text, 10, 64); err == nil {
				return n, nil
			}
		}
		n, err := strconv.ParseFloat(text, 64)
		if err != nil || math.IsInf(n, 0) || math.IsNaN(n) {
			return nil, fmt.Errorf("non-finite JSON number %s", text)
		}
		return n, nil
	case int:
		return int64(v), nil
	case int8:
		return int64(v), nil
	case int16:
		return int64(v), nil
	case int32:
		return int64(v), nil
	case int64:
		return v, nil
	case uint:
		if uint64(v) > math.MaxInt64 {
			return float64(v), nil
		}
		return int64(v), nil
	case uint8:
		return int64(v), nil
	case uint16:
		return int64(v), nil
	case uint32:
		return int64(v), nil
	case uint64:
		if v > math.MaxInt64 {
			return float64(v), nil
		}
		return int64(v), nil
	case float32:
		f := float64(v)
		if math.IsInf(f, 0) || math.IsNaN(f) {
			return nil, errors.New("non-finite number")
		}
		return f, nil
	case float64:
		if math.IsInf(v, 0) || math.IsNaN(v) {
			return nil, errors.New("non-finite number")
		}
		return v, nil
	case time.Time:
		return v.Format(time.RFC3339Nano), nil
	case []any:
		out := make([]any, len(v))
		for i, entry := range v {
			normalized, err := normalize(entry)
			if err != nil {
				return nil, fmt.Errorf("list item %d: %w", i, err)
			}
			out[i] = normalized
		}
		return out, nil
	case map[string]any:
		out := make(map[string]any, len(v))
		for _, key := range sortedKeys(v) {
			entry := v[key]
			normalized, err := normalize(entry)
			if err != nil {
				return nil, fmt.Errorf("member %s: %w", key, err)
			}
			out[key] = normalized
		}
		return out, nil
	case map[any]any:
		out := make(map[string]any, len(v))
		for key, entry := range v {
			text, ok := key.(string)
			if !ok {
				return nil, fmt.Errorf("mapping key %v is not a string", key)
			}
			normalized, err := normalize(entry)
			if err != nil {
				return nil, fmt.Errorf("member %s: %w", text, err)
			}
			out[text] = normalized
		}
		return out, nil
	default:
		return nil, fmt.Errorf("value of type %T has no JSON representation", value)
	}
}

// decodeYAML reads exactly one YAML document and normalizes it onto the
// canonical document model. A second document is an error.
func decodeYAML(raw []byte) (any, error) {
	decoder := yaml.NewDecoder(bytes.NewReader(raw))
	var doc any
	if err := decoder.Decode(&doc); err != nil {
		return nil, err
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return nil, errors.New("multiple YAML documents")
		}
		return nil, err
	}
	return normalize(doc)
}

// readSettingsDocument reads one settings file under the settings directory,
// enforcing the size cap before decoding.
func readSettingsDocument(path string) ([]byte, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if info.Size() > maxSettingsBytes {
		return nil, fmt.Errorf("%s: settings exceed %d bytes", path, maxSettingsBytes)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if len(raw) > maxSettingsBytes {
		return nil, fmt.Errorf("%s: settings exceed %d bytes", path, maxSettingsBytes)
	}
	return raw, nil
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// normalizedJSON encodes a value as EFR-11 canonical JSON: the encoding of
// its normalized form, compact, with object keys sorted.
func normalizedJSON(value any) ([]byte, error) {
	normalized, err := normalize(value)
	if err != nil {
		return nil, err
	}
	return json.Marshal(normalized)
}

// canonicalRevision returns the lowercase hexadecimal SHA-256 of the EFR-11
// canonical JSON encoding of value. REG-7 def_rev values are its first 16
// characters; settings revisions use all 64.
func canonicalRevision(value any) (string, error) {
	encoded, err := normalizedJSON(value)
	if err != nil {
		return "", err
	}
	return sha256Hex(encoded), nil
}

// confinedPath is kept next to the canonical model because every settings
// artifact the loader reads reaches it through here: the name must be a plain
// relative path that stays inside root.
func confinedPath(root, name string) (string, error) {
	if name == "" || filepath.IsAbs(name) || strings.Contains(name, "\\") {
		return "", fmt.Errorf("path %q must be relative", name)
	}
	clean := filepath.Clean(name)
	if clean == "." || clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("path %q escapes settings directory", name)
	}
	return filepath.Join(root, clean), nil
}
