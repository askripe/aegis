package celenv

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/cel-go/common/types"
)

const ellipsis = "…"

// MDText sanitizes external Markdown, neutralizes every Aegis marker kind,
// and applies the UTF-8 and escape-safe byte bound of PRC-24.
func MDText(s string, maxBytes int64) (string, error) {
	return prepareMarkdown(s, maxBytes, "md_text", true)
}

// MDPrepared bounds Markdown that has already been escaped by its producer.
// It neutralizes marker lines and applies the same safe byte bound as MDText
// without escaping the prepared text a second time.
func MDPrepared(s string, maxBytes int64) (string, error) {
	return prepareMarkdown(s, maxBytes, "md_prepared", false)
}

func prepareMarkdown(s string, maxBytes int64, helper string, escape bool) (string, error) {
	if maxBytes < 0 {
		return "", fmt.Errorf("%s: max_bytes is negative", helper)
	}
	if !utf8.ValidString(s) {
		return "", fmt.Errorf("%s: input is not valid UTF-8", helper)
	}
	var clean strings.Builder
	clean.Grow(len(s))
	for _, r := range s {
		if (r >= 0 && r <= 0x1f && r != '\n' && r != '\t') || r == 0x7f || (r >= 0x80 && r <= 0x9f) {
			continue
		}
		clean.WriteRune(r)
	}
	lines := strings.Split(clean.String(), "\n")
	for i, line := range lines {
		if markerLikeLine(line) {
			lines[i] = "​" + line
		}
	}
	prepared := strings.Join(lines, "\n")
	if escape {
		prepared = escapeMarkdown(prepared)
	}
	if int64(len(prepared)) <= maxBytes {
		return prepared, nil
	}
	if maxBytes < int64(len(ellipsis)) {
		return "", fmt.Errorf("%s: max_bytes %d cannot hold the truncation ellipsis", helper, maxBytes)
	}
	return truncateEscaped(prepared, int(maxBytes)-len(ellipsis)) + ellipsis, nil
}

// markerLikeLine is the common anti-spoofing predicate of YTE-2. Only an
// ASCII space terminates the prefix; tabs and other Unicode spaces do not.
func markerLikeLine(line string) bool {
	if len(line) < len("Aegis-") || !strings.EqualFold(line[:len("Aegis-")], "Aegis-") {
		return false
	}
	prefix := line
	if i := strings.IndexByte(prefix, ' '); i >= 0 {
		prefix = prefix[:i]
	}
	return strings.Contains(strings.ToLower(prefix), "-id:")
}

func escapeMarkdown(s string) string {
	var out strings.Builder
	out.Grow(len(s) + len(s)/4)
	for _, r := range s {
		switch r {
		case '&':
			out.WriteString("&amp;")
		case '<':
			out.WriteString("&lt;")
		case '>':
			out.WriteString("&gt;")
		default:
			if strings.ContainsRune("\\`*_{}[]()#+|~!", r) {
				out.WriteByte('\\')
			}
			out.WriteRune(r)
		}
	}
	return out.String()
}

// truncateEscaped returns the longest prefix of at most maxBytes that ends at
// a complete rune and does not split a backslash escape or an HTML entity.
func truncateEscaped(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	var out strings.Builder
	used := 0
	for i := 0; i < len(s); {
		end := i
		switch {
		case strings.HasPrefix(s[i:], "&amp;"):
			end = i + len("&amp;")
		case strings.HasPrefix(s[i:], "&lt;"):
			end = i + len("&lt;")
		case strings.HasPrefix(s[i:], "&gt;"):
			end = i + len("&gt;")
		case s[i] == '\\':
			_, width := utf8.DecodeRuneInString(s[i+1:])
			end = i + 1 + width
		default:
			_, width := utf8.DecodeRuneInString(s[i:])
			end = i + width
		}
		if used+end-i > maxBytes {
			return out.String()
		}
		out.WriteString(s[i:end])
		used += end - i
		i = end
	}
	return out.String()
}

// URLQuery percent-encodes every byte except the RFC 3986 unreserved set.
func URLQuery(s string) string {
	const digits = "0123456789ABCDEF"
	var out strings.Builder
	out.Grow(len(s) * 3)
	for _, b := range []byte(s) {
		if (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9') ||
			b == '-' || b == '.' || b == '_' || b == '~' {
			out.WriteByte(b)
			continue
		}
		out.WriteByte('%')
		out.WriteByte(digits[b>>4])
		out.WriteByte(digits[b&15])
	}
	return out.String()
}

// TSValid reports whether timestamp(s) of the process environment accepts s:
// it applies the same string-to-timestamp conversion (RFC 3339 within the
// CEL timestamp range), so a true result guarantees that the conversion
// does not fail (owner answer E-53 to F-1007, P-88).
func TSValid(s string) bool {
	return !types.IsError(types.String(s).ConvertToType(types.TimestampType))
}

// EpochMS returns signed Unix milliseconds of t.
func EpochMS(t time.Time) int64 { return t.UnixMilli() }

// TSMS returns the UTC timestamp at signed Unix milliseconds n.
func TSMS(n int64) time.Time { return time.UnixMilli(n).UTC() }

// JSONEncode emits compact JSON with recursively sorted object keys and the
// same integral-int and finite-double number rules as the ordered environment.
func JSONEncode(v Value) (string, error) {
	b, err := v.JSON(nil)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// Hex16 returns the first sixteen lowercase hexadecimal SHA-256 characters.
func Hex16(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])[:16]
}
