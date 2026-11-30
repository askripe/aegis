package celenv

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

var (
	lowerHex64RE = regexp.MustCompile(`^[0-9a-f]{64}$`)
	commentRE    = regexp.MustCompile(`^v2:([a-z0-9_]{1,24}):([A-Za-z0-9._-]{1,100})$`)
	enrichmentRE = regexp.MustCompile(`^v1:[A-Za-z0-9._:-]{1,125}$`)
	episodeRE    = regexp.MustCompile(`^(0|[1-9][0-9]*)$`)
	issueTokenRE = regexp.MustCompile(`^aegis2i([0-9a-f]{64})e(0|[1-9][0-9]*)$`)
	partRE       = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)
)

// Marker is a validated Comment or Enrichment marker line's semantic content.
type Marker struct {
	Kind  string
	Value string
}

// IssueToken is a validated Aegis ID custom-field token.
type IssueToken struct {
	LinkHash string
	Episode  int64
}

// AegisMarker builds an Issue, Comment, or Enrichment marker from its semantic
// parts. Invalid kinds and parts are evaluation errors rather than nulls.
func AegisMarker(kind string, parts []Value) (string, error) {
	switch kind {
	case "Issue":
		if len(parts) != 2 {
			return "", errors.New("aegis_marker: Issue needs [link_hash, episode]")
		}
		hash, ok := parts[0].AsString()
		if !ok || !lowerHex64RE.MatchString(hash) {
			return "", errors.New("aegis_marker: link_hash is not 64 lowercase hex characters")
		}
		episode, ok := markerEpisode(parts[1])
		if !ok {
			return "", errors.New("aegis_marker: episode is not a non-negative decimal integer")
		}
		return "aegis2i" + hash + "e" + strconv.FormatInt(episode, 10), nil
	case "Comment":
		if len(parts) != 2 {
			return "", errors.New("aegis_marker: Comment needs [module_or_family, id]")
		}
		module, ok1 := markerTextPart(parts[0])
		id, ok2 := markerTextPart(parts[1])
		if !ok1 || !ok2 || !commentRE.MatchString("v2:"+module+":"+id) {
			return "", errors.New("aegis_marker: invalid Comment parts")
		}
		return "v2:" + module + ":" + id, nil
	case "Enrichment":
		if len(parts) == 0 {
			return "", errors.New("aegis_marker: Enrichment needs at least one key field")
		}
		fields := make([]string, len(parts))
		for i, part := range parts {
			field, ok := markerTextPart(part)
			if !ok || !partRE.MatchString(field) {
				return "", fmt.Errorf("aegis_marker: invalid Enrichment part %d", i)
			}
			fields[i] = field
		}
		value := "v1:" + strings.Join(fields, ":")
		if !enrichmentRE.MatchString(value) {
			return "", errors.New("aegis_marker: Enrichment marker exceeds 128 bytes")
		}
		return value, nil
	default:
		return "", fmt.Errorf("aegis_marker: unknown kind %q", kind)
	}
}

func markerTextPart(v Value) (string, bool) {
	if s, ok := v.AsString(); ok {
		return s, true
	}
	if n, ok := v.AsInt(); ok && n >= 0 {
		return strconv.FormatInt(n, 10), true
	}
	return "", false
}

func markerEpisode(v Value) (int64, bool) {
	if n, ok := v.AsInt(); ok && n >= 0 {
		return n, true
	}
	if s, ok := v.AsString(); ok && episodeRE.MatchString(s) {
		n, err := strconv.ParseInt(s, 10, 64)
		return n, err == nil
	}
	return 0, false
}

// AegisMarkerLine builds the only line forms permitted by YTE-2. Issue is
// deliberately refused because its marker is a custom-field value, not a line.
func AegisMarkerLine(kind, value string) (string, error) {
	switch kind {
	case "Comment":
		if !commentRE.MatchString(value) {
			return "", errors.New("aegis_marker_line: invalid Comment value")
		}
	case "Enrichment":
		if !enrichmentRE.MatchString(value) {
			return "", errors.New("aegis_marker_line: invalid Enrichment value")
		}
	default:
		return "", fmt.Errorf("aegis_marker_line: kind %q has no marker line", kind)
	}
	return "Aegis-" + kind + "-ID: " + value, nil
}

// AegisMarkerParse parses exactly one valid Comment or Enrichment marker line.
// Every other line, including an Issue-ID line, returns ok=false.
func AegisMarkerParse(line string) (marker Marker, ok bool) {
	if strings.ContainsAny(line, "\r\n") {
		return Marker{}, false
	}
	for _, kind := range []string{"Comment", "Enrichment"} {
		prefix := "Aegis-" + kind + "-ID: "
		if !strings.HasPrefix(line, prefix) {
			continue
		}
		value := strings.TrimPrefix(line, prefix)
		if _, err := AegisMarkerLine(kind, value); err == nil {
			return Marker{Kind: kind, Value: value}, true
		}
		return Marker{}, false
	}
	return Marker{}, false
}

// AegisIssueTokenParse parses an Aegis ID custom-field value without applying
// author or location checks, which remain the effector's responsibility.
func AegisIssueTokenParse(value string) (token IssueToken, ok bool) {
	match := issueTokenRE.FindStringSubmatch(value)
	if match == nil {
		return IssueToken{}, false
	}
	episode, err := strconv.ParseInt(match[2], 10, 64)
	if err != nil {
		return IssueToken{}, false
	}
	return IssueToken{LinkHash: match[1], Episode: episode}, true
}
