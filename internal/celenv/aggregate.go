package celenv

import (
	"errors"
	"fmt"
	"strings"
)

const (
	// YouTrackCommentBytes is the sink's encoded UTF-8 text limit.
	YouTrackCommentBytes = 16 << 10
	// commentMarkerReserve leaves room for a newline, the longest marker-line
	// label, and the full 128-byte marker value accepted by PRIM-16.
	commentMarkerReserve = 1 + len("Aegis-Enrichment-ID: ") + 128
	defaultAggMaxItems   = 20
)

// AggComposeComment composes one bounded YouTrack comment without appending a
// marker. A string header selects the defaults (20 items, 16 KiB). A map header
// may carry text (or header), max_items, and max_bytes so family settings can
// be passed without giving this pure helper access to settings or a clock.
func AggComposeComment(items []Value, header Value) (Value, error) {
	return aggCompose(items, header, "agg_compose_comment", MDText)
}

// AggComposePrepared applies the same sink, item and rest limits as
// AggComposeComment while preserving Markdown prepared by the submitting
// module. Both headers and items still receive marker neutralisation and the
// UTF-8/rune/escape/entity-safe byte bound.
func AggComposePrepared(items []Value, header Value) (Value, error) {
	return aggCompose(items, header, "agg_compose_prepared", MDPrepared)
}

func aggCompose(items []Value, header Value, helper string, prepare func(string, int64) (string, error)) (Value, error) {
	text, maxItems, maxBytes, err := aggHeader(header, helper)
	if err != nil {
		return Value{}, err
	}
	contentLimit := int(maxBytes) - commentMarkerReserve
	if contentLimit < len(ellipsis) {
		return Value{}, fmt.Errorf("%s: max_bytes leaves no room for content and a marker", helper)
	}
	text, err = prepare(text, int64(contentLimit))
	if err != nil {
		return Value{}, fmt.Errorf("%s header: %w", helper, err)
	}
	used := 0
	for used < len(items) && used < maxItems {
		piece, err := aggItemText(items[used])
		if err != nil {
			return Value{}, fmt.Errorf("%s item %d: %w", helper, used, err)
		}
		separator := 0
		if text != "" && piece != "" {
			separator = 1
		}
		remaining := contentLimit - len(text) - separator
		if remaining < 0 {
			break
		}
		piece, err = prepare(piece, int64(remaining))
		if err != nil {
			if remaining < len(ellipsis) {
				break
			}
			return Value{}, fmt.Errorf("%s item %d: %w", helper, used, err)
		}
		if piece != "" {
			if separator != 0 {
				text += "\n"
			}
			text += piece
		}
		used++
	}
	if len(text)+commentMarkerReserve > int(maxBytes) {
		return Value{}, fmt.Errorf("%s: internal size bound violated", helper)
	}
	return Map(map[string]Value{
		"text": String(text),
		"used": Int(int64(used)),
		"rest": List(append([]Value(nil), items[used:]...)),
	}), nil
}

func aggHeader(v Value, helper string) (text string, maxItems int, maxBytes int64, err error) {
	maxItems, maxBytes = defaultAggMaxItems, YouTrackCommentBytes
	if s, ok := v.AsString(); ok {
		return s, maxItems, maxBytes, nil
	}
	members, ok := v.AsMap()
	if !ok {
		return "", 0, 0, fmt.Errorf("%s: header is not a string or map", helper)
	}
	seenText := false
	for name, value := range members {
		switch name {
		case "text", "header":
			if seenText {
				return "", 0, 0, fmt.Errorf("%s: header has both text and header", helper)
			}
			seenText = true
			s, ok := value.AsString()
			if !ok {
				return "", 0, 0, fmt.Errorf("%s: header text is not a string", helper)
			}
			text = s
		case "max_items":
			n, ok := value.AsInt()
			if !ok || n < 1 || n > 50 {
				return "", 0, 0, fmt.Errorf("%s: max_items is outside 1..50", helper)
			}
			maxItems = int(n)
		case "max_bytes":
			n, ok := value.AsInt()
			if !ok || n < 1 || n > YouTrackCommentBytes {
				return "", 0, 0, fmt.Errorf("%s: max_bytes is outside 1..16384", helper)
			}
			maxBytes = n
		default:
			return "", 0, 0, fmt.Errorf("%s: unknown header member %s", helper, name)
		}
	}
	return text, maxItems, maxBytes, nil
}

func aggItemText(v Value) (string, error) {
	if s, ok := v.AsString(); ok {
		return s, nil
	}
	if members, ok := v.AsMap(); ok {
		if text, present := members["text"]; present {
			s, ok := text.AsString()
			if !ok {
				return "", errors.New("text is not a string")
			}
			return s, nil
		}
		if payload, present := members["payload"]; present {
			if s, ok := payload.AsString(); ok {
				return s, nil
			}
			return JSONEncode(payload)
		}
	}
	encoded, err := JSONEncode(v)
	if err != nil {
		return "", err
	}
	return strings.TrimSuffix(encoded, "\n"), nil
}
