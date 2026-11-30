package primitive

import (
	"encoding/json"
	"unicode/utf8"
)

// CapOutput enforces the 192-KiB result-output budget. It first applies the
// operation's item/series cap, then removes whole trailing items until the
// encoded output fits; when even the first series or stream alone does not
// fit, its trailing points or entries are removed instead (PRIM-12). The
// outcome remains ok when truncation removed data.
func CapOutput(output map[string]any, collection string, maxItems int) (map[string]any, *Error) {
	encoded, err := json.Marshal(output)
	if err != nil {
		return nil, Failure(ClassTransient, CodeBadAnswer)
	}
	var clone map[string]any
	if err := json.Unmarshal(encoded, &clone); err != nil {
		return nil, Failure(ClassTransient, CodeBadAnswer)
	}
	truncated, _ := clone["truncated"].(bool)
	items, _ := clone[collection].([]any)
	if maxItems > 0 && len(items) > maxItems {
		items = items[:maxItems]
		clone[collection] = items
		truncated = true
	}
	if truncated {
		clone["truncated"] = true
		clone["outcome"] = "ok"
	}
	fits := func(candidate []any) bool {
		clone[collection] = candidate
		data, err := json.Marshal(clone)
		return err == nil && len(data) <= OutputCap
	}
	if fits(items) {
		return clone, nil
	}
	clone["truncated"] = true
	clone["outcome"] = "ok"
	// Binary search the largest whole-item prefix that fits.
	low, high, best := 0, len(items), 0
	for low <= high {
		middle := low + (high-low)/2
		if fits(items[:middle]) {
			best = middle
			low = middle + 1
		} else {
			high = middle - 1
		}
	}
	clone[collection] = items[:best]
	if best == 0 && len(items) > 0 {
		// PRIM-12 truncates points and entries too: when not even the first
		// series or stream fits as a whole, keep it with its trailing points
		// or entries removed instead of dropping it.
		if partial, ok := truncateItemPoints(items[0], collection, fits); ok {
			clone[collection] = []any{partial}
		} else {
			clone[collection] = items[:0]
		}
	}
	if data, err := json.Marshal(clone); err != nil || len(data) > OutputCap {
		// An unusually large fixed field is not allowed to bypass the cap.
		delete(clone, collection)
		clone[collection] = []any{}
		if data, err := json.Marshal(clone); err != nil || len(data) > OutputCap {
			return nil, Failure(ClassLimit, CodeTooLarge)
		}
	}
	return clone, nil
}

// pointMembers names, per output collection, the member of an item that holds
// its points (range series) or entries (log streams).
var pointMembers = map[string]string{"series": "values", "streams": "values"}

// truncateItemPoints returns item with the largest non-empty prefix of its
// points or entries for which fits accepts the one-item collection.
func truncateItemPoints(item any, collection string, fits func([]any) bool) (map[string]any, bool) {
	member, ok := pointMembers[collection]
	if !ok {
		return nil, false
	}
	object, ok := item.(map[string]any)
	if !ok {
		return nil, false
	}
	points, ok := object[member].([]any)
	if !ok || len(points) < 2 {
		return nil, false
	}
	partial := make(map[string]any, len(object))
	for name, value := range object {
		partial[name] = value
	}
	candidate := func(count int) bool {
		partial[member] = points[:count]
		return fits([]any{partial})
	}
	low, high, best := 1, len(points)-1, 0
	for low <= high {
		middle := low + (high-low)/2
		if candidate(middle) {
			best = middle
			low = middle + 1
		} else {
			high = middle - 1
		}
	}
	if best == 0 {
		return nil, false
	}
	partial[member] = points[:best]
	return partial, true
}

// CapOutputCollections applies the primary cap while allowing oversized fixed
// collections (for example dashboard variables) to be truncated as whole items.
func CapOutputCollections(output map[string]any, primary string, maxPrimary int, secondary ...string) (map[string]any, *Error) {
	encoded, err := json.Marshal(output)
	if err != nil {
		return nil, Failure(ClassTransient, CodeBadAnswer)
	}
	var working map[string]any
	if err := json.Unmarshal(encoded, &working); err != nil {
		return nil, Failure(ClassTransient, CodeBadAnswer)
	}
	for {
		capped, failure := CapOutput(working, primary, maxPrimary)
		if failure == nil {
			return capped, nil
		}
		if failure.Code != CodeTooLarge {
			return nil, failure
		}
		removed := false
		for _, name := range secondary {
			items, _ := working[name].([]any)
			if len(items) > 0 {
				working[name] = items[:len(items)-1]
				working["truncated"] = true
				working["outcome"] = "ok"
				removed = true
				break
			}
		}
		if !removed {
			return nil, failure
		}
	}
}

// TruncateUTF8 limits one log line to 2 KiB without splitting an encoding.
func TruncateUTF8(value string, limit int) (string, bool) {
	if len(value) <= limit {
		return value, false
	}
	data := []byte(value)[:limit]
	for len(data) > 0 && !utf8.Valid(data) {
		data = data[:len(data)-1]
	}
	return string(data), true
}
