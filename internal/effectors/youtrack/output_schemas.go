package youtrack

// Output schemas of the YouTrack operations (PRIM-1 "its argument and output
// schema"). The argument schema stays the open object so that the YTE codes
// remain what callers receive; every operation publishes a typed output schema
// with the members its handler returns, in the closed form of the set_state
// schema (owner answer E-70 to blocker F-1041, option (c) of D-203, P-142,
// F-1042). Members that a not_found or empty output lacks are not required. The
// processor validates the JSON form of an output against it.

func schemaString() map[string]any { return map[string]any{"type": "string"} }

func schemaInteger() map[string]any { return map[string]any{"type": "integer"} }

func schemaBoolean() map[string]any { return map[string]any{"type": "boolean"} }

func schemaNullable(kind string) map[string]any {
	return map[string]any{"type": []any{kind, "null"}}
}

func schemaArray(items map[string]any) map[string]any {
	return map[string]any{"type": "array", "items": items}
}

// schemaObject is a closed object of the given members; required lists the
// members every value carries.
func schemaObject(properties map[string]any, required ...string) map[string]any {
	schema := map[string]any{"type": "object", "additionalProperties": false, "properties": properties}
	if len(required) > 0 {
		names := make([]any, 0, len(required))
		for _, name := range required {
			names = append(names, name)
		}
		schema["required"] = names
	}
	return schema
}

// operationOutput is the output schema of one YouTrack operation: outcome is
// one of the operation's outcomes and is always present, and so are the
// members named in required.
func operationOutput(outcomes []any, properties map[string]any, required ...string) map[string]any {
	properties["outcome"] = map[string]any{"type": "string", "enum": outcomes}
	return schemaObject(properties, append([]string{"outcome"}, required...)...)
}

func issueItemSchema() map[string]any {
	return schemaObject(map[string]any{
		"issue": schemaString(), "id": schemaString(), "summary": schemaString(), "created": schemaInteger(),
		"resolved": schemaNullable("integer"), "own": schemaBoolean(), "marker": schemaNullable("string"),
	}, "issue", "id", "summary", "created", "resolved", "own", "marker")
}

// operationOutputSchemas maps every YouTrack operation to its output schema.
func operationOutputSchemas() map[string]map[string]any {
	ok := []any{"ok"}
	okEmpty := []any{"ok", "empty"}
	okNotFound := []any{"ok", "not_found"}
	all := []any{"ok", "empty", "not_found"}
	return map[string]map[string]any{
		"get_issue": operationOutput(okNotFound, map[string]any{
			"issue": schemaString(), "id": schemaString(), "summary": schemaString(),
			"resolved": schemaNullable("integer"), "state": schemaNullable("string"),
			"fields": map[string]any{"type": "object", "additionalProperties": schemaNullable("string")},
			"links": schemaArray(schemaObject(map[string]any{
				"type": schemaString(), "direction": schemaString(), "issue": schemaString(),
			}, "type", "direction", "issue")),
			"reporter_own": schemaBoolean(), "marker": schemaNullable("string"), "truncated": schemaBoolean(),
		}),
		"search_issues": operationOutput(okEmpty, map[string]any{
			"items": schemaArray(issueItemSchema()), "matches": schemaArray(issueItemSchema()),
			"ignored": schemaInteger(), "truncated": schemaBoolean(),
		}),
		"list_attachments": operationOutput(all, map[string]any{
			"items": schemaArray(schemaObject(map[string]any{
				"id": schemaString(), "name": schemaString(), "size": schemaInteger(), "mime_type": schemaString(),
				"removed": schemaBoolean(), "author": schemaString(), "own": schemaBoolean(),
			}, "id", "name", "size", "mime_type", "removed", "author", "own")),
			"truncated": schemaBoolean(),
		}, "items"),
		"list_comments": operationOutput(all, map[string]any{
			"items": schemaArray(schemaObject(map[string]any{
				"id": schemaString(), "created": schemaInteger(), "deleted": schemaBoolean(), "author": schemaString(),
				"own": schemaBoolean(), "marker": schemaString(), "marker_kind": schemaString(),
			}, "id", "created", "deleted", "author", "own")),
			"truncated": schemaBoolean(),
		}, "items"),
		"count_comments": operationOutput(okNotFound, map[string]any{
			"total": schemaInteger(), "own": schemaInteger(),
			"items": schemaArray(schemaObject(map[string]any{
				"comment_id": schemaString(), "marker_kind": schemaString(), "marker": schemaString(),
				"parts": schemaInteger(), "created": schemaInteger(), "updated": schemaInteger(), "size": schemaInteger(),
			}, "comment_id", "marker_kind", "marker", "parts", "created", "updated", "size")),
			"truncated": schemaBoolean(),
		}),
		"create_issue": operationOutput(ok, map[string]any{
			"issue": schemaString(), "id": schemaString(), "reused": schemaBoolean(),
			"duplicates": schemaArray(schemaString()),
		}, "issue", "id", "reused", "duplicates"),
		"update_fields": operationOutput(ok, map[string]any{
			"changed": schemaArray(schemaString()), "reused": schemaBoolean(),
		}, "changed", "reused"),
		"set_state": setStateOutputSchema,
		"link_issues": operationOutput(ok, map[string]any{
			"changed": schemaBoolean(), "reused": schemaBoolean(),
		}, "changed", "reused"),
		"delete_comments": operationOutput(ok, map[string]any{
			"deleted": schemaArray(schemaString()), "already_absent": schemaArray(schemaString()),
		}, "deleted", "already_absent"),
		"append_comment": operationOutput(ok, map[string]any{
			"comment_id": schemaString(), "reused": schemaBoolean(),
		}, "comment_id", "reused"),
		"comment": operationOutput(ok, map[string]any{
			"comment_id": schemaString(), "reused": schemaBoolean(),
		}, "comment_id", "reused"),
		"attach": operationOutput(ok, map[string]any{
			"attachment_id": schemaString(), "name": schemaString(), "size": schemaInteger(), "reused": schemaBoolean(),
		}, "attachment_id", "name", "size", "reused"),
	}
}
