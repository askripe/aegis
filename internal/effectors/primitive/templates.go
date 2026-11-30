package primitive

import (
	"fmt"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"
)

var (
	templateIDPattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,30}\.[a-z0-9_-]{1,64}\.[a-z0-9-]{1,40}$`)
	labelPattern      = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)
	parameterPattern  = regexp.MustCompile(`^[a-z][a-z0-9_]{0,30}$`)
)

// Template is one registered, fully expanded query definition.
type Template struct {
	ID         string
	Kind       string
	Datasource string
	Text       string
	// DatasourceUID holds the UID of an additional datasource carried by a query template
	// registration (EFC-15, PRIM-24).
	DatasourceUID string
	// SettingsRevision identifies the EFC-15 registration revision that owns this entry and any
	// additional datasource UID. PRIM-24 defines retention of accepted revisions.
	SettingsRevision string

	parts      []templatePart
	selector   bool
	matchers   map[string]bool
	parameters map[string]bool
}

type templatePart struct {
	literal string
	kind    string
	name    string
}

// RegistrationError names only the entry and failed check, never template text.
type RegistrationError struct {
	ID    string
	Check string
}

func (e *RegistrationError) Error() string {
	return fmt.Sprintf("query template %s rejected: %s", e.ID, e.Check)
}

// TemplateRegistry is safe for registration watches and concurrent queries.
type TemplateRegistry struct {
	mu      sync.RWMutex
	aliases map[string]string
	types   map[string]*typeRevisions
}

// RetainedSettingsRevisions is how many accepted settings revisions of one
// process type keep their template entries and additional datasource uids:
// the history depth of the aegis_catalog bucket (internal/natsx bucketSpec,
// history 5), so the revisions kept cover every revision of
// reg.<target>.<type> still present in the catalog (EFC-15). The oldest
// accepted revision beyond it is removed with its entries and uids.
const RetainedSettingsRevisions = 5

// typeRevisions holds one process type's accepted settings revisions and staging tables (EFC-15,
// PRIM-24).
type typeRevisions struct {
	revisions map[string]*revisionTables
	staging   map[string]*revisionTables
	accepted  []string
}

// revisionTables is what the registration record of one settings revision
// brought: the template entries by full id and the uid of each additional
// datasource alias (one uid per alias within a revision, P-72).
type revisionTables struct {
	entries map[string]Template
	extra   map[string]string
}

func NewTemplateRegistry(aliases map[string]string) *TemplateRegistry {
	copyAliases := make(map[string]string, len(aliases))
	for alias, uid := range aliases {
		copyAliases[alias] = uid
	}
	return &TemplateRegistry{aliases: copyAliases, types: make(map[string]*typeRevisions)}
}

// templateType is the process type of a full template id <type>.<local id>.
func templateType(id string) string {
	processType, _, _ := strings.Cut(id, ".")
	return processType
}

// typeLocked returns the tables of the process type, creating them. The
// caller holds the write lock.
func (r *TemplateRegistry) typeLocked(processType string) *typeRevisions {
	tables := r.types[processType]
	if tables == nil {
		tables = &typeRevisions{revisions: make(map[string]*revisionTables), staging: make(map[string]*revisionTables)}
		r.types[processType] = tables
	}
	return tables
}

// AcceptRevision replaces the entire staging table for the accepted revision, including entries
// and UIDs. It becomes current, and PRIM-24 bounds how many accepted revisions are retained
// (EFC-15).
func (r *TemplateRegistry) AcceptRevision(processType, settingsRevision string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	tables := r.typeLocked(processType)
	staged := tables.staging[settingsRevision]
	delete(tables.staging, settingsRevision)
	if staged == nil {
		staged = newRevisionTables()
	}
	tables.revisions[settingsRevision] = staged
	r.acceptLocked(processType, settingsRevision)
}

func newRevisionTables() *revisionTables {
	return &revisionTables{entries: make(map[string]Template), extra: make(map[string]string)}
}

func (r *TemplateRegistry) acceptLocked(processType, settingsRevision string) {
	tables := r.typeLocked(processType)
	accepted := make([]string, 0, len(tables.accepted)+1)
	for _, revision := range tables.accepted {
		if revision != settingsRevision {
			accepted = append(accepted, revision)
		}
	}
	accepted = append(accepted, settingsRevision)
	for len(accepted) > RetainedSettingsRevisions {
		delete(tables.revisions, accepted[0])
		accepted = accepted[1:]
	}
	tables.accepted = accepted
}

// RejectRevision removes the entries and uids the registration record of the
// process type with the settings revision brought, including the entries
// registered before the failing one (its staging table): a rejected record
// keeps none, and the revision itself is removed, even when it was accepted
// before (like RegistrationManager).
func (r *TemplateRegistry) RejectRevision(processType, settingsRevision string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	tables := r.types[processType]
	if tables == nil {
		return
	}
	delete(tables.staging, settingsRevision)
	delete(tables.revisions, settingsRevision)
	accepted := tables.accepted[:0]
	for _, revision := range tables.accepted {
		if revision != settingsRevision {
			accepted = append(accepted, revision)
		}
	}
	tables.accepted = accepted
}

// ForgetType removes every entry and uid of every revision of the process
// type: its registration key was deleted from the catalog.
func (r *TemplateRegistry) ForgetType(processType string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.types, processType)
}

func parseTemplate(text string) ([]templatePart, bool, map[string]bool, map[string]bool, string) {
	if strings.Contains(text, "${") {
		return nil, false, nil, nil, "unexpanded profile reference"
	}
	var parts []templatePart
	selector := false
	matchers := make(map[string]bool)
	parameters := make(map[string]bool)
	remaining := text
	for len(remaining) > 0 {
		open := strings.Index(remaining, "{{")
		close := strings.Index(remaining, "}}")
		if close >= 0 && (open < 0 || close < open) {
			return nil, false, nil, nil, "unexpected closing placeholder"
		}
		if open < 0 {
			parts = append(parts, templatePart{literal: remaining})
			break
		}
		if open > 0 {
			parts = append(parts, templatePart{literal: remaining[:open]})
		}
		endRelative := strings.Index(remaining[open+2:], "}}")
		if endRelative < 0 {
			return nil, false, nil, nil, "unterminated placeholder"
		}
		end := open + 2 + endRelative
		inner := remaining[open+2 : end]
		part := templatePart{}
		switch {
		case inner == "selector":
			part.kind = "selector"
			selector = true
		case strings.HasPrefix(inner, "value:") && !strings.Contains(inner, "{{"):
			part.kind = "value"
			part.name = strings.TrimPrefix(inner, "value:")
			if !labelPattern.MatchString(part.name) {
				return nil, false, nil, nil, "invalid matcher name"
			}
			matchers[part.name] = true
		case strings.HasPrefix(inner, "num:") && !strings.Contains(inner, "{{"):
			part.kind = "num"
			part.name = strings.TrimPrefix(inner, "num:")
			if !parameterPattern.MatchString(part.name) {
				return nil, false, nil, nil, "invalid parameter name"
			}
			parameters[part.name] = true
		default:
			return nil, false, nil, nil, "invalid or nested placeholder"
		}
		parts = append(parts, part)
		remaining = remaining[end+2:]
	}
	return parts, selector, matchers, parameters, ""
}

// Register validates and stages one template under its process type and revision (EFC-15,
// PRIM-24). Identical data is idempotent inside the same record; conflicting data is rejected.
func (r *TemplateRegistry) Register(entry Template) error {
	if !templateIDPattern.MatchString(entry.ID) {
		return &RegistrationError{ID: entry.ID, Check: "id"}
	}
	if entry.Kind != "metrics" && entry.Kind != "logs" {
		return &RegistrationError{ID: entry.ID, Check: "kind"}
	}
	uid, configured := r.aliases[entry.Datasource]
	if configured && entry.DatasourceUID != "" && entry.DatasourceUID != uid {
		return &RegistrationError{ID: entry.ID, Check: "datasource overrides a configured alias"}
	}
	additional := !configured && entry.DatasourceUID != ""
	processType := templateType(entry.ID)
	r.mu.Lock()
	defer r.mu.Unlock()
	direct := entry.SettingsRevision == ""
	var held *revisionTables
	if tables := r.types[processType]; tables != nil {
		if direct {
			held = tables.revisions[""]
		} else {
			held = tables.staging[entry.SettingsRevision]
		}
	}
	if additional {
		// An EFC-15 registration record has one UID per alias. PRIM-24 allows the accepted replacement
		// record to supply its own table.
		if held != nil {
			if known, seen := held.extra[entry.Datasource]; seen && known != entry.DatasourceUID {
				return &RegistrationError{ID: entry.ID, Check: "additional datasource uid differs"}
			}
		}
		uid, configured = entry.DatasourceUID, true
	}
	if !configured || !ValidUID(uid) {
		return &RegistrationError{ID: entry.ID, Check: "datasource"}
	}
	parts, selector, matchers, parameters, check := parseTemplate(entry.Text)
	if check != "" {
		return &RegistrationError{ID: entry.ID, Check: check}
	}
	entry.parts, entry.selector, entry.matchers, entry.parameters = parts, selector, matchers, parameters
	if held != nil {
		if old, exists := held.entries[entry.ID]; exists {
			if old.Kind == entry.Kind && old.Datasource == entry.Datasource && old.Text == entry.Text {
				return nil
			}
			return &RegistrationError{ID: entry.ID, Check: "duplicate id"}
		}
	}
	if held == nil {
		held = newRevisionTables()
		if direct {
			r.typeLocked(processType).revisions[""] = held
		} else {
			r.typeLocked(processType).staging[entry.SettingsRevision] = held
		}
	}
	held.entries[entry.ID] = entry
	if additional {
		held.extra[entry.Datasource] = entry.DatasourceUID
	}
	if direct {
		r.acceptLocked(processType, "")
	}
	return nil
}

// Lookup returns the current accepted entry for a full ID or the newest retained accepted entry
// that defines it (EFC-15, PRIM-24).
func (r *TemplateRegistry) Lookup(id string) (Template, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.types[templateType(id)].entry(id)
}

func (t *typeRevisions) entry(id string) (Template, bool) {
	if t == nil {
		return Template{}, false
	}
	for i := len(t.accepted) - 1; i >= 0; i-- {
		if tables := t.revisions[t.accepted[i]]; tables != nil {
			if entry, ok := tables.entries[id]; ok {
				return entry, true
			}
		}
	}
	return Template{}, false
}

// DatasourceKinds derives probe kinds exclusively from registered usage: the
// entries of the accepted revisions of each type. An entry of a revision that
// was not accepted (registered by a record still being validated, or by a
// rejected one) is not counted.
func (r *TemplateRegistry) DatasourceKinds() map[string]map[string]bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	usage := make(map[string]map[string]bool)
	for _, tables := range r.types {
		for _, accepted := range tables.accepted {
			revision := tables.revisions[accepted]
			if revision == nil {
				continue
			}
			for _, entry := range revision.entries {
				if usage[entry.Datasource] == nil {
					usage[entry.Datasource] = make(map[string]bool)
				}
				usage[entry.Datasource][entry.Kind] = true
			}
		}
	}
	return usage
}

// QuoteMatcher emits one double-quoted PRIM-6 literal after checking UTF-8 and length. It escapes
// the required characters and preserves the other bytes.
func QuoteMatcher(name, value string) (string, *Error) {
	if !labelPattern.MatchString(name) || !utf8.ValidString(value) || len(value) > 256 {
		return "", Failure(ClassInvalid, CodeBadMatcher)
	}
	var builder strings.Builder
	builder.WriteByte('"')
	for _, r := range []byte(value) {
		switch r {
		case '\\':
			builder.WriteString(`\\`)
		case '"':
			builder.WriteString(`\"`)
		case '\n':
			builder.WriteString(`\n`)
		case '\r':
			builder.WriteString(`\r`)
		case '\t':
			builder.WriteString(`\t`)
		default:
			builder.WriteByte(r)
		}
	}
	builder.WriteByte('"')
	return builder.String(), nil
}

func canonicalNumber(value float64) (string, bool) {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return "", false
	}
	if value == 0 {
		return "0", true
	}
	return strconv.FormatFloat(value, 'f', -1, 64), true
}

func sameNames(actual map[string]bool, required map[string]bool) bool {
	if len(actual) != len(required) {
		return false
	}
	for name := range actual {
		if !required[name] {
			return false
		}
	}
	return true
}

// Build performs one substitution pass over registered text. Inserted matcher
// values are never scanned for placeholders.
func (r *TemplateRegistry) Build(id, operation, datasource string, matchers map[string]string, params map[string]float64) (string, *Error) {
	entry, ok := r.Lookup(id)
	if !ok {
		return "", Failure(ClassInvalid, CodeUnknownTemplate)
	}
	expectedKind := "metrics"
	if operation == "logs.query_range" || operation == "logs" {
		expectedKind = "logs"
	} else if operation != "metrics" && operation != "metrics.query" && operation != "metrics.query_range" {
		return "", Failure(ClassInvalid, CodeTemplateKindMismatch)
	}
	if entry.Kind != expectedKind {
		return "", Failure(ClassInvalid, CodeTemplateKindMismatch)
	}
	if datasource != entry.Datasource {
		return "", Failure(ClassInvalid, CodeDatasourceMismatch)
	}
	quoted := make(map[string]string, len(matchers))
	actualMatchers := make(map[string]bool, len(matchers))
	for name, value := range matchers {
		literal, failure := QuoteMatcher(name, value)
		if failure != nil {
			return "", failure
		}
		quoted[name] = literal
		actualMatchers[name] = true
	}
	if entry.selector {
		for name := range entry.matchers {
			if !actualMatchers[name] {
				return "", Failure(ClassInvalid, CodePlaceholderMismatch)
			}
		}
	} else if !sameNames(actualMatchers, entry.matchers) {
		return "", Failure(ClassInvalid, CodePlaceholderMismatch)
	}
	actualParams := make(map[string]bool, len(params))
	numbers := make(map[string]string, len(params))
	for name, value := range params {
		if !parameterPattern.MatchString(name) {
			return "", Failure(ClassInvalid, CodeBadArgs)
		}
		number, valid := canonicalNumber(value)
		if !valid {
			return "", Failure(ClassInvalid, CodeBadArgs)
		}
		actualParams[name] = true
		numbers[name] = number
	}
	if !sameNames(actualParams, entry.parameters) {
		return "", Failure(ClassInvalid, CodePlaceholderMismatch)
	}
	names := make([]string, 0, len(matchers))
	for name := range matchers {
		names = append(names, name)
	}
	sort.Strings(names)
	selectorParts := make([]string, 0, len(names))
	for _, name := range names {
		selectorParts = append(selectorParts, name+"="+quoted[name])
	}
	var builder strings.Builder
	for _, part := range entry.parts {
		switch part.kind {
		case "":
			builder.WriteString(part.literal)
		case "selector":
			builder.WriteString(strings.Join(selectorParts, ","))
		case "value":
			builder.WriteString(quoted[part.name])
		case "num":
			builder.WriteString(numbers[part.name])
		}
	}
	return builder.String(), nil
}

// ExtraDatasourceFor returns a registered UID in the template's process-type context. PRIM-24
// limits retained revisions; the current accepted mapping is preferred and a retained mapping can
// provide fallback.
func (r *TemplateRegistry) ExtraDatasourceFor(templateID, alias string) (string, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.types[templateType(templateID)].lookup(alias)
}

func (t *typeRevisions) lookup(alias string) (string, bool) {
	if t == nil {
		return "", false
	}
	for i := len(t.accepted) - 1; i >= 0; i-- {
		if tables := t.revisions[t.accepted[i]]; tables != nil {
			if uid, ok := tables.extra[alias]; ok {
				return uid, true
			}
		}
	}
	return "", false
}

// ExtraDatasource returns the uid of an additional datasource alias without a
// template: the uid ExtraDatasourceFor gives a template of the first process
// type, in name order, that declares the alias. Only the preflight probe of
// the metrics and logs effectors calls it (P-158); alerts.snapshot is served
// by the alerts effector, which has no template registry, so an additional
// alias there answers precondition unknown_datasource.
func (r *TemplateRegistry) ExtraDatasource(alias string) (string, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	types := make([]string, 0, len(r.types))
	for processType := range r.types {
		types = append(types, processType)
	}
	sort.Strings(types)
	for _, processType := range types {
		if uid, ok := r.types[processType].lookup(alias); ok {
			return uid, true
		}
	}
	return "", false
}
