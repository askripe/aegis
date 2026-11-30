package effectrt

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"

	"gopkg.in/yaml.v3"
)

// variablesNameRE is the grammar of a variables module name and of every
// top-level name in its values (the owner's answer E-35/E-36, P-47).
var variablesNameRE = regexp.MustCompile(`^[a-z][a-z0-9_]{0,30}$`)

type variablesFile struct {
	Kind   string    `yaml:"kind"`
	Name   string    `yaml:"name"`
	Values yaml.Node `yaml:"values"`
}

// LoadVariables reads procedures/variables/*.yaml: the variables modules of
// the owner's answer E-35/E-36 (F-293, F-295, direction P-47). A module holds
// names and values only (no CEL, checks or actions); a process definition
// connects it by its import member and reads it as imports.<module>.<name>.
// It returns the values of every module keyed by module name; a missing
// directory yields no modules.
func LoadVariables(proceduresDir string) (map[string]map[string]any, error) {
	dir := filepath.Join(proceduresDir, "variables")
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return map[string]map[string]any{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read variables modules: %w", err)
	}
	modules := map[string]map[string]any{}
	sources := map[string]string{}
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".yaml" {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		raw, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("read variables module %s: %w", path, err)
		}
		name, values, err := ParseVariables(raw, path)
		if err != nil {
			return nil, err
		}
		if previous, exists := sources[name]; exists {
			return nil, fmt.Errorf("variables module %s collides in %s and %s", name, previous, path)
		}
		if err := validateVariablesModule(name, values); err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		modules[name], sources[name] = values, path
	}
	if err := checkAdditionalDatasources(modules); err != nil {
		return nil, err
	}
	return modules, nil
}

// checkAdditionalDatasources fails the load when two variables modules give one
// additional datasource alias (datasources.<alias> as a map with a uid, owner
// answer E-41) different uids, naming the alias and both modules; equal uids
// stay allowed (owner answer E-71 to blocker F-1063, option (a) of D-214,
// P-148).
func checkAdditionalDatasources(modules map[string]map[string]any) error {
	names := make([]string, 0, len(modules))
	for name := range modules {
		names = append(names, name)
	}
	sort.Strings(names)
	type declaration struct{ uid, module string }
	seen := map[string]declaration{}
	for _, name := range names {
		datasources, _ := modules[name]["datasources"].(map[string]any)
		aliases := make([]string, 0, len(datasources))
		for alias := range datasources {
			aliases = append(aliases, alias)
		}
		sort.Strings(aliases)
		for _, alias := range aliases {
			entry, ok := datasources[alias].(map[string]any)
			if !ok {
				continue
			}
			uid, _ := entry["uid"].(string)
			if uid = strings.TrimSpace(uid); uid == "" {
				continue
			}
			previous, exists := seen[alias]
			if !exists {
				seen[alias] = declaration{uid: uid, module: name}
				continue
			}
			if previous.uid != uid {
				return fmt.Errorf("variables modules %s and %s give datasource %s different uids", previous.module, name, alias)
			}
		}
	}
	return nil
}

// ParseVariables strictly decodes one variables module document.
func ParseVariables(raw []byte, source string) (string, map[string]any, error) {
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	var f variablesFile
	if err := dec.Decode(&f); err != nil {
		return "", nil, fmt.Errorf("variables %s: %w", source, err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return "", nil, fmt.Errorf("variables %s: multiple YAML documents", source)
	}
	if f.Kind != "variables" {
		return "", nil, fmt.Errorf("variables %s: kind must be variables", source)
	}
	if !variablesNameRE.MatchString(f.Name) {
		return "", nil, fmt.Errorf("variables %s: invalid module name %q", source, f.Name)
	}
	if f.Values.Kind != yaml.MappingNode || len(f.Values.Content) == 0 {
		return "", nil, fmt.Errorf("variables %s: values must be a non-empty map", source)
	}
	encoded, err := yaml.Marshal(&f.Values)
	if err != nil {
		return "", nil, fmt.Errorf("variables %s: %w", source, err)
	}
	decoded, err := decodeYAML(encoded)
	if err != nil {
		return "", nil, fmt.Errorf("variables %s: %w", source, err)
	}
	values, ok := decoded.(map[string]any)
	if !ok {
		return "", nil, fmt.Errorf("variables %s: values must be a map", source)
	}
	for name := range values {
		if !variablesNameRE.MatchString(name) {
			return "", nil, fmt.Errorf("variables %s: invalid value name %q", source, name)
		}
	}
	return f.Name, values, nil
}

// validateImportSyntax checks the import member of a process definition: a
// non-empty list of distinct module names.
func validateImportSyntax(source string, imports []string, present bool) error {
	if present && len(imports) == 0 {
		return fmt.Errorf("process %s: import lists no module", source)
	}
	seen := map[string]bool{}
	for _, name := range imports {
		if !variablesNameRE.MatchString(name) {
			return fmt.Errorf("process %s: import names invalid module %q", source, name)
		}
		if seen[name] {
			return fmt.Errorf("process %s: import lists module %s twice", source, name)
		}
		seen[name] = true
	}
	return nil
}

// attachImports gives a definition the values of the modules it imports and
// folds them into its def_rev, so a changed variables module is a changed
// definition (rolling host restart, like settings).
func attachImports(def *Definition, modules map[string]map[string]any) error {
	if len(def.Imports) == 0 {
		return nil
	}
	values := make(map[string]any, len(def.Imports))
	names := append([]string(nil), def.Imports...)
	sort.Strings(names)
	for _, name := range names {
		module, ok := modules[name]
		if !ok {
			return fmt.Errorf("process %s: import names variables module %s, which is not loaded", def.Source, name)
		}
		values[name] = module
	}
	full, err := canonicalRevision(map[string]any{"definition": def.DefinitionRev, "imports": values})
	if err != nil {
		return fmt.Errorf("process %s: definition revision: %w", def.Source, err)
	}
	def.ImportValues = values
	def.DefinitionRev = full[:16]
	return nil
}

var variablesValidator struct {
	sync.RWMutex
	fn func(module string, values map[string]any) error
}

// RegisterVariablesValidator installs the domain check of variables modules
// (owner answer E-40: a module is validated for validity at load); nil
// removes it. LoadVariables runs it on every module.
func RegisterVariablesValidator(fn func(module string, values map[string]any) error) {
	variablesValidator.Lock()
	defer variablesValidator.Unlock()
	variablesValidator.fn = fn
}

func validateVariablesModule(module string, values map[string]any) error {
	variablesValidator.RLock()
	fn := variablesValidator.fn
	variablesValidator.RUnlock()
	if fn == nil {
		return nil
	}
	return fn(module, values)
}
