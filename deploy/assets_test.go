package deploy

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

type assetDocument struct {
	path  string
	index int
	data  map[string]any
}

type assetCatalog struct {
	root       string
	files      map[string][]byte
	yamlDocs   []assetDocument
	jsonDocs   map[string]map[string]any
	resources  map[string]assetDocument
	configMaps map[string]map[string]any
	configs    map[string]map[string]any
}

func deploymentRoot(t *testing.T) string {
	t.Helper()
	_, filename, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("locate deployment test source")
	}
	return filepath.Dir(filename)
}

func loadCatalog(t *testing.T) *assetCatalog {
	t.Helper()
	root := deploymentRoot(t)
	catalog := &assetCatalog{
		root:       root,
		files:      make(map[string][]byte),
		jsonDocs:   make(map[string]map[string]any),
		resources:  make(map[string]assetDocument),
		configMaps: make(map[string]map[string]any),
		configs:    make(map[string]map[string]any),
	}

	var names []string
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		ext := strings.ToLower(filepath.Ext(entry.Name()))
		if ext != ".yaml" && ext != ".yml" && ext != ".json" {
			return nil
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		names = append(names, filepath.ToSlash(rel))
		return nil
	})
	if err != nil {
		t.Fatalf("discover deployment assets: %v", err)
	}
	sort.Strings(names)
	if len(names) == 0 {
		t.Fatal("no YAML or JSON deployment assets found")
	}

	for _, name := range names {
		content, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(name)))
		if err != nil {
			t.Fatalf("read asset %s: %v", name, err)
		}
		catalog.files[name] = content
		switch strings.ToLower(filepath.Ext(name)) {
		case ".yaml", ".yml":
			docs := parseYAMLDocuments(t, name, content)
			for i, data := range docs {
				doc := assetDocument{path: name, index: i, data: data}
				catalog.yamlDocs = append(catalog.yamlDocs, doc)
				kind := mustString(t, data, "kind")
				if kind == "Kustomization" {
					continue
				}
				mustString(t, data, "apiVersion")
				resourceName := mustString(t, data, "metadata", "name")
				key := kind + "/" + resourceName
				if previous, exists := catalog.resources[key]; exists {
					t.Fatalf("duplicate resource %s in %s and %s", key, previous.path, name)
				}
				catalog.resources[key] = doc
				if kind == "ConfigMap" {
					catalog.configMaps[resourceName] = data
				}
			}
		case ".json":
			catalog.jsonDocs[name] = parseJSONObject(t, name, content)
		}
	}

	for name, configMap := range catalog.configMaps {
		if !strings.HasPrefix(name, "aegis-") || !strings.HasSuffix(name, "-config") {
			continue
		}
		data := mustMap(t, configMap, "data")
		raw, exists := data["aegis.yaml"]
		if !exists {
			continue
		}
		text, ok := raw.(string)
		if !ok {
			t.Fatalf("ConfigMap %s aegis.yaml is %T, want string", name, raw)
		}
		docs := parseYAMLDocuments(t, name+"/aegis.yaml", []byte(text))
		if len(docs) != 1 {
			t.Fatalf("ConfigMap %s contains %d configuration documents, want 1", name, len(docs))
		}
		role := strings.TrimSuffix(strings.TrimPrefix(name, "aegis-"), "-config")
		if _, exists := catalog.configs[role]; exists {
			t.Fatalf("duplicate role configuration for %s", role)
		}
		catalog.configs[role] = docs[0]
	}
	return catalog
}

func validateYAMLStructure(name string, content []byte) error {
	decoder := yaml.NewDecoder(bytes.NewReader(content))
	for index := 0; ; index++ {
		var document yaml.Node
		err := decoder.Decode(&document)
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return fmt.Errorf("%s document %d: %w", name, index+1, err)
		}
		for _, root := range document.Content {
			if err := validateYAMLNode(root); err != nil {
				return fmt.Errorf("%s document %d: %w", name, index+1, err)
			}
		}
	}
}

func validateYAMLNode(node *yaml.Node) error {
	if node == nil {
		return nil
	}
	if node.Kind == yaml.AliasNode || node.Anchor != "" {
		return fmt.Errorf("YAML anchors and aliases are not allowed at line %d", node.Line)
	}
	switch node.Kind {
	case yaml.MappingNode:
		seen := make(map[string]bool, len(node.Content)/2)
		for index := 0; index+1 < len(node.Content); index += 2 {
			key := node.Content[index]
			if err := validateYAMLNode(key); err != nil {
				return err
			}
			if key.Value == "<<" {
				return fmt.Errorf("YAML merge keys are not allowed at line %d", key.Line)
			}
			if key.Kind != yaml.ScalarNode || key.Tag != "!!str" {
				return fmt.Errorf("non-string mapping key at line %d", key.Line)
			}
			if seen[key.Value] {
				return fmt.Errorf("duplicate mapping key %q at line %d", key.Value, key.Line)
			}
			seen[key.Value] = true
			if err := validateYAMLNode(node.Content[index+1]); err != nil {
				return err
			}
		}
	case yaml.SequenceNode, yaml.DocumentNode:
		for _, child := range node.Content {
			if err := validateYAMLNode(child); err != nil {
				return err
			}
		}
	}
	return nil
}

func parseYAMLDocuments(t *testing.T, name string, content []byte) []map[string]any {
	t.Helper()
	if err := validateYAMLStructure(name, content); err != nil {
		t.Fatalf("invalid YAML structure: %v", err)
	}
	return decodeYAMLDocuments(t, name, content)
}

func parseYAMLDocumentsAllowingAliases(t *testing.T, name string, content []byte) []map[string]any {
	t.Helper()
	return decodeYAMLDocuments(t, name, content)
}

func decodeYAMLDocuments(t *testing.T, name string, content []byte) []map[string]any {
	t.Helper()
	decoder := yaml.NewDecoder(bytes.NewReader(content))
	var docs []map[string]any
	for index := 0; ; index++ {
		var raw any
		err := decoder.Decode(&raw)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("parse YAML %s document %d: %v", name, index+1, err)
		}
		if raw == nil {
			t.Fatalf("YAML %s document %d is empty", name, index+1)
		}
		normalized, ok := normalizeYAML(t, name, raw).(map[string]any)
		if !ok {
			t.Fatalf("YAML %s document %d is not a mapping", name, index+1)
		}
		docs = append(docs, normalized)
	}
	if len(docs) == 0 {
		t.Fatalf("YAML %s contains no documents", name)
	}
	return docs
}

func normalizeYAML(t *testing.T, name string, value any) any {
	t.Helper()
	switch typed := value.(type) {
	case map[string]any:
		result := make(map[string]any, len(typed))
		for key, child := range typed {
			result[key] = normalizeYAML(t, name, child)
		}
		return result
	case map[any]any:
		result := make(map[string]any, len(typed))
		for key, child := range typed {
			text, ok := key.(string)
			if !ok {
				t.Fatalf("YAML %s contains non-string mapping key %v", name, key)
			}
			result[text] = normalizeYAML(t, name, child)
		}
		return result
	case []any:
		result := make([]any, len(typed))
		for i, child := range typed {
			result[i] = normalizeYAML(t, name, child)
		}
		return result
	default:
		return value
	}
}

func parseJSONObject(t *testing.T, name string, content []byte) map[string]any {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewReader(content))
	decoder.UseNumber()
	var raw any
	if err := decoder.Decode(&raw); err != nil {
		t.Fatalf("parse JSON %s: %v", name, err)
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		t.Fatalf("JSON %s has trailing content: %v", name, err)
	}
	var duplicateKeyProbe any
	if err := yaml.Unmarshal(content, &duplicateKeyProbe); err != nil {
		t.Fatalf("JSON %s has duplicate keys or invalid structure: %v", name, err)
	}
	object, ok := raw.(map[string]any)
	if !ok {
		t.Fatalf("JSON %s is %T, want an object", name, raw)
	}
	return object
}

func resource(t *testing.T, catalog *assetCatalog, kind, name string) map[string]any {
	t.Helper()
	doc, exists := catalog.resources[kind+"/"+name]
	if !exists {
		t.Fatalf("missing resource %s/%s", kind, name)
	}
	return doc.data
}

func lookup(value any, path ...string) (any, bool) {
	current := value
	for _, key := range path {
		object, ok := current.(map[string]any)
		if !ok {
			return nil, false
		}
		current, ok = object[key]
		if !ok {
			return nil, false
		}
	}
	return current, true
}

func mustGet(t *testing.T, value any, path ...string) any {
	t.Helper()
	got, exists := lookup(value, path...)
	if !exists || got == nil {
		t.Fatalf("missing value at %s", strings.Join(path, "."))
	}
	return got
}

func mustMap(t *testing.T, value any, path ...string) map[string]any {
	t.Helper()
	got := mustGet(t, value, path...)
	object, ok := got.(map[string]any)
	if !ok {
		t.Fatalf("value at %s is %T, want mapping", strings.Join(path, "."), got)
	}
	return object
}

func mustSlice(t *testing.T, value any, path ...string) []any {
	t.Helper()
	got := mustGet(t, value, path...)
	slice, ok := got.([]any)
	if !ok {
		t.Fatalf("value at %s is %T, want sequence", strings.Join(path, "."), got)
	}
	return slice
}

func mustString(t *testing.T, value any, path ...string) string {
	t.Helper()
	got := mustGet(t, value, path...)
	text, ok := got.(string)
	if !ok || text == "" {
		t.Fatalf("value at %s is %#v, want non-empty string", strings.Join(path, "."), got)
	}
	return text
}

func mustBool(t *testing.T, value any, path ...string) bool {
	t.Helper()
	got := mustGet(t, value, path...)
	boolean, ok := got.(bool)
	if !ok {
		t.Fatalf("value at %s is %T, want boolean", strings.Join(path, "."), got)
	}
	return boolean
}

func mustInt(t *testing.T, value any, path ...string) int {
	t.Helper()
	got := mustGet(t, value, path...)
	integer, ok := numericInt(got)
	if !ok {
		t.Fatalf("value at %s is %#v, want integer", strings.Join(path, "."), got)
	}
	return integer
}

func mustFloat(t *testing.T, value any, path ...string) float64 {
	t.Helper()
	got := mustGet(t, value, path...)
	switch number := got.(type) {
	case int:
		return float64(number)
	case int64:
		return float64(number)
	case float64:
		return number
	case json.Number:
		parsed, err := number.Float64()
		if err == nil {
			return parsed
		}
	}
	t.Fatalf("value at %s is %#v, want number", strings.Join(path, "."), got)
	return 0
}

func numericInt(value any) (int, bool) {
	switch number := value.(type) {
	case int:
		return number, true
	case int8:
		return int(number), true
	case int16:
		return int(number), true
	case int32:
		return int(number), true
	case int64:
		return int(number), int64(int(number)) == number
	case uint:
		return int(number), uint(int(number)) == number
	case uint64:
		return int(number), uint64(int(number)) == number
	case float64:
		return int(number), number == float64(int(number))
	case json.Number:
		parsed, err := strconv.Atoi(number.String())
		return parsed, err == nil
	default:
		return 0, false
	}
}

func podSpec(t *testing.T, deployment map[string]any) map[string]any {
	t.Helper()
	return mustMap(t, deployment, "spec", "template", "spec")
}

func onlyContainer(t *testing.T, deployment map[string]any) map[string]any {
	t.Helper()
	containers := mustSlice(t, podSpec(t, deployment), "containers")
	if len(containers) != 1 {
		t.Fatalf("Deployment %s has %d containers, want exactly one", mustString(t, deployment, "metadata", "name"), len(containers))
	}
	container, ok := containers[0].(map[string]any)
	if !ok {
		t.Fatalf("container is %T, want mapping", containers[0])
	}
	return container
}

func stringList(t *testing.T, value any, path ...string) []string {
	t.Helper()
	items := mustSlice(t, value, path...)
	result := make([]string, len(items))
	for i, item := range items {
		text, ok := item.(string)
		if !ok {
			t.Fatalf("value at %s[%d] is %T, want string", strings.Join(path, "."), i, item)
		}
		result[i] = text
	}
	return result
}

func assertStringsEqual(t *testing.T, got, want []string) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("strings differ:\n got: %#v\nwant: %#v", got, want)
	}
}

func sortedKeys[V any](values map[string]V) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func walkValues(value any, path []string, visit func([]string, any)) {
	visit(path, value)
	switch typed := value.(type) {
	case map[string]any:
		for _, key := range sortedKeys(typed) {
			walkValues(typed[key], append(append([]string(nil), path...), key), visit)
		}
	case []any:
		for i, child := range typed {
			walkValues(child, append(append([]string(nil), path...), strconv.Itoa(i)), visit)
		}
	}
}

func requireSubset(t *testing.T, actual map[string]any, expected map[string]string) {
	t.Helper()
	for key, want := range expected {
		value, exists := actual[key]
		if !exists {
			t.Fatalf("missing label or selector %q", key)
		}
		if value != want {
			t.Fatalf("label or selector %q = %#v, want %q", key, value, want)
		}
	}
}

func assertDeepEqual(t *testing.T, got, want any, description string) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s differs:\n got: %#v\nwant: %#v", description, got, want)
	}
}

func readParentFile(t *testing.T, relative string) []byte {
	t.Helper()
	path := filepath.Clean(filepath.Join(deploymentRoot(t), "..", relative))
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return content
}

func TestAssetDiscoveryIsComplete(t *testing.T) {
	catalog := loadCatalog(t)
	wantFiles := []string{
		"dashboard-configmap.yaml",
		"dashboard.json",
		"effectors.yaml",
		"host.yaml",
		"ingress.yaml",
		"kustomization.yaml",
		"monitoring.yaml",
		"query-effectors.yaml",
		"service.yaml",
		"shadow/effectors.yaml",
		"shadow/kustomization.yaml",
	}
	assertStringsEqual(t, sortedKeys(catalog.files), wantFiles)

	wantResources := map[string]int{
		"ConfigMap":      9,
		"Deployment":     8,
		"Service":        1,
		"PodMonitor":     1,
		"PrometheusRule": 1,
	}
	gotResources := make(map[string]int)
	for _, doc := range catalog.yamlDocs {
		kind := mustString(t, doc.data, "kind")
		if kind != "Kustomization" {
			gotResources[kind]++
			labels := mustMap(t, doc.data, "metadata", "labels")
			requireSubset(t, labels, map[string]string{"app": "aegis", "app.kubernetes.io/name": "aegis"})
		}
	}
	assertDeepEqual(t, gotResources, wantResources, "resource inventory")
	if len(catalog.configs) != 8 {
		t.Fatalf("parsed %d role configurations, want 8", len(catalog.configs))
	}
	if len(catalog.jsonDocs) != 1 || catalog.jsonDocs["dashboard.json"] == nil {
		t.Fatalf("parsed JSON documents = %#v, want only dashboard.json", sortedKeys(catalog.jsonDocs))
	}
}

func TestKustomizationIncludesEveryResourceFile(t *testing.T) {
	catalog := loadCatalog(t)
	var kustomization map[string]any
	for _, doc := range catalog.yamlDocs {
		if doc.path != "kustomization.yaml" || mustString(t, doc.data, "kind") != "Kustomization" {
			continue
		}
		if kustomization != nil {
			t.Fatal("multiple base Kustomization documents")
		}
		kustomization = doc.data
	}
	if kustomization == nil {
		t.Fatal("missing Kustomization")
	}
	if got := mustString(t, kustomization, "apiVersion"); got != "kustomize.config.k8s.io/v1beta1" {
		t.Fatalf("kustomization apiVersion = %q", got)
	}
	resources := stringList(t, kustomization, "resources")
	sort.Strings(resources)
	want := []string{
		"dashboard-configmap.yaml",
		"effectors.yaml",
		"host.yaml",
		"ingress.yaml",
		"monitoring.yaml",
		"query-effectors.yaml",
		"service.yaml",
	}
	assertStringsEqual(t, resources, want)
	for _, name := range resources {
		if _, exists := catalog.files[name]; !exists {
			t.Errorf("kustomization references missing file %s", name)
		}
	}
}

func TestYAMLStructureValidationRejectsAmbiguousDocuments(t *testing.T) {
	valid := []byte("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: aegis-test\ndata:\n  aegis.yaml: |\n    nats:\n      url: nats://nats.nats-aegis.svc:4222\n")
	if err := validateYAMLStructure("valid.yaml", valid); err != nil {
		t.Fatalf("valid YAML rejected: %v", err)
	}
	for _, test := range []struct {
		name    string
		content string
		want    string
	}{
		{name: "duplicate key", content: "kind: ConfigMap\nkind: Deployment\n", want: "duplicate mapping key"},
		{name: "anchor", content: "base: &base\n  key: value\n", want: "anchors and aliases"},
		{name: "alias", content: "base: &base value\ncopy: *base\n", want: "anchors and aliases"},
		{name: "merge key", content: "<<:\n  inherited: value\n", want: "merge keys"},
		{name: "non-string key", content: "1: numeric\n", want: "non-string mapping key"},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := validateYAMLStructure("invalid.yaml", []byte(test.content))
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("validation error = %v, want text %q", err, test.want)
			}
		})
	}
}

func TestEveryAssetIsUTF8AndHasNoMergedDocuments(t *testing.T) {
	catalog := loadCatalog(t)
	for name, content := range catalog.files {
		if !json.Valid(content) && strings.HasSuffix(name, ".json") {
			t.Errorf("%s is not valid standalone JSON", name)
		}
		if bytes.Contains(content, []byte("\x00")) {
			t.Errorf("%s contains a NUL byte", name)
		}
		if bytes.Contains(content, []byte("\r")) {
			t.Errorf("%s contains non-Unix line endings", name)
		}
	}
	for name, config := range catalog.configMaps {
		data := mustMap(t, config, "data")
		for key, value := range data {
			if _, ok := value.(string); !ok {
				t.Errorf("ConfigMap %s data.%s is %T, want string", name, key, value)
			}
		}
	}
}
