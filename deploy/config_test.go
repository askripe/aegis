package deploy

import (
	"net"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"

	appconfig "github.com/askripe/aegis/internal/config"
)

func TestSharedRoleConfiguration(t *testing.T) {
	catalog := loadCatalog(t)
	for _, expected := range deploymentExpectations {
		t.Run(expected.configRole, func(t *testing.T) {
			config := catalog.configs[expected.configRole]
			if config == nil {
				t.Fatal("missing parsed role configuration")
			}
			assertExactKeys(t, config, allowedTopLevelConfigKeys(expected.configRole))
			nats := mustMap(t, config, "nats")
			if got := mustString(t, nats, "url"); got != "nats://nats.nats-aegis.svc:4222" {
				t.Errorf("nats.url = %q", got)
			}
			parsedNATS, err := url.Parse(mustString(t, nats, "url"))
			if err != nil || (parsedNATS.Scheme != "nats" && parsedNATS.Scheme != "tls") || parsedNATS.Hostname() == "" {
				t.Errorf("invalid NATS URL: %#v, %v", parsedNATS, err)
			}
			if got := mustString(t, nats, "user"); got != "core" {
				t.Errorf("nats.user = %q", got)
			}
			if got := mustString(t, nats, "stream"); got != "AEGIS" {
				t.Errorf("nats.stream = %q", got)
			}
			assertListener(t, mustString(t, config, "admin", "listen"), 8081)

			telemetry := mustMap(t, config, "telemetry")
			assertExactKeys(t, telemetry, []string{"service_name", "traces"})
			if got := mustString(t, telemetry, "service_name"); got != "aegis" {
				t.Errorf("telemetry.service_name = %q", got)
			}
			traces := mustMap(t, telemetry, "traces")
			assertExactKeys(t, traces, []string{"exporter", "endpoint", "protocol", "sample_ratio"})
			if got := mustString(t, traces, "exporter"); got != "none" {
				t.Errorf("telemetry exporter = %q, want none for no telemetry egress by default", got)
			}
			if got := mustString(t, traces, "endpoint"); !strings.Contains(got, ":4317") {
				t.Errorf("OTLP endpoint = %q, want a collector endpoint ready for explicit opt-in", got)
			}
			if got := mustString(t, traces, "protocol"); got != "grpc" {
				t.Errorf("telemetry protocol = %q", got)
			}
			if got := mustFloat(t, traces, "sample_ratio"); got != 1.0 {
				t.Errorf("sample ratio = %v, want 1.0", got)
			}
		})
	}
}

func TestRoleConfigurationsLoadWithSelectedRole(t *testing.T) {
	catalog := loadCatalog(t)
	for _, expected := range deploymentExpectations {
		t.Run(expected.configRole, func(t *testing.T) {
			configMap := catalog.configMaps["aegis-"+expected.configRole+"-config"]
			raw := mustString(t, configMap, "data", "aegis.yaml")
			temporary := t.TempDir()
			authDir := filepath.Join(temporary, "auth")
			if err := os.Mkdir(authDir, 0o700); err != nil {
				t.Fatalf("create temporary auth directory: %v", err)
			}
			for _, filename := range expected.authItems {
				if err := os.WriteFile(filepath.Join(authDir, filename), []byte("test-only-credential\n"), 0o600); err != nil {
					t.Fatalf("write temporary credential %s: %v", filename, err)
				}
			}
			raw = strings.ReplaceAll(raw, "/etc/aegis/auth/", authDir+string(os.PathSeparator))
			configPath := filepath.Join(temporary, "aegis.yaml")
			if err := os.WriteFile(configPath, []byte(raw), 0o600); err != nil {
				t.Fatalf("write temporary role configuration: %v", err)
			}
			roles, err := appconfig.ParseRoles(expected.roleArg)
			if err != nil {
				t.Fatalf("parse role argument %q: %v", expected.roleArg, err)
			}
			loaded, err := appconfig.LoadV2(configPath, roles, func(name string) string {
				if name == "NATS_PASSWORD" {
					return "test-only-nats-password"
				}
				return ""
			})
			if err != nil {
				t.Fatalf("load %s with %s: %v", expected.configRole, expected.roleArg, err)
			}
			if loaded.NATS.Replicas != 3 || loaded.NATS.DuplicateWindow != 10*time.Minute {
				t.Errorf("shared NATS defaults = replicas %d, duplicate window %s", loaded.NATS.Replicas, loaded.NATS.DuplicateWindow)
			}
			if loaded.AdminListen != "0.0.0.0:8081" || loaded.Telemetry.Exporter != "none" {
				t.Errorf("shared listener/telemetry = %q/%q", loaded.AdminListen, loaded.Telemetry.Exporter)
			}
			switch expected.configRole {
			case "ingress":
				if loaded.Ingress == nil || loaded.Host != nil || loaded.Effector != nil {
					t.Errorf("ingress loaded unexpected role pointers: ingress=%p host=%p effector=%p", loaded.Ingress, loaded.Host, loaded.Effector)
				}
			case "host":
				if loaded.Host == nil || loaded.Ingress != nil || loaded.Effector != nil {
					t.Errorf("host loaded unexpected role pointers: ingress=%p host=%p effector=%p", loaded.Ingress, loaded.Host, loaded.Effector)
				}
			default:
				target := strings.TrimPrefix(expected.roleArg, "effector:")
				if loaded.Effector == nil || loaded.Effector.Target != target || loaded.Ingress != nil || loaded.Host != nil {
					t.Errorf("effector loaded unexpected roles: ingress=%p host=%p effector=%+v", loaded.Ingress, loaded.Host, loaded.Effector)
				}
			}
		})
	}
}

func TestIngressConfigurationAndAuthentication(t *testing.T) {
	catalog := loadCatalog(t)
	config := catalog.configs["ingress"]
	assertListener(t, mustString(t, config, "http", "listen"), 8080)
	ingress := mustMap(t, config, "ingress")
	assertExactKeys(t, ingress, []string{"dedup_window", "drain", "subject_prefix", "sources"})
	assertDuration(t, mustString(t, ingress, "dedup_window"), 10*time.Minute)
	assertDuration(t, mustString(t, ingress, "drain"), 5*time.Second)
	if got := mustString(t, ingress, "subject_prefix"); got != "aegis." {
		t.Errorf("subject prefix = %q, want production aegis.", got)
	}
	sources := mustMap(t, ingress, "sources")
	assertExactKeys(t, sources, []string{"alertmanager", "youtrack"})
	for source, principal := range map[string]string{"alertmanager": "alertmanager", "youtrack": "youtrack-workflow"} {
		t.Run(source, func(t *testing.T) {
			sourceConfig := mustMap(t, sources, source)
			assertExactKeys(t, sourceConfig, []string{"auth", "max_body"})
			if got := mustInt(t, sourceConfig, "max_body"); got != 4*1024*1024 {
				t.Errorf("max_body = %d, want 4 MiB in bytes", got)
			}
			auth := mustMap(t, sourceConfig, "auth")
			assertExactKeys(t, auth, []string{"kind", "header", "secret_files"})
			if got := mustString(t, auth, "kind"); got != "header" {
				t.Errorf("auth.kind = %q", got)
			}
			if got := mustString(t, auth, "header"); got != "X-Aegis-Token" {
				t.Errorf("auth.header = %q", got)
			}
			files := mustMap(t, auth, "secret_files")
			if len(files) != 1 {
				t.Fatalf("secret_files has %d principals, want one", len(files))
			}
			filename := mustString(t, files, principal)
			assertAuthFile(t, filename)
		})
	}
	for _, forbidden := range []string{"bots", "telegram", "procedures", "host", "effector", "effectors", "youtrack", "grafana"} {
		if _, exists := config[forbidden]; exists {
			t.Errorf("ingress configuration unexpectedly contains %s", forbidden)
		}
	}
}

func TestHostConfigurationHasNoExternalCredentials(t *testing.T) {
	catalog := loadCatalog(t)
	config := catalog.configs["host"]
	nats := mustMap(t, config, "nats")
	if got := mustString(t, nats, "kv_bucket"); got != "aegis" {
		t.Errorf("data bucket name = %q", got)
	}
	if got := mustString(t, nats, "records_bucket"); got != "aegis_records" {
		t.Errorf("records bucket name = %q", got)
	}
	if got := mustString(t, config, "procedures", "dir"); got != "/etc/aegis/procedures" {
		t.Errorf("procedures.dir = %q", got)
	}
	host := mustMap(t, config, "host")
	assertExactKeys(t, host, []string{"enable", "types", "drain", "mode"})
	assertStringsEqual(t, stringList(t, host, "enable"), []string{"*"})
	if got := len(mustMap(t, host, "types")); got != 0 {
		t.Errorf("host.types has %d overrides; the shared safe defaults should apply to every type", got)
	}
	assertDuration(t, mustString(t, host, "drain"), 25*time.Second)
	if got := mustString(t, host, "mode"); got != "normal" {
		t.Errorf("host.mode = %q", got)
	}
	registry := mustMap(t, config, "registry")
	assertExactKeys(t, registry, []string{"heartbeat", "ttl", "load_grace"})
	heartbeat := mustDuration(t, mustString(t, registry, "heartbeat"))
	ttl := mustDuration(t, mustString(t, registry, "ttl"))
	assertDuration(t, heartbeat.String(), 10*time.Second)
	assertDuration(t, ttl.String(), 30*time.Second)
	if ttl < 3*heartbeat {
		t.Errorf("registry ttl %s is less than three heartbeats %s", ttl, 3*heartbeat)
	}
	assertDuration(t, mustString(t, registry, "load_grace"), time.Minute)
	assertDuration(t, mustString(t, config, "outbox", "orphan_after"), 15*time.Minute)

	// IF-18 as amended by P-46 (owner answer E-35, F-536): the host carries
	// only the two YouTrack allow lists of CMD-15, no other youtrack key.
	assertExactKeys(t, mustMap(t, config, "youtrack"), []string{"allowed_states", "allowed_link_types"})
	// E-41: the host carries a copy of the base Grafana datasources and base
	// URL, never a Grafana token.
	assertExactKeys(t, mustMap(t, config, "grafana"), []string{"base_url", "datasources"})
	for _, forbidden := range []string{"http", "ingress", "effector", "effectors", "YOUTRACK_TOKEN", "GRAFANA_TOKEN"} {
		if _, exists := config[forbidden]; exists {
			t.Errorf("host configuration contains external or ingress configuration %s", forbidden)
		}
	}
	walkValues(config, nil, func(path []string, value any) {
		if len(path) == 0 {
			return
		}
		key := strings.ToLower(path[len(path)-1])
		if strings.Contains(key, "token") || strings.Contains(key, "credential") || strings.Contains(key, "authorization") {
			t.Errorf("host contains external credential setting %s", strings.Join(path, "."))
		}
	})
}

func TestEffectorConfigurationAndOperationBounds(t *testing.T) {
	catalog := loadCatalog(t)
	wantOperations := map[string][]string{
		"effector-youtrack": {
			"append_comment", "attach", "comment", "count_comments", "create_issue",
			"delete_comments", "get_issue", "link_issues", "list_attachments",
			"list_comments", "search_issues", "set_state", "update_fields",
		},
		"effector-grafana": {"dashboard", "render_panel", "search"},
		"effector-metrics": {"query", "query_range"},
		"effector-logs":    {"query_range"},
		"effector-alerts":  {"snapshot"},
		"effector-dryrun":  {"comment", "create_issue", "render_panel"},
	}
	for role, operations := range wantOperations {
		t.Run(role, func(t *testing.T) {
			config := catalog.configs[role]
			target := strings.TrimPrefix(role, "effector-")
			if got := mustString(t, config, "effector", "target"); got != target {
				t.Errorf("effector.target = %q, want %s", got, target)
			}
			effectors := mustMap(t, config, "effectors")
			assertExactKeys(t, effectors, []string{target})
			operationConfigs := mustMap(t, effectors, target)
			gotOperations := sortedKeys(operationConfigs)
			sort.Strings(operations)
			assertStringsEqual(t, gotOperations, operations)
			for _, operation := range operations {
				settings := mustMap(t, operationConfigs, operation)
				assertExactKeys(t, settings, []string{"concurrency"})
				concurrency := mustInt(t, settings, "concurrency")
				if concurrency < 1 || concurrency > 32 {
					t.Errorf("%s.%s concurrency = %d, want 1..32", target, operation, concurrency)
				}
			}
			registry := mustMap(t, config, "registry")
			assertExactKeys(t, registry, []string{"heartbeat", "ttl"})
			heartbeat := mustDuration(t, mustString(t, registry, "heartbeat"))
			ttl := mustDuration(t, mustString(t, registry, "ttl"))
			if heartbeat < 2*time.Second || heartbeat > 30*time.Second {
				t.Errorf("registry heartbeat = %s, outside 2s..30s", heartbeat)
			}
			if ttl < 3*heartbeat {
				t.Errorf("registry ttl %s is less than three heartbeats", ttl)
			}
			for _, forbidden := range []string{"http", "ingress", "procedures", "host", "outbox"} {
				if _, exists := config[forbidden]; exists {
					t.Errorf("effector configuration contains host or ingress key %s", forbidden)
				}
			}
		})
	}
}

func TestYouTrackEffectorConfiguration(t *testing.T) {
	catalog := loadCatalog(t)
	config := catalog.configs["effector-youtrack"]
	youtrack := mustMap(t, config, "youtrack")
	assertExactKeys(t, youtrack, []string{
		"base_url", "token_file", "projects", "create_grace", "allowed_states",
		"allowed_link_types", "writable_fields", "allowed_tags",
	})
	assertHTTPURL(t, mustString(t, youtrack, "base_url"))
	if got := mustString(t, youtrack, "token_file"); got != "/etc/aegis/auth/youtrack-token" {
		t.Errorf("token_file = %q", got)
	}
	assertAuthFile(t, mustString(t, youtrack, "token_file"))
	assertStringsEqual(t, stringList(t, youtrack, "projects"), []string{"SRE"})
	grace := mustDuration(t, mustString(t, youtrack, "create_grace"))
	if grace < 10*time.Second || grace > 300*time.Second {
		t.Errorf("create_grace = %s, outside 10s..300s", grace)
	}
	assertStringsEqual(t, stringList(t, youtrack, "allowed_states"), []string{"Done", "Duplicate"})
	assertStringsEqual(t, stringList(t, youtrack, "allowed_link_types"), []string{"Relates", "duplicates"})
	if got := len(mustSlice(t, youtrack, "writable_fields")); got != 0 {
		t.Errorf("writable_fields has %d entries, want closed default", got)
	}
	if got := len(mustSlice(t, youtrack, "allowed_tags")); got != 0 {
		t.Errorf("allowed_tags has %d entries, want closed default", got)
	}
	if _, exists := config["grafana"]; exists {
		t.Error("YouTrack effector holds Grafana configuration")
	}
}

func TestProcedureSettingsProjectsAreListedForYouTrack(t *testing.T) {
	catalog := loadCatalog(t)
	config := catalog.configs["effector-youtrack"]
	if config == nil {
		t.Fatal("missing effector-youtrack configuration")
	}
	listed := make(map[string]bool)
	for _, project := range stringList(t, mustMap(t, config, "youtrack"), "projects") {
		if project == "" {
			t.Errorf("youtrack.projects contains an empty project id")
			continue
		}
		listed[project] = true
	}
	if len(listed) == 0 {
		t.Fatal("youtrack.projects is empty, so the settings coverage check below proves nothing")
	}
	settingsDir := filepath.Join(deploymentRoot(t), "..", "procedures", "settings")
	entries, err := os.ReadDir(settingsDir)
	if err != nil {
		t.Fatalf("read procedure settings: %v", err)
	}
	used := make(map[string]string)
	files := 0
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		switch strings.ToLower(filepath.Ext(entry.Name())) {
		case ".yaml", ".yml", ".json":
		default:
			continue
		}
		files++
		content, err := os.ReadFile(filepath.Join(settingsDir, entry.Name()))
		if err != nil {
			t.Fatalf("read procedure setting %s: %v", entry.Name(), err)
		}
		for _, settings := range parseYAMLDocuments(t, "procedures/settings/"+entry.Name(), content) {
			walkValues(settings, nil, func(path []string, value any) {
				if len(path) == 0 {
					return
				}
				// A "project" member (or a "projects" list entry) of a settings
				// document names a YouTrack project the ticket module writes
				// to; schema documents carry "project" only as a key, whose
				// value is a mapping and therefore not collected here.
				switch path[len(path)-1] {
				case "project":
					project, ok := value.(string)
					if ok && project != "" {
						used[project] = "procedures/settings/" + entry.Name()
					}
				case "projects":
					items, ok := value.([]any)
					if !ok {
						return
					}
					for _, item := range items {
						project, ok := item.(string)
						if ok && project != "" {
							used[project] = "procedures/settings/" + entry.Name()
						}
					}
				}
			})
		}
	}
	if files == 0 {
		t.Fatal("no procedure settings files found")
	}
	if len(used) == 0 {
		t.Fatal("no shipped procedure setting uses a project, so the youtrack.projects coverage check proves nothing")
	}
	for project, source := range used {
		if !listed[project] {
			t.Errorf("%s uses project %q, but youtrack.projects of deploy/effectors.yaml does not list it", source, project)
		}
	}
}

func TestGrafanaEffectorConfiguration(t *testing.T) {
	catalog := loadCatalog(t)
	for _, role := range []string{"effector-grafana", "effector-metrics", "effector-logs", "effector-alerts"} {
		t.Run(role, func(t *testing.T) {
			config := catalog.configs[role]
			grafana := mustMap(t, config, "grafana")
			assertExactKeys(t, grafana, []string{"base_url", "org_id", "token_file", "render_scale", "datasources"})
			baseURL := mustString(t, grafana, "base_url")
			assertHTTPURL(t, baseURL)
			if baseURL != "https://grafana.example" {
				t.Errorf("base_url = %q, must match the shipped enrichment link base", baseURL)
			}
			if got := mustInt(t, grafana, "org_id"); got <= 0 {
				t.Errorf("org_id = %d, want positive", got)
			}
			if got := mustString(t, grafana, "token_file"); got != "/etc/aegis/auth/grafana-token" {
				t.Errorf("token_file = %q", got)
			}
			assertAuthFile(t, mustString(t, grafana, "token_file"))
			if got := mustInt(t, grafana, "render_scale"); got < 1 || got > 3 {
				t.Errorf("render_scale = %d, want 1..3", got)
			}
			datasources := mustMap(t, grafana, "datasources")
			assertExactKeys(t, datasources, []string{"vm", "loki"})
			aliasPattern := regexp.MustCompile(`^[a-z][a-z0-9_]{0,30}$`)
			uidPattern := regexp.MustCompile(`^[A-Za-z0-9_-]{1,40}$`)
			for alias, wantUID := range map[string]string{"vm": "victoria-metrics", "loki": "loki"} {
				if !aliasPattern.MatchString(alias) {
					t.Errorf("invalid datasource alias %q", alias)
				}
				datasource := mustMap(t, datasources, alias)
				assertExactKeys(t, datasource, []string{"uid"})
				uid := mustString(t, datasource, "uid")
				if !uidPattern.MatchString(uid) {
					t.Errorf("datasource %s has invalid uid %q", alias, uid)
				}
				if uid != wantUID {
					t.Errorf("datasource %s uid = %q, want %q", alias, uid, wantUID)
				}
			}
			if _, exists := config["youtrack"]; exists {
				t.Error("Grafana-family effector holds YouTrack configuration")
			}
		})
	}
}

func TestDryRunHasNoUpstreamConfiguration(t *testing.T) {
	catalog := loadCatalog(t)
	config := catalog.configs["effector-dryrun"]
	for _, forbidden := range []string{"youtrack", "grafana", "http", "ingress", "procedures", "host", "outbox"} {
		if _, exists := config[forbidden]; exists {
			t.Errorf("dry-run contains external or another role's configuration %s", forbidden)
		}
	}
	walkValues(config, nil, func(path []string, value any) {
		if len(path) == 0 {
			return
		}
		key := strings.ToLower(path[len(path)-1])
		if strings.Contains(key, "token") || strings.Contains(key, "credential") || strings.Contains(key, "base_url") {
			t.Errorf("dry-run contains upstream setting %s", strings.Join(path, "."))
		}
	})
}

func TestConfiguredAuthFilesMatchSecretMountItems(t *testing.T) {
	catalog := loadCatalog(t)
	for _, expected := range deploymentExpectations {
		t.Run(expected.configRole, func(t *testing.T) {
			config := catalog.configs[expected.configRole]
			var configuredFiles []string
			walkValues(config, nil, func(path []string, value any) {
				if len(path) == 0 {
					return
				}
				key := path[len(path)-1]
				if key == "token_file" || (len(path) >= 2 && path[len(path)-2] == "secret_files") {
					filename, ok := value.(string)
					if !ok {
						t.Errorf("auth file at %s is %T", strings.Join(path, "."), value)
						return
					}
					assertAuthFile(t, filename)
					configuredFiles = append(configuredFiles, pathpkgBase(filename))
				}
			})
			var mountedFiles []string
			for _, filename := range expected.authItems {
				mountedFiles = append(mountedFiles, filename)
			}
			sort.Strings(configuredFiles)
			sort.Strings(mountedFiles)
			assertStringsEqual(t, configuredFiles, mountedFiles)
		})
	}
}

func TestShippedProcedureTargetsHaveConfiguredEffectors(t *testing.T) {
	catalog := loadCatalog(t)
	rolesByTarget := make(map[string]string)
	for _, expected := range deploymentExpectations {
		if target, ok := strings.CutPrefix(expected.roleArg, "effector:"); ok {
			rolesByTarget[target] = expected.configRole
		}
	}
	processDir := filepath.Join(deploymentRoot(t), "..", "procedures", "processes")
	entries, err := os.ReadDir(processDir)
	if err != nil {
		t.Fatalf("read shipped process definitions: %v", err)
	}
	if len(entries) == 0 {
		t.Fatal("no shipped process definitions found")
	}
	seenExternal := make(map[string]bool)
	files := 0
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".yaml" {
			continue
		}
		files++
		content, err := os.ReadFile(filepath.Join(processDir, entry.Name()))
		if err != nil {
			t.Fatalf("read process definition %s: %v", entry.Name(), err)
		}
		documents := parseYAMLDocumentsAllowingAliases(t, "procedures/processes/"+entry.Name(), content)
		if len(documents) != 1 {
			t.Fatalf("process definition %s has %d documents, want one", entry.Name(), len(documents))
		}
		rawTargets, exists := documents[0]["targets"]
		if !exists {
			continue
		}
		targets, ok := rawTargets.([]any)
		if !ok {
			t.Fatalf("process definition %s targets is %T, want a list", entry.Name(), rawTargets)
		}
		for _, rawTarget := range targets {
			target, ok := rawTarget.(string)
			if !ok || target == "" {
				t.Errorf("process definition %s has invalid target %#v", entry.Name(), rawTarget)
				continue
			}
			targetName, operation, external := strings.Cut(target, ".")
			if !external || targetName == "store" || targetName == "objects" || targetName == "proc" {
				continue
			}
			seenExternal[targetName] = true
			role, exists := rolesByTarget[targetName]
			if !exists {
				t.Errorf("process definition %s requires target %s, but no effector Deployment serves it", entry.Name(), target)
				continue
			}
			operations := mustMap(t, catalog.configs[role], "effectors", targetName)
			if _, exists := operations[operation]; !exists {
				t.Errorf("process definition %s requires %s, but %s has no concurrency block for %s", entry.Name(), target, role, operation)
			}
		}
	}
	if files == 0 {
		t.Fatal("no YAML process definitions found")
	}
	for _, target := range []string{"youtrack", "grafana", "metrics", "logs", "alerts"} {
		if !seenExternal[target] {
			t.Errorf("no shipped procedure target exercised the required %s effector coverage check", target)
		}
	}
}

func TestGrafanaFamilyMatchesShippedEnrichmentSettings(t *testing.T) {
	catalog := loadCatalog(t)
	content := readParentFile(t, "procedures/settings/enrichment.yaml")
	documents := parseYAMLDocuments(t, "procedures/settings/enrichment.yaml", content)
	if len(documents) != 1 {
		t.Fatalf("enrichment settings contain %d documents, want one", len(documents))
	}
	settings := documents[0]
	wantBaseURL := mustString(t, settings, "links", "grafana_base")
	usedAliases := make(map[string]bool)
	walkValues(settings, nil, func(path []string, value any) {
		if len(path) == 0 || path[len(path)-1] != "datasource" {
			return
		}
		alias, ok := value.(string)
		if !ok || alias == "" {
			t.Errorf("enrichment datasource at %s is %#v, want a non-empty alias", strings.Join(path, "."), value)
			return
		}
		usedAliases[alias] = true
	})
	if !usedAliases["vm"] {
		t.Fatal("enrichment settings do not exercise the vm alias check")
	}
	// The logs.query_range operation also requires the closed loki alias even
	// when the current example settings contain only metrics queries.
	usedAliases["loki"] = true
	for _, role := range []string{"effector-grafana", "effector-metrics", "effector-logs", "effector-alerts"} {
		config := catalog.configs[role]
		if got := mustString(t, config, "grafana", "base_url"); got != wantBaseURL {
			t.Errorf("%s base_url = %q, enrichment links.grafana_base = %q", role, got, wantBaseURL)
		}
		datasources := mustMap(t, config, "grafana", "datasources")
		for alias := range usedAliases {
			if _, exists := datasources[alias]; !exists {
				t.Errorf("%s has no datasource alias %q required by shipped enrichment operations", role, alias)
			}
		}
	}
}

func allowedTopLevelConfigKeys(role string) []string {
	switch role {
	case "ingress":
		return []string{"nats", "http", "admin", "ingress", "telemetry"}
	case "host":
		return []string{"nats", "admin", "procedures", "host", "registry", "outbox", "youtrack", "grafana", "telemetry"}
	case "effector-youtrack":
		return []string{"nats", "admin", "effector", "effectors", "registry", "youtrack", "telemetry"}
	case "effector-grafana", "effector-metrics", "effector-logs", "effector-alerts":
		return []string{"nats", "admin", "effector", "effectors", "registry", "grafana", "telemetry"}
	case "effector-dryrun":
		return []string{"nats", "admin", "effector", "effectors", "registry", "telemetry"}
	default:
		return nil
	}
}

func assertExactKeys(t *testing.T, object map[string]any, allowed []string) {
	t.Helper()
	allowedSet := make(map[string]bool, len(allowed))
	for _, key := range allowed {
		if allowedSet[key] {
			t.Fatalf("test allowed-key list contains duplicate %q", key)
		}
		allowedSet[key] = true
	}
	for key := range object {
		if !allowedSet[key] {
			t.Errorf("unexpected configuration key %q; allowed keys are %v", key, allowed)
		}
	}
	for _, key := range allowed {
		if _, exists := object[key]; !exists {
			t.Errorf("missing required configuration key %q", key)
		}
	}
}

func assertListener(t *testing.T, listener string, port int) {
	t.Helper()
	host, decimalPort, err := net.SplitHostPort(listener)
	if err != nil || host != "0.0.0.0" || decimalPort == "" {
		t.Fatalf("invalid listener %q: %v", listener, err)
	}
	if decimalPort != "8080" && decimalPort != "8081" {
		t.Errorf("listener port = %s, want fixed hook/admin port", decimalPort)
	}
	if (port == 8080 && decimalPort != "8080") || (port == 8081 && decimalPort != "8081") {
		t.Errorf("listener = %q, want port %d", listener, port)
	}
}

func assertHTTPURL(t *testing.T, raw string) {
	t.Helper()
	parsed, err := url.Parse(raw)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Hostname() == "" {
		t.Errorf("invalid upstream HTTP URL %q: %v", raw, err)
	}
	if parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		t.Errorf("upstream URL %q contains credentials, query, or fragment", raw)
	}
}

func assertAuthFile(t *testing.T, filename string) {
	t.Helper()
	if !path.IsAbs(filename) || path.Clean(filename) != filename || !strings.HasPrefix(filename, "/etc/aegis/auth/") {
		t.Errorf("auth file %q is not a clean absolute path below /etc/aegis/auth", filename)
	}
	if path.Base(filename) == "." || path.Base(filename) == "/" || strings.Contains(filename, "..") {
		t.Errorf("auth file %q is not a regular file path", filename)
	}
}

func assertDuration(t *testing.T, text string, expected time.Duration) {
	t.Helper()
	if got := mustDuration(t, text); got != expected {
		t.Errorf("duration %q = %s, want %s", text, got, expected)
	}
}

func mustDuration(t *testing.T, text string) time.Duration {
	t.Helper()
	duration, err := time.ParseDuration(text)
	if err != nil || duration <= 0 {
		t.Fatalf("invalid positive duration %q: %v", text, err)
	}
	return duration
}

func pathpkgBase(filename string) string {
	return path.Base(filename)
}

// TestHostAndYouTrackEffectorAllowListsEqual pins the second deploy test of
// the owner's answer E-35 (F-536 option (a), amendment P-46): the host's
// youtrack.allowed_states and youtrack.allowed_link_types equal the YouTrack
// effector's lists, so CMD-15's load check and the effector's write check use
// one set of values.
func TestHostAndYouTrackEffectorAllowListsEqual(t *testing.T) {
	catalog := loadCatalog(t)
	host := mustMap(t, catalog.configs["host"], "youtrack")
	effector := mustMap(t, catalog.configs["effector-youtrack"], "youtrack")
	for _, key := range []string{"allowed_states", "allowed_link_types"} {
		hostList, effectorList := stringList(t, host, key), stringList(t, effector, key)
		if len(hostList) == 0 {
			t.Errorf("host youtrack.%s is empty", key)
		}
		assertStringsEqual(t, hostList, effectorList)
	}
}

// TestHostGrafanaCopyEqualsEffectors pins the deploy test of the owner's answer
// E-41: the host copy of grafana.base_url and grafana.datasources equals the
// configuration of every Grafana-family effector.
func TestHostGrafanaCopyEqualsEffectors(t *testing.T) {
	catalog := loadCatalog(t)
	host := mustMap(t, catalog.configs["host"], "grafana")
	hostBase := mustString(t, host, "base_url")
	hostDatasources := mustMap(t, host, "datasources")
	for _, role := range []string{"effector-grafana", "effector-metrics", "effector-logs", "effector-alerts"} {
		grafana := mustMap(t, catalog.configs[role], "grafana")
		if got := mustString(t, grafana, "base_url"); got != hostBase {
			t.Errorf("%s grafana.base_url %q differs from the host copy %q", role, got, hostBase)
		}
		datasources := mustMap(t, grafana, "datasources")
		if len(datasources) != len(hostDatasources) {
			t.Errorf("%s datasources %v differ from the host copy %v", role, datasources, hostDatasources)
		}
		for alias, raw := range datasources {
			want, _ := raw.(map[string]any)
			have, _ := hostDatasources[alias].(map[string]any)
			if have == nil || want["uid"] != have["uid"] {
				t.Errorf("%s datasource %s uid %v differs from the host copy %v", role, alias, want["uid"], have)
			}
		}
	}
}
