package deploy

import (
	"path"
	"sort"
	"strings"
	"testing"
)

type deploymentExpectation struct {
	configRole string
	name       string
	roleArg    string
	replicas   int
	grace      int
	authItems  map[string]string
	// shadowOnly marks a Deployment that ships in the deploy/shadow overlay
	// (MIG-4 shadow phase, removed by MIG-7) and is therefore not part of the
	// base launch set documented in the runbook's Deployment table.
	shadowOnly bool
}

var deploymentExpectations = []deploymentExpectation{
	{
		configRole: "ingress",
		name:       "aegis-ingress",
		roleArg:    "ingress",
		replicas:   3,
		grace:      30,
		authItems: map[string]string{
			"ALERTMANAGER_HOOK_TOKEN": "alertmanager",
			"YOUTRACK_HOOK_TOKEN":     "youtrack-hook",
		},
	},
	{configRole: "host", name: "aegis-host", roleArg: "host", replicas: 2, grace: 45},
	{
		configRole: "effector-youtrack",
		name:       "aegis-effector-youtrack",
		roleArg:    "effector:youtrack",
		replicas:   1,
		grace:      55,
		authItems:  map[string]string{"YOUTRACK_TOKEN": "youtrack-token"},
	},
	{
		configRole: "effector-grafana",
		name:       "aegis-effector-grafana",
		roleArg:    "effector:grafana",
		replicas:   1,
		grace:      55,
		authItems:  map[string]string{"GRAFANA_TOKEN": "grafana-token"},
	},
	{
		configRole: "effector-metrics",
		name:       "aegis-effector-metrics",
		roleArg:    "effector:metrics",
		replicas:   1,
		grace:      55,
		authItems:  map[string]string{"GRAFANA_TOKEN": "grafana-token"},
	},
	{
		configRole: "effector-logs",
		name:       "aegis-effector-logs",
		roleArg:    "effector:logs",
		replicas:   1,
		grace:      55,
		authItems:  map[string]string{"GRAFANA_TOKEN": "grafana-token"},
	},
	{
		configRole: "effector-alerts",
		name:       "aegis-effector-alerts",
		roleArg:    "effector:alerts",
		replicas:   1,
		grace:      55,
		authItems:  map[string]string{"GRAFANA_TOKEN": "grafana-token"},
	},
	{configRole: "effector-dryrun", name: "aegis-effector-dryrun", roleArg: "effector:dryrun", replicas: 1, grace: 30, shadowOnly: true},
}

func TestDeploymentRolesReplicasAndRollout(t *testing.T) {
	catalog := loadCatalog(t)
	for _, expected := range deploymentExpectations {
		t.Run(expected.name, func(t *testing.T) {
			deployment := resource(t, catalog, "Deployment", expected.name)
			if got := mustString(t, deployment, "apiVersion"); got != "apps/v1" {
				t.Errorf("apiVersion = %q, want apps/v1", got)
			}
			if got := mustInt(t, deployment, "spec", "replicas"); got != expected.replicas {
				t.Errorf("replicas = %d, want %d", got, expected.replicas)
			}
			selector := mustMap(t, deployment, "spec", "selector", "matchLabels")
			requireSubset(t, selector, map[string]string{"app": "aegis", "role": expected.configRole})
			labels := mustMap(t, deployment, "spec", "template", "metadata", "labels")
			requireSubset(t, labels, map[string]string{
				"app":                         "aegis",
				"role":                        expected.configRole,
				"app.kubernetes.io/name":      "aegis",
				"app.kubernetes.io/component": expected.configRole,
				"app.kubernetes.io/version":   "v2",
			})
			for key, value := range selector {
				if labels[key] != value {
					t.Errorf("pod label %q = %#v, does not match selector %#v", key, labels[key], value)
				}
			}
			if got := mustString(t, deployment, "spec", "strategy", "type"); got != "RollingUpdate" {
				t.Errorf("strategy = %q, want RollingUpdate", got)
			}
			if got := mustInt(t, deployment, "spec", "strategy", "rollingUpdate", "maxUnavailable"); got != 0 {
				t.Errorf("maxUnavailable = %d, want 0", got)
			}
			if got := mustInt(t, deployment, "spec", "strategy", "rollingUpdate", "maxSurge"); got != 1 {
				t.Errorf("maxSurge = %d, want 1", got)
			}
			if got := mustInt(t, podSpec(t, deployment), "terminationGracePeriodSeconds"); got != expected.grace {
				t.Errorf("termination grace = %d, want %d", got, expected.grace)
			}
			if mustBool(t, podSpec(t, deployment), "automountServiceAccountToken") {
				t.Error("service account token must not be automounted")
			}
			if mustBool(t, podSpec(t, deployment), "enableServiceLinks") {
				t.Error("service links inject unnecessary environment variables")
			}

			container := onlyContainer(t, deployment)
			if got := mustString(t, container, "name"); got != "aegis" {
				t.Errorf("container name = %q, want aegis", got)
			}
			if got := mustString(t, container, "image"); got != "aegis:v2" {
				t.Errorf("image = %q, want aegis:v2", got)
			}
			if got := mustString(t, container, "imagePullPolicy"); got != "IfNotPresent" {
				t.Errorf("imagePullPolicy = %q", got)
			}
			assertStringsEqual(t, stringList(t, container, "args"), []string{
				"--config=/etc/aegis/aegis.yaml",
				"--roles=" + expected.roleArg,
			})
			if _, exists := container["command"]; exists {
				t.Error("container overrides the tested image entrypoint")
			}
			if _, exists := container["envFrom"]; exists {
				t.Error("envFrom could expose unrelated Secret keys")
			}
			mustMap(t, container, "resources", "requests")
			mustMap(t, container, "resources", "limits")

			volumes := mustSlice(t, podSpec(t, deployment), "volumes")
			configVolume := volumeByName(t, volumes, "config")
			if got := mustString(t, configVolume, "configMap", "name"); got != "aegis-"+expected.configRole+"-config" {
				t.Errorf("config volume = %q, want aegis-%s-config", got, expected.configRole)
			}
			if got := mustInt(t, configVolume, "configMap", "defaultMode"); got != 0440 {
				t.Errorf("config defaultMode = %#o, want 0440", got)
			}
			mounts := mustSlice(t, container, "volumeMounts")
			configMount := mountByName(t, mounts, "config")
			if got := mustString(t, configMount, "mountPath"); got != "/etc/aegis/aegis.yaml" {
				t.Errorf("config mountPath = %q", got)
			}
			if got := mustString(t, configMount, "subPath"); got != "aegis.yaml" {
				t.Errorf("config subPath = %q", got)
			}
			if !mustBool(t, configMount, "readOnly") {
				t.Error("config mount is writable")
			}
			tmpVolume := volumeByName(t, volumes, "tmp")
			mustMap(t, tmpVolume, "emptyDir")
			if got := mustString(t, mountByName(t, mounts, "tmp"), "mountPath"); got != "/tmp" {
				t.Errorf("tmp mountPath = %q", got)
			}
		})
	}
}

func TestContainerSecurityContext(t *testing.T) {
	catalog := loadCatalog(t)
	for _, expected := range deploymentExpectations {
		t.Run(expected.name, func(t *testing.T) {
			deployment := resource(t, catalog, "Deployment", expected.name)
			if got := mustString(t, podSpec(t, deployment), "securityContext", "seccompProfile", "type"); got != "RuntimeDefault" {
				t.Errorf("seccomp = %q", got)
			}
			if got := mustInt(t, podSpec(t, deployment), "securityContext", "fsGroup"); got != 10001 {
				t.Errorf("fsGroup = %d", got)
			}
			container := onlyContainer(t, deployment)
			security := mustMap(t, container, "securityContext")
			for _, key := range []string{"runAsNonRoot", "readOnlyRootFilesystem"} {
				if !mustBool(t, security, key) {
					t.Errorf("%s is false", key)
				}
			}
			if mustBool(t, security, "allowPrivilegeEscalation") {
				t.Error("privilege escalation is allowed")
			}
			for _, key := range []string{"runAsUser", "runAsGroup"} {
				if got := mustInt(t, security, key); got != 10001 {
					t.Errorf("%s = %d, want 10001", key, got)
				}
			}
			assertStringsEqual(t, stringList(t, security, "capabilities", "drop"), []string{"ALL"})
			if _, exists := security["privileged"]; exists {
				t.Error("privileged mode must not be specified")
			}
		})
	}
}

func TestSecretReferencesAreScopedPerRole(t *testing.T) {
	catalog := loadCatalog(t)
	for _, expected := range deploymentExpectations {
		t.Run(expected.name, func(t *testing.T) {
			deployment := resource(t, catalog, "Deployment", expected.name)
			container := onlyContainer(t, deployment)
			env := mustSlice(t, container, "env")
			if len(env) != 2 {
				t.Fatalf("environment has %d entries, want POD_NAME and NATS_PASSWORD only", len(env))
			}
			podName := envByName(t, env, "POD_NAME")
			if got := mustString(t, podName, "valueFrom", "fieldRef", "fieldPath"); got != "metadata.name" {
				t.Errorf("POD_NAME fieldPath = %q", got)
			}
			password := envByName(t, env, "NATS_PASSWORD")
			secretRef := mustMap(t, password, "valueFrom", "secretKeyRef")
			if got := mustString(t, secretRef, "name"); got != "aegis-core-core-env" {
				t.Errorf("Secret name = %q", got)
			}
			if got := mustString(t, secretRef, "key"); got != "NATS_PASSWORD" {
				t.Errorf("Secret key = %q", got)
			}
			if _, exists := password["value"]; exists {
				t.Error("NATS_PASSWORD has an inline value")
			}
			if optional, exists := secretRef["optional"]; exists && optional != false {
				t.Error("NATS_PASSWORD Secret reference is optional")
			}

			volumes := mustSlice(t, podSpec(t, deployment), "volumes")
			mounts := mustSlice(t, container, "volumeMounts")
			if len(expected.authItems) == 0 {
				for _, volume := range volumes {
					object := volume.(map[string]any)
					if _, exists := object["secret"]; exists {
						t.Errorf("role %s must not mount upstream or hook credentials: %#v", expected.configRole, object)
					}
				}
				return
			}

			authVolume := volumeByName(t, volumes, "auth")
			secret := mustMap(t, authVolume, "secret")
			if got := mustString(t, secret, "secretName"); got != "aegis-core-core-env" {
				t.Errorf("auth Secret = %q", got)
			}
			if got := mustInt(t, secret, "defaultMode"); got != 0440 {
				t.Errorf("auth defaultMode = %#o, want 0440", got)
			}
			gotItems := make(map[string]string)
			for _, raw := range mustSlice(t, secret, "items") {
				item := raw.(map[string]any)
				gotItems[mustString(t, item, "key")] = mustString(t, item, "path")
			}
			assertDeepEqual(t, gotItems, expected.authItems, "mounted Secret items")
			authMount := mountByName(t, mounts, "auth")
			if got := mustString(t, authMount, "mountPath"); got != "/etc/aegis/auth" {
				t.Errorf("auth mountPath = %q", got)
			}
			if !mustBool(t, authMount, "readOnly") {
				t.Error("auth mount is writable")
			}
		})
	}
}

func TestNoSecretDefinitionsOrInlineCredentialConfiguration(t *testing.T) {
	catalog := loadCatalog(t)
	for key, doc := range catalog.resources {
		kind := mustString(t, doc.data, "kind")
		if strings.Contains(strings.ToLower(kind), "secret") {
			t.Errorf("%s defines a secret-bearing resource; only references are allowed", key)
		}
	}
	for role, config := range catalog.configs {
		walkValues(config, nil, func(path []string, value any) {
			if len(path) == 0 {
				return
			}
			key := strings.ToLower(path[len(path)-1])
			switch {
			case key == "password", key == "token", key == "authorization":
				t.Errorf("%s configuration contains inline credential key %s", role, strings.Join(path, "."))
			case strings.HasSuffix(key, "_password"), strings.HasSuffix(key, "_token"):
				t.Errorf("%s configuration contains inline credential key %s", role, strings.Join(path, "."))
			}
			if text, ok := value.(string); ok {
				lower := strings.ToLower(text)
				if strings.Contains(lower, "bearer ") || strings.Contains(lower, "begin private key") {
					t.Errorf("%s configuration contains a credential-shaped value at %s", role, strings.Join(path, "."))
				}
			}
		})
	}
	for role, config := range catalog.configs {
		for _, forbidden := range []string{"NATS_PASSWORD", "YOUTRACK_TOKEN", "GRAFANA_TOKEN"} {
			if _, exists := config[forbidden]; exists {
				t.Errorf("%s configuration contains %s as a YAML value", role, forbidden)
			}
		}
	}
}

func TestProbesUseAdminListener(t *testing.T) {
	catalog := loadCatalog(t)
	for _, expected := range deploymentExpectations {
		t.Run(expected.name, func(t *testing.T) {
			deployment := resource(t, catalog, "Deployment", expected.name)
			container := onlyContainer(t, deployment)
			ports := mustSlice(t, container, "ports")
			gotPorts := make(map[string]int)
			for _, raw := range ports {
				port := raw.(map[string]any)
				gotPorts[mustString(t, port, "name")] = mustInt(t, port, "containerPort")
				if got := mustString(t, port, "protocol"); got != "TCP" {
					t.Errorf("port protocol = %q", got)
				}
			}
			wantPorts := map[string]int{"admin": 8081}
			if expected.configRole == "ingress" {
				wantPorts["hook"] = 8080
			}
			assertDeepEqual(t, gotPorts, wantPorts, "container ports")

			for probeName, path := range map[string]string{
				"startupProbe":   "/livez",
				"readinessProbe": "/readyz",
				"livenessProbe":  "/livez",
			} {
				probe := mustMap(t, container, probeName)
				http := mustMap(t, probe, "httpGet")
				if got := mustString(t, http, "path"); got != path {
					t.Errorf("%s path = %q, want %q", probeName, got, path)
				}
				if got := mustString(t, http, "port"); got != "admin" {
					t.Errorf("%s port = %q, want admin", probeName, got)
				}
				if got := mustString(t, http, "scheme"); got != "HTTP" {
					t.Errorf("%s scheme = %q", probeName, got)
				}
				for _, key := range []string{"periodSeconds", "timeoutSeconds", "failureThreshold"} {
					if got := mustInt(t, probe, key); got <= 0 {
						t.Errorf("%s %s = %d, want positive", probeName, key, got)
					}
				}
				if got := mustInt(t, probe, "successThreshold"); got != 1 {
					t.Errorf("%s successThreshold = %d", probeName, got)
				}
			}
			startup := mustMap(t, container, "startupProbe")
			budget := mustInt(t, startup, "periodSeconds") * mustInt(t, startup, "failureThreshold")
			if budget < 90 {
				t.Errorf("startup probe budget = %ds, want at least 90s for registry initialization", budget)
			}
		})
	}
}

func TestServiceAndPodMonitorRouting(t *testing.T) {
	catalog := loadCatalog(t)
	service := resource(t, catalog, "Service", "aegis-ingress")
	if got := mustString(t, service, "spec", "type"); got != "ClusterIP" {
		t.Errorf("Service type = %q", got)
	}
	selector := mustMap(t, service, "spec", "selector")
	requireSubset(t, selector, map[string]string{"app": "aegis", "role": "ingress"})
	if len(selector) != 2 {
		t.Errorf("Service selector has unexpected terms: %#v", selector)
	}
	ports := mustSlice(t, service, "spec", "ports")
	if len(ports) != 1 {
		t.Fatalf("Service exposes %d ports, want hook only", len(ports))
	}
	port := ports[0].(map[string]any)
	if got := mustString(t, port, "name"); got != "hook" {
		t.Errorf("Service port name = %q", got)
	}
	if got := mustInt(t, port, "port"); got != 8080 {
		t.Errorf("Service port = %d", got)
	}
	if got := mustString(t, port, "targetPort"); got != "hook" {
		t.Errorf("Service targetPort = %q", got)
	}

	monitor := resource(t, catalog, "PodMonitor", "aegis")
	if got := mustString(t, monitor, "apiVersion"); got != "monitoring.coreos.com/v1" {
		t.Errorf("PodMonitor apiVersion = %q", got)
	}
	monitorSelector := mustMap(t, monitor, "spec", "selector", "matchLabels")
	requireSubset(t, monitorSelector, map[string]string{"app": "aegis"})
	endpoints := mustSlice(t, monitor, "spec", "podMetricsEndpoints")
	if len(endpoints) != 1 {
		t.Fatalf("PodMonitor has %d endpoints, want one admin endpoint", len(endpoints))
	}
	endpoint := endpoints[0].(map[string]any)
	if got := mustString(t, endpoint, "port"); got != "admin" {
		t.Errorf("PodMonitor port = %q", got)
	}
	if got := mustString(t, endpoint, "path"); got != "/metrics" {
		t.Errorf("PodMonitor path = %q", got)
	}
	if got := mustString(t, endpoint, "interval"); got != "15s" {
		t.Errorf("PodMonitor interval = %q", got)
	}
	if got := mustString(t, endpoint, "scrapeTimeout"); got != "10s" {
		t.Errorf("PodMonitor scrapeTimeout = %q", got)
	}
	if mustBool(t, endpoint, "honorLabels") {
		t.Error("PodMonitor honorLabels could replace bounded application labels")
	}
	for _, expected := range deploymentExpectations {
		deployment := resource(t, catalog, "Deployment", expected.name)
		labels := mustMap(t, deployment, "spec", "template", "metadata", "labels")
		requireSubset(t, labels, map[string]string{"app": "aegis"})
	}
}

func TestNoNATSStorePolicyOrPlatformResources(t *testing.T) {
	catalog := loadCatalog(t)
	for role, config := range catalog.configs {
		nats := mustMap(t, config, "nats")
		allowed := map[string]bool{"url": true, "user": true, "stream": true}
		if role == "host" {
			allowed["kv_bucket"] = true
			allowed["records_bucket"] = true
		}
		for key := range nats {
			if !allowed[key] {
				t.Errorf("%s nats.%s is store policy or an invalid role input; platform values own store policy", role, key)
			}
		}
		for _, key := range []string{
			"replicas", "duplicate_window", "max_bytes", "max_age", "member_ttl",
			"discard", "discard_policy", "history", "ttl", "storage", "subjects", "allow_msg_ttl",
		} {
			if _, exists := nats[key]; exists {
				t.Errorf("%s contains forbidden store setting nats.%s", role, key)
			}
		}
	}
	for key, doc := range catalog.resources {
		kind := strings.ToLower(mustString(t, doc.data, "kind"))
		for _, forbidden := range []string{"nats", "jetstream", "stream", "bucket", "postgresql", "postgres", "statefulset"} {
			if strings.Contains(kind, forbidden) {
				t.Errorf("resource %s introduces forbidden platform or stateful infrastructure", key)
			}
		}
	}
	monitoring := string(catalog.files["monitoring.yaml"])
	for _, forbidden := range []string{"nats_server_", "nats_jetstream_", "nats_route_", "nats_cluster_", "nats_disk_", "postgres", "telegram"} {
		if strings.Contains(strings.ToLower(monitoring), forbidden) {
			t.Errorf("monitoring contains out-of-scope metric or component %q", forbidden)
		}
	}
}

func TestPodReferencesAreUniqueAndMounted(t *testing.T) {
	catalog := loadCatalog(t)
	for _, expected := range deploymentExpectations {
		t.Run(expected.name, func(t *testing.T) {
			deployment := resource(t, catalog, "Deployment", expected.name)
			pod := podSpec(t, deployment)
			container := onlyContainer(t, deployment)
			volumes := mustSlice(t, pod, "volumes")
			mounts := mustSlice(t, container, "volumeMounts")
			env := mustSlice(t, container, "env")
			ports := mustSlice(t, container, "ports")
			requireUniqueNames(t, volumes, "volume")
			requireUniqueNames(t, mounts, "volume mount")
			requireUniqueNames(t, env, "environment variable")
			requireUniqueNames(t, ports, "container port")

			volumeNames := make(map[string]bool, len(volumes))
			for _, raw := range volumes {
				volume := raw.(map[string]any)
				volumeNames[mustString(t, volume, "name")] = true
			}
			mountNames := make(map[string]bool, len(mounts))
			for _, raw := range mounts {
				mount := raw.(map[string]any)
				name := mustString(t, mount, "name")
				if !volumeNames[name] {
					t.Errorf("mount %q has no matching volume", name)
				}
				mountNames[name] = true
			}
			for name := range volumeNames {
				if !mountNames[name] {
					t.Errorf("volume %q is not mounted", name)
				}
			}
			for _, raw := range env {
				entry := raw.(map[string]any)
				if _, exists := entry["value"]; exists {
					t.Errorf("environment variable %s has an inline value", mustString(t, entry, "name"))
				}
				valueFrom := mustMap(t, entry, "valueFrom")
				if len(valueFrom) != 1 {
					t.Errorf("environment variable %s has ambiguous sources %#v", mustString(t, entry, "name"), valueFrom)
				}
			}

			configVolume := volumeByName(t, volumes, "config")
			items := mustSlice(t, configVolume, "configMap", "items")
			if len(items) != 1 {
				t.Fatalf("config volume has %d items, want only aegis.yaml", len(items))
			}
			item := items[0].(map[string]any)
			if got := mustString(t, item, "key"); got != "aegis.yaml" {
				t.Errorf("config item key = %q", got)
			}
			if got := mustString(t, item, "path"); got != "aegis.yaml" {
				t.Errorf("config item path = %q", got)
			}

			for _, raw := range volumes {
				volume := raw.(map[string]any)
				secret, exists := volume["secret"]
				if !exists {
					continue
				}
				seenKeys := make(map[string]bool)
				seenPaths := make(map[string]bool)
				for _, rawItem := range mustSlice(t, secret, "items") {
					secretItem := rawItem.(map[string]any)
					key := mustString(t, secretItem, "key")
					itemPath := mustString(t, secretItem, "path")
					if seenKeys[key] || seenPaths[itemPath] {
						t.Errorf("duplicate Secret item key/path %q/%q", key, itemPath)
					}
					seenKeys[key] = true
					seenPaths[itemPath] = true
					if itemPath == "." || itemPath == ".." || strings.Contains(itemPath, "/") {
						t.Errorf("Secret item %q has unsafe relative path %q", key, itemPath)
					}
				}
			}

			grace := mustInt(t, pod, "terminationGracePeriodSeconds")
			var drainSeconds int
			switch expected.configRole {
			case "ingress":
				drain := mustDuration(t, mustString(t, catalog.configs["ingress"], "ingress", "drain"))
				drainSeconds = int(drain.Seconds())
			case "host":
				drain := mustDuration(t, mustString(t, catalog.configs["host"], "host", "drain"))
				drainSeconds = int(drain.Seconds())
				startup := mustMap(t, container, "startupProbe")
				budget := mustInt(t, startup, "periodSeconds") * mustInt(t, startup, "failureThreshold")
				loadGrace := mustDuration(t, mustString(t, catalog.configs["host"], "registry", "load_grace"))
				if budget < int(loadGrace.Seconds())+30 {
					t.Errorf("host startup budget %ds leaves insufficient margin beyond registry load grace %s", budget, loadGrace)
				}
			}
			if drainSeconds > 0 && grace < drainSeconds+5 {
				t.Errorf("termination grace %ds does not cover drain %ds plus listener shutdown margin", grace, drainSeconds)
			}
			// EFC-16 as amended by P-155 (owner answer E-73 (a') to blocker
			// F-1125): an effector-only process drains 25 s, then gives the
			// cancelled attempts up to 10 s and the deregistration up to
			// another 10 s, and the trace flush takes up to 5 s (D-134); the
			// pod grace covers the sum.
			if strings.HasPrefix(expected.configRole, "effector-") && !expected.shadowOnly {
				const effectorStopBudget = 25 + 10 + 10 + 5
				if grace < effectorStopBudget {
					t.Errorf("termination grace %ds does not cover the effector stop budget %ds", grace, effectorStopBudget)
				}
			}
		})
	}
}

func requireUniqueNames(t *testing.T, items []any, description string) {
	t.Helper()
	seen := make(map[string]bool, len(items))
	for _, raw := range items {
		object, ok := raw.(map[string]any)
		if !ok {
			t.Fatalf("%s entry is %T, want mapping", description, raw)
		}
		name := mustString(t, object, "name")
		if seen[name] {
			t.Errorf("duplicate %s name %q", description, name)
		}
		seen[name] = true
	}
}

func volumeByName(t *testing.T, volumes []any, name string) map[string]any {
	t.Helper()
	for _, raw := range volumes {
		volume, ok := raw.(map[string]any)
		if ok && mustString(t, volume, "name") == name {
			return volume
		}
	}
	t.Fatalf("missing volume %q", name)
	return nil
}

func mountByName(t *testing.T, mounts []any, name string) map[string]any {
	t.Helper()
	for _, raw := range mounts {
		mount, ok := raw.(map[string]any)
		if ok && mustString(t, mount, "name") == name {
			return mount
		}
	}
	t.Fatalf("missing volume mount %q", name)
	return nil
}

func envByName(t *testing.T, env []any, name string) map[string]any {
	t.Helper()
	for _, raw := range env {
		entry, ok := raw.(map[string]any)
		if ok && mustString(t, entry, "name") == name {
			return entry
		}
	}
	t.Fatalf("missing environment variable %q", name)
	return nil
}

func TestDeploymentNamesAndConfigRolesAreUnique(t *testing.T) {
	seenDeployments := make(map[string]bool)
	seenRoles := make(map[string]bool)
	for _, expected := range deploymentExpectations {
		if seenDeployments[expected.name] {
			t.Fatalf("duplicate expected Deployment %s", expected.name)
		}
		if seenRoles[expected.configRole] {
			t.Fatalf("duplicate expected role %s", expected.configRole)
		}
		seenDeployments[expected.name] = true
		seenRoles[expected.configRole] = true
	}
	gotNames := make([]string, 0, len(seenDeployments))
	for name := range seenDeployments {
		gotNames = append(gotNames, name)
	}
	sort.Strings(gotNames)
	wantNames := []string{
		"aegis-effector-alerts", "aegis-effector-dryrun", "aegis-effector-grafana",
		"aegis-effector-logs", "aegis-effector-metrics", "aegis-effector-youtrack",
		"aegis-host", "aegis-ingress",
	}
	assertStringsEqual(t, gotNames, wantNames)
}

// kustomizationAt returns the Kustomization document stored at the given
// catalog-relative path, so the base and the shadow overlays stay addressable
// separately.
func kustomizationAt(t *testing.T, catalog *assetCatalog, kustomizationPath string) map[string]any {
	t.Helper()
	var found map[string]any
	for _, doc := range catalog.yamlDocs {
		if doc.path != kustomizationPath || mustString(t, doc.data, "kind") != "Kustomization" {
			continue
		}
		if found != nil {
			t.Fatalf("multiple Kustomization documents at %s", kustomizationPath)
		}
		found = doc.data
	}
	if found == nil {
		t.Fatalf("missing Kustomization at %s", kustomizationPath)
	}
	return found
}

// kustomizationResourceDocuments resolves the resource files a Kustomization
// lists against its own directory and returns every non-Kustomization document
// those files contain: the object set applying that kustomization creates.
func kustomizationResourceDocuments(t *testing.T, catalog *assetCatalog, kustomizationPath string) []assetDocument {
	t.Helper()
	kustomization := kustomizationAt(t, catalog, kustomizationPath)
	if got := mustString(t, kustomization, "apiVersion"); got != "kustomize.config.k8s.io/v1beta1" {
		t.Fatalf("kustomization %s apiVersion = %q, want kustomize.config.k8s.io/v1beta1", kustomizationPath, got)
	}
	listed := stringList(t, kustomization, "resources")
	selected := make(map[string]bool, len(listed))
	for _, name := range listed {
		relative := path.Join(path.Dir(kustomizationPath), name)
		if _, exists := catalog.files[relative]; !exists {
			t.Errorf("kustomization %s references missing file %s", kustomizationPath, relative)
			continue
		}
		selected[relative] = true
	}
	var documents []assetDocument
	for _, doc := range catalog.yamlDocs {
		if !selected[doc.path] || mustString(t, doc.data, "kind") == "Kustomization" {
			continue
		}
		documents = append(documents, doc)
	}
	if len(documents) == 0 {
		t.Fatalf("kustomization %s resolves to no resource documents", kustomizationPath)
	}
	return documents
}

// F-51, MIG-4, MIG-7: the dry-run effector is a shadow-phase Deployment that
// MIG-7 deletes, so applying the base kustomization must not (re)create it,
// not at launch and not after cleanup.
func TestBaseLaunchSetExcludesShadowDryRunEffector(t *testing.T) {
	catalog := loadCatalog(t)
	base := kustomizationResourceDocuments(t, catalog, "kustomization.yaml")
	gotDeployments := make([]string, 0, len(deploymentExpectations))
	for _, doc := range base {
		kind := mustString(t, doc.data, "kind")
		name := mustString(t, doc.data, "metadata", "name")
		if name == "aegis-effector-dryrun" || name == "aegis-effector-dryrun-config" {
			t.Errorf("base launch set contains the shadow-phase resource %s/%s via %s", kind, name, doc.path)
		}
		if kind == "Deployment" {
			gotDeployments = append(gotDeployments, name)
		}
	}
	sort.Strings(gotDeployments)
	wantDeployments := make([]string, 0, len(deploymentExpectations)-1)
	for _, expected := range deploymentExpectations {
		if expected.name == "aegis-effector-dryrun" {
			continue
		}
		wantDeployments = append(wantDeployments, expected.name)
	}
	sort.Strings(wantDeployments)
	assertStringsEqual(t, gotDeployments, wantDeployments)
}

// MIG-4 starts the dry-run effector for the shadow phase from its own overlay,
// which must stay self-contained: the Deployment it ships resolves its ConfigMap
// inside the same object set, with no dependency on the base launch set.
func TestShadowKustomizationContainsOnlyDryRunEffector(t *testing.T) {
	catalog := loadCatalog(t)
	shadow := kustomizationResourceDocuments(t, catalog, "shadow/kustomization.yaml")
	gotResources := make([]string, 0, len(shadow))
	configMaps := make(map[string]bool, len(shadow))
	var deployment map[string]any
	for _, doc := range shadow {
		kind := mustString(t, doc.data, "kind")
		name := mustString(t, doc.data, "metadata", "name")
		gotResources = append(gotResources, kind+"/"+name)
		switch kind {
		case "ConfigMap":
			configMaps[name] = true
		case "Deployment":
			if deployment != nil {
				t.Fatalf("shadow kustomization ships more than one Deployment: %s", name)
			}
			deployment = doc.data
		}
	}
	sort.Strings(gotResources)
	assertStringsEqual(t, gotResources, []string{
		"ConfigMap/aegis-effector-dryrun-config",
		"Deployment/aegis-effector-dryrun",
	})
	if deployment == nil {
		t.Fatal("shadow kustomization ships no Deployment")
	}
	configVolume := volumeByName(t, mustSlice(t, podSpec(t, deployment), "volumes"), "config")
	if mounted := mustString(t, configVolume, "configMap", "name"); !configMaps[mounted] {
		t.Errorf("shadow Deployment mounts ConfigMap %q that the shadow kustomization does not ship", mounted)
	}
}
