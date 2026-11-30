package deploy

import (
	"bytes"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"

	"github.com/askripe/aegis/internal/migrate"
)

func TestRunbookPreservesOperatorProcedures(t *testing.T) {
	runbook := string(readParentFile(t, "docs/v2/runbook.md"))
	for _, fragment := range []string{
		"aegis --config /etc/aegis/aegis.yaml migrate inventory",
		"aegis --config /etc/aegis/aegis.yaml provision",
		"aegis --config /etc/aegis/aegis.yaml migrate replay-hooks --v1-url http://aegis-v1.aegis.svc:8080",
		"aegis --config /etc/aegis/aegis.yaml migrate replay-closure",
		"aegis --config /etc/aegis/aegis.yaml migrate replay-links",
		"nats kv get aegis_rate rl.youtrack.write",
		"nats kv del aegis_rate rl.youtrack.write -f",
		"delete every paused key of that group",
		"Deleting a KV key triggers no work by itself",
		"/aegis recreate",
		"same marker",
		"write_not_confirmed",
		"aegis --config /etc/aegis/aegis.yaml module resume <type>",
		"/aegis check --force",
		"seven days after the controlled run ends",
		"Do not start cleanup or membership compaction before seven days have passed since the controlled run ended",
		"Once cleanup starts, rollback is not offered",
		"SRE-1258",
	} {
		if !strings.Contains(runbook, fragment) {
			t.Errorf("runbook lost required operator procedure %q", fragment)
		}
	}
}

// runbookSection returns the body of the runbook's level-two section whose
// heading starts with prefix, up to the next level-two heading.
func runbookSection(t *testing.T, runbook, prefix string) string {
	t.Helper()
	start := strings.Index(runbook, "\n## "+prefix)
	if start < 0 {
		t.Fatalf("runbook has no section %q", prefix)
	}
	body := runbook[start+1:]
	if end := strings.Index(body[1:], "\n## "); end >= 0 {
		body = body[:end+1]
	}
	return body
}

// TestRunbookRollbackReplaysOnlyRollbackTools pins F-297: MIG-8 names
// replay-hooks and replay-links as the rollback replay tools, and MIG-6 (with
// amendment P-29: "replay-closure" is a cutover tool, not a rollback tool)
// places replay-closure at cutover, because it republishes onto the v2 input
// aegis.in.youtrack.state, which v1 does not read.
func TestRunbookRollbackReplaysOnlyRollbackTools(t *testing.T) {
	runbook := string(readParentFile(t, "docs/v2/runbook.md"))
	rollback := runbookSection(t, runbook, "8. Rollback")
	for _, fragment := range []string{
		"aegis --config /etc/aegis/aegis.yaml migrate replay-hooks --v1-url http://aegis-v1.aegis.svc:8080",
		"aegis --config /etc/aegis/aegis.yaml migrate replay-links",
	} {
		if !strings.Contains(rollback, fragment) {
			t.Errorf("rollback section lacks the MIG-8 replay command %q", fragment)
		}
	}
	for _, gone := range []string{"replay-closure", "aegis.in.youtrack.state", "yts-req:"} {
		if strings.Contains(rollback, gone) {
			t.Errorf("rollback section still names the cutover-only replay %q", gone)
		}
	}
	cutover := runbookSection(t, runbook, "2. Inventory")
	takeover := strings.Index(cutover, "aegis --config /etc/aegis/aegis.yaml migrate takeover")
	closure := strings.Index(cutover, "aegis --config /etc/aegis/aegis.yaml migrate replay-closure")
	if takeover < 0 || closure < 0 || closure < takeover {
		t.Fatalf("cutover section must run replay-closure after migrate takeover: takeover=%d replay-closure=%d", takeover, closure)
	}
	for _, fragment := range []string{"aegis.in.youtrack.state", "`yts-req:v1seq:<v1 stream sequence>`", "durable `closure`"} {
		if !strings.Contains(cutover, fragment) {
			t.Errorf("cutover section does not document replay-closure's %q", fragment)
		}
	}
	if strings.Count(runbook, "migrate replay-closure") != 1 {
		t.Errorf("runbook names migrate replay-closure %d times, want exactly once (cutover)", strings.Count(runbook, "migrate replay-closure"))
	}
}

// TestRunbookCommandLinesAreAcceptedByTheBinary points the F-92 grammar half
// at the assertion that lives beside the parser: cmd/aegis's
// TestRunbookAegisCommandLinesParse extracts every aegis line of the runbook's
// sh code blocks and runs it through parseV2Invocation. Keeping it there
// avoids exporting production API from the command package. The same test
// pins the F-51 runbook half: the dry-run Deployment is documented as shipping
// separately under deploy/shadow/, not as a base deploy/ row.
func TestRunbookCommandLinesAreAcceptedByTheBinary(t *testing.T) {
	runbook := string(readParentFile(t, "docs/v2/runbook.md"))
	for _, fragment := range []string{
		"migrate replay-hooks --v1-url http://aegis-v1.aegis.svc:8080",
		"migrate replay-closure",
		"migrate replay-links",
		"ships separately under `deploy/shadow/` with its own kustomization",
		"not part of the base `deploy/` apply",
	} {
		if !strings.Contains(runbook, fragment) {
			t.Errorf("runbook lost the exact documented fact %q", fragment)
		}
	}
	for _, gone := range []string{
		"| `aegis-effector-dryrun` |",
		"`aegis-effector-dryrun-config`",
		"`--roles=effector:dryrun`",
	} {
		if strings.Contains(runbook, gone) {
			t.Errorf("runbook still lists the shadow-only dry-run Deployment %q in the base table", gone)
		}
	}
}

func TestRunbookPlacesGlobalConfigFlagBeforeSubcommands(t *testing.T) {
	runbook := string(readParentFile(t, "docs/v2/runbook.md"))
	for _, invalid := range []string{
		"aegis migrate inventory --config",
		"aegis provision --config",
		"aegis module resume <type> --config",
	} {
		if strings.Contains(runbook, invalid) {
			t.Errorf("runbook places the global config flag after a subcommand: %q", invalid)
		}
	}
}

func TestRunbookDocumentsDeploymentAndRollingChanges(t *testing.T) {
	runbook := string(readParentFile(t, "docs/v2/runbook.md"))
	for _, expected := range deploymentExpectations {
		if expected.shadowOnly {
			// Shadow-phase Deployments (MIG-4, removed by MIG-7) are documented
			// as shipping under deploy/shadow/ instead of the base table.
			continue
		}
		for _, fragment := range []string{
			"`" + expected.name + "`",
			"`aegis-" + expected.configRole + "-config`",
			"`--roles=" + expected.roleArg + "`",
		} {
			if !strings.Contains(runbook, fragment) {
				t.Errorf("runbook does not document %s", fragment)
			}
		}
	}
	for _, fragment := range []string{
		"`aegis-ingress` and routes only port `8080`",
		"`PodMonitor/aegis`",
		"`PrometheusRule/aegis-rules`",
		"`ConfigMap/aegis-dashboard-config`",
		"grafana_dashboard: \"1\"",
		"`aegis-core-core-env`",
		"maxSurge: 1",
		"maxUnavailable: 0",
		"Both hosts enable every type",
		"Start or update every required effector",
		"not by expecting a file watcher",
		"hosts and dry-run effectors receive no upstream token files",
		"Platform values own stream and bucket replication",
		"separate single-target Deployments",
		"https://grafana.example",
		"`vm` and `loki` datasource aliases",
		"not only the `grafana` role",
		"ingress.subject_prefix: aegis.shadow.",
		"host.mode: shadow",
		"make no domain upstream calls",
	} {
		if !strings.Contains(runbook, fragment) {
			t.Errorf("runbook deployment section lacks %q", fragment)
		}
	}
}

func TestRunbookMatchesObservabilityAssets(t *testing.T) {
	runbook := string(readParentFile(t, "docs/v2/runbook.md"))
	for _, fragment := range []string{
		"AegisQueueWaitP99AboveObjective",
		"AegisHookFinalP99AboveObjective",
		"AegisStreamCapacityAbove70Percent",
		"AegisDeadLettersObserved",
		"rolling five-minute p99 recording is strictly above 300 seconds",
		"no additional five-minute `for` delay",
		"eff-store-get", "eff-store-scan", "eff-objects-put",
		"deploy/dashboard.json",
		"aegis-v2-storm",
		"per-consumer pending, queue-wait, and hook-age panels",
		"aegis:consumer_pending:max",
		"aegis:consumer_ack_pending:max",
		"aegis_store_bytes{store=\"stream\"}",
		"aegis_store_max_bytes{store=\"stream\"}",
		"not physical NATS disk metrics",
		"Dead letters have no consumer",
		"## 9. Signals, storage, and observability",
	} {
		if !strings.Contains(runbook, fragment) {
			t.Errorf("runbook observability guidance lacks %q", fragment)
		}
	}
}

func TestDeliveredTextIsUTF8EnglishAndSecretSafe(t *testing.T) {
	catalog := loadCatalog(t)
	for name, content := range catalog.files {
		if !utf8.Valid(content) {
			t.Errorf("%s is not valid UTF-8", name)
		}
		for _, r := range string(content) {
			if unicode.Is(unicode.Cyrillic, r) {
				t.Errorf("%s contains non-English Cyrillic text", name)
				break
			}
		}
		lower := bytes.ToLower(content)
		for _, forbidden := range [][]byte{
			[]byte("begin private key"), []byte("begin openssh private key"),
			[]byte("changeme"), []byte("replace-with-secret"),
		} {
			if bytes.Contains(lower, forbidden) {
				t.Errorf("%s contains forbidden secret or placeholder text %q", name, forbidden)
			}
		}
	}
	for _, name := range []string{"Dockerfile", "docs/v2/runbook.md"} {
		content := readParentFile(t, name)
		if !utf8.Valid(content) {
			t.Errorf("%s is not valid UTF-8", name)
		}
		for _, r := range string(content) {
			if unicode.Is(unicode.Cyrillic, r) {
				t.Errorf("%s contains non-English Cyrillic text", name)
				break
			}
		}
	}
}

func TestDeploymentDirectoryContainsOnlyAssetsAndTests(t *testing.T) {
	root := deploymentRoot(t)
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			t.Errorf("asset %s is a symlink", rel)
		}
		if info.Size() > 5*1024*1024 {
			t.Errorf("asset %s exceeds 5 MiB", rel)
		}
		if filepath.Ext(rel) == ".go" && !strings.HasSuffix(rel, "_test.go") {
			t.Errorf("deployment package contains non-test Go source %s", rel)
		}
		if strings.HasSuffix(rel, ".env") || strings.HasSuffix(rel, ".done") {
			t.Errorf("deployment package contains forbidden state or environment file %s", rel)
		}
		content, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if len(content) >= 4 && bytes.Equal(content[:4], []byte{0x7f, 'E', 'L', 'F'}) {
			t.Errorf("deployment package contains ELF binary %s", rel)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("inspect deployment directory: %v", err)
	}
}

// TestRunbookInventoryFieldsMatchReport pins F-299: every report field the
// runbook's inventory paragraph names in backticks is a JSON member of
// migrate.InventoryReport, the report `aegis migrate inventory` prints.
func TestRunbookInventoryFieldsMatchReport(t *testing.T) {
	runbook := string(readParentFile(t, "docs/v2/runbook.md"))
	start := strings.Index(runbook, "The JSON report contains")
	if start < 0 {
		t.Fatal("runbook lost the inventory report paragraph")
	}
	paragraph := runbook[start:]
	if end := strings.Index(paragraph, "\n\n"); end >= 0 {
		paragraph = paragraph[:end]
	}
	members := map[string]bool{}
	report := reflect.TypeFor[migrate.InventoryReport]()
	for i := range report.NumField() {
		name, _, _ := strings.Cut(report.Field(i).Tag.Get("json"), ",")
		members[name] = true
	}
	named := regexp.MustCompile("`([a-z_]+)`").FindAllStringSubmatch(paragraph, -1)
	if len(named) == 0 {
		t.Fatal("the inventory paragraph names no report field")
	}
	var fields []string
	for _, match := range named {
		fields = append(fields, match[1])
		if !members[match[1]] {
			t.Errorf("runbook names inventory field %q, which the report does not emit", match[1])
		}
	}
	if want := []string{"index_without_link", "index_ticket_mismatch"}; !reflect.DeepEqual(fields, want) {
		t.Errorf("inventory paragraph names %v, want %v", fields, want)
	}
}

// runbookParagraph returns the one paragraph of section that contains anchor.
func runbookParagraph(t *testing.T, section, anchor string) string {
	t.Helper()
	var found []string
	for _, paragraph := range strings.Split(section, "\n\n") {
		if strings.Contains(paragraph, anchor) {
			found = append(found, paragraph)
		}
	}
	if len(found) != 1 {
		t.Fatalf("runbook section has %d paragraphs containing %q, want one", len(found), anchor)
	}
	return found[0]
}

// runbookShellLines returns every trimmed line inside the sh code blocks of
// text.
func runbookShellLines(text string) []string {
	var lines []string
	inBlock := false
	for _, line := range strings.Split(text, "\n") {
		trimmed := strings.TrimSpace(line)
		switch {
		case strings.HasPrefix(trimmed, "```sh"):
			inBlock = true
		case strings.HasPrefix(trimmed, "```"):
			inBlock = false
		case inBlock:
			lines = append(lines, trimmed)
		}
	}
	return lines
}

// TestRunbookGrafanaHostThreePlaces pins F-969: the section 10 sentence on the
// real Grafana host names all three places that must stay equal (the four
// effector ConfigMaps, the host copy in aegis-host-config of E-41, and
// links.grafana_base of the procedures tree the host image carries), the
// rejection a differing host copy causes, and how the file is changed.
func TestRunbookGrafanaHostThreePlaces(t *testing.T) {
	section := runbookSection(t, string(readParentFile(t, "docs/v2/runbook.md")), "10. Deployment inventory")
	paragraph := runbookParagraph(t, section, "The real Grafana host")
	for _, fragment := range []string{
		"`grafana.base_url` and `grafana.datasources.<alias>.uid` of the four effector ConfigMaps",
		"the same keys in `aegis-host-config`",
		"`links.grafana_base: scheme and host differ from grafana.base_url`",
		"skips the `enrich` type while it stays ready",
		"`links.grafana_base` in `procedures/settings/enrichment.yaml` of the procedures tree the host image carries",
		"the shipped Deployment mounts no procedures tree",
		"Then roll the hosts",
	} {
		if !strings.Contains(paragraph, fragment) {
			t.Errorf("runbook Grafana host paragraph lacks %q", fragment)
		}
	}
	if strings.Contains(section, "a mounted procedures tree") {
		t.Error("runbook section 10 still calls the enrichment settings part of a mounted procedures tree")
	}
}

// TestRunbookYouTrackHostCopyLists pins F-970: section 10 names the host copy
// of the YouTrack effector lists in aegis-host-config, the settings it is
// checked against, and what a mismatch does.
func TestRunbookYouTrackHostCopyLists(t *testing.T) {
	section := runbookSection(t, string(readParentFile(t, "docs/v2/runbook.md")), "10. Deployment inventory")
	paragraph := runbookParagraph(t, section, "`youtrack.allowed_states`")
	for _, fragment := range []string{
		"`youtrack.allowed_states` and `youtrack.allowed_link_types` of `aegis-host-config`",
		"`aegis-effector-youtrack-config`",
		"`close.state`, `relink.state` and `relink.link_type` of `procedures/settings/commands.yaml`",
		"then roll the hosts",
		"`process settings rejected`",
		"`aegis module resume` fail",
	} {
		if !strings.Contains(paragraph, fragment) {
			t.Errorf("runbook YouTrack host copy paragraph lacks %q", fragment)
		}
	}
}

// TestRunbookDocumentsVariablesCheck pins F-1083: section 10 keeps the prose
// paragraph of `aegis variables check` and its sh command line, which
// cmd/aegis.TestRunbookAegisCommandLinesParse parses but does not require. It
// also pins the not-checked half of the paragraph (F-1131): the `not_checked`
// count, the exit on a not checked entry and the `not checked: deadline` error
// of the owner answer E-71 to blocker F-1057, option (a) of D-211, P-144, and
// the per-request bounds taken from the effector call bounds (owner answer E-71
// to F-1153, F-1154).
func TestRunbookDocumentsVariablesCheck(t *testing.T) {
	section := runbookSection(t, string(readParentFile(t, "docs/v2/runbook.md")), "10. Deployment inventory")
	paragraph := runbookParagraph(t, section, "`aegis variables check <procedures dir>`")
	for _, fragment := range []string{
		"The live check of a variables module",
		"the `failed` and `not_checked` counts",
		"exits 1 when any entry failed or was not checked",
		"Each Grafana request has the effector's call bound (PRIM-13) of the operation it mirrors (owner answer E-71 to F-1153): 10 s for a dashboard read, 25 s for a panel render, 10 s for a Prometheus Explore query and 15 s for a Loki Explore query",
		"the error `not checked: deadline` (owner answer E-71 to blocker F-1057, option (a) of D-211, P-144)",
		"before the host rolling update",
	} {
		if !strings.Contains(paragraph, fragment) {
			t.Errorf("runbook variables check paragraph lacks %q", fragment)
		}
	}
	if strings.Contains(paragraph, "10 s for a dashboard read and an Explore query") {
		t.Error("runbook variables check paragraph keeps the 10 s bound for every Explore query (F-1153)")
	}
	const command = "aegis --config /etc/aegis/aegis.yaml variables check /etc/aegis/procedures"
	count := 0
	for _, line := range runbookShellLines(section) {
		if line == command {
			count++
		}
	}
	if count != 1 {
		t.Errorf("runbook section 10 sh blocks carry %q %d times, want once", command, count)
	}
}

// TestRunbookDocumentsAdditionalDatasourceUIDChange pins the runbook section
// 10 paragraph on changing the uid of an additional datasource of a variables
// module after the owner answer E-71 to F-1061 (option b) and F-1117: the
// change is an ordinary host rolling update with no effector restart; the
// effectors keep the uids per process type and settings revision, one uid
// per alias within a revision (the refusal and the host log lines when a
// registration gives two), the removal of revisions beyond the last five
// accepted ones, and which uid the queries use while the update runs. After
// the owner answer E-79 to blockers F-1155, F-1157 and F-1221 (P-158 to P-161)
// it also names the fallback to the newest retained revision, that the old
// uid is kept only as that fallback, the probe rule of the metrics and logs
// effectors without alerts.snapshot, and the invalid refusals old-revision
// hosts get after an edit of a template's alias, kind or placeholders; it no
// longer calls these answers temporary.
func TestRunbookDocumentsAdditionalDatasourceUIDChange(t *testing.T) {
	section := runbookSection(t, string(readParentFile(t, "docs/v2/runbook.md")), "10. Deployment inventory")
	paragraph := runbookParagraph(t, section, "Changing the uid of an additional datasource of a variables module")
	fragments := []string{
		"is an ordinary host rolling update with the new module revision; no effector restart is needed (owner answer E-71 to F-1061 and F-1117)",
		"The `aegis-effector-metrics` and `aegis-effector-logs` effectors keep the uids of such aliases per process type and settings revision",
		"the running effectors accept it with the new uid",
		"queries of the type use the uid of its current settings revision",
		"or, when that revision does not declare the alias, the uid of the newest retained revision that does",
		"Within one settings revision an alias has one uid",
		"(the check `additional datasource uid differs`)",
		"logs ERROR `process settings rejected` with `path` `entries.<entry id>.template`",
		"ERROR `process blocked` with `reason` `registration_rejected`",
		"runs with the `enrich` type disabled for the rest of its run while it stays ready",
		"replaces that revision's query templates and uids once it is accepted",
		"(owner answer E-79 to blocker F-1221, option (a) of D-245, P-161)",
		"keeps the uids of the last 5 settings revisions it accepted for a process type",
		"removes the uids of an older revision",
		"An older uid is kept among the retained revisions only as that fallback",
		"hosts of the old revision do not get the old uid",
		"Until the host rolling update is complete, queries of the hosts of the old revision also use the uid of the current revision",
		"(owner answer E-79 to blocker F-1155, option (a) of D-238, P-158, P-159)",
		"The preflight probe of the `aegis-effector-metrics` and `aegis-effector-logs` effectors checks an additional alias with the uid of the first process type in name order that declares it",
		"`alerts.snapshot` (the `aegis-effector-alerts` effector) does not resolve an additional alias and answers `precondition` `unknown_datasource` for it",
		"hosts of the old revision also run the new text",
		"when the edit changes the entry's datasource alias, kind or placeholders, their queries fail `invalid` (`datasource_mismatch`, `template_kind_mismatch` or `placeholder_mismatch`)",
		"(owner answer E-79 to blocker F-1157, option (a) of D-240, P-160)",
	}
	last := -1
	for _, fragment := range fragments {
		at := strings.Index(paragraph, fragment)
		if at < 0 {
			t.Errorf("runbook additional datasource uid paragraph lacks %q", fragment)
			continue
		}
		if at < last {
			t.Errorf("runbook additional datasource uid paragraph has %q out of order", fragment)
		}
		last = at
	}
	for _, stale := range []string{"needs an effector restart", "restart `aegis-effector-metrics`", "perform the host rolling update again", "keep the first uid"} {
		if strings.Contains(paragraph, stale) {
			t.Errorf("runbook additional datasource uid paragraph keeps the effector-restart procedure the code no longer needs: %q", stale)
		}
	}
	if strings.Contains(paragraph, "temporary answer") {
		t.Error("runbook additional datasource uid paragraph still calls the answered blockers F-1155, F-1157 or F-1221 temporary")
	}
}

// TestRunbookDocumentsEnrichGeneratorCheck pins the section 1 paragraph on
// the enrich registrations after the owner answer E-80 to blocker F-1219
// (option (a) of D-243, P-163): procedures/processes/enrich.yaml equals the
// output of gen_definition.py byte for byte, the Go test checks it where
// python3 is on PATH and is skipped without it, and the definition is changed
// only through the generator.
func TestRunbookDocumentsEnrichGeneratorCheck(t *testing.T) {
	section := runbookSection(t, string(readParentFile(t, "docs/v2/runbook.md")), "1. Process roles and readiness")
	paragraph := runbookParagraph(t, section, "The query templates of `enrich` are registered from its settings")
	last := -1
	for _, fragment := range []string{
		"`procedures/processes/enrich.yaml` is generated by `internal/modules/enrich/gen_definition.py` and equals its output byte for byte",
		"the Go test `internal/modules/enrich.TestEnrichDefinitionMatchesGenerator` checks it wherever `python3` is on PATH and is skipped without it",
		"make a change in `gen_definition.py` and regenerate the definition with it, never edit `enrich.yaml` by hand",
		"(owner answer E-80 to blocker F-1219, option (a) of D-243, P-163)",
	} {
		at := strings.Index(paragraph, fragment)
		if at < 0 {
			t.Errorf("runbook enrich registrations paragraph lacks %q", fragment)
			continue
		}
		if at < last {
			t.Errorf("runbook enrich registrations paragraph has %q out of order", fragment)
		}
		last = at
	}
	if strings.Contains(paragraph, "temporary answer") {
		t.Error("runbook enrich registrations paragraph still calls the answered blocker F-1219 temporary")
	}
	if _, err := os.Stat(filepath.Join(deploymentRoot(t), "..", "internal", "modules", "enrich", "d243_generator_match_test.go")); err != nil {
		t.Errorf("the generator check the runbook names is missing: %v", err)
	}
}

// TestRunbookDocumentsDryRunEffectorStop pins the section 1 paragraph on the
// dry-run effector's stop (F-1214, F-1230): it has no settlement grace and no
// registry key, the stop drain (25 s) bounds its admin HTTP shutdown, and the
// termination grace the paragraph names equals terminationGracePeriodSeconds
// of Deployment aegis-effector-dryrun in deploy/shadow/effectors.yaml.
func TestRunbookDocumentsDryRunEffectorStop(t *testing.T) {
	section := runbookSection(t, string(readParentFile(t, "docs/v2/runbook.md")), "1. Process roles and readiness")
	paragraph := runbookParagraph(t, section, "The dry-run effector (`deploy/shadow/`, role `effector:dryrun`)")
	for _, fragment := range []string{
		"The dry-run effector (`deploy/shadow/`, role `effector:dryrun`) has no settlement grace and no registry key",
		"on SIGTERM it stops consuming at once",
		"the stop drain (25 s) bounds its admin HTTP shutdown",
		"the trace flush of up to 5 s follows",
	} {
		if !strings.Contains(paragraph, fragment) {
			t.Errorf("runbook dry-run effector paragraph lacks %q", fragment)
		}
	}
	match := regexp.MustCompile("within its `terminationGracePeriodSeconds` \\(([0-9]+) s\\)").FindStringSubmatch(paragraph)
	if match == nil {
		t.Fatalf("runbook dry-run effector paragraph names no terminationGracePeriodSeconds: %q", paragraph)
	}
	deployment := resource(t, loadCatalog(t), "Deployment", "aegis-effector-dryrun")
	if got := mustInt(t, podSpec(t, deployment), "terminationGracePeriodSeconds"); strconv.Itoa(got) != match[1] {
		t.Errorf("runbook names a %s s termination grace for the dry-run effector, deploy/shadow/effectors.yaml sets %d s", match[1], got)
	}
}
