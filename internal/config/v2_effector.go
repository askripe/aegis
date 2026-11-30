package config

import (
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/askripe/aegis/internal/secret"
	"gopkg.in/yaml.v3"
)

var (
	datasourceUIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,40}$`)
	projectPattern       = regexp.MustCompile(`^[A-Z][A-Z0-9_]{0,19}$`)
	commentKindPattern   = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_-]{0,30}$`)
)

func (c *V2Config) loadEffector(root *yaml.Node, target string, getenv func(string) string, requireTargetMatch bool) error {
	registry, err := loadRegistry(root)
	if err != nil {
		return err
	}
	c.Registry = registry
	values, missing, err := requiredV2(root, []string{"effector", "target"})
	if err != nil {
		return err
	}
	if len(missing) > 0 {
		return missingV2(missing...)
	}
	if requireTargetMatch && values["effector.target"] != target {
		return fmt.Errorf("%w: effector.target does not match the selected role", ErrInvalid)
	}
	effector := &EffectorConfig{Target: target, Operations: make(map[string]OperationConfig)}
	if err := effector.loadOperations(root, target); err != nil {
		return err
	}
	if err := effector.loadPreflight(root); err != nil {
		return err
	}
	switch target {
	case "youtrack":
		if err := effector.loadYouTrack(root, getenv); err != nil {
			return err
		}
	case "grafana", "metrics", "logs", "alerts":
		if err := effector.loadGrafana(root, getenv); err != nil {
			return err
		}
	case "dryrun":
		if err := effector.loadDryRun(root); err != nil {
			return err
		}
	}
	c.Effector = effector
	return nil
}

func (c *EffectorConfig) loadOperations(root *yaml.Node, target string) error {
	operations, err := mappingAt(root, "effectors", target)
	if err != nil {
		return err
	}
	for _, op := range mapNames(operations) {
		if !namePattern.MatchString(op) {
			return fmt.Errorf("%w: effectors.%s.%s has an invalid operation name", ErrInvalid, target, op)
		}
		path := []string{"effectors", target, op, "concurrency"}
		_, present, err := scalarAt(root, path...)
		if err != nil {
			return err
		}
		if !present {
			continue
		}
		concurrency, err := optionalInt(root, 0, 1, 32, path...)
		if err != nil {
			return err
		}
		c.Operations[op] = OperationConfig{Concurrency: concurrency}
	}
	return nil
}

func (c *EffectorConfig) loadPreflight(root *yaml.Node) error {
	interval, err := optionalDuration(root, 5*time.Minute, time.Minute, time.Hour, "preflight_interval")
	if err != nil {
		return err
	}
	dashboardUID, err := optionalString(root, "", "preflight", "dashboard_uid")
	if err != nil {
		return err
	}
	panelID, err := optionalInt(root, 0, 1, int(^uint(0)>>1), "preflight", "panel_id")
	if err != nil {
		return err
	}
	issue, err := optionalString(root, "", "preflight", "youtrack_issue")
	if err != nil {
		return err
	}
	c.Preflight = PreflightConfig{
		Interval: interval, DashboardUID: dashboardUID, PanelID: panelID, YouTrackIssue: issue,
	}
	return nil
}

func (c *EffectorConfig) loadYouTrack(root *yaml.Node, getenv func(string) string) error {
	values, missing, err := requiredV2(root, []string{"youtrack", "base_url"})
	if err != nil {
		return err
	}
	environment := getenv(TokenEnv) // the env source is read exactly once
	file, fileSet, err := scalarAt(root, "youtrack", "token_file")
	if err != nil {
		return err
	}
	if fileSet && strings.TrimSpace(file) == "" {
		missing = append(missing, "youtrack.token_file")
	}
	if !fileSet && strings.TrimSpace(environment) == "" {
		missing = append(missing, TokenEnv, "youtrack.token_file")
	}
	if len(missing) > 0 {
		return missingV2(missing...)
	}
	if !validHTTPURL(values["youtrack.base_url"]) {
		return fmt.Errorf("%w: youtrack.base_url is not a URL with scheme http or https and a host", ErrInvalid)
	}
	yt := &YouTrackConfig{BaseURL: values["youtrack.base_url"], Token: environment, TokenFile: file}
	if fileSet {
		yt.Token, err = secret.ReadFile(file, "youtrack.token_file")
		if err != nil {
			return fmt.Errorf("%w: youtrack.token_file is not readable or has invalid content", ErrInvalid)
		}
	}
	yt.Projects, _, err = sequenceAt(root, "youtrack", "projects")
	if err != nil {
		return err
	}
	for _, project := range yt.Projects {
		if !projectPattern.MatchString(project) {
			return fmt.Errorf("%w: youtrack.projects contains an invalid project", ErrInvalid)
		}
	}
	yt.StateField, err = optionalString(root, "State", "youtrack", "state_field")
	if err != nil {
		return err
	}
	if yt.ReadableFields, err = loadYouTrackNames(root, "readable_fields"); err != nil {
		return err
	}
	if yt.WritableFields, err = loadYouTrackNames(root, "writable_fields"); err != nil {
		return err
	}
	if yt.AllowedStates, err = loadYouTrackNames(root, "allowed_states"); err != nil {
		return err
	}
	if yt.AllowedStates == nil {
		yt.AllowedStates = []string{"Done", "Duplicate"}
	}
	if yt.AllowedLinkTypes, err = loadYouTrackNames(root, "allowed_link_types"); err != nil {
		return err
	}
	if yt.AllowedLinkTypes == nil {
		yt.AllowedLinkTypes = []string{"Relates", "duplicates"}
	}
	if yt.AllowedTags, err = loadYouTrackNames(root, "allowed_tags"); err != nil {
		return err
	}
	yt.CommentCaps = make(map[string]int)
	caps, err := mappingAt(root, "youtrack", "comment_cap")
	if err != nil {
		return err
	}
	for _, kind := range mapNames(caps) {
		if !commentKindPattern.MatchString(kind) {
			return fmt.Errorf("%w: youtrack.comment_cap contains an invalid kind", ErrInvalid)
		}
		limit, err := optionalInt(root, 20, 20, 200, "youtrack", "comment_cap", kind)
		if err != nil {
			return err
		}
		yt.CommentCaps[kind] = limit
	}
	yt.ReplicasMax, err = optionalInt(root, 3, 1, 64, "youtrack", "replicas_max")
	if err != nil {
		return err
	}
	yt.CreateGrace, err = optionalDuration(root, 60*time.Second, 10*time.Second, 300*time.Second, "youtrack", "create_grace")
	if err != nil {
		return err
	}
	yt.RepeatMax, err = optionalInt(root, 3, 0, 10, "youtrack", "repeat_max")
	if err != nil {
		return err
	}
	c.YouTrack = yt
	return nil
}

func (c *EffectorConfig) loadGrafana(root *yaml.Node, getenv func(string) string) error {
	values, missing, err := requiredV2(root, []string{"grafana", "base_url"}, []string{"grafana", "org_id"})
	if err != nil {
		return err
	}
	environment := getenv(GrafanaTokenEnv) // the env source is read exactly once
	file, fileSet, err := scalarAt(root, "grafana", "token_file")
	if err != nil {
		return err
	}
	if fileSet && strings.TrimSpace(file) == "" {
		missing = append(missing, "grafana.token_file")
	}
	if !fileSet && strings.TrimSpace(environment) == "" {
		missing = append(missing, GrafanaTokenEnv, "grafana.token_file")
	}
	if len(missing) > 0 {
		return missingV2(missing...)
	}
	if !validHTTPURL(values["grafana.base_url"]) {
		return fmt.Errorf("%w: grafana.base_url is not a URL with scheme http or https and a host", ErrInvalid)
	}
	orgID, err := optionalInt(root, 0, 1, int(^uint(0)>>1), "grafana", "org_id")
	if err != nil {
		return err
	}
	renderScale, err := optionalInt(root, 1, 1, 3, "grafana", "render_scale")
	if err != nil {
		return err
	}
	grafana := &GrafanaConfig{
		BaseURL: values["grafana.base_url"], OrgID: orgID, Token: environment,
		TokenFile: file, RenderScale: renderScale, Datasources: make(map[string]string),
	}
	if fileSet {
		grafana.Token, err = secret.ReadFile(file, "grafana.token_file")
		if err != nil {
			return fmt.Errorf("%w: grafana.token_file is not readable or has invalid content", ErrInvalid)
		}
	}
	datasources, err := mappingAt(root, "grafana", "datasources")
	if err != nil {
		return err
	}
	for _, alias := range mapNames(datasources) {
		// The alias is at most 20 characters so that its PRIM-20 gate name
		// datasource_<alias> fits the REG-3 gate grammar (owner answer E-35, F-295).
		if !namePattern.MatchString(alias) || len(alias) > 20 {
			return fmt.Errorf("%w: grafana.datasources.%s has an invalid alias (lowercase name of at most 20 characters)", ErrInvalid, alias)
		}
		uid, present, err := scalarAt(datasources, alias, "uid")
		if err != nil {
			return err
		}
		key := "grafana.datasources." + alias + ".uid"
		if !present || strings.TrimSpace(uid) == "" {
			return missingV2(key)
		}
		if !datasourceUIDPattern.MatchString(uid) {
			return fmt.Errorf("%w: %s has an invalid uid", ErrInvalid, key)
		}
		grafana.Datasources[alias] = uid
	}
	if len(grafana.Datasources) == 0 {
		return missingV2("grafana.datasources")
	}
	c.Grafana = grafana
	return nil
}

func loadYouTrackNames(root *yaml.Node, setting string) ([]string, error) {
	values, _, err := sequenceAt(root, "youtrack", setting)
	if err != nil {
		return nil, err
	}
	seen := make(map[string]bool, len(values))
	for _, value := range values {
		if strings.TrimSpace(value) == "" || len(value) > 128 || strings.ContainsAny(value, "\x00\r\n\t") {
			return nil, fmt.Errorf("%w: youtrack.%s contains an invalid name", ErrInvalid, setting)
		}
		if seen[value] {
			return nil, fmt.Errorf("%w: youtrack.%s contains a duplicate name", ErrInvalid, setting)
		}
		seen[value] = true
	}
	return values, nil
}

func (c *EffectorConfig) loadDryRun(root *yaml.Node) error {
	outputs, err := mappingAt(root, "dryrun", "outputs")
	if err != nil {
		return err
	}
	fixtures := make(map[string]map[string]any)
	for _, target := range mapNames(outputs) {
		if !validTarget(target) {
			return fmt.Errorf("%w: dryrun.outputs contains an invalid target", ErrInvalid)
		}
		operations, err := mappingAt(outputs, target)
		if err != nil {
			return err
		}
		for _, operation := range mapNames(operations) {
			if !namePattern.MatchString(operation) {
				return fmt.Errorf("%w: dryrun.outputs.%s contains an invalid operation", ErrInvalid, target)
			}
			node, twice := child(operations, operation)
			if twice {
				return fmt.Errorf("%w: dryrun.outputs.%s.%s is given more than once", ErrInvalid, target, operation)
			}
			if node == nil {
				return fmt.Errorf("%w: dryrun.outputs.%s.%s must be an object", ErrInvalid, target, operation)
			}
			var output map[string]any
			if err := resolve(node).Decode(&output); err != nil || output == nil {
				return fmt.Errorf("%w: dryrun.outputs.%s.%s must be an object", ErrInvalid, target, operation)
			}
			fixtures[target+"."+operation] = output
		}
	}
	c.DryRun = &DryRunConfig{Outputs: fixtures}
	return nil
}
