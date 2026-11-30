package config

import (
	"fmt"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

func (c *V2Config) loadHost(root *yaml.Node) error {
	values, missing, err := requiredV2(root,
		[]string{"nats", "kv_bucket"}, []string{"nats", "records_bucket"}, []string{"procedures", "dir"},
	)
	if err != nil {
		return err
	}
	if len(missing) > 0 {
		return missingV2(missing...)
	}
	registry, err := loadRegistry(root)
	if err != nil {
		return err
	}
	c.Registry = registry
	host := &HostConfig{
		KVBucket: values["nats.kv_bucket"], RecordsBucket: values["nats.records_bucket"],
		ProceduresDir: values["procedures.dir"], Types: make(map[string]HostTypeConfig),
		ShadowBuckets: make(map[string]string), MaxBytes: DefaultMaxBytes(),
	}
	host.Enable, err = loadHostEnable(root)
	if err != nil {
		return err
	}
	host.Drain, err = optionalDuration(root, 25*time.Second, time.Nanosecond, 0, "host", "drain")
	if err != nil {
		return err
	}
	host.Mode, err = optionalEnum(root, "normal", []string{"normal", "shadow"}, "host", "mode")
	if err != nil {
		return err
	}
	host.OutboxOrphanAfter, err = optionalDuration(root, 900*time.Second, 600*time.Second, 0, "outbox", "orphan_after")
	if err != nil {
		return err
	}
	host.RegistryLoadGrace, err = optionalDuration(root, 60*time.Second, time.Nanosecond, 0, "registry", "load_grace")
	if err != nil {
		return err
	}
	host.GroupStepWait, err = optionalDuration(root, 10*time.Minute, time.Minute, time.Hour, "runtime", "group", "step_wait")
	if err != nil {
		return err
	}
	host.GroupHaltAfter, err = optionalInt(root, 3, 1, 20, "runtime", "group", "halt_after")
	if err != nil {
		return err
	}
	if host.AllowedStates, err = loadYouTrackNames(root, "allowed_states"); err != nil {
		return err
	}
	if host.AllowedStates == nil {
		host.AllowedStates = []string{"Done", "Duplicate"}
	}
	if host.AllowedLinkTypes, err = loadYouTrackNames(root, "allowed_link_types"); err != nil {
		return err
	}
	if host.AllowedLinkTypes == nil {
		host.AllowedLinkTypes = []string{"Relates", "duplicates"}
	}
	if err := host.loadGrafanaCopy(root); err != nil {
		return err
	}
	if err := host.loadTypes(root); err != nil {
		return err
	}
	if err := host.loadMaxBytes(root); err != nil {
		return err
	}
	if err := host.loadShadowBuckets(root); err != nil {
		return err
	}
	for alias, fallback := range ShadowBucketDefaults(host.KVBucket, host.RecordsBucket) {
		host.ShadowBuckets[alias] = chooseShadow(host.ShadowBuckets, alias, fallback)
	}
	c.Host = host
	return nil
}

// ShadowBucketDefaults is the single MIG-4 default table for shadow hosts,
// keyed by the host.shadow.buckets aliases: the v1 data and records names
// suffixed _shadow, aegis_shadow_effects for effects, and <production
// name>_shadow for every other v2 store including the Object Store. Every
// reader of shadow bucket names derives its defaults from this table alone.
func ShadowBucketDefaults(kvBucket, recordsBucket string) map[string]string {
	return map[string]string{
		"data":           kvBucket + "_shadow",
		"records":        recordsBucket + "_shadow",
		"aegis_proc":     "aegis_proc_shadow",
		"aegis_effects":  "aegis_shadow_effects",
		"aegis_outbox":   "aegis_outbox_shadow",
		"aegis_timers":   "aegis_timers_shadow",
		"aegis_locks":    "aegis_locks_shadow",
		"aegis_rate":     "aegis_rate_shadow",
		"aegis_registry": "aegis_registry_shadow",
		"aegis_catalog":  "aegis_catalog_shadow",
		"aegis_blobs":    "aegis_blobs_shadow",
	}
}

func chooseShadow(values map[string]string, key, fallback string) string {
	if value := values[key]; value != "" {
		return value
	}
	return fallback
}

func loadHostEnable(root *yaml.Node) ([]string, error) {
	values, present, err := sequenceAt(root, "host", "enable")
	if err != nil {
		return nil, err
	}
	if !present {
		return []string{"*"}, nil
	}
	if len(values) == 0 {
		return nil, fmt.Errorf("%w: host.enable is empty", ErrInvalid)
	}
	seen := make(map[string]bool, len(values))
	for _, value := range values {
		if value == "*" {
			if len(values) != 1 {
				return nil, fmt.Errorf("%w: host.enable mixes the wildcard with type names", ErrInvalid)
			}
			continue
		}
		if !namePattern.MatchString(value) {
			return nil, fmt.Errorf("%w: host.enable contains an invalid type name", ErrInvalid)
		}
		if seen[value] {
			return nil, fmt.Errorf("%w: host.enable contains a duplicate type name", ErrInvalid)
		}
		seen[value] = true
	}
	return values, nil
}

func (c *HostConfig) loadTypes(root *yaml.Node) error {
	types, err := mappingAt(root, "host", "types")
	if err != nil {
		return err
	}
	for _, name := range mapNames(types) {
		if !namePattern.MatchString(name) {
			return fmt.Errorf("%w: host.types.%s has an invalid type name", ErrInvalid, name)
		}
		concurrency, err := optionalInt(root, 4, 1, 32, "host", "types", name, "concurrency")
		if err != nil {
			return err
		}
		maxInFlight, err := optionalInt(root, 32, 1, 256, "host", "types", name, "max_in_flight")
		if err != nil {
			return err
		}
		c.Types[name] = HostTypeConfig{Concurrency: concurrency, MaxInFlight: maxInFlight}
	}
	return nil
}

func (c *HostConfig) loadMaxBytes(root *yaml.Node) error {
	stores, err := mappingAt(root, "nats", "max_bytes")
	if err != nil {
		return err
	}
	allowed := make(map[string]bool, len(StoreNames))
	for _, name := range StoreNames {
		allowed[name] = true
	}
	for _, name := range mapNames(stores) {
		if !allowed[name] {
			continue // unknown keys are ignored by IF-18
		}
		value, err := optionalSize(root, c.MaxBytes[name], "nats", "max_bytes", name)
		if err != nil {
			return err
		}
		c.MaxBytes[name] = value
	}
	return nil
}

func (c *HostConfig) loadShadowBuckets(root *yaml.Node) error {
	buckets, err := mappingAt(root, "host", "shadow", "buckets")
	if err != nil {
		return err
	}
	for _, name := range mapNames(buckets) {
		value, present, err := scalarAt(buckets, name)
		if err != nil {
			return err
		}
		key := "host.shadow.buckets." + name
		if !present || strings.TrimSpace(value) == "" {
			return missingV2(key)
		}
		if strings.ContainsAny(value, "\r\n\x00") {
			return fmt.Errorf("%w: %s is not a valid bucket name", ErrInvalid, key)
		}
		c.ShadowBuckets[name] = value
	}
	return nil
}

// loadGrafanaCopy reads the optional host copy of grafana.base_url and
// grafana.datasources.<alias>.uid (owner answer E-41). The host never reads a
// Grafana token.
func (h *HostConfig) loadGrafanaCopy(root *yaml.Node) error {
	h.GrafanaDatasources = make(map[string]string)
	base, present, err := scalarAt(root, "grafana", "base_url")
	if err != nil {
		return err
	}
	if present {
		h.GrafanaBaseURL = strings.TrimSpace(base)
	}
	datasources, err := mappingAt(root, "grafana", "datasources")
	if err != nil {
		return err
	}
	for _, alias := range mapNames(datasources) {
		if !namePattern.MatchString(alias) || len(alias) > 20 {
			return fmt.Errorf("%w: grafana.datasources.%s has an invalid alias (lowercase name of at most 20 characters)", ErrInvalid, alias)
		}
		uid, present, err := scalarAt(datasources, alias, "uid")
		if err != nil {
			return err
		}
		if !present || !datasourceUIDPattern.MatchString(uid) {
			return fmt.Errorf("%w: grafana.datasources.%s.uid is missing or invalid", ErrInvalid, alias)
		}
		h.GrafanaDatasources[alias] = uid
	}
	return nil
}
