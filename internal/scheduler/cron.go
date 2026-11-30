package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/store"
)

const (
	// CronKeyPrefix is the recurring timer key family in aegis_timers.
	CronKeyPrefix = "cron."
	// ModuleRetentionWithoutSight is how long a leader tolerates no live module
	// heartbeat before deleting its recurring timers.
	ModuleRetentionWithoutSight = 7 * 24 * time.Hour
)

// Schedule is one root definition's recurring declaration.
type Schedule struct {
	Type   string
	Name   string
	Cron   string
	Key    string
	DefRev string
}

// CronRecord is the durable value at cron.<type>.<name>.
type CronRecord struct {
	Cron    string    `json:"cron"`
	Subject string    `json:"subject"`
	Key     string    `json:"key"`
	DefRev  string    `json:"def_rev"`
	LastDue time.Time `json:"last_due"`
	// Publishing is an internal crash-recovery claim. It is present only between
	// the last_due CAS and acknowledgement; recovery republishes the same due ID.
	Publishing bool `json:"publishing,omitempty"`
}

// CronEvent is the recurring timer event; it intentionally has no one-shot
// timer_id, pid, or generation fields.
type CronEvent struct {
	V         int       `json:"v"`
	Kind      string    `json:"kind"`
	Name      string    `json:"name"`
	Type      string    `json:"type"`
	Key       string    `json:"key"`
	Due       time.Time `json:"due"`
	Recurring bool      `json:"recurring"`
}

// MessageID returns the stable identity of one recurring due instant.
func (e CronEvent) MessageID() string {
	return fmt.Sprintf("cron:%s:%s:%d", e.Type, e.Name, e.Due.UnixMilli())
}

// RootKey returns the unique start key assigned to this due instant.
func (e CronEvent) RootKey() string {
	return fmt.Sprintf("%s:%d", e.Key, e.Due.UnixMilli())
}

// CronConfig contains the recurring timer dependencies.
type CronConfig struct {
	Timers    store.Store
	Catalog   store.Store
	Registry  store.Store
	Publisher Publisher
	Lease     *Lease
	Now       func() time.Time
	Logger    *slog.Logger
}

// Cron ensures and fires recurring timers under the scheduler lease.
type Cron struct {
	timers    store.Store
	catalog   store.Store
	registry  store.Store
	publisher Publisher
	lease     *Lease
	now       func() time.Time
	log       *slog.Logger

	seenMu   sync.Mutex
	lastSeen map[string]time.Time
}

// NewCron constructs the recurring half of a scheduler. The same fenced lease
// must protect both one-shot and recurring publication.
func NewCron(cfg CronConfig) (*Cron, error) {
	if cfg.Timers == nil || cfg.Catalog == nil || cfg.Registry == nil || cfg.Publisher == nil || cfg.Lease == nil {
		return nil, errors.New("scheduler: cron timers, catalog, registry, publisher, and lease are required")
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Cron{timers: cfg.Timers, catalog: cfg.Catalog, registry: cfg.Registry, publisher: cfg.Publisher,
		lease: cfg.Lease, now: cfg.Now, log: cfg.Logger, lastSeen: make(map[string]time.Time)}, nil
}

// ValidateCron validates a five-field UTC cron expression. Its smallest
// representable period is one minute; seconds and @-descriptors are rejected.
func ValidateCron(expression string) error {
	_, err := parseCron(expression)
	return err
}

// Ensure creates absent schedule records. A changed cron is updated only when
// the local definition revision is the registry's module authority.
func (c *Cron) Ensure(ctx context.Context, schedules []Schedule) error {
	seen := make(map[string]struct{}, len(schedules))
	for _, schedule := range schedules {
		if err := validateSchedule(schedule); err != nil {
			return err
		}
		key := CronKeyPrefix + schedule.Type + "." + schedule.Name
		if _, duplicate := seen[key]; duplicate {
			return fmt.Errorf("scheduler: duplicate recurring timer %s", key)
		}
		seen[key] = struct{}{}
		if err := c.ensureOne(ctx, key, schedule); err != nil {
			return err
		}
	}
	return nil
}

func validateSchedule(schedule Schedule) error {
	if !processTypePattern.MatchString(schedule.Type) || !processTypePattern.MatchString(schedule.Name) {
		return fmt.Errorf("scheduler: invalid recurring timer type or name %q.%q", schedule.Type, schedule.Name)
	}
	if schedule.Key == "" || schedule.DefRev == "" {
		return errors.New("scheduler: recurring timer key and def_rev are required")
	}
	if err := ValidateCron(schedule.Cron); err != nil {
		return fmt.Errorf("scheduler: recurring timer %s.%s: %w", schedule.Type, schedule.Name, err)
	}
	return nil
}

func (c *Cron) ensureOne(ctx context.Context, key string, schedule Schedule) error {
	want := CronRecord{Cron: schedule.Cron, Subject: "aegis.timer." + schedule.Type, Key: schedule.Key, DefRev: schedule.DefRev}
	entry, err := c.timers.Get(ctx, key)
	if errors.Is(err, store.ErrNotFound) {
		value, marshalErr := json.Marshal(want)
		if marshalErr != nil {
			return marshalErr
		}
		_, err = c.timers.Create(ctx, key, value)
		if errors.Is(err, store.ErrExists) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("scheduler: create recurring timer %s: %w", key, err)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("scheduler: read recurring timer %s: %w", key, err)
	}
	var current CronRecord
	if err := json.Unmarshal(entry.Value, &current); err != nil {
		return fmt.Errorf("scheduler: decode recurring timer %s: %w", key, err)
	}
	if current.Cron == schedule.Cron {
		return nil
	}
	module, err := c.catalog.Get(ctx, "module."+schedule.Type)
	if err != nil {
		return fmt.Errorf("scheduler: read recurring timer authority %s: %w", schedule.Type, err)
	}
	var authority struct {
		DefRev string `json:"def_rev"`
	}
	if err := json.Unmarshal(module.Value, &authority); err != nil {
		return fmt.Errorf("scheduler: decode module authority %s: %w", schedule.Type, err)
	}
	if authority.DefRev != schedule.DefRev {
		return nil
	}
	current.Cron = schedule.Cron
	current.Subject = want.Subject
	current.Key = want.Key
	current.DefRev = want.DefRev
	value, err := json.Marshal(current)
	if err != nil {
		return err
	}
	if _, err := c.timers.Update(ctx, key, value, entry.Revision); err != nil {
		return fmt.Errorf("scheduler: update recurring timer %s: %w", key, err)
	}
	return nil
}

// ScanOnce coalesces missed instants to the latest due instant and advances
// last_due by CAS before publication.
func (c *Cron) ScanOnce(ctx context.Context) error {
	if !c.lease.Held() {
		return nil
	}
	entries, err := store.List(ctx, c.timers, CronKeyPrefix)
	if err != nil {
		return fmt.Errorf("scheduler: list recurring timers: %w", err)
	}
	for _, entry := range entries {
		if !c.lease.Held() {
			return ErrLeaseLost
		}
		var record CronRecord
		if err := json.Unmarshal(entry.Value, &record); err != nil {
			return fmt.Errorf("scheduler: decode recurring timer %s: %w", entry.Key, err)
		}
		typeAndName := strings.Split(strings.TrimPrefix(entry.Key, CronKeyPrefix), ".")
		if len(typeAndName) != 2 || record.Subject != "aegis.timer."+typeAndName[0] {
			return fmt.Errorf("scheduler: recurring timer %s has inconsistent identity", entry.Key)
		}
		processType, name := typeAndName[0], typeAndName[1]
		stale, err := c.stale(ctx, processType, c.now())
		if err != nil {
			return err
		}
		if stale {
			fenced, err := c.lease.Fence(ctx)
			if err != nil {
				return err
			}
			if !fenced {
				return ErrLeaseLost
			}
			if err := store.DeleteAtRevision(ctx, c.timers, entry.Key, entry.Revision); err != nil {
				return fmt.Errorf("scheduler: delete stale recurring timer %s: %w", entry.Key, err)
			}
			continue
		}
		due, err := LatestCronDue(record.Cron, c.now())
		if err != nil {
			return fmt.Errorf("scheduler: recurring timer %s: %w", entry.Key, err)
		}
		recovering := record.Publishing
		if recovering {
			if record.LastDue.IsZero() {
				return fmt.Errorf("scheduler: recurring timer %s has a publication claim without last_due", entry.Key)
			}
			// Coalesce a still-newer missed instant, but otherwise recover the exact
			// claimed event. A quiet record with last_due alone is never re-fired.
			if due.IsZero() || !due.After(record.LastDue) {
				due = record.LastDue
			}
		}
		if due.IsZero() || !recovering && !due.After(record.LastDue) {
			continue
		}
		// Prove leadership before claiming or recovering an event. Once claimed,
		// publication continues across a handover just like SCH-3: the fixed ID
		// deduplicates the new leader's recovery of the same in-flight record.
		fenced, err := c.lease.Fence(ctx)
		if err != nil {
			return err
		}
		if !fenced {
			return ErrLeaseLost
		}
		claimRevision := entry.Revision
		if !recovering || due.After(record.LastDue) {
			record.LastDue = due
			record.Publishing = true
			value, err := json.Marshal(record)
			if err != nil {
				return err
			}
			claimRevision, err = c.timers.Update(ctx, entry.Key, value, entry.Revision)
			if err != nil {
				if errors.Is(err, store.ErrRevision) || errors.Is(err, store.ErrNotFound) {
					continue
				}
				return fmt.Errorf("scheduler: advance recurring timer %s: %w", entry.Key, err)
			}
		}
		event := CronEvent{V: 1, Kind: "timer", Name: name, Type: processType, Key: record.Key, Due: due, Recurring: true}
		data, err := json.Marshal(event)
		if err != nil {
			return err
		}
		// A zero Trace makes the bus start a new root: cron is not caused by the
		// scheduler's own handling context or by an unrelated hook trace.
		if _, err := c.publisher.PublishMessage(ctx, bus.Publication{Subject: record.Subject, MsgID: event.MessageID(), Data: data}); err != nil {
			return fmt.Errorf("scheduler: publish recurring timer %s: %w", entry.Key, err)
		}
		record.Publishing = false
		value, err := json.Marshal(record)
		if err != nil {
			return err
		}
		if _, err := c.timers.Update(ctx, entry.Key, value, claimRevision); err != nil {
			if errors.Is(err, store.ErrRevision) || errors.Is(err, store.ErrNotFound) {
				continue
			}
			return fmt.Errorf("scheduler: finish recurring timer %s: %w", entry.Key, err)
		}
		c.log.Info("timer published", "key", entry.Key, "subject", record.Subject, "msg_id", event.MessageID())
	}
	return nil
}

func (c *Cron) stale(ctx context.Context, processType string, now time.Time) (bool, error) {
	entries, err := store.List(ctx, c.registry, "mod."+processType+".")
	if err != nil {
		return false, fmt.Errorf("scheduler: list live modules %s: %w", processType, err)
	}
	c.seenMu.Lock()
	defer c.seenMu.Unlock()
	if len(entries) > 0 {
		c.lastSeen[processType] = now
		return false, nil
	}
	last, ok := c.lastSeen[processType]
	if !ok {
		// Do not delete immediately after every host restarts; seven days without a
		// heartbeat must first be observed by this scheduler.
		c.lastSeen[processType] = now
		return false, nil
	}
	return now.Sub(last) >= ModuleRetentionWithoutSight, nil
}

// SignalDeclaration is the subject/key pair relevant to recurring routing.
type SignalDeclaration struct {
	Subject string
	Key     string
}

// RootState describes whether the constant-key root exists and is non-terminal.
type RootState struct {
	Key         string
	NonTerminal bool
}

// Route is the process-runtime interpretation of a recurring event.
type Route struct {
	Kind string // start or signal
	Key  string
}

// RouteCron delivers to an open constant-key signal root when declared;
// otherwise every due instant starts a distinct epoch-ms keyed root.
func RouteCron(event CronEvent, signals []SignalDeclaration, root *RootState) Route {
	if root != nil && root.NonTerminal && root.Key == event.Key {
		for _, signal := range signals {
			if signal.Subject == "aegis.timer."+event.Type && signal.Key == event.Key {
				return Route{Kind: "signal", Key: event.Key}
			}
		}
	}
	return Route{Kind: "start", Key: event.RootKey()}
}

// LatestCronDue returns the latest scheduled instant at or before now. The
// search is UTC and bounded to eight years, covering February 29 schedules.
func LatestCronDue(expression string, now time.Time) (time.Time, error) {
	expressionCron, err := parseCron(expression)
	if err != nil {
		return time.Time{}, err
	}
	cutoff := now.UTC().Truncate(time.Minute)
	day := time.Date(cutoff.Year(), cutoff.Month(), cutoff.Day(), 0, 0, 0, 0, time.UTC)
	for i := 0; i < 8*366; i++ {
		if expressionCron.dayMatches(day) {
			for hi := len(expressionCron.hours) - 1; hi >= 0; hi-- {
				for mi := len(expressionCron.minutes) - 1; mi >= 0; mi-- {
					candidate := time.Date(day.Year(), day.Month(), day.Day(), expressionCron.hours[hi], expressionCron.minutes[mi], 0, 0, time.UTC)
					if !candidate.After(cutoff) {
						return candidate, nil
					}
				}
			}
		}
		day = day.AddDate(0, 0, -1)
	}
	return time.Time{}, nil
}

type parsedCron struct {
	minutes    []int
	hours      []int
	days       map[int]bool
	months     map[int]bool
	weekdays   map[int]bool
	domLimited bool
	dowLimited bool
}

func (p parsedCron) dayMatches(day time.Time) bool {
	if !p.months[int(day.Month())] {
		return false
	}
	dom := p.days[day.Day()]
	dow := p.weekdays[int(day.Weekday())]
	switch {
	case p.domLimited && p.dowLimited:
		return dom || dow
	case p.domLimited:
		return dom
	case p.dowLimited:
		return dow
	default:
		return true
	}
}

func parseCron(expression string) (parsedCron, error) {
	fields := strings.Fields(expression)
	if len(fields) != 5 || strings.Join(fields, " ") != strings.TrimSpace(expression) {
		return parsedCron{}, fmt.Errorf("cron %q must contain exactly five space-separated fields", expression)
	}
	limits := [][2]int{{0, 59}, {0, 23}, {1, 31}, {1, 12}, {0, 7}}
	sets := make([]map[int]bool, 5)
	limited := make([]bool, 5)
	for i, field := range fields {
		set, star, err := parseCronField(field, limits[i][0], limits[i][1], i)
		if err != nil {
			return parsedCron{}, fmt.Errorf("cron field %d %q: %w", i+1, field, err)
		}
		sets[i] = set
		limited[i] = !star
	}
	if set, ok := sets[4][7]; ok && set {
		sets[4][0] = true
		delete(sets[4], 7)
	}
	toSlice := func(set map[int]bool) []int {
		out := make([]int, 0, len(set))
		for value := range set {
			out = append(out, value)
		}
		sort.Ints(out)
		return out
	}
	return parsedCron{minutes: toSlice(sets[0]), hours: toSlice(sets[1]), days: sets[2], months: sets[3], weekdays: sets[4], domLimited: limited[2], dowLimited: limited[4]}, nil
}

func parseCronField(field string, minimum, maximum, fieldIndex int) (map[int]bool, bool, error) {
	out := make(map[int]bool)
	star := field == "*"
	for _, item := range strings.Split(field, ",") {
		if item == "" {
			return nil, false, errors.New("empty list item")
		}
		base := item
		step := 1
		if strings.Contains(item, "/") {
			parts := strings.Split(item, "/")
			if len(parts) != 2 {
				return nil, false, errors.New("invalid step")
			}
			base = parts[0]
			parsed, err := strconv.Atoi(parts[1])
			if err != nil || parsed <= 0 {
				return nil, false, errors.New("step must be a positive integer")
			}
			step = parsed
		}
		start, end := minimum, maximum
		if base != "*" {
			bounds := strings.Split(base, "-")
			if len(bounds) > 2 {
				return nil, false, errors.New("invalid range")
			}
			value, err := parseCronValue(bounds[0], fieldIndex)
			if err != nil {
				return nil, false, err
			}
			start, end = value, value
			if len(bounds) == 2 {
				end, err = parseCronValue(bounds[1], fieldIndex)
				if err != nil {
					return nil, false, err
				}
			} else if strings.Contains(item, "/") {
				end = maximum
			}
		}
		if start < minimum || end > maximum || start > end {
			return nil, false, fmt.Errorf("value outside %d..%d", minimum, maximum)
		}
		for value := start; value <= end; {
			out[value] = true
			// Check before adding so a very large positive step cannot wrap int
			// and manufacture negative cron values.
			if step > end-value {
				break
			}
			value += step
		}
	}
	return out, star, nil
}

func parseCronValue(value string, fieldIndex int) (int, error) {
	if number, err := strconv.Atoi(value); err == nil {
		return number, nil
	}
	names := map[int][]string{
		3: {"jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"},
		4: {"sun", "mon", "tue", "wed", "thu", "fri", "sat"},
	}[fieldIndex]
	for i, name := range names {
		if strings.EqualFold(value, name) {
			if fieldIndex == 3 {
				return i + 1, nil
			}
			return i, nil
		}
	}
	return 0, fmt.Errorf("invalid cron value %q", value)
}
