package effectrt

import (
	"strings"
	"testing"
)

// TestSCH9ScheduleEntryHasOnlyItsMembers checks F-965: a schedule entry has
// the members name, cron and key; `timezone` and `data`, which SCH-9 does not
// define and nothing read, are rejected by the strict loader like any unknown
// member, while the same entry without them loads.
func TestSCH9ScheduleEntryHasOnlyItsMembers(t *testing.T) {
	base := "schedules: [{name: nightly, cron: '0 3 * * *', key: all%s}]\n"
	accepted, err := ParseDefinition([]byte(rootProcess("enrich")+strings.Replace(base, "%s", "", 1)), "enrich.yaml")
	if err != nil {
		t.Fatalf("a schedule with name, cron and key was rejected: %v", err)
	}
	if len(accepted.Schedules) != 1 || accepted.Schedules[0] != (Schedule{Name: "nightly", Cron: "0 3 * * *", Key: "all"}) {
		t.Fatalf("schedules = %+v", accepted.Schedules)
	}
	for name, member := range map[string]string{"timezone": ", timezone: Europe/Berlin", "data": ", data: {x: 1}"} {
		t.Run(name, func(t *testing.T) {
			_, err := ParseDefinition([]byte(rootProcess("enrich")+strings.Replace(base, "%s", member, 1)), "enrich.yaml")
			if err == nil || !strings.Contains(err.Error(), name) {
				t.Fatalf("schedule member %s: error %v, want a rejection naming it", name, err)
			}
		})
	}
}
