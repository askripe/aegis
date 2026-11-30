package effectrt

import (
	"context"
	"fmt"

	effectscheduler "github.com/askripe/aegis/internal/scheduler"
)

// recurringDelivery reports the scheduler's published recurring (SCH-9) timer
// payload: `{"v":1,"kind":"timer","name","type","key","due","recurring":true}`.
// It has neither the pid nor the generation of a runtime-armed timer, so the
// two families never overlap.
func recurringDelivery(object map[string]any) bool {
	recurring, _ := object["recurring"].(bool)
	return recurring
}

// routeRecurringEvent resolves one recurring timer delivery to its SCH-9
// route. A recurring event whose subject is declared among the signals of a
// non-terminal root at the constant key is delivered to that root as a signal
// (EFR-6); every other recurring event starts the root keyed <key>:<due epoch
// ms>. The decision is the scheduler's own RouteCron over the live root state.
func (e *Engine) routeRecurringEvent(ctx context.Context, event Event) (Event, error) {
	if event.Key == "" {
		return event, fmt.Errorf("effectrt: recurring timer event on aegis.timer.%s carries no key", e.def.Name)
	}
	if event.At.IsZero() {
		return event, fmt.Errorf("effectrt: recurring timer event on aegis.timer.%s carries no due time", e.def.Name)
	}
	declarations := []effectscheduler.SignalDeclaration{}
	for _, trigger := range e.def.Signals {
		if trigger.Subject != "aegis.timer."+e.def.Name {
			continue
		}
		key, err := e.evaluateKey(trigger, event)
		if err != nil {
			return event, fmt.Errorf("effectrt: recurring signal key on %s: %w", trigger.Subject, err)
		}
		declarations = append(declarations, effectscheduler.SignalDeclaration{Subject: trigger.Subject, Key: key})
	}
	var root *effectscheduler.RootState
	record, err := e.loadForPID(ctx, ProcessID(e.def.Name, event.Key), event.Key)
	if err != nil {
		return event, err
	}
	if record != nil && !isTerminalRecord(record) {
		root = &effectscheduler.RootState{Key: event.Key, NonTerminal: true}
	}
	cron := effectscheduler.CronEvent{V: 1, Kind: "timer", Name: event.TimerName, Type: e.def.Name,
		Key: event.Key, Due: event.At, Recurring: true}
	route := effectscheduler.RouteCron(cron, declarations, root)
	event.Kind = route.Kind
	event.Key = route.Key
	event.PID = ProcessID(e.def.Name, route.Key)
	return event, nil
}
