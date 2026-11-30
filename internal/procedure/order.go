package procedure

import "sort"

// ConsumerOrder returns the bus-triggered procedures of the set in the order
// their durable consumers are created: first the procedures on whose subject no loaded procedure
// publishes, by name; then the others, ordered among themselves so that each
// is created before every other one of them that publishes on its subject (a
// listener before its publisher), by name where that leaves a choice or these
// publishers form a circle. Publishers are all loaded procedures, HTTP
// triggered ones included. The order is derived entirely from loaded files.
// See openspec/specs/procedure-runtime/design.md, "Load boundary".
// See openspec/specs/procedure-runtime/spec.md, PRC-19.
func ConsumerOrder(set *Set) []*Procedure {
	published := map[string]bool{}
	for _, p := range set.Procedures {
		for _, s := range p.Publishes {
			published[s] = true
		}
	}
	first, rest := []*Procedure{}, []*Procedure{}
	for _, p := range set.Procedures {
		if p.Subject == "" {
			continue
		}
		if published[p.Subject] {
			rest = append(rest, p)
		} else {
			first = append(first, p)
		}
	}
	byName := func(l []*Procedure) {
		sort.SliceStable(l, func(i, j int) bool { return l[i].Name < l[j].Name })
	}
	byName(first)
	byName(rest)
	// before[a][b]: a must be created before b (b publishes on a's subject).
	waits := map[*Procedure]int{} // how many of rest must come before p
	before := map[*Procedure][]*Procedure{}
	for _, a := range rest {
		for _, b := range rest {
			if a == b {
				continue
			}
			for _, s := range b.Publishes {
				if s == a.Subject {
					before[a] = append(before[a], b)
					waits[b]++
					break
				}
			}
		}
	}
	out := append([]*Procedure{}, first...)
	done := map[*Procedure]bool{}
	for len(out) < len(first)+len(rest) {
		var next *Procedure
		for _, p := range rest { // by name: the first ready one
			if !done[p] && waits[p] == 0 {
				next = p
				break
			}
		}
		if next == nil { // a circle: the first remaining by name
			for _, p := range rest {
				if !done[p] {
					next = p
					break
				}
			}
		}
		done[next] = true
		out = append(out, next)
		for _, b := range before[next] {
			waits[b]--
		}
	}
	return out
}
