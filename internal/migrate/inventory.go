package migrate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/store"
	"github.com/nats-io/nats.go/jetstream"
)

// ConsumerReader is the read-only JetStream consumer boundary used by inventory.
type ConsumerReader interface {
	Consumer(context.Context, string, string) (jetstream.Consumer, error)
}

// InventoryOptions selects the existing buckets and v1 consumers. Proc is
// optional during initial cutover and supplied for rollback inventory.
type InventoryOptions struct {
	Data        store.Store
	Proc        store.Store
	Consumers   ConsumerReader
	Stream      string
	V1Consumers []string
}

// ConsumerInventory records the stream ack floor F and both forms of pending
// work. F+1 is the first sequence used by consumer cutover.
type ConsumerInventory struct {
	Name       string `json:"name"`
	AckFloor   uint64 `json:"ack_floor"`
	Pending    uint64 `json:"pending"`
	AckPending int    `json:"ack_pending"`
}

// IndexMismatch identifies an index that points at a link owned by another ticket.
type IndexMismatch struct {
	Issue  string `json:"issue"`
	Link   string `json:"link"`
	Ticket string `json:"ticket"`
}

// MultiLinkIndex preserves the v1-visible primary link and all v2 relink targets.
type MultiLinkIndex struct {
	Issue string   `json:"issue"`
	Link  string   `json:"link"`
	Links []string `json:"links"`
}

// ArmedSlot is abandoned work reported during rollback, never resumed by inventory.
type ArmedSlot struct {
	Record   string    `json:"record"`
	Type     string    `json:"type"`
	PID      string    `json:"pid"`
	Slot     string    `json:"slot"`
	Target   string    `json:"target"`
	CmdID    string    `json:"cmd_id"`
	Deadline time.Time `json:"deadline"`
}

// InventoryReport is the stable machine-readable baseline written to stdout.
// Empty lists are encoded as [] rather than null.
type InventoryReport struct {
	LinksByState         map[string]int      `json:"links_by_state"`
	TicketedWithoutIndex []string            `json:"ticketed_without_index"`
	IndexWithoutLink     []string            `json:"index_without_link"`
	IndexTicketMismatch  []IndexMismatch     `json:"index_ticket_mismatch"`
	OpenWithoutTicket    []string            `json:"open_without_ticket"`
	Consumers            []ConsumerInventory `json:"consumers"`
	ArmedSlots           []ArmedSlot         `json:"armed_slots"`
	MultiLinkIndexes     []MultiLinkIndex    `json:"multi_link_indexes"`
}

type linkValue struct {
	State   string `json:"state"`
	Ticket  string `json:"ticket"`
	Episode string `json:"episode"`
}

type ticketIndex struct {
	Link  string   `json:"link"`
	Links []string `json:"links"`
}

// Inventory reads only KV values and consumer info. Inconsistencies are data in
// a successful report and never become a cutover-blocking error by themselves.
func Inventory(ctx context.Context, options InventoryOptions) (InventoryReport, error) {
	report := InventoryReport{
		LinksByState: map[string]int{}, TicketedWithoutIndex: []string{},
		IndexWithoutLink: []string{}, IndexTicketMismatch: []IndexMismatch{},
		OpenWithoutTicket: []string{}, Consumers: []ConsumerInventory{},
		ArmedSlots: []ArmedSlot{}, MultiLinkIndexes: []MultiLinkIndex{},
	}
	if options.Data == nil {
		return report, errors.New("migrate: inventory data store is required")
	}
	entries, err := store.List(ctx, options.Data, "")
	if err != nil {
		return report, fmt.Errorf("migrate: inventory data: %w", err)
	}
	links := map[string]linkValue{}
	indexes := map[string]ticketIndex{}
	for _, entry := range entries {
		switch {
		case strings.HasPrefix(entry.Key, "link."):
			var value linkValue
			if err := strictJSON(entry.Value, &value); err != nil {
				return report, fmt.Errorf("migrate: inventory %s: %w", entry.Key, err)
			}
			if value.State == "" || value.Episode == "" {
				return report, fmt.Errorf("migrate: inventory %s: state and episode are required", entry.Key)
			}
			links[entry.Key] = value
			report.LinksByState[value.State]++
			if value.State == "open" && value.Ticket == "" {
				report.OpenWithoutTicket = append(report.OpenWithoutTicket, entry.Key)
			}
			if err := appendArmedSlots(&report, entry); err != nil {
				return report, err
			}
		case strings.HasPrefix(entry.Key, "tkr."):
			// STR-7 record location of the ticket type in the data bucket
			// (E-59, F-999 option (b)).
			if err := appendArmedSlots(&report, entry); err != nil {
				return report, err
			}
		case strings.HasPrefix(entry.Key, "ticket."):
			var index ticketIndex
			if err := strictJSON(entry.Value, &index); err != nil {
				return report, fmt.Errorf("migrate: inventory %s: %w", entry.Key, err)
			}
			indexes[entry.Key] = index
		}
	}
	for key, link := range links {
		if link.Ticket != "" {
			if _, present := indexes["ticket."+link.Ticket]; !present {
				report.TicketedWithoutIndex = append(report.TicketedWithoutIndex, key)
			}
		}
	}
	for key, index := range indexes {
		issue := strings.TrimPrefix(key, "ticket.")
		bound := boundLinks(index)
		missing := false
		for _, linkKey := range bound {
			link, present := links[linkKey]
			if !present {
				missing = true
				continue
			}
			if link.Ticket != issue {
				report.IndexTicketMismatch = append(report.IndexTicketMismatch, IndexMismatch{Issue: issue, Link: linkKey, Ticket: link.Ticket})
			}
		}
		if len(bound) == 0 || missing {
			report.IndexWithoutLink = append(report.IndexWithoutLink, issue)
		}
		if len(bound) > 1 {
			report.MultiLinkIndexes = append(report.MultiLinkIndexes, MultiLinkIndex{Issue: issue, Link: index.Link, Links: append([]string(nil), index.Links...)})
		}
	}
	if options.Proc != nil {
		if err := collectArmedSlots(ctx, options.Proc, &report); err != nil {
			return report, err
		}
	}
	if len(options.V1Consumers) != 0 {
		if options.Consumers == nil || options.Stream == "" {
			return report, errors.New("migrate: inventory consumer reader and stream are required")
		}
		for _, name := range options.V1Consumers {
			consumer, err := options.Consumers.Consumer(ctx, options.Stream, name)
			if errors.Is(err, jetstream.ErrConsumerNotFound) {
				// A missing consumer is meaningful after cleanup and is simply absent
				// from the report, rather than being recreated for observation.
				continue
			}
			if err != nil {
				return report, fmt.Errorf("migrate: inventory consumer %s: %w", name, err)
			}
			info, err := consumer.Info(ctx)
			if err != nil {
				return report, fmt.Errorf("migrate: inventory consumer %s info: %w", name, err)
			}
			report.Consumers = append(report.Consumers, ConsumerInventory{
				Name: name, AckFloor: info.AckFloor.Stream, Pending: info.NumPending, AckPending: info.NumAckPending,
			})
		}
	}
	sortInventory(&report)
	return report, nil
}

// WriteInventory emits exactly one JSON value and a newline to stdout.
func WriteInventory(ctx context.Context, output io.Writer, options InventoryOptions) error {
	if output == nil {
		return errors.New("migrate: inventory stdout is required")
	}
	report, err := Inventory(ctx, options)
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(output)
	encoder.SetEscapeHTML(false)
	return encoder.Encode(report)
}

func collectArmedSlots(ctx context.Context, proc store.Store, report *InventoryReport) error {
	entries, err := store.List(ctx, proc, "proc.")
	if err != nil {
		return fmt.Errorf("migrate: inventory process records: %w", err)
	}
	for _, entry := range entries {
		if err := appendArmedSlots(report, entry); err != nil {
			return err
		}
	}
	return nil
}

// appendArmedSlots reports the armed slots of one process record, read from
// proc.<type>.<pid> in aegis_proc or from a STR-7 record location in the data
// bucket (tkr.<H>.<E>, link.<H>). A v1 link value decodes with no slots.
func appendArmedSlots(report *InventoryReport, entry store.Entry) error {
	var record effectrt.Record
	if err := strictJSON(entry.Value, &record); err != nil {
		return fmt.Errorf("migrate: inventory process %s: %w", entry.Key, err)
	}
	for name, slot := range record.Slots {
		if slot == nil || slot.Status != "armed" {
			continue
		}
		report.ArmedSlots = append(report.ArmedSlots, ArmedSlot{
			Record: entry.Key, Type: record.Type, PID: record.PID, Slot: name,
			Target: slot.Target, CmdID: slot.CmdID, Deadline: slot.Deadline,
		})
	}
	return nil
}

func boundLinks(index ticketIndex) []string {
	seen := map[string]bool{}
	out := []string{}
	for _, key := range append([]string{index.Link}, index.Links...) {
		if key != "" && !seen[key] {
			seen[key] = true
			out = append(out, key)
		}
	}
	return out
}

func sortInventory(report *InventoryReport) {
	sort.Strings(report.TicketedWithoutIndex)
	sort.Strings(report.IndexWithoutLink)
	sort.Strings(report.OpenWithoutTicket)
	sort.Slice(report.IndexTicketMismatch, func(i, j int) bool {
		if report.IndexTicketMismatch[i].Issue != report.IndexTicketMismatch[j].Issue {
			return report.IndexTicketMismatch[i].Issue < report.IndexTicketMismatch[j].Issue
		}
		return report.IndexTicketMismatch[i].Link < report.IndexTicketMismatch[j].Link
	})
	sort.Slice(report.MultiLinkIndexes, func(i, j int) bool { return report.MultiLinkIndexes[i].Issue < report.MultiLinkIndexes[j].Issue })
	sort.Slice(report.Consumers, func(i, j int) bool { return report.Consumers[i].Name < report.Consumers[j].Name })
	sort.Slice(report.ArmedSlots, func(i, j int) bool {
		if report.ArmedSlots[i].Record != report.ArmedSlots[j].Record {
			return report.ArmedSlots[i].Record < report.ArmedSlots[j].Record
		}
		return report.ArmedSlots[i].Slot < report.ArmedSlots[j].Slot
	})
}

func strictJSON(data []byte, target any) error {
	decoder := json.NewDecoder(strings.NewReader(string(data)))
	decoder.UseNumber()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("trailing JSON value")
		}
		return err
	}
	return nil
}
