package effectrt

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/askripe/aegis/internal/store"
)

type recordLocation struct {
	bucket string
	key    string
}

func (e *Engine) locationFor(processKey, pid string) (recordLocation, error) {
	if e.def.Record == nil {
		return recordLocation{bucket: "proc", key: "proc." + e.def.Name + "." + pid}, nil
	}
	if processKey == "" {
		return recordLocation{}, errors.New("effectrt: record key is required at a declared location")
	}
	key, err := RecordKey(e.def.Record, processKey)
	if err != nil {
		return recordLocation{}, err
	}
	return recordLocation{bucket: "data", key: key}, nil
}

func (e *Engine) bucket(location recordLocation) (store.Store, error) {
	if location.bucket == "data" {
		if e.data == nil {
			return nil, errors.New("effectrt: data bucket is not configured")
		}
		return e.data, nil
	}
	return e.proc, nil
}

func (e *Engine) loadAt(ctx context.Context, location recordLocation) (*Record, error) {
	bucket, err := e.bucket(location)
	if err != nil {
		return nil, err
	}
	entry, err := bucket.Get(ctx, location.key)
	if errors.Is(err, store.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var record Record
	if err := json.Unmarshal(entry.Value, &record); err != nil {
		return nil, fmt.Errorf("effectrt: decode record %s: %w", location.key, err)
	}
	record.revision = entry.Revision
	record.location = location
	if err := e.hydrateV1Record(&record, entry); err != nil {
		return nil, err
	}
	return &record, nil
}

// hydrateV1Record interprets a link written before the process runtime existed.
// It only changes the in-memory view: the stored bytes and revision stay exactly
// as they were until a real transition commits under MIG-1.
func (e *Engine) hydrateV1Record(record *Record, entry store.Entry) error {
	if e.def.Record == nil || e.def.Name != "link" || record.Type != "" || record.PID != "" || record.Status != "" {
		return nil
	}
	if record.State != "open" && record.State != "closed" {
		return nil
	}
	processKey, err := processKeyFromRecordLocation(e.def.Record, entry.Key)
	if err != nil {
		return fmt.Errorf("effectrt: hydrate v1 record %s: %w", entry.Key, err)
	}
	rawEpisode, present := record.Foreign["episode"]
	if !present {
		return fmt.Errorf("effectrt: hydrate v1 record %s: episode is absent", entry.Key)
	}
	var episode string
	if err := json.Unmarshal(rawEpisode, &episode); err != nil || episode == "" {
		return fmt.Errorf("effectrt: hydrate v1 record %s: invalid episode", entry.Key)
	}
	sequence, err := strconv.ParseInt(episode, 10, 64)
	if err != nil || sequence < 0 {
		return fmt.Errorf("effectrt: hydrate v1 record %s: invalid episode sequence", entry.Key)
	}
	data := map[string]any{
		"link": entry.Key, "episode": episode, "opened_seq": sequence,
		"last_seq": sequence, "members": int64(0),
	}
	if rawTicket, exists := record.Foreign["ticket"]; exists {
		var ticket string
		if err := json.Unmarshal(rawTicket, &ticket); err != nil {
			return fmt.Errorf("effectrt: hydrate v1 record %s: invalid ticket", entry.Key)
		}
		data["ticket"] = ticket
	}
	record.Type = e.def.Name
	record.PID = ProcessID(e.def.Name, processKey)
	record.Key = processKey
	record.Status = "running"
	record.Data = data
	if record.StartAt.IsZero() {
		record.StartAt = entry.Created
	}
	return nil
}

// processKeyFromRecordLocation maps a stored record key back to its root
// process key. A composite template of k parts resolves by splitting the
// remainder on dots into exactly k parts joined with colons.
func processKeyFromRecordLocation(ref *RecordRef, recordKey string) (string, error) {
	prefix := recordPrefix(ref.Key)
	if !strings.HasPrefix(recordKey, prefix) {
		return "", errors.New("record key is outside its declared prefix")
	}
	remainder := strings.TrimPrefix(recordKey, prefix)
	if parts := compositePlaceholderCount(ref.Key); parts > 0 {
		fields := strings.Split(remainder, ".")
		if len(fields) != parts {
			return "", errors.New("composite record key has wrong arity")
		}
		for _, field := range fields {
			if field == "" {
				return "", errors.New("composite record key has an empty part")
			}
		}
		return strings.Join(fields, ":"), nil
	}
	switch {
	case strings.Contains(ref.Key, "{key_hash}"):
		return "", errors.New("a hashed v1 process key cannot be recovered")
	case remainder == "":
		return "", errors.New("record key has no process-key value")
	default:
		return remainder, nil
	}
}

func (e *Engine) loadForPID(ctx context.Context, pid, processKey string) (*Record, error) {
	if processKey != "" {
		location, err := e.locationFor(processKey, pid)
		if err != nil {
			return nil, err
		}
		return e.loadAt(ctx, location)
	}
	if e.def.Record == nil {
		location, _ := e.locationFor("", pid)
		return e.loadAt(ctx, location)
	}
	// Result and timer frames intentionally carry no root key. Locate the
	// declared record by its persisted pid using the bucket's literal-prefix
	// listing, rather than maintaining a non-durable in-memory index.
	location := recordLocation{bucket: "data", key: recordPrefix(e.def.Record.Key)}
	entries, err := store.List(ctx, e.data, location.key)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		var record Record
		if err := json.Unmarshal(entry.Value, &record); err != nil {
			return nil, fmt.Errorf("effectrt: decode record %s: %w", entry.Key, err)
		}
		if record.PID == pid && record.Type == e.def.Name {
			record.revision = entry.Revision
			record.location = recordLocation{bucket: "data", key: entry.Key}
			return &record, nil
		}
	}
	return nil, nil
}

func (e *Engine) newRecord(event Event, location recordLocation) *Record {
	r := &Record{
		Type: e.def.Name, PID: event.PID, Key: event.Key, Status: "running",
		State: e.def.Initial, Data: map[string]any{}, StartAt: event.At,
		Slots: map[string]*Slot{}, Timers: map[string]*Timer{}, Pending: []PendingItem{},
		EventIDs: []string{}, Foreign: map[string]json.RawMessage{}, location: location,
		revision: event.RecordRevision,
	}
	if event.Command != nil {
		r.Params = cloneMap(event.Command.Args)
		cmd := *event.Command
		r.Invocation = &cmd
		if e.def.Keyed {
			r.Callers = map[string]Command{cmd.CmdID: cmd}
			r.Answered = []Answered{}
		}
	}
	return r
}

func (e *Engine) encodeRecord(record *Record) ([]byte, error) {
	if e.def.Record != nil {
		if record.Foreign == nil {
			record.Foreign = map[string]json.RawMessage{}
		}
		for _, name := range e.def.Record.Mirror {
			value, exists := record.Data[name]
			if !exists {
				delete(record.Foreign, name)
				continue
			}
			encoded, err := json.Marshal(value)
			if err != nil {
				return nil, transitionError("record mirror %s is not JSON", name)
			}
			record.Foreign[name] = encoded
		}
	}
	encoded, err := json.Marshal(record)
	if err != nil {
		return nil, transitionError("record is not JSON: %v", err)
	}
	if len(encoded) > MaxRecordBytes {
		return encoded, transitionError("encoded process record is %d bytes, above 768 KiB", len(encoded))
	}
	return encoded, nil
}

func (e *Engine) fitFailureRecord(record *Record) {
	for {
		encoded, err := e.encodeRecord(record)
		if err == nil || len(encoded) <= MaxRecordBytes {
			return
		}
		switch {
		case len(record.Data) != 0:
			// The attempted transition's data was never applied. If the prior
			// data itself leaves no room for the mandatory failure envelope, the
			// size cap takes precedence and the terminal record drops that data.
			record.Data = map[string]any{}
		case record.Params != nil:
			record.Params = nil
		case len(record.Answered) != 0:
			// Keyed history is already oldest-first and bounded; evict further
			// oldest entries until the terminal failure and its cancellations fit.
			record.Answered = append([]Answered(nil), record.Answered[1:]...)
		default:
			return
		}
	}
}

func (e *Engine) saveRecord(ctx context.Context, record *Record) error {
	if e.def.DefinitionRev != "" {
		// HST-4 stores created and committed definition revisions separately. The first native commit
		// fills created when reading an older record without it.
		if record.DefRev.Created == "" {
			record.DefRev.Created = e.def.DefinitionRev
		}
		record.DefRev.Committed = e.def.DefinitionRev
	}
	encoded, err := e.encodeRecord(record)
	if err != nil {
		return err
	}
	bucket, err := e.bucket(record.location)
	if err != nil {
		return err
	}
	if record.revision == 0 {
		rev, err := bucket.Create(ctx, record.location.key, encoded)
		if err != nil {
			return err
		}
		record.revision = rev
		return nil
	}
	rev, err := bucket.Update(ctx, record.location.key, encoded, record.revision)
	if err != nil {
		return err
	}
	record.revision = rev
	return nil
}

func (e *Engine) removePending(ctx context.Context, location recordLocation, ids []string) error {
	wanted := make(map[string]bool, len(ids))
	for _, id := range ids {
		wanted[id] = true
	}
	for {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		record, err := e.loadAt(ctx, location)
		if err != nil {
			return err
		}
		if record == nil {
			return errors.New("effectrt: record vanished during pending removal")
		}
		kept := record.Pending[:0]
		removed := false
		for _, item := range record.Pending {
			if wanted[item.ID] {
				removed = true
				continue
			}
			kept = append(kept, item)
		}
		if !removed {
			return nil
		}
		record.Pending = kept
		if err := e.saveRecord(ctx, record); err != nil {
			if errors.Is(err, store.ErrRevision) || errors.Is(err, store.ErrExists) {
				continue
			}
			return err
		}
		return nil
	}
}

func isTerminalRecord(r *Record) bool {
	if r == nil {
		return false
	}
	switch r.Status {
	case "", "running":
		return false
	default:
		return true
	}
}

func restartRecord(base *Record, event Event, location recordLocation, keepData bool) *Record {
	fresh := &Record{
		Type: base.Type, PID: base.PID, Key: base.Key, Status: "running",
		State: base.State, Data: map[string]any{}, StartAt: event.At,
		DefRev: base.DefRev,
		Slots:  map[string]*Slot{}, Timers: map[string]*Timer{}, Pending: []PendingItem{},
		EventIDs: append([]string(nil), base.EventIDs...), Foreign: base.Foreign,
		Answered: base.Answered, revision: base.revision, location: location,
	}
	// State is reset by the caller to the definition's initial value. Keeping
	// generation entries without command fields fences every late answer.
	for name, old := range base.Slots {
		fresh.Slots[name] = &Slot{Status: "idle", Gen: old.Gen}
	}
	for name, old := range base.Timers {
		fresh.Timers[name] = &Timer{Name: name, Gen: old.Gen, Status: "cancelled"}
	}
	if keepData {
		fresh.Data = cloneMap(base.Data)
	}
	if event.Command != nil {
		cmd := *event.Command
		fresh.Invocation = &cmd
		fresh.Params = cloneMap(cmd.Args)
		if fresh.Callers == nil {
			fresh.Callers = map[string]Command{}
		}
		fresh.Callers[cmd.CmdID] = cmd
	}
	return fresh
}

func subjectForCall(target string) (subject, targetName, op string) {
	if strings.Contains(target, ".") {
		parts := strings.SplitN(target, ".", 2)
		return "aegis.cmd." + target, parts[0], parts[1]
	}
	return "aegis.cmd.proc." + target, "proc", target
}
