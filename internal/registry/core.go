package registry

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/store"
)

var (
	storeGetArgsSchema    = json.RawMessage(`{"type":"object","properties":{"bucket_alias":{"type":"string","enum":["data","proc","effects"]},"key":{"type":"string","pattern":"^[A-Za-z0-9._:=-]{1,256}$"}},"required":["bucket_alias","key"],"additionalProperties":false}`)
	storeScanArgsSchema   = json.RawMessage(`{"type":"object","properties":{"bucket_alias":{"type":"string","enum":["data","proc","effects"]},"prefix":{"type":"string","maxLength":256,"pattern":"^[A-Za-z0-9._:=-]{0,256}$"},"cursor":{"type":["string","null"]},"limit":{"type":"integer","minimum":1,"maximum":500}},"required":["bucket_alias","prefix"],"additionalProperties":false,"oneOf":[{"properties":{"bucket_alias":{"const":"data"},"prefix":{"minLength":1}}},{"properties":{"bucket_alias":{"enum":["proc","effects"]}}}]}`)
	objectsPutArgsSchema  = json.RawMessage(`{"type":"object","properties":{"name":{"type":"string","maxLength":128,"pattern":"^[a-z0-9][a-z0-9._-]{0,126}(/([a-z0-9._-]*[a-z0-9_-][a-z0-9._-]*|\\.{3,}))*$"},"content_ref":{"type":"string","maxLength":256,"pattern":"^[a-z0-9][a-z0-9._-]{0,254}(/([a-z0-9._-]*[a-z0-9_-][a-z0-9._-]*|\\.{3,}))*$"},"content":{},"ttl":{"type":["integer","string"],"minimum":3600000,"maximum":604800000}},"required":["name"],"additionalProperties":false,"oneOf":[{"required":["content"]},{"required":["content_ref"]}]}`)
	objectOutputSchema    = json.RawMessage(`{"type":"object","properties":{"outcome":{"const":"stored"},"ref":{"type":"object"}},"required":["outcome","ref"],"additionalProperties":false}`)
	storeGetOutputSchema  = json.RawMessage(`{"type":"object","properties":{"outcome":{"enum":["found","absent"]},"value":{},"revision":{"type":"integer"}},"required":["outcome"],"additionalProperties":false}`)
	storeScanOutputSchema = json.RawMessage(`{"type":"object","properties":{"outcome":{"const":"page"},"items":{"type":"array","items":{"type":"object"}},"next_cursor":{"type":["string","null"]}},"required":["outcome","items","next_cursor"],"additionalProperties":false}`)
)

// ObjectInfo is the storage-neutral object metadata needed by REG-14. SHA256 is
// lowercase hexadecimal, independently of the NATS wire digest representation.
type ObjectInfo struct {
	Name     string
	Size     uint64
	SHA256   string
	Metadata map[string]string
}

// ObjectStore is the minimal object capability consumed by Core. Create must be
// atomic create-only across hosts; natsx owns the JetStream implementation.
type ObjectStore interface {
	Info(ctx context.Context, name string) (ObjectInfo, error)
	Read(ctx context.Context, name string) (ObjectInfo, []byte, error)
	Create(ctx context.Context, name string, content []byte, metadata map[string]string) (ObjectInfo, error)
}

// Core executes host-owned operations without writing any KV bucket.
type Core struct {
	Buckets map[string]store.Store
	Objects ObjectStore
	Now     func() time.Time

	objectMu sync.Mutex
}

func (c *Core) now() time.Time {
	if c.Now != nil {
		return c.Now()
	}
	return time.Now()
}

type GetOutput struct {
	Outcome  string          `json:"outcome"`
	Value    json.RawMessage `json:"value,omitempty"`
	Revision uint64          `json:"revision,omitempty"`
}

type ScanOutput struct {
	Outcome    string     `json:"outcome"`
	Items      []ScanItem `json:"items"`
	NextCursor *string    `json:"next_cursor"`
}

type ScanItem struct {
	Key      string          `json:"key"`
	Value    json.RawMessage `json:"value"`
	Revision uint64          `json:"revision"`
}

type BlobRef struct {
	Bucket      string `json:"bucket"`
	Name        string `json:"name"`
	Size        uint64 `json:"size"`
	SHA256      string `json:"sha256"`
	ContentType string `json:"content_type"`
}

type PutOutput struct {
	Outcome string  `json:"outcome"`
	Ref     BlobRef `json:"ref"`
}

func (c *Core) Get(ctx context.Context, args json.RawMessage) (GetOutput, error) {
	if err := ValidateArguments([]json.RawMessage{storeGetArgsSchema}, args); err != nil {
		return GetOutput{}, invalidArgs()
	}
	var input struct {
		BucketAlias string `json:"bucket_alias"`
		Key         string `json:"key"`
	}
	if err := decodeStrict(args, &input); err != nil {
		return GetOutput{}, invalidArgs()
	}
	bucket, ok := c.Buckets[input.BucketAlias]
	if !ok || bucket == nil {
		return GetOutput{}, invalidArgs()
	}
	entry, err := bucket.Get(ctx, input.Key)
	if errors.Is(err, store.ErrNotFound) {
		return GetOutput{Outcome: "absent"}, nil
	}
	if err != nil {
		return GetOutput{}, err
	}
	value := storedJSONValue(entry.Value)
	return GetOutput{Outcome: "found", Value: value, Revision: entry.Revision}, nil
}

func (c *Core) Scan(ctx context.Context, args json.RawMessage) (ScanOutput, error) {
	if err := ValidateArguments([]json.RawMessage{storeScanArgsSchema}, args); err != nil {
		return ScanOutput{}, invalidArgs()
	}
	var input struct {
		BucketAlias string  `json:"bucket_alias"`
		Prefix      string  `json:"prefix"`
		Cursor      *string `json:"cursor"`
		Limit       *int    `json:"limit"`
	}
	if err := decodeStrict(args, &input); err != nil {
		return ScanOutput{}, invalidArgs()
	}
	bucket, ok := c.Buckets[input.BucketAlias]
	if !ok || bucket == nil || (input.Prefix == "" && input.BucketAlias == "data") {
		return ScanOutput{}, invalidArgs()
	}
	limit := 100
	if input.Limit != nil {
		limit = *input.Limit
	}
	after := ""
	if input.Cursor != nil {
		decoded, err := decodeScanCursor(*input.Cursor, input.BucketAlias, input.Prefix)
		if err != nil {
			return ScanOutput{}, invalidArgs()
		}
		after = decoded
	}
	entries, err := store.List(ctx, bucket, input.Prefix)
	if err != nil {
		return ScanOutput{}, err
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Key < entries[j].Key })
	output := ScanOutput{Outcome: "page", Items: make([]ScanItem, 0, limit)}
	lastKey := ""
	// size is the encoded length of the page built so far with a null
	// next_cursor; F-1056 (owner answer E-68 to blocker F-1055, option (a) of
	// D-210, P-135): a page ends before its encoded output would exceed
	// scanPageMaxBytes.
	size := len(scanPageFrame)
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Key, input.Prefix) || (after != "" && entry.Key <= after) {
			continue
		}
		if len(output.Items) == limit {
			cursor := encodeScanCursor(input.BucketAlias, input.Prefix, lastKey)
			output.NextCursor = &cursor
			return output, nil
		}
		item := ScanItem{Key: entry.Key, Value: storedJSONValue(entry.Value), Revision: entry.Revision}
		encoded, err := json.Marshal(item)
		if err != nil {
			return ScanOutput{}, err
		}
		separator := 0
		if len(output.Items) > 0 {
			separator = 1
		}
		if len(output.Items) == 0 && len(encoded) > scanPageMaxBytes {
			return ScanOutput{}, &CallError{Class: "limit", Code: "too_large", Message: "one stored value exceeds the store.scan page cap"}
		}
		// The page with this item must still fit when a next_cursor resuming
		// after it replaces the null one.
		resume := encodeScanCursor(input.BucketAlias, input.Prefix, entry.Key)
		if len(output.Items) > 0 && size+separator+len(encoded)+len(resume)+2-len("null") > scanPageMaxBytes {
			cursor := encodeScanCursor(input.BucketAlias, input.Prefix, lastKey)
			output.NextCursor = &cursor
			return output, nil
		}
		size += separator + len(encoded)
		output.Items = append(output.Items, item)
		lastKey = entry.Key
	}
	return output, nil
}

// scanPageMaxBytes is the byte cap of one store.scan page (F-1056, owner
// answer E-68 to blocker F-1055, option (a) of D-210, P-135): it reuses the
// 192 KiB output figure of the effector operations (PRIM-12), which keeps a
// result envelope within 256 KiB, the event limit of the process that reads
// the page. A page always holds at least one
// item; an item whose encoding alone exceeds the cap fails `limit` `too_large`.
const scanPageMaxBytes = 192 << 10

// scanPageFrame is the encoded page without items and with a null cursor.
const scanPageFrame = `{"outcome":"page","items":[],"next_cursor":null}`

type scanCursor struct {
	V      int    `json:"v"`
	Alias  string `json:"bucket_alias"`
	Prefix string `json:"prefix"`
	After  string `json:"after"`
}

func encodeScanCursor(alias, prefix, after string) string {
	data, _ := json.Marshal(scanCursor{V: 1, Alias: alias, Prefix: prefix, After: after})
	return base64.RawURLEncoding.EncodeToString(data)
}

func decodeScanCursor(encoded, alias, prefix string) (string, error) {
	data, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil || len(data) > 1024 {
		return "", errors.New("invalid cursor")
	}
	var cursor scanCursor
	if err := decodeStrict(data, &cursor); err != nil || cursor.V != 1 || cursor.Alias != alias || cursor.Prefix != prefix || !keyPattern.MatchString(cursor.After) {
		return "", errors.New("cursor does not match this scan")
	}
	return cursor.After, nil
}

func storedJSONValue(data []byte) json.RawMessage {
	if _, err := decodeJSONValue(data); err == nil {
		return bytes.Clone(data)
	}
	encoded, _ := json.Marshal(map[string]string{"b64": base64.StdEncoding.EncodeToString(data)})
	return encoded
}

// PutObject stores or copies content under <caller type>/<name>. Atomic Create
// closes the cross-host check/write race; a loser re-reads the winner's digest.
func (c *Core) PutObject(ctx context.Context, callerType string, args json.RawMessage) (PutOutput, error) {
	if c.Objects == nil || !namePattern.MatchString(callerType) {
		return PutOutput{}, invalidArgs()
	}
	if err := ValidateArguments([]json.RawMessage{objectsPutArgsSchema}, args); err != nil {
		return PutOutput{}, invalidArgs()
	}
	var input struct {
		Name       string          `json:"name"`
		ContentRef json.RawMessage `json:"content_ref"`
		Content    json.RawMessage `json:"content"`
		TTL        *Duration       `json:"ttl"`
	}
	if err := decodeStrict(args, &input); err != nil {
		return PutOutput{}, invalidArgs()
	}
	if !validObjectName(input.Name, 128) || (len(input.ContentRef) == 0) == (len(input.Content) == 0) {
		return PutOutput{}, invalidArgs()
	}
	ttl := DefaultObjectTTL
	if input.TTL != nil {
		ttl = input.TTL.Duration
	}
	if ttl < time.Hour || ttl > DefaultObjectTTL {
		return PutOutput{}, invalidArgs()
	}
	var content []byte
	contentType := "application/octet-stream"
	if len(input.ContentRef) > 0 {
		var source string
		if err := decodeStrict(input.ContentRef, &source); err != nil || !validObjectName(source, 256) {
			return PutOutput{}, invalidArgs()
		}
		info, data, err := c.Objects.Read(ctx, source)
		if err != nil {
			return PutOutput{}, err
		}
		content = data
		if info.Metadata["content_type"] != "" {
			contentType = info.Metadata["content_type"]
		}
	} else {
		value, err := decodeJSONValue(input.Content)
		if err != nil || value == nil {
			return PutOutput{}, invalidArgs()
		}
		if text, ok := value.(string); ok {
			content = []byte(text)
			contentType = "text/plain"
		} else {
			var compact bytes.Buffer
			if err := json.Compact(&compact, input.Content); err != nil {
				return PutOutput{}, invalidArgs()
			}
			content = compact.Bytes()
			contentType = "application/json"
		}
	}
	if len(content) > MaxInlineBytes && len(input.ContentRef) == 0 {
		return PutOutput{}, invalidArgs()
	}
	digestBytes := sha256.Sum256(content)
	digest := hex.EncodeToString(digestBytes[:])
	name := callerType + "/" + input.Name
	c.objectMu.Lock()
	defer c.objectMu.Unlock()
	info, err := c.Objects.Info(ctx, name)
	if err == nil {
		if info.SHA256 == digest {
			if info.Metadata["content_type"] != "" {
				contentType = info.Metadata["content_type"]
			}
			return PutOutput{Outcome: "stored", Ref: objectRef(name, info.Size, digest, contentType)}, nil
		}
		return PutOutput{}, &CallError{Class: "precondition", Code: "name_conflict", Message: "object name already holds different content"}
	}
	if !errors.Is(err, ErrObjectNotFound) && !errors.Is(err, store.ErrNotFound) {
		return PutOutput{}, err
	}
	metadata := map[string]string{
		"expires_at":   c.now().UTC().Add(ttl).Format("2006-01-02T15:04:05.000Z"),
		"content_type": contentType,
	}
	info, err = c.Objects.Create(ctx, name, content, metadata)
	if errors.Is(err, store.ErrExists) {
		winner, infoErr := c.Objects.Info(ctx, name)
		if infoErr != nil {
			return PutOutput{}, infoErr
		}
		if winner.SHA256 == digest {
			if winner.Metadata["content_type"] != "" {
				contentType = winner.Metadata["content_type"]
			}
			return PutOutput{Outcome: "stored", Ref: objectRef(name, winner.Size, digest, contentType)}, nil
		}
		return PutOutput{}, &CallError{Class: "precondition", Code: "name_conflict", Message: "object name was created concurrently with different content"}
	}
	if err != nil {
		return PutOutput{}, err
	}
	if info.SHA256 == "" {
		info.SHA256 = digest
	}
	return PutOutput{Outcome: "stored", Ref: objectRef(name, info.Size, info.SHA256, contentType)}, nil
}

func objectRef(name string, size uint64, digest, contentType string) BlobRef {
	return BlobRef{Bucket: BlobBucket, Name: name, Size: size, SHA256: digest, ContentType: contentType}
}

func validObjectName(name string, maximum int) bool {
	if len(name) < 1 || len(name) > maximum || strings.HasSuffix(name, "/") || ((name[0] < 'a' || name[0] > 'z') && (name[0] < '0' || name[0] > '9')) {
		return false
	}
	for _, character := range name {
		if (character < 'a' || character > 'z') && (character < '0' || character > '9') && !strings.ContainsRune("._/-", character) {
			return false
		}
	}
	for _, segment := range strings.Split(name, "/") {
		if segment == "" || segment == "." || segment == ".." {
			return false
		}
	}
	return true
}

func invalidArgs() error {
	return &CallError{Class: "invalid", Code: "args_schema", Message: "arguments do not match the core operation schema"}
}

func coreOperationErrors(class Class, adapterErrors ...ErrorDeclaration) []ErrorDeclaration {
	descriptors := make([]effector.ErrorDescriptor, 0, len(adapterErrors)+1)
	descriptors = append(descriptors, effector.ErrorDescriptor{Class: effector.ClassTransient, Code: effector.CodeStoreUnavailable})
	for _, declaration := range adapterErrors {
		descriptors = append(descriptors, effector.ErrorDescriptor{Class: effector.ErrorClass(declaration.Class), Code: declaration.Code})
	}
	combined := effector.ManifestErrors(effector.OperationClass(class), descriptors...)
	declarations := make([]ErrorDeclaration, 0, len(combined))
	for _, descriptor := range combined {
		declarations = append(declarations, ErrorDeclaration{Class: string(descriptor.Class), Code: descriptor.Code})
	}
	return declarations
}

// CoreManifests returns exactly the two reserved target manifests served by a
// host. External effectors cannot pass ValidateManifest with these targets.
func CoreManifests(instance, version string, startedAt time.Time) []Manifest {
	readLimits := Limits{
		Concurrency: 4, MaxInFlight: 32, AttemptTimeout: NewDuration(10 * time.Second),
		MaxAttempts: 5, Backoff: NewDuration(2 * time.Second), BackoffMax: NewDuration(60 * time.Second),
		DeferMax: 3, RateKeys: []string{}, Rate: nil,
	}
	writeLimits := readLimits
	return []Manifest{
		{
			V: 1, Target: "store", Version: version, Instance: instance, StartedAt: startedAt,
			ReplicasMax: 64, Identity: nil, Gates: map[string]string{},
			Ops: map[string]Operation{
				"get":  {Class: ClassRead, ArgsSchema: cloneRaw(storeGetArgsSchema), OutputSchema: cloneRaw(storeGetOutputSchema), Outcomes: []string{"found", "absent"}, Errors: coreOperationErrors(ClassRead), Limits: readLimits},
				"scan": {Class: ClassRead, ArgsSchema: cloneRaw(storeScanArgsSchema), OutputSchema: cloneRaw(storeScanOutputSchema), Outcomes: []string{"page"}, Errors: coreOperationErrors(ClassRead), Limits: readLimits},
			},
		},
		{
			V: 1, Target: "objects", Version: version, Instance: instance, StartedAt: startedAt,
			ReplicasMax: 64, Identity: nil, Gates: map[string]string{},
			Ops: map[string]Operation{
				"put": {
					Class: ClassWriteIdempotent, ArgsSchema: cloneRaw(objectsPutArgsSchema), OutputSchema: cloneRaw(objectOutputSchema),
					Outcomes: []string{"stored"}, Errors: coreOperationErrors(ClassWriteIdempotent, ErrorDeclaration{Class: "precondition", Code: "name_conflict"}),
					Limits: writeLimits, Reconcile: &Reconcile{Grace: NewDuration(30 * time.Second)},
				},
			},
		},
	}
}
