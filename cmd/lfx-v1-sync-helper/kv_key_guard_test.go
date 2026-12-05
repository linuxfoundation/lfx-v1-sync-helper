// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// hugeKeyPart is longer than any key limit and made of key-legal characters,
// like the identifier in lfx-self-serve-ops#1933.
var hugeKeyPart = strings.Repeat("a", 8192)

func TestKVKeyLimitsBoundDerivedSubjects(t *testing.T) {
	for _, bucket := range []string{v1ObjectsBucket, v1MappingsBucket} {
		limit := maxKVKeyLen(bucket)
		atLimit := strings.Repeat("k", limit)
		if err := validateKVKey(atLimit, limit); err != nil {
			t.Fatalf("%s: key at the limit rejected: %v", bucket, err)
		}
		if got := len(kvDirectGetPrefix(bucket) + atLimit); got != maxKVSubjectLen {
			t.Fatalf("%s: direct-get subject for a key at the limit is %d bytes, want %d", bucket, got, maxKVSubjectLen)
		}
		if got := len("$KV." + bucket + "." + atLimit); got > maxKVSubjectLen {
			t.Fatalf("%s: publish subject %d bytes exceeds %d", bucket, got, maxKVSubjectLen)
		}
		if err := validateKVKey(atLimit+"k", limit); !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("%s: key one byte over the limit = %v, want ErrInvalidKey", bucket, err)
		}
	}
	if maxKVKeyLen(v1ObjectsBucket) != 208 || maxKVKeyLen(v1MappingsBucket) != 206 {
		t.Fatalf("key limits = %d/%d, want 208/206", maxKVKeyLen(v1ObjectsBucket), maxKVKeyLen(v1MappingsBucket))
	}
}

func TestValidateKVKey(t *testing.T) {
	for _, key := range []string{
		"project.sfid.a0a000000000001AAA",
		"committee.uid.00000000-0000-4000-8000-0000000000c1",
		"pending.v1_to_v2.update.committee_settings.00000000-0000-4000-8000-0000000000c1",
		"salesforce_b2b-Account.0014100001NrJWnAAN",
		"a/b=c",
	} {
		if err := validateMappingKey(key); err != nil {
			t.Errorf("validateMappingKey(%q) = %v, want nil", key, err)
		}
	}
	for name, key := range map[string]string{
		"empty":          "",
		"huge":           "project.sfid." + hugeKeyPart,
		"leading dot":    ".project",
		"trailing dot":   "project.",
		"empty token":    "project..sfid",
		"space":          "project.sfid.a b",
		"wildcard":       "project.sfid.*",
		"full wildcard":  "project.>",
		"hash":           "table.1#2",
		"control":        "project\r\nPUB x 1",
		"non-ascii":      "project.sfid.é",
		"subject prefix": "$KV.v1-mappings.x",
	} {
		err := validateMappingKey(key)
		if !errors.Is(err, ErrInvalidKey) {
			t.Errorf("%s: validateMappingKey = %v, want ErrInvalidKey", name, err)
			continue
		}
		if len(key) > 64 && strings.Contains(err.Error(), key) {
			t.Errorf("%s: error message echoes the key", name)
		}
	}
}

// panicKV fails the test on any call that reaches the underlying bucket.
type panicKV struct {
	jetstream.KeyValue
	t *testing.T
}

func (p *panicKV) Bucket() string { return v1MappingsBucket }

func (p *panicKV) Get(context.Context, string) (jetstream.KeyValueEntry, error) {
	p.t.Fatal("invalid key reached the bucket")
	return nil, nil
}

func TestBoundedKeyValueRejectsBeforeDelegating(t *testing.T) {
	// Every key-taking method of the embedded panicKV is nil except Get, so a
	// call that reaches it panics or fails the test.
	kv := newBoundedKV(&panicKV{t: t})
	ctx := t.Context()
	key := "project.sfid." + hugeKeyPart
	checks := map[string]error{}
	_, checks["Get"] = kv.Get(ctx, key)
	_, checks["GetRevision"] = kv.GetRevision(ctx, key, 1)
	_, checks["Put"] = kv.Put(ctx, key, []byte("v"))
	_, checks["PutString"] = kv.PutString(ctx, key, "v")
	_, checks["Create"] = kv.Create(ctx, key, []byte("v"))
	_, checks["Update"] = kv.Update(ctx, key, []byte("v"), 1)
	checks["Delete"] = kv.Delete(ctx, key)
	checks["Purge"] = kv.Purge(ctx, key)
	_, checks["History"] = kv.History(ctx, key)
	_, checks["Watch"] = kv.Watch(ctx, key)
	_, checks["Watch wildcard"] = kv.Watch(ctx, "project.sfid."+hugeKeyPart+".*")
	_, checks["WatchFiltered"] = kv.WatchFiltered(ctx, []string{"project.sfid.*", key})
	_, checks["ListKeysFiltered"] = kv.ListKeysFiltered(ctx, "committee.>", key)
	for method, err := range checks {
		if !errors.Is(err, ErrInvalidKey) {
			t.Errorf("%s = %v, want ErrInvalidKey", method, err)
		}
	}
}

func TestValidateKVPattern(t *testing.T) {
	limit := maxKVKeyLen(v1MappingsBucket)
	for _, pattern := range []string{
		"project.sfid.*",
		"committee.>",
		"*.uid.*",
		">",
		"project.sfid.a0a000000000001AAA",
		"a/b=c.*",
	} {
		if err := validateKVPattern(pattern, limit); err != nil {
			t.Errorf("validateKVPattern(%q) = %v, want nil", pattern, err)
		}
	}
	for name, pattern := range map[string]string{
		"empty":          "",
		"huge":           "project.sfid." + hugeKeyPart,
		"huge wildcard":  "project." + hugeKeyPart + ".*",
		"leading dot":    ".project.*",
		"trailing dot":   "project.*.",
		"empty token":    "project..*",
		"> not last":     "project.>.sfid",
		"partial *":      "project.sfid.a*",
		"partial >":      "project.sfid>",
		"space":          "project.sfid.a b",
		"control":        "project.*\r\nPUB x 1",
		"non-ascii":      "project.sfid.é",
		"subject prefix": "$KV.v1-mappings.>",
		"one over limit": strings.Repeat("k", limit+1),
	} {
		err := validateKVPattern(pattern, limit)
		if !errors.Is(err, ErrInvalidKey) {
			t.Errorf("%s: validateKVPattern = %v, want ErrInvalidKey", name, err)
			continue
		}
		if len(pattern) > 64 && strings.Contains(err.Error(), pattern) {
			t.Errorf("%s: error message echoes the pattern", name)
		}
	}
	if err := validateKVPattern(strings.Repeat("k", limit), limit); err != nil {
		t.Errorf("pattern at the limit rejected: %v", err)
	}
}

// watchRecorderKV records the patterns that reach the bucket.
type watchRecorderKV struct {
	jetstream.KeyValue
	watched []string
}

func (w *watchRecorderKV) Bucket() string { return v1MappingsBucket }

func (w *watchRecorderKV) Watch(_ context.Context, keys string, _ ...jetstream.WatchOpt) (jetstream.KeyWatcher, error) {
	w.watched = append(w.watched, keys)
	return nil, nil
}

func (w *watchRecorderKV) WatchFiltered(_ context.Context, keys []string, _ ...jetstream.WatchOpt) (jetstream.KeyWatcher, error) {
	w.watched = append(w.watched, keys...)
	return nil, nil
}

func (w *watchRecorderKV) ListKeysFiltered(_ context.Context, filters ...string) (jetstream.KeyLister, error) {
	w.watched = append(w.watched, filters...)
	return nil, nil
}

func TestBoundedKeyValueDelegatesValidPatterns(t *testing.T) {
	rec := &watchRecorderKV{}
	kv := newBoundedKV(rec)
	ctx := t.Context()
	if _, err := kv.Watch(ctx, "project.sfid.*"); err != nil {
		t.Fatalf("Watch = %v", err)
	}
	if _, err := kv.WatchFiltered(ctx, []string{"committee.>", "committee.uid.00000000-0000-4000-8000-0000000000c1"}); err != nil {
		t.Fatalf("WatchFiltered = %v", err)
	}
	if _, err := kv.ListKeysFiltered(ctx, "project.sfid.*"); err != nil {
		t.Fatalf("ListKeysFiltered = %v", err)
	}
	want := []string{"project.sfid.*", "committee.>", "committee.uid.00000000-0000-4000-8000-0000000000c1", "project.sfid.*"}
	if strings.Join(rec.watched, " ") != strings.Join(want, " ") {
		t.Fatalf("patterns delegated = %q, want %q", rec.watched, want)
	}
}

func TestBoundedKeyValueDelegatesValidKeys(t *testing.T) {
	fake := newFakeKV()
	kv := &boundedKeyValue{KeyValue: fake, maxKeyLen: maxKVKeyLen(v1ObjectsBucket)}
	if _, err := kv.Create(t.Context(), "platform-collaboration__c.a0a000000000002AAA", []byte("v")); err != nil {
		t.Fatal(err)
	}
	entry, err := kv.Get(t.Context(), "platform-collaboration__c.a0a000000000002AAA")
	if err != nil || string(entry.Value()) != "v" {
		t.Fatalf("Get = %v, %v", entry, err)
	}
	if _, err := kv.Get(t.Context(), "missing.key"); !errors.Is(err, jetstream.ErrKeyNotFound) {
		t.Fatalf("Get missing = %v, want jetstream.ErrKeyNotFound", err)
	}
}

func TestKVMappingStorePassesInvalidKeyThrough(t *testing.T) {
	store := newKVMappingStore(newBoundedKV(&panicKV{t: t}))
	key := "committee.uid." + hugeKeyPart
	if _, err := store.Get(t.Context(), key); !errors.Is(err, ErrInvalidKey) || errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("Get = %v, want ErrInvalidKey and not ErrKeyNotFound", err)
	}
	if _, err := store.Update(t.Context(), key, []byte("v"), 1); !errors.Is(err, ErrInvalidKey) || errors.Is(err, ErrRevisionMismatch) {
		t.Fatalf("Update = %v, want ErrInvalidKey and not ErrRevisionMismatch", err)
	}
	if _, err := store.Create(t.Context(), key, []byte("v")); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("Create = %v, want ErrInvalidKey", err)
	}
	if err := store.Delete(t.Context(), key); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("Delete = %v, want ErrInvalidKey", err)
	}
}

func TestPGMappingStoreRejectsInvalidKeyBeforeQuery(t *testing.T) {
	// A nil pool panics on any query, so reaching the database fails the test.
	store := newPGMappingStore(nil)
	ctx := t.Context()
	key := "committee.uid." + hugeKeyPart
	checks := map[string]error{}
	_, checks["Get"] = store.Get(ctx, key)
	_, checks["Put"] = store.Put(ctx, key, []byte("v"))
	_, checks["Update"] = store.Update(ctx, key, []byte("v"), 1)
	_, checks["Create"] = store.Create(ctx, key, []byte("v"))
	checks["Delete"] = store.Delete(ctx, key)
	for method, err := range checks {
		if !errors.Is(err, ErrInvalidKey) {
			t.Errorf("%s = %v, want ErrInvalidKey", method, err)
		}
	}
}

func TestLookupHandlerRejectsInvalidKey(t *testing.T) {
	nc, err := nats.Connect(startCommitteeEventsTestBroker(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	if _, err := nc.QueueSubscribe(lookupSubject, natsQueue, lookupHandler); err != nil {
		t.Fatal(err)
	}
	store := setupPendingMarkerTest(t)
	for name, key := range map[string]string{
		"huge":     "project.sfid." + strings.Repeat("a", 3000),
		"empty":    "",
		"wildcard": "project.sfid.>",
	} {
		msg, err := nc.Request(lookupSubject, []byte(key), 5*time.Second)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if string(msg.Data) != lookupInvalidKeyResponse {
			t.Fatalf("%s: response = %q, want %q", name, msg.Data, lookupInvalidKeyResponse)
		}
	}
	if store.getCalls != 0 {
		t.Fatalf("store consulted %d times for invalid keys", store.getCalls)
	}
	// The responder (and its connection) is still serving.
	msg, err := nc.Request(lookupSubject, []byte("project.sfid.a0a000000000001AAA"), 5*time.Second)
	if err != nil || string(msg.Data) != "" {
		t.Fatalf("valid lookup after rejections = %q, %v", msg.Data, err)
	}
}

func indexingEventJSON(t *testing.T, objectID string, data map[string]any) []byte {
	t.Helper()
	body, err := json.Marshal(map[string]any{"data": data})
	if err != nil {
		t.Fatal(err)
	}
	event, err := json.Marshal(map[string]any{"object_id": objectID, "action": "created", "body": json.RawMessage(body)})
	if err != nil {
		t.Fatal(err)
	}
	return event
}

func TestIndexingEventsWithInvalidIDsAreRejectedBeforeStore(t *testing.T) {
	const validUID = "00000000-0000-4000-8000-0000000000c1"
	for _, tt := range []struct {
		name    string
		subject string
		proc    committeeEventProcessor
		id      string
		data    map[string]any
	}{
		{"committee huge object_id", "lfx.committee.created", processCommitteeIndexingEvent, hugeKeyPart, map[string]any{"project_uid": validUID}},
		{"committee huge project_uid", "lfx.committee.created", processCommitteeIndexingEvent, validUID, map[string]any{"project_uid": hugeKeyPart}},
		{"committee non-UUID parent_uid", "lfx.committee.created", processCommitteeIndexingEvent, validUID, map[string]any{"project_uid": validUID, "parent_uid": "parent"}},
		{"member huge object_id", "lfx.committee_member.created", processCommitteeMemberIndexingEvent, hugeKeyPart, map[string]any{"committee_uid": validUID}},
		{"member huge committee_uid", "lfx.committee_member.created", processCommitteeMemberIndexingEvent, validUID, map[string]any{"committee_uid": hugeKeyPart}},
		{"settings huge object_id", "lfx.committee_settings.updated", processCommitteeSettingsIndexingEvent, hugeKeyPart, map[string]any{"business_email_required": true}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			store := setupPendingMarkerTest(t)
			// ErrInvalidKey is permanent: the handler dead-letters it.
			if err := tt.proc(t.Context(), tt.subject, indexingEventJSON(t, tt.id, tt.data)); !errors.Is(err, ErrInvalidKey) {
				t.Fatalf("processor = %v, want ErrInvalidKey (permanent, dead-lettered)", err)
			}
			if calls := store.getCalls + store.putCalls + store.createCalls + store.updateCalls + store.deleteCalls; calls != 0 {
				t.Fatalf("mapping store called %d times", calls)
			}
		})
	}
}

func TestBlankParentUIDIsNotRejected(t *testing.T) {
	const uid = "00000000-0000-4000-8000-0000000000a1"
	for _, blank := range []string{"", "  ", "\t\n"} {
		data := map[string]any{"parent_uid": blank, "project_uid": uid}
		if field := invalidUIDField(data, "project_uid", "parent_uid"); field != "" {
			t.Fatalf("parent_uid %q: invalidUIDField = %q, want none: a blank parent means no parent", blank, field)
		}
	}
	// A non-blank UID with surrounding whitespace is rejected: some handlers
	// build keys from the untrimmed value.
	for _, padded := range []string{" " + uid, uid + " ", "\t" + uid + "\n"} {
		for _, field := range []string{"project_uid", "parent_uid"} {
			data := map[string]any{"parent_uid": uid, "project_uid": uid}
			data[field] = padded
			if got := invalidUIDField(data, "project_uid", "parent_uid"); got != field {
				t.Errorf("%s %q: invalidUIDField = %q, want %q", field, padded, got, field)
			}
		}
	}
}

func TestProjectIndexerEventWithInvalidIDSkipsStore(t *testing.T) {
	for name, event := range map[string][]byte{
		"huge object_id": indexingEventJSON(t, hugeKeyPart, nil),
		"huge parent":    indexingEventJSON(t, "00000000-0000-4000-8000-0000000000a1", map[string]any{"parent_uid": hugeKeyPart}),
		"huge legal":     indexingEventJSON(t, "00000000-0000-4000-8000-0000000000a1", map[string]any{"legal_parent_uid": hugeKeyPart}),
	} {
		t.Run(name, func(t *testing.T) {
			store := setupPendingMarkerTest(t)
			projectIndexerEventHandler(&nats.Msg{Subject: "lfx.project.created", Data: event})
			if calls := store.getCalls + store.putCalls + store.createCalls + store.updateCalls + store.deleteCalls; calls != 0 {
				t.Fatalf("mapping store called %d times", calls)
			}
		})
	}
}

func TestCommitteeEventsHandlerDeadLettersInvalidKey(t *testing.T) {
	dlq := useFakeDLQ(t)
	invalid := func(context.Context, string, []byte) error {
		return errors.Join(errors.New("lookup"), ErrInvalidKey)
	}
	handler := newCommitteeEventsIngestHandler(invalid, invalid, invalid)
	for _, subject := range []string{"lfx.committee.created", "lfx.committee_member.created", "lfx.committee_settings.updated"} {
		msg := &fakeMsg{subject: subject, data: []byte(`{}`)}
		handler(msg)
		if msg.acked || msg.nacked || msg.termReason != "invalid_key" {
			t.Fatalf("%s: acked=%v nacked=%v term=%q, want dead-letter + Term without ACK or NAK", subject, msg.acked, msg.nacked, msg.termReason)
		}
	}
	if got := len(dlq.published()); got != 3 {
		t.Fatalf("dead-letter records = %d, want 3", got)
	}
}

func TestKVMessageHandlerDeadLettersInvalidSubjectKey(t *testing.T) {
	dlq := useFakeDLQ(t)
	origKV := v1KV
	v1KV = &panicKV{t: t}
	t.Cleanup(func() { v1KV = origKV })
	store := setupPendingMarkerTest(t)
	msg := &fakeMsg{subject: "$KV.v1-objects.salesforce-project__c." + hugeKeyPart, data: []byte(`{"sfid":"x"}`)}
	kvMessageHandler(msg)
	if msg.acked || msg.nacked || msg.termReason != "invalid_key" {
		t.Fatalf("acked=%v nacked=%v term=%q, want dead-letter + Term without ACK or NAK", msg.acked, msg.nacked, msg.termReason)
	}
	if recs := dlq.published(); len(recs) != 1 || recs[0].Subject != "dlq.v1_sync_helper.kv" {
		t.Fatalf("dead-letter records = %v, want one on dlq.v1_sync_helper.kv", recs)
	}
	if calls := store.getCalls + store.putCalls + store.createCalls + store.updateCalls + store.deleteCalls; calls != 0 {
		t.Fatalf("mapping store called %d times", calls)
	}
}

func TestInvalidV1ReferenceField(t *testing.T) {
	const sf = "a0a000000000001AAA"
	const uid = "123e4567-e89b-12d3-a456-426614174003"
	for _, tt := range []struct {
		prefix string
		field  string
	}{
		{"salesforce-project__c", "sfid"},
		{"salesforce-project__c", "parent_project__c"},
		{"salesforce-project__c", "parent_entity_relationship__c"},
		{"salesforce-project__c", "opportunity_owner__c"},
		{"platform-collaboration__c", "sfid"},
		{"platform-collaboration__c", "project_name__c"},
		{"platform-collaboration__c", "committee_id"},
		{"platform-community__c", "sfid"},
		{"platform-community__c", "project_name__c"},
		{"platform-community__c", "collaboration_name__c"},
		{"platform-community__c", "contact_name__c"},
	} {
		kinds := map[string]v1RefKind{}
		for _, f := range v1ReferenceFields[tt.prefix] {
			kinds[f.name] = f.kind
		}
		kind, ok := kinds[tt.field]
		if !ok {
			t.Fatalf("%s: %s is not a reference field", tt.prefix, tt.field)
		}
		valid := []string{sf}
		if kind == refRecordID {
			// Committee and member record ids are UUIDs in v1.
			valid = append(valid, uid, strings.ToUpper(uid))
		}
		for _, good := range valid {
			data := map[string]any{}
			for name := range kinds {
				data[name] = sf
			}
			data[tt.field] = good
			if got := invalidV1ReferenceField(tt.prefix, data); got != "" {
				t.Fatalf("%s %s=%q: well-formed record rejected on %q", tt.prefix, tt.field, good, got)
			}
		}
		data := map[string]any{}
		for name := range kinds {
			data[name] = sf
		}
		bad := []string{hugeKeyPart, "not an id"}
		if kind == refSFID {
			bad = append(bad, uid)
		}
		for _, b := range bad {
			data[tt.field] = b
			if got := invalidV1ReferenceField(tt.prefix, data); got != tt.field {
				t.Errorf("%s %s=%.40q: invalidV1ReferenceField = %q, want %q", tt.prefix, tt.field, b, got, tt.field)
			}
		}
		for _, blank := range []string{"", "  ", "\t"} {
			data[tt.field] = blank
			if got := invalidV1ReferenceField(tt.prefix, data); got != "" {
				t.Errorf("%s %s: blank value %q rejected", tt.prefix, tt.field, blank)
			}
		}
		for _, good := range valid {
			for _, padded := range []string{" " + good, good + " ", "\t" + good + "\n"} {
				data[tt.field] = padded
				if got := invalidV1ReferenceField(tt.prefix, data); got != tt.field {
					t.Errorf("%s %s: padded value %q: invalidV1ReferenceField = %q, want %q", tt.prefix, tt.field, padded, got, tt.field)
				}
			}
		}
	}
	// Unsynced record types are not shape-checked here (the key guard still
	// bounds them).
	if got := invalidV1ReferenceField("salesforce_b2b-Account", map[string]any{"sfid": hugeKeyPart}); got != "" {
		t.Fatalf("unsynced prefix rejected on %q", got)
	}
}

func TestInvalidV1RecordKeyID(t *testing.T) {
	const sf = "a0a000000000001AAA"
	const uid = "123e4567-e89b-12d3-a456-426614174003"
	for _, tt := range []struct {
		prefix, id string
		invalid    bool
	}{
		{"salesforce-project__c", sf, false},
		{"salesforce-project__c", uid, true},
		{"platform-collaboration__c", uid, false},
		{"platform-collaboration__c", sf, false},
		{"platform-collaboration__c", "not-an-id", true},
		{"platform-collaboration__c", hugeKeyPart, true},
		{"platform-community__c", uid, false},
		{"platform-community__c", sf, false},
		{"platform-community__c", " " + uid, true},
		{"salesforce_b2b-Account", "anything", false},
	} {
		if got := invalidV1RecordKeyID(tt.prefix, tt.id); got != tt.invalid {
			t.Errorf("invalidV1RecordKeyID(%q, %.40q) = %v, want %v", tt.prefix, tt.id, got, tt.invalid)
		}
	}
}

// keyRecordingStore records the keys passed to Get, to show that a handler
// was reached.
type keyRecordingStore struct {
	*fakeMappingStore
	mu   sync.Mutex
	gets []string
}

func (s *keyRecordingStore) Get(ctx context.Context, key string) (MappingEntry, error) {
	s.mu.Lock()
	s.gets = append(s.gets, key)
	s.mu.Unlock()
	return s.fakeMappingStore.Get(ctx, key)
}

func (s *keyRecordingStore) got(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Contains(s.gets, key)
}

func setupKeyRecordingStore(t *testing.T) *keyRecordingStore {
	t.Helper()
	fake := setupPendingMarkerTest(t)
	rec := &keyRecordingStore{fakeMappingStore: fake}
	mappingStore = rec
	origCfg := cfg
	cfg = &Config{}
	t.Cleanup(func() { cfg = origCfg })
	return rec
}

func TestHandleKVPutSkipsInvalidReferenceField(t *testing.T) {
	const project = "a0a000000000001AAA"
	store := setupKeyRecordingStore(t)
	value, err := json.Marshal(map[string]any{"sfid": project, "name": "P", "slug__c": "p", "parent_project__c": hugeKeyPart})
	if err != nil {
		t.Fatal(err)
	}
	if handleKVPut(t.Context(), &fakeKVEntry{key: "salesforce-project__c." + project, value: value}) {
		t.Fatal("handleKVPut asked for a retry, want permanent skip")
	}
	if calls := store.getCalls + store.putCalls + store.createCalls + store.updateCalls + store.deleteCalls; calls != 0 {
		t.Fatalf("mapping store called %d times", calls)
	}
}

// v1 committees and committee members store UUIDs in their "sfid" columns;
// their records must reach the handlers (lfx-self-serve-ops#1933 review).
func TestHandleKVPutAcceptsUUIDCommitteeAndMemberRecords(t *testing.T) {
	const (
		project   = "a0a000000000001AAA"
		contact   = "0030000000000AAAAA"
		committee = "123e4567-e89b-12d3-a456-426614174003"
		parent    = "123e4567-e89b-12d3-a456-426614174004"
		member    = "123e4567-e89b-12d3-a456-426614174005"
	)
	for _, tt := range []struct {
		key     string
		data    map[string]any
		wantGet string
	}{
		{
			key:     "platform-collaboration__c." + committee,
			data:    map[string]any{"sfid": committee, "project_name__c": project, "committee_id": parent, "mailing_list__c": "Committee"},
			wantGet: "committee.sfid." + committee,
		},
		{
			key: "platform-community__c." + member,
			data: map[string]any{"sfid": member, "project_name__c": project, "collaboration_name__c": committee,
				"contact_name__c": contact, "contactemail__c": "member@example.org"},
			wantGet: "committee.sfid." + committee,
		},
	} {
		store := setupKeyRecordingStore(t)
		value, err := json.Marshal(tt.data)
		if err != nil {
			t.Fatal(err)
		}
		handleKVPut(t.Context(), &fakeKVEntry{key: tt.key, value: value})
		if !store.got(tt.wantGet) {
			t.Errorf("%s: handler not reached, mapping gets = %v", tt.key, store.gets)
		}
	}
}

// memberOrgIDFormats are the organization id formats a committee member
// carries in v1 (project-service OrganizationID / account__c) and v2:
//   - Salesforce account ids ("001..."), 18 chars, or 15 chars (committee
//     service normalizes a 15-char id to 18, so v1 and v2 can differ);
//   - organization-service ids, minted since 2023-04 by lfx-kit GenerateID as
//     "lf" + 16 random alphanumerics, with no Salesforce checksum suffix.
//
// account__c never becomes a KV key, so even a value that is not an account
// id must not drop the member.
var memberOrgIDFormats = []struct{ name, id string }{
	{"18-char account id", "0014100001NrJWnAAN"},
	{"15-char account id", "0014100001NrJWn"},
	{"organization-service lf id", "lfAbCdEfGhIjKlMnOp"},
	{"not an account id", "Example Org, Inc."},
}

// A member's organization id never becomes a KV key, so no format of it may
// make the key guard drop the member.
func TestHandleKVPutAcceptsAnyMemberOrgIDFormat(t *testing.T) {
	const (
		project   = "a0a000000000001AAA"
		contact   = "0030000000000AAAAA"
		committee = "123e4567-e89b-12d3-a456-426614174003"
		member    = "123e4567-e89b-12d3-a456-426614174005"
	)
	for _, tt := range memberOrgIDFormats {
		t.Run(tt.name, func(t *testing.T) {
			data := map[string]any{"sfid": member, "project_name__c": project, "collaboration_name__c": committee,
				"contact_name__c": contact, "account__c": tt.id, "contactemail__c": "member@example.org"}
			if got := invalidV1ReferenceField("platform-community__c", data); got != "" {
				t.Fatalf("account__c=%q: record rejected on %q", tt.id, got)
			}
			store := setupKeyRecordingStore(t)
			value, err := json.Marshal(data)
			if err != nil {
				t.Fatal(err)
			}
			handleKVPut(t.Context(), &fakeKVEntry{key: "platform-community__c." + member, value: value})
			if !store.got("committee.sfid." + committee) {
				t.Errorf("handler not reached, mapping gets = %v", store.gets)
			}
		})
	}
}

// The v2 -> v1 member event check covers only the uids that become keys; an
// organization id in any format, differing from v1's, must not skip it.
func TestRejectIndexingEventIDsIgnoresMemberOrgID(t *testing.T) {
	event := indexingEvent{ObjectID: "123e4567-e89b-12d3-a456-426614174005"}
	for _, tt := range memberOrgIDFormats {
		data := map[string]any{
			"committee_uid": "123e4567-e89b-12d3-a456-426614174003",
			"organization":  map[string]any{"id": tt.id, "name": "Example Org"},
		}
		if rejectIndexingEventIDs(t.Context(), "lfx.committee_member.updated", event, data, "committee_uid") {
			t.Errorf("%s: member event with organization.id %q rejected", tt.name, tt.id)
		}
	}
}

func TestHandleResourceDeleteAcceptsUUIDCommitteeAndMemberKeys(t *testing.T) {
	const id = "123e4567-e89b-12d3-a456-426614174003"
	for _, tt := range []struct{ key, wantGet string }{
		{"platform-collaboration__c." + id, "committee.sfid." + id},
		{"platform-community__c." + id, "committee_member.sfid." + id},
	} {
		store := setupKeyRecordingStore(t)
		if handleResourceDelete(t.Context(), tt.key, nil) {
			t.Errorf("%s: unexpected retry with no mapping", tt.key)
		}
		if !store.got(tt.wantGet) {
			t.Errorf("%s: delete handler not reached, mapping gets = %v", tt.key, store.gets)
		}
	}
}

func TestHandleResourceDeleteSkipsInvalidSFID(t *testing.T) {
	for _, key := range []string{
		"platform-collaboration__c.not-an-sfid",
		"salesforce-project__c.123e4567-e89b-12d3-a456-426614174003",
	} {
		store := setupPendingMarkerTest(t)
		if handleResourceDelete(t.Context(), key, nil) {
			t.Fatalf("%s: handleResourceDelete asked for a retry, want permanent skip", key)
		}
		if calls := store.getCalls + store.putCalls + store.createCalls + store.updateCalls + store.deleteCalls; calls != 0 {
			t.Fatalf("%s: mapping store called %d times", key, calls)
		}
	}
}

func TestWALAndDynamoDBSkipInvalidKeys(t *testing.T) {
	origKV, origCfg := v1KV, cfg
	v1KV = &panicKV{t: t}
	cfg = &Config{}
	t.Cleanup(func() { v1KV, cfg = origKV, origCfg })

	wal := &WALEvent{Schema: "platform", Table: "collaboration__c", Action: "UPDATE", Data: map[string]interface{}{"sfid": hugeKeyPart}}
	if handleWALUpsert(t.Context(), wal) {
		t.Fatal("WAL upsert asked for a retry")
	}
	walDelete := &WALEvent{Schema: "platform", Table: "collaboration__c", Action: "DELETE", DataOld: map[string]interface{}{"sfid": hugeKeyPart}}
	if handleWALDelete(t.Context(), walDelete) {
		t.Fatal("WAL delete asked for a retry")
	}
	walTable := &WALEvent{Schema: "platform", Table: hugeKeyPart, Action: "UPDATE", Data: map[string]interface{}{"sfid": "a0a000000000002AAA"}}
	if handleWALUpsert(t.Context(), walTable) {
		t.Fatal("WAL upsert with a huge table asked for a retry")
	}

	ddb := &DynamoDBStreamEvent{EventName: "MODIFY", TableName: "itx-zoom-meetings-v2", Keys: map[string]interface{}{"id": hugeKeyPart}, NewImage: map[string]interface{}{"id": "x"}}
	if handleDynamoDBUpsert(t.Context(), ddb) {
		t.Fatal("DynamoDB upsert asked for a retry")
	}
	ddbRemove := &DynamoDBStreamEvent{EventName: "REMOVE", TableName: hugeKeyPart, Keys: map[string]interface{}{"id": "1"}, OldImage: map[string]interface{}{"id": "1"}}
	if handleDynamoDBRemove(t.Context(), ddbRemove) {
		t.Fatal("DynamoDB remove asked for a retry")
	}
}

func TestDualMappingStoreFailsOnInvalidKVKey(t *testing.T) {
	// The KV side is the real adapter over the bounded wrapper; panicKV fails
	// the test if a call reaches the bucket.
	pg := newFakeMappingStore()
	kv := newKVMappingStore(newBoundedKV(&panicKV{t: t}))
	dual := newDualMappingStore(pg, kv, discardLogger())
	defer func() { _ = dual.Close() }()
	ctx := t.Context()
	key := "committee.uid." + hugeKeyPart
	checks := map[string]error{}
	_, checks["Get"] = dual.Get(ctx, key)
	_, checks["Put"] = dual.Put(ctx, key, []byte("v"))
	_, checks["Update"] = dual.Update(ctx, key, []byte("v"), 1)
	_, checks["Create"] = dual.Create(ctx, key, []byte("v"))
	checks["Delete"] = dual.Delete(ctx, key)
	for method, err := range checks {
		if !errors.Is(err, ErrInvalidKey) {
			t.Errorf("%s = %v, want ErrInvalidKey", method, err)
		}
	}
	// Anything enqueued would reach the Postgres fake once the worker drains.
	dual.flushMirror()
	if depth, dropped := dual.queueDepth.load(), dual.droppedEnqueues.load(); depth != 0 || dropped != 0 {
		t.Fatalf("mirror queue depth=%d dropped=%d, want nothing enqueued", depth, dropped)
	}
	if calls := pg.getCalls + pg.putCalls + pg.createCalls + pg.updateCalls + pg.deleteCalls; calls != 0 {
		t.Fatalf("Postgres store called %d times, want 0", calls)
	}
}

func TestGetMappingEntryWithRetryDoesNotRetryInvalidKey(t *testing.T) {
	store := setupPendingMarkerTest(t)
	origBackoff := mappingGetInitialBackoff
	// A long backoff makes any retry visible as a slow test.
	mappingGetInitialBackoff = time.Hour
	t.Cleanup(func() { mappingGetInitialBackoff = origBackoff })
	store.nextGetErr = fmt.Errorf("kv: %w", ErrInvalidKey)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	start := time.Now()
	if _, err := getMappingEntryWithRetry(ctx, "project.sfid.a0a000000000001AAA"); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("getMappingEntryWithRetry = %v, want ErrInvalidKey", err)
	}
	if store.getCalls != 1 {
		t.Fatalf("store Get calls = %d, want 1", store.getCalls)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("getMappingEntryWithRetry took %v, want no backoff", elapsed)
	}
}

func TestWrapTransientStoreErrSkipsInvalidKey(t *testing.T) {
	for name, err := range map[string]error{
		"bare":    ErrInvalidKey,
		"wrapped": fmt.Errorf("lookup committee.uid: %w", fmt.Errorf("%w: length 9000 exceeds 206", ErrInvalidKey)),
	} {
		wrapped := wrapTransientStoreErr(err)
		if isTransientStoreErr(wrapped) {
			t.Errorf("%s: ErrInvalidKey classified transient", name)
		}
		if !errors.Is(wrapped, ErrInvalidKey) {
			t.Errorf("%s: wrapTransientStoreErr lost ErrInvalidKey: %v", name, wrapped)
		}
	}
	if !isTransientStoreErr(wrapTransientStoreErr(errors.New("nats: timeout"))) {
		t.Fatal("generic store error not classified transient")
	}
}
