// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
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
	for method, err := range checks {
		if !errors.Is(err, ErrInvalidKey) {
			t.Errorf("%s = %v, want ErrInvalidKey", method, err)
		}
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

func TestIndexingEventsWithInvalidIDsAreSkippedBeforeStore(t *testing.T) {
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
			if err := tt.proc(t.Context(), tt.subject, indexingEventJSON(t, tt.id, tt.data)); err != nil {
				t.Fatalf("processor = %v, want nil (permanent skip)", err)
			}
			if calls := store.getCalls + store.putCalls + store.createCalls + store.updateCalls + store.deleteCalls; calls != 0 {
				t.Fatalf("mapping store called %d times", calls)
			}
		})
	}
}

func TestBlankParentUIDIsNotRejected(t *testing.T) {
	data := map[string]any{"parent_uid": "  ", "project_uid": "00000000-0000-4000-8000-0000000000a1"}
	if field := invalidUIDField(data, "project_uid", "parent_uid"); field != "" {
		t.Fatalf("invalidUIDField = %q, want none: a blank parent means no parent", field)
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

func TestCommitteeEventsHandlerAcksInvalidKey(t *testing.T) {
	invalid := func(context.Context, string, []byte) error {
		return errors.Join(errors.New("lookup"), ErrInvalidKey)
	}
	handler := newCommitteeEventsIngestHandler(invalid, invalid, invalid)
	for _, subject := range []string{"lfx.committee.created", "lfx.committee_member.created", "lfx.committee_settings.updated"} {
		msg := &fakeMsg{subject: subject, data: []byte(`{}`)}
		handler(msg)
		if !msg.acked || msg.nacked {
			t.Fatalf("%s: acked=%v nacked=%v, want ACK without NAK", subject, msg.acked, msg.nacked)
		}
	}
}

func TestKVMessageHandlerAcksInvalidSubjectKey(t *testing.T) {
	origKV := v1KV
	v1KV = &panicKV{t: t}
	t.Cleanup(func() { v1KV = origKV })
	setupPendingMarkerTest(t)
	msg := &fakeMsg{subject: "$KV.v1-objects.salesforce-project__c." + hugeKeyPart, data: []byte(`{"sfid":"x"}`)}
	kvMessageHandler(msg)
	if !msg.acked || msg.nacked {
		t.Fatalf("acked=%v nacked=%v, want ACK without NAK", msg.acked, msg.nacked)
	}
}

func TestInvalidV1ReferenceField(t *testing.T) {
	const sf = "a0a000000000001AAA"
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
		{"platform-community__c", "account__c"},
	} {
		data := map[string]any{}
		for _, f := range v1ReferenceFields[tt.prefix] {
			data[f] = sf
		}
		if got := invalidV1ReferenceField(tt.prefix, data); got != "" {
			t.Fatalf("%s: well-formed record rejected on %q", tt.prefix, got)
		}
		data[tt.field] = hugeKeyPart
		if got := invalidV1ReferenceField(tt.prefix, data); got != tt.field {
			t.Errorf("%s %s: invalidV1ReferenceField = %q, want %q", tt.prefix, tt.field, got, tt.field)
		}
		data[tt.field] = "  "
		if got := invalidV1ReferenceField(tt.prefix, data); got != "" {
			t.Errorf("%s %s: blank value rejected", tt.prefix, tt.field)
		}
	}
	// Unsynced record types are not shape-checked here (the key guard still
	// bounds them).
	if got := invalidV1ReferenceField("salesforce_b2b-Account", map[string]any{"sfid": hugeKeyPart}); got != "" {
		t.Fatalf("unsynced prefix rejected on %q", got)
	}
}

func TestHandleKVPutSkipsInvalidReferenceField(t *testing.T) {
	const project = "a0a000000000001AAA"
	origCfg := cfg
	cfg = &Config{}
	t.Cleanup(func() { cfg = origCfg })
	store := setupPendingMarkerTest(t)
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

func TestHandleResourceDeleteSkipsInvalidSFID(t *testing.T) {
	store := setupPendingMarkerTest(t)
	if handleResourceDelete(t.Context(), "platform-collaboration__c.not-an-sfid", nil) {
		t.Fatal("handleResourceDelete asked for a retry, want permanent skip")
	}
	if calls := store.getCalls + store.putCalls + store.createCalls + store.updateCalls + store.deleteCalls; calls != 0 {
		t.Fatalf("mapping store called %d times", calls)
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
