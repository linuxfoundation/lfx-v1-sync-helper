// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/vmihailenco/msgpack/v5"
)

// tombKV is an in-memory v1-objects bucket that records every write call, so
// tests can assert the tool only ever uses a revision-checked Update.
type tombKV struct {
	jetstream.KeyValue
	data                               map[string][]byte
	rev                                map[string]uint64
	getErr                             map[string]error
	beforeUpdate                       func(key string)
	updateCalls, createCalls, putCalls int
	updateRevisions                    []uint64
}

func newTombKV() *tombKV {
	return &tombKV{data: map[string][]byte{}, rev: map[string]uint64{}, getErr: map[string]error{}}
}

func (f *tombKV) set(key string, value []byte) {
	f.data[key] = value
	f.rev[key] += 7 // distinct, non-sequential revisions
}

func (f *tombKV) Get(_ context.Context, key string) (jetstream.KeyValueEntry, error) {
	if err := f.getErr[key]; err != nil {
		return nil, err
	}
	v, ok := f.data[key]
	if !ok {
		return nil, jetstream.ErrKeyNotFound
	}
	return &fakeKVEntry{key: key, value: v, revision: f.rev[key]}, nil
}

func (f *tombKV) Update(_ context.Context, key string, value []byte, revision uint64) (uint64, error) {
	f.updateCalls++
	f.updateRevisions = append(f.updateRevisions, revision)
	if f.beforeUpdate != nil {
		f.beforeUpdate(key)
	}
	if f.rev[key] != revision {
		return 0, errors.New("nats: API error: code=400 err_code=10071 description=wrong last sequence")
	}
	f.data[key] = value
	f.rev[key]++
	return f.rev[key], nil
}

func (f *tombKV) Create(context.Context, string, []byte, ...jetstream.KVCreateOpt) (uint64, error) {
	f.createCalls++
	return 0, errors.New("Create must never be called")
}

func (f *tombKV) Put(context.Context, string, []byte) (uint64, error) {
	f.putCalls++
	return 0, errors.New("Put must never be called")
}

const (
	tombSFID1 = "11111111-1111-4111-8111-111111111111"
	tombSFID2 = "22222222-2222-4222-8222-222222222222"
	tombSFID3 = "33333333-3333-4333-8333-333333333333"
	tombDelAt = "2026-01-09T18:08:49.367719+00:00"
	tombDelZ  = "2026-01-09T18:08:49.367719Z"
)

var tombFixedNow = time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)

type tombHarness struct {
	t        *testing.T
	kv       *tombKV
	store    *fakeMappingStore
	v1       map[string]tombstoneV1State
	v1Err    map[string]error
	logs     *bytes.Buffer
	dir      string
	snapshot int
	// reader, when set, replaces store as the mapping reader.
	reader mappingReader
}

func (h *tombHarness) mappings() mappingReader {
	if h.reader != nil {
		return h.reader
	}
	return h.store
}

// keyErrReader fails Get for one key.
type keyErrReader struct {
	mappingReader
	key string
	err error
}

func (r keyErrReader) Get(ctx context.Context, key string) (MappingEntry, error) {
	if key == r.key {
		return MappingEntry{}, r.err
	}
	return r.mappingReader.Get(ctx, key)
}

func newTombHarness(t *testing.T) *tombHarness {
	t.Helper()
	h := &tombHarness{
		t:     t,
		kv:    newTombKV(),
		store: newFakeMappingStore(),
		v1:    map[string]tombstoneV1State{},
		v1Err: map[string]error{},
		logs:  &bytes.Buffer{},
		dir:   t.TempDir(),
	}
	origKV, origLogger, origSnap, origNow := v1KV, logger, tombstoneV1SnapshotFn, tombstoneNow
	t.Cleanup(func() { v1KV, logger, tombstoneV1SnapshotFn, tombstoneNow = origKV, origLogger, origSnap, origNow })
	v1KV = h.kv
	logger = slog.New(slog.NewJSONHandler(h.logs, nil))
	tombstoneNow = func() time.Time { return tombFixedNow }
	tombstoneV1SnapshotFn = func(_ context.Context, id string) (tombstoneV1State, error) {
		h.snapshot++
		if err := h.v1Err[id]; err != nil {
			return tombstoneV1State{}, err
		}
		if s, ok := h.v1[id]; ok {
			return s, nil
		}
		return tombstoneV1State{Primary: true}, nil
	}
	return h
}

// deletedInV1 records an absent row with a matching audit DELETE.
func (h *tombHarness) deletedInV1(id string) {
	at, _ := time.Parse(time.RFC3339Nano, tombDelZ)
	h.v1[id] = tombstoneV1State{Primary: true, AuditDeletes: []time.Time{at.Add(300 * time.Millisecond)}}
}

func tombValue(id string, extra map[string]any) map[string]any {
	v := map[string]any{
		"sfid":                  id,
		"collaboration_name__c": "c0000000-0000-4000-8000-000000000000",
		"contact_name__c":       "0034100000AbCdEAAZ",
		"contactemail__c":       "placeholder@example.invalid",
		"lastmodifieddate":      "2024-03-01T00:00:00Z",
		"_sdc_extracted_at":     "2025-11-01T00:00:00Z",
		"_sdc_received_at":      "2025-11-01T00:00:01Z",
		"isdeleted":             false,
	}
	for k, x := range extra {
		v[k] = x
	}
	return v
}

func (h *tombHarness) seedJSON(id string, extra map[string]any) {
	b, err := json.Marshal(tombValue(id, extra))
	if err != nil {
		h.t.Fatal(err)
	}
	h.kv.set(tombstonePrefix+"."+id, b)
}

func (h *tombHarness) seedRaw(id string, raw []byte) {
	h.kv.set(tombstonePrefix+"."+id, raw)
}

func (h *tombHarness) writeFile(name, content string) string {
	p := filepath.Join(h.dir, name)
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		h.t.Fatal(err)
	}
	return p
}

func tombInputLines(ids ...string) string {
	var sb strings.Builder
	for _, id := range ids {
		fmt.Fprintf(&sb, `{"sfid":%q,"deleted_at":%q}`+"\n", id, tombDelAt)
	}
	return sb.String()
}

// dryRun runs a dry run over input and returns the saved log as a plan file
// path, plus the result.
func (h *tombHarness) dryRun(input string, requireAudit bool) (string, string, *tombstoneV1ObjectsResult) {
	return h.dryRunMsgpack(input, requireAudit, false)
}

func (h *tombHarness) dryRunMsgpack(input string, requireAudit, useMsgpack bool) (string, string, *tombstoneV1ObjectsResult) {
	h.t.Helper()
	inputPath := h.writeFile("input.jsonl", input)
	run, err := prepareTombstoneV1Objects(tombstoneOptions{inputPath: inputPath, prefix: tombstonePrefix, dryRun: true, requireAuditDelete: requireAudit, emitRate: 1000, useMsgpack: useMsgpack})
	if err != nil {
		h.t.Fatalf("prepare dry run: %v", err)
	}
	h.logs.Reset()
	res, err := runTombstoneV1Objects(context.Background(), run, h.mappings())
	if err != nil {
		h.t.Fatalf("dry run: %v", err)
	}
	planPath := h.writeFile("plan.jsonl", h.logs.String())
	return inputPath, planPath, res
}

func (h *tombHarness) liveRun(inputPath, planPath string, requireAudit bool, mutate func(*tombstoneOptions)) (*tombstoneV1ObjectsResult, error) {
	h.t.Helper()
	opts := tombstoneOptions{inputPath: inputPath, planPath: planPath, prefix: tombstonePrefix, requireAuditDelete: requireAudit, emitRate: 1000}
	if mutate != nil {
		mutate(&opts)
	}
	run, err := prepareTombstoneV1Objects(opts)
	if err != nil {
		return nil, err
	}
	h.logs.Reset()
	return runTombstoneV1Objects(context.Background(), run, h.mappings())
}

// entryActions maps sfid to the action logged in a dry-run entry line.
func (h *tombHarness) planEntries() map[string]map[string]any {
	out := map[string]map[string]any{}
	for _, line := range strings.Split(h.logs.String(), "\n") {
		if line == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			h.t.Fatalf("log line is not JSON: %q", line)
		}
		if m["msg"] == tombstonePlanEntryMsg {
			out[m["sfid"].(string)] = m
		}
	}
	return out
}

func (h *tombHarness) decoded(id string) map[string]any {
	h.t.Helper()
	data, _, err := decodeTombstoneValue(h.kv.data[tombstonePrefix+"."+id])
	if err != nil {
		h.t.Fatal(err)
	}
	return data
}

func assertNoWrites(t *testing.T, kv *tombKV, store *fakeMappingStore) {
	t.Helper()
	if kv.updateCalls+kv.createCalls+kv.putCalls != 0 {
		t.Fatalf("KV writes: update=%d create=%d put=%d, want none", kv.updateCalls, kv.createCalls, kv.putCalls)
	}
	if store.putCalls+store.updateCalls+store.createCalls+store.deleteCalls != 0 {
		t.Fatal("mapping store was written")
	}
}

func TestTombstoneDryRunSkipReasons(t *testing.T) {
	h := newTombHarness(t)
	ids := map[string]string{
		"would_write":          "a0000000-0000-4000-8000-000000000001",
		"missing":              "a0000000-0000-4000-8000-000000000002",
		"empty_value":          "a0000000-0000-4000-8000-000000000003",
		"undecodable":          "a0000000-0000-4000-8000-000000000004",
		"sfid_mismatch":        "a0000000-0000-4000-8000-000000000005",
		"already_deleted":      "a0000000-0000-4000-8000-000000000006",
		"already_soft_deleted": "a0000000-0000-4000-8000-000000000007",
		"has_mapping_live":     "a0000000-0000-4000-8000-000000000008",
		"has_mapping_tomb":     "a0000000-0000-4000-8000-000000000009",
		"v1_row_exists":        "a0000000-0000-4000-8000-00000000000a",
		"v1_check_error":       "a0000000-0000-4000-8000-00000000000b",
		"v1_not_primary":       "a0000000-0000-4000-8000-00000000000c",
		"audit_missing":        "a0000000-0000-4000-8000-00000000000d",
		"audit_mismatch":       "a0000000-0000-4000-8000-00000000000e",
		"get_error":            "a0000000-0000-4000-8000-00000000000f",
		"mapping_check_error":  "a0000000-0000-4000-8000-000000000010",
		"sdc_key_null":         "a0000000-0000-4000-8000-000000000011",
	}
	for name, id := range ids {
		switch name {
		case "missing":
		case "empty_value":
			h.seedRaw(id, []byte{})
		case "undecodable":
			h.seedRaw(id, []byte("not json {"))
		case "sfid_mismatch":
			h.seedJSON(id, map[string]any{"sfid": tombSFID1})
		case "already_deleted":
			h.seedJSON(id, map[string]any{"_sdc_deleted_at": "2026-01-20T21:10:55Z"})
		case "already_soft_deleted":
			h.seedJSON(id, map[string]any{"isdeleted": true})
		case "sdc_key_null":
			h.seedJSON(id, map[string]any{"_sdc_deleted_at": nil})
			h.deletedInV1(id)
		default:
			h.seedJSON(id, nil)
			h.deletedInV1(id)
		}
	}
	h.store.data[tombstoneMemberForwardPrefix+ids["has_mapping_live"]] = MappingEntry{Value: []byte("c:m"), Revision: 1}
	h.store.data[tombstoneMemberForwardPrefix+ids["has_mapping_tomb"]] = MappingEntry{Value: []byte(tombstoneMarker), Revision: 2}
	h.v1[ids["v1_row_exists"]] = tombstoneV1State{Primary: true, RowExists: true}
	h.v1Err[ids["v1_check_error"]] = errors.New("db down")
	h.v1[ids["v1_not_primary"]] = tombstoneV1State{Primary: false}
	h.v1[ids["audit_missing"]] = tombstoneV1State{Primary: true}
	h.v1[ids["audit_mismatch"]] = tombstoneV1State{Primary: true, AuditDeletes: []time.Time{time.Date(2026, 1, 9, 18, 8, 51, 0, time.UTC)}}
	h.kv.getErr[tombstonePrefix+"."+ids["get_error"]] = errors.New("nats timeout")
	// mapping_check_error: the store fails on the first Get for this key.
	mapErrID := ids["mapping_check_error"]
	h.seedJSON(mapErrID, nil)
	h.deletedInV1(mapErrID)

	var all []string
	for _, id := range ids {
		all = append(all, id)
	}
	// Run without mapping_check_error first, then that one alone.
	var main []string
	for _, id := range all {
		if id != mapErrID {
			main = append(main, id)
		}
	}
	_, _, res := h.dryRun(tombInputLines(main...)+`{"sfid":"b0000000-0000-4000-8000-000000000001","deleted_at":"`+tombDelAt+`","key":"platform-collaboration__c.b0000000-0000-4000-8000-000000000001"}`+"\n", true)
	entries := h.planEntries()
	want := map[string]string{
		"would_write": tombActionWouldWrite, "missing": tombActionMissing, "empty_value": tombActionEmptyValue,
		"undecodable": tombActionUndecodable, "sfid_mismatch": tombActionSFIDMismatch,
		"already_deleted": tombActionAlreadyDeleted, "already_soft_deleted": tombActionAlreadySoftDeleted,
		"has_mapping_live": tombActionHasMapping, "has_mapping_tomb": tombActionHasMapping,
		"v1_row_exists": tombActionV1RowExists, "v1_check_error": tombActionV1CheckError,
		"v1_not_primary": tombActionV1CheckError, "audit_missing": tombActionAuditMissing,
		"audit_mismatch": tombActionAuditMismatch, "get_error": tombActionGetError, "sdc_key_null": tombActionWouldWrite,
	}
	for name, action := range want {
		e := entries[ids[name]]
		if e == nil {
			t.Fatalf("%s: no plan entry", name)
		}
		if e["action"] != action {
			t.Errorf("%s: action = %v, want %s", name, e["action"], action)
		}
		if e["require_audit_delete"] != true {
			t.Errorf("%s: require_audit_delete not recorded", name)
		}
	}
	if e := entries["b0000000-0000-4000-8000-000000000001"]; e == nil || e["action"] != tombActionWrongPrefix {
		t.Errorf("wrong prefix entry = %v", e)
	}
	if entries[ids["has_mapping_live"]]["mapping"] != "live" || entries[ids["has_mapping_tomb"]]["mapping"] != "tombstoned" {
		t.Error("mapping status not logged")
	}
	if entries[ids["sdc_key_null"]]["sdc_key_null"] != true || res.sdcKeyNull != 1 {
		t.Error("sdc_key_null not counted")
	}
	if got := entries[ids["would_write"]]; got["encoding"] != "json" || got["raw_sha256"] == "" || got["canonical_sha256"] == "" ||
		got["_sdc_extracted_at_before"] != "2025-11-01T00:00:00Z" || got["_sdc_received_at_before"] != "2025-11-01T00:00:01Z" ||
		got["audit_delete_at"] != "2026-01-09T18:08:49.667719Z" || got["v1_row"] != "absent" {
		t.Errorf("would_write entry fields = %v", got)
	}
	if res.errors != 3 { // v1_check_error x2, get_error
		t.Errorf("errors = %d, want 3", res.errors)
	}
	if !res.failed() {
		t.Error("dry run with errors must fail")
	}
	if strings.Contains(h.logs.String(), "placeholder@example.invalid") || strings.Contains(h.logs.String(), "0034100000AbCdEAAZ") {
		t.Error("log carries the value or email")
	}
	assertNoWrites(t, h.kv, h.store)

	h.reader = keyErrReader{mappingReader: h.store, key: tombstoneMemberForwardPrefix + mapErrID, err: errors.New("pg down")}
	_, _, res = h.dryRun(tombInputLines(mapErrID), true)
	if a := h.planEntries()[mapErrID]["action"]; a != tombActionMappingCheckError || res.errors != 1 {
		t.Errorf("mapping check error: action %v errors %d", a, res.errors)
	}
}

func TestTombstoneLiveWritesMarkerJSON(t *testing.T) {
	h := newTombHarness(t)
	// A large integer must survive the JSON round trip (UseNumber).
	h.seedJSON(tombSFID1, map[string]any{"big": json.Number("9007199254740993"), "nested": map[string]any{"n": 1.5}})
	h.deletedInV1(tombSFID1)
	before := h.decoded(tombSFID1)
	key := tombstonePrefix + "." + tombSFID1
	revBefore := h.kv.rev[key]

	in, plan, _ := h.dryRun(tombInputLines(tombSFID1), true)
	assertNoWrites(t, h.kv, h.store)
	res, err := h.liveRun(in, plan, true, nil)
	if err != nil {
		t.Fatal(err)
	}
	if res.counts[tombActionWritten] != 1 || res.failed() {
		t.Fatalf("result = %v", res.logFields())
	}
	if h.kv.createCalls != 0 || h.kv.putCalls != 0 || h.kv.updateCalls != 1 || h.kv.updateRevisions[0] != revBefore {
		t.Fatalf("writes: create=%d put=%d update=%d revs=%v", h.kv.createCalls, h.kv.putCalls, h.kv.updateCalls, h.kv.updateRevisions)
	}
	if !json.Valid(h.kv.data[key]) {
		t.Fatal("value is not JSON")
	}
	if !strings.Contains(string(h.kv.data[key]), `"big":9007199254740993`) {
		t.Errorf("large integer rewritten: %s", h.kv.data[key])
	}
	after := h.decoded(tombSFID1)
	if after["_sdc_deleted_at"] != tombDelZ || after["_sdc_extracted_at"] != tombDelZ {
		t.Errorf("deleted/extracted = %v/%v, want %s", after["_sdc_deleted_at"], after["_sdc_extracted_at"], tombDelZ)
	}
	if after["_sdc_received_at"] != tombFixedNow.Format(time.RFC3339) {
		t.Errorf("received = %v", after["_sdc_received_at"])
	}
	for k := range after {
		if strings.HasPrefix(k, "_sdc_") {
			continue
		}
		a, _ := json.Marshal(after[k])
		b, _ := json.Marshal(before[k])
		if string(a) != string(b) {
			t.Errorf("field %s changed: %s -> %s", k, b, a)
		}
	}
	if len(after) != len(before)+1 {
		t.Errorf("field count %d, want %d", len(after), len(before)+1)
	}
	if !v1RowIsSoftDeleted(after) {
		t.Error("backfill would not treat the key as soft-deleted")
	}
	// Idempotent: a second plan + run sees already_deleted, writes nothing.
	in, plan, _ = h.dryRun(tombInputLines(tombSFID1), true)
	if a := h.planEntries()[tombSFID1]["action"]; a != tombActionAlreadyDeleted {
		t.Fatalf("rerun action = %v", a)
	}
	res, err = h.liveRun(in, plan, true, nil)
	if err != nil || res.counts[tombActionAlreadyDeleted] != 1 || res.failed() || h.kv.updateCalls != 1 {
		t.Fatalf("rerun: err=%v %v", err, res.logFields())
	}
}

func TestTombstoneEncodingFollowsUseMsgpack(t *testing.T) {
	for _, tc := range []struct {
		name       string
		msgpackIn  bool
		useMsgpack bool
		want       string
	}{
		{"json to json", false, false, "json"},
		{"msgpack to json", true, false, "json"},
		{"json to msgpack", false, true, "msgpack"},
		{"msgpack to msgpack", true, true, "msgpack"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newTombHarness(t)
			v := tombValue(tombSFID1, map[string]any{"count": int64(42)})
			var raw []byte
			var err error
			if tc.msgpackIn {
				raw, err = msgpack.Marshal(v)
			} else {
				raw, err = json.Marshal(v)
			}
			if err != nil {
				t.Fatal(err)
			}
			h.seedRaw(tombSFID1, raw)
			h.deletedInV1(tombSFID1)
			in, plan, _ := h.dryRunMsgpack(tombInputLines(tombSFID1), true, tc.useMsgpack)
			wantIn := "json"
			if tc.msgpackIn {
				wantIn = "msgpack"
			}
			if e := h.planEntries()[tombSFID1]["encoding"]; e != wantIn {
				t.Fatalf("encoding = %v, want %s", e, wantIn)
			}
			res, err := h.liveRun(in, plan, true, func(o *tombstoneOptions) { o.useMsgpack = tc.useMsgpack })
			if err != nil || res.counts[tombActionWritten] != 1 {
				t.Fatalf("err=%v %v", err, res.logFields())
			}
			out := h.kv.data[tombstonePrefix+"."+tombSFID1]
			_, enc, err := decodeTombstoneValue(out)
			if err != nil || enc != tc.want {
				t.Fatalf("written encoding = %s (%v), want %s", enc, err, tc.want)
			}
			after := h.decoded(tombSFID1)
			if fmt.Sprint(after["count"]) != "42" || after["contact_name__c"] != "0034100000AbCdEAAZ" || after["_sdc_deleted_at"] != tombDelZ {
				t.Errorf("after = %v", after)
			}
			if !strings.Contains(h.logs.String(), `"encoding_after":"`+tc.want+`"`) {
				t.Error("encoding_after not logged")
			}
		})
	}
}

func TestTombstoneCanonicalHashIndependentOfEncoding(t *testing.T) {
	v := tombValue(tombSFID1, map[string]any{"count": int64(42), "ratio": 0.5})
	j, _ := json.Marshal(v)
	m, _ := msgpack.Marshal(v)
	dj, _, err := decodeTombstoneValue(j)
	if err != nil {
		t.Fatal(err)
	}
	dm, enc, err := decodeTombstoneValue(m)
	if err != nil || enc != "msgpack" {
		t.Fatalf("msgpack decode: %v %s", err, enc)
	}
	hj, _ := canonicalTombstoneHash(dj)
	hm, _ := canonicalTombstoneHash(dm)
	if hj != hm {
		t.Errorf("canonical hash differs across encodings: %s vs %s", hj, hm)
	}
}

func TestTombstonePlanChanged(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(h *tombHarness)
	}{
		{"revision", func(h *tombHarness) {
			key := tombstonePrefix + "." + tombSFID1
			h.kv.rev[key]++ // same value, new revision
		}},
		{"value", func(h *tombHarness) {
			// Same revision, different content (hash check).
			key := tombstonePrefix + "." + tombSFID1
			rev := h.kv.rev[key]
			b, _ := json.Marshal(tombValue(tombSFID1, map[string]any{"title": "changed"}))
			h.kv.data[key] = b
			h.kv.rev[key] = rev
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newTombHarness(t)
			h.seedJSON(tombSFID1, nil)
			h.deletedInV1(tombSFID1)
			in, plan, _ := h.dryRun(tombInputLines(tombSFID1), true)
			tc.mutate(h)
			res, err := h.liveRun(in, plan, true, nil)
			if err != nil {
				t.Fatal(err)
			}
			if res.counts[tombActionPlanChanged] != 1 || res.unexpectedSkips != 1 || !res.failed() {
				t.Fatalf("result = %v", res.logFields())
			}
			if h.kv.updateCalls != 0 {
				t.Fatal("written despite plan change")
			}
		})
	}
}

func TestTombstoneRevisionRace(t *testing.T) {
	h := newTombHarness(t)
	h.seedJSON(tombSFID1, nil)
	h.deletedInV1(tombSFID1)
	in, plan, _ := h.dryRun(tombInputLines(tombSFID1), true)
	key := tombstonePrefix + "." + tombSFID1
	h.kv.beforeUpdate = func(k string) {
		if k == key {
			h.kv.rev[k]++ // a concurrent writer between read and write
		}
	}
	res, err := h.liveRun(in, plan, true, nil)
	if err != nil {
		t.Fatal(err)
	}
	if res.counts[tombActionRevisionRace] != 1 || res.counts[tombActionWritten] != 0 || !res.failed() || h.kv.updateCalls != 1 {
		t.Fatalf("result = %v updates=%d", res.logFields(), h.kv.updateCalls)
	}
	if v1RowIsSoftDeleted(h.decoded(tombSFID1)) {
		t.Fatal("marker written despite race")
	}
}

func TestTombstoneLiveSkipsAsPlannedAndFlagsNewRefusals(t *testing.T) {
	h := newTombHarness(t)
	h.seedJSON(tombSFID1, nil)
	h.deletedInV1(tombSFID1)
	h.seedJSON(tombSFID2, nil)
	h.deletedInV1(tombSFID2)
	h.seedJSON(tombSFID3, nil)
	h.v1[tombSFID3] = tombstoneV1State{Primary: true, RowExists: true}
	in, plan, _ := h.dryRun(tombInputLines(tombSFID1, tombSFID2, tombSFID3), true)

	// After review, a mapping appears for SFID2: live must refuse it and
	// fail the run, since the plan did not show it.
	h.store.data[tombstoneMemberForwardPrefix+tombSFID2] = MappingEntry{Value: []byte("c:m"), Revision: 1}
	res, err := h.liveRun(in, plan, true, nil)
	if err != nil {
		t.Fatal(err)
	}
	if res.counts[tombActionWritten] != 1 || res.counts[tombActionHasMapping] != 1 || res.counts[tombActionV1RowExists] != 1 {
		t.Fatalf("result = %v", res.logFields())
	}
	if res.unexpectedSkips != 1 || !res.failed() {
		t.Fatalf("unexpected_skips = %d, want 1 (v1_row_exists was planned)", res.unexpectedSkips)
	}
	if v1RowIsSoftDeleted(h.decoded(tombSFID2)) || v1RowIsSoftDeleted(h.decoded(tombSFID3)) {
		t.Fatal("refused key was written")
	}
}

func TestTombstoneNotPlannedKeyIsNotWritten(t *testing.T) {
	h := newTombHarness(t)
	h.seedJSON(tombSFID1, nil)
	h.v1[tombSFID1] = tombstoneV1State{Primary: true} // no audit row → audit_missing in the plan
	in, plan, _ := h.dryRun(tombInputLines(tombSFID1), true)
	h.deletedInV1(tombSFID1) // the audit row "appears" before the live run
	res, err := h.liveRun(in, plan, true, nil)
	if err != nil {
		t.Fatal(err)
	}
	if res.counts[tombActionNotPlanned] != 1 || h.kv.updateCalls != 0 || !res.failed() {
		t.Fatalf("result = %v", res.logFields())
	}
}

func TestTombstoneRequireAuditDeleteFalse(t *testing.T) {
	h := newTombHarness(t)
	h.seedJSON(tombSFID1, nil)
	h.v1[tombSFID1] = tombstoneV1State{Primary: true} // synthetic key, no audit row
	in, plan, _ := h.dryRun(tombInputLines(tombSFID1), false)
	if e := h.planEntries()[tombSFID1]; e["action"] != tombActionWouldWrite || e["require_audit_delete"] != false {
		t.Fatalf("entry = %v", e)
	}
	res, err := h.liveRun(in, plan, false, nil)
	if err != nil || res.counts[tombActionWritten] != 1 {
		t.Fatalf("err=%v %v", err, res.logFields())
	}
}

func TestTombstonePlanAuditMismatch(t *testing.T) {
	for _, planAudit := range []bool{true, false} {
		t.Run(fmt.Sprintf("plan=%t", planAudit), func(t *testing.T) {
			h := newTombHarness(t)
			h.seedJSON(tombSFID1, nil)
			h.deletedInV1(tombSFID1)
			in, plan, _ := h.dryRun(tombInputLines(tombSFID1), planAudit)
			_, err := h.liveRun(in, plan, !planAudit, nil)
			if err == nil || !strings.Contains(err.Error(), "plan_audit_mismatch") {
				t.Fatalf("err = %v, want plan_audit_mismatch", err)
			}
			assertNoWrites(t, h.kv, h.store)
		})
	}
}

func TestTombstoneUseMsgpackMustMatchPlan(t *testing.T) {
	h := newTombHarness(t)
	h.seedJSON(tombSFID1, nil)
	h.deletedInV1(tombSFID1)
	in, plan, _ := h.dryRun(tombInputLines(tombSFID1), true)
	_, err := h.liveRun(in, plan, true, func(o *tombstoneOptions) { o.useMsgpack = true })
	if err == nil || !strings.Contains(err.Error(), "USE_MSGPACK") {
		t.Fatalf("err = %v", err)
	}
	assertNoWrites(t, h.kv, h.store)
}

func TestTombstonePlanValidation(t *testing.T) {
	h := newTombHarness(t)
	h.seedJSON(tombSFID1, nil)
	h.deletedInV1(tombSFID1)
	h.seedJSON(tombSFID2, nil)
	h.deletedInV1(tombSFID2)
	in, plan, _ := h.dryRun(tombInputLines(tombSFID1, tombSFID2), true)
	planText, _ := os.ReadFile(plan)

	t.Run("different input", func(t *testing.T) {
		other := h.writeFile("other.jsonl", tombInputLines(tombSFID1))
		if _, err := h.liveRun(other, plan, true, nil); err == nil || !strings.Contains(err.Error(), "input_sha256") {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("truncated log", func(t *testing.T) {
		lines := strings.Split(strings.TrimSpace(string(planText)), "\n")
		short := h.writeFile("short.jsonl", strings.Join(lines[:len(lines)-1], "\n"))
		if _, err := h.liveRun(in, short, true, nil); err == nil {
			t.Fatal("truncated plan accepted")
		}
	})
	t.Run("no header", func(t *testing.T) {
		var kept []string
		for _, l := range strings.Split(string(planText), "\n") {
			if !strings.Contains(l, tombstonePlanHeaderMsg) {
				kept = append(kept, l)
			}
		}
		p := h.writeFile("nohdr.jsonl", strings.Join(kept, "\n"))
		if _, err := h.liveRun(in, p, true, nil); err == nil || !strings.Contains(err.Error(), "no plan header") {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("kubectl prefixes and other lines are tolerated", func(t *testing.T) {
		var sb strings.Builder
		sb.WriteString("not json\n{\"msg\":\"v1-mappings store initialized\"}\n")
		for _, l := range strings.Split(strings.TrimSpace(string(planText)), "\n") {
			sb.WriteString("[pod/kv-tombstone-abc/app] " + l + "\n")
		}
		p := h.writeFile("prefixed.jsonl", sb.String())
		res, err := h.liveRun(in, p, true, nil)
		if err != nil || res.counts[tombActionWritten] != 2 {
			t.Fatalf("err=%v %v", err, res)
		}
	})
	t.Run("plan rejected on dry run", func(t *testing.T) {
		_, err := prepareTombstoneV1Objects(tombstoneOptions{inputPath: in, planPath: plan, prefix: tombstonePrefix, dryRun: true})
		if err == nil {
			t.Fatal("--tombstone-plan accepted with --dry-run")
		}
	})
	t.Run("live without plan", func(t *testing.T) {
		_, err := prepareTombstoneV1Objects(tombstoneOptions{inputPath: in, prefix: tombstonePrefix, emitRate: 1})
		if err == nil {
			t.Fatal("live run accepted without --tombstone-plan")
		}
	})
	t.Run("live log is not a plan", func(t *testing.T) {
		p := h.writeFile("live.jsonl", h.logs.String())
		if _, err := h.liveRun(in, p, true, nil); err == nil {
			t.Fatal("live log accepted as plan")
		}
	})
}

func TestTombstoneLockRefusal(t *testing.T) {
	setLock := func(h *tombHarness, heartbeat time.Time) {
		b, _ := json.Marshal(memberBackfillLock{Owner: "pod-1", HeartbeatAt: heartbeat})
		h.store.data[memberBackfillLockKey] = MappingEntry{Value: b, Revision: 1}
	}
	t.Run("fresh lock refuses live at start", func(t *testing.T) {
		h := newTombHarness(t)
		h.seedJSON(tombSFID1, nil)
		h.deletedInV1(tombSFID1)
		in, plan, _ := h.dryRun(tombInputLines(tombSFID1), true)
		setLock(h, tombFixedNow.Add(-time.Minute))
		_, err := h.liveRun(in, plan, true, nil)
		if !errors.Is(err, errTombstoneLockHeld) {
			t.Fatalf("err = %v", err)
		}
		assertNoWrites(t, h.kv, h.store)
	})
	t.Run("lock taken mid-run stops before the next write", func(t *testing.T) {
		h := newTombHarness(t)
		h.seedJSON(tombSFID1, nil)
		h.deletedInV1(tombSFID1)
		h.seedJSON(tombSFID2, nil)
		h.deletedInV1(tombSFID2)
		in, plan, _ := h.dryRun(tombInputLines(tombSFID1, tombSFID2), true)
		h.kv.beforeUpdate = func(string) { setLock(h, tombFixedNow) }
		res, err := h.liveRun(in, plan, true, nil)
		if !errors.Is(err, errTombstoneLockHeld) || res.counts[tombActionWritten] != 1 || h.kv.updateCalls != 1 {
			t.Fatalf("err=%v %v", err, res.logFields())
		}
	})
	t.Run("stale or expired lock is free", func(t *testing.T) {
		for _, hb := range []time.Time{{}, tombFixedNow.Add(-memberBackfillLockStale - time.Second)} {
			h := newTombHarness(t)
			h.seedJSON(tombSFID1, nil)
			h.deletedInV1(tombSFID1)
			in, plan, _ := h.dryRun(tombInputLines(tombSFID1), true)
			setLock(h, hb)
			res, err := h.liveRun(in, plan, true, nil)
			if err != nil || res.counts[tombActionWritten] != 1 {
				t.Fatalf("heartbeat %v: err=%v", hb, err)
			}
		}
	})
	t.Run("dry run only warns", func(t *testing.T) {
		h := newTombHarness(t)
		h.seedJSON(tombSFID1, nil)
		h.deletedInV1(tombSFID1)
		setLock(h, tombFixedNow)
		_, _, res := h.dryRun(tombInputLines(tombSFID1), true)
		if res.counts[tombActionWouldWrite] != 1 || !strings.Contains(h.logs.String(), "lock is held") {
			t.Fatalf("dry run = %v", res.logFields())
		}
	})
	t.Run("unreadable lock refuses live", func(t *testing.T) {
		h := newTombHarness(t)
		h.seedJSON(tombSFID1, nil)
		h.deletedInV1(tombSFID1)
		in, plan, _ := h.dryRun(tombInputLines(tombSFID1), true)
		h.store.data[memberBackfillLockKey] = MappingEntry{Value: []byte("{garbage"), Revision: 1}
		if _, err := h.liveRun(in, plan, true, nil); err == nil {
			t.Fatal("undecodable lock accepted")
		}
		assertNoWrites(t, h.kv, h.store)
	})
}

func TestTombstoneLimitAndCancel(t *testing.T) {
	h := newTombHarness(t)
	for _, id := range []string{tombSFID1, tombSFID2, tombSFID3} {
		h.seedJSON(id, nil)
		h.deletedInV1(id)
	}
	in, plan, _ := h.dryRun(tombInputLines(tombSFID1, tombSFID2, tombSFID3), true)
	res, err := h.liveRun(in, plan, true, func(o *tombstoneOptions) { o.limit = 1 })
	if err != nil || res.counts[tombActionWritten] != 1 || res.counts[tombActionSkippedLimit] != 2 || res.failed() {
		t.Fatalf("err=%v %v", err, res.logFields())
	}

	h2 := newTombHarness(t)
	h2.seedJSON(tombSFID1, nil)
	h2.deletedInV1(tombSFID1)
	in, plan, _ = h2.dryRun(tombInputLines(tombSFID1), true)
	run, err := prepareTombstoneV1Objects(tombstoneOptions{inputPath: in, planPath: plan, prefix: tombstonePrefix, requireAuditDelete: true, emitRate: 1})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	res, err = runTombstoneV1Objects(ctx, run, h2.store)
	if err == nil || !res.interrupted || h2.kv.updateCalls != 0 {
		t.Fatalf("cancelled run: err=%v %v", err, res.logFields())
	}
}

func TestTombstoneInputValidation(t *testing.T) {
	dir := t.TempDir()
	write := func(content string) string {
		p := filepath.Join(dir, fmt.Sprintf("in-%d.jsonl", time.Now().UnixNano()))
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	for name, content := range map[string]string{
		"duplicate":     tombInputLines(tombSFID1, tombSFID1),
		"bad timestamp": `{"sfid":"` + tombSFID1 + `","deleted_at":"yesterday"}`,
		"no timestamp":  `{"sfid":"` + tombSFID1 + `"}`,
		"unknown field": `{"sfid":"` + tombSFID1 + `","deleted_at":"` + tombDelAt + `","email":"x"}`,
		"empty sfid":    `{"sfid":"","deleted_at":"` + tombDelAt + `"}`,
		"padded sfid":   `{"sfid":" ` + tombSFID1 + `","deleted_at":"` + tombDelAt + `"}`,
		"not an id":     `{"sfid":"hello","deleted_at":"` + tombDelAt + `"}`,
		"empty file":    "\n",
		"trailing ]":    `{"sfid":"` + tombSFID1 + `","deleted_at":"` + tombDelAt + `"}]`,
		"trailing }":    `{"sfid":"` + tombSFID1 + `","deleted_at":"` + tombDelAt + `"}}`,
		"two objects":   `{"sfid":"` + tombSFID1 + `","deleted_at":"` + tombDelAt + `"} {"sfid":"` + tombSFID2 + `","deleted_at":"` + tombDelAt + `"}`,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := prepareTombstoneV1Objects(tombstoneOptions{inputPath: write(content), prefix: tombstonePrefix, dryRun: true})
			if err == nil {
				t.Fatal("accepted")
			}
		})
	}
	t.Run("other prefix flag", func(t *testing.T) {
		_, err := prepareTombstoneV1Objects(tombstoneOptions{inputPath: write(tombInputLines(tombSFID1)), prefix: "platform-collaboration__c", dryRun: true})
		if err == nil {
			t.Fatal("accepted")
		}
	})
	t.Run("timestamps normalize to Z", func(t *testing.T) {
		for in, want := range map[string]string{
			"2026-01-09T18:08:49.367719+00:00": "2026-01-09T18:08:49.367719Z",
			"2026-01-09T13:08:49-05:00":        "2026-01-09T18:08:49Z",
			"2026-01-09T18:08:49.367719":       "2026-01-09T18:08:49.367719Z",
			"2026-01-09T18:08:49Z":             "2026-01-09T18:08:49Z",
		} {
			items, err := parseTombstoneInput([]byte(`{"sfid":"`+tombSFID1+`","deleted_at":"`+in+`"}`), tombstonePrefix)
			if err != nil || items[0].deletedAtValue != want {
				t.Errorf("%s -> %v (%v), want %s", in, items, err, want)
			}
		}
	})
	t.Run("salesforce id accepted", func(t *testing.T) {
		items, err := parseTombstoneInput([]byte(`{"sfid":"a0941000002wBz4AAE","deleted_at":"`+tombDelAt+`"}`), tombstonePrefix)
		if err != nil || items[0].key != "platform-community__c.a0941000002wBz4AAE" {
			t.Fatalf("%v %v", items, err)
		}
	})
}

func TestTombstoneMappingKeysCoverSalesforceForms(t *testing.T) {
	keys := tombstoneMappingKeys("a0941000002wBz4")
	if len(keys) != 2 || keys[1] != tombstoneMemberForwardPrefix+"a0941000002wBz4AAE" {
		t.Fatalf("keys = %v", keys)
	}
	if keys := tombstoneMappingKeys(tombSFID1); len(keys) != 1 {
		t.Fatalf("uuid keys = %v", keys)
	}
}

func TestLoadTombstoneConfig(t *testing.T) {
	t.Setenv("DATABASE_URL", "")
	t.Setenv("V1_DB_HOST", "db.example")
	t.Setenv("V1_DB_USER", "ro")
	t.Setenv("USE_MSGPACK", "yes")
	c := LoadTombstoneConfig()
	if !c.UseMsgpack || !strings.Contains(c.DatabaseURL, "db.example") {
		t.Fatalf("config = msgpack %t dsn set %t", c.UseMsgpack, c.DatabaseURL != "")
	}
}

func TestTombstoneRechecksAfterPacing(t *testing.T) {
	t.Run("lease taken during pacing stops before the write", func(t *testing.T) {
		h := newTombHarness(t)
		h.seedJSON(tombSFID1, nil)
		h.deletedInV1(tombSFID1)
		in, plan, _ := h.dryRun(tombInputLines(tombSFID1), true)
		tombstoneAfterPaceHook = func(string) {
			b, _ := json.Marshal(memberBackfillLock{Owner: "pod-1", HeartbeatAt: tombFixedNow})
			h.store.data[memberBackfillLockKey] = MappingEntry{Value: b, Revision: 1}
		}
		t.Cleanup(func() { tombstoneAfterPaceHook = nil })
		_, err := h.liveRun(in, plan, true, nil)
		if !errors.Is(err, errTombstoneLockHeld) || h.kv.updateCalls != 0 {
			t.Fatalf("err=%v updates=%d", err, h.kv.updateCalls)
		}
	})
	t.Run("mapping written during pacing refuses the key", func(t *testing.T) {
		h := newTombHarness(t)
		h.seedJSON(tombSFID1, nil)
		h.deletedInV1(tombSFID1)
		in, plan, _ := h.dryRun(tombInputLines(tombSFID1), true)
		tombstoneAfterPaceHook = func(id string) {
			h.store.data[tombstoneMemberForwardPrefix+id] = MappingEntry{Value: []byte("c:m"), Revision: 1}
		}
		t.Cleanup(func() { tombstoneAfterPaceHook = nil })
		res, err := h.liveRun(in, plan, true, nil)
		if err != nil {
			t.Fatal(err)
		}
		if res.counts[tombActionHasMapping] != 1 || res.counts[tombActionWritten] != 0 || !res.failed() || h.kv.updateCalls != 0 {
			t.Fatalf("result = %v updates=%d", res.logFields(), h.kv.updateCalls)
		}
	})
}

func TestTombstoneAbsDurationSaturates(t *testing.T) {
	if got := absDuration(time.Duration(math.MinInt64)); got != time.Duration(math.MaxInt64) {
		t.Fatalf("absDuration(min) = %v", got)
	}
	// A deleted_at centuries away from the audit DELETE must not pass the
	// tolerance check through overflow.
	audit := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	typo := time.Date(2626, 1, 1, 0, 0, 0, 0, time.UTC)
	if absDuration(audit.Sub(typo)) <= tombstoneAuditTolerance {
		t.Fatal("distant timestamp passed the audit tolerance")
	}
}

func TestTombstoneNormalizeKeepsUint64(t *testing.T) {
	const big = "9223372036854775809"
	got, err := normalizeJSONNumbers(json.Number(big), false)
	u, ok := got.(uint64)
	if err != nil || !ok || strconv.FormatUint(u, 10) != big {
		t.Fatalf("normalized = %T %v", got, got)
	}
	data := map[string]any{"n": json.Number(big)}
	b, _, err := encodeTombstoneValue(data, true)
	if err != nil {
		t.Fatal(err)
	}
	dm, _, err := decodeTombstoneValue(b)
	if err != nil {
		t.Fatal(err)
	}
	hj, _ := canonicalTombstoneHash(data)
	hm, _ := canonicalTombstoneHash(dm)
	if hj != hm || fmt.Sprint(dm["n"]) != big {
		t.Fatalf("msgpack round trip = %v, hashes equal %t", dm["n"], hj == hm)
	}
}

func TestTombstoneNormalizeKeepsIntegralDecimals(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want any
	}{
		{"9007199254740993.0", int64(9007199254740993)},
		{"9.007199254740993e15", int64(9007199254740993)},
		{"9007199254740993E+0", int64(9007199254740993)},
		{"1.8446744073709551615e19", uint64(math.MaxUint64)},
		{"42", int64(42)},
		{"1.0", float64(1)},
		{"0.5", 0.5},
		{"0.1", 0.1},
		{"1e30", 1e30},
		{"-2.5e-3", -0.0025},
	} {
		got, err := normalizeJSONNumbers(json.Number(tc.in), false)
		if err != nil || got != tc.want {
			t.Errorf("%s: got %T %v, err %v; want %T %v", tc.in, got, got, err, tc.want, tc.want)
		}
	}
}

func TestTombstoneNormalizeRejectsInexactNumbers(t *testing.T) {
	for _, in := range []string{
		"0.12345678901234567890123",
		"18446744073709551616.0",
		"1e400",
		"1e-100000000",
	} {
		if got, err := normalizeJSONNumbers(json.Number(in), false); !errors.Is(err, errInexactJSONNumber) {
			t.Errorf("%s: got %T %v, err %v; want errInexactJSONNumber", in, got, got, err)
		}
		got, err := normalizeJSONNumbers(json.Number(in), true)
		if err != nil || got != json.Number(in) {
			t.Errorf("%s keepInexact: got %T %v, err %v", in, got, got, err)
		}
	}
}

// A value MessagePack cannot hold exactly is an encode_error in the dry run,
// so the plan never lists it as would_write; JSON keeps the original text.
func TestTombstoneInexactNumberRefusedForMsgpack(t *testing.T) {
	raw := []byte(`{"sfid":"` + tombSFID1 + `","collaboration_name__c":"c0000000-0000-4000-8000-000000000000","contact_name__c":"0034100000AbCdEAAZ","isdeleted":false,"n":0.12345678901234567890123,"m":9007199254740993.0}`)

	t.Run("msgpack", func(t *testing.T) {
		h := newTombHarness(t)
		h.seedRaw(tombSFID1, raw)
		h.deletedInV1(tombSFID1)
		_, _, res := h.dryRunMsgpack(tombInputLines(tombSFID1), true, true)
		if res.counts[tombActionEncodeError] != 1 || res.counts[tombActionWouldWrite] != 0 || !res.failed() {
			t.Fatalf("result = %v", res.logFields())
		}
		if strings.Contains(h.logs.String(), "0.12345678901234567890123") {
			t.Error("log echoes the field value")
		}
	})

	t.Run("json", func(t *testing.T) {
		h := newTombHarness(t)
		h.seedRaw(tombSFID1, raw)
		h.deletedInV1(tombSFID1)
		in, plan, res := h.dryRunMsgpack(tombInputLines(tombSFID1), true, false)
		if res.counts[tombActionWouldWrite] != 1 {
			t.Fatalf("dry run = %v", res.logFields())
		}
		res, err := h.liveRun(in, plan, true, nil)
		if err != nil || res.counts[tombActionWritten] != 1 {
			t.Fatalf("err=%v %v", err, res.logFields())
		}
		out := string(h.kv.data[tombstonePrefix+"."+tombSFID1])
		if !strings.Contains(out, `"n":0.12345678901234567890123`) || !strings.Contains(out, `"m":9007199254740993.0`) {
			t.Fatalf("written = %s", out)
		}
	})

	t.Run("msgpack integral decimal", func(t *testing.T) {
		h := newTombHarness(t)
		h.seedRaw(tombSFID1, []byte(`{"sfid":"`+tombSFID1+`","isdeleted":false,"m":9.007199254740993e15}`))
		h.deletedInV1(tombSFID1)
		in, plan, _ := h.dryRunMsgpack(tombInputLines(tombSFID1), true, true)
		res, err := h.liveRun(in, plan, true, func(o *tombstoneOptions) { o.useMsgpack = true })
		if err != nil || res.counts[tombActionWritten] != 1 {
			t.Fatalf("err=%v %v", err, res.logFields())
		}
		if got := fmt.Sprint(h.decoded(tombSFID1)["m"]); got != "9007199254740993" {
			t.Fatalf("m = %s", got)
		}
	})
}
