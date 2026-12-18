// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	noopCommitteeUID      = "00000000-0000-4000-8000-0000000000c1" // seedSettingsHold's default committee
	noopCommitteeProject  = "a0A000000000001AAA"
	noopCommitteeRecordID = "a0B000000000009AAA"
)

// noopCommitteeEventData is a full committee-service snapshot (as published
// after a member create changes total_members) whose every PATCH field
// matches noopCommitteeRecord. It has no parent and no chat channel, so the
// PATCH carries CommitteeID and ChatChannel "NONE".
func noopCommitteeEventData() map[string]any {
	return map[string]any{
		"uid": noopCommitteeUID, "project_uid": "project-uid",
		"name": "Committee", "category": "Board",
		"description": "Committee description", "website": "https://example.org",
		"join_mode": "invite_only", "mailing_list": "list@example.org",
		"sso_group_name": "proj-committee", "sso_group_enabled": true,
		"enable_voting": true, "requires_review": false,
		"public": true, "display_name": "Committee Public",
		"created_at": "2026-01-01T00:00:00Z", "updated_at": "2026-12-03T00:00:00Z",
		"total_members": float64(12), "total_voting_repos": float64(3), "has_mailing_list": true,
	}
}

// noopCommitteeRecord is the v1-objects platform-collaboration__c record
// matching noopCommitteeEventData, with the null columns v1 typically holds.
func noopCommitteeRecord() map[string]any {
	return map[string]any{
		"sfid":                 noopCommitteeRecordID,
		"project_name__c":      noopCommitteeProject,
		"mailing_list__c":      "Committee",
		"type__c":              "Board",
		"description__c":       "Committee description",
		"committee_website__c": "https://example.org",
		"committee_id":         nil,
		"chat_channel":         nil,
		"sso_group_enabled":    true,
		"sso_group_name":       "proj-committee",
		"enable_voting__c":     true,
		"public_enabled":       true,
		"public_name":          "Committee Public",
		"join_mode":            "invite_only",
		"mailing_list_email":   "list@example.org",
	}
}

func seedNoopCommitteeRecord(t *testing.T, h *syncTestHarness, record map[string]any) {
	t.Helper()
	raw, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	h.v1.data[v1CommitteeObjectKeyPrefix+noopCommitteeRecordID] = raw
	h.v1.rev[v1CommitteeObjectKeyPrefix+noopCommitteeRecordID] = 1
}

func runNoopCommitteeUpdate(t *testing.T, data map[string]any) {
	t.Helper()
	if err := syncCommitteeUpdateToV1(t.Context(), noopCommitteeUID, noopCommitteeProject, noopCommitteeRecordID, data); err != nil {
		t.Fatalf("syncCommitteeUpdateToV1: %v", err)
	}
}

// TestSyncCommitteeUpdateToV1SkipsMemberCountOnlyUpdate verifies that a
// committee re-index caused only by a member create/delete (total_members)
// sends no v1 PATCH when v1 already matches, and records no write.
func TestSyncCommitteeUpdateToV1SkipsMemberCountOnlyUpdate(t *testing.T) {
	h := setupSyncTest(t, http.StatusOK, `{}`)
	seedNoopCommitteeRecord(t, h, noopCommitteeRecord())
	runNoopCommitteeUpdate(t, noopCommitteeEventData())
	data := noopCommitteeEventData()
	data["total_members"] = float64(13)
	runNoopCommitteeUpdate(t, data)
	assertNoopRequests(t, h, false)
	if _, err := h.store.Get(t.Context(), v1CommitteeWriteKey(noopCommitteeUID)); !errors.Is(err, ErrKeyNotFound) {
		t.Errorf("write recorded for a skipped PATCH: %v", err)
	}
}

// TestSyncCommitteeUpdateToV1PatchesRealDifference verifies that genuine
// v2-authoritative corrections are still PATCHed, and that the write is
// recorded before the request.
func TestSyncCommitteeUpdateToV1PatchesRealDifference(t *testing.T) {
	tests := []struct {
		name   string
		record func(map[string]any)
		event  func(map[string]any)
	}{
		{name: "join_mode NULL vs invite_only", record: func(r map[string]any) { r["join_mode"] = nil }},
		{name: "public_enabled false vs true", record: func(r map[string]any) { r["public_enabled"] = false; r["public_name"] = "" }},
		{name: "renamed in v2", event: func(d map[string]any) { d["name"] = "Committee 2" }},
		{name: "parent set in v1, none in v2", record: func(r map[string]any) { r["committee_id"] = "a0B000000000002AAA" }},
		{name: "chat channel set in v2", event: func(d map[string]any) { d["chat_channel"] = "#committee" }},
		{name: "enable_voting turned off in v2", event: func(d map[string]any) { d["enable_voting"] = false }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := setupSyncTest(t, http.StatusOK, `{}`)
			record := noopCommitteeRecord()
			if tt.record != nil {
				tt.record(record)
			}
			seedNoopCommitteeRecord(t, h, record)
			data := noopCommitteeEventData()
			if tt.event != nil {
				tt.event(data)
			}
			runNoopCommitteeUpdate(t, data)
			assertNoopRequests(t, h, true)
			entry, err := h.store.Get(t.Context(), v1CommitteeWriteKey(noopCommitteeUID))
			if err != nil {
				t.Fatalf("PATCH not recorded: %v", err)
			}
			tsPart, hash, _ := strings.Cut(string(entry.Value), ":")
			ts, err := strconv.ParseInt(tsPart, 10, 64)
			if err != nil || time.Since(time.Unix(ts, 0)) > time.Minute || hash == "" {
				t.Errorf("recorded write = %q; want a current unix timestamp confirmed with the payload hash", entry.Value)
			}
		})
	}
}

// TestSyncCommitteeUpdateToV1NoopFallback verifies that the update is PATCHed
// whenever the v1 record cannot be read or verified.
func TestSyncCommitteeUpdateToV1NoopFallback(t *testing.T) {
	tests := []struct {
		name  string
		setup func(t *testing.T, h *syncTestHarness)
	}{
		{name: "record missing", setup: func(*testing.T, *syncTestHarness) {}},
		{name: "record soft-deleted", setup: func(t *testing.T, h *syncTestHarness) {
			r := noopCommitteeRecord()
			r["_sdc_deleted_at"] = "2026-12-01T00:00:00Z"
			seedNoopCommitteeRecord(t, h, r)
		}},
		{name: "record undecodable", setup: func(_ *testing.T, h *syncTestHarness) {
			h.v1.data[v1CommitteeObjectKeyPrefix+noopCommitteeRecordID] = []byte{0xc1}
		}},
		{name: "KV read error", setup: func(t *testing.T, h *syncTestHarness) {
			seedNoopCommitteeRecord(t, h, noopCommitteeRecord())
			v1KV = errGetKV{}
		}},
		{name: "KV unavailable", setup: func(t *testing.T, h *syncTestHarness) {
			seedNoopCommitteeRecord(t, h, noopCommitteeRecord())
			v1KV = nil
		}},
		{name: "sfid mismatch", setup: func(t *testing.T, h *syncTestHarness) {
			r := noopCommitteeRecord()
			r["sfid"] = "a0B000000000003AAA"
			seedNoopCommitteeRecord(t, h, r)
		}},
		{name: "project mismatch", setup: func(t *testing.T, h *syncTestHarness) {
			r := noopCommitteeRecord()
			r["project_name__c"] = "a0A000000000002AAA"
			seedNoopCommitteeRecord(t, h, r)
		}},
		{name: "compared column absent", setup: func(t *testing.T, h *syncTestHarness) {
			r := noopCommitteeRecord()
			delete(r, "chat_channel")
			seedNoopCommitteeRecord(t, h, r)
		}},
		{name: "compared column mistyped", setup: func(t *testing.T, h *syncTestHarness) {
			r := noopCommitteeRecord()
			r["enable_voting__c"] = "true"
			seedNoopCommitteeRecord(t, h, r)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := setupSyncTest(t, http.StatusOK, `{}`)
			tt.setup(t, h)
			runNoopCommitteeUpdate(t, noopCommitteeEventData())
			assertNoopRequests(t, h, true)
		})
	}
}

// TestSyncCommitteeUpdateToV1NoopAfterRecentWrite verifies the no-op check is
// bypassed while an earlier PATCH may not be replicated: an A→B→A edit with
// the v1-objects replica still at A must PATCH v1 back to A.
func TestSyncCommitteeUpdateToV1NoopAfterRecentWrite(t *testing.T) {
	h := setupSyncTest(t, http.StatusOK, `{}`)
	seedNoopCommitteeRecord(t, h, noopCommitteeRecord()) // replica held at A

	toB := noopCommitteeEventData()
	toB["description"] = "Changed"
	runNoopCommitteeUpdate(t, toB)
	runNoopCommitteeUpdate(t, noopCommitteeEventData()) // back to A

	requests := h.recordedRequests()
	if len(requests) != 2 || requests[0].Method != http.MethodPatch || requests[1].Method != http.MethodPatch {
		t.Fatalf("requests = %+v; want two PATCHes", requests)
	}
}

// TestRecentV1CommitteeWrite covers the freshness window of the recorded
// committee write and its fail-closed cases.
func TestRecentV1CommitteeWrite(t *testing.T) {
	now := time.Now()
	stale := strconv.FormatInt(now.Add(-v1CommitteeWriteFreshness-time.Minute).Unix(), 10)
	tests := []struct {
		name      string
		value     string
		wantPatch bool
	}{
		{name: "fresh write", value: strconv.FormatInt(now.Unix(), 10), wantPatch: true},
		{name: "stale write lets a no-op skip", value: stale},
		{name: "unparseable write", value: "not-a-timestamp", wantPatch: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := setupSyncTest(t, http.StatusOK, `{}`)
			seedNoopCommitteeRecord(t, h, noopCommitteeRecord())
			h.seed(t, v1CommitteeWriteKey(noopCommitteeUID), tt.value)
			runNoopCommitteeUpdate(t, noopCommitteeEventData())
			assertNoopRequests(t, h, tt.wantPatch)
		})
	}
	t.Run("store read error counts as recent", func(t *testing.T) {
		// Called directly: the sync path's first store read is the settings
		// hold lookup, which would consume a one-shot injected error.
		h := setupSyncTest(t, http.StatusOK, `{}`)
		h.store.nextGetErr = errors.New("store unavailable")
		if !recentV1CommitteeWrite(t.Context(), logger, noopCommitteeUID) {
			t.Error("want true (send PATCH) when the write record cannot be read")
		}
	})
	t.Run("record failure sends no PATCH", func(t *testing.T) {
		h := setupSyncTest(t, http.StatusOK, `{}`)
		record := noopCommitteeRecord()
		record["join_mode"] = nil
		seedNoopCommitteeRecord(t, h, record)
		h.store.nextPutErr = errors.New("store unavailable")
		if err := syncCommitteeUpdateToV1(t.Context(), noopCommitteeUID, noopCommitteeProject, noopCommitteeRecordID, noopCommitteeEventData()); err == nil {
			t.Fatal("want an error so the event is retried")
		}
		assertNoopRequests(t, h, false)
	})
}

// TestSyncCommitteeUpdateToV1NoopKeepsSettingsHold verifies the backfill's
// enable_voting hold still applies: the held field is neither sent nor
// compared, so a v1 value that differs only there is a no-op.
func TestSyncCommitteeUpdateToV1NoopKeepsSettingsHold(t *testing.T) {
	h := setupSyncTest(t, http.StatusOK, `{}`)
	stubSettingsBase(t, "project-uid", nil)
	seedSettingsHold(t, h.store, committeeSettingsHold{State: holdStateRelaxed, RelaxedFields: []string{holdFieldEnableVoting}})
	record := noopCommitteeRecord()
	record["enable_voting__c"] = false // v1 differs only in the held field
	seedNoopCommitteeRecord(t, h, record)
	runNoopCommitteeUpdate(t, noopCommitteeEventData())
	assertNoopRequests(t, h, false)

	record["join_mode"] = "open"
	seedNoopCommitteeRecord(t, h, record)
	runNoopCommitteeUpdate(t, noopCommitteeEventData())
	requests := h.recordedRequests()
	if len(requests) != 1 {
		t.Fatalf("requests = %+v; want one PATCH", requests)
	}
	if _, sent := requests[0].Body["EnableVoting"]; sent {
		t.Error("held EnableVoting was sent")
	}
}

// TestCommitteePatchDiffs checks each field's own NULL/empty/sentinel rule.
func TestCommitteePatchDiffs(t *testing.T) {
	s := func(v string) *string { return &v }
	b := func(v bool) *bool { return &v }
	tests := []struct {
		name    string
		payload projectServiceCommitteeUpdate
		record  map[string]any
		want    []string
		// raw leaves the record as is; otherwise a null public_enabled is
		// added when absent, as every real record carries the column.
		raw bool
	}{
		{name: "empty payload", payload: projectServiceCommitteeUpdate{}, record: map[string]any{}},

		{name: "Name equal", payload: projectServiceCommitteeUpdate{Name: s("TSC")}, record: map[string]any{"mailing_list__c": "TSC"}},
		{name: "Name trimmed", payload: projectServiceCommitteeUpdate{Name: s("TSC ")}, record: map[string]any{"mailing_list__c": " TSC"}},
		{name: "Name case-only rename", payload: projectServiceCommitteeUpdate{Name: s("tsc")}, record: map[string]any{"mailing_list__c": "TSC"}, want: []string{"Name"}},
		{name: "Name vs NULL", payload: projectServiceCommitteeUpdate{Name: s("TSC")}, record: map[string]any{"mailing_list__c": nil}, want: []string{"Name"}},

		{name: "Category equal", payload: projectServiceCommitteeUpdate{Category: s("Board")}, record: map[string]any{"type__c": "Board"}},
		{name: "Category vs NULL", payload: projectServiceCommitteeUpdate{Category: s("Other")}, record: map[string]any{"type__c": nil}, want: []string{"Category"}},

		{name: "Description empty is never sent", payload: projectServiceCommitteeUpdate{Description: s("")}, record: map[string]any{"description__c": "kept"}},
		{name: "Description empty, column absent", payload: projectServiceCommitteeUpdate{Description: s("")}, record: map[string]any{}},
		{name: "Description vs NULL", payload: projectServiceCommitteeUpdate{Description: s("d")}, record: map[string]any{"description__c": nil}, want: []string{"Description"}},
		{name: "Description equal", payload: projectServiceCommitteeUpdate{Description: s("d")}, record: map[string]any{"description__c": "d"}},
		{name: "Website empty is never sent", payload: projectServiceCommitteeUpdate{Website: s("")}, record: map[string]any{"committee_website__c": "https://x"}},
		{name: "Website differs", payload: projectServiceCommitteeUpdate{Website: s("https://y")}, record: map[string]any{"committee_website__c": "https://x"}, want: []string{"CommitteeWebsite"}},

		{name: "CommitteeID NONE vs NULL", payload: projectServiceCommitteeUpdate{CommitteeID: s("NONE")}, record: map[string]any{"committee_id": nil}},
		{name: "CommitteeID NONE vs empty", payload: projectServiceCommitteeUpdate{CommitteeID: s("NONE")}, record: map[string]any{"committee_id": ""}},
		{name: "CommitteeID NONE clears a parent", payload: projectServiceCommitteeUpdate{CommitteeID: s("NONE")}, record: map[string]any{"committee_id": "a0B000000000002AAA"}, want: []string{"CommitteeID"}},
		{name: "CommitteeID 15 vs 18 char", payload: projectServiceCommitteeUpdate{CommitteeID: s("a0B000000000002AAA")}, record: map[string]any{"committee_id": "a0B000000000002"}},
		{name: "CommitteeID parent vs NULL", payload: projectServiceCommitteeUpdate{CommitteeID: s("a0B000000000002AAA")}, record: map[string]any{"committee_id": nil}, want: []string{"CommitteeID"}},
		{name: "CommitteeID absent column", payload: projectServiceCommitteeUpdate{CommitteeID: s("NONE")}, record: map[string]any{}, want: []string{"CommitteeID"}},

		{name: "ChatChannel NONE vs NULL", payload: projectServiceCommitteeUpdate{ChatChannel: s("NONE")}, record: map[string]any{"chat_channel": nil}},
		{name: "ChatChannel NONE vs empty", payload: projectServiceCommitteeUpdate{ChatChannel: s("NONE")}, record: map[string]any{"chat_channel": ""}},
		{name: "ChatChannel NONE clears a channel", payload: projectServiceCommitteeUpdate{ChatChannel: s("NONE")}, record: map[string]any{"chat_channel": "#c"}, want: []string{"ChatChannel"}},
		{name: "ChatChannel value vs NULL", payload: projectServiceCommitteeUpdate{ChatChannel: s("#c")}, record: map[string]any{"chat_channel": nil}, want: []string{"ChatChannel"}},
		// project-management's addIfNotEmptyNA matches NONE case-insensitively,
		// so a literal "none" channel is cleared by v1 too.
		{name: "ChatChannel literal none vs empty", payload: projectServiceCommitteeUpdate{ChatChannel: s("none")}, record: map[string]any{"chat_channel": ""}},
		{name: "ChatChannel equal", payload: projectServiceCommitteeUpdate{ChatChannel: s("#c")}, record: map[string]any{"chat_channel": "#c"}},

		{name: "SSOGroupEnabled false vs NULL", payload: projectServiceCommitteeUpdate{SSOGroupEnabled: b(false)}, record: map[string]any{"sso_group_enabled": nil}},
		{name: "SSOGroupEnabled true vs NULL", payload: projectServiceCommitteeUpdate{SSOGroupEnabled: b(true)}, record: map[string]any{"sso_group_enabled": nil, "sso_group_name": "g"}, want: []string{"SSOGroupEnabled"}},
		{name: "SSOGroupEnabled true, v1 would generate a name", payload: projectServiceCommitteeUpdate{SSOGroupEnabled: b(true)}, record: map[string]any{"sso_group_enabled": true, "sso_group_name": nil}, want: []string{"SSOGroupEnabled"}},
		{name: "SSOGroupEnabled true with name", payload: projectServiceCommitteeUpdate{SSOGroupEnabled: b(true)}, record: map[string]any{"sso_group_enabled": true, "sso_group_name": "g"}},

		{name: "EnableVoting false vs NULL", payload: projectServiceCommitteeUpdate{EnableVoting: b(false)}, record: map[string]any{"enable_voting__c": nil}},
		{name: "EnableVoting true vs false", payload: projectServiceCommitteeUpdate{EnableVoting: b(true)}, record: map[string]any{"enable_voting__c": false}, want: []string{"EnableVoting"}},
		{name: "EnableVoting nil is not compared", payload: projectServiceCommitteeUpdate{}, record: map[string]any{"enable_voting__c": "garbage"}},
		{name: "EnableVoting mistyped column", payload: projectServiceCommitteeUpdate{EnableVoting: b(false)}, record: map[string]any{"enable_voting__c": "f"}, want: []string{"EnableVoting"}},

		{name: "PublicEnabled false vs NULL, public_name NULL", payload: projectServiceCommitteeUpdate{PublicEnabled: b(false)}, record: map[string]any{"public_enabled": nil, "public_name": nil}},
		{name: "PublicEnabled false clears public_name", payload: projectServiceCommitteeUpdate{PublicEnabled: b(false)}, record: map[string]any{"public_enabled": false, "public_name": "P"}, want: []string{"PublicName"}},
		{name: "PublicEnabled false ignores PublicName", payload: projectServiceCommitteeUpdate{PublicEnabled: b(false), PublicName: s("P")}, record: map[string]any{"public_enabled": false, "public_name": ""}},
		{name: "PublicEnabled true vs false", payload: projectServiceCommitteeUpdate{PublicEnabled: b(true), PublicName: s("P")}, record: map[string]any{"public_enabled": false, "public_name": ""}, want: []string{"PublicEnabled", "PublicName"}},
		{name: "PublicEnabled true keeps a name", payload: projectServiceCommitteeUpdate{PublicEnabled: b(true)}, record: map[string]any{"public_enabled": true, "public_name": "P"}},
		{name: "PublicEnabled true fills an empty name", payload: projectServiceCommitteeUpdate{PublicEnabled: b(true)}, record: map[string]any{"public_enabled": true, "public_name": nil}, want: []string{"PublicName"}},
		{name: "PublicName differs", payload: projectServiceCommitteeUpdate{PublicEnabled: b(true), PublicName: s("Q")}, record: map[string]any{"public_enabled": true, "public_name": "P"}, want: []string{"PublicName"}},
		{name: "PublicName absent column", payload: projectServiceCommitteeUpdate{PublicEnabled: b(true), PublicName: s("P")}, record: map[string]any{"public_enabled": true}, want: []string{"PublicName"}},
		{name: "PublicEnabled omitted, PublicName equal", payload: projectServiceCommitteeUpdate{PublicName: s("P")}, record: map[string]any{"public_enabled": true, "public_name": "P"}},
		{name: "PublicEnabled omitted, PublicName differs", payload: projectServiceCommitteeUpdate{PublicName: s("Q")}, record: map[string]any{"public_enabled": true, "public_name": "P"}, want: []string{"PublicName"}},
		{name: "partial event, public committee fills an empty name", payload: projectServiceCommitteeUpdate{Name: s("N")}, record: map[string]any{"mailing_list__c": "N", "public_enabled": true, "public_name": ""}, want: []string{"PublicName"}},
		{name: "partial event, private committee", payload: projectServiceCommitteeUpdate{Name: s("N")}, record: map[string]any{"mailing_list__c": "N", "public_enabled": nil}},

		{name: "JoinMode vs NULL", payload: projectServiceCommitteeUpdate{JoinMode: s("invite_only")}, record: map[string]any{"join_mode": nil}, want: []string{"JoinMode"}},
		{name: "JoinMode equal", payload: projectServiceCommitteeUpdate{JoinMode: s("open")}, record: map[string]any{"join_mode": "open"}},
		{name: "MailingList case-insensitive", payload: projectServiceCommitteeUpdate{MailingList: s("List@Example.org")}, record: map[string]any{"mailing_list_email": "list@example.org"}},
		{name: "MailingList vs NULL", payload: projectServiceCommitteeUpdate{MailingList: s("list@example.org")}, record: map[string]any{"mailing_list_email": nil}, want: []string{"MailingList"}},

		{name: "partial event, public_enabled absent", payload: projectServiceCommitteeUpdate{Name: s("N")}, record: map[string]any{"mailing_list__c": "N"}, want: []string{"PublicName"}, raw: true},

		{name: "settings fields are never a no-op", payload: projectServiceCommitteeUpdate{BusinessEmailRequired: b(false), MembersCanViewSocialListening: b(false)}, record: map[string]any{}, want: []string{"BusinessEmailRequired", "MembersCanViewSocialListening"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			record := maps.Clone(tt.record)
			if _, ok := record["public_enabled"]; !ok && !tt.raw {
				record["public_enabled"] = nil
			}
			if got := committeePatchDiffs(tt.payload, record); !slices.Equal(got, tt.want) {
				t.Errorf("diffs = %v; want %v", got, tt.want)
			}
		})
	}
}

// TestSyncCommitteeUpdateToV1BulkImportDoesNotRenewWindow verifies that after
// one real PATCH, repeated identical events within the freshness window (one
// per imported member, replica not yet caught up) send no further PATCH.
func TestSyncCommitteeUpdateToV1BulkImportDoesNotRenewWindow(t *testing.T) {
	h := setupSyncTest(t, http.StatusOK, `{}`)
	record := noopCommitteeRecord()
	record["join_mode"] = nil // real drift; the replica keeps it until the WAL catches up
	seedNoopCommitteeRecord(t, h, record)
	for i := range 5 {
		data := noopCommitteeEventData()
		data["total_members"] = float64(12 + i)
		runNoopCommitteeUpdate(t, data)
	}
	if requests := h.recordedRequests(); len(requests) != 1 {
		t.Fatalf("requests = %d; want one PATCH for the import", len(requests))
	}
	// A different payload inside the window still PATCHes.
	changed := noopCommitteeEventData()
	changed["description"] = "Changed"
	runNoopCommitteeUpdate(t, changed)
	if requests := h.recordedRequests(); len(requests) != 2 {
		t.Fatalf("requests = %d; want a second PATCH for a changed payload", len(requests))
	}
}

// TestSyncCommitteeUpdateToV1RetriesAfterFailedPatch verifies a PATCH whose
// request failed is not treated as sent: the redelivery inside the freshness
// window PATCHes again.
func TestSyncCommitteeUpdateToV1RetriesAfterFailedPatch(t *testing.T) {
	h := setupSyncTest(t, http.StatusServiceUnavailable, `{"error":"unavailable"}`)
	record := noopCommitteeRecord()
	record["join_mode"] = nil
	seedNoopCommitteeRecord(t, h, record)
	for range 2 {
		if err := syncCommitteeUpdateToV1(t.Context(), noopCommitteeUID, noopCommitteeProject, noopCommitteeRecordID, noopCommitteeEventData()); err == nil {
			t.Fatal("want an error for a failed PATCH")
		}
	}
	if requests := h.recordedRequests(); len(requests) != 2 {
		t.Fatalf("requests = %d; want the redelivery to PATCH again", len(requests))
	}
}

// TestConfirmV1WriteKeepsNewerAttempt verifies a slow request's confirmation
// cannot overwrite a newer attempt's record.
func TestConfirmV1WriteKeepsNewerAttempt(t *testing.T) {
	h := setupSyncTest(t, http.StatusOK, `{}`)
	older, err := recordV1CommitteeWrite(t.Context(), noopCommitteeUID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := recordV1CommitteeWrite(t.Context(), noopCommitteeUID); err != nil {
		t.Fatal(err)
	}
	confirmV1CommitteeWrite(t.Context(), logger, noopCommitteeUID, older, "hash")
	entry, err := h.store.Get(t.Context(), v1CommitteeWriteKey(noopCommitteeUID))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(entry.Value), ":") {
		t.Errorf("newer unconfirmed record was overwritten: %q", entry.Value)
	}
}

// TestSyncCommitteeUpdateToV1NoopMappedValues verifies the comparison uses
// the values the PATCH actually sends: a resolved parent SFID (15 vs 18
// characters in v1) and a v2 category mapped to its v1 name.
func TestSyncCommitteeUpdateToV1NoopMappedValues(t *testing.T) {
	h := setupSyncTest(t, http.StatusOK, `{}`)
	h.seed(t, "committee.uid.parent-uid", noopCommitteeProject+":a0B000000000002AAA")
	record := noopCommitteeRecord()
	record["committee_id"] = "a0B000000000002"
	record["type__c"] = "Technical Oversight Committee/Technical Advisory Committee"
	seedNoopCommitteeRecord(t, h, record)
	data := noopCommitteeEventData()
	data["parent_uid"] = "parent-uid"
	data["category"] = "Technical Advisory Committee"
	runNoopCommitteeUpdate(t, data)
	assertNoopRequests(t, h, false)
}

// TestSyncCommitteeUpdateToV1PatchesRevertAfterV1Change verifies that a v1
// change processed after a confirmed v2→v1 PATCH invalidates its hash: after
// v2→v1 B and v1→v2 C, a v2 rename back to B inside the freshness window is
// sent, even though its body hashes the same as the confirmed B.
func TestSyncCommitteeUpdateToV1PatchesRevertAfterV1Change(t *testing.T) {
	h := setupSyncTest(t, http.StatusOK, `{}`)
	seedNoopCommitteeRecord(t, h, noopCommitteeRecord()) // v1 at A

	toB := noopCommitteeEventData()
	toB["name"] = "Committee B"
	runNoopCommitteeUpdate(t, toB)
	before, err := h.store.Get(t.Context(), v1CommitteeWriteKey(noopCommitteeUID))
	if err != nil {
		t.Fatal(err)
	}
	tsPart, hash, _ := strings.Cut(string(before.Value), ":")
	if hash == "" {
		t.Fatalf("PATCH to B not confirmed: %q", before.Value)
	}

	// A v1 user renames to C and the v1→v2 handler processes it.
	record := noopCommitteeRecord()
	record["mailing_list__c"] = "Committee C"
	seedNoopCommitteeRecord(t, h, record)
	if err := invalidateV1CommitteeWriteConfirmation(t.Context(), noopCommitteeUID); err != nil {
		t.Fatal(err)
	}
	after, err := h.store.Get(t.Context(), v1CommitteeWriteKey(noopCommitteeUID))
	if err != nil {
		t.Fatal(err)
	}
	if string(after.Value) != tsPart {
		t.Fatalf("invalidated record = %q; want the timestamp %q kept without a hash", after.Value, tsPart)
	}

	runNoopCommitteeUpdate(t, toB) // v2 renames back to B
	if requests := h.recordedRequests(); len(requests) != 2 {
		t.Fatalf("requests = %d; want the rename back to B PATCHed", len(requests))
	}
}

// TestInvalidateV1WriteConfirmation covers the records invalidation leaves
// alone and the in-flight confirmation it defeats.
func TestInvalidateV1WriteConfirmation(t *testing.T) {
	key := v1CommitteeWriteKey(noopCommitteeUID)
	stale := strconv.FormatInt(time.Now().Add(-v1CommitteeWriteFreshness-time.Minute).Unix(), 10) + ":hash"
	for _, value := range []string{stale, "not-a-timestamp:hash"} {
		t.Run("leaves "+value, func(t *testing.T) {
			h := setupSyncTest(t, http.StatusOK, `{}`)
			h.seed(t, key, value)
			if err := invalidateV1CommitteeWriteConfirmation(t.Context(), noopCommitteeUID); err != nil {
				t.Fatal(err)
			}
			entry, err := h.store.Get(t.Context(), key)
			if err != nil || string(entry.Value) != value {
				t.Errorf("record = %q, %v; want %q unchanged", entry.Value, err, value)
			}
		})
	}
	t.Run("absent record", func(t *testing.T) {
		h := setupSyncTest(t, http.StatusOK, `{}`)
		if err := invalidateV1CommitteeWriteConfirmation(t.Context(), noopCommitteeUID); err != nil {
			t.Fatal(err)
		}
		if _, err := h.store.Get(t.Context(), key); !errors.Is(err, ErrKeyNotFound) {
			t.Errorf("record created for an absent key: %v", err)
		}
	})
	t.Run("in-flight confirmation fails", func(t *testing.T) {
		h := setupSyncTest(t, http.StatusOK, `{}`)
		rec, err := recordV1CommitteeWrite(t.Context(), noopCommitteeUID)
		if err != nil {
			t.Fatal(err)
		}
		if err := invalidateV1CommitteeWriteConfirmation(t.Context(), noopCommitteeUID); err != nil {
			t.Fatal(err)
		}
		confirmV1CommitteeWrite(t.Context(), logger, noopCommitteeUID, rec, "hash")
		entry, err := h.store.Get(t.Context(), key)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(entry.Value), ":") {
			t.Errorf("confirmation landed after invalidation: %q", entry.Value)
		}
	})
	t.Run("revision mismatch once then success", func(t *testing.T) {
		h := setupSyncTest(t, http.StatusOK, `{}`)
		ts := strconv.FormatInt(time.Now().Unix(), 10)
		h.seed(t, key, ts+":hash")
		h.store.nextUpdateErr = ErrRevisionMismatch
		if err := invalidateV1CommitteeWriteConfirmation(t.Context(), noopCommitteeUID); err != nil {
			t.Fatal(err)
		}
		entry, err := h.store.Get(t.Context(), key)
		if err != nil || string(entry.Value) != ts {
			t.Errorf("record = %q, %v; want %q", entry.Value, err, ts)
		}
	})
	t.Run("revision mismatch exhausted", func(t *testing.T) {
		h := setupSyncTest(t, http.StatusOK, `{}`)
		h.seed(t, key, strconv.FormatInt(time.Now().Unix(), 10)+":hash")
		mappingStore = alwaysMismatchStore{h.store}
		h.store.updateCalls = 0
		err := invalidateV1CommitteeWriteConfirmation(t.Context(), noopCommitteeUID)
		if !errors.Is(err, ErrRevisionMismatch) {
			t.Errorf("err = %v; want one wrapping ErrRevisionMismatch", err)
		}
		if h.store.updateCalls != invalidateV1WriteConfirmationAttempts {
			t.Errorf("Update calls = %d; want %d", h.store.updateCalls, invalidateV1WriteConfirmationAttempts)
		}
	})
	t.Run("read error", func(t *testing.T) {
		h := setupSyncTest(t, http.StatusOK, `{}`)
		h.store.nextGetErr = errors.New("store unavailable")
		if err := invalidateV1CommitteeWriteConfirmation(t.Context(), noopCommitteeUID); err == nil {
			t.Error("want an error so the v1 event is redelivered")
		}
	})
}

// TestSyncCommitteeUpdateToV1IgnoresSSOGroupName verifies that v2's generated
// sso_group_name is never sent to v1, so a v1 name that differs from it (v1
// generates and owns the column, and may hold a manual override) neither
// makes the update a PATCH nor appears in a PATCH body.
func TestSyncCommitteeUpdateToV1IgnoresSSOGroupName(t *testing.T) {
	t.Run("different v1 name is a no-op", func(t *testing.T) {
		h := setupSyncTest(t, http.StatusOK, `{}`)
		record := noopCommitteeRecord()
		record["sso_group_name"] = "v1-owned-name"
		seedNoopCommitteeRecord(t, h, record)
		runNoopCommitteeUpdate(t, noopCommitteeEventData())
		assertNoopRequests(t, h, false)
	})
	t.Run("real change carries no SSOGroupName", func(t *testing.T) {
		h := setupSyncTest(t, http.StatusOK, `{}`)
		record := noopCommitteeRecord()
		record["sso_group_name"] = "v1-owned-name"
		seedNoopCommitteeRecord(t, h, record)
		data := noopCommitteeEventData()
		data["name"] = "Committee 2"
		runNoopCommitteeUpdate(t, data)
		assertNoopRequests(t, h, true)
		if got, ok := h.recordedRequests()[0].Body["SSOGroupName"]; ok {
			t.Errorf("SSOGroupName = %v sent to v1", got)
		}
	})
}
