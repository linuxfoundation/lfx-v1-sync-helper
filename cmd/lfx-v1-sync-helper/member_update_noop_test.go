// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const (
	noopMemberUID     = "member-uid"
	noopProjectSFID   = "project-sfid"
	noopCommitteeSFID = "a0B000000000001AAA"
	noopContactSFID   = "003000000000001AAA"
	noopRecordSFID    = "a0C000000000001AAA"
)

// noopMemberEventData is a full committee-service member snapshot whose every
// PATCH field matches noopMemberRecord.
func noopMemberEventData(t *testing.T) map[string]any {
	t.Helper()
	return committeeServiceMemberEventData(t,
		`"agency":"Example Agency","country":"US",`+
			`"role":{"name":"Chair","start_date":"2026-01-01","end_date":"2027-12-31"},`+
			`"voting":{"status":"Voting Rep","start_date":"2026-02-01","end_date":"2027-06-30"}`)
}

// noopMemberRecord is the v1-objects platform-community__c record matching
// noopMemberEventData, using the columns project-management's PATCH writes.
func noopMemberRecord() map[string]any {
	return map[string]any{
		"sfid":                  noopRecordSFID,
		"collaboration_name__c": noopCommitteeSFID,
		"contact_name__c":       noopContactSFID,
		"contactemail__c":       "member@example.com",
		"title":                 "Engineer",
		"role__c":               "Chair",
		"start_date__c":         "2026-01-01",
		"end_date__c":           "2027-12-31",
		"status__c":             "Active",
		"appointed_by__c":       "Community",
		"voting_status__c":      "Voting Rep",
		"votind_start_date__c":  "2026-02-01",
		"voting_end_date__c":    "2027-06-30",
		"account__c":            testMemberOrgSFID,
		"agency":                "Example Agency",
		"country":               "US",
	}
}

func seedNoopMemberRecord(t *testing.T, h *syncTestHarness, record map[string]any) {
	t.Helper()
	raw, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	h.v1.data[v1CommitteeMemberObjectKeyPrefix+noopRecordSFID] = raw
	h.v1.rev[v1CommitteeMemberObjectKeyPrefix+noopRecordSFID] = 1
}

func runNoopMemberUpdate(t *testing.T, _ *syncTestHarness, data map[string]any) {
	t.Helper()
	if err := syncCommitteeMemberUpdateToV1(t.Context(), noopMemberUID, noopProjectSFID, noopCommitteeSFID, noopContactSFID, "", data); err != nil {
		t.Fatalf("syncCommitteeMemberUpdateToV1: %v", err)
	}
}

func assertNoopRequests(t *testing.T, h *syncTestHarness, wantPatch bool) {
	t.Helper()
	requests := h.recordedRequests()
	if !wantPatch {
		if len(requests) != 0 {
			t.Fatalf("requests = %+v; want no v1 request", requests)
		}
		return
	}
	if len(requests) != 1 || requests[0].Method != http.MethodPatch {
		t.Fatalf("requests = %+v; want one PATCH", requests)
	}
}

// TestSyncCommitteeMemberUpdateToV1SkipsNoopPatch verifies that a v2 member
// update whose PATCH fields already match the v1 record sends no request
// (e.g. committee-service#300 re-index events), and that any real difference
// is still PATCHed.
func TestSyncCommitteeMemberUpdateToV1SkipsNoopPatch(t *testing.T) {
	tests := []struct {
		name      string
		event     func(map[string]any)
		record    func(map[string]any)
		wantPatch bool
	}{
		{name: "all fields equal", wantPatch: false},
		{
			name:   "email differs only in case and whitespace",
			record: func(r map[string]any) { r["contactemail__c"] = " Member@Example.COM " },
		},
		{
			name: "same dates in other formats",
			record: func(r map[string]any) {
				r["start_date__c"] = "2026-01-01T00:00:00.000Z"
				r["voting_end_date__c"] = "2027-06-30 00:00:00"
			},
		},
		{
			name:   "15-char v1 account SFID equals 18-char org ID",
			record: func(r map[string]any) { r["account__c"] = testMemberOrgSFID[:15] },
		},
		{
			// organization-service ids ("lf" + 16 random chars) have no
			// Salesforce checksum; v1 and v2 both hold the id as minted.
			name:   "organization-service lf org id equal on both sides",
			record: func(r map[string]any) { r["account__c"] = testLFOrgID },
			event:  func(d map[string]any) { d["organization"].(map[string]any)["id"] = testLFOrgID },
		},
		{
			name:      "organization-service lf org id differs",
			record:    func(r map[string]any) { r["account__c"] = "lfZyXwVuTsRqPoNmLk" },
			event:     func(d map[string]any) { d["organization"].(map[string]any)["id"] = testLFOrgID },
			wantPatch: true,
		},
		{
			name:   "legacy voting_start_date__c column",
			record: func(r map[string]any) { delete(r, "votind_start_date__c"); r["voting_start_date__c"] = "2026-02-01" },
		},
		{name: "email differs", record: func(r map[string]any) { r["contactemail__c"] = "other@example.com" }, wantPatch: true},
		{name: "job title differs", record: func(r map[string]any) { r["title"] = "Manager" }, wantPatch: true},
		{name: "role differs", record: func(r map[string]any) { r["role__c"] = "Vice Chair" }, wantPatch: true},
		{name: "role start date differs", record: func(r map[string]any) { r["start_date__c"] = "2025-01-01" }, wantPatch: true},
		{name: "role end date cleared in v2", event: func(d map[string]any) { delete(d["role"].(map[string]any), "end_date") }, wantPatch: true},
		{name: "status differs", record: func(r map[string]any) { r["status__c"] = "Inactive" }, wantPatch: true},
		{name: "appointed_by differs", record: func(r map[string]any) { r["appointed_by__c"] = "Board" }, wantPatch: true},
		{name: "agency differs", record: func(r map[string]any) { r["agency"] = "Other Agency" }, wantPatch: true},
		{name: "country differs", record: func(r map[string]any) { r["country"] = "CA" }, wantPatch: true},
		{name: "voting status differs", record: func(r map[string]any) { r["voting_status__c"] = "Observer" }, wantPatch: true},
		{name: "voting start date differs", record: func(r map[string]any) { r["votind_start_date__c"] = nil }, wantPatch: true},
		{name: "voting end date differs", record: func(r map[string]any) { r["voting_end_date__c"] = "2028-06-30" }, wantPatch: true},
		{name: "org differs", record: func(r map[string]any) { r["account__c"] = "001000000000002AAA" }, wantPatch: true},
		{name: "v1 column absent cannot be verified", record: func(r map[string]any) { delete(r, "agency") }, wantPatch: true},
		{name: "v1 column has unexpected type", record: func(r map[string]any) { r["title"] = 42.0 }, wantPatch: true},
		{name: "unparseable v1 date", record: func(r map[string]any) { r["end_date__c"] = "not-a-date" }, wantPatch: true},
		{name: "record belongs to another committee", record: func(r map[string]any) { r["collaboration_name__c"] = "a0B000000000002AAA" }, wantPatch: true},
		{name: "record belongs to another contact", record: func(r map[string]any) { r["contact_name__c"] = "003000000000002AAA" }, wantPatch: true},
		{name: "soft-deleted v1 record", record: func(r map[string]any) { r["_sdc_deleted_at"] = "2026-01-01T00:00:00Z" }, wantPatch: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := setupSyncTest(t, http.StatusOK, `{}`)
			h.seed(t, committeeMemberRecordSFIDKey(noopMemberUID), noopRecordSFID)
			record := noopMemberRecord()
			if tt.record != nil {
				tt.record(record)
			}
			seedNoopMemberRecord(t, h, record)
			data := noopMemberEventData(t)
			if tt.event != nil {
				tt.event(data)
			}
			runNoopMemberUpdate(t, h, data)
			assertNoopRequests(t, h, tt.wantPatch)
		})
	}
}

// TestSyncCommitteeMemberUpdateToV1SparseTwinOrganization covers a v1
// member whose account__c is a sparse account and whose v2 organization is
// the B2B-backed account lookupV1MemberOrg replaced it with: the
// organization is left out of the PATCH, so a re-index does not PATCH and a
// real change does not rewrite the v1 account.
func TestSyncCommitteeMemberUpdateToV1SparseTwinOrganization(t *testing.T) {
	const sparseID = "lfSparse0000000009"
	tests := []struct {
		name      string
		resolved  string // the id lookupV1MemberOrg returns for sparseID
		lookupErr error
		record    func(map[string]any)
		wantPatch bool
		wantOrg   bool // OrganizationID in the PATCH body
	}{
		{name: "replacement equals the v2 organization", resolved: testMemberOrgSFID},
		{name: "real change keeps the v1 account", resolved: testMemberOrgSFID, record: func(r map[string]any) { r["title"] = "Manager" }, wantPatch: true},
		{name: "replacement is another account", resolved: "001000000000002AAA", wantPatch: true, wantOrg: true},
		{name: "sparse account not replaced", resolved: sparseID, wantPatch: true, wantOrg: true},
		{name: "lookup error sends the organization", lookupErr: errors.New("connection refused"), wantPatch: true, wantOrg: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := setupSyncTest(t, http.StatusOK, `{}`)
			lookupV1MemberOrgFn = func(_ context.Context, sfid string) (*V1Organization, error) {
				if sfid != sparseID {
					t.Errorf("member org lookup for %q, want %q", sfid, sparseID)
				}
				if tt.lookupErr != nil {
					return nil, tt.lookupErr
				}
				return &V1Organization{ID: tt.resolved, Name: "Example Org"}, nil
			}
			h.seed(t, committeeMemberRecordSFIDKey(noopMemberUID), noopRecordSFID)
			record := noopMemberRecord()
			record["account__c"] = sparseID
			if tt.record != nil {
				tt.record(record)
			}
			seedNoopMemberRecord(t, h, record)
			runNoopMemberUpdate(t, h, noopMemberEventData(t))
			assertNoopRequests(t, h, tt.wantPatch)
			if tt.wantPatch {
				_, hasOrg := h.recordedRequests()[0].Body["OrganizationID"]
				if hasOrg != tt.wantOrg {
					t.Fatalf("PATCH body has OrganizationID = %v, want %v: %+v", hasOrg, tt.wantOrg, h.recordedRequests()[0].Body)
				}
			}
		})
	}
}

// TestSyncCommitteeMemberUpdateToV1NoopVoting covers the voting status
// equivalences: a v2 member with no voting status (sent as v1NoVotingStatus)
// equals a v1 "", "None", null or "Observer", while an explicit v2 "Observer"
// equals only a v1 "Observer".
func TestSyncCommitteeMemberUpdateToV1NoopVoting(t *testing.T) {
	tests := []struct {
		name      string
		v2Voting  any
		v1Status  any
		wantPatch bool
	}{
		{"v2 empty vs v1 empty", map[string]any{"status": ""}, "", false},
		{"v2 empty vs v1 None", map[string]any{"status": ""}, "None", false},
		{"v2 empty vs v1 Observer", map[string]any{"status": ""}, "Observer", false},
		{"v2 empty vs v1 null", map[string]any{"status": ""}, nil, false},
		{"v2 None vs v1 empty", map[string]any{"status": "None"}, "", false},
		{"v2 None vs v1 Observer", map[string]any{"status": "None"}, "Observer", false},
		{"v2 null voting vs v1 None", nil, "None", false},
		{"v2 Observer vs v1 observer", map[string]any{"status": "Observer"}, "observer", false},
		// An explicit v2 Observer is a real status, unlike an unset one, so
		// it is written over a v1 empty/None (as classifyVotingReconcile).
		{"v2 Observer vs v1 empty", map[string]any{"status": "Observer"}, "", true},
		{"v2 Observer vs v1 None", map[string]any{"status": "Observer"}, "None", true},
		{"v2 Observer vs v1 null", map[string]any{"status": "Observer"}, nil, true},
		{"v2 Voting Rep vs v1 Observer", map[string]any{"status": "Voting Rep"}, "Observer", true},
		{"v2 Voting Rep vs v1 None", map[string]any{"status": "Voting Rep"}, "None", true},
		{"v2 empty vs v1 Voting Rep", map[string]any{"status": ""}, "Voting Rep", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := setupSyncTest(t, http.StatusOK, `{}`)
			h.seed(t, committeeMemberRecordSFIDKey(noopMemberUID), noopRecordSFID)
			record := noopMemberRecord()
			record["voting_status__c"] = tt.v1Status
			record["votind_start_date__c"] = nil
			record["voting_end_date__c"] = ""
			seedNoopMemberRecord(t, h, record)
			data := noopMemberEventData(t)
			data["voting"] = tt.v2Voting
			runNoopMemberUpdate(t, h, data)
			assertNoopRequests(t, h, tt.wantPatch)
		})
	}
}

// TestSyncCommitteeMemberUpdateToV1NoopOmittedFields verifies that fields the
// PATCH omits are not compared, so v1 values the event does not carry never
// force a PATCH.
func TestSyncCommitteeMemberUpdateToV1NoopOmittedFields(t *testing.T) {
	t.Run("absent voting and role keys", func(t *testing.T) {
		h := setupSyncTest(t, http.StatusOK, `{}`)
		h.seed(t, committeeMemberRecordSFIDKey(noopMemberUID), noopRecordSFID)
		record := noopMemberRecord()
		record["voting_status__c"] = "Alternate Voting Rep"
		record["voting_end_date__c"] = "2030-01-01"
		record["start_date__c"] = "2020-01-01"
		seedNoopMemberRecord(t, h, record)
		data := noopMemberEventData(t)
		delete(data, "voting")
		data["role"] = "Chair" // legacy string role: no role dates sent
		runNoopMemberUpdate(t, h, data)
		assertNoopRequests(t, h, false)
	})
	t.Run("sparse event", func(t *testing.T) {
		h := setupSyncTest(t, http.StatusOK, `{}`)
		h.seed(t, committeeMemberRecordSFIDKey(noopMemberUID), noopRecordSFID)
		record := noopMemberRecord()
		record["contactemail__c"] = "someone-else@example.com"
		delete(record, "agency")
		seedNoopMemberRecord(t, h, record)
		runNoopMemberUpdate(t, h, map[string]any{"job_title": "Engineer"})
		assertNoopRequests(t, h, false)
	})
	t.Run("empty v2 role name equals empty v1 role", func(t *testing.T) {
		h := setupSyncTest(t, http.StatusOK, `{}`)
		h.seed(t, committeeMemberRecordSFIDKey(noopMemberUID), noopRecordSFID)
		record := noopMemberRecord()
		record["role__c"] = ""
		record["start_date__c"] = nil
		record["end_date__c"] = nil
		seedNoopMemberRecord(t, h, record)
		runNoopMemberUpdate(t, h, map[string]any{"role": map[string]any{"name": ""}})
		assertNoopRequests(t, h, false)
	})
}

// errGetKV is a v1-objects KV whose Get always fails.
type errGetKV struct{ jetstream.KeyValue }

func (errGetKV) Get(context.Context, string) (jetstream.KeyValueEntry, error) {
	return nil, errors.New("nats: timeout")
}

// TestSyncCommitteeMemberUpdateToV1NoopFallback verifies that the update is
// PATCHed as before whenever the v1 record cannot be read, and that a record
// SFID from the reverse mapping is used when the companion key is absent.
func TestSyncCommitteeMemberUpdateToV1NoopFallback(t *testing.T) {
	t.Run("v1 record missing", func(t *testing.T) {
		h := setupSyncTest(t, http.StatusOK, `{}`)
		h.seed(t, committeeMemberRecordSFIDKey(noopMemberUID), noopRecordSFID)
		runNoopMemberUpdate(t, h, noopMemberEventData(t))
		assertNoopRequests(t, h, true)
	})
	t.Run("v1 KV error", func(t *testing.T) {
		h := setupSyncTest(t, http.StatusOK, `{}`)
		h.seed(t, committeeMemberRecordSFIDKey(noopMemberUID), noopRecordSFID)
		seedNoopMemberRecord(t, h, noopMemberRecord())
		v1KV = errGetKV{}
		runNoopMemberUpdate(t, h, noopMemberEventData(t))
		assertNoopRequests(t, h, true)
	})
	t.Run("undecodable v1 record", func(t *testing.T) {
		h := setupSyncTest(t, http.StatusOK, `{}`)
		h.seed(t, committeeMemberRecordSFIDKey(noopMemberUID), noopRecordSFID)
		h.v1.data[v1CommitteeMemberObjectKeyPrefix+noopRecordSFID] = []byte{0xc1}
		runNoopMemberUpdate(t, h, noopMemberEventData(t))
		assertNoopRequests(t, h, true)
	})
	t.Run("no record SFID mapping", func(t *testing.T) {
		h := setupSyncTest(t, http.StatusOK, `{}`)
		seedNoopMemberRecord(t, h, noopMemberRecord())
		runNoopMemberUpdate(t, h, noopMemberEventData(t))
		assertNoopRequests(t, h, true)
	})
	t.Run("tombstoned record SFID mapping", func(t *testing.T) {
		h := setupSyncTest(t, http.StatusOK, `{}`)
		h.seed(t, committeeMemberRecordSFIDKey(noopMemberUID), string(tombstoneMarker))
		seedNoopMemberRecord(t, h, noopMemberRecord())
		runNoopMemberUpdate(t, h, noopMemberEventData(t))
		assertNoopRequests(t, h, true)
	})
	t.Run("record SFID from legacy reverse mapping", func(t *testing.T) {
		h := setupSyncTest(t, http.StatusOK, `{}`)
		seedNoopMemberRecord(t, h, noopMemberRecord())
		// Legacy reverse mappings carry the record SFID; the dispatcher
		// resolves the contact SFID for the PATCH path id
		// (lfx-self-serve-ops#2153) and passes the record SFID along.
		if err := syncCommitteeMemberUpdateToV1(t.Context(), noopMemberUID, noopProjectSFID, noopCommitteeSFID, noopContactSFID, noopRecordSFID, noopMemberEventData(t)); err != nil {
			t.Fatalf("syncCommitteeMemberUpdateToV1: %v", err)
		}
		assertNoopRequests(t, h, false)
	})
	t.Run("pending v1_to_v2 marker still suppresses the echo", func(t *testing.T) {
		h := setupSyncTest(t, http.StatusOK, `{}`)
		h.seed(t, committeeMemberRecordSFIDKey(noopMemberUID), noopRecordSFID)
		record := noopMemberRecord()
		record["title"] = "Manager"
		seedNoopMemberRecord(t, h, record)
		writePendingMarker(t.Context(), markerV1ToV2, markerOpUpdate, markerResourceCommitteeMember, noopMemberUID)
		runNoopMemberUpdate(t, h, noopMemberEventData(t))
		assertNoopRequests(t, h, false)
		key := pendingMarkerKey(markerV1ToV2, markerOpUpdate, markerResourceCommitteeMember, noopMemberUID)
		if _, err := h.store.Get(t.Context(), key); !errors.Is(err, ErrKeyNotFound) {
			t.Errorf("echo marker not deleted: %v", err)
		}
	})
}

// TestCommitteeMemberPatchDiffs checks the per-field comparison directly,
// including that an empty payload reports no differences.
func TestCommitteeMemberPatchDiffs(t *testing.T) {
	if diffs := committeeMemberPatchDiffs(projectServiceCommitteeMemberUpdate{}, map[string]any{}, false); len(diffs) != 0 {
		t.Errorf("empty payload diffs = %v; want none", diffs)
	}
	record := noopMemberRecord()
	start, end := "2026-01-01", ""
	p := projectServiceCommitteeMemberUpdate{Title: "Manager", RoleStartDate: &start, RoleEndDate: &end}
	got := committeeMemberPatchDiffs(p, maps.Clone(record), false)
	want := []string{"Title", "RoleEndDate"}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Errorf("diffs = %v; want %v", got, want)
	}
}

// TestCommitteeMemberPatchDiffsAppointedBy checks that AppointedBy uses the
// same None/empty rule as Role (lfx-self-serve-ops#2154): v1→v2 maps an
// empty appointed_by__c to "None", which must not PATCH back over a v1 null
// or "", while a real change to or from "None" still PATCHes.
func TestCommitteeMemberPatchDiffsAppointedBy(t *testing.T) {
	tests := []struct {
		name     string
		want     string
		v1       any
		wantDiff bool
	}{
		{name: "None vs NULL", want: "None", v1: nil},
		{name: "None vs empty", want: "None", v1: ""},
		{name: "none (case) vs empty", want: "none", v1: ""},
		{name: "None vs None", want: "None", v1: "None"},
		{name: "None vs a value", want: "None", v1: "Vote of Governing Board", wantDiff: true},
		{name: "value vs empty", want: "Community", v1: "", wantDiff: true},
		{name: "value vs NULL", want: "Community", v1: nil, wantDiff: true},
		{name: "value vs None", want: "Community", v1: "None", wantDiff: true},
		{name: "value equal", want: "Community", v1: "Community"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			diffs := committeeMemberPatchDiffs(projectServiceCommitteeMemberUpdate{AppointedBy: tt.want}, map[string]any{"appointed_by__c": tt.v1}, false)
			if got := len(diffs) > 0; got != tt.wantDiff {
				t.Errorf("diffs = %v; want diff %v", diffs, tt.wantDiff)
			}
		})
	}
}

// TestSyncCommitteeMemberUpdateToV1NoopAppointedByNone verifies the
// imported-member case end to end: v2 appointed_by "None" with a v1 null
// sends no PATCH.
func TestSyncCommitteeMemberUpdateToV1NoopAppointedByNone(t *testing.T) {
	h := setupSyncTest(t, http.StatusOK, `{}`)
	h.seed(t, committeeMemberRecordSFIDKey(noopMemberUID), noopRecordSFID)
	record := noopMemberRecord()
	record["appointed_by__c"] = nil
	seedNoopMemberRecord(t, h, record)
	data := noopMemberEventData(t)
	data["appointed_by"] = "None"
	runNoopMemberUpdate(t, h, data)
	assertNoopRequests(t, h, false)
}

// TestSyncCommitteeMemberUpdateToV1NoopAfterRecentWrite verifies the no-op
// check is bypassed while an earlier PATCH may not be replicated: an A→B→A
// edit with the v1-objects replica still at A must PATCH v1 back to A.
func TestSyncCommitteeMemberUpdateToV1NoopAfterRecentWrite(t *testing.T) {
	h := setupSyncTest(t, http.StatusOK, `{}`)
	h.seed(t, committeeMemberRecordSFIDKey(noopMemberUID), noopRecordSFID)
	seedNoopMemberRecord(t, h, noopMemberRecord()) // replica held at A

	toB := noopMemberEventData(t)
	toB["job_title"] = "Manager"
	runNoopMemberUpdate(t, h, toB)
	if _, err := h.store.Get(t.Context(), v1CommitteeMemberWriteKey(noopMemberUID)); err != nil {
		t.Fatalf("PATCH to B not recorded: %v", err)
	}
	runNoopMemberUpdate(t, h, noopMemberEventData(t)) // back to A

	requests := h.recordedRequests()
	if len(requests) != 2 || requests[0].Method != http.MethodPatch || requests[1].Method != http.MethodPatch {
		t.Fatalf("requests = %+v; want two PATCHes", requests)
	}
}

// TestSyncCommitteeMemberUpdateToV1SparseTwinAfterRecentWrite verifies that
// a recent PATCH, which bypasses the no-op check, does not also bypass the
// sparse-twin drop: the organization is still left out of the next PATCH,
// using the record read from the v1 platform database.
func TestSyncCommitteeMemberUpdateToV1SparseTwinAfterRecentWrite(t *testing.T) {
	const sparseID = "lfSparse0000000009"
	tests := []struct {
		name    string
		dbErr   error
		dbRow   func(map[string]any)
		missing bool
		wantOrg bool
	}{
		{name: "database holds the sparse account"},
		{name: "database read error keeps the organization", dbErr: errors.New("connection refused"), wantOrg: true},
		{name: "record missing keeps the organization", missing: true, wantOrg: true},
		{name: "record of another committee keeps the organization", dbRow: func(r map[string]any) { r["collaboration_name__c"] = "a0B000000000002AAA" }, wantOrg: true},
		{name: "database account already changed keeps the organization", dbRow: func(r map[string]any) { r["account__c"] = "001000000000002AAA" }, wantOrg: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := setupSyncTest(t, http.StatusOK, `{}`)
			lookupV1MemberOrgFn = func(_ context.Context, sfid string) (*V1Organization, error) {
				if sfid == sparseID {
					return &V1Organization{ID: testMemberOrgSFID, Name: "Example Org"}, nil
				}
				return &V1Organization{ID: sfid, Name: "Other Org"}, nil
			}
			readV1CommitteeMemberRecordFn = func(_ context.Context, recordSFID string) (map[string]any, error) {
				if recordSFID != noopRecordSFID {
					t.Errorf("database read of record %q, want %q", recordSFID, noopRecordSFID)
				}
				if tt.dbErr != nil || tt.missing {
					return nil, tt.dbErr
				}
				row := map[string]any{
					"sfid":                  noopRecordSFID,
					"collaboration_name__c": noopCommitteeSFID,
					"contact_name__c":       noopContactSFID,
					"account__c":            sparseID,
				}
				if tt.dbRow != nil {
					tt.dbRow(row)
				}
				return row, nil
			}
			h.seed(t, committeeMemberRecordSFIDKey(noopMemberUID), noopRecordSFID)
			record := noopMemberRecord()
			record["account__c"] = sparseID
			seedNoopMemberRecord(t, h, record)
			if err := recordV1CommitteeMemberWrite(t.Context(), noopMemberUID); err != nil {
				t.Fatal(err)
			}

			runNoopMemberUpdate(t, h, noopMemberEventData(t))
			assertNoopRequests(t, h, true)
			_, hasOrg := h.recordedRequests()[0].Body["OrganizationID"]
			if hasOrg != tt.wantOrg {
				t.Fatalf("PATCH body has OrganizationID = %v, want %v: %+v", hasOrg, tt.wantOrg, h.recordedRequests()[0].Body)
			}
		})
	}
}

// TestSyncCommitteeMemberUpdateToV1MirroredSparseOrganization is the round
// trip of a member whose v1 account is a sparse account with no same-name
// B2B twin: v1→v2 sends its own id, name and website, committee-service
// clears the id, and a later v2 re-index carries only the name and website.
// The domain search for that website picks another company's B2B-backed
// account, which must not be PATCHed into v1.
func TestSyncCommitteeMemberUpdateToV1MirroredSparseOrganization(t *testing.T) {
	sparse := sparseAccount(withWebsite(testAccountRow(sparseOrgID1, "Example Org", "", accountLive), "https://example.com"))
	other := withWebsite(testAccountRow(b2bOrgID1, "Victim Corp", "", accountLive), "https://example.com")
	elsewhere := withWebsite(testAccountRow(b2bOrgID2, "Example Org", "", accountLive), "https://other.example")
	rows := map[string]*accountRow{sparseOrgID1: sparse, b2bOrgID1: other, b2bOrgID2: elsewhere}

	tests := []struct {
		name          string
		v2ID, v2Name  string
		v2Website     string // "" uses the website v1→v2 sent
		lookupErr     bool
		recent        bool // an earlier PATCH is recent: the record is read from the database
		record        func(map[string]any)
		wantPatch     bool
		wantOrg       string // OrganizationID in the PATCH body, "" for none
		wantResolveTo string
	}{
		{name: "re-index of the mirrored account sends nothing", wantResolveTo: b2bOrgID1},
		{name: "real change leaves the v1 account", record: func(r map[string]any) { r["title"] = "Manager" }, wantPatch: true, wantResolveTo: b2bOrgID1},
		{name: "recent write still leaves the v1 account", recent: true, wantPatch: true, wantResolveTo: b2bOrgID1},
		{name: "v2 name differs", v2Name: "Other Org", wantPatch: true, wantOrg: b2bOrgID1, wantResolveTo: b2bOrgID1},
		{name: "v2 website differs", v2Website: "https://other.example", wantPatch: true, wantOrg: b2bOrgID2, wantResolveTo: b2bOrgID2},
		{name: "event carries an id", v2ID: b2bOrgID1, wantPatch: true, wantOrg: b2bOrgID1, wantResolveTo: b2bOrgID1},
		{name: "account lookup error", lookupErr: true, wantPatch: true, wantOrg: b2bOrgID1, wantResolveTo: b2bOrgID1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := setupSyncTest(t, http.StatusOK, `{}`)
			lookupV1MemberOrgFn = lookupV1MemberOrg
			lookupB2CAccountBySFIDFn = func(_ context.Context, sfid string) (*accountRow, error) {
				return rows[sfid], nil
			}
			stubDomainCandidates(t, func(_ context.Context, domain string, _ []string) ([]accountRow, error) {
				switch domain {
				case "example.com":
					return []accountRow{*sparse, *other}, nil
				case "other.example":
					return []accountRow{*elsewhere}, nil
				}
				return nil, nil
			})

			// v1→v2: no same-name twin, so the sparse account's own id,
			// name and website are sent; committee-service clears the id.
			v2Payload, err := mapV1DataToCommitteeMemberUpdatePayload(t.Context(), "cmt-uid", noopMemberUID, map[string]any{"account__c": sparseOrgID1})
			if err != nil || v2Payload.Organization == nil || v2Payload.Organization.ID == nil || *v2Payload.Organization.ID != sparseOrgID1 ||
				v2Payload.Organization.Name == nil || v2Payload.Organization.Website == nil {
				t.Fatalf("v1→v2 organization = %+v, %v; want the sparse account", v2Payload, err)
			}
			org := map[string]any{"name": *v2Payload.Organization.Name, "website": *v2Payload.Organization.Website}
			if tt.v2Name != "" {
				org["name"] = tt.v2Name
			}
			if tt.v2Website != "" {
				org["website"] = tt.v2Website
			}
			if tt.v2ID != "" {
				org["id"] = tt.v2ID
			}
			data := noopMemberEventData(t)
			data["organization"] = org
			if got, err := resolveOrgIDFromEventData(t.Context(), data); err != nil || got != tt.wantResolveTo {
				t.Fatalf("v2 organization resolves to %q, %v; want %q", got, err, tt.wantResolveTo)
			}
			if tt.lookupErr {
				lookupB2CAccountBySFIDFn = func(context.Context, string) (*accountRow, error) {
					return nil, errors.New("connection refused")
				}
			}

			h.seed(t, committeeMemberRecordSFIDKey(noopMemberUID), noopRecordSFID)
			record := noopMemberRecord()
			record["account__c"] = sparseOrgID1
			if tt.record != nil {
				tt.record(record)
			}
			seedNoopMemberRecord(t, h, record)
			if tt.recent {
				readV1CommitteeMemberRecordFn = func(context.Context, string) (map[string]any, error) { return record, nil }
				if err := recordV1CommitteeMemberWrite(t.Context(), noopMemberUID); err != nil {
					t.Fatal(err)
				}
			}
			runNoopMemberUpdate(t, h, data)
			assertNoopRequests(t, h, tt.wantPatch)
			if tt.wantPatch {
				gotOrg, _ := h.recordedRequests()[0].Body["OrganizationID"].(string)
				if gotOrg != tt.wantOrg {
					t.Fatalf("PATCH OrganizationID = %q, want %q: %+v", gotOrg, tt.wantOrg, h.recordedRequests()[0].Body)
				}
			}
		})
	}
}

// TestRecentV1CommitteeMemberWrite covers the freshness window of the
// recorded member write and its fail-closed cases.
func TestRecentV1CommitteeMemberWrite(t *testing.T) {
	now := time.Now()
	tests := []struct {
		name  string
		value string
		want  bool
	}{
		{"fresh write", strconv.FormatInt(now.Unix(), 10), true},
		{"write at the freshness edge", strconv.FormatInt(now.Add(-v1MemberWriteFreshness+5*time.Second).Unix(), 10), true},
		{"stale write", strconv.FormatInt(now.Add(-v1MemberWriteFreshness-time.Minute).Unix(), 10), false},
		{"unparseable write", "not-a-timestamp", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := setupSyncTest(t, http.StatusOK, `{}`)
			h.seed(t, v1CommitteeMemberWriteKey(noopMemberUID), tt.value)
			if got := recentV1CommitteeMemberWrite(t.Context(), logger, noopMemberUID); got != tt.want {
				t.Errorf("recentV1CommitteeMemberWrite = %v; want %v", got, tt.want)
			}
		})
	}
	t.Run("no write recorded", func(t *testing.T) {
		setupSyncTest(t, http.StatusOK, `{}`)
		if recentV1CommitteeMemberWrite(t.Context(), logger, noopMemberUID) {
			t.Error("want false with no recorded write")
		}
	})
	t.Run("store read error", func(t *testing.T) {
		h := setupSyncTest(t, http.StatusOK, `{}`)
		h.store.nextGetErr = errors.New("store unavailable")
		if !recentV1CommitteeMemberWrite(t.Context(), logger, noopMemberUID) {
			t.Error("want true (send PATCH) when the write record cannot be read")
		}
	})
	t.Run("record failure sends no PATCH", func(t *testing.T) {
		h := setupSyncTest(t, http.StatusOK, `{}`)
		h.seed(t, committeeMemberRecordSFIDKey(noopMemberUID), noopRecordSFID)
		record := noopMemberRecord()
		record["title"] = "Manager"
		seedNoopMemberRecord(t, h, record)
		h.store.nextPutErr = errors.New("store unavailable")
		if err := syncCommitteeMemberUpdateToV1(t.Context(), noopMemberUID, noopProjectSFID, noopCommitteeSFID, noopContactSFID, "", noopMemberEventData(t)); err == nil {
			t.Fatal("want an error so the event is retried")
		}
		assertNoopRequests(t, h, false)
	})
	t.Run("stale write lets a no-op skip", func(t *testing.T) {
		h := setupSyncTest(t, http.StatusOK, `{}`)
		h.seed(t, committeeMemberRecordSFIDKey(noopMemberUID), noopRecordSFID)
		h.seed(t, v1CommitteeMemberWriteKey(noopMemberUID), strconv.FormatInt(now.Add(-v1MemberWriteFreshness-time.Minute).Unix(), 10))
		seedNoopMemberRecord(t, h, noopMemberRecord())
		runNoopMemberUpdate(t, h, noopMemberEventData(t))
		assertNoopRequests(t, h, false)
	})
}
