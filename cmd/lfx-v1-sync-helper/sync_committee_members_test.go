// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/linuxfoundation/lfx-v1-sync-helper/internal/sfid"
	committeeservice "github.com/linuxfoundation/lfx-v2-committee-service/gen/committee_service"
)

const (
	syncMembersCommitteeUID  = "00000000-0000-4000-8000-0000000000c1"
	syncMembersOtherCommUID  = "00000000-0000-4000-8000-0000000000c2"
	syncMembersMemberUID     = "00000000-0000-4000-8000-0000000000e1"
	syncMembersOtherMember   = "00000000-0000-4000-8000-0000000000e2"
	syncMembersProjectSFID   = "a0A000000000001AAA"
	syncMembersCommitteeSFID = "a0B000000000001AAA"
	syncMembersContactSFID   = "003000000000001AAA"
	syncMembersRecordSFID    = "a0C000000000001AAA"
	syncMembersEmail         = "first.last@example.com"
)

var syncMembersMemberPath = "/project-service/v2/projects/" + syncMembersProjectSFID + "/committees/" + syncMembersCommitteeSFID + "/members"

func TestParseSyncCommitteeMemberTargets(t *testing.T) {
	pair := syncMembersCommitteeUID + ":" + syncMembersMemberUID
	other := syncMembersCommitteeUID + ":" + syncMembersOtherMember
	tests := []struct {
		name     string
		flag     string
		file     string
		want     []committeeMemberTarget
		wantDups int
		wantErr  string
	}{
		{name: "flag pairs", flag: pair + ", " + other + ",",
			want: []committeeMemberTarget{{syncMembersCommitteeUID, syncMembersMemberUID}, {syncMembersCommitteeUID, syncMembersOtherMember}}},
		{name: "file pairs with comments and blank lines", file: "# header\n\n  " + pair + "  \n# " + other + "\n",
			want: []committeeMemberTarget{{syncMembersCommitteeUID, syncMembersMemberUID}}},
		{name: "jsonl with extra keys", file: `{"committee_uid":"` + syncMembersCommitteeUID + `","member_uid":"` + syncMembersOtherMember + `","action":"create","email":"first.last@example.com"}` + "\n",
			want: []committeeMemberTarget{{syncMembersCommitteeUID, syncMembersOtherMember}}},
		{name: "duplicates across flag and file", flag: pair + "," + pair, file: pair + "\n" + `{"committee_uid":"` + syncMembersCommitteeUID + `","member_uid":"` + syncMembersMemberUID + `"}` + "\n" + other,
			want: []committeeMemberTarget{{syncMembersCommitteeUID, syncMembersMemberUID}, {syncMembersCommitteeUID, syncMembersOtherMember}}, wantDups: 3},
		{name: "uppercase uid", flag: strings.ToUpper(syncMembersCommitteeUID) + ":" + syncMembersMemberUID, wantErr: "canonical lowercase UUIDs"},
		{name: "salesforce id instead of uid", flag: syncMembersCommitteeUID + ":" + syncMembersContactSFID, wantErr: "canonical lowercase UUIDs"},
		{name: "missing member", flag: syncMembersCommitteeUID, wantErr: "want committee_uid:member_uid"},
		{name: "three parts", file: pair + ":" + syncMembersOtherMember, wantErr: "line 1: want committee_uid:member_uid"},
		{name: "bad uid in file", file: "# ok\n" + syncMembersCommitteeUID + ":not-a-uuid", wantErr: "line 2: committee_uid and member_uid"},
		{name: "bad json", file: `{"committee_uid":`, wantErr: "invalid JSON object"},
		{name: "json missing key", file: `{"committee_uid":"` + syncMembersCommitteeUID + `"}`, wantErr: "string committee_uid and member_uid"},
		{name: "json non-string", file: `{"committee_uid":"` + syncMembersCommitteeUID + `","member_uid":1}`, wantErr: "string committee_uid and member_uid"},
		{name: "empty input", flag: " , ", file: "# nothing\n", wantErr: "no committee members to sync"},
		{name: "empty member side", flag: syncMembersCommitteeUID + ":", wantErr: "entry 1: committee_uid and member_uid must both be set"},
		{name: "empty committee side", file: " : " + syncMembersMemberUID, wantErr: "line 1: committee_uid and member_uid must both be set"},
		{name: "json empty member", file: `{"committee_uid":"` + syncMembersCommitteeUID + `","member_uid":""}`, wantErr: "committee_uid and member_uid must both be set"},
		{name: "utf-8 bom", file: "\ufeff" + pair + "\n",
			want: []committeeMemberTarget{{syncMembersCommitteeUID, syncMembersMemberUID}}},
		{name: "utf-8 bom before jsonl", file: "\ufeff" + `{"committee_uid":"` + syncMembersCommitteeUID + `","member_uid":"` + syncMembersMemberUID + `"}`,
			want: []committeeMemberTarget{{syncMembersCommitteeUID, syncMembersMemberUID}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var file *strings.Reader
			if tt.file != "" {
				file = strings.NewReader(tt.file)
			}
			var got committeeMemberTargets
			var err error
			if file != nil {
				got, err = parseSyncCommitteeMemberTargets(tt.flag, file)
			} else {
				got, err = parseSyncCommitteeMemberTargets(tt.flag, nil)
			}
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("err = %v; want %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got.Targets, tt.want) || got.Duplicates != tt.wantDups {
				t.Fatalf("got %+v (dups %d); want %+v (dups %d)", got.Targets, got.Duplicates, tt.want, tt.wantDups)
			}
		})
	}
}

func TestReadSyncCommitteeMemberTargetsFile(t *testing.T) {
	path := t.TempDir() + "/targets.jsonl"
	if err := os.WriteFile(path, []byte(syncMembersCommitteeUID+":"+syncMembersMemberUID+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := readSyncCommitteeMemberTargets("", path)
	if err != nil || len(got.Targets) != 1 {
		t.Fatalf("got %+v, %v", got, err)
	}
	if _, err := readSyncCommitteeMemberTargets("", path+".missing"); err == nil {
		t.Fatal("missing file accepted")
	}
}

// TestSyncCommitteeMembersFlagValidation runs main in a subprocess: the flag
// is a one-shot mode exclusive with the others, and bad input exits 2 before
// any configuration is loaded.
func TestSyncCommitteeMembersFlagValidation(t *testing.T) {
	if args := os.Getenv("SYNC_COMMITTEE_MEMBERS_MAIN_ARGS"); args != "" {
		os.Args = append([]string{"lfx-v1-sync-helper"}, strings.Split(args, "\x1f")...)
		main()
		return
	}
	pair := syncMembersCommitteeUID + ":" + syncMembersMemberUID
	tests := []struct {
		name string
		args []string
		want string
	}{
		{"with --sync-committee", []string{"--sync-committee-members", pair, "--sync-committee", syncMembersCommitteeUID}, "mutually exclusive"},
		{"file with --backfill-committees", []string{"--sync-committee-members-file", "/nonexistent", "--backfill-committees"}, "mutually exclusive"},
		{"bad uid", []string{"--sync-committee-members", "not-a-uuid:" + syncMembersMemberUID}, "canonical lowercase UUIDs"},
		{"missing file", []string{"--sync-committee-members-file", t.TempDir() + "/missing"}, "opening --sync-committee-members-file"},
		// An explicitly empty value is a request, not an absent flag, so it
		// exits 2 instead of starting the normal service, with or without
		// --dry-run.
		{"empty pairs", []string{"--sync-committee-members="}, "no committee members to sync"},
		{"empty pairs dry run", []string{"--sync-committee-members=", "--dry-run"}, "no committee members to sync"},
		{"blank pairs", []string{"--sync-committee-members", " , "}, "no committee members to sync"},
		{"empty file path", []string{"--sync-committee-members-file="}, "--sync-committee-members-file is empty"},
		{"empty file path with pairs", []string{"--sync-committee-members", pair, "--sync-committee-members-file="}, "--sync-committee-members-file is empty"},
		{"empty pairs with --sync-committee", []string{"--sync-committee-members=", "--sync-committee", syncMembersCommitteeUID}, "mutually exclusive"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cmd := exec.Command(os.Args[0], "-test.run=^TestSyncCommitteeMembersFlagValidation$") //nolint:gosec // re-executes this test binary
			cmd.Env = append(os.Environ(), "SYNC_COMMITTEE_MEMBERS_MAIN_ARGS="+strings.Join(tt.args, "\x1f"))
			out, err := cmd.CombinedOutput()
			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) || exitErr.ExitCode() != 2 {
				t.Fatalf("exit = %v; want 2\n%s", err, out)
			}
			if !strings.Contains(string(out), tt.want) {
				t.Fatalf("output missing %q:\n%s", tt.want, out)
			}
		})
	}
}

// syncMembersV2Member is the current v2 member. Its fields match
// syncMembersV1Record, so a mapped member is a no-op until a field changes.
func syncMembersV2Member(memberUID, committeeUID string) *committeeservice.CommitteeMemberFullWithReadonlyAttributes {
	return &committeeservice.CommitteeMemberFullWithReadonlyAttributes{
		UID: ptr(memberUID), CommitteeUID: ptr(committeeUID), Email: ptr(syncMembersEmail),
		FirstName: ptr("First"), LastName: ptr("Last"), JobTitle: ptr("Engineer"), Status: "Active", AppointedBy: "Community",
		Role: &struct {
			Name      string
			StartDate *string
			EndDate   *string
		}{Name: "Chair", StartDate: ptr("2026-01-01"), EndDate: ptr("2027-12-31")},
		Voting: &struct {
			Status    string
			StartDate *string
			EndDate   *string
		}{Status: "Voting Rep", StartDate: ptr("2026-02-01"), EndDate: ptr("2027-06-30")},
		Organization: &struct {
			ID      *string
			Name    *string
			Website *string
		}{ID: ptr(testMemberOrgSFID)},
	}
}

func syncMembersV1Record() map[string]any {
	return map[string]any{
		"sfid":                  syncMembersRecordSFID,
		"collaboration_name__c": syncMembersCommitteeSFID,
		"contact_name__c":       syncMembersContactSFID,
		"contactemail__c":       syncMembersEmail,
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
	}
}

type syncMembersHarness struct {
	*syncTestHarness
	members  map[string]*committeeservice.CommitteeMemberFullWithReadonlyAttributes
	fetchErr error
	fetches  int
}

func setupSyncMembersTest(t *testing.T) *syncMembersHarness {
	t.Helper()
	h := &syncMembersHarness{
		syncTestHarness: setupSyncTest(t, http.StatusOK, `{"ID":"`+syncMembersRecordSFID+`","MemberID":"`+syncMembersContactSFID+`"}`),
		members:         map[string]*committeeservice.CommitteeMemberFullWithReadonlyAttributes{},
	}
	h.seed(t, "committee.uid."+syncMembersCommitteeUID, syncMembersProjectSFID+":"+syncMembersCommitteeSFID)
	h.members[syncMembersMemberUID] = syncMembersV2Member(syncMembersMemberUID, syncMembersCommitteeUID)
	fetchMemberForCreate = func(_ context.Context, _, memberUID string) (*committeeservice.CommitteeMemberFullWithReadonlyAttributes, string, error) {
		h.fetches++
		if h.fetchErr != nil {
			return nil, "", h.fetchErr
		}
		member, ok := h.members[memberUID]
		if !ok {
			return nil, "", &committeeservice.NotFoundError{Message: "not found"}
		}
		return member, "etag", nil
	}
	readMemberCleanupState = func(_ context.Context, result *memberCreateResult) (memberCleanupState, error) {
		return memberCleanupState{Primary: true, Rows: []memberCleanupRow{{ID: result.RecordID, CommitteeID: result.CommitteeSFID, ContactID: result.MemberID}}}, nil
	}
	origResolve := resolveV1UserSFIDByEmailFn
	t.Cleanup(func() { resolveV1UserSFIDByEmailFn = origResolve })
	resolveV1UserSFIDByEmailFn = func(context.Context, string) (string, error) { return "", nil }
	origHeld := v1EmailHeldByAnyRowFn
	t.Cleanup(func() { v1EmailHeldByAnyRowFn = origHeld })
	v1EmailHeldByAnyRowFn = func(context.Context, string) (bool, error) { return false, nil }
	return h
}

func (h *syncMembersHarness) mapMember(t *testing.T) {
	t.Helper()
	h.seed(t, "committee_member.uid."+syncMembersMemberUID, syncMembersProjectSFID+":"+syncMembersCommitteeSFID+":"+syncMembersContactSFID)
	h.seed(t, committeeMemberRecordSFIDKey(syncMembersMemberUID), syncMembersRecordSFID)
}

// seedRecordedCreate records a resolved member create attempt, as
// syncCommitteeMemberCreateToV1 leaves it after the v1 POST.
func (h *syncMembersHarness) seedRecordedCreate(t *testing.T) {
	t.Helper()
	raw, err := json.Marshal(memberCreateResult{Version: 1, ProjectSFID: syncMembersProjectSFID, CommitteeSFID: syncMembersCommitteeSFID, CommitteeUID: syncMembersCommitteeUID,
		MemberID: syncMembersContactSFID, RecordID: syncMembersRecordSFID})
	if err != nil {
		t.Fatal(err)
	}
	h.seed(t, memberCreateResultKey(syncMembersMemberUID), string(raw))
}

func (h *syncMembersHarness) seedV1Record(t *testing.T, record map[string]any) {
	t.Helper()
	raw, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	h.v1.data[v1CommitteeMemberObjectKeyPrefix+syncMembersRecordSFID] = raw
	h.v1.rev[v1CommitteeMemberObjectKeyPrefix+syncMembersRecordSFID] = 1
}

// Legacy members' reverse mappings end in the v1 record UUID, not a contact
// SFID; the contact is resolved from the v1 record
// (resolveCommitteeMemberV1Target, lfx-self-serve-ops#2153). The record's
// contact differs from syncMembersContactSFID so a PATCH shows which one
// it used.
const (
	syncMembersLegacyRecordUID = "00000000-0000-4000-8000-0000000000f1"
	syncMembersLegacyContact   = "003000000000002AAA"
)

// mapLegacyMember seeds a legacy reverse mapping and, unless record is nil,
// its v1 record under the record UUID. The record is
// syncMembersV1Record (with project_name__c and the legacy contact) after
// edit is applied.
func (h *syncMembersHarness) mapLegacyMember(t *testing.T, edit func(record map[string]any)) {
	t.Helper()
	h.seed(t, "committee_member.uid."+syncMembersMemberUID, syncMembersProjectSFID+":"+syncMembersCommitteeSFID+":"+syncMembersLegacyRecordUID)
	if edit == nil {
		return
	}
	record := syncMembersV1Record()
	record["sfid"] = syncMembersLegacyRecordUID
	record["project_name__c"] = syncMembersProjectSFID
	record["contact_name__c"] = syncMembersLegacyContact
	edit(record)
	raw, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	h.v1.data[v1CommitteeMemberObjectKeyPrefix+syncMembersLegacyRecordUID] = raw
	h.v1.rev[v1CommitteeMemberObjectKeyPrefix+syncMembersLegacyRecordUID] = 1
}

// legacyMemberCases are the legacy reverse mapping cases shared by the run
// and dry-run tests. A nil edit leaves the record out of v1-objects.
func legacyMemberCases() []struct {
	name       string
	edit       func(record map[string]any)
	want       string // run outcome
	wantDryRun string // dry-run outcome
} {
	return []struct {
		name       string
		edit       func(record map[string]any)
		want       string
		wantDryRun string
	}{
		{name: "record that differs is patched by the record's contact", edit: func(r map[string]any) { r["title"] = "Former Title" }, want: "updated", wantDryRun: "would_update"},
		{name: "record that matches is a no-op", edit: func(map[string]any) {}, want: "noop", wantDryRun: "noop"},
		{name: "deleted record is skipped", edit: func(r map[string]any) { r["_sdc_deleted_at"] = "2026-12-01T19:49:04Z" }, want: "skipped_" + skipV1RecordDeleted, wantDryRun: "skipped_" + skipV1RecordDeleted},
		{name: "record missing from v1-objects fails", want: "failed", wantDryRun: "failed"},
		{name: "record on another committee fails", edit: func(r map[string]any) { r["collaboration_name__c"] = "a0B000000000009AAA" }, want: "failed", wantDryRun: "failed"},
	}
}

// TestSyncCommitteeMembersLegacyRecordMapping covers a mapped member whose
// reverse mapping holds a record UUID instead of a contact SFID: the PATCH
// uses the contact from the v1 record, a deleted record is skipped as
// v1_record_deleted, and a missing or mismatched record fails as v1_target
// without a PATCH. A dry run reaches the same outcome (as its would_ form)
// with no mapping store write and no v1 request, because this branch runs
// before the dry-run gate.
func TestSyncCommitteeMembersLegacyRecordMapping(t *testing.T) {
	for _, tt := range legacyMemberCases() {
		for _, dryRun := range []bool{false, true} {
			t.Run(tt.name+map[bool]string{false: "", true: "/dry run"}[dryRun], func(t *testing.T) {
				h := setupSyncMembersTest(t)
				logs := captureLogs(t)
				h.mapLegacyMember(t, tt.edit)
				before, beforeV1 := h.snapshot(), maps.Clone(h.v1.data)

				result := syncMembersRun(t, dryRun)
				want := tt.want
				if dryRun {
					want = tt.wantDryRun
				}
				if got := syncMembersOutcome(result); got != want {
					t.Fatalf("outcome = %s (%+v); want %s\n%s", got, result, want, logs.String())
				}
				if want == "failed" && !strings.Contains(logs.String(), " reason=v1_target ") {
					t.Errorf("logs missing reason v1_target:\n%s", logs.String())
				}
				requests := h.recordedRequests()
				if want != "updated" {
					if len(requests) != 0 {
						t.Errorf("requests = %+v; want none", requests)
					}
				} else if len(requests) != 1 || requests[0].Method != http.MethodPatch || requests[0].Path != syncMembersMemberPath+"/"+syncMembersLegacyContact || requests[0].Body["Title"] != "Engineer" {
					t.Errorf("requests = %+v; want one PATCH %s with Title Engineer", requests, syncMembersMemberPath+"/"+syncMembersLegacyContact)
				}
				wrote := !reflect.DeepEqual(before, h.snapshot())
				if want != "updated" && wrote {
					t.Errorf("mapping store changed without a PATCH:\nbefore %v\nafter  %v", before, h.snapshot())
				}
				if !reflect.DeepEqual(beforeV1, h.v1.data) {
					t.Error("v1-objects changed")
				}
			})
		}
	}
}

func (h *syncMembersHarness) snapshot() map[string]MappingEntry {
	h.store.mu.Lock()
	defer h.store.mu.Unlock()
	return maps.Clone(h.store.data)
}

func (h *syncMembersHarness) hasKey(t *testing.T, key string) bool {
	t.Helper()
	_, err := h.store.Get(t.Context(), key)
	return err == nil
}

func syncMembersRun(t *testing.T, dryRun bool, targets ...committeeMemberTarget) committeeMemberSyncResult {
	t.Helper()
	if len(targets) == 0 {
		targets = []committeeMemberTarget{{syncMembersCommitteeUID, syncMembersMemberUID}}
	}
	return syncCommitteeMembers(t.Context(), committeeMemberTargets{Targets: targets}, dryRun)
}

// TestSyncCommitteeMembersOutcomes covers each per-member path and guard.
func TestSyncCommitteeMembersOutcomes(t *testing.T) {
	tests := []struct {
		name       string
		setup      func(t *testing.T, h *syncMembersHarness)
		target     committeeMemberTarget
		want       string // created, updated, noop, replayed, failed, or skipped_<reason>
		wantReason string // logged failure reason
		wantMethod string // first v1 request method, "" for none
		check      func(t *testing.T, h *syncMembersHarness)
	}{
		{
			name: "unmapped member is created", want: "created", wantMethod: http.MethodPost,
			check: func(t *testing.T, h *syncMembersHarness) {
				h.assertMapping(t, "committee_member.uid."+syncMembersMemberUID, syncMembersProjectSFID+":"+syncMembersCommitteeSFID+":"+syncMembersContactSFID)
				h.assertMapping(t, "committee_member.sfid."+syncMembersRecordSFID, syncMembersCommitteeUID+":"+syncMembersMemberUID)
				req := h.recordedRequests()[0]
				if req.Path != syncMembersMemberPath || req.Body["Email"] != syncMembersEmail || req.Body["OrganizationID"] != testMemberOrgSFID {
					t.Errorf("POST = %+v", req)
				}
			},
		},
		{
			name: "mapped member that differs is updated", want: "updated", wantMethod: http.MethodPatch,
			setup: func(t *testing.T, h *syncMembersHarness) {
				h.mapMember(t)
				record := syncMembersV1Record()
				record["title"] = "Former Title"
				h.seedV1Record(t, record)
			},
			check: func(t *testing.T, h *syncMembersHarness) {
				req := h.recordedRequests()[0]
				if req.Path != syncMembersMemberPath+"/"+syncMembersContactSFID || req.Body["Title"] != "Engineer" {
					t.Errorf("PATCH = %+v", req)
				}
				if h.fetches != 1 {
					t.Errorf("v2 member reads = %d; want 1 (the mapped path reuses the first read)", h.fetches)
				}
				if !h.hasKey(t, v1CommitteeMemberWriteKey(syncMembersMemberUID)) {
					t.Error("PATCH was not recorded before it was sent")
				}
			},
		},
		{
			name: "mapped member that differs only in its org is updated", want: "updated", wantMethod: http.MethodPatch,
			setup: func(t *testing.T, h *syncMembersHarness) {
				h.mapMember(t)
				record := syncMembersV1Record()
				record["account__c"] = "001000000000002AAA"
				h.seedV1Record(t, record)
			},
			check: func(t *testing.T, h *syncMembersHarness) {
				if req := h.recordedRequests()[0]; req.Body["OrganizationID"] != testMemberOrgSFID {
					t.Errorf("PATCH = %+v", req)
				}
			},
		},
		{
			// v1 holds a sparse account whose B2B twin is the v2 org: a PATCH
			// for another field must not rewrite the v1 account.
			name: "mapped member that differs while v1 holds the sparse twin keeps the v1 account", want: "updated", wantMethod: http.MethodPatch,
			setup: func(t *testing.T, h *syncMembersHarness) {
				const sparseID = "lfSparse0000000009"
				lookupV1MemberOrgFn = func(_ context.Context, sfid string) (*V1Organization, error) {
					if sfid == sparseID {
						return &V1Organization{ID: testMemberOrgSFID, Name: "Example Org"}, nil
					}
					return &V1Organization{ID: sfid, Name: "Example Org"}, nil
				}
				h.mapMember(t)
				record := syncMembersV1Record()
				record["title"] = "Former Title"
				record["account__c"] = sparseID
				h.seedV1Record(t, record)
			},
			check: func(t *testing.T, h *syncMembersHarness) {
				req := h.recordedRequests()[0]
				if _, hasOrg := req.Body["OrganizationID"]; hasOrg || req.Body["Title"] != "Engineer" {
					t.Errorf("PATCH = %+v; want the title and no OrganizationID", req)
				}
			},
		},
		{
			name: "mapped member with a 15-char committee SFID in its reverse mapping", want: "noop",
			setup: func(t *testing.T, h *syncMembersHarness) {
				full, err := sfid.Normalize18(syncMembersCommitteeSFID[:15])
				if err != nil {
					t.Fatal(err)
				}
				h.seed(t, "committee.uid."+syncMembersCommitteeUID, syncMembersProjectSFID+":"+full)
				h.mapMember(t)
				h.seed(t, "committee_member.uid."+syncMembersMemberUID, syncMembersProjectSFID+":"+syncMembersCommitteeSFID[:15]+":"+syncMembersContactSFID)
				record := syncMembersV1Record()
				record["collaboration_name__c"] = syncMembersCommitteeSFID[:15]
				h.seedV1Record(t, record)
			},
		},
		{
			name: "mapped member with no project SFID in its reverse mapping is not project-checked", want: "noop",
			setup: func(t *testing.T, h *syncMembersHarness) {
				h.mapMember(t)
				h.seed(t, "committee_member.uid."+syncMembersMemberUID, ":"+syncMembersCommitteeSFID+":"+syncMembersContactSFID)
				h.seedV1Record(t, syncMembersV1Record())
			},
		},
		{
			name: "mapped member with no project SFID that differs is patched under the committee mapping's project", want: "updated", wantMethod: http.MethodPatch,
			setup: func(t *testing.T, h *syncMembersHarness) {
				h.mapMember(t)
				h.seed(t, "committee_member.uid."+syncMembersMemberUID, ":"+syncMembersCommitteeSFID+":"+syncMembersContactSFID)
				record := syncMembersV1Record()
				record["title"] = "Former Title"
				h.seedV1Record(t, record)
			},
			check: func(t *testing.T, h *syncMembersHarness) {
				if req := h.recordedRequests()[0]; req.Path != syncMembersMemberPath+"/"+syncMembersContactSFID {
					t.Errorf("PATCH path = %s; want %s", req.Path, syncMembersMemberPath+"/"+syncMembersContactSFID)
				}
			},
		},
		{
			name: "mapped member with no project SFID and no committee mapping that differs fails before any write", want: "failed", wantReason: "project_sfid_missing",
			target: committeeMemberTarget{syncMembersOtherCommUID, syncMembersMemberUID},
			setup: func(t *testing.T, h *syncMembersHarness) {
				h.members[syncMembersMemberUID] = syncMembersV2Member(syncMembersMemberUID, syncMembersOtherCommUID)
				h.mapMember(t)
				h.seed(t, "committee_member.uid."+syncMembersMemberUID, ":"+syncMembersCommitteeSFID+":"+syncMembersContactSFID)
				record := syncMembersV1Record()
				record["title"] = "Former Title"
				h.seedV1Record(t, record)
			},
			check: func(t *testing.T, h *syncMembersHarness) {
				if h.hasKey(t, v1CommitteeMemberWriteKey(syncMembersMemberUID)) {
					t.Error("a PATCH was recorded for a member with no project SFID")
				}
			},
		},
		{
			name: "mapped member of a committee with no committee mapping", want: "noop",
			target: committeeMemberTarget{syncMembersOtherCommUID, syncMembersMemberUID},
			setup: func(t *testing.T, h *syncMembersHarness) {
				h.members[syncMembersMemberUID] = syncMembersV2Member(syncMembersMemberUID, syncMembersOtherCommUID)
				h.mapMember(t)
				h.seedV1Record(t, syncMembersV1Record())
			},
		},
		{
			name: "mapped member that matches v1 is a no-op", want: "noop",
			setup: func(t *testing.T, h *syncMembersHarness) {
				h.mapMember(t)
				h.seedV1Record(t, syncMembersV1Record())
			},
		},
		{
			name: "tombstoned member mapping", want: "skipped_" + skipMemberMappingTombstoned,
			setup: func(t *testing.T, h *syncMembersHarness) {
				h.seed(t, "committee_member.uid."+syncMembersMemberUID, "!del")
			},
		},
		{
			name: "member deletion fence", want: "skipped_" + skipMemberDeleteFenced,
			setup: func(t *testing.T, h *syncMembersHarness) {
				h.seed(t, createDeletionKey("committee_member", syncMembersMemberUID), "1")
			},
		},
		{
			name: "committee deletion fence", want: "skipped_" + skipCommitteeDeleteFenced,
			setup: func(t *testing.T, h *syncMembersHarness) {
				h.seed(t, createDeletionKey("committee", syncMembersCommitteeUID), "1")
			},
		},
		{
			name: "fresh v1 create claim", want: "skipped_" + skipFreshV1CreateClaim,
			setup: func(t *testing.T, _ *syncMembersHarness) {
				if _, err := claimMemberCreate(t.Context(), syncMembersCommitteeUID, syncMembersEmail, syncMembersRecordSFID); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "unresolved create attempt", want: "failed", wantReason: "create_attempt_unresolved",
			setup: func(t *testing.T, h *syncMembersHarness) {
				raw, _ := json.Marshal(memberCreateResult{Version: 1, ProjectSFID: syncMembersProjectSFID, CommitteeSFID: syncMembersCommitteeSFID, CommitteeUID: syncMembersCommitteeUID})
				h.seed(t, memberCreateResultKey(syncMembersMemberUID), string(raw))
			},
		},
		{
			name: "resolved create attempt completes mappings without a POST", want: "replayed",
			setup: func(t *testing.T, h *syncMembersHarness) {
				raw, _ := json.Marshal(memberCreateResult{Version: 1, ProjectSFID: syncMembersProjectSFID, CommitteeSFID: syncMembersCommitteeSFID, CommitteeUID: syncMembersCommitteeUID,
					MemberID: syncMembersContactSFID, RecordID: syncMembersRecordSFID})
				h.seed(t, memberCreateResultKey(syncMembersMemberUID), string(raw))
			},
			check: func(t *testing.T, h *syncMembersHarness) {
				for _, req := range h.recordedRequests() {
					if req.Method == http.MethodPost {
						t.Errorf("replay POSTed: %+v", req)
					}
				}
				h.assertMapping(t, "committee_member.uid."+syncMembersMemberUID, syncMembersProjectSFID+":"+syncMembersCommitteeSFID+":"+syncMembersContactSFID)
			},
		},
		{
			name: "recorded create missing its companion resumes without a POST", want: "replayed",
			setup: func(t *testing.T, h *syncMembersHarness) {
				h.seedRecordedCreate(t)
				h.seed(t, "committee_member.sfid."+syncMembersRecordSFID, syncMembersCommitteeUID+":"+syncMembersMemberUID)
				h.seed(t, "committee_member.uid."+syncMembersMemberUID, syncMembersProjectSFID+":"+syncMembersCommitteeSFID+":"+syncMembersContactSFID)
			},
			check: func(t *testing.T, h *syncMembersHarness) {
				for _, req := range h.recordedRequests() {
					if req.Method == http.MethodPost {
						t.Errorf("resume POSTed: %+v", req)
					}
				}
				h.assertMapping(t, committeeMemberRecordSFIDKey(syncMembersMemberUID), syncMembersRecordSFID)
			},
		},
		{
			name: "recorded create with its companion takes the update path", want: "noop",
			setup: func(t *testing.T, h *syncMembersHarness) {
				h.seedRecordedCreate(t)
				h.mapMember(t)
				h.seedV1Record(t, syncMembersV1Record())
			},
		},
		{
			name: "reverse mapping that differs from the recorded create takes the update path", want: "updated", wantMethod: http.MethodPatch,
			setup: func(t *testing.T, h *syncMembersHarness) {
				h.seedRecordedCreate(t)
				h.seed(t, "committee_member.uid."+syncMembersMemberUID, syncMembersProjectSFID+":"+syncMembersCommitteeSFID+":003000000000009AAA")
			},
			check: func(t *testing.T, h *syncMembersHarness) {
				if h.hasKey(t, committeeMemberRecordSFIDKey(syncMembersMemberUID)) {
					t.Error("update path wrote the record SFID companion")
				}
			},
		},
		{
			name: "fresh v1-to-v2 update marker is left for its echo", want: "skipped_" + skipPendingV1ToV2Update,
			setup: func(t *testing.T, h *syncMembersHarness) {
				h.mapMember(t)
				writePendingMarker(t.Context(), markerV1ToV2, markerOpUpdate, markerResourceCommitteeMember, syncMembersMemberUID)
			},
			check: func(t *testing.T, h *syncMembersHarness) {
				if !h.hasKey(t, pendingMarkerKey(markerV1ToV2, markerOpUpdate, markerResourceCommitteeMember, syncMembersMemberUID)) {
					t.Error("pending marker was consumed")
				}
			},
		},
		{
			name: "missing email", want: "skipped_" + skipMissingEmail,
			setup: func(_ *testing.T, h *syncMembersHarness) { h.members[syncMembersMemberUID].Email = ptr("") },
		},
		{
			name: "missing committee mapping", want: "skipped_" + skipCommitteeNotMapped,
			target: committeeMemberTarget{syncMembersOtherCommUID, syncMembersMemberUID},
		},
		{
			name: "committee mapping with an extra field is skipped before any write", want: "skipped_" + skipCommitteeMappingInvalid,
			setup: func(t *testing.T, h *syncMembersHarness) {
				h.seed(t, "committee.uid."+syncMembersCommitteeUID, syncMembersProjectSFID+":"+syncMembersCommitteeSFID+":extra")
			},
			check: func(t *testing.T, h *syncMembersHarness) {
				if h.hasKey(t, memberCreateResultKey(syncMembersMemberUID)) {
					t.Error("a create attempt was recorded for a malformed committee mapping")
				}
			},
		},
		{
			name: "committee mapping with a trailing colon is skipped before any write", want: "skipped_" + skipCommitteeMappingInvalid,
			setup: func(t *testing.T, h *syncMembersHarness) {
				h.seed(t, "committee.uid."+syncMembersCommitteeUID, syncMembersProjectSFID+":"+syncMembersCommitteeSFID+":")
			},
			check: func(t *testing.T, h *syncMembersHarness) {
				if h.hasKey(t, memberCreateResultKey(syncMembersMemberUID)) {
					t.Error("a create attempt was recorded for a malformed committee mapping")
				}
			},
		},
		{
			name: "committee mapping with no project SFID is skipped before any write", want: "skipped_" + skipCommitteeMappingInvalid,
			setup: func(t *testing.T, h *syncMembersHarness) {
				h.seed(t, "committee.uid."+syncMembersCommitteeUID, ":"+syncMembersCommitteeSFID)
			},
			check: func(t *testing.T, h *syncMembersHarness) {
				if h.hasKey(t, memberCreateResultKey(syncMembersMemberUID)) {
					t.Error("a create attempt was recorded for a malformed committee mapping")
				}
			},
		},
		{
			name: "committee mapping with no committee SFID is skipped before any write", want: "skipped_" + skipCommitteeMappingInvalid,
			setup: func(t *testing.T, h *syncMembersHarness) {
				h.seed(t, "committee.uid."+syncMembersCommitteeUID, syncMembersProjectSFID+":")
			},
			check: func(t *testing.T, h *syncMembersHarness) {
				if h.hasKey(t, memberCreateResultKey(syncMembersMemberUID)) {
					t.Error("a create attempt was recorded for a malformed committee mapping")
				}
			},
		},
		{
			name: "committee create pending", want: "failed", wantReason: "committee_create_pending",
			target: committeeMemberTarget{syncMembersOtherCommUID, syncMembersMemberUID},
			setup: func(t *testing.T, h *syncMembersHarness) {
				raw, _ := json.Marshal(committeeCreateAttempt{Version: 1, OperationID: "11111111-2222-4333-8444-555555555555", ProjectSFID: syncMembersProjectSFID,
					Fingerprint: committeeCreateFingerprint(recoveryTestPayload()), CreatorHash: committeeCreateHash([]byte("synthetic-sync-client@clients")), StartedAt: time.Now()})
				h.seed(t, committeeCreateAttemptKey(syncMembersOtherCommUID), string(raw))
			},
		},
		{
			name: "v2 member no longer exists", want: "skipped_" + skipV2MemberNotFound,
			setup: func(_ *testing.T, h *syncMembersHarness) { delete(h.members, syncMembersMemberUID) },
			check: func(t *testing.T, h *syncMembersHarness) {
				if h.hasKey(t, createDeletionKey("committee_member", syncMembersMemberUID)) {
					t.Error("operator input wrote a create_deleted fence")
				}
			},
		},
		{
			name: "v2 member of another committee", want: "failed", wantReason: "committee_mismatch",
			setup: func(_ *testing.T, h *syncMembersHarness) {
				h.members[syncMembersMemberUID] = syncMembersV2Member(syncMembersMemberUID, syncMembersOtherCommUID)
			},
		},
		{
			name: "reverse mapping on another v1 committee", want: "failed", wantReason: "committee_mismatch",
			setup: func(t *testing.T, h *syncMembersHarness) {
				h.seed(t, "committee_member.uid."+syncMembersMemberUID, syncMembersProjectSFID+":a0B000000000009AAA:"+syncMembersContactSFID)
			},
		},
		{
			name: "v2 read error", want: "failed", wantReason: "v2_member_read",
			setup: func(_ *testing.T, h *syncMembersHarness) { h.fetchErr = errors.New("synthetic outage") },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := setupSyncMembersTest(t)
			logs := captureLogs(t)
			if tt.setup != nil {
				tt.setup(t, h)
			}
			target := tt.target
			if target == (committeeMemberTarget{}) {
				target = committeeMemberTarget{syncMembersCommitteeUID, syncMembersMemberUID}
			}
			result := syncMembersRun(t, false, target)
			if got := syncMembersOutcome(result); got != tt.want {
				t.Fatalf("outcome = %s (%+v); want %s", got, result, tt.want)
			}
			wantExit := 0
			if tt.want == "failed" {
				wantExit = 1
			}
			if result.exitCode() != wantExit {
				t.Errorf("exit code = %d; want %d", result.exitCode(), wantExit)
			}
			requests := h.recordedRequests()
			if tt.wantMethod == "" && tt.want != "replayed" && len(requests) != 0 {
				t.Errorf("requests = %+v; want none", requests)
			}
			if tt.wantMethod != "" && (len(requests) == 0 || requests[0].Method != tt.wantMethod) {
				t.Errorf("requests = %+v; want first %s", requests, tt.wantMethod)
			}
			if tt.wantReason != "" && !strings.Contains(logs.String(), " reason="+tt.wantReason+" ") {
				t.Errorf("logs missing reason %q:\n%s", tt.wantReason, logs.String())
			}
			if tt.check != nil {
				tt.check(t, h)
			}
		})
	}
}

// TestParseCommitteeMapping covers the committee mapping guard of the
// unmapped path, which must reject what splitTwoParts alone accepts.
func TestParseCommitteeMapping(t *testing.T) {
	tests := []struct {
		value         string
		wantProject   string
		wantCommittee string
		wantOK        bool
	}{
		{value: syncMembersProjectSFID + ":" + syncMembersCommitteeSFID, wantProject: syncMembersProjectSFID, wantCommittee: syncMembersCommitteeSFID, wantOK: true},
		{value: syncMembersProjectSFID + ":" + syncMembersCommitteeSFID + ":extra"},
		{value: syncMembersProjectSFID + ":" + syncMembersCommitteeSFID + ":"},
		{value: syncMembersProjectSFID + "::" + syncMembersCommitteeSFID},
		{value: ":" + syncMembersCommitteeSFID},
		{value: syncMembersProjectSFID + ":"},
		{value: syncMembersProjectSFID},
		{value: ""},
		{value: "!del"},
	}
	for _, tt := range tests {
		project, committee, ok := parseCommitteeMapping(tt.value)
		if project != tt.wantProject || committee != tt.wantCommittee || ok != tt.wantOK {
			t.Errorf("parseCommitteeMapping(%q) = %q, %q, %v; want %q, %q, %v", tt.value, project, committee, ok, tt.wantProject, tt.wantCommittee, tt.wantOK)
		}
	}
}

func syncMembersOutcome(r committeeMemberSyncResult) string {
	switch {
	case r.Created == 1:
		return "created"
	case r.Replayed == 1:
		return "replayed"
	case r.Updated == 1:
		return "updated"
	case r.Noop == 1:
		return "noop"
	case r.WouldCreate == 1:
		return "would_create"
	case r.WouldUpdate == 1:
		return "would_update"
	case r.Failed == 1:
		return "failed"
	}
	for reason, n := range r.Skipped {
		if n == 1 {
			return "skipped_" + reason
		}
	}
	return "none"
}

// TestSyncCommitteeMembersOrgConflictSyncsWithoutOrg verifies that a run is
// the final delivery: an org create conflict the search does not resolve
// creates the member without OrganizationID and logs the #262 fallback WARN.
func TestSyncCommitteeMembersOrgConflictSyncsWithoutOrg(t *testing.T) {
	for _, mapped := range []bool{false, true} {
		t.Run(map[bool]string{false: "create", true: "update"}[mapped], func(t *testing.T) {
			h := setupSyncMembersTest(t)
			logs := captureLogs(t)
			stub := stubOrgResolution(t, createStatusErr(http.StatusConflict, conflictBodyName), nil, nil)
			h.members[syncMembersMemberUID].Organization.ID = nil
			h.members[syncMembersMemberUID].Organization.Name = ptr("Example Org")
			h.members[syncMembersMemberUID].Organization.Website = ptr("https://example.com")
			if mapped {
				h.mapMember(t)
			}
			result := syncMembersRun(t, false)
			want := map[bool]string{false: "created", true: "updated"}[mapped]
			if got := syncMembersOutcome(result); got != want {
				t.Fatalf("outcome = %s; want %s (%+v)", got, want, result)
			}
			requests := h.recordedRequests()
			if len(requests) == 0 {
				t.Fatal("no v1 request")
			}
			if _, ok := requests[0].Body["OrganizationID"]; ok {
				t.Errorf("request = %+v; want no OrganizationID", requests[0])
			}
			if stub.creates != 1 {
				t.Errorf("org creates = %d; want 1 (resolved once per member)", stub.creates)
			}
			if result.WithoutOrg != 1 || result.exitCode() != 0 {
				t.Errorf("without_org = %d, exit = %d; want 1, 0", result.WithoutOrg, result.exitCode())
			}
			if !strings.Contains(logs.String(), "without_org=true") {
				t.Errorf("member line missing without_org=true:\n%s", logs.String())
			}
			if !strings.Contains(logs.String(), "syncing committee member to v1 without an organization") {
				t.Errorf("fallback WARN missing:\n%s", logs.String())
			}
		})
	}
}

// TestSyncCommitteeMembersDryRun verifies a dry run reports the plan without
// any mapping store write, v1 request or org resolution.
func TestSyncCommitteeMembersDryRun(t *testing.T) {
	h := setupSyncMembersTest(t)
	stub := stubOrgResolution(t, nil, nil, nil)
	h.members[syncMembersMemberUID].Organization.ID = nil
	h.members[syncMembersMemberUID].Organization.Name = ptr("Example Org")
	h.members[syncMembersMemberUID].Organization.Website = ptr("https://example.com")
	// The second member is mapped and differs from v1.
	h.members[syncMembersOtherMember] = syncMembersV2Member(syncMembersOtherMember, syncMembersCommitteeUID)
	h.seed(t, "committee_member.uid."+syncMembersOtherMember, syncMembersProjectSFID+":"+syncMembersCommitteeSFID+":"+syncMembersContactSFID)
	before, beforeV1 := h.snapshot(), maps.Clone(h.v1.data)

	result := syncMembersRun(t, true,
		committeeMemberTarget{syncMembersCommitteeUID, syncMembersMemberUID},
		committeeMemberTarget{syncMembersCommitteeUID, syncMembersOtherMember},
		committeeMemberTarget{syncMembersOtherCommUID, syncMembersMemberUID})
	if result.WouldCreate != 1 || result.WouldUpdate != 1 || result.Skipped[skipCommitteeNotMapped] != 1 || result.Failed != 0 {
		t.Fatalf("result = %+v", result)
	}
	if len(h.recordedRequests()) != 0 || stub.creates != 0 || stub.domainSearches != 0 {
		t.Fatalf("dry run reached v1: requests %+v, org stub %+v", h.recordedRequests(), stub)
	}
	if after := h.snapshot(); !reflect.DeepEqual(before, after) {
		t.Fatalf("dry run wrote the mapping store:\nbefore %v\nafter  %v", before, after)
	}
	if !reflect.DeepEqual(beforeV1, h.v1.data) {
		t.Fatal("dry run wrote v1-objects")
	}
	if _, ok := mappingStore.(readOnlyMappingStore); ok {
		t.Fatal("dry run left the read-only store in place")
	}
}

func TestSyncCommitteeMembersDryRunEmailResolution(t *testing.T) {
	dbErr := errors.New("database unavailable")
	for _, tt := range []struct {
		name       string
		resolveErr error
		held       bool
	}{
		{name: "shared address needs manual reconciliation", resolveErr: errAmbiguousV1Contact},
		{name: "held address needs manual reconciliation", held: true},
		{name: "database failure is reported", resolveErr: dbErr},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := setupSyncMembersTest(t)
			resolveV1UserSFIDByEmailFn = func(context.Context, string) (string, error) { return "", tt.resolveErr }
			v1EmailHeldByAnyRowFn = func(context.Context, string) (bool, error) { return tt.held, nil }
			before := h.snapshot()
			result := syncMembersRun(t, true, committeeMemberTarget{syncMembersCommitteeUID, syncMembersMemberUID})
			if result.Failed != 1 || result.WouldCreate != 0 {
				t.Fatalf("result = %+v, want one failure and no prospective create", result)
			}
			if len(h.recordedRequests()) != 0 || !reflect.DeepEqual(before, h.snapshot()) {
				t.Fatal("dry run made a v1 request or changed the mapping store")
			}
		})
	}
}

// TestSyncCommitteeMembersDryRunMalformedCommitteeMapping verifies a dry run
// skips an unmapped member whose committee mapping has an extra field, as the
// run does, with no write and no v1 request.
func TestSyncCommitteeMembersDryRunMalformedCommitteeMapping(t *testing.T) {
	h := setupSyncMembersTest(t)
	h.seed(t, "committee.uid."+syncMembersCommitteeUID, syncMembersProjectSFID+":"+syncMembersCommitteeSFID+":extra")
	before, beforeV1 := h.snapshot(), maps.Clone(h.v1.data)

	result := syncMembersRun(t, true)
	if got := syncMembersOutcome(result); got != "skipped_"+skipCommitteeMappingInvalid {
		t.Fatalf("outcome = %s (%+v); want skipped_%s", got, result, skipCommitteeMappingInvalid)
	}
	if len(h.recordedRequests()) != 0 {
		t.Fatalf("dry run reached v1: %+v", h.recordedRequests())
	}
	if !reflect.DeepEqual(before, h.snapshot()) || !reflect.DeepEqual(beforeV1, h.v1.data) {
		t.Fatal("dry run wrote the mapping store or v1-objects")
	}
}

// TestSyncCommitteeMembersDryRunMissingProject verifies a dry run fails a
// mapped member that needs a PATCH when no mapping names its v1 project, as
// the run would, and reports would_update when the committee mapping does.
func TestSyncCommitteeMembersDryRunMissingProject(t *testing.T) {
	for _, tt := range []struct {
		name         string
		committeeUID string
		wantFailed   bool
	}{
		{name: "committee mapping supplies the project", committeeUID: syncMembersCommitteeUID},
		{name: "no committee mapping", committeeUID: syncMembersOtherCommUID, wantFailed: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := setupSyncMembersTest(t)
			h.members[syncMembersMemberUID] = syncMembersV2Member(syncMembersMemberUID, tt.committeeUID)
			h.seed(t, "committee_member.uid."+syncMembersMemberUID, ":"+syncMembersCommitteeSFID+":"+syncMembersContactSFID)
			record := syncMembersV1Record()
			record["title"] = "Former Title"
			h.seedV1Record(t, record)
			result := syncMembersRun(t, true, committeeMemberTarget{tt.committeeUID, syncMembersMemberUID})
			if tt.wantFailed && (result.Failed != 1 || result.WouldUpdate != 0) || !tt.wantFailed && (result.WouldUpdate != 1 || result.Failed != 0) {
				t.Fatalf("result = %+v", result)
			}
			if len(h.recordedRequests()) != 0 {
				t.Fatalf("dry run reached v1: %+v", h.recordedRequests())
			}
		})
	}
}

// TestSyncCommitteeMembersDryRunMissingCompanion verifies a dry run reports a
// recorded create that is missing its companion as would_replay and writes
// nothing.
func TestSyncCommitteeMembersDryRunMissingCompanion(t *testing.T) {
	h := setupSyncMembersTest(t)
	h.seedRecordedCreate(t)
	h.seed(t, "committee_member.uid."+syncMembersMemberUID, syncMembersProjectSFID+":"+syncMembersCommitteeSFID+":"+syncMembersContactSFID)
	before := h.snapshot()
	result := syncMembersRun(t, true)
	if result.WouldReplay != 1 || result.WouldUpdate != 0 || result.Failed != 0 {
		t.Fatalf("result = %+v", result)
	}
	if len(h.recordedRequests()) != 0 {
		t.Fatalf("dry run reached v1: %+v", h.recordedRequests())
	}
	if after := h.snapshot(); !reflect.DeepEqual(before, after) {
		t.Fatalf("dry run wrote the mapping store:\nbefore %v\nafter  %v", before, after)
	}
}

func TestReadOnlyMappingStoreRefusesWrites(t *testing.T) {
	store := readOnlyMappingStore{newFakeMappingStore()}
	ctx := t.Context()
	if _, err := store.Put(ctx, "k", []byte("v")); !errors.Is(err, errDryRunWrite) {
		t.Errorf("Put = %v", err)
	}
	if _, err := store.Create(ctx, "k", []byte("v")); !errors.Is(err, errDryRunWrite) {
		t.Errorf("Create = %v", err)
	}
	if _, err := store.Update(ctx, "k", []byte("v"), 1); !errors.Is(err, errDryRunWrite) {
		t.Errorf("Update = %v", err)
	}
	if err := store.Delete(ctx, "k"); !errors.Is(err, errDryRunWrite) {
		t.Errorf("Delete = %v", err)
	}
	if _, err := store.Get(ctx, "k"); !errors.Is(err, ErrKeyNotFound) {
		t.Errorf("Get = %v", err)
	}
}

// TestSyncCommitteeMembersRerun verifies a second run after the v1 write has
// replicated only no-ops.
func TestSyncCommitteeMembersRerun(t *testing.T) {
	h := setupSyncMembersTest(t)
	if got := syncMembersOutcome(syncMembersRun(t, false)); got != "created" {
		t.Fatalf("first run = %s", got)
	}
	posts := len(h.recordedRequests())
	h.seedV1Record(t, syncMembersV1Record())
	if got := syncMembersOutcome(syncMembersRun(t, false)); got != "noop" {
		t.Fatalf("second run = %s", got)
	}
	if len(h.recordedRequests()) != posts {
		t.Fatalf("second run sent %+v", h.recordedRequests()[posts:])
	}
}

func TestSyncCommitteeMembersSummaryAndExitCode(t *testing.T) {
	h := setupSyncMembersTest(t)
	h.members[syncMembersOtherMember] = syncMembersV2Member(syncMembersOtherMember, syncMembersOtherCommUID)
	result := syncCommitteeMembers(t.Context(), committeeMemberTargets{Duplicates: 2, Targets: []committeeMemberTarget{
		{syncMembersCommitteeUID, syncMembersMemberUID},
		{syncMembersCommitteeUID, syncMembersOtherMember}, // belongs to another committee
	}}, false)
	if result.Requested != 4 || result.Processed != 2 || result.Created != 1 || result.Failed != 1 || result.exitCode() != 1 {
		t.Fatalf("result = %+v", result)
	}
	fields := map[string]any{}
	kv := result.logFields()
	for i := 0; i+1 < len(kv); i += 2 {
		fields[kv[i].(string)] = kv[i+1]
	}
	if fields["created"] != 1 || fields["failed"] != 1 || fields["duplicates"] != 2 {
		t.Errorf("summary = %v", fields)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	interrupted := syncCommitteeMembers(ctx, committeeMemberTargets{Targets: []committeeMemberTarget{{syncMembersCommitteeUID, syncMembersMemberUID}}}, false)
	if !interrupted.Interrupted || interrupted.Processed != 0 || interrupted.exitCode() != 1 {
		t.Fatalf("interrupted = %+v", interrupted)
	}
	skipped := committeeMemberSyncResult{Skipped: map[string]int{skipV2MemberNotFound: 1}}
	if skipped.exitCode() != 0 {
		t.Fatal("a skip failed the run")
	}
}

// TestCurrentMemberDataMatchesIndexerShape verifies that the snake_case map
// currentMemberCreateData builds from the v2 API gives the update path the
// same PATCH as the committee-service indexer body for the same member.
func TestCurrentMemberDataMatchesIndexerShape(t *testing.T) {
	setupSyncMembersTest(t)
	tests := []struct {
		name    string
		mutate  func(m *committeeservice.CommitteeMemberFullWithReadonlyAttributes)
		indexer string
	}{
		{name: "full member", indexer: `{"uid":"` + syncMembersMemberUID + `","committee_uid":"` + syncMembersCommitteeUID + `","username":"first-last",` +
			`"email":"first.last@example.com","first_name":"First","last_name":"Last","job_title":"Engineer","appointed_by":"Community","status":"Active",` +
			`"role":{"name":"Chair","start_date":"2026-01-01","end_date":"2027-12-31"},` +
			`"voting":{"status":"Voting Rep","start_date":"2026-02-01","end_date":"2027-06-30"},` +
			`"organization":{"id":"` + testMemberOrgSFID + `","name":""}}`},
		{name: "empty optional fields", mutate: func(m *committeeservice.CommitteeMemberFullWithReadonlyAttributes) {
			m.JobTitle, m.Role, m.Voting, m.Organization = nil, nil, nil, nil
		}, indexer: `{"uid":"` + syncMembersMemberUID + `","committee_uid":"` + syncMembersCommitteeUID + `","username":"first-last",` +
			`"email":"first.last@example.com","first_name":"First","last_name":"Last","appointed_by":"Community","status":"Active",` +
			`"role":{"name":""},"voting":{"status":""},"organization":{"name":""}}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			member := syncMembersV2Member(syncMembersMemberUID, syncMembersCommitteeUID)
			if tt.mutate != nil {
				tt.mutate(member)
			}
			fetchMemberForCreate = func(context.Context, string, string) (*committeeservice.CommitteeMemberFullWithReadonlyAttributes, string, error) {
				return member, "etag", nil
			}
			current, err := currentMemberCreateData(t.Context(), syncMembersCommitteeUID, syncMembersMemberUID)
			if err != nil {
				t.Fatal(err)
			}
			var indexer map[string]any
			if err := json.Unmarshal([]byte(tt.indexer), &indexer); err != nil {
				t.Fatal(err)
			}
			fromCurrent, err := mapV2MemberUpdatePayload(t.Context(), current)
			if err != nil {
				t.Fatal(err)
			}
			fromIndexer, err := mapV2MemberUpdatePayload(t.Context(), indexer)
			if err != nil {
				t.Fatal(err)
			}
			a, _ := json.Marshal(fromCurrent)
			b, _ := json.Marshal(fromIndexer)
			if string(a) != string(b) {
				t.Errorf("PATCH from API data = %s\nPATCH from indexer = %s", a, b)
			}
			if v2MemberVotingUnset(current) != v2MemberVotingUnset(indexer) {
				t.Errorf("votingUnset differs: %v vs %v", v2MemberVotingUnset(current), v2MemberVotingUnset(indexer))
			}
		})
	}
}

// TestSyncCommitteeMembersDryRunMakesNoV1Calls runs every dry-run outcome
// against a v1 API that fails the test on any request, and checks that the
// would_update line names the differing fields without their values.
func TestSyncCommitteeMembersDryRunMakesNoV1Calls(t *testing.T) {
	h := setupSyncMembersTest(t)
	logs := captureLogs(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("dry run sent %s %s to v1", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(srv.Close)
	gateway, err := url.Parse(srv.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	cfg.LFXAPIGateway, v1HTTPClient = gateway, srv.Client()
	stub := stubOrgResolution(t, nil, nil, nil)

	const missingMember = "00000000-0000-4000-8000-0000000000e3"
	// syncMembersOtherMember is unmapped; syncMembersMemberUID is mapped and
	// its v1 title differs; missingMember is mapped but gone from v2.
	h.members[syncMembersOtherMember] = syncMembersV2Member(syncMembersOtherMember, syncMembersCommitteeUID)
	h.mapMember(t)
	record := syncMembersV1Record()
	record["title"] = "Former Title"
	h.seedV1Record(t, record)
	h.seed(t, "committee_member.uid."+missingMember, syncMembersProjectSFID+":"+syncMembersCommitteeSFID+":"+syncMembersContactSFID)
	before := h.snapshot()

	result := syncMembersRun(t, true,
		committeeMemberTarget{syncMembersCommitteeUID, syncMembersOtherMember},
		committeeMemberTarget{syncMembersCommitteeUID, syncMembersMemberUID},
		committeeMemberTarget{syncMembersCommitteeUID, missingMember})
	if result.WouldCreate != 1 || result.WouldUpdate != 1 || result.Skipped[skipV2MemberNotFound] != 1 || result.Failed != 0 {
		t.Fatalf("result = %+v", result)
	}
	if stub.creates != 0 || stub.domainSearches != 0 || stub.conflictFinds != 0 {
		t.Fatalf("dry run resolved an org: %+v", stub)
	}
	if after := h.snapshot(); !reflect.DeepEqual(before, after) {
		t.Fatalf("dry run wrote the mapping store:\nbefore %v\nafter  %v", before, after)
	}
	out := logs.String()
	if !strings.Contains(out, "result=would_update") || !strings.Contains(out, "differing_fields=[Title]") {
		t.Errorf("would_update line missing differing_fields=[Title]:\n%s", out)
	}
	if strings.Contains(out, "Former Title") || strings.Contains(out, syncMembersEmail) {
		t.Errorf("dry run logged a field value:\n%s", out)
	}
}

// TestSyncCommitteeMembersOrgErrorFailsMember verifies that an org error
// other than an unresolved create conflict fails the member with
// org_resolution_failed, before any member write, instead of syncing it
// without an organization.
func TestSyncCommitteeMembersOrgErrorFailsMember(t *testing.T) {
	for _, errCase := range []string{"create failure", "search error"} {
		for _, mapped := range []bool{false, true} {
			t.Run(errCase+map[bool]string{false: " on create", true: " on update"}[mapped], func(t *testing.T) {
				h := setupSyncMembersTest(t)
				logs := captureLogs(t)
				stub := stubOrgResolution(t, createStatusErr(http.StatusBadRequest, `{"Code":"400","Message":"Something went wrong"}`), nil, nil)
				if errCase == "search error" {
					searchV1B2CAccountByDomainFn = func(context.Context, string) (string, error) {
						return "", errors.New("synthetic database outage")
					}
				}
				h.members[syncMembersMemberUID].Organization.ID = nil
				h.members[syncMembersMemberUID].Organization.Name = ptr("Example Org")
				h.members[syncMembersMemberUID].Organization.Website = ptr("https://example.com")
				if mapped {
					h.mapMember(t)
				}
				result := syncMembersRun(t, false)
				if result.Failed != 1 || result.WithoutOrg != 0 || result.exitCode() != 1 {
					t.Fatalf("result = %+v; want one failure", result)
				}
				if !strings.Contains(logs.String(), " reason=org_resolution_failed ") {
					t.Errorf("logs missing reason org_resolution_failed:\n%s", logs.String())
				}
				if strings.Contains(logs.String(), "without an organization") {
					t.Errorf("member took the no-org fallback:\n%s", logs.String())
				}
				if requests := h.recordedRequests(); len(requests) != 0 {
					t.Errorf("requests = %+v; want none", requests)
				}
				if errCase == "create failure" && stub.creates != 1 {
					t.Errorf("org creates = %d; want 1", stub.creates)
				}
				for _, key := range []string{memberCreateResultKey(syncMembersMemberUID), v1CommitteeMemberWriteKey(syncMembersMemberUID)} {
					if h.hasKey(t, key) {
						t.Errorf("%s written before the org was resolved", key)
					}
				}
			})
		}
	}
}

// TestConflictOnlyOrgFallback verifies withConflictOnlyOrgFallback narrows
// the final-delivery fallback to an unresolved create conflict, and that the
// committee-events consumer's final delivery (no policy) still falls back on
// every org error.
func TestConflictOnlyOrgFallback(t *testing.T) {
	tests := []struct {
		name         string
		createErr    error
		policy       bool
		wantErr      bool
		wantFellBack bool
	}{
		{name: "conflict with policy falls back", createErr: createStatusErr(http.StatusConflict, conflictBodyName), policy: true, wantFellBack: true},
		{name: "failed create with policy fails", createErr: createStatusErr(http.StatusBadRequest, "{}"), policy: true, wantErr: true},
		{name: "failed create without policy falls back", createErr: createStatusErr(http.StatusBadRequest, "{}")},
		{name: "conflict without policy falls back", createErr: createStatusErr(http.StatusConflict, conflictBodyName)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setupSyncTest(t, http.StatusOK, "")
			captureLogs(t)
			stubOrgResolution(t, tt.createErr, nil, nil)
			ctx := withFinalCommitteeEventDelivery(t.Context())
			var policy *conflictOnlyOrgFallback
			if tt.policy {
				ctx, policy = withConflictOnlyOrgFallback(ctx)
			}
			got, err := resolveOrgIDOrFallback(ctx, map[string]any{}, "", "Example Org", "https://example.com")
			if got != "" || (err != nil) != tt.wantErr {
				t.Fatalf("resolveOrgIDOrFallback = %q, %v; want error %v", got, err, tt.wantErr)
			}
			if tt.wantErr && (!errors.Is(err, errOrgResolutionFailed) || !errors.Is(err, errV1OrgCreateFailed)) {
				t.Errorf("err = %v; want errOrgResolutionFailed wrapping errV1OrgCreateFailed", err)
			}
			if policy != nil && policy.Used() != tt.wantFellBack {
				t.Errorf("Used() = %v; want %v", policy.Used(), tt.wantFellBack)
			}
		})
	}
}

// TestSyncCommitteeMembersSignalFinishesMemberInFlight verifies that a
// signal during a member does not cancel its sync (its POST is still sent
// and recorded), stops the run before the next member, and marks the run
// interrupted, including when the member in flight is the last one.
func TestSyncCommitteeMembersSignalFinishesMemberInFlight(t *testing.T) {
	for _, last := range []bool{false, true} {
		t.Run(map[bool]string{false: "before the next member", true: "during the last member"}[last], func(t *testing.T) {
			h := setupSyncMembersTest(t)
			h.members[syncMembersOtherMember] = syncMembersV2Member(syncMembersOtherMember, syncMembersCommitteeUID)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			fetch := fetchMemberForCreate
			fetchMemberForCreate = func(fctx context.Context, committeeUID, memberUID string) (*committeeservice.CommitteeMemberFullWithReadonlyAttributes, string, error) {
				cancel() // SIGTERM arrives while the member is in flight.
				return fetch(fctx, committeeUID, memberUID)
			}
			targets := []committeeMemberTarget{{syncMembersCommitteeUID, syncMembersMemberUID}}
			if !last {
				targets = append(targets, committeeMemberTarget{syncMembersCommitteeUID, syncMembersOtherMember})
			}
			result := syncCommitteeMembers(ctx, committeeMemberTargets{Targets: targets}, false)
			if result.Created != 1 || result.Processed != 1 || !result.Interrupted || result.exitCode() != 1 {
				t.Fatalf("result = %+v; want the member in flight created, then interrupted", result)
			}
			h.assertMapping(t, "committee_member.uid."+syncMembersMemberUID, syncMembersProjectSFID+":"+syncMembersCommitteeSFID+":"+syncMembersContactSFID)
			if h.hasKey(t, "committee_member.uid."+syncMembersOtherMember) {
				t.Error("the run continued after the signal")
			}
		})
	}
}
