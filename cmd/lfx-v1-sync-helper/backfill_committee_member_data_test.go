// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	committeeservice "github.com/linuxfoundation/lfx-v2-committee-service/gen/committee_service"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/patrickmn/go-cache"
)

// Placeholder identifiers only; none of these exist anywhere.
const (
	mdCommitteeUID   = "11111111-1111-4111-8111-111111111111"
	mdOtherCommittee = "11111111-1111-4111-8111-999999999999"
	mdCommitteeSFID  = "44444444-4444-4444-8444-444444444444"
	mdProjectSFID    = "a0941000000AbCdAAA"
	mdContactSFID    = "0030000000000AAAAA"
	mdV1Editor       = "00500000000000AAAA"
)

func mdMemberUID(n int) string { return fmt.Sprintf("22222222-2222-4222-8222-%012d", n) }
func mdRecordSFID(n int) string {
	return fmt.Sprintf("33333333-3333-4333-8333-%012d", n)
}
func strp(s string) *string { return &s }

// mdFullMember returns a member with every writable field set to a distinct
// placeholder value and no voting start date.
func mdFullMember(n int) *committeeservice.CommitteeMemberFullWithReadonlyAttributes {
	m := &committeeservice.CommitteeMemberFullWithReadonlyAttributes{
		UID:             strp(mdMemberUID(n)),
		CommitteeUID:    strp(mdCommitteeUID),
		Username:        strp("placeholder-user"),
		Email:           strp("placeholder@example.invalid"),
		FirstName:       strp("First"),
		LastName:        strp("Last"),
		JobTitle:        strp("Title"),
		LinkedinProfile: strp("https://example.invalid/in/placeholder"),
		AppointedBy:     "Membership Entitlement",
		Status:          "Active",
		Organization: &struct {
			ID      *string
			Name    *string
			Website *string
		}{ID: strp("0010000000000AAAAA"), Name: strp("Placeholder Org"), Website: strp("example.invalid")},
	}
	m.Role = &struct {
		Name      string
		StartDate *string
		EndDate   *string
	}{Name: "Chair", StartDate: strp("2019-01-02"), EndDate: strp("2030-03-04")}
	m.Voting = &struct {
		Status    string
		StartDate *string
		EndDate   *string
	}{Status: "Voting Rep", EndDate: strp("2031-05-06")}
	return m
}

// cloneMember deep-copies a member.
func cloneMember(t *testing.T, m *committeeservice.CommitteeMemberFullWithReadonlyAttributes) *committeeservice.CommitteeMemberFullWithReadonlyAttributes {
	t.Helper()
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	out := &committeeservice.CommitteeMemberFullWithReadonlyAttributes{}
	if err := json.Unmarshal(b, out); err != nil {
		t.Fatal(err)
	}
	return out
}

// applyPayload stores an update payload on a member, as the service would.
func applyPayload(m *committeeservice.CommitteeMemberFullWithReadonlyAttributes, p *committeeservice.UpdateCommitteeMemberPayload) {
	m.Username, m.Email, m.FirstName, m.LastName = p.Username, &p.Email, p.FirstName, p.LastName
	m.JobTitle, m.LinkedinProfile, m.AppointedBy, m.Status = p.JobTitle, p.LinkedinProfile, p.AppointedBy, p.Status
	m.Role, m.Voting, m.Organization = nil, nil, nil
	if p.Role != nil {
		m.Role = &struct {
			Name      string
			StartDate *string
			EndDate   *string
		}{p.Role.Name, p.Role.StartDate, p.Role.EndDate}
	}
	if p.Voting != nil {
		m.Voting = &struct {
			Status    string
			StartDate *string
			EndDate   *string
		}{p.Voting.Status, p.Voting.StartDate, p.Voting.EndDate}
	}
	if p.Organization != nil {
		m.Organization = &struct {
			ID      *string
			Name    *string
			Website *string
		}{p.Organization.ID, p.Organization.Name, p.Organization.Website}
	}
}

// mdTest is a fake committee-service plus the sync harness's mapping store
// and v1-objects KV.
type mdTest struct {
	*syncTestHarness
	t         *testing.T
	members   map[string]*committeeservice.CommitteeMemberFullWithReadonlyAttributes
	etags     map[string]int
	updates   []*committeeservice.UpdateCommitteeMemberPayload
	listCalls int
	// updateErr, when set, is returned by the next update.
	updateErr error
	// failOnWrite fails the test on any update.
	failOnWrite bool
	// onUpdate runs before an update is applied.
	onUpdate func(p *committeeservice.UpdateCommitteeMemberPayload)
	// corruptAfterUpdate changes the stored member after an update so the
	// verify read differs.
	corruptAfterUpdate bool
	// afterUpdate, when set, edits the stored member after an update, as
	// committee-service enrichment would.
	afterUpdate func(m *committeeservice.CommitteeMemberFullWithReadonlyAttributes)
	waits       int
	readWaits   int
	// noETag makes the member read return no ETag.
	noETag bool
}

func setupMemberDataTest(t *testing.T) *mdTest {
	t.Helper()
	h := setupSyncTest(t, 200, "")
	mt := &mdTest{
		syncTestHarness: h,
		t:               t,
		members:         map[string]*committeeservice.CommitteeMemberFullWithReadonlyAttributes{},
		etags:           map[string]int{},
	}
	origClient, origCache := committeeClient, jwtTokenCache
	t.Cleanup(func() { committeeClient, jwtTokenCache = origClient, origCache })
	jwtTokenCache = cache.New(time.Minute, time.Minute)
	jwtTokenCache.Set("jwt-"+committeeServiceAudience+"-", "test-token", cache.DefaultExpiration)

	committeeClient = &committeeservice.Client{
		GetCommitteeMemberEndpoint: func(_ context.Context, req any) (any, error) {
			p := req.(*committeeservice.GetCommitteeMemberPayload)
			m, ok := mt.members[p.MemberUID]
			if !ok || stringPtrToString(m.CommitteeUID) != p.UID {
				return nil, &committeeservice.NotFoundError{Message: "not found"}
			}
			etag := strconv.Itoa(mt.etags[p.MemberUID])
			res := &committeeservice.GetCommitteeMemberResult{Member: cloneMember(t, m), Etag: &etag}
			if mt.noETag {
				res.Etag = nil
			}
			return res, nil
		},
		ListCommitteeMembersEndpoint: func(_ context.Context, req any) (any, error) {
			mt.listCalls++
			p := req.(*committeeservice.ListCommitteeMembersPayload)
			var out []*committeeservice.CommitteeMemberFullWithReadonlyAttributes
			for _, m := range mt.members {
				if stringPtrToString(m.CommitteeUID) == p.UID {
					out = append(out, cloneMember(t, m))
				}
			}
			slices.SortFunc(out, func(a, b *committeeservice.CommitteeMemberFullWithReadonlyAttributes) int {
				return strings.Compare(*a.UID, *b.UID)
			})
			return out, nil
		},
		UpdateCommitteeMemberEndpoint: func(_ context.Context, req any) (any, error) {
			p := req.(*committeeservice.UpdateCommitteeMemberPayload)
			if mt.failOnWrite {
				t.Errorf("unexpected committee member update for %s", p.MemberUID)
			}
			mt.updates = append(mt.updates, p)
			if mt.onUpdate != nil {
				mt.onUpdate(p)
			}
			if err := mt.updateErr; err != nil {
				mt.updateErr = nil
				return nil, err
			}
			m := mt.members[p.MemberUID]
			if stringPtrToString(p.IfMatch) != strconv.Itoa(mt.etags[p.MemberUID]) {
				return nil, &committeeservice.ConflictError{Message: "etag mismatch"}
			}
			applyPayload(m, p)
			if mt.corruptAfterUpdate {
				m.JobTitle = strp("changed by someone else")
			}
			if mt.afterUpdate != nil {
				mt.afterUpdate(m)
			}
			mt.etags[p.MemberUID]++
			return cloneMember(t, m), nil
		},
	}
	h.seed(t, "committee.sfid."+mdCommitteeSFID, mdCommitteeUID)
	return mt
}

// addMember registers member n in v2 and its v1 row and mappings. row
// overrides or adds v1 columns.
func (mt *mdTest) addMember(n int, member *committeeservice.CommitteeMemberFullWithReadonlyAttributes, row map[string]any) {
	mt.t.Helper()
	memberUID, recordSFID := mdMemberUID(n), mdRecordSFID(n)
	mt.members[memberUID] = member
	mt.etags[memberUID] = 1
	mt.seed(mt.t, committeeMemberRecordSFIDKey(memberUID), recordSFID)
	mt.seed(mt.t, "committee_member.sfid."+recordSFID, mdCommitteeUID+":"+memberUID)
	mt.seed(mt.t, "committee_member.uid."+memberUID, mdProjectSFID+":"+mdCommitteeSFID+":"+mdContactSFID)
	mt.setV1Row(recordSFID, mdV1Row(n, row))
}

// mdV1Row is member n's default v1 row with row's columns overridden or
// added; a nil value removes the column.
func mdV1Row(n int, row map[string]any) map[string]any {
	recordSFID := mdRecordSFID(n)
	v1Row := map[string]any{
		"sfid":                  recordSFID,
		"collaboration_name__c": mdCommitteeSFID,
		"contact_name__c":       mdContactSFID,
		"voting_status__c":      "Voting Rep",
		"votind_start_date__c":  "2020-05-01",
		"lastmodifiedbyid":      mdV1Editor,
	}
	for k, v := range row {
		if v == nil {
			delete(v1Row, k)
		} else {
			v1Row[k] = v
		}
	}
	return v1Row
}

// ListErr makes every committee listing fail with err.
func (mt *mdTest) ListErr(err error) {
	committeeClient.ListCommitteeMembersEndpoint = func(context.Context, any) (any, error) { return nil, err }
}

func (mt *mdTest) setV1Row(recordSFID string, row map[string]any) {
	mt.t.Helper()
	b, err := json.Marshal(row)
	if err != nil {
		mt.t.Fatal(err)
	}
	key := "platform-community__c." + recordSFID
	mt.v1.data[key] = b
	mt.v1.rev[key]++
}

func (mt *mdTest) opts(targets ...committeeMemberTarget) backfillMemberDataOpts {
	return mt.optsFields("voting_start_date", targets...)
}

// optsFields is opts with the --fields value given.
func (mt *mdTest) optsFields(fieldList string, targets ...committeeMemberTarget) backfillMemberDataOpts {
	fields, err := parseMemberDataFields(fieldList)
	if err != nil {
		mt.t.Fatal(err)
	}
	return backfillMemberDataOpts{
		fields:   fields,
		targets:  targets,
		wait:     func(context.Context) error { mt.waits++; return nil },
		readWait: func(context.Context) error { mt.readWaits++; return nil },
	}
}

func mdTarget(n int) committeeMemberTarget {
	return committeeMemberTarget{CommitteeUID: mdCommitteeUID, MemberUID: mdMemberUID(n)}
}

func (mt *mdTest) run(opts backfillMemberDataOpts) *backfillMemberDataResult {
	mt.t.Helper()
	res, err := backfillCommitteeMemberData(mt.t.Context(), opts)
	if err != nil {
		mt.t.Fatalf("backfillCommitteeMemberData: %v", err)
	}
	return res
}

func TestParseMemberDataFields(t *testing.T) {
	tests := []struct {
		in      string
		want    []string
		wantErr string
	}{
		{in: "voting_start_date", want: []string{"voting_start_date"}},
		{in: " voting_start_date , voting_start_date,", want: []string{"voting_start_date"}},
		{in: "job_title", want: []string{"job_title"}},
		{in: "voting_start_date,job_title", want: []string{"job_title", "voting_start_date"}},
		{in: "Job_Title", wantErr: "unknown field"},
		{in: "", wantErr: "at least one field"},
		{in: " , ", wantErr: "at least one field"},
		{in: "voting_start_date,organization", wantErr: `unknown field "organization"`},
		{in: "first_name", wantErr: "unknown field"},
		{in: "Voting_Start_Date", wantErr: "unknown field"},
	}
	for _, tc := range tests {
		t.Run(tc.in, func(t *testing.T) {
			fields, err := parseMemberDataFields(tc.in)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want containing %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var names []string
			for _, f := range fields {
				names = append(names, f.name)
			}
			if !slices.Equal(names, tc.want) {
				t.Errorf("fields = %v, want %v", names, tc.want)
			}
		})
	}
}

func TestComputeMemberDataChanges(t *testing.T) {
	fields, err := parseMemberDataFields("voting_start_date")
	if err != nil {
		t.Fatal(err)
	}
	withVoting := func(status string, start *string) *committeeservice.CommitteeMemberFullWithReadonlyAttributes {
		m := mdFullMember(1)
		m.Voting.Status, m.Voting.StartDate = status, start
		return m
	}
	noVoting := mdFullMember(1)
	noVoting.Voting = nil
	tests := []struct {
		name       string
		member     *committeeservice.CommitteeMemberFullWithReadonlyAttributes
		v1Start    any
		overwrite  bool
		wantChange string // value written, "" for none
		wantSkip   string
	}{
		{name: "fill empty v2", member: withVoting("Voting Rep", nil), v1Start: "2020-05-01", wantChange: "2020-05-01"},
		{name: "fill empty-string v2", member: withVoting("Observer", strp("")), v1Start: "2020-05-01", wantChange: "2020-05-01"},
		{name: "v1 datetime normalized", member: withVoting("Voting Rep", nil), v1Start: "2020-05-01T00:00:00Z", wantChange: "2020-05-01"},
		{name: "v2 set, no overwrite", member: withVoting("Voting Rep", strp("2019-01-01")), v1Start: "2020-05-01", wantSkip: "v2_set"},
		{name: "v2 set, overwrite", member: withVoting("Voting Rep", strp("2019-01-01")), v1Start: "2020-05-01", overwrite: true, wantChange: "2020-05-01"},
		{name: "equal, overwrite is noop", member: withVoting("Voting Rep", strp("2020-05-01T00:00:00Z")), v1Start: "2020-05-01", overwrite: true},
		{name: "equal, fill is noop", member: withVoting("Voting Rep", strp("2020-05-01")), v1Start: "2020-05-01"},
		{name: "v1 empty never clears", member: withVoting("Voting Rep", strp("2019-01-01")), v1Start: "", overwrite: true, wantSkip: "v1_empty"},
		{name: "v1 absent", member: withVoting("Voting Rep", nil), v1Start: nil, wantSkip: "v1_empty"},
		{name: "v1 placeholder None", member: withVoting("Voting Rep", nil), v1Start: "None", wantSkip: "v1_invalid"},
		{name: "v1 not a date", member: withVoting("Voting Rep", nil), v1Start: "2020-13-45", wantSkip: "v1_invalid"},
		{name: "voting status unset", member: withVoting("", nil), v1Start: "2020-05-01", wantSkip: "voting_status_unset"},
		{name: "voting status None", member: withVoting("None", nil), v1Start: "2020-05-01", wantSkip: "voting_status_unset"},
		{name: "no voting block", member: noVoting, v1Start: "2020-05-01", wantSkip: "voting_status_unset"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			row := map[string]any{}
			if tc.v1Start != nil {
				row["votind_start_date__c"] = tc.v1Start
			}
			changes, skips := computeMemberDataChanges(fields, tc.member, row, tc.overwrite)
			switch {
			case tc.wantChange == "" && len(changes) != 0:
				t.Errorf("changes = %+v, want none", changes)
			case tc.wantChange != "" && (len(changes) != 1 || changes[0].value != tc.wantChange):
				t.Errorf("changes = %+v, want one with %q", changes, tc.wantChange)
			}
			if got := skips["voting_start_date"]; got != tc.wantSkip {
				t.Errorf("skip = %q, want %q", got, tc.wantSkip)
			}
		})
	}
}

func TestComputeMemberDataChanges_FallbackColumn(t *testing.T) {
	fields, _ := parseMemberDataFields("voting_start_date")
	m := mdFullMember(1)
	changes, _ := computeMemberDataChanges(fields, m, map[string]any{"voting_start_date__c": "2018-07-08"}, false)
	if len(changes) != 1 || changes[0].value != "2018-07-08" {
		t.Fatalf("changes = %+v, want the fallback column's date", changes)
	}
}

// TestBackfillMemberData_FullReplaceEcho checks that the update is the current
// record with only the voting start date changed.
func TestBackfillMemberData_FullReplaceEcho(t *testing.T) {
	mt := setupMemberDataTest(t)
	before := mdFullMember(1)
	mt.addMember(1, cloneMember(t, before), nil)

	res := mt.run(mt.opts(mdTarget(1)))
	if res.updated != 1 || res.failures() != 0 {
		t.Fatalf("result = %+v, want one update", res)
	}
	if len(mt.updates) != 1 {
		t.Fatalf("updates = %d, want 1", len(mt.updates))
	}
	p := mt.updates[0]
	if diffs := memberPayloadDiffs(before, p); !slices.Equal(diffs, []string{"voting.start_date"}) {
		t.Errorf("payload differs from the current member in %v, want only voting.start_date", diffs)
	}
	if got := stringPtrToString(p.Voting.StartDate); got != "2020-05-01" {
		t.Errorf("voting start date = %q, want the v1 date", got)
	}
	// SkipEnrichment would make committee-service clear the stored avatar,
	// which the payload cannot carry.
	if p.SkipEnrichment {
		t.Error("SkipEnrichment = true, want false")
	}
	if got := stringPtrToString(p.IfMatch); got != "1" {
		t.Errorf("If-Match = %q, want the fetched ETag", got)
	}
	if p.UID != mdCommitteeUID || p.MemberUID != mdMemberUID(1) {
		t.Errorf("payload addresses %s/%s", p.UID, p.MemberUID)
	}
	if got := stringPtrToString(p.BearerToken); got != "test-token" {
		t.Errorf("token = %q, want the service principal's", got)
	}
	if mt.waits != 1 {
		t.Errorf("rate waits = %d, want 1", mt.waits)
	}
}

func TestBackfillMemberData_NilOptionalFieldsEcho(t *testing.T) {
	mt := setupMemberDataTest(t)
	m := mdFullMember(1)
	m.Username, m.JobTitle, m.LinkedinProfile, m.Organization, m.Role = nil, nil, nil, nil, nil
	mt.addMember(1, cloneMember(t, m), nil)
	res := mt.run(mt.opts(mdTarget(1)))
	if res.updated != 1 {
		t.Fatalf("result = %+v", res)
	}
	p := mt.updates[0]
	if p.Role != nil || p.Organization != nil || p.Username != nil || p.JobTitle != nil {
		t.Errorf("payload invented fields the member does not have: %+v", p)
	}
}

func TestBackfillMemberData_Guards(t *testing.T) {
	tests := []struct {
		name  string
		setup func(mt *mdTest)
		want  string // "noop", or the skipped reason
	}{
		{name: "voting status unset", setup: func(mt *mdTest) {
			m := mdFullMember(1)
			m.Voting.Status = ""
			mt.addMember(1, m, nil)
		}, want: memberDataNoop},
		{name: "voting status None", setup: func(mt *mdTest) {
			m := mdFullMember(1)
			m.Voting.Status = "None"
			mt.addMember(1, m, nil)
		}, want: memberDataNoop},
		{name: "already filled", setup: func(mt *mdTest) {
			m := mdFullMember(1)
			m.Voting.StartDate = strp("2020-05-01")
			mt.addMember(1, m, nil)
		}, want: memberDataNoop},
		{name: "v1 edited by helper", setup: func(mt *mdTest) {
			mt.addMember(1, mdFullMember(1), map[string]any{"lastmodifiedbyid": "synthetic-sync-client@clients"})
		}, want: "v1_edited_by_helper"},
		{name: "fresh v1_to_v2 marker", setup: func(mt *mdTest) {
			mt.addMember(1, mdFullMember(1), nil)
			mt.seed(mt.t, pendingMarkerKey(markerV1ToV2, markerOpUpdate, markerResourceCommitteeMember, mdMemberUID(1)), strconv.FormatInt(time.Now().Unix(), 10))
		}, want: "pending_marker"},
		{name: "recent v2_to_v1 write", setup: func(mt *mdTest) {
			mt.addMember(1, mdFullMember(1), nil)
			mt.seed(mt.t, v1CommitteeMemberWriteKey(mdMemberUID(1)), strconv.FormatInt(time.Now().Unix(), 10))
		}, want: "pending_marker"},
		{name: "member not found", setup: func(_ *mdTest) {}, want: "member_not_found"},
		{name: "member in another committee", setup: func(mt *mdTest) {
			m := mdFullMember(1)
			m.CommitteeUID = strp(mdOtherCommittee)
			mt.addMember(1, m, nil)
		}, want: "member_not_found"},
		{name: "no companion, contact-form reverse", setup: func(mt *mdTest) {
			mt.addMember(1, mdFullMember(1), nil)
			mt.seed(mt.t, committeeMemberRecordSFIDKey(mdMemberUID(1)), tombstoneMarker)
		}, want: "no_record_sfid"},
		{name: "not mapped", setup: func(mt *mdTest) {
			mt.addMember(1, mdFullMember(1), nil)
			mt.seed(mt.t, committeeMemberRecordSFIDKey(mdMemberUID(1)), tombstoneMarker)
			mt.seed(mt.t, "committee_member.uid."+mdMemberUID(1), tombstoneMarker)
		}, want: "not_mapped"},
		{name: "forward owned by another member", setup: func(mt *mdTest) {
			mt.addMember(1, mdFullMember(1), nil)
			mt.seed(mt.t, "committee_member.sfid."+mdRecordSFID(1), mdCommitteeUID+":"+mdMemberUID(7))
		}, want: "forward_not_self"},
		{name: "forward tombstoned", setup: func(mt *mdTest) {
			mt.addMember(1, mdFullMember(1), nil)
			mt.seed(mt.t, "committee_member.sfid."+mdRecordSFID(1), tombstoneMarker)
		}, want: "forward_not_self"},
		{name: "v1 row missing", setup: func(mt *mdTest) {
			mt.addMember(1, mdFullMember(1), nil)
			delete(mt.v1.data, "platform-community__c."+mdRecordSFID(1))
		}, want: "v1_missing"},
		{name: "v1 row deleted", setup: func(mt *mdTest) {
			mt.addMember(1, mdFullMember(1), map[string]any{"_sdc_deleted_at": "2026-01-01T00:00:00Z"})
		}, want: "v1_deleted"},
		{name: "v1 row on another committee", setup: func(mt *mdTest) {
			mt.addMember(1, mdFullMember(1), map[string]any{"collaboration_name__c": "55555555-5555-4555-8555-555555555555"})
		}, want: "v1_committee_mismatch"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mt := setupMemberDataTest(t)
			mt.failOnWrite = true
			tc.setup(mt)
			res := mt.run(mt.opts(mdTarget(1)))
			if res.failures() != 0 {
				t.Fatalf("failures = %v", res.failed)
			}
			if tc.want == memberDataNoop {
				if res.noop != 1 {
					t.Errorf("result = %+v, want noop", res)
				}
				return
			}
			if res.skipped[tc.want] != 1 {
				t.Errorf("skipped = %v, want %s", res.skipped, tc.want)
			}
		})
	}
}

func TestBackfillMemberData_LegacyReverseMappingRecord(t *testing.T) {
	mt := setupMemberDataTest(t)
	mt.addMember(1, mdFullMember(1), nil)
	// No companion; the legacy reverse mapping holds the record SFID.
	mt.seed(t, committeeMemberRecordSFIDKey(mdMemberUID(1)), tombstoneMarker)
	mt.seed(t, "committee_member.uid."+mdMemberUID(1), mdProjectSFID+":"+mdCommitteeSFID+":"+mdRecordSFID(1))
	res := mt.run(mt.opts(mdTarget(1)))
	if res.updated != 1 {
		t.Fatalf("result = %+v, want an update through the legacy reverse mapping", res)
	}
}

func TestBackfillMemberData_Overwrite(t *testing.T) {
	for _, overwrite := range []bool{false, true} {
		t.Run(fmt.Sprint("overwrite=", overwrite), func(t *testing.T) {
			mt := setupMemberDataTest(t)
			m := mdFullMember(1)
			m.Voting.StartDate = strp("2019-01-01")
			mt.addMember(1, m, nil)
			opts := mt.opts(mdTarget(1))
			opts.overwrite = overwrite
			res := mt.run(opts)
			if overwrite {
				if res.updated != 1 || stringPtrToString(mt.members[mdMemberUID(1)].Voting.StartDate) != "2020-05-01" {
					t.Fatalf("result = %+v, want the v2 date replaced", res)
				}
				return
			}
			if res.noop != 1 || len(mt.updates) != 0 {
				t.Fatalf("result = %+v, updates = %d; want noop", res, len(mt.updates))
			}
		})
	}
}

func TestBackfillMemberData_PendingMarker(t *testing.T) {
	markerKey := pendingMarkerKey(markerV1ToV2, markerOpUpdate, markerResourceCommitteeMember, mdMemberUID(1))

	t.Run("written before the update and kept for the echo", func(t *testing.T) {
		mt := setupMemberDataTest(t)
		mt.addMember(1, mdFullMember(1), nil)
		mt.onUpdate = func(*committeeservice.UpdateCommitteeMemberPayload) {
			if _, err := mt.store.Get(t.Context(), markerKey); err != nil {
				t.Errorf("marker not written before the update: %v", err)
			}
		}
		res := mt.run(mt.opts(mdTarget(1)))
		if res.updated != 1 {
			t.Fatalf("result = %+v", res)
		}
		if _, err := mt.store.Get(t.Context(), markerKey); err != nil {
			t.Errorf("marker removed after a successful update: %v", err)
		}
	})

	t.Run("deleted when the update is definitively rejected", func(t *testing.T) {
		mt := setupMemberDataTest(t)
		mt.addMember(1, mdFullMember(1), nil)
		mt.updateErr = &committeeservice.BadRequestError{Message: "placeholder@example.invalid rejected"}
		res := mt.run(mt.opts(mdTarget(1)))
		if res.failed["update"] != 1 {
			t.Fatalf("failed = %v, want update", res.failed)
		}
		if _, err := mt.store.Get(t.Context(), markerKey); err == nil {
			t.Error("marker left after a rejected update")
		}
	})

	t.Run("kept when the update outcome is unknown", func(t *testing.T) {
		mt := setupMemberDataTest(t)
		mt.addMember(1, mdFullMember(1), nil)
		mt.updateErr = &committeeservice.InternalServerError{Message: "boom"}
		res := mt.run(mt.opts(mdTarget(1)))
		if res.failed["update"] != 1 {
			t.Fatalf("failed = %v, want update", res.failed)
		}
		if _, err := mt.store.Get(t.Context(), markerKey); err != nil {
			t.Errorf("marker removed after an ambiguous failure: %v", err)
		}
	})

	t.Run("no update without a marker", func(t *testing.T) {
		mt := setupMemberDataTest(t)
		mt.addMember(1, mdFullMember(1), nil)
		mt.failOnWrite = true
		mt.store.nextPutErr = fmt.Errorf("store down")
		res := mt.run(mt.opts(mdTarget(1)))
		if res.failed["marker_write"] != 1 {
			t.Fatalf("failed = %v, want marker_write", res.failed)
		}
	})
}

func TestBackfillMemberData_ETagConflict(t *testing.T) {
	mt := setupMemberDataTest(t)
	mt.addMember(1, mdFullMember(1), nil)
	// Another writer changes the member between our read and our update.
	mt.onUpdate = func(*committeeservice.UpdateCommitteeMemberPayload) { mt.etags[mdMemberUID(1)]++ }
	res := mt.run(mt.opts(mdTarget(1)))
	if res.failed["etag_conflict"] != 1 || res.updated != 0 {
		t.Fatalf("result = %+v, want etag_conflict", res)
	}
	if mt.members[mdMemberUID(1)].Voting.StartDate != nil {
		t.Error("member changed despite the conflict")
	}
	markerKey := pendingMarkerKey(markerV1ToV2, markerOpUpdate, markerResourceCommitteeMember, mdMemberUID(1))
	if _, err := mt.store.Get(t.Context(), markerKey); err == nil {
		t.Error("marker left after a conflict")
	}
	if len(mt.updates) != 1 {
		t.Errorf("updates = %d, want no retry", len(mt.updates))
	}
}

func TestBackfillMemberData_VerifyMismatch(t *testing.T) {
	mt := setupMemberDataTest(t)
	mt.addMember(1, mdFullMember(1), nil)
	mt.corruptAfterUpdate = true
	res := mt.run(mt.opts(mdTarget(1)))
	if res.failed["verify_mismatch"] != 1 {
		t.Fatalf("failed = %v, want verify_mismatch", res.failed)
	}
}

// TestBackfillMemberData_VerifyAllowsEnrichment checks that verify accepts
// what committee-service enrichment sets on an update (the username, and a
// name the payload left empty) and still catches any other change.
func TestBackfillMemberData_VerifyAllowsEnrichment(t *testing.T) {
	type member = committeeservice.CommitteeMemberFullWithReadonlyAttributes
	tests := []struct {
		name       string
		before     func(m *member)
		after      func(m *member)
		wantFailed string
	}{
		{name: "username resolved from email", after: func(m *member) { m.Username = strp("enriched-user") }},
		{name: "username cleared", after: func(m *member) { m.Username = nil }},
		{name: "empty first name filled", before: func(m *member) { m.FirstName = strp("") },
			after: func(m *member) { m.FirstName = strp("Enriched") }},
		{name: "empty last name filled", before: func(m *member) { m.LastName = nil },
			after: func(m *member) { m.LastName = strp("Enriched") }},
		{name: "sent first name changed", after: func(m *member) { m.FirstName = strp("Other") }, wantFailed: "verify_mismatch"},
		{name: "voting start date not written", after: func(m *member) { m.Voting.StartDate = nil }, wantFailed: "verify_mismatch"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mt := setupMemberDataTest(t)
			m := mdFullMember(1)
			if tc.before != nil {
				tc.before(m)
			}
			mt.addMember(1, m, nil)
			mt.afterUpdate = tc.after
			res := mt.run(mt.opts(mdTarget(1)))
			if tc.wantFailed != "" {
				if res.failed[tc.wantFailed] != 1 {
					t.Fatalf("failed = %v, want %s", res.failed, tc.wantFailed)
				}
				return
			}
			if res.updated != 1 || res.failures() != 0 {
				t.Fatalf("result = %+v, want one update", res)
			}
		})
	}
}

func TestBackfillMemberData_DryRunWritesNothing(t *testing.T) {
	mt := setupMemberDataTest(t)
	mt.failOnWrite = true
	for n := 1; n <= 3; n++ {
		mt.addMember(n, mdFullMember(n), nil)
	}
	putCalls, createCalls, updateCalls, deleteCalls := mt.store.putCalls, mt.store.createCalls, mt.store.updateCalls, mt.store.deleteCalls
	v1Before := map[string]string{}
	for k, v := range mt.v1.data {
		v1Before[k] = string(v)
	}
	opts := mt.opts(mdTarget(1), mdTarget(2), mdTarget(3))
	opts.dryRun = true
	res := mt.run(opts)
	if res.wouldUpdate != 3 || res.updated != 0 {
		t.Fatalf("result = %+v, want three would_update", res)
	}
	if mt.store.putCalls != putCalls || mt.store.createCalls != createCalls || mt.store.updateCalls != updateCalls || mt.store.deleteCalls != deleteCalls {
		t.Error("dry run wrote to the mapping store")
	}
	for k, v := range mt.v1.data {
		if v1Before[k] != string(v) {
			t.Errorf("dry run changed v1-objects %s", k)
		}
	}
	if mt.waits != 0 {
		t.Errorf("dry run waited on the rate limiter %d times", mt.waits)
	}
}

func TestBackfillMemberData_Limit(t *testing.T) {
	for _, dryRun := range []bool{false, true} {
		t.Run(fmt.Sprint("dry_run=", dryRun), func(t *testing.T) {
			mt := setupMemberDataTest(t)
			// Member 1 is already filled (noop) and does not use the budget.
			filled := mdFullMember(1)
			filled.Voting.StartDate = strp("2020-05-01")
			mt.addMember(1, filled, nil)
			for n := 2; n <= 5; n++ {
				mt.addMember(n, mdFullMember(n), nil)
			}
			opts := mt.opts(mdTarget(1), mdTarget(2), mdTarget(3), mdTarget(4), mdTarget(5))
			opts.limit, opts.dryRun = 2, dryRun
			res := mt.run(opts)
			if res.noop != 1 || res.updated+res.wouldUpdate != 2 || res.skipped["limit"] != 2 {
				t.Fatalf("result = %+v, want 1 noop, 2 writes, 2 skipped_limit", res)
			}
			wantWaits := 2
			if dryRun {
				wantWaits = 0
			}
			if mt.waits != wantWaits {
				t.Errorf("waits = %d, want %d (one per write)", mt.waits, wantWaits)
			}
		})
	}
}

func TestBackfillMemberData_CommitteeScope(t *testing.T) {
	mt := setupMemberDataTest(t)
	for n := 1; n <= 3; n++ {
		mt.addMember(n, mdFullMember(n), nil)
	}
	opts := mt.opts(mdTarget(2))
	opts.committees = []string{mdCommitteeUID}
	res := mt.run(opts)
	if mt.listCalls != 1 {
		t.Errorf("list calls = %d, want 1", mt.listCalls)
	}
	if res.targets != 3 || res.duplicates != 1 || res.updated != 3 {
		t.Fatalf("result = %+v, want 3 targets (1 duplicate) all updated", res)
	}
}

func TestBackfillMemberData_InterruptedStops(t *testing.T) {
	mt := setupMemberDataTest(t)
	mt.addMember(1, mdFullMember(1), nil)
	mt.addMember(2, mdFullMember(2), nil)
	ctx, cancel := context.WithCancel(t.Context())
	opts := mt.opts(mdTarget(1), mdTarget(2))
	opts.wait = func(context.Context) error { cancel(); return nil }
	res, err := backfillCommitteeMemberData(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	if !res.interrupted {
		t.Error("interrupted = false")
	}
	if res.updated+res.failures() != 1 {
		t.Errorf("result = %+v, want the second member not processed", res)
	}
}

func TestPrepareBackfillMemberData(t *testing.T) {
	base := prepareMemberDataInput{fields: "voting_start_date", committeeMembers: mdCommitteeUID + ":" + mdMemberUID(1)}
	tests := []struct {
		name    string
		mod     func(in *prepareMemberDataInput)
		wantErr string
		check   func(t *testing.T, o backfillMemberDataOpts)
	}{
		{name: "defaults", check: func(t *testing.T, o backfillMemberDataOpts) {
			if o.limit != 0 || o.emitRate != defaultMemberDataEmitRate || o.overwrite || len(o.targets) != 1 {
				t.Errorf("opts = %+v", o)
			}
		}},
		{name: "explicit limit and rate", mod: func(in *prepareMemberDataInput) {
			in.limit, in.limitSet, in.emitRate, in.emitRateSet = 5, true, 0.5, true
		}, check: func(t *testing.T, o backfillMemberDataOpts) {
			if o.limit != 5 || o.emitRate != 0.5 {
				t.Errorf("opts = %+v", o)
			}
		}},
		{name: "no scope", mod: func(in *prepareMemberDataInput) { in.committeeMembers = "" }, wantErr: "needs a scope"},
		{name: "committee scope only", mod: func(in *prepareMemberDataInput) {
			in.committeeMembers, in.committees = "", mdCommitteeUID+","+mdCommitteeUID
		}, check: func(t *testing.T, o backfillMemberDataOpts) {
			if !slices.Equal(o.committees, []string{mdCommitteeUID}) {
				t.Errorf("committees = %v", o.committees)
			}
		}},
		{name: "committee sfid rejected", mod: func(in *prepareMemberDataInput) { in.committees = "a0941000000AbCdAAA" }, wantErr: "v2 committee UID"},
		{name: "unknown field", mod: func(in *prepareMemberDataInput) { in.fields = "organization" }, wantErr: "unknown field"},
		{name: "bad pair", mod: func(in *prepareMemberDataInput) { in.committeeMembers = "nope" }, wantErr: "--committee-members entry 1"},
		{name: "zero rate", mod: func(in *prepareMemberDataInput) { in.emitRate, in.emitRateSet = 0, true }, wantErr: "--emit-rate"},
		{name: "negative limit", mod: func(in *prepareMemberDataInput) { in.limit, in.limitSet = -1, true }, wantErr: "--limit"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			in := base
			if tc.mod != nil {
				tc.mod(&in)
			}
			o, err := prepareBackfillMemberData(in)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want containing %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if tc.check != nil {
				tc.check(t, o)
			}
		})
	}
}

func TestCommitteeErrorKindNeverEchoesMessage(t *testing.T) {
	err := wrapCommitteeServiceError("op", &committeeservice.BadRequestError{Message: "placeholder@example.invalid is invalid"})
	got := committeeErrorKind(err)
	if strings.Contains(got, "@") || got != "committee-service error: bad_request" {
		t.Errorf("kind = %q", got)
	}
}

func TestBackfillMemberData_NoETagNoWrite(t *testing.T) {
	mt := setupMemberDataTest(t)
	mt.addMember(1, mdFullMember(1), nil)
	mt.noETag, mt.failOnWrite = true, true
	res := mt.run(mt.opts(mdTarget(1)))
	if res.failed["no_etag"] != 1 {
		t.Fatalf("failed = %v, want no_etag", res.failed)
	}
}

func TestBackfillMemberData_V2ToV1RecordReadError(t *testing.T) {
	mt := setupMemberDataTest(t)
	mt.addMember(1, mdFullMember(1), nil)
	mt.failOnWrite = true
	// Fail only the read of the v2->v1 write record.
	key := v1CommitteeMemberWriteKey(mdMemberUID(1))
	store := &failingGetStore{fakeMappingStore: mt.store, failKey: key}
	mappingStore = store
	res := mt.run(mt.opts(mdTarget(1)))
	if res.failed["marker_read"] != 1 {
		t.Fatalf("result = %+v, want failed marker_read", res)
	}
}

// failingGetStore fails Get for one key.
type failingGetStore struct {
	*fakeMappingStore
	failKey string
}

func (s *failingGetStore) Get(ctx context.Context, key string) (MappingEntry, error) {
	if key == s.failKey {
		return MappingEntry{}, fmt.Errorf("store unavailable")
	}
	return s.fakeMappingStore.Get(ctx, key)
}

func TestBackfillMemberData_LimitCountsFailedAttempts(t *testing.T) {
	mt := setupMemberDataTest(t)
	for n := 1; n <= 3; n++ {
		mt.addMember(n, mdFullMember(n), nil)
	}
	mt.failOnWrite = true
	mt.store.putHook = func(context.Context) { mt.store.nextPutErr = fmt.Errorf("store down") }
	opts := mt.opts(mdTarget(1), mdTarget(2), mdTarget(3))
	opts.limit = 1
	res := mt.run(opts)
	if res.failed["marker_write"] != 1 || res.skipped["limit"] != 2 {
		t.Fatalf("result = %+v, want one marker_write failure then the limit", res)
	}
}

// TestBackfillMemberData_RecheckAfterWait checks that a change made while the
// member waits on the write limiter (a v2->v1 PATCH landing, a live v1->v2
// write starting, or a v1 edit) skips the member with no marker and no update,
// and that the skip counts against --limit like any write attempt.
func TestBackfillMemberData_RecheckAfterWait(t *testing.T) {
	markerKey := pendingMarkerKey(markerV1ToV2, markerOpUpdate, markerResourceCommitteeMember, mdMemberUID(1))
	now := func() string { return strconv.FormatInt(time.Now().Unix(), 10) }
	tests := []struct {
		name string
		// during runs inside the rate wait.
		during func(mt *mdTest)
		want   string // skipped reason, or "" for an update
	}{
		{name: "nothing changes", during: func(*mdTest) {}},
		{name: "v1_to_v2 marker written", during: func(mt *mdTest) {
			mt.seed(mt.t, markerKey, now())
		}, want: "pending_marker"},
		{name: "v2_to_v1 write recorded", during: func(mt *mdTest) {
			mt.seed(mt.t, v1CommitteeMemberWriteKey(mdMemberUID(1)), now())
		}, want: "pending_marker"},
		{name: "v1 date cleared", during: func(mt *mdTest) {
			mt.setV1Row(mdRecordSFID(1), mdV1Row(1, map[string]any{"votind_start_date__c": ""}))
		}, want: "v1_changed_during_wait"},
		{name: "v1 date changed", during: func(mt *mdTest) {
			mt.setV1Row(mdRecordSFID(1), mdV1Row(1, map[string]any{"votind_start_date__c": "2021-02-03"}))
		}, want: "v1_changed_during_wait"},
		{name: "v1 row moved to another committee", during: func(mt *mdTest) {
			mt.setV1Row(mdRecordSFID(1), mdV1Row(1, map[string]any{"collaboration_name__c": "55555555-5555-4555-8555-555555555555"}))
		}, want: "v1_changed_during_wait"},
		{name: "v1 row edited by the helper", during: func(mt *mdTest) {
			mt.setV1Row(mdRecordSFID(1), mdV1Row(1, map[string]any{"lastmodifiedbyid": "synthetic-sync-client@clients"}))
		}, want: "v1_edited_by_helper"},
		{name: "v1 row deleted", during: func(mt *mdTest) {
			mt.setV1Row(mdRecordSFID(1), mdV1Row(1, map[string]any{"_sdc_deleted_at": "2026-01-01T00:00:00Z"}))
		}, want: "v1_deleted"},
		{name: "v1 row missing", during: func(mt *mdTest) {
			delete(mt.v1.data, "platform-community__c."+mdRecordSFID(1))
		}, want: "v1_missing"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mt := setupMemberDataTest(t)
			mt.addMember(1, mdFullMember(1), nil)
			mt.addMember(2, mdFullMember(2), nil)
			mt.failOnWrite = tc.want != ""
			opts := mt.opts(mdTarget(1), mdTarget(2))
			opts.limit = 1
			putsAfterWait := -1
			opts.wait = func(context.Context) error {
				mt.waits++
				if mt.waits == 1 {
					tc.during(mt)
					putsAfterWait = mt.store.putCalls
				}
				return nil
			}
			res := mt.run(opts)
			if res.failures() != 0 {
				t.Fatalf("failures = %v", res.failed)
			}
			// Member 2 is never reached for writing: member 1 used the budget.
			if res.skipped["limit"] != 1 {
				t.Errorf("skipped = %v, want member 2 skipped by the limit", res.skipped)
			}
			if tc.want == "" {
				if res.updated != 1 {
					t.Fatalf("result = %+v, want one update", res)
				}
				return
			}
			if res.skipped[tc.want] != 1 || res.updated != 0 || len(mt.updates) != 0 {
				t.Fatalf("result = %+v, updates = %d; want skipped %s and no update", res, len(mt.updates), tc.want)
			}
			if mt.store.putCalls != putsAfterWait {
				t.Errorf("mapping store puts after the wait = %d, want none (no marker written)", mt.store.putCalls-putsAfterWait)
			}
		})
	}
}

// countingV1KV counts v1-objects Gets.
type countingV1KV struct {
	*fakeKV
	gets int
}

func (c *countingV1KV) Get(ctx context.Context, key string) (jetstream.KeyValueEntry, error) {
	c.gets++
	return c.fakeKV.Get(ctx, key)
}

// TestBackfillMemberData_ReadsArePaced checks that every store read
// (mapping store, pending markers and v1-objects) waits on the read limiter
// once, so the run's read rate stays at the limit however many reads a member
// takes.
func TestBackfillMemberData_ReadsArePaced(t *testing.T) {
	// Six store reads reach the change check: record-sfid companion, forward
	// mapping, v1 row, committee mapping, update marker and v2->v1 write record.
	// A live write re-reads the update marker, the v2->v1 write record and the
	// v1 row after the rate wait.
	const readsToChangeCheck, rereadsAfterWait = 6, 3
	tests := []struct {
		name      string
		dryRun    bool
		legacy    bool
		wantReads int
	}{
		{name: "live update", wantReads: readsToChangeCheck + rereadsAfterWait},
		{name: "dry run", dryRun: true, wantReads: readsToChangeCheck},
		// The legacy reverse mapping is read when the companion is absent.
		{name: "legacy reverse mapping", legacy: true, wantReads: readsToChangeCheck + 1 + rereadsAfterWait},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mt := setupMemberDataTest(t)
			mt.addMember(1, mdFullMember(1), nil)
			if tt.legacy {
				mt.seed(t, committeeMemberRecordSFIDKey(mdMemberUID(1)), tombstoneMarker)
				mt.seed(t, "committee_member.uid."+mdMemberUID(1), mdProjectSFID+":"+mdCommitteeSFID+":"+mdRecordSFID(1))
			}
			v1 := &countingV1KV{fakeKV: mt.v1}
			v1KV = v1
			mt.store.getCalls = 0
			opts := mt.opts(mdTarget(1))
			opts.dryRun = tt.dryRun
			res := mt.run(opts)
			if res.updated+res.wouldUpdate != 1 {
				t.Fatalf("result = %+v, want the member to reach the change check", res)
			}
			reads := mt.store.getCalls + v1.gets
			if reads != tt.wantReads {
				t.Errorf("store reads = %d, want %d", reads, tt.wantReads)
			}
			if mt.readWaits != reads {
				t.Errorf("read waits = %d, want one per store read (%d)", mt.readWaits, reads)
			}
		})
	}
}

// TestBackfillMemberData_ReadsArePacedAcrossMembers checks the waits across a
// run that mixes a no-op, a change and a member missing from v2 (an HTTP
// read only, which is not paced).
func TestBackfillMemberData_ReadsArePacedAcrossMembers(t *testing.T) {
	mt := setupMemberDataTest(t)
	filled := mdFullMember(1)
	filled.Voting.StartDate = strp("2020-05-01")
	mt.addMember(1, filled, nil)
	mt.addMember(2, mdFullMember(2), nil)
	v1 := &countingV1KV{fakeKV: mt.v1}
	v1KV = v1
	mt.store.getCalls = 0
	opts := mt.opts(mdTarget(1), mdTarget(2), mdTarget(3))
	opts.dryRun = true
	res := mt.run(opts)
	if res.noop != 1 || res.wouldUpdate != 1 || res.skipped["member_not_found"] != 1 {
		t.Fatalf("result = %+v, want one noop, one would_update and one member_not_found", res)
	}
	reads := mt.store.getCalls + v1.gets
	if reads != 12 || mt.readWaits != reads {
		t.Errorf("store reads = %d, read waits = %d, want 12 each", reads, mt.readWaits)
	}
}

// TestBackfillMemberData_ReadWaitInterrupts checks that a failed read wait
// stops the run without counting the member.
func TestBackfillMemberData_ReadWaitInterrupts(t *testing.T) {
	mt := setupMemberDataTest(t)
	mt.addMember(1, mdFullMember(1), nil)
	mt.addMember(2, mdFullMember(2), nil)
	mt.failOnWrite = true
	opts := mt.opts(mdTarget(1), mdTarget(2))
	calls := 0
	opts.readWait = func(context.Context) error {
		calls++
		if calls == 3 {
			return context.Canceled
		}
		return nil
	}
	res := mt.run(opts)
	if !res.interrupted || res.failures() != 0 || res.updated != 0 || calls != 3 {
		t.Fatalf("result = %+v, waits = %d, want an interrupted run with no counted member", res, calls)
	}
}

func TestBackfillMemberData_ListErrorHidesMessage(t *testing.T) {
	mt := setupMemberDataTest(t)
	mt.ListErr(&committeeservice.InternalServerError{Message: "placeholder@example.invalid"})
	opts := mt.opts()
	opts.committees = []string{mdCommitteeUID}
	_, err := backfillCommitteeMemberData(t.Context(), opts)
	if err == nil || strings.Contains(err.Error(), "@") {
		t.Fatalf("err = %v, want a listing error without the service message", err)
	}
}

func TestMemberPayloadDiffs_EmailCaseInsensitive(t *testing.T) {
	m := mdFullMember(1)
	p := memberToUpdatePayload(m, mdCommitteeUID, mdMemberUID(1), "1")
	p.Email = " PLACEHOLDER@Example.Invalid "
	if diffs := memberPayloadDiffs(m, p); len(diffs) != 0 {
		t.Errorf("diffs = %v, want none for an email that differs only in case and spaces", diffs)
	}
}

func TestComputeMemberDataChanges_JobTitle(t *testing.T) {
	fields, err := parseMemberDataFields("job_title")
	if err != nil {
		t.Fatal(err)
	}
	at200 := strings.Repeat("é", 199) + "x"
	over200 := strings.Repeat("a", 201)
	tests := []struct {
		name       string
		v2         *string
		v1         any // nil: no title column
		overwrite  bool
		wantChange string // value written, "" for none
		wantSkip   string
	}{
		{name: "v1 dash never copied", v2: nil, v1: "-", wantSkip: "v1_empty"},
		{name: "v1 dash never copied, overwrite", v2: strp("Title A"), v1: "-", overwrite: true, wantSkip: "v1_empty"},
		{name: "v1 padded dash", v2: strp(""), v1: "  -  ", wantSkip: "v1_empty"},
		{name: "v1 empty", v2: nil, v1: "", wantSkip: "v1_empty"},
		{name: "v1 whitespace only", v2: nil, v1: "   ", wantSkip: "v1_empty"},
		{name: "v1 absent", v2: nil, v1: nil, wantSkip: "v1_empty"},
		{name: "v1 not a string", v2: nil, v1: 42, wantSkip: "v1_empty"},
		{name: "v2 nil filled", v2: nil, v1: "Title A", wantChange: "Title A"},
		{name: "v2 empty filled", v2: strp(""), v1: "Title A", wantChange: "Title A"},
		{name: "v2 dash filled without overwrite", v2: strp("-"), v1: "Title A", wantChange: "Title A"},
		{name: "v2 padded dash filled without overwrite", v2: strp(" - "), v1: "Title A", wantChange: "Title A"},
		{name: "both set and different", v2: strp("Title B"), v1: "Title A", wantSkip: "v2_set"},
		{name: "both set and different, overwrite", v2: strp("Title B"), v1: "Title A", overwrite: true, wantChange: "Title A"},
		{name: "case only", v2: strp("title a"), v1: "Title A", wantSkip: "v2_set"},
		{name: "case only, overwrite", v2: strp("title a"), v1: "Title A", overwrite: true, wantChange: "Title A"},
		{name: "equal after trim is noop", v2: strp("Title A"), v1: " Title A ", overwrite: true},
		{name: "padded v2 equal is noop", v2: strp(" Title A\t"), v1: "Title A"},
		{name: "padded v1 written trimmed", v2: nil, v1: "\tTitle A  ", wantChange: "Title A"},
		{name: "200 characters written", v2: nil, v1: at200, wantChange: at200},
		{name: "over 200 characters skipped", v2: nil, v1: over200, wantSkip: "v1_too_long"},
		{name: "201 multibyte characters skipped", v2: nil, v1: strings.Repeat("é", 201), wantSkip: "v1_too_long"},
		{name: "under 200 characters but over 200 bytes written", v2: nil, v1: strings.Repeat("é", 150), wantChange: strings.Repeat("é", 150)},
		{name: "padding-only difference, overwrite is noop", v2: strp("Title A  "), v1: "  Title A", overwrite: true},
		{name: "over 200 characters skipped, overwrite", v2: strp("Title B"), v1: over200, overwrite: true, wantSkip: "v1_too_long"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := mdFullMember(1)
			m.JobTitle = tc.v2
			row := map[string]any{}
			if tc.v1 != nil {
				row["title"] = tc.v1
			}
			changes, skips := computeMemberDataChanges(fields, m, row, tc.overwrite)
			switch {
			case tc.wantChange == "" && len(changes) != 0:
				t.Errorf("changes = %+v, want none", changes)
			case tc.wantChange != "" && (len(changes) != 1 || changes[0].value != tc.wantChange):
				t.Errorf("changes = %+v, want one with %q", changes, tc.wantChange)
			}
			if got := skips["job_title"]; got != tc.wantSkip {
				t.Errorf("skip = %q, want %q", got, tc.wantSkip)
			}
		})
	}
}

func TestMemberDataValidErrors(t *testing.T) {
	ok, err := memberDataFields["job_title"].valid(strings.Repeat("a", 201))
	if ok || !errors.Is(err, errMemberDataV1TooLong) {
		t.Fatalf("valid = %v, %v; want false, errMemberDataV1TooLong", ok, err)
	}
	if strings.Contains(err.Error(), "aaa") {
		t.Errorf("error echoes the value: %v", err)
	}
	if ok, err := memberDataFields["job_title"].valid("Title A"); !ok || err != nil {
		t.Errorf("valid = %v, %v; want true, nil", ok, err)
	}
	ok, err = memberDataFields["voting_start_date"].valid("None")
	if ok || !errors.Is(err, errMemberDataV1Invalid) {
		t.Errorf("valid = %v, %v; want false, errMemberDataV1Invalid", ok, err)
	}
}

func TestBackfillMemberData_JobTitle(t *testing.T) {
	tests := []struct {
		name      string
		v2        *string
		v1        string
		overwrite bool
		dryRun    bool
		want      string // stored v2 title afterwards
		wantRes   func(r *backfillMemberDataResult) bool
	}{
		{name: "v2 dash filled", v2: strp("-"), v1: "Title A", want: "Title A",
			wantRes: func(r *backfillMemberDataResult) bool { return r.updated == 1 }},
		{name: "v1 dash leaves v2", v2: strp(""), v1: "-", want: "",
			wantRes: func(r *backfillMemberDataResult) bool { return r.noop == 1 }},
		{name: "different, no overwrite", v2: strp("Title B"), v1: "Title A", want: "Title B",
			wantRes: func(r *backfillMemberDataResult) bool { return r.noop == 1 }},
		{name: "different, overwrite", v2: strp("Title B"), v1: "Title A", overwrite: true, want: "Title A",
			wantRes: func(r *backfillMemberDataResult) bool { return r.updated == 1 }},
		{name: "case only, overwrite", v2: strp("TITLE A"), v1: "Title A", overwrite: true, want: "Title A",
			wantRes: func(r *backfillMemberDataResult) bool { return r.updated == 1 }},
		{name: "too long", v2: nil, v1: strings.Repeat("a", 201), want: "",
			wantRes: func(r *backfillMemberDataResult) bool { return r.noop == 1 }},
		{name: "dry run", v2: strp("-"), v1: "Title A", dryRun: true, want: "-",
			wantRes: func(r *backfillMemberDataResult) bool { return r.wouldUpdate == 1 }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mt := setupMemberDataTest(t)
			m := mdFullMember(1)
			m.JobTitle = tc.v2
			before := cloneMember(t, m)
			mt.addMember(1, m, map[string]any{"title": tc.v1})
			opts := mt.optsFields("job_title", mdTarget(1))
			opts.overwrite, opts.dryRun = tc.overwrite, tc.dryRun
			if tc.dryRun {
				mt.failOnWrite = true
			}
			res := mt.run(opts)
			if !tc.wantRes(res) || res.failures() != 0 {
				t.Fatalf("result = %+v", res)
			}
			if got := stringPtrToString(mt.members[mdMemberUID(1)].JobTitle); got != tc.want {
				t.Errorf("stored title = %q, want %q", got, tc.want)
			}
			if res.updated == 1 {
				if diffs := memberPayloadDiffs(before, mt.updates[0]); !slices.Equal(diffs, []string{"job_title"}) {
					t.Errorf("payload differs from the current member in %v, want only job_title", diffs)
				}
			}
		})
	}
}

func TestBackfillMemberData_JobTitleKeepsEchoMarker(t *testing.T) {
	markerKey := pendingMarkerKey(markerV1ToV2, markerOpUpdate, markerResourceCommitteeMember, mdMemberUID(1))
	mt := setupMemberDataTest(t)
	m := mdFullMember(1)
	m.JobTitle = nil
	mt.addMember(1, m, map[string]any{"title": "Title A"})
	mt.onUpdate = func(*committeeservice.UpdateCommitteeMemberPayload) {
		if _, err := mt.store.Get(t.Context(), markerKey); err != nil {
			t.Errorf("marker not written before the update: %v", err)
		}
	}
	res := mt.run(mt.optsFields("job_title", mdTarget(1)))
	if res.updated != 1 {
		t.Fatalf("result = %+v", res)
	}
	if _, err := mt.store.Get(t.Context(), markerKey); err != nil {
		t.Errorf("marker removed after a successful update: %v", err)
	}
}

func TestBackfillMemberData_JobTitleAndVotingStartDate(t *testing.T) {
	t.Run("both written in one update", func(t *testing.T) {
		mt := setupMemberDataTest(t)
		m := mdFullMember(1)
		m.JobTitle = strp("-")
		before := cloneMember(t, m)
		mt.addMember(1, m, map[string]any{"title": "Title A"})
		res := mt.run(mt.optsFields("job_title,voting_start_date", mdTarget(1)))
		if res.updated != 1 || len(mt.updates) != 1 {
			t.Fatalf("result = %+v, updates = %d; want one update", res, len(mt.updates))
		}
		if diffs := memberPayloadDiffs(before, mt.updates[0]); !slices.Equal(diffs, []string{"job_title", "voting.start_date"}) {
			t.Errorf("payload differs in %v, want job_title and voting.start_date", diffs)
		}
		stored := mt.members[mdMemberUID(1)]
		if stringPtrToString(stored.JobTitle) != "Title A" || stringPtrToString(stored.Voting.StartDate) != "2020-05-01" {
			t.Errorf("stored title/date = %q/%q", stringPtrToString(stored.JobTitle), stringPtrToString(stored.Voting.StartDate))
		}
	})
	t.Run("v1 dash title skipped, date still written", func(t *testing.T) {
		mt := setupMemberDataTest(t)
		m := mdFullMember(1)
		m.JobTitle = strp("Title B")
		mt.addMember(1, m, map[string]any{"title": "-"})
		res := mt.run(mt.optsFields("job_title,voting_start_date", mdTarget(1)))
		if res.updated != 1 {
			t.Fatalf("result = %+v, want one update", res)
		}
		stored := mt.members[mdMemberUID(1)]
		if stringPtrToString(stored.JobTitle) != "Title B" || stringPtrToString(stored.Voting.StartDate) != "2020-05-01" {
			t.Errorf("stored title/date = %q/%q", stringPtrToString(stored.JobTitle), stringPtrToString(stored.Voting.StartDate))
		}
	})
}

// helperEditor is the lastmodifiedbyid the test config treats as the helper.
const helperEditor = "synthetic-sync-client@clients"

func TestBackfillMemberData_JobTitleFromHelperEditedRow(t *testing.T) {
	t.Run("job_title copied from a helper-edited row", func(t *testing.T) {
		mt := setupMemberDataTest(t)
		m := mdFullMember(1)
		m.JobTitle = strp("-")
		mt.addMember(1, m, map[string]any{"title": "Title A", "lastmodifiedbyid": helperEditor})
		res := mt.run(mt.optsFields("job_title", mdTarget(1)))
		if res.updated != 1 || res.failures() != 0 {
			t.Fatalf("result = %+v, want one update", res)
		}
		if got := stringPtrToString(mt.members[mdMemberUID(1)].JobTitle); got != "Title A" {
			t.Errorf("stored title = %q, want the v1 title", got)
		}
	})
	t.Run("equal title on a helper-edited row is noop", func(t *testing.T) {
		mt := setupMemberDataTest(t)
		mt.failOnWrite = true
		m := mdFullMember(1)
		m.JobTitle = strp("Title A")
		mt.addMember(1, m, map[string]any{"title": "Title A", "lastmodifiedbyid": helperEditor})
		res := mt.run(mt.optsFields("job_title", mdTarget(1)))
		if res.noop != 1 {
			t.Fatalf("result = %+v, want noop", res)
		}
	})
	t.Run("voting_start_date still skips a helper-edited row", func(t *testing.T) {
		mt := setupMemberDataTest(t)
		m := mdFullMember(1)
		m.JobTitle = nil
		mt.addMember(1, m, map[string]any{"title": "Title A", "lastmodifiedbyid": helperEditor})
		res := mt.run(mt.optsFields("job_title,voting_start_date", mdTarget(1)))
		if res.updated != 1 {
			t.Fatalf("result = %+v, want one update", res)
		}
		stored := mt.members[mdMemberUID(1)]
		if stringPtrToString(stored.JobTitle) != "Title A" {
			t.Errorf("stored title = %q, want the v1 title", stringPtrToString(stored.JobTitle))
		}
		if stored.Voting.StartDate != nil {
			t.Errorf("voting start date written from a helper-edited row: %q", stringPtrToString(stored.Voting.StartDate))
		}
	})
	t.Run("pending marker still blocks", func(t *testing.T) {
		mt := setupMemberDataTest(t)
		mt.failOnWrite = true
		m := mdFullMember(1)
		m.JobTitle = nil
		mt.addMember(1, m, map[string]any{"title": "Title A", "lastmodifiedbyid": helperEditor})
		mt.seed(t, pendingMarkerKey(markerV1ToV2, markerOpUpdate, markerResourceCommitteeMember, mdMemberUID(1)), strconv.FormatInt(time.Now().Unix(), 10))
		res := mt.run(mt.optsFields("job_title", mdTarget(1)))
		if res.skipped["pending_marker"] != 1 {
			t.Fatalf("result = %+v, want pending_marker", res)
		}
	})
}

func TestBackfillMemberData_JobTitleRecheckHelperEdited(t *testing.T) {
	tests := []struct {
		name   string
		fields string
		want   string // "" for an update
	}{
		{name: "job_title only: still written", fields: "job_title"},
		{name: "with voting_start_date: change set differs", fields: "job_title,voting_start_date", want: "v1_changed_during_wait"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mt := setupMemberDataTest(t)
			m := mdFullMember(1)
			m.JobTitle = nil
			mt.addMember(1, m, map[string]any{"title": "Title A"})
			mt.failOnWrite = tc.want != ""
			opts := mt.optsFields(tc.fields, mdTarget(1))
			opts.wait = func(context.Context) error {
				mt.waits++
				mt.setV1Row(mdRecordSFID(1), mdV1Row(1, map[string]any{"title": "Title A", "lastmodifiedbyid": helperEditor}))
				return nil
			}
			res := mt.run(opts)
			if tc.want == "" {
				if res.updated != 1 {
					t.Fatalf("result = %+v, want one update", res)
				}
				return
			}
			if res.skipped[tc.want] != 1 || len(mt.updates) != 0 {
				t.Fatalf("result = %+v, want skipped %s", res, tc.want)
			}
		})
	}
}

func TestComputeMemberDataChanges_JobTitleWithVotingUnset(t *testing.T) {
	fields, err := parseMemberDataFields("job_title,voting_start_date")
	if err != nil {
		t.Fatal(err)
	}
	m := mdFullMember(1)
	m.JobTitle = nil
	m.Voting.Status = ""
	changes, skips := computeMemberDataChanges(fields, m, map[string]any{"title": "Title A", "votind_start_date__c": "2020-05-01"}, false)
	if len(changes) != 1 || changes[0].field.name != "job_title" || changes[0].value != "Title A" {
		t.Errorf("changes = %+v, want only job_title", changes)
	}
	if skips["voting_start_date"] != "voting_status_unset" {
		t.Errorf("skips = %v, want voting_start_date voting_status_unset", skips)
	}
}

func TestComputeMemberDataChanges_ValidResultsMustAgree(t *testing.T) {
	f := memberDataField{
		name:  "synthetic",
		v1:    func(map[string]any) string { return "x" },
		v2:    func(*committeeservice.CommitteeMemberFullWithReadonlyAttributes) string { return "" },
		valid: func(string) (bool, error) { return true, errMemberDataV1TooLong },
		set:   func(*committeeservice.UpdateCommitteeMemberPayload, string) {},
	}
	changes, skips := computeMemberDataChanges([]memberDataField{f}, mdFullMember(1), nil, false)
	if len(changes) != 0 || skips["synthetic"] != "v1_too_long" {
		t.Errorf("changes = %+v, skips = %v; want v1_too_long and no change", changes, skips)
	}
}

// committee-service omits the voting object for a member with no voting
// status, so the title is written without one.
func TestBackfillMemberData_JobTitleWithNilVoting(t *testing.T) {
	mt := setupMemberDataTest(t)
	m := mdFullMember(1)
	m.JobTitle = nil
	m.Voting = nil
	before := cloneMember(t, m)
	mt.addMember(1, m, map[string]any{"title": "Title A"})
	res := mt.run(mt.optsFields("job_title,voting_start_date", mdTarget(1)))
	if res.updated != 1 || len(mt.updates) != 1 || res.failures() != 0 {
		t.Fatalf("result = %+v, updates = %d; want one update", res, len(mt.updates))
	}
	p := mt.updates[0]
	if p.Voting != nil {
		t.Errorf("update sent a voting object %+v, want none", p.Voting)
	}
	if got := stringPtrToString(p.JobTitle); got != "Title A" {
		t.Errorf("sent title = %q, want the v1 title", got)
	}
	if diffs := memberPayloadDiffs(before, p); !slices.Equal(diffs, []string{"job_title"}) {
		t.Errorf("payload differs from the current member in %v, want only job_title", diffs)
	}
	stored := mt.members[mdMemberUID(1)]
	if stored.Voting != nil || stringPtrToString(stored.JobTitle) != "Title A" {
		t.Errorf("stored voting/title = %+v/%q", stored.Voting, stringPtrToString(stored.JobTitle))
	}
}

// When the re-check after the wait accepts the change set, the logged field
// skips come from the fresh row, not the first read.
func TestBackfillMemberData_RecheckReportsFreshSkips(t *testing.T) {
	mt := setupMemberDataTest(t)
	m := mdFullMember(1)
	m.JobTitle = nil
	mt.addMember(1, m, map[string]any{"title": "Title A", "votind_start_date__c": nil})
	opts := mt.optsFields("job_title,voting_start_date", mdTarget(1))
	wait := func(context.Context) error {
		mt.setV1Row(mdRecordSFID(1), mdV1Row(1, map[string]any{"title": "Title A", "votind_start_date__c": nil, "lastmodifiedbyid": helperEditor}))
		return nil
	}
	out := backfillOneMemberData(t.Context(), mdTarget(1), opts, false, wait, opts.readWait)
	if out.kind != memberDataUpdated {
		t.Fatalf("outcome = %+v, want updated", out)
	}
	if !slices.Equal(out.fields, []string{"job_title"}) {
		t.Errorf("fields = %v, want job_title", out.fields)
	}
	if got := out.skips["voting_start_date"]; got != "v1_edited_by_helper" {
		t.Errorf("voting_start_date skip = %q, want v1_edited_by_helper from the fresh row", got)
	}
}
