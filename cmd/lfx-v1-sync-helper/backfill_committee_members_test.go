// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	sfutil "github.com/linuxfoundation/lfx-v1-sync-helper/internal/sfid"
	committeeservice "github.com/linuxfoundation/lfx-v2-committee-service/gen/committee_service"
	"github.com/nats-io/nats.go/jetstream"
	"golang.org/x/time/rate"
)

// fakeV2Committee is the v2 state of one committee behind the base/settings
// read and write seams.
type fakeV2Committee struct {
	enableVoting          bool
	businessEmailRequired bool
	baseWrites            int
	settingsWrites        int
	failWrites            error // returned by every write once set
	ignoreRestore         bool  // writes of true are acknowledged but not applied
}

func (f *fakeV2Committee) install(t *testing.T) {
	t.Helper()
	origBase, origSettings := fetchCommitteeBase, fetchCommitteeSettings
	origUpdateBase, origUpdateSettings := updateCommitteeBaseFn, updateCommitteeSettingsFn
	t.Cleanup(func() {
		fetchCommitteeBase, fetchCommitteeSettings = origBase, origSettings
		updateCommitteeBaseFn, updateCommitteeSettingsFn = origUpdateBase, origUpdateSettings
	})
	fetchCommitteeBase = func(_ context.Context, uid string) (*committeeservice.CommitteeBaseWithReadonlyAttributes, string, error) {
		return &committeeservice.CommitteeBaseWithReadonlyAttributes{
			UID: &uid, ProjectUID: sptr("00000000-0000-4000-8000-0000000000a1"), Name: sptr("Committee"), Category: sptr("Other"),
			EnableVoting: f.enableVoting, JoinMode: "open", Scope: []string{"scope"},
		}, fmt.Sprintf("base-%d", f.baseWrites), nil
	}
	fetchCommitteeSettings = func(_ context.Context, uid string) (*committeeservice.CommitteeSettingsWithReadonlyAttributes, string, error) {
		return &committeeservice.CommitteeSettingsWithReadonlyAttributes{
			UID: &uid, BusinessEmailRequired: f.businessEmailRequired, MembersCanViewSocialListening: true, MemberVisibility: "hidden",
		}, fmt.Sprintf("settings-%d", f.settingsWrites), nil
	}
	updateCommitteeBaseFn = func(_ context.Context, p *committeeservice.UpdateCommitteeBasePayload) error {
		if f.failWrites != nil {
			return f.failWrites
		}
		if p.IfMatch == nil || *p.IfMatch != fmt.Sprintf("base-%d", f.baseWrites) {
			t.Errorf("base write If-Match = %v", p.IfMatch)
		}
		if p.JoinMode != "open" || len(p.Scope) != 1 || p.Name != "Committee" || p.ProjectUID != "00000000-0000-4000-8000-0000000000a1" {
			t.Errorf("base write must copy the current base: %+v", p)
		}
		f.baseWrites++
		if !f.ignoreRestore || !p.EnableVoting {
			f.enableVoting = p.EnableVoting
		}
		return nil
	}
	updateCommitteeSettingsFn = func(_ context.Context, p *committeeservice.UpdateCommitteeSettingsPayload) error {
		if f.failWrites != nil {
			return f.failWrites
		}
		if len(p.Writers) > 0 || len(p.Auditors) > 0 || !p.MembersCanViewSocialListening || p.MemberVisibility != "hidden" {
			t.Errorf("settings write must copy scalars and omit writers/auditors: %+v", p)
		}
		f.settingsWrites++
		if !f.ignoreRestore || !p.BusinessEmailRequired {
			f.businessEmailRequired = p.BusinessEmailRequired
		}
		return nil
	}
}

func setupMemberBackfillTest(t *testing.T) *syncTestHarness {
	t.Helper()
	h := setupSyncTest(t, 200, `{}`)
	origScan, origList := scanSubjectDataFn, listMappingsWithPrefixFn
	origReEmit, origLookup := reEmitCommitteeMemberV1ObjectFn, lookupCommitteeMemberMappingFn
	origOrg, origB2B := memberBackfillLookupOrgFn, memberBackfillIsB2BOrgFn
	origListSFIDs, origGetObject, origReadRate := memberBackfillListMemberSFIDsFn, memberBackfillGetV1ObjectFn, memberScopedReadRate
	t.Cleanup(func() {
		scanSubjectDataFn, listMappingsWithPrefixFn = origScan, origList
		reEmitCommitteeMemberV1ObjectFn, lookupCommitteeMemberMappingFn = origReEmit, origLookup
		memberBackfillLookupOrgFn, memberBackfillIsB2BOrgFn = origOrg, origB2B
		memberBackfillListMemberSFIDsFn, memberBackfillGetV1ObjectFn, memberScopedReadRate = origListSFIDs, origGetObject, origReadRate
	})
	// A run without --committee scans; the scoped-read seams must not be used.
	memberBackfillListMemberSFIDsFn = func(context.Context, []string) ([]string, error) {
		t.Error("unexpected v1 database member listing")
		return nil, nil
	}
	memberBackfillGetV1ObjectFn = func(context.Context, string) ([]byte, bool, error) {
		t.Error("unexpected scoped v1-objects read")
		return nil, false, nil
	}
	memberScopedReadRate = rate.Inf
	fetchV1CommitteeData = func(context.Context, string) (map[string]any, bool, error) {
		return map[string]any{"enable_voting__c": true, "business_email_required__c": true}, true, nil
	}
	// Enumerate the fake mapping store, as listMappingsWithPrefix does for
	// whichever backend is configured.
	listMappingsWithPrefixFn = func(_ context.Context, prefix string) (map[string][]byte, error) {
		h.store.mu.Lock()
		defer h.store.mu.Unlock()
		result := map[string][]byte{}
		for key, entry := range h.store.data {
			if strings.HasPrefix(key, prefix) {
				result[key] = append([]byte(nil), entry.Value...)
			}
		}
		return result, nil
	}
	return h
}

func memberObject(t *testing.T, sfid, committee, contact, account string) []byte {
	t.Helper()
	return mustJSON(t, map[string]any{
		"sfid": sfid, "collaboration_name__c": committee, "contact_name__c": contact,
		"account__c": account, "project_name__c": "a0a000000000001AAA", "contactemail__c": sfid + "@example.org",
	})
}

// serviceAuthored marks a member object as last written by this service
// (cfg.Auth0ClientID "client").
func serviceAuthored(raw []byte) []byte {
	var data map[string]any
	_ = json.Unmarshal(raw, &data)
	data["lastmodifiedbyid"] = "client@clients"
	out, _ := json.Marshal(data)
	return out
}

func TestEvaluateMemberRow(t *testing.T) {
	origCfg := cfg
	cfg = &Config{Auth0ClientID: "client"}
	t.Cleanup(func() { cfg = origCfg })
	base := map[string]any{"sfid": "m1", "collaboration_name__c": "c1", "contactemail__c": "a@example.org", "contact_name__c": " k1 "}
	with := func(k string, v any) map[string]any {
		m := map[string]any{}
		for key, value := range base {
			m[key] = value
		}
		m[k] = v
		return m
	}
	for _, tt := range []struct {
		name string
		raw  []byte
		want string
	}{
		{name: "valid", raw: mustJSON(t, base)},
		{name: "empty", raw: nil, want: "empty_value"},
		{name: "undecodable", raw: []byte{0xc1}, want: "undecodable"},
		{name: "soft deleted", raw: mustJSON(t, with("_sdc_deleted_at", "2026-01-01")), want: "soft_deleted"},
		{name: "v2 authored", raw: mustJSON(t, with("lastmodifiedbyid", "client@clients")), want: "v2_authored"},
		{name: "no sfid", raw: mustJSON(t, with("sfid", "")), want: "no_sfid"},
		{name: "blank email", raw: mustJSON(t, with("contactemail__c", "")), want: "blank_email"},
		{name: "no committee", raw: mustJSON(t, with("collaboration_name__c", "")), want: "no_committee"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			row, reason := evaluateMemberRow(t.Context(), "platform-community__c.m1", tt.raw)
			if reason != tt.want {
				t.Fatalf("reason = %q, want %q", reason, tt.want)
			}
			if reason == "" && (row.contactSFID != "k1" || row.committeeSFID != "c1") {
				t.Errorf("unexpected row %+v", row)
			}
		})
	}
}

func TestSelectAndGroupMemberCandidates(t *testing.T) {
	origCfg := cfg
	cfg = &Config{Auth0ClientID: "client"}
	t.Cleanup(func() { cfg = origCfg })
	obj := func(sfid string) string { return committeeMemberObjectSubjectPrefix + sfid }
	mapping := func(sfid string) string { return committeeMemberSFIDMappingPrefix + sfid }
	objects := map[string][]byte{
		obj("m1"): memberObject(t, "m1", "c1", "k1", ""),   // candidate
		obj("m2"): memberObject(t, "m2", "c1", "k2", ""),   // mapped
		obj("m3"): memberObject(t, "m3", "c1", "k2", ""),   // duplicate of the mapped m2
		obj("m4"): memberObject(t, "m4", "c1", "k4", ""),   // tombstoned mapping
		obj("m5"): memberObject(t, "m5", "dead", "k5", ""), // deleted committee
		obj("m6"): memberObject(t, "m6", "gone", "k6", ""), // unmapped committee
		obj("m7"): memberObject(t, "m7", "c2", "k7", ""),   // candidate
		obj("m8"): memberObject(t, "m8", "c2", "k7", ""),   // duplicate of unmapped m7
		obj("m9"): nil,
		// Written by this service, so not re-emitted, but still a live
		// membership that m11 would duplicate.
		obj("m10"): serviceAuthored(memberObject(t, "m10", "c2", "k10", "")),
		obj("m11"): memberObject(t, "m11", "c2", "k10", ""), // duplicate of the mapped m10
	}
	memberMappings := map[string][]byte{mapping("m2"): []byte("cu:mu"), mapping("m4"): []byte(tombstoneMarker), mapping("m10"): []byte("cu2:mu10")}
	res := backfillCommitteeMembersResult{causes: map[string]int{}}
	rows := selectMemberCandidates(t.Context(), objects, memberMappings, &res)
	committees := groupMemberCandidates(rows, map[string]string{"c1": "uid-1", "c2": "uid-2"}, map[string]struct{}{"dead": {}}, &res)

	if res.scanned != 11 || res.candidates != 7 || res.skippedMapped != 1 || res.skippedTombstoned != 1 || res.skippedEmptyValue != 1 || res.skippedV2Authored != 1 {
		t.Errorf("unexpected counters %+v", res)
	}
	if res.causes[memberCauseDuplicateContact] != 3 || res.causes[memberCauseDeletedCommittee] != 1 || res.causes[memberCauseCommitteeUnmapped] != 1 {
		t.Errorf("unexpected causes %+v", res.causes)
	}
	if len(committees) != 2 || committees[0].uid != "uid-1" || len(committees[0].members) != 1 || committees[0].members[0].sfid != "m1" ||
		committees[1].uid != "uid-2" || len(committees[1].members) != 1 || committees[1].members[0].sfid != "m7" {
		t.Errorf("unexpected committees %+v %+v", committees[0], committees[1])
	}
}

// TestSelectMemberCandidatesSameEmail covers committee-service's one member
// per email per committee: a second row on the same committee with the same
// email (trimmed, case-insensitive) is a duplicate even for another contact.
func TestSelectMemberCandidatesSameEmail(t *testing.T) {
	origCfg := cfg
	cfg = &Config{Auth0ClientID: "client"}
	t.Cleanup(func() { cfg = origCfg })
	obj := func(sfid string) string { return committeeMemberObjectSubjectPrefix + sfid }
	mapping := func(sfid string) string { return committeeMemberSFIDMappingPrefix + sfid }
	withEmail := func(raw []byte, email string) []byte {
		var data map[string]any
		_ = json.Unmarshal(raw, &data)
		data["contactemail__c"] = email
		out, _ := json.Marshal(data)
		return out
	}
	objects := map[string][]byte{
		// Mapped; a1 has the same email on another contact.
		obj("a0"): withEmail(memberObject(t, "a0", "c1", "k1", ""), "Person@Example.org"),
		obj("a1"): withEmail(memberObject(t, "a1", "c1", "k2", ""), "  person@example.ORG "),
		// Mapped but service-authored (skipped); a3 still duplicates it by email.
		obj("a2"): serviceAuthored(withEmail(memberObject(t, "a2", "c1", "k3", ""), "svc@example.org")),
		obj("a3"): withEmail(memberObject(t, "a3", "c1", "k4", ""), "SVC@example.org"),
		// Two unmapped rows with the same email: b1 is a candidate, b2 a duplicate.
		obj("b1"): withEmail(memberObject(t, "b1", "c2", "k5", ""), "dup@example.org"),
		obj("b2"): withEmail(memberObject(t, "b2", "c2", "k6", ""), "Dup@Example.org"),
		// The same email on another committee is not a duplicate.
		obj("b3"): withEmail(memberObject(t, "b3", "c3", "k7", ""), "dup@example.org"),
		// Contact-based duplicate of b1 with a different email.
		obj("b4"): withEmail(memberObject(t, "b4", "c2", "k5", ""), "other@example.org"),
		// Whitespace-only emails never match each other.
		obj("b5"): withEmail(memberObject(t, "b5", "c2", "k8", ""), "  "),
		obj("b6"): withEmail(memberObject(t, "b6", "c2", "k9", ""), " "),
	}
	memberMappings := map[string][]byte{mapping("a0"): []byte("cu1:mu0"), mapping("a2"): []byte("cu1:mu2")}
	res := backfillCommitteeMembersResult{causes: map[string]int{}}
	rows := selectMemberCandidates(t.Context(), objects, memberMappings, &res)

	got := map[string]string{}
	for _, row := range rows {
		got[row.sfid] = row.cause
	}
	want := map[string]string{
		"a1": memberCauseDuplicateContact, "a3": memberCauseDuplicateContact,
		"b1": "", "b2": memberCauseDuplicateContact, "b3": "", "b4": memberCauseDuplicateContact,
		"b5": "", "b6": "",
	}
	if len(got) != len(want) {
		t.Fatalf("rows = %+v, want %+v", got, want)
	}
	for sfid, cause := range want {
		if c, ok := got[sfid]; !ok || c != cause {
			t.Errorf("row %s cause = %q (present %v), want %q", sfid, c, ok, cause)
		}
	}
}

// stubV1CommitteeProjects makes fetchV1CommitteeData return each committee's
// project from projects (no row for a missing entry).
func stubV1CommitteeProjects(t *testing.T, projects map[string]string) {
	t.Helper()
	orig := fetchV1CommitteeData
	t.Cleanup(func() { fetchV1CommitteeData = orig })
	fetchV1CommitteeData = func(_ context.Context, sfid string) (map[string]any, bool, error) {
		project, ok := projects[sfid]
		if !ok {
			return nil, false, nil
		}
		return map[string]any{"project_name__c": project}, true, nil
	}
}

func TestFilterMemberCommittees(t *testing.T) {
	stubV1CommitteeProjects(t, map[string]string{"c1": "p1", "c2": "p2", "c3": "p1"})
	committees := []*memberCommittee{
		{sfid: "c1", uid: "u1"},
		{sfid: "c2", uid: "u2"},
		{sfid: "c3", uid: "u3"},
	}
	var res backfillCommitteeMembersResult
	got := filterMemberCommittees(t.Context(), committees, backfillCommitteeMembersOptions{committees: []string{"c1", "u2"}, excludeProjects: []string{"p2"}}, &res)
	if len(got) != 1 || got[0].sfid != "c1" || res.committeesFiltered != 2 {
		t.Errorf("filtered = %+v, counter %d", got, res.committeesFiltered)
	}
}

func TestClassifyMemberCommittees(t *testing.T) {
	setupMemberBackfillTest(t)
	settings := map[string][2]bool{"voting": {true, false}, "email": {false, true}, "open": {false, false}}
	origBase, origSettings := fetchCommitteeBase, fetchCommitteeSettings
	t.Cleanup(func() { fetchCommitteeBase, fetchCommitteeSettings = origBase, origSettings })
	fetchCommitteeBase = func(_ context.Context, uid string) (*committeeservice.CommitteeBaseWithReadonlyAttributes, string, error) {
		switch uid {
		case "missing":
			return nil, "", &committeeservice.NotFoundError{Message: "gone"}
		case "broken":
			return nil, "", errors.New("unavailable")
		}
		return &committeeservice.CommitteeBaseWithReadonlyAttributes{EnableVoting: settings[uid][0]}, "e", nil
	}
	fetchCommitteeSettings = func(_ context.Context, uid string) (*committeeservice.CommitteeSettingsWithReadonlyAttributes, string, error) {
		return &committeeservice.CommitteeSettingsWithReadonlyAttributes{BusinessEmailRequired: settings[uid][1]}, "e", nil
	}
	memberBackfillLookupOrgFn = func(_ context.Context, sfid string) (*V1Organization, error) {
		switch sfid {
		case "unresolved":
			return nil, fmt.Errorf("%w: gone", errV1OrgUnresolved)
		case "db-error":
			return nil, errors.New("connection refused")
		case "with-domain":
			return &V1Organization{ID: sfid, Name: "Org", Domain: "example.org"}, nil
		case "bad-domain":
			// Non-blank, but parseWebsiteURL rejects it, so the live mapper
			// sends no website.
			return &V1Organization{ID: sfid, Name: "Org", Domain: "example .org"}, nil
		case "sparse-replaced":
			// lookupV1MemberOrg replaced a sparse account with its B2B
			// twin; the B2B check must use the replacement.
			return &V1Organization{ID: "b2b", Name: "Org"}, nil
		}
		return &V1Organization{ID: sfid, Name: "Org"}, nil
	}
	memberBackfillIsB2BOrgFn = func(_ context.Context, sfid string) (bool, error) {
		if sfid == "bad-domain" {
			return false, nil
		}
		if sfid == "b2b-error" {
			return false, errors.New("nats down")
		}
		return sfid == "b2b", nil
	}

	committees := []*memberCommittee{
		{uid: "voting", members: []memberRow{{sfid: "a"}, {sfid: "b", accountSFID: "unresolved"}, {sfid: "c", accountSFID: "db-error"}}},
		{uid: "email", members: []memberRow{{sfid: "d", accountSFID: "non-b2b"}, {sfid: "e", accountSFID: "b2b"}, {sfid: "f", accountSFID: "with-domain"}, {sfid: "j", accountSFID: "b2b-error"}, {sfid: "k", accountSFID: "bad-domain"}, {sfid: "l", accountSFID: "sparse-replaced"}}},
		{uid: "open", members: []memberRow{{sfid: "g"}}},
		{uid: "missing", members: []memberRow{{sfid: "h"}}},
		{uid: "broken", members: []memberRow{{sfid: "i"}}},
	}
	res := backfillCommitteeMembersResult{causes: map[string]int{}}
	classifyMemberCommittees(t.Context(), committees, &res)

	want := map[string]string{
		"a": memberCauseOrgMissing, "b": memberCauseOrgLookupFailed, "c": memberCauseOrgLookupError, "j": memberCauseOrgLookupError, "k": memberCauseOrgNotB2BNoDomain,
		"d": memberCauseOrgNotB2BNoDomain, "e": memberCauseNotBlocked, "f": memberCauseNotBlocked, "l": memberCauseNotBlocked,
		"g": memberCauseNotBlocked, "h": memberCauseCommitteeNotInV2, "i": memberCauseSettingsReadError,
	}
	for _, c := range committees {
		for _, m := range c.members {
			if m.cause != want[m.sfid] {
				t.Errorf("member %s cause = %q, want %q", m.sfid, m.cause, want[m.sfid])
			}
		}
	}
	// The two lookup errors and the unreadable committee are errors; the
	// broken committee's member has its own settings_read_error cause.
	if res.errors != 3 || res.causes[memberCauseOrgLookupError] != 2 || res.causes[memberCauseNotBlocked] != 4 ||
		res.causes[memberCauseCommitteeNotInV2] != 1 || res.causes[memberCauseSettingsReadError] != 1 {
		t.Errorf("errors = %d, causes = %+v", res.errors, res.causes)
	}
	if !committees[0].enableVoting || !committees[1].businessEmailRequired {
		t.Error("committee settings were not recorded")
	}
}

func blockedCommittee() *memberCommittee {
	return &memberCommittee{sfid: "a0a000000000002AAA", uid: "00000000-0000-4000-8000-0000000000c1", projectSFID: "a0a000000000001AAA", members: []memberRow{
		{sfid: "m1", key: "platform-community__c.m1", cause: memberCauseOrgMissing},
		{sfid: "m2", key: "platform-community__c.m2", cause: memberCauseNotBlocked},
	}}
}

func TestProcessMemberCommitteeRelaxesAndRestores(t *testing.T) {
	h := setupMemberBackfillTest(t)
	v2 := &fakeV2Committee{enableVoting: true, businessEmailRequired: true}
	v2.install(t)
	var emitted []string
	reEmitCommitteeMemberV1ObjectFn = func(ctx context.Context, key, uid string) (string, error) {
		if v2.enableVoting || v2.businessEmailRequired {
			t.Error("members must be re-emitted only while the settings are off")
		}
		if held, err := committeeSettingHeld(ctx, uid, holdFieldEnableVoting); err != nil || !held {
			t.Errorf("committee must be held while members are re-emitted: %v %v", held, err)
		}
		emitted = append(emitted, key)
		return "", nil
	}
	lookupCommitteeMemberMappingFn = func(context.Context, string) bool { return true }

	res := backfillCommitteeMembersResult{causes: map[string]int{}}
	relaxed, err := processMemberCommittee(t.Context(), blockedCommittee(), backfillCommitteeMembersOptions{relaxSettings: true, settleTimeout: time.Second}, rate.NewLimiter(rate.Inf, 1), &res)
	if err != nil || !relaxed {
		t.Fatalf("relaxed = %v, err = %v", relaxed, err)
	}
	if len(emitted) != 2 || res.emitted != 2 || res.settled != 2 || res.committeesRelaxed != 1 {
		t.Errorf("emitted %v, result %+v", emitted, res)
	}
	if !v2.enableVoting || !v2.businessEmailRequired || v2.baseWrites != 2 || v2.settingsWrites != 2 {
		t.Errorf("settings not restored: %+v", v2)
	}
	hold, _, err := getCommitteeSettingsHold(t.Context(), "00000000-0000-4000-8000-0000000000c1")
	if err != nil || hold.State != holdStateRestored || hold.RestoredAt == nil || len(hold.RelaxedFields) != 2 ||
		!hold.OriginalEnableVoting || !hold.OriginalBusinessEmailRequired || hold.OriginalV1EnableVoting == nil || !*hold.OriginalV1EnableVoting {
		t.Errorf("unexpected hold %+v, err %v", hold, err)
	}
	// Each toggle leaves a marker for its echo; the restore rewrote them.
	for _, resource := range []markerResource{markerResourceCommittee, markerResourceCommitteeSettings} {
		if _, err := h.store.Get(t.Context(), pendingMarkerKey(markerV1ToV2, markerOpUpdate, resource, "00000000-0000-4000-8000-0000000000c1")); err != nil {
			t.Errorf("missing %s marker: %v", resource, err)
		}
	}
}

func TestProcessMemberCommitteeOnlyRelaxesSettingsThatAreOn(t *testing.T) {
	setupMemberBackfillTest(t)
	v2 := &fakeV2Committee{businessEmailRequired: true}
	v2.install(t)
	reEmitCommitteeMemberV1ObjectFn = func(context.Context, string, string) (string, error) { return "", nil }
	lookupCommitteeMemberMappingFn = func(context.Context, string) bool { return true }
	res := backfillCommitteeMembersResult{causes: map[string]int{}}
	if _, err := processMemberCommittee(t.Context(), blockedCommittee(), backfillCommitteeMembersOptions{relaxSettings: true, settleTimeout: time.Second}, rate.NewLimiter(rate.Inf, 1), &res); err != nil {
		t.Fatal(err)
	}
	if v2.baseWrites != 0 || v2.settingsWrites != 2 || v2.enableVoting || !v2.businessEmailRequired {
		t.Errorf("only business_email_required should be toggled: %+v", v2)
	}
}

func TestProcessMemberCommitteeRestoresAfterFailure(t *testing.T) {
	setupMemberBackfillTest(t)
	v2 := &fakeV2Committee{enableVoting: true}
	v2.install(t)
	ctx, cancel := context.WithCancel(t.Context())
	reEmitCommitteeMemberV1ObjectFn = func(context.Context, string, string) (string, error) {
		cancel() // e.g. the Job is terminated mid-run
		return "", errors.New("nats down")
	}
	lookupCommitteeMemberMappingFn = func(context.Context, string) bool { return false }
	res := backfillCommitteeMembersResult{causes: map[string]int{}}
	_, err := processMemberCommittee(ctx, blockedCommittee(), backfillCommitteeMembersOptions{relaxSettings: true, settleTimeout: time.Second}, rate.NewLimiter(rate.Inf, 1), &res)
	if err == nil {
		t.Error("a cancelled run must return an error")
	}
	if !v2.enableVoting {
		t.Error("enable_voting must be restored after a failure")
	}
	hold, _, _ := getCommitteeSettingsHold(t.Context(), "00000000-0000-4000-8000-0000000000c1")
	if hold == nil || hold.State != holdStateRestored {
		t.Errorf("hold = %+v", hold)
	}
}

func TestProcessMemberCommitteeRestoreFailureKeepsHold(t *testing.T) {
	setupMemberBackfillTest(t)
	v2 := &fakeV2Committee{enableVoting: true, ignoreRestore: true}
	v2.install(t)
	reEmitCommitteeMemberV1ObjectFn = func(context.Context, string, string) (string, error) { return "", nil }
	lookupCommitteeMemberMappingFn = func(context.Context, string) bool { return true }
	res := backfillCommitteeMembersResult{causes: map[string]int{}}
	_, err := processMemberCommittee(t.Context(), blockedCommittee(), backfillCommitteeMembersOptions{relaxSettings: true, settleTimeout: time.Second}, rate.NewLimiter(rate.Inf, 1), &res)
	if !errors.Is(err, errCommitteeRestoreFailed) {
		t.Fatalf("err = %v, want restore failure", err)
	}
	hold, _, _ := getCommitteeSettingsHold(t.Context(), "00000000-0000-4000-8000-0000000000c1")
	if hold == nil || hold.State != holdStateRelaxed {
		t.Errorf("an unconfirmed restore must keep the hold active: %+v", hold)
	}
}

func TestProcessMemberCommitteeWithoutRelax(t *testing.T) {
	setupMemberBackfillTest(t)
	v2 := &fakeV2Committee{enableVoting: true}
	v2.install(t)
	var emitted []string
	reEmitCommitteeMemberV1ObjectFn = func(_ context.Context, key, _ string) (string, error) {
		emitted = append(emitted, key)
		return "", nil
	}
	lookupCommitteeMemberMappingFn = func(context.Context, string) bool { return true }
	res := backfillCommitteeMembersResult{causes: map[string]int{}}
	relaxed, err := processMemberCommittee(t.Context(), blockedCommittee(), backfillCommitteeMembersOptions{settleTimeout: time.Second}, rate.NewLimiter(rate.Inf, 1), &res)
	if err != nil || relaxed {
		t.Fatalf("relaxed = %v, err = %v", relaxed, err)
	}
	if len(emitted) != 1 || emitted[0] != "platform-community__c.m2" || v2.baseWrites != 0 {
		t.Errorf("only the not-blocked member may be emitted: %v, %+v", emitted, v2)
	}
	if res.committeesSkippedBlocked != 1 || res.skippedBlockedMembers != 1 {
		t.Errorf("unexpected counters %+v", res)
	}
}

func TestProcessMemberCommitteeSettleTimeout(t *testing.T) {
	setupMemberBackfillTest(t)
	v2 := &fakeV2Committee{}
	v2.install(t)
	reEmitCommitteeMemberV1ObjectFn = func(_ context.Context, key, _ string) (string, error) {
		if strings.HasSuffix(key, "m2") {
			return "already_mapped", nil
		}
		return "", nil
	}
	lookupCommitteeMemberMappingFn = func(context.Context, string) bool { return false }
	committee := &memberCommittee{uid: "00000000-0000-4000-8000-0000000000c1", members: []memberRow{
		{sfid: "m1", key: "platform-community__c.m1", cause: memberCauseNotBlocked},
		{sfid: "m2", key: "platform-community__c.m2", cause: memberCauseNotBlocked},
	}}
	res := backfillCommitteeMembersResult{causes: map[string]int{}}
	if _, err := processMemberCommittee(t.Context(), committee, backfillCommitteeMembersOptions{settleTimeout: time.Millisecond}, rate.NewLimiter(rate.Inf, 1), &res); err != nil {
		t.Fatal(err)
	}
	if res.emitted != 1 || res.unsettled != 1 || res.settled != 1 {
		t.Errorf("unexpected counters %+v", res)
	}
}

func TestCreateCommitteeSettingsHold(t *testing.T) {
	h := setupMemberBackfillTest(t)
	seedSettingsHold(t, h.store, committeeSettingsHold{State: holdStateRelaxed, OriginalEnableVoting: true})
	if _, err := createCommitteeSettingsHold(t.Context(), &committeeSettingsHold{CommitteeUID: "00000000-0000-4000-8000-0000000000c1", State: holdStateCaptured}); err == nil {
		t.Fatal("an unrestored hold must never be overwritten")
	}
	hold, _, _ := getCommitteeSettingsHold(t.Context(), "00000000-0000-4000-8000-0000000000c1")
	if !hold.OriginalEnableVoting {
		t.Error("the original hold was changed")
	}

	restoredAt := time.Now()
	seedSettingsHold(t, h.store, committeeSettingsHold{State: holdStateRestored, RestoredAt: &restoredAt})
	if _, err := createCommitteeSettingsHold(t.Context(), &committeeSettingsHold{CommitteeUID: "00000000-0000-4000-8000-0000000000c1", State: holdStateCaptured}); err != nil {
		t.Fatalf("a restored hold should be replaced: %v", err)
	}
	if hold, _, _ := getCommitteeSettingsHold(t.Context(), "00000000-0000-4000-8000-0000000000c1"); hold.State != holdStateCaptured {
		t.Errorf("hold = %+v", hold)
	}
}

func TestBackfillCommitteeMembersResumesAndVerifies(t *testing.T) {
	h := setupMemberBackfillTest(t)
	cfg.NATSFetchMaxWait = time.Second
	v2 := &fakeV2Committee{} // an interrupted run left both settings off
	v2.install(t)
	original := true
	seedSettingsHold(t, h.store, committeeSettingsHold{
		CommitteeSFID: "a0a000000000002AAA", State: holdStateRelaxed,
		OriginalEnableVoting: true, OriginalBusinessEmailRequired: true,
		OriginalV1EnableVoting: &original, OriginalV1BusinessEmailRequired: &original,
		RelaxedFields: []string{holdFieldEnableVoting, holdFieldBusinessEmailRequired},
	})
	scanSubjectDataFn = func(context.Context, jetstream.JetStream, string, string, time.Duration) (map[string][]byte, error) {
		return map[string][]byte{}, nil
	}

	dry, err := backfillCommitteeMembers(t.Context(), backfillCommitteeMembersOptions{dryRun: true, emitRate: 1, settleTimeout: time.Second})
	if err != nil || dry.holdsPending != 1 || v2.enableVoting {
		t.Fatalf("dry run must report the pending hold without restoring it: %+v, %v", dry, err)
	}

	res, err := backfillCommitteeMembers(t.Context(), backfillCommitteeMembersOptions{emitRate: 1, settleTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if res.holdsResumed != 1 || res.verified != 1 || res.verifyMismatches != 0 {
		t.Errorf("unexpected result %+v", res)
	}
	if !v2.enableVoting || !v2.businessEmailRequired {
		t.Errorf("settings not restored: %+v", v2)
	}

	// v1 drifting from the recorded value is reported.
	fetchV1CommitteeData = func(context.Context, string) (map[string]any, bool, error) {
		return map[string]any{"enable_voting__c": false, "business_email_required__c": true}, true, nil
	}
	res = backfillCommitteeMembersResult{}
	if _, err := verifyCommitteeSettingsHolds(t.Context(), []string{"00000000-0000-4000-8000-0000000000c1"}, &res); err != nil {
		t.Fatal(err)
	}
	if res.verifyMismatches != 1 {
		t.Errorf("verify mismatches = %d, want 1", res.verifyMismatches)
	}
}

func TestBackfillCommitteeMembersReadsMappingsFromStore(t *testing.T) {
	h := setupMemberBackfillTest(t)
	cfg.NATSFetchMaxWait = time.Second
	v2 := &fakeV2Committee{}
	v2.install(t)
	// Only the v1-objects scan goes to the KV stream; mappings come from the
	// configured store (Postgres in dev and prod).
	scanSubjectDataFn = func(_ context.Context, _ jetstream.JetStream, stream, subject string, _ time.Duration) (map[string][]byte, error) {
		if stream != kvObjectsStream || subject != committeeMemberObjectSubject {
			t.Errorf("unexpected KV scan %s %s", stream, subject)
		}
		return map[string][]byte{
			committeeMemberObjectSubjectPrefix + "m1": memberObject(t, "m1", "a0a000000000002AAA", "k1", ""),
			committeeMemberObjectSubjectPrefix + "m2": memberObject(t, "m2", "a0a000000000002AAA", "k2", ""),
			committeeMemberObjectSubjectPrefix + "m3": memberObject(t, "m3", "dead-sfid", "k3", ""),
		}, nil
	}
	h.seed(t, "committee.sfid.a0a000000000002AAA", "00000000-0000-4000-8000-0000000000c1")
	h.seed(t, "committee.sfid.dead-sfid", tombstoneMarker)
	h.seed(t, committeeMemberSFIDMappingPrefix+"m2", "00000000-0000-4000-8000-0000000000c1:00000000-0000-4000-8000-0000000000e1")

	res, err := backfillCommitteeMembers(t.Context(), backfillCommitteeMembersOptions{dryRun: true, emitRate: 1, settleTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if res.candidates != 2 || res.skippedMapped != 1 || res.committees != 1 ||
		res.causes[memberCauseNotBlocked] != 1 || res.causes[memberCauseDeletedCommittee] != 1 {
		t.Errorf("unexpected result %+v", res)
	}
}

func TestListMappingsWithPrefixKV(t *testing.T) {
	origCfg, origStore, origScan := cfg, mappingStore, scanSubjectDataFn
	t.Cleanup(func() { cfg, mappingStore, scanSubjectDataFn = origCfg, origStore, origScan })
	cfg = &Config{NATSFetchMaxWait: time.Second}
	mappingStore = newFakeMappingStore()
	scanSubjectDataFn = func(_ context.Context, _ jetstream.JetStream, stream, subject string, _ time.Duration) (map[string][]byte, error) {
		if stream != "KV_v1-mappings" || subject != "$KV.v1-mappings.committee_member.sfid.*" {
			t.Errorf("unexpected scan %s %s", stream, subject)
		}
		return map[string][]byte{"$KV.v1-mappings.committee_member.sfid.m1": []byte("c:m")}, nil
	}
	got, err := listMappingsWithPrefix(t.Context(), committeeMemberSFIDMappingPrefix)
	if err != nil || string(got["committee_member.sfid.m1"]) != "c:m" || len(got) != 1 {
		t.Errorf("got %v, err %v", got, err)
	}
}

func TestReEmitCommitteeMemberV1Object(t *testing.T) {
	h := setupMemberBackfillTest(t)
	origKV := v1KV
	t.Cleanup(func() { v1KV = origKV })
	kv := newFakeKV()
	v1KV = kv
	ctx := t.Context()
	for _, sfid := range []string{"m1", "m2", "m3", "m4", "m5"} {
		committee := "a0a000000000002AAA"
		if sfid == "m4" {
			committee = "other-sfid"
		}
		if _, err := kv.Create(ctx, "platform-community__c."+sfid, memberObject(t, sfid, committee, "k-"+sfid, "")); err != nil {
			t.Fatal(err)
		}
	}
	h.seed(t, "committee.sfid.a0a000000000002AAA", "00000000-0000-4000-8000-0000000000c1")
	h.seed(t, "committee.sfid.other-sfid", "other-uid")
	h.seed(t, committeeMemberSFIDMappingPrefix+"m2", "00000000-0000-4000-8000-0000000000c1:00000000-0000-4000-8000-0000000000e1")
	h.seed(t, committeeMemberSFIDMappingPrefix+"m3", tombstoneMarker)

	for key, want := range map[string]string{
		"platform-community__c.m1":      "",
		"platform-community__c.m2":      "already_mapped",
		"platform-community__c.m3":      "tombstoned_mapping",
		"platform-community__c.m4":      "committee_changed",
		"platform-community__c.missing": "missing",
	} {
		got, err := reEmitCommitteeMemberV1Object(ctx, key, "00000000-0000-4000-8000-0000000000c1")
		if err != nil || got != want {
			t.Errorf("%s: reason = %q, err = %v; want %q", key, got, err, want)
		}
	}
	if kv.rev["platform-community__c.m1"] != 2 || kv.rev["platform-community__c.m2"] != 1 {
		t.Errorf("only m1 should be re-emitted: %+v", kv.rev)
	}
}

func TestProcessMemberCommitteeSkipsOrgLookupErrors(t *testing.T) {
	setupMemberBackfillTest(t)
	v2 := &fakeV2Committee{enableVoting: true}
	v2.install(t)
	reEmitCommitteeMemberV1ObjectFn = func(context.Context, string, string) (string, error) {
		t.Error("a member whose org lookup failed transiently must not be re-emitted")
		return "", nil
	}
	committee := &memberCommittee{uid: "00000000-0000-4000-8000-0000000000c1", members: []memberRow{{sfid: "m1", key: "platform-community__c.m1", cause: memberCauseOrgLookupError}}}
	res := backfillCommitteeMembersResult{causes: map[string]int{}}
	relaxed, err := processMemberCommittee(t.Context(), committee, backfillCommitteeMembersOptions{relaxSettings: true, settleTimeout: time.Second}, rate.NewLimiter(rate.Inf, 1), &res)
	if err != nil || relaxed || v2.baseWrites != 0 || res.committeesProcessed != 0 {
		t.Errorf("relaxed = %v, err = %v, v2 = %+v, res = %+v", relaxed, err, v2, res)
	}
}

func TestProcessMemberCommitteeRestoreTimeout(t *testing.T) {
	setupMemberBackfillTest(t)
	origTimeout := committeeRestoreTimeout
	committeeRestoreTimeout = 20 * time.Millisecond
	t.Cleanup(func() { committeeRestoreTimeout = origTimeout })
	v2 := &fakeV2Committee{enableVoting: true}
	v2.install(t)
	reEmitCommitteeMemberV1ObjectFn = func(context.Context, string, string) (string, error) {
		// From here on the committee-service hangs until the caller gives up.
		updateCommitteeBaseFn = func(ctx context.Context, _ *committeeservice.UpdateCommitteeBasePayload) error {
			<-ctx.Done()
			return ctx.Err()
		}
		return "", nil
	}
	lookupCommitteeMemberMappingFn = func(context.Context, string) bool { return true }
	res := backfillCommitteeMembersResult{causes: map[string]int{}}
	_, err := processMemberCommittee(t.Context(), blockedCommittee(), backfillCommitteeMembersOptions{relaxSettings: true, settleTimeout: time.Second}, rate.NewLimiter(rate.Inf, 1), &res)
	if !errors.Is(err, errCommitteeRestoreFailed) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want a restore failure from the timeout", err)
	}
	if hold, _, _ := getCommitteeSettingsHold(t.Context(), "00000000-0000-4000-8000-0000000000c1"); hold == nil || hold.State != holdStateRelaxed {
		t.Errorf("a timed-out restore must keep the hold active: %+v", hold)
	}
}

func TestBackfillCommitteeMembersResumesCapturedHold(t *testing.T) {
	// A run killed after writing the hold but before toggling anything leaves
	// it captured; resuming it must be a no-op restore.
	h := setupMemberBackfillTest(t)
	v2 := &fakeV2Committee{enableVoting: true}
	v2.install(t)
	original := true
	seedSettingsHold(t, h.store, committeeSettingsHold{
		CommitteeSFID: "a0a000000000002AAA", State: holdStateCaptured, OriginalEnableVoting: true,
		OriginalV1EnableVoting: &original, OriginalV1BusinessEmailRequired: &original, RelaxedFields: []string{holdFieldEnableVoting},
	})
	scanSubjectDataFn = func(context.Context, jetstream.JetStream, string, string, time.Duration) (map[string][]byte, error) {
		return map[string][]byte{}, nil
	}
	res, err := backfillCommitteeMembers(t.Context(), backfillCommitteeMembersOptions{emitRate: 1, settleTimeout: time.Second})
	// The restore always writes (once), even though v2 already has the value.
	if err != nil || res.holdsResumed != 1 || v2.baseWrites != 1 || !v2.enableVoting {
		t.Fatalf("res = %+v, err = %v, v2 = %+v", res, err, v2)
	}
	if hold, _, _ := getCommitteeSettingsHold(t.Context(), "00000000-0000-4000-8000-0000000000c1"); hold.State != holdStateRestored {
		t.Errorf("hold = %+v", hold)
	}
}

func TestBackfillCommitteeMembersRefusesConcurrentRun(t *testing.T) {
	h := setupMemberBackfillTest(t)
	v2 := &fakeV2Committee{} // another run has both settings off right now
	v2.install(t)
	seedSettingsHold(t, h.store, committeeSettingsHold{State: holdStateRelaxed, OriginalEnableVoting: true, RelaxedFields: []string{holdFieldEnableVoting}})
	h.seed(t, memberBackfillLockKey, lockJSON(t, memberBackfillLock{Owner: "other-run", HeartbeatAt: time.Now()}))
	scanSubjectDataFn = func(context.Context, jetstream.JetStream, string, string, time.Duration) (map[string][]byte, error) {
		return map[string][]byte{}, nil
	}
	res, err := backfillCommitteeMembers(t.Context(), backfillCommitteeMembersOptions{emitRate: 1, settleTimeout: time.Second})
	if err == nil || !strings.Contains(err.Error(), "another committee member backfill is running") {
		t.Fatalf("err = %v", err)
	}
	if res.holdsResumed != 0 || v2.enableVoting {
		t.Error("a second run must not restore the first run's hold")
	}
	// A dry run does not need the lock.
	if _, err := backfillCommitteeMembers(t.Context(), backfillCommitteeMembersOptions{dryRun: true, emitRate: 1, settleTimeout: time.Second}); err != nil {
		t.Errorf("dry run: %v", err)
	}
}

func TestMemberBackfillLock(t *testing.T) {
	h := setupMemberBackfillTest(t)
	origBeat, origStale := memberBackfillLockHeartbeat, memberBackfillLockStale
	memberBackfillLockHeartbeat, memberBackfillLockStale = 5*time.Millisecond, time.Minute
	t.Cleanup(func() { memberBackfillLockHeartbeat, memberBackfillLockStale = origBeat, origStale })
	ctx := t.Context()

	lease, err := acquireMemberBackfillLock(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := acquireMemberBackfillLock(ctx); err == nil {
		t.Fatal("a fresh lock must not be acquired twice")
	}
	first, _ := h.store.Get(ctx, memberBackfillLockKey)
	time.Sleep(30 * time.Millisecond)
	if refreshed, _ := h.store.Get(ctx, memberBackfillLockKey); refreshed.Revision == first.Revision {
		t.Error("the heartbeat did not refresh the lock")
	}
	lease.Release(ctx)
	assertLockReleased(t, h)
	// A released lock is taken over at once by the next run.
	next, err := acquireMemberBackfillLock(ctx)
	if err != nil {
		t.Fatalf("a released lock must be acquirable: %v", err)
	}
	next.Release(ctx)

	// A stale lock is taken over.
	h.seed(t, memberBackfillLockKey, lockJSON(t, memberBackfillLock{Owner: "dead-run", HeartbeatAt: time.Now().Add(-2 * time.Minute)}))
	lease, err = acquireMemberBackfillLock(ctx)
	if err != nil {
		t.Fatalf("stale lock: %v", err)
	}

	// Another owner overwriting the lock ends the lease, and release leaves
	// the other owner's lock alone.
	h.seed(t, memberBackfillLockKey, lockJSON(t, memberBackfillLock{Owner: "thief", HeartbeatAt: time.Now()}))
	select {
	case <-lease.Lost:
	case <-time.After(time.Second):
		t.Fatal("losing the lock must close Lost")
	}
	lease.Release(ctx)
	if entry, err := h.store.Get(ctx, memberBackfillLockKey); err != nil || !strings.Contains(string(entry.Value), "thief") {
		t.Errorf("release must not delete another owner's lock: %q %v", entry.Value, err)
	}
}

func TestPrefixUpperBound(t *testing.T) {
	for prefix, want := range map[string]string{
		"committee_member.sfid.":              "committee_member.sfid/",
		"backfill.member_settings.committee.": "backfill.member_settings.committee/",
		"a":                                   "b",
	} {
		if got, ok := prefixUpperBound(prefix); !ok || got != want {
			t.Errorf("prefixUpperBound(%q) = %q, %v; want %q", prefix, got, ok, want)
		}
	}
	for _, prefix := range []string{"", "caf\u00e9", "x\x7f"} {
		if _, ok := prefixUpperBound(prefix); ok {
			t.Errorf("prefixUpperBound(%q) must be undefined", prefix)
		}
	}
}

func lockJSON(t *testing.T, lock memberBackfillLock) string {
	t.Helper()
	value, err := json.Marshal(lock)
	if err != nil {
		t.Fatal(err)
	}
	return string(value)
}

// memberRunObjects stubs the v1-objects scan with one member that has no org,
// on a committee mapped to 00000000-0000-4000-8000-0000000000c1.
func memberRunObjects(t *testing.T, h *syncTestHarness) {
	t.Helper()
	h.seed(t, "committee.sfid.a0a000000000002AAA", "00000000-0000-4000-8000-0000000000c1")
	scanSubjectDataFn = func(context.Context, jetstream.JetStream, string, string, time.Duration) (map[string][]byte, error) {
		return map[string][]byte{committeeMemberObjectSubjectPrefix + "m1": memberObject(t, "m1", "a0a000000000002AAA", "k1", "")}, nil
	}
}

func TestBackfillCommitteeMembersLostLeaseStillRestores(t *testing.T) {
	h := setupMemberBackfillTest(t)
	origBeat := memberBackfillLockHeartbeat
	memberBackfillLockHeartbeat = 5 * time.Millisecond
	t.Cleanup(func() { memberBackfillLockHeartbeat = origBeat })
	memberRunObjects(t, h)
	v2 := &fakeV2Committee{enableVoting: true}
	v2.install(t)
	reEmitCommitteeMemberV1ObjectFn = func(ctx context.Context, _, _ string) (string, error) {
		// Another run takes the lock while this one is re-emitting.
		h.seed(t, memberBackfillLockKey, lockJSON(t, memberBackfillLock{Owner: "other-run", HeartbeatAt: time.Now()}))
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(5 * time.Second):
			t.Error("losing the lease must cancel the run")
			return "", nil
		}
	}
	lookupCommitteeMemberMappingFn = func(context.Context, string) bool { return false }

	_, err := backfillCommitteeMembers(t.Context(), backfillCommitteeMembersOptions{relaxSettings: true, emitRate: 1000, settleTimeout: time.Second})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want the run cancelled", err)
	}
	if !v2.enableVoting {
		t.Error("enable_voting must be restored after the lease is lost")
	}
	if hold, _, _ := getCommitteeSettingsHold(t.Context(), "00000000-0000-4000-8000-0000000000c1"); hold == nil || hold.State != holdStateRestored {
		t.Errorf("hold = %+v", hold)
	}
	if entry, _ := h.store.Get(t.Context(), memberBackfillLockKey); !strings.Contains(string(entry.Value), "other-run") {
		t.Errorf("the other run's lock must be left alone: %q", entry.Value)
	}
}

func TestBackfillCommitteeMembersLogsSummaryWhenCancelled(t *testing.T) {
	h := setupMemberBackfillTest(t)
	memberRunObjects(t, h)
	v2 := &fakeV2Committee{enableVoting: true}
	v2.install(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	reEmitCommitteeMemberV1ObjectFn = func(context.Context, string, string) (string, error) {
		// SIGTERM arrives after the member was re-emitted, before it settles.
		cancel()
		return "", nil
	}
	lookupCommitteeMemberMappingFn = func(context.Context, string) bool { return false }
	logs := captureMemberBackfillLogs(t)

	res, err := backfillCommitteeMembers(ctx, backfillCommitteeMembersOptions{relaxSettings: true, emitRate: 1000, settleTimeout: time.Second})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want the run cancelled", err)
	}
	if res.committeesRelaxed != 1 || res.emitted != 1 || res.verified != 0 {
		t.Errorf("res = %+v", res)
	}
	if !v2.enableVoting {
		t.Error("enable_voting must be restored after the run is cancelled")
	}
	assertSummaryLine(t, logs, "committee member backfill summary", "level=INFO", "interrupted=true", `interrupted_reason="context canceled"`, "verify_skipped=1",
		"committees_relaxed=1", "emitted=1", "unsettled=1", "restore_failures=0", "verified=0")
}

// captureMemberBackfillLogs sends the package logger to a buffer in text form
// for the rest of the test.
func captureMemberBackfillLogs(t *testing.T) *strings.Builder {
	t.Helper()
	var buf strings.Builder
	origLogger := logger
	logger = slog.New(slog.NewTextHandler(&buf, nil))
	t.Cleanup(func() { logger = origLogger })
	return &buf
}

// assertSummaryLine checks that msg was logged exactly once and that its line
// contains every wanted field.
func assertSummaryLine(t *testing.T, logs *strings.Builder, msg string, want ...string) {
	t.Helper()
	var summary string
	for _, line := range strings.Split(logs.String(), "\n") {
		if strings.Contains(line, `msg="`+msg+`"`) {
			if summary != "" {
				t.Errorf("%q logged twice:\n%s", msg, logs.String())
			}
			summary = line
		}
	}
	if summary == "" {
		t.Fatalf("%q not logged:\n%s", msg, logs.String())
	}
	for _, w := range want {
		if !strings.Contains(summary, w) {
			t.Errorf("summary missing %s: %q", w, summary)
		}
	}
}

func TestBackfillCommitteeMembersDryRunLogsSummaryOnEarlyError(t *testing.T) {
	h := setupMemberBackfillTest(t)
	memberRunObjects(t, h)
	scanSubjectDataFn = func(context.Context, jetstream.JetStream, string, string, time.Duration) (map[string][]byte, error) {
		return nil, errors.New("scan failed")
	}
	logs := captureMemberBackfillLogs(t)

	if _, err := backfillCommitteeMembers(t.Context(), backfillCommitteeMembersOptions{dryRun: true, emitRate: 1, settleTimeout: time.Second}); err == nil {
		t.Fatal("a failed scan must fail the dry run")
	}
	assertSummaryLine(t, logs, "committee member backfill dry run", "interrupted=true", "scan failed", "verify_skipped=0")
}

func TestBackfillCommitteeMembersDryRunCancelledDuringClassification(t *testing.T) {
	h := setupMemberBackfillTest(t)
	memberRunObjects(t, h)
	v2 := &fakeV2Committee{enableVoting: true}
	v2.install(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	fetchCommitteeBase = func(context.Context, string) (*committeeservice.CommitteeBaseWithReadonlyAttributes, string, error) {
		// SIGTERM arrives while the committee's v2 settings are read.
		cancel()
		return nil, "", context.Canceled
	}
	logs := captureMemberBackfillLogs(t)

	res, err := backfillCommitteeMembers(ctx, backfillCommitteeMembersOptions{dryRun: true, emitRate: 1, settleTimeout: time.Second})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want the dry run cancelled", err)
	}
	if res.errors != 0 {
		t.Errorf("a read cut short by cancellation must not count in errors: %+v", res)
	}
	assertSummaryLine(t, logs, "committee member backfill dry run", "interrupted=true", `interrupted_reason="context canceled"`, "errors=0")
}

func TestBackfillCommitteeMembersFinalVerificationStopsWhenCancelled(t *testing.T) {
	// SIGTERM during the end-of-run verification of the committees this run
	// relaxed.
	h := setupMemberBackfillTest(t)
	memberRunObjects(t, h)
	v2 := &fakeV2Committee{enableVoting: true}
	v2.install(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	reEmitCommitteeMemberV1ObjectFn = func(context.Context, string, string) (string, error) { return "", nil }
	verifying := false
	lookupCommitteeMemberMappingFn = func(context.Context, string) bool {
		verifying = true // settled; the next v1 read is the verification
		return true
	}
	installedV1 := fetchV1CommitteeData
	fetchV1CommitteeData = func(readCtx context.Context, sfid string) (map[string]any, bool, error) {
		if verifying {
			cancel()
			return nil, false, context.Canceled
		}
		return installedV1(readCtx, sfid)
	}
	logs := captureMemberBackfillLogs(t)

	res, err := backfillCommitteeMembers(ctx, backfillCommitteeMembersOptions{relaxSettings: true, emitRate: 1000, settleTimeout: time.Second})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want the run cancelled", err)
	}
	if res.committeesRelaxed != 1 || res.verified != 0 || res.verifyMismatches != 0 || !v2.enableVoting {
		t.Errorf("res = %+v, v2 = %+v", res, v2)
	}
	assertSummaryLine(t, logs, "committee member backfill summary", "interrupted=true", "verify_skipped=1", "verify_mismatches=0")
}

func TestBackfillCommitteeMembersResumedHoldUnverifiedWhenCancelled(t *testing.T) {
	// SIGTERM after a resumed hold is restored, before it is verified.
	h := setupMemberBackfillTest(t)
	memberRunObjects(t, h)
	v2 := &fakeV2Committee{}
	v2.install(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	installed := updateCommitteeBaseFn
	updateCommitteeBaseFn = func(writeCtx context.Context, p *committeeservice.UpdateCommitteeBasePayload) error {
		err := installed(writeCtx, p)
		cancel()
		return err
	}
	seedSettingsHold(t, h.store, committeeSettingsHold{
		CommitteeSFID: "a0a000000000002AAA", State: holdStateRelaxed, OriginalEnableVoting: true, RelaxedFields: []string{holdFieldEnableVoting},
	})
	logs := captureMemberBackfillLogs(t)

	res, err := backfillCommitteeMembers(ctx, backfillCommitteeMembersOptions{relaxSettings: true, emitRate: 1, settleTimeout: time.Second})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want the run cancelled", err)
	}
	if res.holdsResumed != 1 || res.verified != 0 || !v2.enableVoting {
		t.Errorf("res = %+v, v2 = %+v", res, v2)
	}
	assertSummaryLine(t, logs, "committee member backfill summary", "interrupted=true", "holds_resumed=1", "verify_skipped=1", "verified=0")
}

func TestBackfillCommitteeMembersVerificationStopsWhenCancelled(t *testing.T) {
	// SIGTERM during the resumed-hold verification: the cut-short read is not
	// a mismatch, and the committee counts as unverified.
	h := setupMemberBackfillTest(t)
	memberRunObjects(t, h)
	v2 := &fakeV2Committee{}
	v2.install(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	fetchV1CommitteeData = func(context.Context, string) (map[string]any, bool, error) {
		cancel()
		return nil, false, context.Canceled
	}
	seedSettingsHold(t, h.store, committeeSettingsHold{
		CommitteeSFID: "a0a000000000002AAA", State: holdStateRelaxed, OriginalEnableVoting: true, RelaxedFields: []string{holdFieldEnableVoting},
	})
	reEmitCommitteeMemberV1ObjectFn = func(context.Context, string, string) (string, error) {
		t.Error("no committee may be started after cancellation")
		return "", nil
	}
	logs := captureMemberBackfillLogs(t)

	res, err := backfillCommitteeMembers(ctx, backfillCommitteeMembersOptions{relaxSettings: true, emitRate: 1, settleTimeout: time.Second})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want the run cancelled", err)
	}
	if res.holdsResumed != 1 || res.verified != 0 || res.verifyMismatches != 0 {
		t.Errorf("res = %+v", res)
	}
	assertSummaryLine(t, logs, "committee member backfill summary", "interrupted=true", "verify_skipped=1", "verify_mismatches=0")

	// Called directly, the remaining committees are reported unverified.
	ctx2, cancel2 := context.WithCancel(t.Context())
	cancel2()
	var direct backfillCommitteeMembersResult
	remaining, err := verifyCommitteeSettingsHolds(ctx2, []string{"a", "b", "a"}, &direct)
	if !errors.Is(err, context.Canceled) || remaining != 2 || direct.verified != 0 || direct.verifyMismatches != 0 {
		t.Errorf("remaining = %d, err = %v, res = %+v", remaining, err, direct)
	}
}

func TestBackfillCommitteeMembersSummaryNotInterruptedOnSuccess(t *testing.T) {
	h := setupMemberBackfillTest(t)
	memberRunObjects(t, h)
	v2 := &fakeV2Committee{enableVoting: true}
	v2.install(t)
	reEmitCommitteeMemberV1ObjectFn = func(context.Context, string, string) (string, error) { return "", nil }
	lookupCommitteeMemberMappingFn = func(context.Context, string) bool { return true }
	logs := captureMemberBackfillLogs(t)

	if _, err := backfillCommitteeMembers(t.Context(), backfillCommitteeMembersOptions{relaxSettings: true, emitRate: 1000, settleTimeout: time.Second}); err != nil {
		t.Fatal(err)
	}
	assertSummaryLine(t, logs, "committee member backfill summary", "verified=1")
	if strings.Contains(logs.String(), "interrupted=") {
		t.Errorf("a completed run must not be marked interrupted:\n%s", logs.String())
	}
}

func TestBackfillCommitteeMembersResumeHandlesDeletedAndFailingCommittees(t *testing.T) {
	h := setupMemberBackfillTest(t)
	memberRunObjects(t, h)
	v2 := &fakeV2Committee{}
	v2.install(t)
	installed := fetchCommitteeBase
	fetchCommitteeBase = func(ctx context.Context, uid string) (*committeeservice.CommitteeBaseWithReadonlyAttributes, string, error) {
		switch uid {
		case "deleted-uid":
			return nil, "", &committeeservice.NotFoundError{Message: "gone"}
		case "broken-uid":
			return nil, "", errors.New("committee-service unavailable")
		}
		return installed(ctx, uid)
	}
	for _, uid := range []string{"deleted-uid", "broken-uid", "restorable-uid"} {
		seedSettingsHold(t, h.store, committeeSettingsHold{
			CommitteeUID: uid, CommitteeSFID: uid + "-sfid", State: holdStateRelaxed,
			OriginalEnableVoting: true, RelaxedFields: []string{holdFieldEnableVoting},
		})
	}
	reEmitCommitteeMemberV1ObjectFn = func(context.Context, string, string) (string, error) {
		t.Error("no committee may be started while a hold is unrestored")
		return "", nil
	}

	res, err := backfillCommitteeMembers(t.Context(), backfillCommitteeMembersOptions{relaxSettings: true, emitRate: 1, settleTimeout: time.Second})
	if !errors.Is(err, errCommitteeRestoreFailed) || !strings.Contains(err.Error(), "broken-uid") {
		t.Fatalf("err = %v", err)
	}
	if res.holdsResumed != 2 || res.restoreFailures != 1 {
		t.Errorf("resumed = %d, failures = %d", res.holdsResumed, res.restoreFailures)
	}
	if hold, _, _ := getCommitteeSettingsHold(t.Context(), "deleted-uid"); hold.State != holdStateRestored || hold.RestoreNote != holdNoteCommitteeDeleted {
		t.Errorf("deleted committee hold = %+v", hold)
	}
	if hold, _, _ := getCommitteeSettingsHold(t.Context(), "restorable-uid"); hold.State != holdStateRestored || hold.RestoreNote != "" {
		t.Errorf("restorable hold = %+v", hold)
	}
	if hold, _, _ := getCommitteeSettingsHold(t.Context(), "broken-uid"); hold.State != holdStateRelaxed {
		t.Errorf("a failed restore must keep the hold: %+v", hold)
	}

	// A deleted committee's hold is skipped by the post-run check.
	verify := backfillCommitteeMembersResult{}
	if _, err := verifyCommitteeSettingsHolds(t.Context(), []string{"deleted-uid"}, &verify); err != nil {
		t.Fatal(err)
	}
	if verify.verified != 1 || verify.verifyMismatches != 0 {
		t.Errorf("verify = %+v", verify)
	}
}

func TestBackfillCommitteeMembersTakesLeaseBeforeListingHolds(t *testing.T) {
	h := setupMemberBackfillTest(t)
	memberRunObjects(t, h)
	v2 := &fakeV2Committee{}
	v2.install(t)
	list := listMappingsWithPrefixFn
	listed := false
	listMappingsWithPrefixFn = func(ctx context.Context, prefix string) (map[string][]byte, error) {
		if prefix == committeeSettingsHoldKeyPrefix {
			listed = true
			if _, err := h.store.Get(ctx, memberBackfillLockKey); err != nil {
				t.Errorf("holds listed before the lease was taken: %v", err)
			}
		}
		return list(ctx, prefix)
	}
	reEmitCommitteeMemberV1ObjectFn = func(context.Context, string, string) (string, error) { return "", nil }
	lookupCommitteeMemberMappingFn = func(context.Context, string) bool { return true }
	if _, err := backfillCommitteeMembers(t.Context(), backfillCommitteeMembersOptions{emitRate: 1000, settleTimeout: time.Second}); err != nil {
		t.Fatal(err)
	}
	if !listed {
		t.Error("holds were never listed")
	}
	assertLockReleased(t, h)
}

func TestBackfillCommitteeMembersResumeSurvivesCancellation(t *testing.T) {
	// SIGTERM during resume: the restore in progress still completes.
	h := setupMemberBackfillTest(t)
	memberRunObjects(t, h)
	v2 := &fakeV2Committee{}
	v2.install(t)
	ctx, cancel := context.WithCancel(t.Context())
	installed := updateCommitteeBaseFn
	updateCommitteeBaseFn = func(writeCtx context.Context, p *committeeservice.UpdateCommitteeBasePayload) error {
		cancel()
		if writeCtx.Err() != nil {
			return writeCtx.Err()
		}
		return installed(writeCtx, p)
	}
	seedSettingsHold(t, h.store, committeeSettingsHold{
		CommitteeSFID: "a0a000000000002AAA", State: holdStateRelaxed, OriginalEnableVoting: true, RelaxedFields: []string{holdFieldEnableVoting},
	})
	reEmitCommitteeMemberV1ObjectFn = func(context.Context, string, string) (string, error) {
		t.Error("no committee may be started after cancellation")
		return "", nil
	}
	res, err := backfillCommitteeMembers(ctx, backfillCommitteeMembersOptions{relaxSettings: true, emitRate: 1, settleTimeout: time.Second})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want cancellation after the resume", err)
	}
	if res.holdsResumed != 1 || !v2.enableVoting {
		t.Errorf("resume must finish restoring: res = %+v, v2 = %+v", res, v2)
	}
}

// assertLockReleased checks that the lock was expired (zero heartbeat), not
// left fresh: release never deletes the key.
func assertLockReleased(t *testing.T, h *syncTestHarness) {
	t.Helper()
	entry, err := h.store.Get(t.Context(), memberBackfillLockKey)
	if err != nil {
		t.Fatalf("lock: %v", err)
	}
	var lock memberBackfillLock
	if err := json.Unmarshal(entry.Value, &lock); err != nil || !lock.HeartbeatAt.IsZero() {
		t.Errorf("released lock = %q, err %v; want a zero heartbeat", entry.Value, err)
	}
}

func TestMemberBackfillLockReleaseLosesRace(t *testing.T) {
	// A takeover between Release's read and write must survive: the write is
	// revision-checked.
	h := setupMemberBackfillTest(t)
	lease, err := acquireMemberBackfillLock(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	orig := mappingStore
	mappingStore = &takeoverOnGetStore{fakeMappingStore: h.store, t: t}
	t.Cleanup(func() { mappingStore = orig })
	lease.Release(t.Context())
	entry, _ := h.store.Get(t.Context(), memberBackfillLockKey)
	if !strings.Contains(string(entry.Value), "new-owner") {
		t.Errorf("release overwrote the new owner's lock: %q", entry.Value)
	}
}

// takeoverOnGetStore lets another run take the lock right after Release reads it.
type takeoverOnGetStore struct {
	*fakeMappingStore
	t    *testing.T
	done bool
}

func (s *takeoverOnGetStore) Get(ctx context.Context, key string) (MappingEntry, error) {
	entry, err := s.fakeMappingStore.Get(ctx, key)
	if key == memberBackfillLockKey && !s.done {
		s.done = true
		if _, putErr := s.Put(ctx, key, []byte(lockJSON(s.t, memberBackfillLock{Owner: "new-owner", HeartbeatAt: time.Now()}))); putErr != nil {
			s.t.Fatal(putErr)
		}
	}
	return entry, err
}

func TestBackfillCommitteeMembersClassifiesAfterResume(t *testing.T) {
	// An interrupted run left the committee relaxed. Its members must be
	// classified against the restored settings, so the committee is relaxed
	// again before they are re-emitted.
	h := setupMemberBackfillTest(t)
	memberRunObjects(t, h)
	v2 := &fakeV2Committee{} // still relaxed
	v2.install(t)
	original := true
	seedSettingsHold(t, h.store, committeeSettingsHold{
		CommitteeSFID: "a0a000000000002AAA", State: holdStateRelaxed, OriginalEnableVoting: true,
		OriginalV1EnableVoting: &original, OriginalV1BusinessEmailRequired: &original, RelaxedFields: []string{holdFieldEnableVoting},
	})
	emitted := 0
	reEmitCommitteeMemberV1ObjectFn = func(context.Context, string, string) (string, error) {
		if v2.enableVoting {
			t.Error("the blocked member was re-emitted with enable_voting on")
		}
		emitted++
		return "", nil
	}
	lookupCommitteeMemberMappingFn = func(context.Context, string) bool { return true }
	res, err := backfillCommitteeMembers(t.Context(), backfillCommitteeMembersOptions{relaxSettings: true, emitRate: 1000, settleTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if res.holdsResumed != 1 || res.committeesRelaxed != 1 || res.causes[memberCauseOrgMissing] != 1 || emitted != 1 || !v2.enableVoting {
		t.Errorf("res = %+v, emitted = %d, v2 = %+v", res, emitted, v2)
	}
}

func TestBackfillCommitteeMembersVerifiesResumedHoldBeforeRelaxingAgain(t *testing.T) {
	// v1 enable_voting was turned off while an interrupted run held the
	// committee. The same committee is relaxed again in this run, which
	// replaces the hold with one that records the current v1 value, so the
	// mismatch must be reported from the resumed hold before that happens.
	h := setupMemberBackfillTest(t)
	memberRunObjects(t, h)
	v2 := &fakeV2Committee{} // still relaxed
	v2.install(t)
	original := true
	seedSettingsHold(t, h.store, committeeSettingsHold{
		CommitteeSFID: "a0a000000000002AAA", State: holdStateRelaxed, OriginalEnableVoting: true,
		OriginalV1EnableVoting: &original, OriginalV1BusinessEmailRequired: &original, RelaxedFields: []string{holdFieldEnableVoting},
	})
	fetchV1CommitteeData = func(context.Context, string) (map[string]any, bool, error) {
		return map[string]any{"enable_voting__c": false, "business_email_required__c": true}, true, nil
	}
	reEmitCommitteeMemberV1ObjectFn = func(context.Context, string, string) (string, error) { return "", nil }
	lookupCommitteeMemberMappingFn = func(context.Context, string) bool { return true }
	res, err := backfillCommitteeMembers(t.Context(), backfillCommitteeMembersOptions{relaxSettings: true, emitRate: 1000, settleTimeout: time.Second})
	if err == nil || !strings.Contains(err.Error(), "do not match their recorded settings") {
		t.Fatalf("err = %v, want a verification mismatch", err)
	}
	if res.holdsResumed != 1 || res.committeesRelaxed != 1 || res.verifyMismatches != 1 || res.verified != 2 {
		t.Errorf("res = %+v", res)
	}
	hold, _, _ := getCommitteeSettingsHold(t.Context(), "00000000-0000-4000-8000-0000000000c1")
	if hold.OriginalV1EnableVoting == nil || *hold.OriginalV1EnableVoting {
		t.Errorf("the run should have replaced the hold with the current v1 value: %+v", hold)
	}
}

func TestRestoreInvalidatesOutstandingRelaxWrite(t *testing.T) {
	// A relax write that was cancelled on the client may still commit later
	// with the ETag it read. The restore must advance the revision even when
	// v2 still shows the original value, so the late write is rejected.
	h := setupMemberBackfillTest(t)
	enableVoting, revision := true, 0
	etag := func() string { return fmt.Sprintf("rev-%d", revision) }
	origBase, origUpdate := fetchCommitteeBase, updateCommitteeBaseFn
	t.Cleanup(func() { fetchCommitteeBase, updateCommitteeBaseFn = origBase, origUpdate })
	fetchCommitteeBase = func(_ context.Context, uid string) (*committeeservice.CommitteeBaseWithReadonlyAttributes, string, error) {
		return &committeeservice.CommitteeBaseWithReadonlyAttributes{UID: &uid, ProjectUID: sptr("p"), Name: sptr("C"), EnableVoting: enableVoting}, etag(), nil
	}
	apply := func(p *committeeservice.UpdateCommitteeBasePayload) error {
		if p.IfMatch == nil || *p.IfMatch != etag() {
			return &committeeservice.ConflictError{Message: "revision mismatch"}
		}
		enableVoting = p.EnableVoting
		revision++
		return nil
	}
	var outstanding *committeeservice.UpdateCommitteeBasePayload
	updateCommitteeBaseFn = func(_ context.Context, p *committeeservice.UpdateCommitteeBasePayload) error {
		if !p.EnableVoting && outstanding == nil {
			outstanding = p // the server has it, the client gave up
			return context.DeadlineExceeded
		}
		return apply(p)
	}
	seedSettingsHold(t, h.store, committeeSettingsHold{State: holdStateCaptured, OriginalEnableVoting: true, RelaxedFields: []string{holdFieldEnableVoting}})
	if err := writeCommitteeSetting(t.Context(), "00000000-0000-4000-8000-0000000000c1", holdFieldEnableVoting, false, false, nil); err == nil {
		t.Fatal("the relax write should have timed out")
	}
	if err := restoreCommitteeSettings(t.Context(), "00000000-0000-4000-8000-0000000000c1", ""); err != nil {
		t.Fatal(err)
	}
	if revision != 1 {
		t.Fatalf("restore must write even when the value matches; revision = %d", revision)
	}
	// The outstanding relax write now commits on the server.
	if err := apply(outstanding); err == nil {
		t.Fatal("the late relax write must fail its revision check")
	}
	if !enableVoting {
		t.Error("enable_voting must stay restored")
	}
}

func TestBackfillCommitteeMembersResumeStopsWhenCancelled(t *testing.T) {
	h := setupMemberBackfillTest(t)
	memberRunObjects(t, h)
	v2 := &fakeV2Committee{}
	v2.install(t)
	ctx, cancel := context.WithCancel(t.Context())
	installed := updateCommitteeBaseFn
	restored := 0
	updateCommitteeBaseFn = func(writeCtx context.Context, p *committeeservice.UpdateCommitteeBasePayload) error {
		restored++
		cancel() // SIGTERM while the first restore is in progress
		return installed(writeCtx, p)
	}
	for _, uid := range []string{"a-uid", "b-uid"} {
		seedSettingsHold(t, h.store, committeeSettingsHold{CommitteeUID: uid, State: holdStateRelaxed, OriginalEnableVoting: true, RelaxedFields: []string{holdFieldEnableVoting}})
	}
	res, err := backfillCommitteeMembers(ctx, backfillCommitteeMembersOptions{relaxSettings: true, emitRate: 1, settleTimeout: time.Second})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
	if restored != 1 || res.holdsResumed != 1 {
		t.Errorf("only the restore in progress may finish: writes = %d, res = %+v", restored, res)
	}
	if hold, _, _ := getCommitteeSettingsHold(t.Context(), "b-uid"); hold.State != holdStateRelaxed {
		t.Errorf("the second hold must be left for the next run: %+v", hold)
	}
}

func TestMemberMapperRetriesOrgLookupErrorsWhileHeld(t *testing.T) {
	for _, tt := range []struct {
		name      string
		hold      bool
		lookupErr error
		wantRetry bool
	}{
		{name: "database error while held", hold: true, lookupErr: errors.New("connection refused"), wantRetry: true},
		{name: "unresolved org while held", hold: true, lookupErr: nil},
		{name: "database error, not held", lookupErr: errors.New("connection refused")},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := setupSyncTest(t, 200, `{}`)
			if tt.hold {
				seedSettingsHold(t, h.store, committeeSettingsHold{CommitteeUID: "cmt-uid", State: holdStateRelaxed, RelaxedFields: []string{holdFieldEnableVoting}})
			}
			stubAccountRowLookup(t, func(context.Context, string) (*accountRow, error) {
				if tt.lookupErr != nil {
					return nil, tt.lookupErr
				}
				return nil, nil // not found: errV1OrgUnresolved
			})
			v1Data := map[string]any{"account__c": "001000000000001AAA"}
			_, createErr := mapV1DataToCommitteeMemberCreatePayload(t.Context(), "cmt-uid", v1Data)
			_, updateErr := mapV1DataToCommitteeMemberUpdatePayload(t.Context(), "cmt-uid", "00000000-0000-4000-8000-0000000000e1", v1Data)
			for name, err := range map[string]error{"create": createErr, "update": updateErr} {
				if isTransientStoreErr(err) != tt.wantRetry {
					t.Errorf("%s: err = %v, want retry %v", name, err, tt.wantRetry)
				}
				if !tt.wantRetry && err != nil {
					t.Errorf("%s: unexpected error %v", name, err)
				}
			}
		})
	}
}

func TestProcessMemberCommitteeRestoresOnlyItsOwnHold(t *testing.T) {
	for _, replaced := range []bool{false, true} {
		t.Run(map[bool]string{false: "own hold", true: "hold replaced by a newer run"}[replaced], func(t *testing.T) {
			h := setupMemberBackfillTest(t)
			v2 := &fakeV2Committee{enableVoting: true}
			v2.install(t)
			reEmitCommitteeMemberV1ObjectFn = func(context.Context, string, string) (string, error) {
				if replaced {
					// This run stalled past the lease timeout. Run B took over,
					// restored this run's hold and relaxed the committee again.
					seedSettingsHold(t, h.store, committeeSettingsHold{
						Owner: "run-b", State: holdStateRelaxed, OriginalEnableVoting: true, RelaxedFields: []string{holdFieldEnableVoting},
					})
					v2.enableVoting = false
				}
				return "", nil
			}
			lookupCommitteeMemberMappingFn = func(context.Context, string) bool { return true }
			res := backfillCommitteeMembersResult{causes: map[string]int{}}
			opts := backfillCommitteeMembersOptions{relaxSettings: true, settleTimeout: time.Second, runOwner: "run-a"}
			if _, err := processMemberCommittee(t.Context(), blockedCommittee(), opts, rate.NewLimiter(rate.Inf, 1), &res); err != nil {
				t.Fatal(err)
			}
			hold, _, _ := getCommitteeSettingsHold(t.Context(), "00000000-0000-4000-8000-0000000000c1")
			if replaced {
				if hold.Owner != "run-b" || hold.State != holdStateRelaxed || v2.enableVoting {
					t.Errorf("a stale run must not restore the newer run's hold: hold = %+v, v2 = %+v", hold, v2)
				}
				return
			}
			if hold.Owner != "run-a" || hold.State != holdStateRestored || !v2.enableVoting {
				t.Errorf("hold = %+v, v2 = %+v", hold, v2)
			}
		})
	}
}

func TestRestoreStopsWhenHoldReplacedMidRestore(t *testing.T) {
	// Run A passes its restore's owner check, then stalls. Run B takes over
	// the lease, restores and replaces A's hold and relaxes the committee
	// again. A's restore must not turn the settings back on during B's import
	// with the ETag it reads after the replacement.
	replaceWithRunB := func(t *testing.T, h *syncTestHarness, v2 *fakeV2Committee) {
		seedSettingsHold(t, h.store, committeeSettingsHold{
			Owner: "run-b", State: holdStateRelaxed, OriginalEnableVoting: true, OriginalBusinessEmailRequired: true,
			RelaxedFields: []string{holdFieldEnableVoting, holdFieldBusinessEmailRequired},
		})
		v2.enableVoting, v2.businessEmailRequired = false, false
	}
	for _, tt := range []struct {
		name string
		hook func(t *testing.T, h *syncTestHarness, v2 *fakeV2Committee)
	}{
		{name: "before the enable_voting read", hook: func(t *testing.T, h *syncTestHarness, v2 *fakeV2Committee) {
			fetch := fetchCommitteeBase
			fetchCommitteeBase = func(ctx context.Context, uid string) (*committeeservice.CommitteeBaseWithReadonlyAttributes, string, error) {
				fetchCommitteeBase = fetch
				replaceWithRunB(t, h, v2)
				return fetch(ctx, uid)
			}
		}},
		{name: "before the business_email_required read", hook: func(t *testing.T, h *syncTestHarness, v2 *fakeV2Committee) {
			fetch := fetchCommitteeSettings
			fetchCommitteeSettings = func(ctx context.Context, uid string) (*committeeservice.CommitteeSettingsWithReadonlyAttributes, string, error) {
				fetchCommitteeSettings = fetch
				replaceWithRunB(t, h, v2)
				return fetch(ctx, uid)
			}
		}},
		{name: "during a conflict retry", hook: func(t *testing.T, h *syncTestHarness, v2 *fakeV2Committee) {
			update := updateCommitteeBaseFn
			updateCommitteeBaseFn = func(context.Context, *committeeservice.UpdateCommitteeBasePayload) error {
				updateCommitteeBaseFn = update
				replaceWithRunB(t, h, v2)
				return &committeeservice.ConflictError{Message: "revision mismatch"}
			}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := setupMemberBackfillTest(t)
			v2 := &fakeV2Committee{}
			v2.install(t)
			seedSettingsHold(t, h.store, committeeSettingsHold{
				Owner: "run-a", State: holdStateRelaxed, OriginalEnableVoting: true, OriginalBusinessEmailRequired: true,
				RelaxedFields: []string{holdFieldEnableVoting, holdFieldBusinessEmailRequired},
			})
			tt.hook(t, h, v2)
			err := restoreCommitteeSettings(t.Context(), "00000000-0000-4000-8000-0000000000c1", "run-a")
			if !errors.Is(err, errHoldOwnedByAnotherRun) {
				t.Fatalf("err = %v, want errHoldOwnedByAnotherRun", err)
			}
			if v2.enableVoting || v2.businessEmailRequired {
				t.Errorf("run B's relaxed settings were turned back on: %+v", v2)
			}
			hold, _, _ := getCommitteeSettingsHold(t.Context(), "00000000-0000-4000-8000-0000000000c1")
			if hold.Owner != "run-b" || hold.State != holdStateRelaxed {
				t.Errorf("run B's hold must be left alone: %+v", hold)
			}
		})
	}
}

func TestRelaxCommitteeSettingAfterStall(t *testing.T) {
	// Run A stalls in its relax write past the lease timeout. Run B takes
	// over and restores A's hold (forced write + mark restored), or replaces
	// it with its own. A must not leave enable_voting off with no hold to
	// restore it.
	for _, tt := range []struct {
		name string
		// during runs inside A's first write, before (stale) or after it commits.
		during      func(t *testing.T, h *syncTestHarness, v *revisionedVoting)
		commitFirst bool
		wantErr     bool
		wantVoting  bool
	}{
		{
			name:       "restored before A retries",
			during:     func(t *testing.T, h *syncTestHarness, v *revisionedVoting) { v.restoreBy(t, h, "run-a") },
			wantErr:    true,
			wantVoting: true,
		},
		{
			name:        "restored after A's write commits",
			during:      func(t *testing.T, h *syncTestHarness, v *revisionedVoting) { v.markRestored(t, h, "run-a") },
			commitFirst: true,
			wantErr:     true,
			wantVoting:  true,
		},
		{
			name: "replaced by a newer run's active hold",
			during: func(t *testing.T, h *syncTestHarness, _ *revisionedVoting) {
				seedSettingsHold(t, h.store, committeeSettingsHold{Owner: "run-b", State: holdStateRelaxed, OriginalEnableVoting: true, RelaxedFields: []string{holdFieldEnableVoting}})
			},
			commitFirst: true,
			wantVoting:  false, // run B wants it off; A leaves it
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := setupMemberBackfillTest(t)
			v := &revisionedVoting{enabled: true}
			v.install(t)
			seedSettingsHold(t, h.store, committeeSettingsHold{Owner: "run-a", State: holdStateCaptured, OriginalEnableVoting: true, RelaxedFields: []string{holdFieldEnableVoting}})
			first := true
			v.beforeWrite = func(p *committeeservice.UpdateCommitteeBasePayload) (bool, error) {
				if !first {
					return false, nil
				}
				first = false
				if tt.commitFirst {
					err := v.apply(p)
					tt.during(t, h, v)
					return true, err
				}
				tt.during(t, h, v)
				return false, nil // A's stale write now fails its ETag check
			}
			err := relaxCommitteeSetting(t.Context(), "00000000-0000-4000-8000-0000000000c1", holdFieldEnableVoting, true, "run-a")
			if (err != nil) != tt.wantErr || (err != nil && !errors.Is(err, errHoldNoLongerActive)) {
				t.Fatalf("err = %v, wantErr %v", err, tt.wantErr)
			}
			if v.enabled != tt.wantVoting {
				t.Errorf("enable_voting = %v, want %v", v.enabled, tt.wantVoting)
			}
		})
	}
}

// revisionedVoting is a committee base whose writes are checked against its
// revision, like committee-service's If-Match handling.
type revisionedVoting struct {
	enabled     bool
	revision    int
	beforeWrite func(*committeeservice.UpdateCommitteeBasePayload) (handled bool, err error)
}

func (v *revisionedVoting) etag() string { return fmt.Sprintf("rev-%d", v.revision) }

func (v *revisionedVoting) apply(p *committeeservice.UpdateCommitteeBasePayload) error {
	if p.IfMatch == nil || *p.IfMatch != v.etag() {
		return &committeeservice.ConflictError{Message: "revision mismatch"}
	}
	v.enabled = p.EnableVoting
	v.revision++
	return nil
}

// restoreBy simulates another run's forced restore write, then marks the hold restored.
func (v *revisionedVoting) restoreBy(t *testing.T, h *syncTestHarness, owner string) {
	t.Helper()
	v.enabled = true
	v.revision++
	v.markRestored(t, h, owner)
}

func (v *revisionedVoting) markRestored(t *testing.T, h *syncTestHarness, owner string) {
	t.Helper()
	now := time.Now()
	seedSettingsHold(t, h.store, committeeSettingsHold{Owner: owner, State: holdStateRestored, RestoredAt: &now, OriginalEnableVoting: true, RelaxedFields: []string{holdFieldEnableVoting}})
}

func (v *revisionedVoting) install(t *testing.T) {
	t.Helper()
	origBase, origUpdate := fetchCommitteeBase, updateCommitteeBaseFn
	t.Cleanup(func() { fetchCommitteeBase, updateCommitteeBaseFn = origBase, origUpdate })
	fetchCommitteeBase = func(_ context.Context, uid string) (*committeeservice.CommitteeBaseWithReadonlyAttributes, string, error) {
		return &committeeservice.CommitteeBaseWithReadonlyAttributes{UID: &uid, ProjectUID: sptr("p"), Name: sptr("C"), EnableVoting: v.enabled}, v.etag(), nil
	}
	updateCommitteeBaseFn = func(_ context.Context, p *committeeservice.UpdateCommitteeBasePayload) error {
		if v.beforeWrite != nil {
			if handled, err := v.beforeWrite(p); handled {
				return err
			}
		}
		return v.apply(p)
	}
}

func TestFilterMemberCommitteesNormalizesSFIDs(t *testing.T) {
	committee18, err := sfutil.Normalize18("a0B000000000001")
	if err != nil {
		t.Fatal(err)
	}
	project18, err := sfutil.Normalize18("a0P000000000002")
	if err != nil {
		t.Fatal(err)
	}
	stubV1CommitteeProjects(t, map[string]string{committee18: "p-other", "a0B000000000003AAA": project18})
	committees := []*memberCommittee{{sfid: committee18, uid: "u1"}, {sfid: "a0B000000000003AAA", uid: "u2"}}
	// 15-char forms of an 18-char committee and project SFID match.
	var res backfillCommitteeMembersResult
	got := filterMemberCommittees(t.Context(), committees, backfillCommitteeMembersOptions{committees: []string{committee18[:15]}}, &res)
	if len(got) != 1 || got[0].uid != "u1" {
		t.Errorf("--committee with a 15-char SFID kept %+v", got)
	}
	res = backfillCommitteeMembersResult{}
	got = filterMemberCommittees(t.Context(), committees, backfillCommitteeMembersOptions{excludeProjects: []string{project18[:15]}}, &res)
	if len(got) != 1 || got[0].uid != "u1" || res.committeesFiltered != 1 {
		t.Errorf("--exclude-project with a 15-char SFID kept %+v (filtered %d)", got, res.committeesFiltered)
	}
}

func TestFilterMemberCommitteesLeavesOutUnknownProjectsWhenExcluding(t *testing.T) {
	stubV1CommitteeProjects(t, map[string]string{"c2": "p2"})
	committees := []*memberCommittee{
		// No v1 committee row: the member row's project is not trusted.
		{sfid: "c1", uid: "u1", projectSFID: "p-from-member"},
		{sfid: "c2", uid: "u2", projectSFID: "p-from-member"},
	}
	var res backfillCommitteeMembersResult
	got := filterMemberCommittees(t.Context(), committees, backfillCommitteeMembersOptions{excludeProjects: []string{"p-excluded"}}, &res)
	if len(got) != 1 || got[0].uid != "u2" || res.committeesFiltered != 1 {
		t.Errorf("kept %+v (filtered %d)", got, res.committeesFiltered)
	}
	// Without --exclude-project an unknown project does not filter.
	res = backfillCommitteeMembersResult{}
	if got := filterMemberCommittees(t.Context(), committees, backfillCommitteeMembersOptions{}, &res); len(got) != 2 {
		t.Errorf("kept %+v", got)
	}
}

func TestFilterMemberCommitteesReadsProjectsOnlyForIncludedCommittees(t *testing.T) {
	// A pilot (--committee) must not fail on another committee's v1 read.
	orig := fetchV1CommitteeData
	t.Cleanup(func() { fetchV1CommitteeData = orig })
	fetchV1CommitteeData = func(_ context.Context, sfid string) (map[string]any, bool, error) {
		if sfid != "c1" {
			return nil, false, errors.New("nats down")
		}
		return map[string]any{"project_name__c": "p1"}, true, nil
	}
	committees := []*memberCommittee{{sfid: "c1", uid: "u1"}, {sfid: "c2", uid: "u2"}}
	var res backfillCommitteeMembersResult
	got := filterMemberCommittees(t.Context(), committees, backfillCommitteeMembersOptions{committees: []string{"c1"}}, &res)
	if len(got) != 1 || got[0].projectSFID != "p1" || res.errors != 0 {
		t.Errorf("kept %+v, errors %d", got, res.errors)
	}
}

func TestResolveMemberCommitteeProjects(t *testing.T) {
	setupMemberBackfillTest(t)
	fetchV1CommitteeData = func(_ context.Context, sfid string) (map[string]any, bool, error) {
		switch sfid {
		case "c-own":
			return map[string]any{"project_name__c": " p-committee "}, true, nil
		case "c-blank":
			return map[string]any{"project_name__c": ""}, true, nil
		case "c-deleted":
			return nil, false, nil
		}
		return nil, false, errors.New("nats down")
	}
	committees := []*memberCommittee{
		{sfid: "c-own", projectSFID: "p-member"},
		{sfid: "c-blank", projectSFID: "p-member"},
		{sfid: "c-deleted", projectSFID: "p-member"},
		{sfid: "c-error", projectSFID: "p-member"},
	}
	var res backfillCommitteeMembersResult
	resolveMemberCommitteeProjects(t.Context(), committees, true, &res)
	if c := committees[0]; c.projectSFID != "p-committee" || !c.projectKnown {
		t.Errorf("committee row project not used: %+v", c)
	}
	for _, c := range committees[1:] {
		if c.projectKnown {
			t.Errorf("%s: project must stay unknown: %+v", c.sfid, c)
		}
	}
	if res.errors != 1 {
		t.Errorf("errors = %d, want 1", res.errors)
	}

	// Without --exclude-project nothing depends on the read, so an error is
	// only logged and the member row's project is kept for the hold.
	failed := &memberCommittee{sfid: "c-error", projectSFID: "p-member"}
	res = backfillCommitteeMembersResult{}
	resolveMemberCommitteeProjects(t.Context(), []*memberCommittee{failed}, false, &res)
	if res.errors != 0 || failed.projectKnown || failed.projectSFID != "p-member" {
		t.Errorf("errors = %d, committee = %+v", res.errors, failed)
	}
}

func TestBackfillCommitteeMembersDryRunWritesNothing(t *testing.T) {
	h := setupMemberBackfillTest(t)
	memberRunObjects(t, h)
	v2 := &fakeV2Committee{enableVoting: true}
	v2.install(t)
	seedSettingsHold(t, h.store, committeeSettingsHold{CommitteeUID: "other-uid", State: holdStateRelaxed, RelaxedFields: []string{holdFieldEnableVoting}})
	h.store.mu.Lock()
	puts, updates, creates, deletes := h.store.putCalls, h.store.updateCalls, h.store.createCalls, h.store.deleteCalls
	h.store.mu.Unlock()
	reEmitCommitteeMemberV1ObjectFn = func(context.Context, string, string) (string, error) {
		t.Error("a dry run must not re-emit")
		return "", nil
	}

	res, err := backfillCommitteeMembers(t.Context(), backfillCommitteeMembersOptions{dryRun: true, relaxSettings: true, emitRate: 1, settleTimeout: time.Second})
	if err != nil || res.holdsPending != 1 || res.causes[memberCauseOrgMissing] != 1 {
		t.Fatalf("res = %+v, err = %v", res, err)
	}
	h.store.mu.Lock()
	defer h.store.mu.Unlock()
	if h.store.putCalls != puts || h.store.updateCalls != updates || h.store.createCalls != creates || h.store.deleteCalls != deletes {
		t.Errorf("a dry run wrote to the mapping store: put %d->%d update %d->%d create %d->%d delete %d->%d",
			puts, h.store.putCalls, updates, h.store.updateCalls, creates, h.store.createCalls, deletes, h.store.deleteCalls)
	}
	if v2.baseWrites != 0 || v2.settingsWrites != 0 {
		t.Errorf("a dry run wrote to v2: %+v", v2)
	}
}

func TestBackfillCommitteeMembersLimitCountsCommitteesWithWork(t *testing.T) {
	h := setupMemberBackfillTest(t)
	v2 := &fakeV2Committee{enableVoting: true}
	v2.install(t)
	// c1 has only a blocked member, so without --relax-committee-settings it
	// has nothing to re-emit and must not use up or count against --limit.
	for _, c := range []string{"c1", "c2", "c3"} {
		h.seed(t, "committee.sfid."+c, "uid-"+c)
	}
	memberBackfillLookupOrgFn = func(_ context.Context, sfid string) (*V1Organization, error) {
		return &V1Organization{ID: sfid, Name: "Org", Domain: "example.org"}, nil
	}
	scanSubjectDataFn = func(context.Context, jetstream.JetStream, string, string, time.Duration) (map[string][]byte, error) {
		return map[string][]byte{
			committeeMemberObjectSubjectPrefix + "m1": memberObject(t, "m1", "c1", "k1", ""),
			committeeMemberObjectSubjectPrefix + "m2": memberObject(t, "m2", "c2", "k2", "acct"),
			committeeMemberObjectSubjectPrefix + "m3": memberObject(t, "m3", "c3", "k3", "acct"),
		}, nil
	}
	reEmitCommitteeMemberV1ObjectFn = func(context.Context, string, string) (string, error) { return "", nil }
	lookupCommitteeMemberMappingFn = func(context.Context, string) bool { return true }
	opts := backfillCommitteeMembersOptions{dryRun: true, limit: 1, emitRate: 1000, settleTimeout: time.Second}

	dry, err := backfillCommitteeMembers(t.Context(), opts)
	if err != nil || dry.skippedLimit != 1 {
		t.Fatalf("dry run: skipped_limit = %d, err = %v", dry.skippedLimit, err)
	}
	opts.dryRun = false
	live, err := backfillCommitteeMembers(t.Context(), opts)
	if err != nil {
		t.Fatal(err)
	}
	if live.skippedLimit != dry.skippedLimit || live.committeesProcessed != 1 || live.committeesSkippedBlocked != 1 || live.emitted != 1 {
		t.Errorf("live = %+v, dry skipped_limit = %d", live, dry.skippedLimit)
	}
}

func TestMemberBackfillLockTimingLeavesRoomForRestore(t *testing.T) {
	// After its last heartbeat write a run notices a lost lease within the
	// give-up time plus one heartbeat interval and one store op, then still
	// restores the committee in progress. All of it must end before another
	// run may take the lock over.
	worst := memberBackfillLockGiveUp() + memberBackfillLockHeartbeat + memberBackfillLockOpTimeout + committeeRestoreTimeout
	if worst >= memberBackfillLockStale {
		t.Errorf("give-up %s + heartbeat %s + op timeout %s + restore %s = %s, must be under the takeover threshold %s",
			memberBackfillLockGiveUp(), memberBackfillLockHeartbeat, memberBackfillLockOpTimeout, committeeRestoreTimeout, worst, memberBackfillLockStale)
	}
}

func TestDryRunWarnsAboutRunningBackfill(t *testing.T) {
	h := setupMemberBackfillTest(t)
	h.seed(t, memberBackfillLockKey, lockJSON(t, memberBackfillLock{Owner: "live-run", HeartbeatAt: time.Now()}))
	var buf strings.Builder
	origLogger := logger
	logger = slog.New(slog.NewTextHandler(&buf, nil))
	t.Cleanup(func() { logger = origLogger })
	warnIfMemberBackfillRunning(t.Context())
	if !strings.Contains(buf.String(), "a live committee member backfill is running") {
		t.Errorf("log = %q", buf.String())
	}
	// A released lock (zero heartbeat) is not a running backfill.
	buf.Reset()
	h.seed(t, memberBackfillLockKey, lockJSON(t, memberBackfillLock{Owner: "live-run"}))
	warnIfMemberBackfillRunning(t.Context())
	if buf.Len() != 0 {
		t.Errorf("log = %q", buf.String())
	}
}
