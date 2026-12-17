// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"errors"
	"testing"

	committeeservice "github.com/linuxfoundation/lfx-v2-committee-service/gen/committee_service"
	projectservice "github.com/linuxfoundation/lfx-v2-project-service/api/project/v1/gen/project_service"
)

func TestProjectHandlersRequireMatchingReverseMapping(t *testing.T) {
	for _, tt := range []struct {
		name    string
		reverse string
		retry   bool
	}{
		{name: "missing", retry: true},
		{name: "different source", reverse: "a00000000000002AAA"},
		{name: "tombstoned", reverse: tombstoneMarker},
	} {
		t.Run(tt.name, func(t *testing.T) {
			store := setupHandlerMarkerTest(t)
			const sfid, uid = "a00000000000001AAA", "00000000-0000-4000-8000-000000000001"
			ctx := t.Context()
			forward := "project.sfid." + sfid
			if _, err := store.Put(ctx, forward, []byte(uid)); err != nil {
				t.Fatal(err)
			}
			if tt.reverse != "" {
				if _, err := store.Put(ctx, "project.uid."+uid, []byte(tt.reverse)); err != nil {
					t.Fatal(err)
				}
			}
			const parentSFID = "a00000000000003AAA"
			if _, err := store.Put(ctx, "project.sfid."+parentSFID, []byte("00000000-0000-4000-8000-000000000003")); err != nil {
				t.Fatal(err)
			}
			row := map[string]any{"sfid": sfid, "slug__c": "fixture", "name": "Fixture", "parent_project__c": parentSFID}
			readLatestV1ProjectRow = func(context.Context, string) (map[string]any, uint64, error) {
				return row, 1, nil
			}
			fetchProjectBase = func(context.Context, string) (*projectservice.ProjectBase, string, error) {
				t.Fatal("requested a v2 project without verifying its reverse mapping")
				return nil, "", nil
			}
			key := "salesforce-project__c." + sfid
			if retry := handleProjectUpdate(ctx, key, row); retry != tt.retry {
				t.Errorf("update retry = %v, want %v", retry, tt.retry)
			}
			if retry := handleProjectDelete(ctx, key, sfid, ""); retry != tt.retry {
				t.Errorf("delete retry = %v, want %v", retry, tt.retry)
			}
			entry, err := store.Get(ctx, forward)
			if err != nil || string(entry.Value) != uid {
				t.Errorf("forward mapping changed: entry = %+v, error = %v", entry, err)
			}
		})
	}
}

func TestCommitteeHandlersRequireMatchingReverseMapping(t *testing.T) {
	for _, tt := range []struct {
		name, reverse string
		retry         bool
	}{
		{name: "missing", retry: true},
		{name: "different committee", reverse: claimTestProjectSFID + ":different-committee"},
		{name: "different project", reverse: "different-project:" + claimTestCommitteeSFID},
		{name: "tombstoned", reverse: tombstoneMarker},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := setupClaimTest(t)
			reverseKey := "committee.uid." + claimTestCommitteeUID
			if tt.reverse == "" {
				if err := h.store.Delete(t.Context(), reverseKey); err != nil {
					t.Fatal(err)
				}
			} else {
				h.seed(t, reverseKey, tt.reverse)
			}
			origFetchBase, origFetchV1 := fetchCommitteeBase, fetchV1CommitteeData
			t.Cleanup(func() { fetchCommitteeBase, fetchV1CommitteeData = origFetchBase, origFetchV1 })
			row := map[string]any{"sfid": claimTestCommitteeSFID, "project_name__c": claimTestProjectSFID, "mailing_list__c": "Fixture"}
			fetchV1CommitteeData = func(context.Context, string) (map[string]any, bool, error) { return row, true, nil }
			fetchCommitteeBase = func(context.Context, string) (*committeeservice.CommitteeBaseWithReadonlyAttributes, string, error) {
				t.Fatal("requested a v2 committee without verifying its reverse mapping")
				return nil, "", nil
			}
			if retry := handleCommitteeUpdate(t.Context(), "platform-collaboration__c."+claimTestCommitteeSFID, row); retry != tt.retry {
				t.Errorf("committee update retry = %v, want %v", retry, tt.retry)
			}
			if retry := h.handle(t, claimTestRecordSFID); retry != tt.retry || h.createCalls != 0 {
				t.Errorf("member create retry = %v, calls = %d; want retry = %v, calls = 0", retry, h.createCalls, tt.retry)
			}
		})
	}
}

func TestMemberDeleteRejectsCompanionForAnotherRecord(t *testing.T) {
	h := setupDeleteTest(t)
	h.seedMember(t, delTestCommitteeUID+":"+delTestMemberUID)
	h.seed(t, delTestCompanionKey, "a0B000000000022AAA")
	if h.deleteMemberRecord(t) || h.getMemberCalls != 0 || h.deleteCalls != 0 {
		t.Fatal("a mismatched member mapping must not call v2 or retry")
	}
	h.assertMapping(t, delTestForwardKey, delTestCommitteeUID+":"+delTestMemberUID)
	h.assertMapping(t, delTestCompanionKey, "a0B000000000022AAA")
}

func TestProjectUpdateRecoversCreateWithoutRepeatingPOST(t *testing.T) {
	const sfid, uid = "a00000000000001AAA", "00000000-0000-4000-8000-000000000001"
	ctx := t.Context()
	store := setupHandlerMarkerTest(t)
	failing := &failingStore{fakeMappingStore: store, putKey: "project.uid." + uid}
	mappingStore = failing
	if _, err := store.Put(ctx, "project.sfid.parent", []byte("00000000-0000-4000-8000-000000000003")); err != nil {
		t.Fatal(err)
	}
	row := map[string]any{"sfid": sfid, "slug__c": "fixture", "name": "Fixture", "parent_project__c": "parent"}
	readLatestV1ProjectRow = func(context.Context, string) (map[string]any, uint64, error) { return row, 1, nil }
	origCreate, origUpdate := createProjectFromV1, updateProjectFromV1
	t.Cleanup(func() { createProjectFromV1, updateProjectFromV1 = origCreate, origUpdate })
	var creates, updates int
	createProjectFromV1 = func(context.Context, *projectservice.CreateProjectPayload, string) (*projectservice.ProjectFull, error) {
		creates++
		return &projectservice.ProjectFull{UID: sptr(uid)}, nil
	}
	updateProjectFromV1 = func(context.Context, *projectservice.UpdateProjectBasePayload, *projectservice.UpdateProjectSettingsPayload, staffClearFlags, string) (bool, error) {
		updates++
		return false, nil
	}
	key := "salesforce-project__c." + sfid
	if !handleProjectUpdate(ctx, key, row) {
		t.Fatal("reverse write failure must redeliver the project upsert")
	}
	failing.putKey = ""
	if retry := handleProjectUpdate(ctx, key, row); retry || creates != 1 || updates != 1 {
		t.Fatalf("redelivery: retry=%v POSTs=%d updates=%d; want false, 1, 1", retry, creates, updates)
	}
}

func TestProjectCreateRecoverySeedsOriginalFormationLeadHistory(t *testing.T) {
	const sfid, uid = "a00000000000001AAA", "00000000-0000-4000-8000-000000000001"
	ctx := t.Context()
	store := setupHandlerMarkerTest(t)
	failing := &failingStore{fakeMappingStore: store, putKey: formationReconcilePrefix + uid}
	mappingStore = failing
	if _, err := store.Put(ctx, "project.sfid.parent", []byte("00000000-0000-4000-8000-000000000003")); err != nil {
		t.Fatal(err)
	}
	row := map[string]any{"sfid": sfid, "slug__c": "fixture", "name": "Fixture", "parent_project__c": "parent",
		formationLeadVersionsKey: map[string]uint64{"name": 2, "email": 3, "avatar": 1}}
	revision := uint64(7)
	readLatestV1ProjectRow = func(context.Context, string) (map[string]any, uint64, error) { return row, revision, nil }
	origCreate, origUpdate := createProjectFromV1, updateProjectFromV1
	t.Cleanup(func() { createProjectFromV1, updateProjectFromV1 = origCreate, origUpdate })
	var creates, updates int
	createProjectFromV1 = func(context.Context, *projectservice.CreateProjectPayload, string) (*projectservice.ProjectFull, error) {
		creates++
		return &projectservice.ProjectFull{UID: sptr(uid)}, nil
	}
	updateProjectFromV1 = func(context.Context, *projectservice.UpdateProjectBasePayload, *projectservice.UpdateProjectSettingsPayload, staffClearFlags, string) (bool, error) {
		updates++
		marker, found, err := formationLeadObligation(ctx, uid)
		if err != nil || !found || marker.ProcessedHumanRev != 7 || marker.ProcessedFields["name"] != 2 || marker.ProcessedFields["email"] != 3 || marker.ProcessedFields["avatar"] != 1 {
			t.Errorf("expected create-time watermark before update: marker=%+v found=%v err=%v", marker, found, err)
		}
		return false, nil
	}
	key := "salesforce-project__c." + sfid
	if !handleProjectUpdateAtRevision(ctx, key, row, revision) {
		t.Fatal("watermark write failure must redeliver the project upsert")
	}
	if _, err := store.Get(ctx, "project.sfid."+sfid); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("published project mapping before watermark: %v", err)
	}
	failing.putKey = ""
	row[formationLeadVersionsKey] = map[string]uint64{"name": 4, "email": 3, "avatar": 1}
	revision = 8
	if retry := handleProjectUpdateAtRevision(ctx, key, row, revision); retry || creates != 1 || updates != 1 {
		t.Fatalf("redelivery: retry=%v POSTs=%d updates=%d; want false, 1, 1", retry, creates, updates)
	}
}

func TestV2CreateFailureReservation(t *testing.T) {
	for _, tt := range []struct {
		name, resource string
		createErr      error
		retryAllowed   bool
	}{
		{"token", "project", errors.New("synthetic token error"), true},
		{"bad request", "project", wrapProjectServiceError("create", &projectservice.BadRequestError{}), true},
		{"forbidden", "committee", wrapCommitteeServiceError("create", &committeeservice.ForbiddenError{}), true},
		{"not found", "committee_member", wrapCommitteeServiceError("create", &committeeservice.NotFoundError{}), true},
		{"project conflict", "project", wrapProjectServiceError("create", &projectservice.ConflictError{}), true},
		{"member conflict", "committee_member", wrapCommitteeServiceError("create", &committeeservice.ConflictError{}), false},
		{"internal", "project", wrapProjectServiceError("create", &projectservice.InternalServerError{}), false},
		{"unavailable", "committee", wrapCommitteeServiceError("create", &committeeservice.ServiceUnavailableError{}), false},
		{"timeout", "project", wrapProjectServiceError("create", context.DeadlineExceeded), false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			setupHandlerMarkerTest(t)
			ctx := t.Context()
			const sfid = "a00000000000001AAA"
			revision, err := reserveV2CreateMapping(ctx, tt.resource, sfid)
			if err != nil {
				t.Fatal(err)
			}
			if err := recordV2CreateMapping(ctx, tt.resource, sfid, v2CreateResult{}, revision, tt.createErr); err != nil {
				t.Fatal(err)
			}
			_, _, readErr := readV1ForwardMapping(ctx, tt.resource, sfid)
			if readErr == nil || errors.Is(readErr, ErrKeyNotFound) != tt.retryAllowed {
				t.Errorf("forward lookup returned %v; another POST allowed = %v", readErr, tt.retryAllowed)
			}
			_, reserveErr := reserveV2CreateMapping(ctx, tt.resource, sfid)
			if (reserveErr == nil) != tt.retryAllowed || (!tt.retryAllowed && !errors.Is(reserveErr, ErrKeyExists)) {
				t.Errorf("second reservation returned %v; another POST allowed = %v", reserveErr, tt.retryAllowed)
			}
		})
	}
}

func TestReadV1ForwardMappingRecoversRecordedCreate(t *testing.T) {
	for _, tt := range []struct{ resource, sfid, projectSFID, reverse string }{
		{"project", "a00000000000001AAA", "", "a00000000000001AAA"},
		{"committee", "0a000000-0000-4000-8000-000000000001", "a00000000000001AAA", "a00000000000001AAA:0a000000-0000-4000-8000-000000000001"},
	} {
		t.Run(tt.resource, func(t *testing.T) {
			const uid = "00000000-0000-4000-8000-000000000001"
			ctx := t.Context()
			store := setupHandlerMarkerTest(t)
			reverseKey := tt.resource + ".uid." + uid
			mappingStore = &failingStore{fakeMappingStore: store, putKey: reverseKey}
			revision, err := reserveV2CreateMapping(ctx, tt.resource, tt.sfid)
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err := readV1ForwardMapping(ctx, tt.resource, tt.sfid); err == nil || errors.Is(err, ErrKeyNotFound) {
				t.Fatalf("pending result must block another create, got %v", err)
			}
			result := v2CreateResult{UID: uid, ProjectSFID: tt.projectSFID}
			if err := recordV2CreateMapping(ctx, tt.resource, tt.sfid, result, revision, nil); err != nil {
				t.Fatal(err)
			}
			if err := publishV2CreateMapping(ctx, tt.resource, tt.sfid, result); err == nil {
				t.Fatal("expected reverse publication to fail")
			}
			if _, err := store.Get(ctx, tt.resource+".sfid."+tt.sfid); !errors.Is(err, ErrKeyNotFound) {
				t.Fatalf("forward mapping must stay unpublished after a reverse write failure, got %v", err)
			}
			mappingStore = store
			entry, recovered, err := readV1ForwardMapping(ctx, tt.resource, tt.sfid)
			if err != nil || !recovered || string(entry.Value) != uid {
				t.Fatalf("create mapping not recovered: entry=%+v recovered=%v err=%v", entry, recovered, err)
			}
			entry, err = store.Get(ctx, reverseKey)
			if err != nil || string(entry.Value) != tt.reverse {
				t.Fatalf("reverse mapping not recovered: entry=%+v err=%v", entry, err)
			}
		})
	}
}
