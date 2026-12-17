// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"errors"
	"testing"
	"time"

	committeeservice "github.com/linuxfoundation/lfx-v2-committee-service/gen/committee_service"
	"github.com/patrickmn/go-cache"
)

// Tests for v1 → v2 deletes whose v2 object is already gone
// (lfx-self-serve#6250 gap 3, lfx-self-serve#5759). Synthetic IDs only.

const (
	delTestCommitteeUID  = "00000000-0000-4000-8000-0000000000c1"
	delTestCommitteeSFID = "a0C000000000001AAA"
	delTestProjectSFID   = "a0P000000000001AAA"
	delTestMemberUID     = "00000000-0000-4000-8000-0000000000a1"
	delTestOtherMember   = "00000000-0000-4000-8000-0000000000a2"
	delTestRecordSFID    = "a0B000000000011AAA"
	delTestContactSFID   = "003000000000011AAA"
)

var (
	delTestForwardKey   = "committee_member.sfid." + delTestRecordSFID
	delTestReverseKey   = "committee_member.uid." + delTestMemberUID
	delTestCompanionKey = committeeMemberRecordSFIDKey(delTestMemberUID)
)

// deleteTest stubs the committee-service endpoints used by the delete paths.
type deleteTest struct {
	*syncTestHarness
	getMember       func() error
	deleteMember    func() error
	getBase         func() error
	deleteCommittee func() error
	getMemberCalls  int
	deleteCalls     int
}

func setupDeleteTest(t *testing.T) *deleteTest {
	t.Helper()
	h := setupSyncTest(t, 200, "")
	dt := &deleteTest{syncTestHarness: h}
	ok := func() error { return nil }
	dt.getMember, dt.deleteMember, dt.getBase, dt.deleteCommittee = ok, ok, ok, ok

	origClient, origCache, origFetchBase := committeeClient, jwtTokenCache, fetchCommitteeBase
	t.Cleanup(func() { committeeClient, jwtTokenCache, fetchCommitteeBase = origClient, origCache, origFetchBase })
	jwtTokenCache = cache.New(time.Minute, time.Minute)
	for _, principal := range []string{"", "test-principal"} {
		jwtTokenCache.Set("jwt-"+committeeServiceAudience+"-"+principal, "test-token", cache.DefaultExpiration)
	}
	etag := "1"
	fetchCommitteeBase = func(context.Context, string) (*committeeservice.CommitteeBaseWithReadonlyAttributes, string, error) {
		if err := dt.getBase(); err != nil {
			return nil, "", wrapCommitteeServiceError("failed to fetch committee base", err)
		}
		return &committeeservice.CommitteeBaseWithReadonlyAttributes{}, etag, nil
	}
	committeeClient = &committeeservice.Client{
		GetCommitteeMemberEndpoint: func(context.Context, any) (any, error) {
			dt.getMemberCalls++
			if err := dt.getMember(); err != nil {
				return nil, err
			}
			return &committeeservice.GetCommitteeMemberResult{Member: &committeeservice.CommitteeMemberFullWithReadonlyAttributes{}, Etag: &etag}, nil
		},
		DeleteCommitteeMemberEndpoint: func(context.Context, any) (any, error) {
			dt.deleteCalls++
			return nil, dt.deleteMember()
		},
		DeleteCommitteeEndpoint: func(context.Context, any) (any, error) {
			dt.deleteCalls++
			return nil, dt.deleteCommittee()
		},
	}
	return dt
}

func (dt *deleteTest) seedMember(t *testing.T, forwardValue string) {
	t.Helper()
	dt.seed(t, "committee.sfid."+delTestCommitteeSFID, delTestCommitteeUID)
	dt.seed(t, "committee.uid."+delTestCommitteeUID, delTestProjectSFID+":"+delTestCommitteeSFID)
	dt.seed(t, delTestForwardKey, forwardValue)
	dt.seed(t, delTestReverseKey, delTestProjectSFID+":"+delTestCommitteeSFID+":"+delTestContactSFID)
	dt.seed(t, delTestCompanionKey, delTestRecordSFID)
}

func (dt *deleteTest) deleteMemberRecord(t *testing.T) bool {
	t.Helper()
	return handleCommitteeMemberDelete(t.Context(), "platform-community__c."+delTestRecordSFID, delTestRecordSFID, "", nil)
}

func (dt *deleteTest) assertMemberTombstoned(t *testing.T) {
	t.Helper()
	for _, key := range []string{delTestForwardKey, delTestReverseKey, delTestCompanionKey} {
		dt.assertMapping(t, key, tombstoneMarker)
	}
}

func (dt *deleteTest) assertMemberLive(t *testing.T) {
	t.Helper()
	dt.assertMapping(t, delTestForwardKey, delTestCommitteeUID+":"+delTestMemberUID)
	dt.assertMapping(t, delTestReverseKey, delTestProjectSFID+":"+delTestCommitteeSFID+":"+delTestContactSFID)
	dt.assertMapping(t, delTestCompanionKey, delTestRecordSFID)
}

func assertNoDeleteMarker(t *testing.T, res markerResource, id string) {
	t.Helper()
	if consumePendingMarker(t.Context(), markerV1ToV2, markerOpDelete, res, id) {
		t.Errorf("v1_to_v2 delete marker for %s left behind", id)
	}
}

func notFound(msg string) error { return &committeeservice.NotFoundError{Message: msg} }

func TestIsCommitteeServiceNotFound(t *testing.T) {
	if !isCommitteeServiceNotFound(wrapCommitteeServiceError("op", notFound("committee not found"))) {
		t.Error("wrapped NotFoundError not detected")
	}
	for _, err := range []error{nil, errors.New("boom"), wrapCommitteeServiceError("op", &committeeservice.InternalServerError{Message: "x"})} {
		if isCommitteeServiceNotFound(err) {
			t.Errorf("isCommitteeServiceNotFound(%v) = true", err)
		}
	}
}

func TestCommitteeMemberDeleteCommitteeGoneTombstonesMappings(t *testing.T) {
	dt := setupDeleteTest(t)
	dt.seedMember(t, delTestCommitteeUID+":"+delTestMemberUID)
	dt.getMember = func() error { return notFound("committee not found") }

	if dt.deleteMemberRecord(t) {
		t.Fatal("retry = true; want ACK when v2 committee is gone")
	}
	dt.assertMemberTombstoned(t)
	if dt.deleteCalls != 0 {
		t.Errorf("DELETE calls = %d; want 0", dt.deleteCalls)
	}
	assertNoDeleteMarker(t, markerResourceCommitteeMember, delTestMemberUID)
}

func TestCommitteeMemberDeleteMemberGoneOnDeleteTombstonesMappings(t *testing.T) {
	dt := setupDeleteTest(t)
	dt.seedMember(t, delTestCommitteeUID+":"+delTestMemberUID)
	dt.deleteMember = func() error { return notFound("committee member not found") }

	if dt.deleteMemberRecord(t) {
		t.Fatal("retry = true; want ACK when v2 member is gone")
	}
	dt.assertMemberTombstoned(t)
	assertNoDeleteMarker(t, markerResourceCommitteeMember, delTestMemberUID)
}

func TestCommitteeMemberDeleteServerErrorRetries(t *testing.T) {
	for name, err := range map[string]error{
		"5xx":       &committeeservice.InternalServerError{Message: "boom"},
		"transport": context.DeadlineExceeded,
	} {
		t.Run(name, func(t *testing.T) {
			dt := setupDeleteTest(t)
			dt.seedMember(t, delTestCommitteeUID+":"+delTestMemberUID)
			dt.getMember = func() error { return err }

			if !dt.deleteMemberRecord(t) {
				t.Fatal("retry = false; want retry")
			}
			dt.assertMemberLive(t)
			assertNoDeleteMarker(t, markerResourceCommitteeMember, delTestMemberUID)
		})
	}
}

func TestCommitteeMemberDeleteNotFoundKeepsReassignedForward(t *testing.T) {
	dt := setupDeleteTest(t)
	dt.seedMember(t, delTestCommitteeUID+":"+delTestMemberUID)
	other := delTestCommitteeUID + ":" + delTestOtherMember
	dt.getMember = func() error {
		// A concurrent writer claims the record for another member.
		dt.seed(t, delTestForwardKey, other)
		return notFound("committee not found")
	}

	if !dt.deleteMemberRecord(t) {
		t.Fatal("retry = false; want retry after the forward mapping changed")
	}
	dt.assertMapping(t, delTestForwardKey, other)
}

func TestCommitteeMemberDeleteLegacyForwardResolvesCommittee(t *testing.T) {
	dt := setupDeleteTest(t)
	dt.seedMember(t, delTestMemberUID)
	dt.seed(t, "committee.sfid."+delTestCommitteeSFID, delTestCommitteeUID)
	dt.getMember = func() error { return notFound("committee not found") }

	if dt.deleteMemberRecord(t) {
		t.Fatal("retry = true; want ACK")
	}
	if dt.getMemberCalls != 1 {
		t.Errorf("GET member calls = %d; want 1 (committee resolved from reverse mapping)", dt.getMemberCalls)
	}
	dt.assertMemberTombstoned(t)
}

func TestCommitteeMemberDeleteLegacyForwardDeletesLiveMember(t *testing.T) {
	dt := setupDeleteTest(t)
	dt.seedMember(t, delTestMemberUID)
	dt.seed(t, "committee.sfid."+delTestCommitteeSFID, delTestCommitteeUID)

	if dt.deleteMemberRecord(t) {
		t.Fatal("retry = true; want ACK")
	}
	if dt.deleteCalls != 1 {
		t.Errorf("DELETE calls = %d; want 1", dt.deleteCalls)
	}
	dt.assertMemberTombstoned(t)
}

func TestCommitteeMemberDeleteLegacyForwardTombstonedCommittee(t *testing.T) {
	dt := setupDeleteTest(t)
	dt.seedMember(t, delTestMemberUID)
	dt.seed(t, "committee.sfid."+delTestCommitteeSFID, tombstoneMarker)

	if dt.deleteMemberRecord(t) {
		t.Fatal("retry = true; want ACK")
	}
	if dt.getMemberCalls != 0 || dt.deleteCalls != 0 {
		t.Errorf("v2 calls = %d GET, %d DELETE; want none for a deleted committee", dt.getMemberCalls, dt.deleteCalls)
	}
	dt.assertMemberTombstoned(t)
}

func TestCommitteeMemberDeleteLegacyForwardWithoutReverse(t *testing.T) {
	dt := setupDeleteTest(t)
	dt.seed(t, delTestForwardKey, delTestMemberUID)

	if dt.deleteMemberRecord(t) {
		t.Fatal("retry = true; want ACK")
	}
	dt.assertMapping(t, delTestForwardKey, tombstoneMarker)
	if dt.getMemberCalls != 0 {
		t.Errorf("GET member calls = %d; want 0", dt.getMemberCalls)
	}
}

func TestCommitteeDeleteGoneTombstonesMappings(t *testing.T) {
	dt := setupDeleteTest(t)
	dt.seed(t, "committee.sfid."+delTestCommitteeSFID, delTestCommitteeUID)
	dt.seed(t, "committee.uid."+delTestCommitteeUID, delTestProjectSFID+":"+delTestCommitteeSFID)
	dt.getBase = func() error { return notFound("committee not found") }

	if handleCommitteeDelete(t.Context(), "platform-collaboration__c."+delTestCommitteeSFID, delTestCommitteeSFID, "") {
		t.Fatal("retry = true; want ACK when v2 committee is gone")
	}
	dt.assertMapping(t, "committee.sfid."+delTestCommitteeSFID, tombstoneMarker)
	dt.assertMapping(t, "committee.uid."+delTestCommitteeUID, tombstoneMarker)
	assertNoDeleteMarker(t, markerResourceCommittee, delTestCommitteeUID)
}

func TestCommitteeDeleteServerErrorRetries(t *testing.T) {
	dt := setupDeleteTest(t)
	dt.seed(t, "committee.sfid."+delTestCommitteeSFID, delTestCommitteeUID)
	dt.seed(t, "committee.uid."+delTestCommitteeUID, delTestProjectSFID+":"+delTestCommitteeSFID)
	dt.getBase = func() error { return &committeeservice.ServiceUnavailableError{Message: "down"} }

	if !handleCommitteeDelete(t.Context(), "platform-collaboration__c."+delTestCommitteeSFID, delTestCommitteeSFID, "") {
		t.Fatal("retry = false; want retry")
	}
	dt.assertMapping(t, "committee.sfid."+delTestCommitteeSFID, delTestCommitteeUID)
	dt.assertMapping(t, "committee.uid."+delTestCommitteeUID, delTestProjectSFID+":"+delTestCommitteeSFID)
}

// failingStore fails reads of getKey, every write of putKey (tombstoneMapping
// writes through Create/Update) and updates of updateKey.
type failingStore struct {
	*fakeMappingStore
	getKey, putKey, updateKey string
}

func (s *failingStore) Get(ctx context.Context, key string) (MappingEntry, error) {
	if key == s.getKey {
		return MappingEntry{}, errors.New("store unavailable")
	}
	return s.fakeMappingStore.Get(ctx, key)
}

func (s *failingStore) Put(ctx context.Context, key string, value []byte) (uint64, error) {
	if key == s.putKey {
		return 0, errors.New("store unavailable")
	}
	return s.fakeMappingStore.Put(ctx, key, value)
}

func (s *failingStore) Update(ctx context.Context, key string, value []byte, revision uint64) (uint64, error) {
	if key == s.updateKey || key == s.putKey {
		return 0, errors.New("store unavailable")
	}
	return s.fakeMappingStore.Update(ctx, key, value, revision)
}

func (s *failingStore) Create(ctx context.Context, key string, value []byte) (uint64, error) {
	if key == s.putKey {
		return 0, errors.New("store unavailable")
	}
	return s.fakeMappingStore.Create(ctx, key, value)
}

func TestCommitteeMemberDeleteGoneReverseTombstoneFailureRetries(t *testing.T) {
	dt := setupDeleteTest(t)
	dt.seedMember(t, delTestCommitteeUID+":"+delTestMemberUID)
	dt.getMember = func() error { return notFound("committee not found") }
	mappingStore = &failingStore{fakeMappingStore: dt.store, updateKey: delTestReverseKey}

	if !dt.deleteMemberRecord(t) {
		t.Fatal("retry = false; want retry when the reverse mapping cannot be tombstoned")
	}
	// The forward key stays live so the redelivery finds the member again.
	dt.assertMapping(t, delTestForwardKey, delTestCommitteeUID+":"+delTestMemberUID)
}

func TestCommitteeMemberDeleteGoneForwardUpdateErrorRetries(t *testing.T) {
	dt := setupDeleteTest(t)
	dt.seedMember(t, delTestCommitteeUID+":"+delTestMemberUID)
	dt.getMember = func() error { return notFound("committee not found") }
	mappingStore = &failingStore{fakeMappingStore: dt.store, updateKey: delTestForwardKey}

	if !dt.deleteMemberRecord(t) {
		t.Fatal("retry = false; want retry when the forward tombstone fails")
	}
	dt.assertMapping(t, delTestForwardKey, delTestCommitteeUID+":"+delTestMemberUID)
}

func TestCommitteeMemberDeleteLegacyForwardUnresolvable(t *testing.T) {
	for _, tt := range []struct {
		name, reverse, wantForward string
		retry                      bool
	}{
		{name: "reverse tombstoned", reverse: tombstoneMarker, wantForward: tombstoneMarker},
		{name: "reverse malformed", reverse: "not-a-reverse-mapping", wantForward: delTestMemberUID},
		{name: "committee unmapped", reverse: delTestProjectSFID + ":" + delTestCommitteeSFID + ":" + delTestContactSFID, wantForward: delTestMemberUID, retry: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dt := setupDeleteTest(t)
			dt.seed(t, delTestForwardKey, delTestMemberUID)
			dt.seed(t, delTestReverseKey, tt.reverse)
			dt.seed(t, delTestCompanionKey, delTestRecordSFID)

			if retry := dt.deleteMemberRecord(t); retry != tt.retry {
				t.Fatalf("retry = %v; want %v", retry, tt.retry)
			}
			dt.assertMapping(t, delTestForwardKey, tt.wantForward)
			if dt.getMemberCalls != 0 || dt.deleteCalls != 0 {
				t.Errorf("v2 calls = %d GET, %d DELETE; want none", dt.getMemberCalls, dt.deleteCalls)
			}
		})
	}
}

func TestCommitteeMemberDeleteLegacyForwardStoreErrorRetries(t *testing.T) {
	dt := setupDeleteTest(t)
	dt.seedMember(t, delTestMemberUID)
	mappingStore = &failingStore{fakeMappingStore: dt.store, getKey: "committee.sfid." + delTestCommitteeSFID}

	if !dt.deleteMemberRecord(t) {
		t.Fatal("retry = false; want retry when the committee mapping cannot be read")
	}
	dt.assertMapping(t, delTestForwardKey, delTestMemberUID)
}

func TestCommitteeDeleteGoneKeepsReassignedForward(t *testing.T) {
	dt := setupDeleteTest(t)
	other := "00000000-0000-4000-8000-0000000000c2"
	dt.seed(t, "committee.sfid."+delTestCommitteeSFID, delTestCommitteeUID)
	dt.seed(t, "committee.uid."+delTestCommitteeUID, delTestProjectSFID+":"+delTestCommitteeSFID)
	dt.getBase = func() error {
		dt.seed(t, "committee.sfid."+delTestCommitteeSFID, other)
		return notFound("committee not found")
	}

	if !handleCommitteeDelete(t.Context(), "platform-collaboration__c."+delTestCommitteeSFID, delTestCommitteeSFID, "") {
		t.Fatal("retry = false; want retry after the forward mapping changed")
	}
	dt.assertMapping(t, "committee.sfid."+delTestCommitteeSFID, other)
	// The gone committee's own reverse mapping is tombstoned before the
	// forward check.
	dt.assertMapping(t, "committee.uid."+delTestCommitteeUID, tombstoneMarker)
}

func TestCommitteeDeleteGoneReverseTombstoneFailureRetries(t *testing.T) {
	dt := setupDeleteTest(t)
	dt.seed(t, "committee.sfid."+delTestCommitteeSFID, delTestCommitteeUID)
	dt.seed(t, "committee.uid."+delTestCommitteeUID, delTestProjectSFID+":"+delTestCommitteeSFID)
	dt.getBase = func() error { return notFound("committee not found") }
	mappingStore = &failingStore{fakeMappingStore: dt.store, updateKey: "committee.uid." + delTestCommitteeUID}

	if !handleCommitteeDelete(t.Context(), "platform-collaboration__c."+delTestCommitteeSFID, delTestCommitteeSFID, "") {
		t.Fatal("retry = false; want retry when the reverse mapping cannot be tombstoned")
	}
	// The forward key stays live so the redelivery finds the committee again.
	dt.assertMapping(t, "committee.sfid."+delTestCommitteeSFID, delTestCommitteeUID)
}

func TestCommitteeMemberDeleteLegacyGoneCompanionFailureResumesWithoutV2(t *testing.T) {
	dt := setupDeleteTest(t)
	dt.seedMember(t, delTestMemberUID)
	dt.seed(t, "committee.sfid."+delTestCommitteeSFID, delTestCommitteeUID)
	dt.getMember = func() error { return notFound("committee not found") }
	failing := &failingStore{fakeMappingStore: dt.store, updateKey: delTestCompanionKey}
	mappingStore = failing

	if !dt.deleteMemberRecord(t) {
		t.Fatal("retry = false; want retry when the companion cannot be tombstoned")
	}
	dt.assertMapping(t, delTestReverseKey, tombstoneMarker)
	dt.assertMapping(t, delTestForwardKey, delTestMemberUID)

	failing.updateKey = ""
	if dt.deleteMemberRecord(t) {
		t.Fatal("retry = true on redelivery; want ACK")
	}
	dt.assertMemberTombstoned(t)
	if dt.getMemberCalls != 1 || dt.deleteCalls != 0 {
		t.Errorf("unexpected API calls during cleanup: %d GET, %d DELETE", dt.getMemberCalls, dt.deleteCalls)
	}
}

func TestCommitteeMemberDeleteLegacyForwardTombstonedReverseUpdateFailureRetries(t *testing.T) {
	dt := setupDeleteTest(t)
	dt.seed(t, delTestForwardKey, delTestMemberUID)
	dt.seed(t, delTestReverseKey, tombstoneMarker)
	failing := &failingStore{fakeMappingStore: dt.store, updateKey: delTestForwardKey}
	mappingStore = failing

	if !dt.deleteMemberRecord(t) {
		t.Fatal("retry = false; want retry when the legacy forward mapping cannot be tombstoned")
	}
	dt.assertMapping(t, delTestForwardKey, delTestMemberUID)

	failing.updateKey = ""
	if dt.deleteMemberRecord(t) {
		t.Fatal("retry = true on redelivery; want ACK")
	}
	dt.assertMapping(t, delTestForwardKey, tombstoneMarker)
}

func TestCommitteeDeleteGoneForwardUpdateFailureRedeliveryFinishes(t *testing.T) {
	dt := setupDeleteTest(t)
	dt.seed(t, "committee.sfid."+delTestCommitteeSFID, delTestCommitteeUID)
	dt.seed(t, "committee.uid."+delTestCommitteeUID, delTestProjectSFID+":"+delTestCommitteeSFID)
	dt.getBase = func() error { return notFound("committee not found") }
	failing := &failingStore{fakeMappingStore: dt.store, updateKey: "committee.sfid." + delTestCommitteeSFID}
	mappingStore = failing

	if !handleCommitteeDelete(t.Context(), "platform-collaboration__c."+delTestCommitteeSFID, delTestCommitteeSFID, "") {
		t.Fatal("retry = false; want retry when the forward tombstone fails")
	}
	dt.assertMapping(t, "committee.sfid."+delTestCommitteeSFID, delTestCommitteeUID)

	failing.updateKey = ""
	if handleCommitteeDelete(t.Context(), "platform-collaboration__c."+delTestCommitteeSFID, delTestCommitteeSFID, "") {
		t.Fatal("retry = true on redelivery; want ACK")
	}
	dt.assertMapping(t, "committee.sfid."+delTestCommitteeSFID, tombstoneMarker)
	dt.assertMapping(t, "committee.uid."+delTestCommitteeUID, tombstoneMarker)
}
