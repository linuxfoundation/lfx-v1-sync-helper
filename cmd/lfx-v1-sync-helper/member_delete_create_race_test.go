// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	committeeservice "github.com/linuxfoundation/lfx-v2-committee-service/gen/committee_service"
)

// Tests for a PCC member delete written as UPDATE + DELETE on an unmapped row:
// the UPDATE half must not leave a v2 member that the DELETE half misses.
// Synthetic IDs only.

func deletedV1Data(recordSFID string) map[string]any {
	data := claimTestV1Data(recordSFID)
	data["_sdc_deleted_at"] = "2026-01-01T00:00:00Z"
	return data
}

func (ct *claimTest) storeV1Row(t *testing.T, data map[string]any) {
	t.Helper()
	value, err := json.Marshal(data)
	if err != nil {
		t.Fatal(err)
	}
	key := v1CommitteeMemberObjectKeyPrefix + claimTestRecordSFID
	ct.v1.data[key] = value
	ct.v1.rev[key]++
}

func (ct *claimTest) deleteRow(t *testing.T) bool {
	t.Helper()
	return handleCommitteeMemberDelete(t.Context(), v1CommitteeMemberObjectKeyPrefix+claimTestRecordSFID, claimTestRecordSFID, "", deletedV1Data(claimTestRecordSFID))
}

func (ct *claimTest) assertClaimReleased(t *testing.T) {
	t.Helper()
	fresh, err := hasFreshMemberCreateClaim(t.Context(), claimTestCommitteeUID, claimTestEmail)
	if err != nil || fresh {
		t.Errorf("fresh claim = %v, error = %v; want released", fresh, err)
	}
}

func TestMemberCreateSkipsRowDeletedBeforePost(t *testing.T) {
	ct := setupClaimTest(t)
	ct.storeV1Row(t, deletedV1Data(claimTestRecordSFID))

	// The UPDATE half carries the live image; the stored row is already deleted.
	if ct.handle(t, claimTestRecordSFID) {
		t.Fatal("retry = true; want ACK")
	}
	if ct.createCalls != 0 {
		t.Errorf("create calls = %d; want 0 for a row deleted in v1", ct.createCalls)
	}
	if ct.hasKey(t, "committee_member.sfid."+claimTestRecordSFID) {
		t.Error("forward mapping written for a skipped create")
	}
	ct.assertClaimReleased(t)
}

func TestMemberCreateProceedsWhenRowLiveOrMissing(t *testing.T) {
	for name, seed := range map[string]bool{"live": true, "missing": false} {
		t.Run(name, func(t *testing.T) {
			ct := setupClaimTest(t)
			if seed {
				ct.storeV1Row(t, claimTestV1Data(claimTestRecordSFID))
			}
			if ct.handle(t, claimTestRecordSFID) {
				t.Fatal("retry = true; want ACK")
			}
			if ct.createCalls != 1 {
				t.Errorf("create calls = %d; want 1", ct.createCalls)
			}
		})
	}
}

func TestMemberCreateRetriesOnV1ReadError(t *testing.T) {
	ct := setupClaimTest(t)
	ct.v1.data[v1CommitteeMemberObjectKeyPrefix+claimTestRecordSFID] = []byte("\xc1 not json or msgpack")

	if !ct.handle(t, claimTestRecordSFID) {
		t.Fatal("retry = false; want retry when the v1 row cannot be read")
	}
	if ct.createCalls != 0 {
		t.Errorf("create calls = %d; want 0", ct.createCalls)
	}
	ct.assertClaimReleased(t)
}

func TestMemberDeleteWaitsForInFlightCreate(t *testing.T) {
	ct := setupClaimTest(t)
	ct.seedClaim(t, claimTestRecordSFID, time.Now())

	if !ct.deleteRow(t) {
		t.Fatal("retry = false; want retry while a create for this record holds the claim")
	}
}

func TestMemberDeleteIgnoresClaimForOtherRecord(t *testing.T) {
	ct := setupClaimTest(t)
	ct.seedClaim(t, claimTestOtherRecord, time.Now())

	if ct.deleteRow(t) {
		t.Fatal("retry = true; want ACK when only another record holds the claim")
	}
}

func TestMemberDeleteIgnoresExpiredClaim(t *testing.T) {
	ct := setupClaimTest(t)
	ct.seedClaim(t, claimTestRecordSFID, time.Now().Add(-2*memberCreateClaimFreshness))

	if ct.deleteRow(t) {
		t.Fatal("retry = true; want ACK for an expired claim")
	}
}

// createFinishesOnClaimRead simulates a create that writes its forward
// mapping and releases its claim between the delete's first forward read and
// its claim read.
type createFinishesOnClaimRead struct {
	*fakeMappingStore
	claimKey string
	finish   func()
	done     bool
}

func (s *createFinishesOnClaimRead) Get(ctx context.Context, key string) (MappingEntry, error) {
	if key == s.claimKey && !s.done {
		s.done = true
		s.finish()
	}
	return s.fakeMappingStore.Get(ctx, key)
}

func TestMemberDeleteRereadsForwardAfterClaimRelease(t *testing.T) {
	ct := setupClaimTest(t)
	forward := claimTestCommitteeUID + ":" + claimTestMemberUID
	store := &createFinishesOnClaimRead{
		fakeMappingStore: ct.store, claimKey: ct.claimKey(),
		finish: func() {
			ct.seed(t, "committee_member.sfid."+claimTestRecordSFID, forward)
			ct.seed(t, committeeMemberRecordSFIDKey(claimTestMemberUID), claimTestRecordSFID)
			ct.seed(t, "committee_member.uid."+claimTestMemberUID, claimTestProjectSFID+":"+claimTestCommitteeSFID+":"+claimTestContactSFID)
		},
	}
	mappingStore = store
	deletes := 0
	etag := "1"
	committeeClient.GetCommitteeMemberEndpoint = func(context.Context, any) (any, error) {
		return &committeeservice.GetCommitteeMemberResult{Member: &committeeservice.CommitteeMemberFullWithReadonlyAttributes{}, Etag: &etag}, nil
	}
	committeeClient.DeleteCommitteeMemberEndpoint = func(context.Context, any) (any, error) {
		deletes++
		return nil, nil
	}

	if ct.deleteRow(t) {
		t.Fatal("retry = true; want ACK after deleting the member the create made")
	}
	if deletes != 1 {
		t.Errorf("v2 member DELETE calls = %d; want 1", deletes)
	}
	ct.assertMapping(t, "committee_member.sfid."+claimTestRecordSFID, tombstoneMarker)
}

func TestMemberDeleteClaimReadErrorRetries(t *testing.T) {
	ct := setupClaimTest(t)
	store := &failOnKey{fakeMappingStore: ct.store, key: ct.claimKey()}
	mappingStore = store

	if !ct.deleteRow(t) {
		t.Fatal("retry = false; want retry when the claim cannot be read")
	}
}

type failOnKey struct {
	*fakeMappingStore
	key string
}

func (s *failOnKey) Get(ctx context.Context, key string) (MappingEntry, error) {
	if key == s.key {
		return MappingEntry{}, errors.New("store unavailable")
	}
	return s.fakeMappingStore.Get(ctx, key)
}

func TestMemberDeleteCommitteeReadErrorRetries(t *testing.T) {
	ct := setupClaimTest(t)
	mappingStore = &failOnKey{fakeMappingStore: ct.store, key: "committee.sfid." + claimTestCommitteeSFID}

	if !ct.deleteRow(t) {
		t.Fatal("retry = false; want retry when the committee mapping cannot be read")
	}
}

// TestMemberDeleteRedeliveryDeletesRacedCreate plays the whole race: the
// delete arrives while the create holds its claim, the create finishes, and
// the redelivered delete removes the member it made.
func TestMemberDeleteRedeliveryDeletesRacedCreate(t *testing.T) {
	ct := setupClaimTest(t)
	token := claimCreate(t, claimTestRecordSFID)

	if !ct.deleteRow(t) {
		t.Fatal("first delivery: retry = false; want retry while the create holds the claim")
	}

	// The create finishes: mappings, then claim release.
	ct.seed(t, "committee_member.sfid."+claimTestRecordSFID, claimTestCommitteeUID+":"+claimTestMemberUID)
	ct.seed(t, committeeMemberRecordSFIDKey(claimTestMemberUID), claimTestRecordSFID)
	ct.seed(t, "committee_member.uid."+claimTestMemberUID, claimTestProjectSFID+":"+claimTestCommitteeSFID+":"+claimTestContactSFID)
	releaseMemberCreateClaim(t.Context(), claimTestCommitteeUID, claimTestEmail, claimTestRecordSFID, token)

	deletes := 0
	etag := "1"
	committeeClient.GetCommitteeMemberEndpoint = func(context.Context, any) (any, error) {
		return &committeeservice.GetCommitteeMemberResult{Member: &committeeservice.CommitteeMemberFullWithReadonlyAttributes{}, Etag: &etag}, nil
	}
	committeeClient.DeleteCommitteeMemberEndpoint = func(context.Context, any) (any, error) {
		deletes++
		return nil, nil
	}
	if ct.deleteRow(t) {
		t.Fatal("redelivery: retry = true; want ACK")
	}
	if deletes != 1 {
		t.Errorf("v2 member DELETE calls = %d; want 1", deletes)
	}
	ct.assertMapping(t, "committee_member.uid."+claimTestMemberUID, tombstoneMarker)
}

func TestMemberDeleteRecoversInterruptedMappingPublication(t *testing.T) {
	for _, key := range []string{committeeMemberRecordSFIDKey(claimTestMemberUID), "committee_member.uid." + claimTestMemberUID} {
		t.Run(key, func(t *testing.T) {
			ct := setupClaimTest(t)
			failing := &failingStore{fakeMappingStore: ct.store, putKey: key}
			mappingStore = failing
			if !ct.handle(t, claimTestRecordSFID) || ct.createCalls != 1 {
				t.Fatalf("failed publication must redeliver after exactly one create; creates=%d", ct.createCalls)
			}
			forward := "committee_member.sfid." + claimTestRecordSFID
			if ct.hasKey(t, forward) {
				t.Fatal("forward mapping was published before its companion and reverse entries")
			}
			deletes := 0
			committeeClient.GetCommitteeMemberEndpoint = func(context.Context, any) (any, error) {
				return &committeeservice.GetCommitteeMemberResult{Member: &committeeservice.CommitteeMemberFullWithReadonlyAttributes{}, Etag: sptr("1")}, nil
			}
			committeeClient.DeleteCommitteeMemberEndpoint = func(context.Context, any) (any, error) {
				deletes++
				return nil, nil
			}
			failing.putKey = ""
			if ct.deleteRow(t) || deletes != 1 || ct.createCalls != 1 {
				t.Fatalf("expected cleanup after one POST and one DELETE; creates=%d deletes=%d", ct.createCalls, deletes)
			}
			ct.assertMapping(t, forward, tombstoneMarker)
			ct.assertMapping(t, "committee_member.uid."+claimTestMemberUID, tombstoneMarker)
			ct.assertMapping(t, committeeMemberRecordSFIDKey(claimTestMemberUID), tombstoneMarker)
		})
	}
}

func TestContactlessMemberDeleteFinishesCleanupWithoutReverseMapping(t *testing.T) {
	ct := setupClaimTest(t)
	data := claimTestV1Data(claimTestRecordSFID)
	delete(data, "contact_name__c")
	key := v1CommitteeMemberObjectKeyPrefix + claimTestRecordSFID
	if handleCommitteeMemberUpdate(t.Context(), key, data) || ct.createCalls != 1 {
		t.Fatal("expected the member to be created without a contact")
	}
	if ct.hasKey(t, "committee_member.uid."+claimTestMemberUID) {
		t.Fatal("created a v2-to-v1 reverse entry without a contact")
	}
	deletes := 0
	committeeClient.GetCommitteeMemberEndpoint = func(context.Context, any) (any, error) {
		return &committeeservice.GetCommitteeMemberResult{Member: &committeeservice.CommitteeMemberFullWithReadonlyAttributes{}, Etag: sptr("1")}, nil
	}
	committeeClient.DeleteCommitteeMemberEndpoint = func(context.Context, any) (any, error) {
		deletes++
		return nil, nil
	}
	forward := "committee_member.sfid." + claimTestRecordSFID
	failing := &failingStore{fakeMappingStore: ct.store, updateKey: forward}
	mappingStore = failing
	if !handleCommitteeMemberDelete(t.Context(), key, claimTestRecordSFID, "", data) || deletes != 1 {
		t.Fatal("expected redelivery after deleting the member and failing the forward tombstone")
	}
	failing.updateKey = ""
	if handleCommitteeMemberDelete(t.Context(), key, claimTestRecordSFID, "", data) || deletes != 1 {
		t.Fatal("expected redelivery to finish cleanup without repeating the DELETE")
	}
	ct.assertMapping(t, forward, tombstoneMarker)
}
