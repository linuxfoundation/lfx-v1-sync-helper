// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const (
	repairRecordOrphan   = "11111111-0000-4000-8000-000000000001" // live row, tombstoned forward
	repairRecordMapped   = "22222222-0000-4000-8000-000000000002" // live row, live forward
	repairRecordShared   = "33333333-0000-4000-8000-000000000003" // tombstoned forward, contact shared with a mapped row
	repairRecordDeleted  = "44444444-0000-4000-8000-000000000004" // soft-deleted row, tombstoned forward
	repairRecordPair1    = "66666666-0000-4000-8000-000000000006" // tombstoned forward, contact shared with an unmapped row
	repairRecordPair2    = "77777777-0000-4000-8000-000000000007" // unmapped row, same contact as pair1
	repairRecordBad      = "88888888-0000-4000-8000-000000000008" // undecodable row
	repairRecordOrphan2  = "99999999-0000-4000-8000-000000000009" // live row, tombstoned forward, own contact
	repairContactOrphan2 = "003000000000010AAA"
	repairContactPair    = "003000000000008AAA"
	repairContactShared  = "003000000000009AAA"
)

// setupRepairTest seeds v1-objects (in the KV fake and the scan) and a
// listing mapping store, and returns the harness.
func setupRepairTest(t *testing.T, status int) *syncTestHarness {
	t.Helper()
	h := setupSyncTest(t, status, "")
	reconcileTestLogger(t)
	store := newListingFakeStore(map[string]string{
		repairMemberForwardPrefix + repairRecordOrphan:  tombstoneMarker,
		repairMemberForwardPrefix + repairRecordMapped:  "committee-uid:other-member",
		repairMemberForwardPrefix + repairRecordShared:  tombstoneMarker,
		repairMemberForwardPrefix + repairRecordDeleted: tombstoneMarker,
		repairMemberForwardPrefix + repairRecordPair1:   tombstoneMarker,
		repairMemberForwardPrefix + repairRecordOrphan2: tombstoneMarker,
	})
	mappingStore = store
	h.store = store.fakeMappingStore

	rows := map[string][]byte{
		repairRecordOrphan:  deleteTestRecordJSON(t, map[string]any{"sfid": repairRecordOrphan}),
		repairRecordMapped:  deleteTestRecordJSON(t, map[string]any{"sfid": repairRecordMapped, "contact_name__c": repairContactShared}),
		repairRecordShared:  deleteTestRecordJSON(t, map[string]any{"sfid": repairRecordShared, "contact_name__c": repairContactShared}),
		repairRecordDeleted: deleteTestRecordJSON(t, map[string]any{"sfid": repairRecordDeleted, "_sdc_deleted_at": "2026-12-01T00:00:00Z"}),
		repairRecordPair1:   deleteTestRecordJSON(t, map[string]any{"sfid": repairRecordPair1, "contact_name__c": repairContactPair}),
		repairRecordPair2:   deleteTestRecordJSON(t, map[string]any{"sfid": repairRecordPair2, "contact_name__c": repairContactPair}),
		repairRecordBad:     []byte("not json or msgpack \xc1"),
		repairRecordOrphan2: deleteTestRecordJSON(t, map[string]any{"sfid": repairRecordOrphan2, "contact_name__c": repairContactOrphan2}),
	}
	scanned := map[string][]byte{}
	for record, raw := range rows {
		h.v1.data[v1CommitteeMemberObjectKeyPrefix+record] = raw
		scanned[repairMemberObjectsSubjectPx+record] = raw
	}
	failOnMappingsScan(t, map[string]map[string][]byte{repairMemberObjectsStream: scanned})
	return h
}

func TestRepairCommitteeMemberDeletesDryRunListsCandidatesOnly(t *testing.T) {
	h := setupRepairTest(t, http.StatusNoContent)
	res, err := repairCommitteeMemberDeletes(t.Context(), repairMemberDeletesOpts{dryRun: true, emitRate: 100, records: []string{repairRecordOrphan}})
	if err != nil {
		t.Fatal(err)
	}
	if res.scanned != 8 || res.softDeleted != 1 || res.undecodable != 1 || res.candidates != 4 || res.deleted != 0 || res.failed() {
		t.Errorf("result = %+v; want scanned 8, soft_deleted 1, undecodable 1, candidates 4, nothing deleted, not failed", res)
	}
	if len(h.recordedRequests()) != 0 {
		t.Error("dry run sent an HTTP request")
	}
}

func TestRepairCommitteeMemberDeletesFindsCandidates(t *testing.T) {
	setupRepairTest(t, http.StatusNoContent)
	var res repairMemberDeletesResult
	got, err := findMemberDeleteCandidates(t.Context(), &res)
	if err != nil {
		t.Fatal(err)
	}
	var records []string
	shared := map[string]bool{}
	for _, c := range got {
		records = append(records, c.recordSFID)
		shared[c.recordSFID] = c.sharedContact
	}
	if want := []string{repairRecordOrphan, repairRecordShared, repairRecordPair1, repairRecordOrphan2}; !reflect.DeepEqual(records, want) {
		t.Errorf("candidates = %v, want %v", records, want)
	}
	if shared[repairRecordOrphan] || shared[repairRecordOrphan2] || !shared[repairRecordShared] || !shared[repairRecordPair1] {
		t.Errorf("shared_contact = %v; want %s (mapped sibling) and %s (unmapped sibling) only", shared, repairRecordShared, repairRecordPair1)
	}
}

func TestRepairCommitteeMemberDeletesLiveRequiresRecords(t *testing.T) {
	h := setupRepairTest(t, http.StatusNoContent)
	if _, err := repairCommitteeMemberDeletes(t.Context(), repairMemberDeletesOpts{emitRate: 100}); err == nil {
		t.Fatal("live run without --records should fail")
	}
	if len(h.recordedRequests()) != 0 {
		t.Error("live run without --records sent an HTTP request")
	}
}

func TestRepairCommitteeMemberDeletesLiveDeletesListedByContact(t *testing.T) {
	h := setupRepairTest(t, http.StatusNoContent)
	res, err := repairCommitteeMemberDeletes(t.Context(), repairMemberDeletesOpts{emitRate: 100, records: []string{repairRecordOrphan}})
	if err != nil {
		t.Fatal(err)
	}
	if res.deleted != 1 || res.failed() {
		t.Errorf("result = %+v; want 1 deleted", res)
	}
	assertSyncRequest(t, h, http.MethodDelete, deleteTestPath+deleteTestContact, nil)
	if !consumePendingMarker(t.Context(), markerV2ToV1, markerOpDelete, markerResourceCommitteeMember, repairRecordOrphan) {
		t.Error("repair delete did not leave a WAL echo marker")
	}
}

func TestRepairCommitteeMemberDeletesRefusesUnsafeRecords(t *testing.T) {
	for _, tc := range []struct {
		name   string
		record string
		check  func(repairMemberDeletesResult) bool
	}{
		{"mapped record", repairRecordMapped, func(r repairMemberDeletesResult) bool { return r.skippedNotCandidate == 1 }},
		{"soft-deleted record", repairRecordDeleted, func(r repairMemberDeletesResult) bool { return r.skippedNotCandidate == 1 }},
		{"unknown record", "55555555-0000-4000-8000-000000000005", func(r repairMemberDeletesResult) bool { return r.skippedNotCandidate == 1 }},
		{"shared contact with a mapped row", repairRecordShared, func(r repairMemberDeletesResult) bool { return r.skippedSharedContact == 1 }},
		{"shared contact with an unmapped row", repairRecordPair1, func(r repairMemberDeletesResult) bool { return r.skippedSharedContact == 1 }},
		{"undecodable record", repairRecordBad, func(r repairMemberDeletesResult) bool { return r.skippedNotCandidate == 1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := setupRepairTest(t, http.StatusNoContent)
			res, err := repairCommitteeMemberDeletes(t.Context(), repairMemberDeletesOpts{emitRate: 100, records: []string{tc.record}})
			if err != nil {
				t.Fatal(err)
			}
			if !tc.check(res) || !res.failed() || res.deleted != 0 {
				t.Errorf("result = %+v", res)
			}
			if len(h.recordedRequests()) != 0 {
				t.Error("unsafe record sent an HTTP request")
			}
		})
	}
}

func TestRepairCommitteeMemberDeletes404OnLiveRecordIsAnError(t *testing.T) {
	h := setupRepairTest(t, http.StatusNotFound)
	res, err := repairCommitteeMemberDeletes(t.Context(), repairMemberDeletesOpts{emitRate: 100, records: []string{repairRecordOrphan}})
	if err != nil {
		t.Fatal(err)
	}
	if res.errors != 1 || res.deleted != 0 || res.alreadyAbsent != 0 {
		t.Errorf("result = %+v; want 1 error", res)
	}
	if len(h.recordedRequests()) != 1 {
		t.Fatalf("requests = %d, want 1", len(h.recordedRequests()))
	}
	if consumePendingMarker(t.Context(), markerV2ToV1, markerOpDelete, markerResourceCommitteeMember, repairRecordOrphan) {
		t.Error("failed repair delete left a WAL echo marker")
	}
}

func TestRepairCommitteeMemberDeletesRefusesChangedProject(t *testing.T) {
	h := setupRepairTest(t, http.StatusNoContent)
	// The row moved to another project after the scan, so the scan-time
	// shared-contact classification no longer applies.
	h.v1.data[v1CommitteeMemberObjectKeyPrefix+repairRecordOrphan] = deleteTestRecordJSON(t,
		map[string]any{"sfid": repairRecordOrphan, "project_name__c": "other-project-sfid"})
	res, err := repairCommitteeMemberDeletes(t.Context(), repairMemberDeletesOpts{emitRate: 100, records: []string{repairRecordOrphan}})
	if err != nil {
		t.Fatal(err)
	}
	if res.skippedNotCandidate != 1 || res.deleted != 0 || !res.failed() {
		t.Errorf("result = %+v; want 1 skipped_not_candidate", res)
	}
	if len(h.recordedRequests()) != 0 {
		t.Error("changed project sent an HTTP request")
	}
}

// blockingTransport never answers requests whose path ends in block; it
// returns when the request context ends. Other requests go to the test server.
type blockingTransport struct{ block string }

func (b blockingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if strings.HasSuffix(r.URL.Path, b.block) {
		<-r.Context().Done()
		return nil, r.Context().Err()
	}
	return http.DefaultTransport.RoundTrip(r)
}

func TestRepairCommitteeMemberDeletesTimeoutIsPerRecord(t *testing.T) {
	h := setupRepairTest(t, http.StatusNoContent)
	origTimeout := repairMemberTimeout
	t.Cleanup(func() { repairMemberTimeout = origTimeout })
	// Long enough for the in-memory re-reads and marker write before the
	// DELETE even under CI load; the hung DELETE then waits out the rest.
	repairMemberTimeout = 500 * time.Millisecond
	v1HTTPClient = &http.Client{Transport: blockingTransport{block: "/members/" + deleteTestContact}}

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	res, err := repairCommitteeMemberDeletes(ctx, repairMemberDeletesOpts{emitRate: 100, records: []string{repairRecordOrphan, repairRecordOrphan2}})
	if err != nil {
		t.Fatal(err)
	}
	// The hung first record is an error; the second still runs.
	if res.errors != 1 || res.deleted != 1 || !res.failed() {
		t.Errorf("result = %+v; want 1 error and 1 deleted", res)
	}
	assertSyncRequest(t, h, http.MethodDelete, deleteTestPath+repairContactOrphan2, nil)
	// The timed-out DELETE outcome is unknown, so its echo marker is kept.
	if !consumePendingMarker(t.Context(), markerV2ToV1, markerOpDelete, markerResourceCommitteeMember, repairRecordOrphan) {
		t.Error("timed-out repair delete removed its WAL echo marker")
	}
}

// hangingRereadKV answers the first Get of the repaired record and blocks the
// second until the context ends, so the repair's post-404 re-read times out.
type hangingRereadKV struct {
	*fakeKV
	key  string
	gets int
}

func (k *hangingRereadKV) Get(ctx context.Context, key string) (jetstream.KeyValueEntry, error) {
	if key == k.key {
		k.gets++
		if k.gets == 2 {
			<-ctx.Done()
			return nil, ctx.Err()
		}
	}
	return k.fakeKV.Get(ctx, key)
}

// ctxCheckingStore fails Delete on a done context, as a real store would.
type ctxCheckingStore struct {
	*listingFakeStore
}

func (s ctxCheckingStore) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.listingFakeStore.Delete(ctx, key)
}

func TestRepairCommitteeMemberDeletes404ThenRereadTimeoutRemovesMarker(t *testing.T) {
	h := setupRepairTest(t, http.StatusNotFound)
	origTimeout := repairMemberTimeout
	t.Cleanup(func() { repairMemberTimeout = origTimeout })
	repairMemberTimeout = 500 * time.Millisecond
	kv := &hangingRereadKV{fakeKV: h.v1, key: v1CommitteeMemberObjectKeyPrefix + repairRecordOrphan}
	v1KV = kv
	mappingStore = ctxCheckingStore{listingFakeStore: mappingStore.(*listingFakeStore)}

	res, err := repairCommitteeMemberDeletes(t.Context(), repairMemberDeletesOpts{emitRate: 100, records: []string{repairRecordOrphan}})
	if err != nil {
		t.Fatal(err)
	}
	if kv.gets != 2 {
		t.Fatalf("record reads = %d, want 2 (re-read, then post-404 re-read)", kv.gets)
	}
	if res.errors != 1 || res.deleted != 0 || res.alreadyAbsent != 0 {
		t.Errorf("result = %+v; want 1 error", res)
	}
	// v1 answered 404, so nothing was deleted: the outcome is known and the
	// marker must be removed, even though the per-record context expired.
	if consumePendingMarker(t.Context(), markerV2ToV1, markerOpDelete, markerResourceCommitteeMember, repairRecordOrphan) {
		t.Error("404 with a timed-out re-read left a WAL echo marker")
	}
}

func TestRepairCommitteeMemberDeletes404ReReadsRecordState(t *testing.T) {
	for _, tc := range []struct {
		name        string
		reread      func(t *testing.T) []byte
		wantAbsent  bool
		wantErrored bool
	}{
		{"explicitly deleted record is already absent", func(t *testing.T) []byte {
			return deleteTestRecordJSON(t, map[string]any{"sfid": repairRecordOrphan, "_sdc_deleted_at": "2026-12-01T00:00:00Z"})
		}, true, false},
		{"missing record key is an error", func(*testing.T) []byte { return nil }, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := setupRepairTest(t, http.StatusNotFound)
			key := v1CommitteeMemberObjectKeyPrefix + repairRecordOrphan
			v1KV = &sequencedKV{fakeKV: h.v1, key: key, values: [][]byte{h.v1.data[key], tc.reread(t)}}
			res, err := repairCommitteeMemberDeletes(t.Context(), repairMemberDeletesOpts{emitRate: 100, records: []string{repairRecordOrphan}})
			if err != nil {
				t.Fatal(err)
			}
			if (res.alreadyAbsent == 1) != tc.wantAbsent || (res.errors == 1) != tc.wantErrored || res.deleted != 0 {
				t.Errorf("result = %+v; want already_absent=%v errors=%v", res, tc.wantAbsent, tc.wantErrored)
			}
			// A confirmed-absent 404 keeps the marker (as the live path
			// does); an error removes it.
			if got := consumePendingMarker(t.Context(), markerV2ToV1, markerOpDelete, markerResourceCommitteeMember, repairRecordOrphan); got != tc.wantAbsent {
				t.Errorf("marker present = %v, want %v", got, tc.wantAbsent)
			}
		})
	}
}

func TestParseRepairRecordList(t *testing.T) {
	got := parseRepairRecordList(" a, b,,a ,c ")
	if want := []string{"a", "b", "c"}; !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}
