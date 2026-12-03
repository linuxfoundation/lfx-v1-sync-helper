// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	"github.com/nats-io/nats.go/jetstream"
)

// lfx-self-serve-ops#2153: a v2 delete must DELETE by the contact SFID, never
// the platform-community__c record SFID, and must not tombstone the mappings
// on a 404 that a live v1 record contradicts.

const (
	deleteTestRecord   = "0cd79d2c-0000-4000-8000-000000000001"
	deleteTestContact  = "003000000000001AAA"
	deleteTestContact2 = "003000000000002AAA"
	deleteTestMember   = "00000000-0000-4000-8000-0000000000e1"
	deleteTestForward  = "00000000-0000-4000-8000-0000000000c1:" + deleteTestMember
	deleteTestPath     = "/project-service/v2/projects/project-sfid/committees/committee-sfid/members/"
)

func deleteTestRecordJSON(t *testing.T, fields map[string]any) []byte {
	t.Helper()
	record := map[string]any{
		"sfid":                  deleteTestRecord,
		"project_name__c":       "project-sfid",
		"collaboration_name__c": "committee-sfid",
		"contact_name__c":       deleteTestContact,
	}
	for k, v := range fields {
		if v == nil {
			delete(record, k)
			continue
		}
		record[k] = v
	}
	data, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// sequencedKV returns the next scripted value for key on each Get (nil =
// missing), then keeps returning the last one.
type sequencedKV struct {
	*fakeKV
	key    string
	values [][]byte
}

func (s *sequencedKV) Get(ctx context.Context, key string) (jetstream.KeyValueEntry, error) {
	if key == s.key && len(s.values) > 0 {
		value := s.values[0]
		if len(s.values) > 1 {
			s.values = s.values[1:]
		}
		if value == nil {
			return nil, jetstream.ErrKeyNotFound
		}
		return &fakeKVEntry{key: key, value: value, revision: 1}, nil
	}
	return s.fakeKV.Get(ctx, key)
}

// deletedKeyKV reports key as natively deleted in the bucket the way the real
// jetstream client does: KeyValue.Get maps ErrKeyDeleted to ErrKeyNotFound.
type deletedKeyKV struct {
	*fakeKV
	key string
}

func (d deletedKeyKV) Get(ctx context.Context, key string) (jetstream.KeyValueEntry, error) {
	if key == d.key {
		return nil, jetstream.ErrKeyNotFound
	}
	return d.fakeKV.Get(ctx, key)
}

func dispatchMemberDelete(t *testing.T) error {
	t.Helper()
	return processCommitteeMemberIndexingEvent(t.Context(), "lfx.committee_member.deleted",
		committeeRetryEvent(t, "committee_member", "deleted", deleteTestMember, nil))
}

type memberDeleteCase struct {
	name     string
	status   int
	reverse  string // third field of the reverse mapping
	forward  string // forward key suffix
	setup    func(t *testing.T, h *syncTestHarness)
	wantPath string // "" = no HTTP request
	wantErr  error  // nil = success; errAny = any non-manual error
	tombed   bool
	// reverseOnly limits the tombstone assertion to the reverse mapping.
	reverseOnly bool
	// check runs extra assertions after the delete.
	check func(t *testing.T, h *syncTestHarness)
}

var errAny = errors.New("any error")

func TestCommitteeMemberDeleteResolvesContactSFID(t *testing.T) {
	cases := []memberDeleteCase{
		{
			name: "record-UUID reverse deletes by the record's contact", status: http.StatusNoContent,
			reverse: deleteTestRecord, forward: deleteTestRecord,
			wantPath: deleteTestPath + deleteTestContact, tombed: true,
		},
		{
			name: "404 on a live record does not tombstone", status: http.StatusNotFound,
			reverse: deleteTestRecord, forward: deleteTestRecord,
			wantPath: deleteTestPath + deleteTestContact, wantErr: errCommitteeCreatePending,
		},
		{
			name: "404 after the record was deleted tombstones", status: http.StatusNotFound,
			reverse: deleteTestRecord, forward: deleteTestRecord,
			setup: func(t *testing.T, h *syncTestHarness) {
				v1KV = &sequencedKV{fakeKV: h.v1, key: v1CommitteeMemberObjectKeyPrefix + deleteTestRecord,
					values: [][]byte{deleteTestRecordJSON(t, nil), deleteTestRecordJSON(t, map[string]any{"_sdc_deleted_at": "2026-12-01T19:49:04Z"})}}
			},
			wantPath: deleteTestPath + deleteTestContact, tombed: true,
		},
		{
			name: "404 after the record key went missing fails closed", status: http.StatusNotFound,
			reverse: deleteTestRecord, forward: deleteTestRecord,
			setup: func(t *testing.T, h *syncTestHarness) {
				v1KV = &sequencedKV{fakeKV: h.v1, key: v1CommitteeMemberObjectKeyPrefix + deleteTestRecord,
					values: [][]byte{deleteTestRecordJSON(t, nil), nil}}
			},
			wantPath: deleteTestPath + deleteTestContact, wantErr: errCommitteeCreateManual,
		},
		{
			name: "contact reverse without companion keeps 404 as deleted", status: http.StatusNotFound,
			reverse: deleteTestContact, forward: deleteTestContact,
			wantPath: deleteTestPath + deleteTestContact, tombed: true,
		},
		{
			name: "contact reverse with companion and absent record keeps 404 as deleted", status: http.StatusNotFound,
			reverse: deleteTestContact, forward: deleteTestRecord,
			setup: func(t *testing.T, h *syncTestHarness) {
				h.seed(t, committeeMemberRecordSFIDKey(deleteTestMember), deleteTestRecord)
				delete(h.v1.data, v1CommitteeMemberObjectKeyPrefix+deleteTestRecord)
			},
			wantPath: deleteTestPath + deleteTestContact, tombed: true,
		},
		{
			name: "contact reverse with companion uses the record's current contact", status: http.StatusNoContent,
			reverse: deleteTestContact, forward: deleteTestRecord,
			setup: func(t *testing.T, h *syncTestHarness) {
				h.seed(t, committeeMemberRecordSFIDKey(deleteTestMember), deleteTestRecord)
				h.v1.data[v1CommitteeMemberObjectKeyPrefix+deleteTestRecord] = deleteTestRecordJSON(t, map[string]any{"contact_name__c": deleteTestContact2})
			},
			wantPath: deleteTestPath + deleteTestContact2, tombed: true,
		},
		{
			name: "soft-deleted record skips DELETE and tombstones", status: http.StatusNoContent,
			reverse: deleteTestRecord, forward: deleteTestRecord,
			setup: func(t *testing.T, h *syncTestHarness) {
				h.v1.data[v1CommitteeMemberObjectKeyPrefix+deleteTestRecord] = deleteTestRecordJSON(t, map[string]any{"_sdc_deleted_at": "2026-12-01T19:49:04Z"})
			},
			tombed: true,
		},
		{
			name: "record missing from v1-objects fails closed", status: http.StatusNoContent,
			reverse: deleteTestRecord, forward: deleteTestRecord,
			setup: func(_ *testing.T, h *syncTestHarness) {
				delete(h.v1.data, v1CommitteeMemberObjectKeyPrefix+deleteTestRecord)
			},
			wantErr: errCommitteeCreateManual,
		},
		{
			name: "tombstone-value record skips DELETE and tombstones", status: http.StatusNoContent,
			reverse: deleteTestRecord, forward: deleteTestRecord,
			setup: func(_ *testing.T, h *syncTestHarness) {
				h.v1.data[v1CommitteeMemberObjectKeyPrefix+deleteTestRecord] = []byte(tombstoneMarker)
			},
			tombed: true,
		},
		{
			// A native KV DELETE/PURGE reads as not found (no writer issues
			// one), so it is treated like a missing key.
			name: "natively KV-deleted record fails closed", status: http.StatusNoContent,
			reverse: deleteTestRecord, forward: deleteTestRecord,
			setup: func(_ *testing.T, h *syncTestHarness) {
				v1KV = deletedKeyKV{fakeKV: h.v1, key: v1CommitteeMemberObjectKeyPrefix + deleteTestRecord}
			},
			wantErr: errCommitteeCreateManual,
		},
		{
			name: "stale companion on another committee falls back to the reverse contact", status: http.StatusNoContent,
			reverse: deleteTestContact, forward: deleteTestContact,
			setup: func(t *testing.T, h *syncTestHarness) {
				h.seed(t, committeeMemberRecordSFIDKey(deleteTestMember), deleteTestRecord)
				h.v1.data[v1CommitteeMemberObjectKeyPrefix+deleteTestRecord] = deleteTestRecordJSON(t, map[string]any{"collaboration_name__c": "other-committee", "contact_name__c": deleteTestContact2})
			},
			wantPath: deleteTestPath + deleteTestContact,
			// The contact-keyed forward mapping is tombstoned through its
			// owner check, not through the rejected record's key.
			tombed: true,
			check: func(t *testing.T, h *syncTestHarness) {
				h.assertMapping(t, committeeMemberRecordSFIDKey(deleteTestMember), tombstoneMarker)
				if _, err := h.store.Get(t.Context(), pendingMarkerKey(markerV2ToV1, markerOpDelete, markerResourceCommitteeMember, deleteTestRecord)); !errors.Is(err, ErrKeyNotFound) {
					t.Errorf("delete wrote a v2_to_v1 marker for the rejected record: %v", err)
				}
			},
		},
		{
			name: "stale companion does not tombstone the other member's forward mapping", status: http.StatusNoContent,
			reverse: deleteTestContact, forward: deleteTestContact,
			setup: func(t *testing.T, h *syncTestHarness) {
				h.seed(t, committeeMemberRecordSFIDKey(deleteTestMember), deleteTestRecord)
				h.seed(t, "committee_member.sfid."+deleteTestRecord, "00000000-0000-4000-8000-0000000000c2:00000000-0000-4000-8000-0000000000e2")
				h.v1.data[v1CommitteeMemberObjectKeyPrefix+deleteTestRecord] = deleteTestRecordJSON(t, map[string]any{"collaboration_name__c": "other-committee", "contact_name__c": deleteTestContact2})
			},
			wantPath: deleteTestPath + deleteTestContact, tombed: true,
			check: func(t *testing.T, h *syncTestHarness) {
				h.assertMapping(t, "committee_member.sfid."+deleteTestRecord, "00000000-0000-4000-8000-0000000000c2:00000000-0000-4000-8000-0000000000e2")
			},
		},
		{
			// A companion pointing at another member's row on the same
			// committee must not make the delete adopt that member's contact.
			name: "same-committee stale companion owned by another member deletes by the reverse contact", status: http.StatusNoContent,
			reverse: deleteTestContact, forward: deleteTestContact,
			setup: func(t *testing.T, h *syncTestHarness) {
				h.seed(t, committeeMemberRecordSFIDKey(deleteTestMember), deleteTestRecord)
				h.seed(t, "committee_member.sfid."+deleteTestRecord, "00000000-0000-4000-8000-0000000000c1:00000000-0000-4000-8000-0000000000e2")
				h.v1.data[v1CommitteeMemberObjectKeyPrefix+deleteTestRecord] = deleteTestRecordJSON(t, map[string]any{"contact_name__c": deleteTestContact2})
			},
			wantPath: deleteTestPath + deleteTestContact, tombed: true,
			check: func(t *testing.T, h *syncTestHarness) {
				h.assertMapping(t, "committee_member.sfid."+deleteTestRecord, "00000000-0000-4000-8000-0000000000c1:00000000-0000-4000-8000-0000000000e2")
				// This member's own (stale) companion is still tombstoned.
				h.assertMapping(t, committeeMemberRecordSFIDKey(deleteTestMember), tombstoneMarker)
				if _, err := h.store.Get(t.Context(), pendingMarkerKey(markerV2ToV1, markerOpDelete, markerResourceCommitteeMember, deleteTestRecord)); !errors.Is(err, ErrKeyNotFound) {
					t.Errorf("delete wrote a v2_to_v1 marker for another member's record: %v", err)
				}
			},
		},
		{
			name: "companion with a different contact and no forward mapping fails closed", status: http.StatusNoContent,
			reverse: deleteTestContact, forward: deleteTestContact,
			setup: func(t *testing.T, h *syncTestHarness) {
				h.seed(t, committeeMemberRecordSFIDKey(deleteTestMember), deleteTestRecord)
				h.v1.data[v1CommitteeMemberObjectKeyPrefix+deleteTestRecord] = deleteTestRecordJSON(t, map[string]any{"contact_name__c": deleteTestContact2})
			},
			wantErr: errCommitteeCreateManual,
		},
		{
			name: "companion with a different contact and a tombstoned forward mapping fails closed", status: http.StatusNoContent,
			reverse: deleteTestContact, forward: deleteTestContact,
			setup: func(t *testing.T, h *syncTestHarness) {
				h.seed(t, committeeMemberRecordSFIDKey(deleteTestMember), deleteTestRecord)
				h.seed(t, "committee_member.sfid."+deleteTestRecord, tombstoneMarker)
				h.v1.data[v1CommitteeMemberObjectKeyPrefix+deleteTestRecord] = deleteTestRecordJSON(t, map[string]any{"contact_name__c": deleteTestContact2})
			},
			wantErr: errCommitteeCreateManual,
		},
		{
			name: "companion with a different contact and a legacy bare forward owner uses the record's contact", status: http.StatusNoContent,
			reverse: deleteTestContact, forward: deleteTestRecord,
			setup: func(t *testing.T, h *syncTestHarness) {
				h.seed(t, committeeMemberRecordSFIDKey(deleteTestMember), deleteTestRecord)
				h.seed(t, "committee_member.sfid."+deleteTestRecord, deleteTestMember)
				h.v1.data[v1CommitteeMemberObjectKeyPrefix+deleteTestRecord] = deleteTestRecordJSON(t, map[string]any{"contact_name__c": deleteTestContact2})
			},
			wantPath: deleteTestPath + deleteTestContact2, tombed: true,
		},
		{
			name: "forward mapping read failure retries before adopting a different contact", status: http.StatusNoContent,
			reverse: deleteTestContact, forward: deleteTestContact,
			setup: func(t *testing.T, h *syncTestHarness) {
				h.seed(t, committeeMemberRecordSFIDKey(deleteTestMember), deleteTestRecord)
				h.v1.data[v1CommitteeMemberObjectKeyPrefix+deleteTestRecord] = deleteTestRecordJSON(t, map[string]any{"contact_name__c": deleteTestContact2})
				errs := make([]error, mappingGetMaxAttempts)
				for i := range errs {
					errs[i] = errors.New("store unavailable")
				}
				mappingStore = &scriptedMappingGet{MappingStore: h.store, key: "committee_member.sfid." + deleteTestRecord, errs: errs}
			},
			wantErr: errAny,
		},
		{
			name: "record on another committee fails closed", status: http.StatusNoContent,
			reverse: deleteTestRecord, forward: deleteTestRecord,
			setup: func(t *testing.T, h *syncTestHarness) {
				h.v1.data[v1CommitteeMemberObjectKeyPrefix+deleteTestRecord] = deleteTestRecordJSON(t, map[string]any{"collaboration_name__c": "other-committee"})
			},
			wantErr: errCommitteeCreateManual,
		},
		{
			name: "record on another project fails closed", status: http.StatusNoContent,
			reverse: deleteTestRecord, forward: deleteTestRecord,
			setup: func(t *testing.T, h *syncTestHarness) {
				h.v1.data[v1CommitteeMemberObjectKeyPrefix+deleteTestRecord] = deleteTestRecordJSON(t, map[string]any{"project_name__c": "other-project"})
			},
			wantErr: errCommitteeCreateManual,
		},
		{
			name: "record without a contact fails closed", status: http.StatusNoContent,
			reverse: deleteTestRecord, forward: deleteTestRecord,
			setup: func(t *testing.T, h *syncTestHarness) {
				h.v1.data[v1CommitteeMemberObjectKeyPrefix+deleteTestRecord] = deleteTestRecordJSON(t, map[string]any{"contact_name__c": nil})
			},
			wantErr: errCommitteeCreateManual,
		},
		{
			name: "v1-objects read failure retries", status: http.StatusNoContent,
			reverse: deleteTestRecord, forward: deleteTestRecord,
			setup:   func(_ *testing.T, _ *syncTestHarness) { v1KV = errGetKV{} },
			wantErr: errAny,
		},
		{
			name: "companion read failure retries", status: http.StatusNoContent,
			reverse: deleteTestContact, forward: deleteTestContact,
			setup: func(_ *testing.T, h *syncTestHarness) {
				errs := make([]error, mappingGetMaxAttempts)
				for i := range errs {
					errs[i] = errors.New("store unavailable")
				}
				mappingStore = &scriptedMappingGet{MappingStore: h.store, key: committeeMemberRecordSFIDKey(deleteTestMember), errs: errs}
			},
			wantErr: errAny,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := setupSyncTest(t, tc.status, "")
			reverseKey := "committee_member.uid." + deleteTestMember
			reverseValue := "project-sfid:committee-sfid:" + tc.reverse
			forwardKey := "committee_member.sfid." + tc.forward
			h.seed(t, reverseKey, reverseValue)
			h.seed(t, forwardKey, deleteTestForward)
			h.v1.data[v1CommitteeMemberObjectKeyPrefix+deleteTestRecord] = deleteTestRecordJSON(t, nil)
			if tc.setup != nil {
				tc.setup(t, h)
			}

			err := dispatchMemberDelete(t)
			switch {
			case tc.wantErr == nil && err != nil:
				t.Fatalf("delete error = %v, want nil", err)
			case tc.wantErr == errAny:
				if err == nil || errors.Is(err, errCommitteeCreateManual) {
					t.Fatalf("delete error = %v, want a retryable error", err)
				}
			case tc.wantErr != nil && !errors.Is(err, tc.wantErr):
				t.Fatalf("delete error = %v, want %v", err, tc.wantErr)
			}

			requests := h.recordedRequests()
			if tc.wantPath == "" {
				if len(requests) != 0 {
					t.Fatalf("HTTP requests = %+v, want none", requests)
				}
			} else {
				assertSyncRequest(t, h, http.MethodDelete, tc.wantPath, nil)
			}
			for _, r := range requests {
				if r.Path == deleteTestPath+deleteTestRecord {
					t.Errorf("DELETE sent the record SFID as the member id: %s", r.Path)
				}
			}

			if tc.tombed {
				if !tc.reverseOnly {
					h.assertMapping(t, forwardKey, tombstoneMarker)
				}
				h.assertMapping(t, reverseKey, tombstoneMarker)
			} else {
				h.assertMapping(t, forwardKey, deleteTestForward)
				h.assertMapping(t, reverseKey, reverseValue)
				if entry, getErr := h.store.Get(t.Context(), committeeMemberRecordSFIDKey(deleteTestMember)); getErr == nil && isTombstonedMapping(entry.Value) {
					t.Error("companion tombstoned although the v1 row was not confirmed gone")
				}
				if _, getErr := h.store.Get(t.Context(), pendingMarkerKey(markerV2ToV1, markerOpDelete, markerResourceCommitteeMember, deleteTestRecord)); !errors.Is(getErr, ErrKeyNotFound) {
					t.Errorf("failed delete left a v2_to_v1 delete marker: %v", getErr)
				}
			}
			if tc.check != nil {
				tc.check(t, h)
			}
		})
	}
}

// The recorded-create cleanup's contact SFID is primary-DB verified before
// dispatch, so v1's 404 still completes it.
func TestDeleteV1CommitteeMemberReturnsNotFoundSentinel(t *testing.T) {
	setupSyncTest(t, http.StatusNotFound, "")
	err := deleteV1CommitteeMember(t.Context(), "project-sfid", "committee-sfid", deleteTestContact)
	if !errors.Is(err, errV1CommitteeMemberNotFound) {
		t.Fatalf("error = %v, want errV1CommitteeMemberNotFound", err)
	}
}

// The update path resolves the contact SFID the same way: a legacy
// record-SFID reverse mapping would otherwise PATCH /members/<record sfid>,
// which v1 answers with 404.
func TestCommitteeMemberUpdateResolvesContactSFID(t *testing.T) {
	data := map[string]any{"committee_uid": "00000000-0000-4000-8000-0000000000c1", "email": "member@example.invalid", "job_title": "Updated"}
	for _, tc := range []struct {
		name     string
		reverse  string
		setup    func(t *testing.T, h *syncTestHarness)
		wantPath string
		wantErr  error
	}{
		{name: "record-UUID reverse PATCHes the record's contact", reverse: deleteTestRecord, wantPath: deleteTestPath + deleteTestContact},
		{name: "contact reverse is unchanged", reverse: deleteTestContact2, wantPath: deleteTestPath + deleteTestContact2},
		{
			name: "deleted record skips the update", reverse: deleteTestRecord,
			setup: func(t *testing.T, h *syncTestHarness) {
				h.v1.data[v1CommitteeMemberObjectKeyPrefix+deleteTestRecord] = deleteTestRecordJSON(t, map[string]any{"_sdc_deleted_at": "2026-12-01T19:49:04Z"})
			},
		},
		{
			name: "missing record fails closed", reverse: deleteTestRecord,
			setup: func(_ *testing.T, h *syncTestHarness) {
				delete(h.v1.data, v1CommitteeMemberObjectKeyPrefix+deleteTestRecord)
			},
			wantErr: errCommitteeCreateManual,
		},
		{
			name: "record on another committee fails closed", reverse: deleteTestRecord,
			setup: func(t *testing.T, h *syncTestHarness) {
				h.v1.data[v1CommitteeMemberObjectKeyPrefix+deleteTestRecord] = deleteTestRecordJSON(t, map[string]any{"collaboration_name__c": "other-committee"})
			},
			wantErr: errCommitteeCreateManual,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := setupSyncTest(t, http.StatusOK, `{}`)
			h.seed(t, "committee_member.uid."+deleteTestMember, "project-sfid:committee-sfid:"+tc.reverse)
			h.v1.data[v1CommitteeMemberObjectKeyPrefix+deleteTestRecord] = deleteTestRecordJSON(t, nil)
			if tc.setup != nil {
				tc.setup(t, h)
			}
			err := processCommitteeMemberIndexingEvent(t.Context(), "lfx.committee_member.updated",
				committeeRetryEvent(t, "committee_member", "updated", deleteTestMember, data))
			if tc.wantErr == nil && err != nil {
				t.Fatalf("update error = %v, want nil", err)
			}
			if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Fatalf("update error = %v, want %v", err, tc.wantErr)
			}
			requests := h.recordedRequests()
			if tc.wantPath == "" {
				if len(requests) != 0 {
					t.Fatalf("HTTP requests = %+v, want none", requests)
				}
				return
			}
			if len(requests) != 1 || requests[0].Method != http.MethodPatch || requests[0].Path != tc.wantPath {
				t.Fatalf("requests = %+v, want one PATCH %s", requests, tc.wantPath)
			}
		})
	}
}
