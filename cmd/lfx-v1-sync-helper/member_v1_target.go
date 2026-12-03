// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/linuxfoundation/lfx-v1-sync-helper/internal/sfid"
)

// memberV1Target is the v1 row a v2→v1 committee member delete or update
// addresses (lfx-self-serve-ops#2153).
//
// v1's DELETE and PATCH .../committees/{c}/members/{id} look the member up by
// project_name__c, collaboration_name__c and contact_name__c exactly, so {id}
// must be the member's contact SFID. The platform-community__c record SFID
// that legacy reverse mappings hold never matches, and v1 answers 404.
type memberV1Target struct {
	// ContactSFID is the DELETE/PATCH path id. Empty only when AlreadyAbsent.
	ContactSFID string
	// RecordSFID is the platform-community__c record SFID, when known. It keys
	// the forward mapping, the companion tombstone and the v2_to_v1 marker.
	RecordSFID string
	// RecordLive reports that the record was read from v1-objects, was live,
	// and belongs to the mapped project and committee; ContactSFID is its
	// contact_name__c. A 404 is then re-checked against the record.
	RecordLive bool
	// RecordMismatch reports that RecordSFID (from the companion) was read live
	// but does not address this membership, so ContactSFID came from the
	// contact-form reverse mapping. The record's forward key and echo marker
	// may belong to another member and must not be used; the companion itself
	// is still this member's and is tombstoned with the other mappings.
	RecordMismatch bool
	// AlreadyAbsent reports that the record is explicitly deleted in
	// v1-objects and no contact SFID is known: the row is gone and there is
	// nothing to DELETE.
	AlreadyAbsent bool
	// ContactSource names where ContactSFID came from, for logs.
	ContactSource string
}

// resolveCommitteeMemberV1Target resolves the contact SFID to DELETE (or, for a
// legacy record-SFID reverse mapping, PATCH) for a v2 committee member, from
// its parsed reverse mapping (exactly one of recordSFID and contactSFID is set
// by parseCommitteeMemberReverseMapping).
//
//   - The record SFID is the reverse mapping's UUID field or, for a
//     contact-form reverse mapping, the committee_member.record_sfid.<uid>
//     companion.
//   - With a record SFID, the v1-objects record is read. A live record must
//     belong to the mapped project and committee and carry a valid contact
//     SFID, which is used (it is what v1 matches now). When the reverse
//     mapping holds a different contact SFID, the record came from the
//     companion and is used only if its record-keyed forward mapping names
//     this member; another member's mapping falls back to the reverse
//     contact (RecordMismatch), and a missing or tombstoned one fails closed
//     (errCommitteeCreateManual). When the record does not match and the
//     reverse mapping holds a contact SFID (e.g. a stale companion), that
//     contact is used as before (RecordMismatch).
//   - A record that is not live, with a contact SFID in the reverse mapping,
//     DELETEs by that contact as before (v1 is authoritative; the replica may
//     lag). Without one, only an explicitly deleted record (tombstone
//     value, _sdc_deleted_at, isdeleted) is AlreadyAbsent; a missing key
//     (including a native KV delete, which KeyValue.Get reports as not
//     found) fails closed for manual reconciliation.
//   - Without a record SFID the reverse mapping's contact SFID is used.
//
// The record SFID is never returned as the contact SFID. Store and v1-objects
// read failures are returned for redelivery. A record that cannot be matched
// to the mapping returns errCommitteeCreateManual (ERROR-logged and ACKed),
// so no DELETE is sent and no mapping is tombstoned.
func resolveCommitteeMemberV1Target(ctx context.Context, memberUID, projectSFID, committeeSFID, recordSFID, contactSFID string) (memberV1Target, error) {
	target := memberV1Target{RecordSFID: recordSFID}
	if target.RecordSFID == "" {
		companion, err := readCommitteeMemberRecordSFIDForDelete(ctx, memberUID)
		if err != nil {
			return memberV1Target{}, err
		}
		target.RecordSFID = companion
	}

	if target.RecordSFID == "" || v1KV == nil {
		if contactSFID == "" {
			return memberV1Target{}, fmt.Errorf("%w: committee member %s has no contact SFID and its v1 record cannot be read", errCommitteeCreateManual, memberUID)
		}
		target.ContactSFID, target.ContactSource = contactSFID, "reverse_mapping"
		return target, nil
	}

	record, state, err := readV1ObjectState(ctx, v1CommitteeMemberObjectKeyPrefix+target.RecordSFID)
	if err != nil {
		return memberV1Target{}, fmt.Errorf("read v1 committee member record %s: %w", target.RecordSFID, err)
	}
	if state != v1ObjectLive {
		if contactSFID != "" {
			target.ContactSFID, target.ContactSource = contactSFID, "reverse_mapping"
			return target, nil
		}
		if state == v1ObjectDeleted {
			target.AlreadyAbsent, target.ContactSource = true, "record_deleted"
			return target, nil
		}
		// A key the replica never held proves nothing about the v1 row:
		// tombstoning here would hide a live row again.
		return memberV1Target{}, fmt.Errorf("%w: v1 committee member record %s is missing from v1-objects and no contact SFID is mapped", errCommitteeCreateManual, target.RecordSFID)
	}

	recordContact, err := v1MemberRecordDeleteContact(record, projectSFID, committeeSFID)
	if err != nil {
		if contactSFID != "" {
			// The record (e.g. a stale companion) does not address this
			// membership; the contact-form reverse mapping still does.
			logger.With(errKey, err, "member_uid", memberUID, "record_sfid", target.RecordSFID, "contact_sfid", contactSFID).
				WarnContext(ctx, "v1 committee member record does not match the mapping, deleting by the reverse mapping's contact")
			target.ContactSFID, target.ContactSource, target.RecordMismatch = contactSFID, "reverse_mapping", true
			return target, nil
		}
		return memberV1Target{}, fmt.Errorf("%w: v1 committee member record %s: %w", errCommitteeCreateManual, target.RecordSFID, err)
	}
	if contactSFID != "" && !sfidsEqual(contactSFID, recordContact) {
		// The record came from the companion. Before adopting a contact the
		// reverse mapping does not hold, prove the record is this member's:
		// a stale companion pointing at another member's row on the same
		// committee would otherwise DELETE that member.
		owner, err := committeeMemberRecordForwardOwner(ctx, target.RecordSFID, memberUID)
		if err != nil {
			return memberV1Target{}, err
		}
		switch owner {
		case forwardOwnerOther:
			logger.With("member_uid", memberUID, "record_sfid", target.RecordSFID, "contact_sfid", contactSFID, "record_contact_sfid", recordContact).
				WarnContext(ctx, "companion record belongs to another member, deleting by the reverse mapping's contact")
			target.ContactSFID, target.ContactSource, target.RecordMismatch = contactSFID, "reverse_mapping", true
			return target, nil
		case forwardOwnerUnknown:
			return memberV1Target{}, fmt.Errorf("%w: v1 committee member record %s has contact %s, not the mapped %s, and its forward mapping does not prove it belongs to member %s",
				errCommitteeCreateManual, target.RecordSFID, recordContact, contactSFID, memberUID)
		}
		logger.With("member_uid", memberUID, "record_sfid", target.RecordSFID, "mapping_contact_sfid", contactSFID, "record_contact_sfid", recordContact).
			WarnContext(ctx, "committee member reverse mapping contact differs from the v1 record, deleting by the record's contact")
	}
	target.ContactSFID, target.RecordLive, target.ContactSource = recordContact, true, "v1_record"
	return target, nil
}

// v1MemberRecordDeleteContact returns the contact_name__c of a live
// platform-community__c record after checking that it belongs to the mapped
// project and committee.
func v1MemberRecordDeleteContact(record map[string]any, projectSFID, committeeSFID string) (string, error) {
	committee, _ := record["collaboration_name__c"].(string)
	if !sfidsEqual(committee, committeeSFID) {
		return "", fmt.Errorf("record committee %q does not match mapped committee %q", committee, committeeSFID)
	}
	project, _ := record["project_name__c"].(string)
	if !sfidsEqual(project, projectSFID) {
		return "", fmt.Errorf("record project %q does not match mapped project %q", project, projectSFID)
	}
	contact, _ := record["contact_name__c"].(string)
	contact = strings.TrimSpace(contact)
	if contact == "" || isUUID(contact) || !sfid.IsValid(contact) {
		return "", fmt.Errorf("record has no valid contact SFID (%q)", contact)
	}
	return contact, nil
}

// forwardOwner is what a record-keyed forward mapping says about a member.
type forwardOwner int

const (
	// forwardOwnerUnknown: the forward mapping is missing or tombstoned.
	forwardOwnerUnknown forwardOwner = iota
	// forwardOwnerSelf: it names the member ("committeeUID:memberUID" or the
	// legacy bare memberUID).
	forwardOwnerSelf
	// forwardOwnerOther: it names another member.
	forwardOwnerOther
)

// committeeMemberRecordForwardOwner reads committee_member.sfid.<recordSFID>
// with bounded retries and reports whether it names memberUID. Store
// failures are returned for redelivery.
func committeeMemberRecordForwardOwner(ctx context.Context, recordSFID, memberUID string) (forwardOwner, error) {
	entry, err := getMappingEntryWithRetry(ctx, "committee_member.sfid."+recordSFID)
	if errors.Is(err, ErrKeyNotFound) {
		return forwardOwnerUnknown, nil
	}
	if err != nil {
		return forwardOwnerUnknown, fmt.Errorf("read committee member forward mapping for record %s: %w", recordSFID, err)
	}
	value := strings.TrimSpace(string(entry.Value))
	if isTombstonedMapping(entry.Value) || value == "" {
		return forwardOwnerUnknown, nil
	}
	if value == memberUID {
		return forwardOwnerSelf, nil
	}
	if _, ownerUID, ok := splitTwoParts(value); ok && ownerUID == memberUID {
		return forwardOwnerSelf, nil
	}
	return forwardOwnerOther, nil
}

// readCommitteeMemberRecordSFIDForDelete reads the record-sfid companion with
// bounded retries. Unlike resolveCommitteeMemberRecordSFID it returns store
// failures, so the delete is redelivered rather than sent without the record
// check. A missing or tombstoned companion is "".
func readCommitteeMemberRecordSFIDForDelete(ctx context.Context, memberUID string) (string, error) {
	entry, err := getMappingEntryWithRetry(ctx, committeeMemberRecordSFIDKey(memberUID))
	if errors.Is(err, ErrKeyNotFound) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("read committee member record sfid mapping for %s: %w", memberUID, err)
	}
	if isTombstonedMapping(entry.Value) {
		return "", nil
	}
	return strings.TrimSpace(string(entry.Value)), nil
}

// v1MemberRecordStateAfter404 re-reads the target's record after v1 answered
// 404. A live record means the 404 does not prove the row is gone: it may
// still exist under a contact that changed since the mapping was read, or the
// replica may not have caught up with a delete by someone else. Only an
// explicitly deleted record (v1ObjectDeleted) confirms the 404; a missing key
// proves nothing about the v1 row, like in resolveCommitteeMemberV1Target.
func v1MemberRecordStateAfter404(ctx context.Context, recordSFID string) (v1ObjectState, error) {
	_, state, err := readV1ObjectState(ctx, v1CommitteeMemberObjectKeyPrefix+recordSFID)
	if err != nil {
		return state, fmt.Errorf("re-read v1 committee member record %s: %w", recordSFID, err)
	}
	return state, nil
}
