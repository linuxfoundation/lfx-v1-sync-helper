// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"context"
	"errors"
)

// verifyMappedTarget checks that a forward mapping's target claims the source
// record. A missing reverse entry can be a partially published create, so let
// the consumer redeliver. A conflicting or tombstoned entry must never authorize
// a v2 write or fall through to the create path.
func verifyMappedTarget(ctx context.Context, resource, uid, sourceSFID, projectSFID string) (verified, retry bool) {
	_, verified, retry = readMappedTarget(ctx, resource, uid, sourceSFID, projectSFID)
	return verified, retry
}

func readMappedTarget(ctx context.Context, resource, uid, sourceSFID, projectSFID string) (reverse MappingEntry, verified, retry bool) {
	log := logger.With("resource", resource, "sfid", sourceSFID)
	if !isUUID(uid) {
		log.ErrorContext(ctx, "refusing to sync to an invalid mapped target UID")
		return MappingEntry{}, false, false
	}
	log = log.With("uid", uid)
	entry, err := mappingStore.Get(ctx, resource+".uid."+uid)
	if err != nil {
		if errors.Is(err, ErrKeyNotFound) {
			log.WarnContext(ctx, "mapped target has no reverse mapping; redelivering")
		} else {
			log.With(errKey, err).ErrorContext(ctx, "failed to verify mapped target; redelivering")
		}
		return MappingEntry{}, false, true
	}
	if isTombstonedMapping(entry.Value) {
		return entry, false, false
	}
	if resource == "project" && sfidsEqual(string(entry.Value), sourceSFID) {
		return entry, true, false
	}
	if resource == "committee" {
		mappedProject, mappedSFID, valid := parseCommitteeMapping(string(entry.Value))
		if valid && sfidsEqual(mappedSFID, sourceSFID) && (projectSFID == "" || sfidsEqual(mappedProject, projectSFID)) {
			return entry, true, false
		}
	}
	log.ErrorContext(ctx, "refusing to sync: mapped target does not point back to the source record")
	return entry, false, false
}

// memberMappingOwnership uses the original reverse record ID for legacy
// mappings, or the companion record ID for contact-form reverse mappings. A
// contact ID identifies a person, so it cannot prove ownership of one row.
func memberMappingOwnership(ctx context.Context, memberUID, sourceSFID, committeeUID, committeeSFID, projectSFID string) (verified, retry bool) {
	if !isUUID(memberUID) {
		return false, false
	}
	log := logger.With("member_uid", memberUID, "sfid", sourceSFID)
	reverse, recorded, err := readV1MemberReverse(ctx, memberUID, sourceSFID, committeeUID)
	if err != nil {
		if errors.Is(err, errV2CreateMappingConflict) {
			log.With(errKey, err).ErrorContext(ctx, "refusing member sync: conflicting create result or mappings")
			return false, false
		}
		log.With(errKey, err).WarnContext(ctx, "cannot read member reverse mapping; redelivering")
		return false, true
	}
	_, _, verified, retry = verifyMemberSource(ctx, memberUID, sourceSFID, committeeSFID, projectSFID, reverse, recorded)
	return verified, retry
}

func readV1MemberReverse(ctx context.Context, memberUID, sourceSFID, committeeUID string) (MappingEntry, v2CreateResult, error) {
	reverse, err := mappingStore.Get(ctx, "committee_member.uid."+memberUID)
	if !errors.Is(err, ErrKeyNotFound) {
		return reverse, v2CreateResult{}, err
	}
	recorded, err := readV2CreateResult(ctx, "committee_member", sourceSFID)
	if err != nil {
		return MappingEntry{}, v2CreateResult{}, err
	}
	if recorded.UID != memberUID || (committeeUID != "" && recorded.CommitteeUID != committeeUID) {
		return MappingEntry{}, v2CreateResult{}, errV2CreateMappingConflict
	}
	if recorded.ContactSFID != "" {
		if err := publishV2CreateMapping(ctx, "committee_member", sourceSFID, recorded); err != nil {
			return MappingEntry{}, v2CreateResult{}, err
		}
		reverse, err := mappingStore.Get(ctx, "committee_member.uid."+memberUID)
		return reverse, v2CreateResult{}, err
	}
	// Members created without a contact intentionally omit the reverse entry.
	// Their recorded result and companion can authorize v1→v2 sync.
	return MappingEntry{}, recorded, nil
}

func verifyMemberSource(ctx context.Context, memberUID, sourceSFID, committeeSFID, projectSFID string, reverse MappingEntry, recorded v2CreateResult) (mappedCommittee string, companion MappingEntry, verified, retry bool) {
	log := logger.With("member_uid", memberUID, "sfid", sourceSFID)
	mappedProject, mappedCommittee, recordSFID, _, valid := parseCommitteeMemberReverseMapping(string(reverse.Value))
	if recorded.UID != "" {
		mappedProject, mappedCommittee, valid = recorded.ProjectSFID, recorded.CommitteeSFID, true
	}
	if !valid || mappedCommittee == "" || (committeeSFID != "" && !sfidsEqual(mappedCommittee, committeeSFID)) ||
		(mappedProject != "" && projectSFID != "" && !sfidsEqual(mappedProject, projectSFID)) {
		log.ErrorContext(ctx, "refusing member sync: reverse mapping does not match the source committee and project")
		return "", MappingEntry{}, false, false
	}
	companion, err := mappingStore.Get(ctx, committeeMemberRecordSFIDKey(memberUID))
	switch {
	case err == nil:
		if !sfidsEqual(string(companion.Value), sourceSFID) {
			log.ErrorContext(ctx, "refusing member sync: record companion does not match the source row")
			return "", companion, false, false
		}
	case errors.Is(err, ErrKeyNotFound) && recordSFID != "":
		// A legacy reverse mapping names the record directly.
	default:
		log.With(errKey, err).WarnContext(ctx, "cannot read member record companion; redelivering")
		return "", MappingEntry{}, false, true
	}
	if recordSFID != "" && !sfidsEqual(recordSFID, sourceSFID) {
		log.ErrorContext(ctx, "refusing member sync: legacy reverse mapping does not match the source row")
		return "", MappingEntry{}, false, false
	}
	return mappedCommittee, companion, true, false
}
