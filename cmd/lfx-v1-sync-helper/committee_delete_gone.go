// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"context"
	"errors"
	"log/slog"
	"strings"
)

// v1 → v2 deletes whose v2 object is already gone (lfx-self-serve#6250 gap 3,
// lfx-self-serve#5759), and the UPDATE + DELETE race on an unmapped member row.

// tombstoneGoneCommitteeMemberMappings finishes a v1 → v2 member delete whose v2
// member (or committee) no longer exists. The reverse mapping and the
// record-sfid companion are keyed by memberUID and so are this member's; they
// are tombstoned first, and a failure redelivers. The companion goes before
// the reverse mapping, because a legacy bare-UID forward mapping resolves its
// committee through the reverse mapping, so a live reverse mapping is what
// lets a redelivery finish the companion. The forward mapping goes
// last, with a revision check against the entry that named this member, so a
// mapping another member claimed since is never overwritten and the forward
// key stays live (the retry anchor) until the member's own keys are done.
// Returns true when the event should be redelivered.
func tombstoneGoneCommitteeMemberMappings(ctx context.Context, log *slog.Logger, forwardKey string, forward MappingEntry, memberUID string) bool {
	for _, key := range []string{committeeMemberRecordSFIDKey(memberUID), "committee_member.uid." + memberUID} {
		if err := tombstoneMapping(ctx, key); err != nil {
			log.With(errKey, err).ErrorContext(ctx, "failed to tombstone mapping of a committee member gone in v2; redelivering")
			return true
		}
	}
	if _, err := mappingStore.Update(ctx, forwardKey, []byte(tombstoneMarker), forward.Revision); err != nil {
		if errors.Is(err, ErrRevisionMismatch) {
			log.WarnContext(ctx, "committee member forward mapping changed since it was read; redelivering instead of tombstoning")
		} else {
			log.With(errKey, err).ErrorContext(ctx, "failed to tombstone committee member forward mapping; redelivering")
		}
		return true
	}
	log.InfoContext(ctx, "tombstoned mappings of committee member already gone in v2")
	return false
}

// tombstoneGoneCommitteeMappings finishes a v1 → v2 committee delete whose v2
// committee no longer exists. As for members, the reverse mapping (keyed by
// committeeUID) goes first and a failure redelivers; the forward mapping goes
// last with a revision check, so it stays live as the retry anchor. Returns
// true when the event should be redelivered.
func tombstoneGoneCommitteeMappings(ctx context.Context, log *slog.Logger, forwardKey string, forward MappingEntry, committeeUID string) bool {
	if err := tombstoneMapping(ctx, "committee.uid."+committeeUID); err != nil {
		log.With(errKey, err).ErrorContext(ctx, "failed to tombstone committee reverse mapping of a committee gone in v2; redelivering")
		return true
	}
	if _, err := mappingStore.Update(ctx, forwardKey, []byte(tombstoneMarker), forward.Revision); err != nil {
		if errors.Is(err, ErrRevisionMismatch) {
			log.WarnContext(ctx, "committee forward mapping changed since it was read; redelivering instead of tombstoning")
		} else {
			log.With(errKey, err).ErrorContext(ctx, "failed to tombstone committee forward mapping; redelivering")
		}
		return true
	}
	log.InfoContext(ctx, "tombstoned mappings of committee already gone in v2")
	return false
}

// legacyCommitteeState is the outcome of resolving the committee of a member
// whose forward mapping holds only the member UID.
type legacyCommitteeState int

const (
	// legacyCommitteeUnresolved: no usable reverse or committee mapping.
	legacyCommitteeUnresolved legacyCommitteeState = iota
	// legacyCommitteeLive: the committee mapping is live; the UID is returned.
	legacyCommitteeLive
	// legacyCommitteeDeleted: the committee mapping is tombstoned.
	legacyCommitteeDeleted
)

// resolveLegacyMemberCommittee finds the v2 committee of a member with a legacy
// bare-UID forward mapping through its reverse mapping's committee SFID. Store
// failures are returned for redelivery.
func resolveLegacyMemberCommittee(ctx context.Context, memberUID string) (string, legacyCommitteeState, error) {
	reverse, err := getMappingEntryWithRetry(ctx, "committee_member.uid."+memberUID)
	if errors.Is(err, ErrKeyNotFound) {
		return "", legacyCommitteeUnresolved, nil
	}
	if err != nil {
		return "", legacyCommitteeUnresolved, err
	}
	if isTombstonedMapping(reverse.Value) {
		return "", legacyCommitteeUnresolved, nil
	}
	_, committeeSFID, _, _, ok := parseCommitteeMemberReverseMapping(string(reverse.Value))
	if !ok || committeeSFID == "" {
		return "", legacyCommitteeUnresolved, nil
	}
	committee, err := getMappingEntryWithRetry(ctx, "committee.sfid."+committeeSFID)
	if errors.Is(err, ErrKeyNotFound) {
		return "", legacyCommitteeUnresolved, nil
	}
	if err != nil {
		return "", legacyCommitteeUnresolved, err
	}
	if isTombstonedMapping(committee.Value) {
		return "", legacyCommitteeDeleted, nil
	}
	committeeUID := strings.TrimSpace(string(committee.Value))
	if committeeUID == "" {
		return "", legacyCommitteeUnresolved, nil
	}
	return committeeUID, legacyCommitteeLive, nil
}

// awaitInFlightMemberCreate handles a member delete that found no forward
// mapping. PCC writes a member delete as an UPDATE followed by a DELETE; on an
// unmapped row the UPDATE half may be creating a v2 member on another pod,
// which writes the forward mapping only after the create returns. That create
// holds the pre-create claim (member_create_claim.go) from before it re-reads
// the row until its mappings are written, and the row is marked deleted before
// this handler runs, so either the create sees the delete and skips, or this
// handler sees the claim and waits for the redelivery to delete the member.
//
// Returns retry=true while a create for this record holds a fresh claim or a
// store read fails, and the forward entry when it appeared after the claim was
// released. Returns (nil, false) when there is nothing to wait for.
func awaitInFlightMemberCreate(ctx context.Context, forwardKey, recordSFID string, v1Data map[string]any) (*MappingEntry, bool) {
	email, _ := v1Data["contactemail__c"].(string)
	committeeSFID, _ := v1Data["collaboration_name__c"].(string)
	email, committeeSFID = strings.TrimSpace(email), strings.TrimSpace(committeeSFID)
	if email == "" || committeeSFID == "" {
		return nil, false // The create path skips such rows too.
	}
	log := logger.With("sfid", recordSFID, "collaboration_sfid", committeeSFID)
	committee, err := mappingStore.Get(ctx, "committee.sfid."+committeeSFID)
	if errors.Is(err, ErrKeyNotFound) {
		return nil, false // No create without a committee mapping.
	}
	if err != nil {
		log.With(errKey, err).ErrorContext(ctx, "failed to read committee mapping while checking for an in-flight member create; redelivering")
		return nil, true
	}
	committeeUID := strings.TrimSpace(string(committee.Value))
	if committeeUID == "" || isTombstonedMapping(committee.Value) {
		return nil, false
	}
	held, err := hasFreshMemberCreateClaimForRecord(ctx, committeeUID, email, recordSFID)
	if err != nil {
		log.With(errKey, err).ErrorContext(ctx, "failed to read committee member create claim; redelivering")
		return nil, true
	}
	if held {
		log.With("committee_uid", committeeUID).WarnContext(ctx, "committee member delete arrived while a create for the same v1 record is in flight; redelivering to delete the member it creates")
		return nil, true
	}
	// The create writes the forward mapping before it releases its claim, so a
	// create that finished between the first read and the claim read shows up
	// here.
	entry, err := mappingStore.Get(ctx, forwardKey)
	if errors.Is(err, ErrKeyNotFound) {
		return nil, false
	}
	if err != nil {
		log.With(errKey, err).ErrorContext(ctx, "failed to re-read committee member mapping for deletion; redelivering")
		return nil, true
	}
	return &entry, false
}

// v1RowDeleted re-reads a v1-objects key and reports whether the row is
// explicitly deleted. A missing key, or no bucket (some tests), is not.
func v1RowDeleted(ctx context.Context, key string) (bool, error) {
	if v1KV == nil {
		return false, nil
	}
	_, state, err := readV1ObjectState(ctx, key)
	if err != nil {
		return false, err
	}
	return state == v1ObjectDeleted, nil
}
