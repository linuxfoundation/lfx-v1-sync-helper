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

// Tombstone the verified reverse entry first, so a redelivery can finish
// cleanup without a v2 call. Keep the forward entry until the companion is
// done: its record ID lets the redelivery check that companion's ownership.
func tombstoneGoneCommitteeMemberMappings(ctx context.Context, log *slog.Logger, forwardKey string, forward MappingEntry, memberUID string, reverse, companion MappingEntry) bool {
	if tombstoneVerifiedMapping(ctx, log, "committee_member.uid."+memberUID, reverse) ||
		tombstoneVerifiedMapping(ctx, log, committeeMemberRecordSFIDKey(memberUID), companion) ||
		tombstoneVerifiedMapping(ctx, log, forwardKey, forward) {
		return true
	}
	log.InfoContext(ctx, "tombstoned committee member mappings")
	return false
}

// tombstoneGoneCommitteeMappings finishes a v1 → v2 committee delete. A
// failure leaves the forward mapping live as the retry anchor.
func tombstoneGoneCommitteeMappings(ctx context.Context, log *slog.Logger, forwardKey string, forward MappingEntry, committeeUID string, reverse MappingEntry) bool {
	if tombstoneVerifiedMapping(ctx, log, "committee.uid."+committeeUID, reverse) || tombstoneVerifiedMapping(ctx, log, forwardKey, forward) {
		return true
	}
	log.InfoContext(ctx, "tombstoned committee mappings")
	return false
}

// tombstoneVerifiedMapping only changes the revision read by the caller.
// A zero entry denotes a missing optional companion. True requests redelivery.
func tombstoneVerifiedMapping(ctx context.Context, log *slog.Logger, key string, entry MappingEntry) bool {
	if entry.Revision == 0 || isTombstonedMapping(entry.Value) {
		return false
	}
	if _, err := mappingStore.Update(ctx, key, []byte(tombstoneMarker), entry.Revision); err != nil {
		log.With(errKey, err, "key", key).ErrorContext(ctx, "failed to tombstone verified mapping; redelivering")
		return true
	}
	return false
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
