// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

// Pre-create claim for v1→v2 committee member creates
// (linuxfoundation/lfx-self-serve-ops#2152).
//
// handleCommitteeMemberUpdate can only write the committee_member.* mappings
// after committee-service returns the server-generated member UID. The
// lfx.committee_member.created indexer echo can arrive before that, and
// syncCommitteeMemberCreateToV1 would then treat the member as v2-created and
// POST it back to v1 (which rejects it with "some committee members already
// exist", leaving a stale create_attempt fence). Before the create, the v1→v2
// path therefore records a claim keyed by what both sides know up front: the
// committee UID and the member's normalized email (committee-service allows one
// member per email per committee). The echo checks the claim after a
// reverse-mapping miss and before writing any create_attempt fence.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	committeeservice "github.com/linuxfoundation/lfx-v2-committee-service/gen/committee_service"
)

// memberCreateClaimFreshness bounds how long a pre-create claim suppresses the
// v2→v1 create of a member with the same committee + email. It covers indexer
// lag and the 3-delivery / 70 s delayed-NAK budget of the member-created
// handler. After it, a claim left by an ambiguous create outcome no longer
// blocks a genuine v2 member re-added with that email.
const memberCreateClaimFreshness = 10 * time.Minute

// memberCreateClaim is the stored claim value.
type memberCreateClaim struct {
	// RecordSFID is the platform-community__c record SFID that wrote the claim.
	RecordSFID string `json:"record_sfid"`
	// ClaimedAt is the unix-second time the claim was written.
	ClaimedAt int64 `json:"claimed_at"`
}

// memberCreateClaimKey returns (normalizeMemberEmail: trimmed, lowercased)
// pending.v1_to_v2.create.committee_member.<committeeUID>.<sha256(normalized email)>.
// The email is hashed so it does not appear in the key. A "." separates the
// committee UID and the hash because NATS KV keys do not allow ":".
func memberCreateClaimKey(committeeUID, email string) string {
	sum := sha256.Sum256([]byte(normalizeMemberEmail(email)))
	return pendingMarkerKey(markerV1ToV2, markerOpCreate, markerResourceCommitteeMember,
		committeeUID+"."+hex.EncodeToString(sum[:]))
}

// decodeMemberCreateClaim parses a stored claim. ok is false for a tombstone,
// an unparseable value, or a claim older than memberCreateClaimFreshness, all
// of which count as no claim.
func decodeMemberCreateClaim(value []byte, now time.Time) (memberCreateClaim, bool) {
	var claim memberCreateClaim
	if isTombstonedMapping(value) || json.Unmarshal(value, &claim) != nil || claim.ClaimedAt == 0 {
		return memberCreateClaim{}, false
	}
	if now.Sub(time.Unix(claim.ClaimedAt, 0)) > memberCreateClaimFreshness {
		return claim, false
	}
	return claim, true
}

// claimMemberCreate writes the pre-create claim for a v1 member record before
// the committee-service create call. owned reports whether this record now
// holds the claim; only the owner releases it. A fresh claim held by another
// record (a second v1 contact with the same email) is left in place: the echo
// is still suppressed and committee-service will reject the duplicate create.
// A store error is returned so the caller can redeliver instead of creating
// without a claim.
func claimMemberCreate(ctx context.Context, committeeUID, email, recordSFID string) (owned bool, err error) {
	key := memberCreateClaimKey(committeeUID, email)
	value, err := json.Marshal(memberCreateClaim{RecordSFID: recordSFID, ClaimedAt: time.Now().Unix()})
	if err != nil {
		return false, err
	}
	if _, err = mappingStore.Create(ctx, key, value); err == nil {
		return true, nil
	} else if !errors.Is(err, ErrKeyExists) {
		return false, err
	}
	entry, err := mappingStore.Get(ctx, key)
	if errors.Is(err, ErrKeyNotFound) {
		// Released between Create and Get; try once more.
		if _, err = mappingStore.Create(ctx, key, value); err == nil {
			return true, nil
		} else if errors.Is(err, ErrKeyExists) {
			return false, nil
		}
		return false, err
	}
	if err != nil {
		return false, err
	}
	existing, fresh := decodeMemberCreateClaim(entry.Value, time.Now())
	if fresh && existing.RecordSFID != recordSFID {
		logger.With("committee_uid", committeeUID, "member_sfid", recordSFID, "claim_record_sfid", existing.RecordSFID).
			InfoContext(ctx, "committee member create claim is held by another v1 record; creating without owning the claim")
		return false, nil
	}
	// Stale, unreadable, tombstoned, or our own (a redelivery): take it over.
	if _, err = mappingStore.Update(ctx, key, value, entry.Revision); err != nil {
		if errors.Is(err, ErrRevisionMismatch) {
			// Another writer just refreshed it, so a fresh claim exists.
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// releaseMemberCreateClaim deletes the claim if this record still holds it.
// Best-effort: a failure is logged and the freshness window bounds the claim.
func releaseMemberCreateClaim(ctx context.Context, committeeUID, email, recordSFID string) {
	key := memberCreateClaimKey(committeeUID, email)
	log := logger.With("committee_uid", committeeUID, "member_sfid", recordSFID, "claim_key", key)
	entry, err := mappingStore.Get(ctx, key)
	if errors.Is(err, ErrKeyNotFound) {
		return
	}
	if err != nil {
		log.With(errKey, err).WarnContext(ctx, "failed to read committee member create claim for release; it will expire")
		return
	}
	var claim memberCreateClaim
	if json.Unmarshal(entry.Value, &claim) == nil && claim.RecordSFID != recordSFID {
		return
	}
	if err := mappingStore.Delete(ctx, key); err != nil {
		log.With(errKey, err).WarnContext(ctx, "failed to release committee member create claim; it will expire")
	}
}

// hasFreshMemberCreateClaim reports whether a v1→v2 create for this committee +
// email is in flight or recently completed. A store read error is returned so
// the caller redelivers rather than POSTing a member that may be v1-originated.
func hasFreshMemberCreateClaim(ctx context.Context, committeeUID, email string) (bool, error) {
	entry, err := mappingStore.Get(ctx, memberCreateClaimKey(committeeUID, email))
	if errors.Is(err, ErrKeyNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	_, fresh := decodeMemberCreateClaim(entry.Value, time.Now())
	return fresh, nil
}

// isDefinitiveMemberCreateFailure reports whether a createCommitteeMember error
// proves the member was not created, so the claim can be released. Errors that
// did not come from the committee-service call (e.g. JWT signing) mean no
// request was sent. 400/403/404 are rejections. Everything else is ambiguous
// and keeps the claim: 5xx, transport and context errors may hide a committed
// create, and a 409 can mean an earlier ambiguous attempt already created it.
func isDefinitiveMemberCreateFailure(err error) bool {
	var serviceErr *committeeServiceError
	if !errors.As(err, &serviceErr) {
		return !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled)
	}
	var (
		badRequest *committeeservice.BadRequestError
		forbidden  *committeeservice.ForbiddenError
		notFound   *committeeservice.NotFoundError
	)
	return errors.As(err, &badRequest) || errors.As(err, &forbidden) || errors.As(err, &notFound)
}
