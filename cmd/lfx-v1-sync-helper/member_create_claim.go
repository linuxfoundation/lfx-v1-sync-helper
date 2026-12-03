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
	"fmt"
	"time"

	committeeservice "github.com/linuxfoundation/lfx-v2-committee-service/gen/committee_service"
)

// memberCreateClaimFreshness bounds how long a pre-create claim suppresses the
// v2→v1 create of a member with the same committee + email. It covers indexer
// lag and the 3-delivery / 70 s delayed-NAK budget of the member-created
// handler. After it, a claim left by an ambiguous create outcome no longer
// blocks a genuine v2 member re-added with that email.
const memberCreateClaimFreshness = 10 * time.Minute

// memberCreateClaimCASAttempts bounds the read-modify-write retries when
// several records update the same claim at once.
const memberCreateClaimCASAttempts = 5

// memberCreateClaim is the stored claim value. Every v1 record with a create
// in flight for this committee + email is a holder; only the last holder to
// leave releases the claim, so one record's failure cannot uncover another
// record's in-flight create (two v1 contacts can share an email).
type memberCreateClaim struct {
	// RecordSFIDs are the platform-community__c record SFIDs holding the claim.
	RecordSFIDs []string `json:"record_sfids"`
	// ClaimedAt is the unix-second time of the latest join.
	ClaimedAt int64 `json:"claimed_at"`
}

func (c memberCreateClaim) holds(recordSFID string) bool {
	for _, sfid := range c.RecordSFIDs {
		if sfid == recordSFID {
			return true
		}
	}
	return false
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
	if isTombstonedMapping(value) || json.Unmarshal(value, &claim) != nil || claim.ClaimedAt == 0 || len(claim.RecordSFIDs) == 0 {
		return memberCreateClaim{}, false
	}
	if now.Sub(time.Unix(claim.ClaimedAt, 0)) > memberCreateClaimFreshness {
		return claim, false
	}
	return claim, true
}

// claimMemberCreate adds this v1 member record to the pre-create claim before
// the committee-service create call. It creates the claim, replaces a stale,
// tombstoned or unreadable one, or joins a fresh one held by another record
// and refreshes its time. All writes are revision-checked. A store error is
// returned so the caller can redeliver instead of creating without a claim.
func claimMemberCreate(ctx context.Context, committeeUID, email, recordSFID string) error {
	key := memberCreateClaimKey(committeeUID, email)
	for attempt := 0; attempt < memberCreateClaimCASAttempts; attempt++ {
		now := time.Now()
		entry, err := mappingStore.Get(ctx, key)
		if errors.Is(err, ErrKeyNotFound) {
			value, marshalErr := json.Marshal(memberCreateClaim{RecordSFIDs: []string{recordSFID}, ClaimedAt: now.Unix()})
			if marshalErr != nil {
				return marshalErr
			}
			if _, err = mappingStore.Create(ctx, key, value); errors.Is(err, ErrKeyExists) {
				continue
			}
			return err
		}
		if err != nil {
			return err
		}
		claim, fresh := decodeMemberCreateClaim(entry.Value, now)
		if !fresh {
			claim = memberCreateClaim{}
		}
		if !claim.holds(recordSFID) {
			if len(claim.RecordSFIDs) > 0 {
				logger.With("committee_uid", committeeUID, "member_sfid", recordSFID, "claim_record_sfids", claim.RecordSFIDs).
					InfoContext(ctx, "joining committee member create claim held by another v1 record with the same email")
			}
			claim.RecordSFIDs = append(claim.RecordSFIDs, recordSFID)
		}
		claim.ClaimedAt = now.Unix()
		value, err := json.Marshal(claim)
		if err != nil {
			return err
		}
		if _, err = mappingStore.Update(ctx, key, value, entry.Revision); errors.Is(err, ErrRevisionMismatch) {
			continue
		}
		return err
	}
	return fmt.Errorf("committee member create claim %s: %w after %d attempts", key, ErrRevisionMismatch, memberCreateClaimCASAttempts)
}

// releaseMemberCreateClaim removes this record from the claim. The last holder
// tombstones it with a revision-checked Update (the store has no conditional
// delete), so a record that joins concurrently is never released by another.
// decodeMemberCreateClaim treats the tombstone as no claim, and the next claim
// on this key replaces it. Best-effort: a failure is logged and the freshness
// window bounds the claim.
func releaseMemberCreateClaim(ctx context.Context, committeeUID, email, recordSFID string) {
	key := memberCreateClaimKey(committeeUID, email)
	log := logger.With("committee_uid", committeeUID, "member_sfid", recordSFID, "claim_key", key)
	for attempt := 0; attempt < memberCreateClaimCASAttempts; attempt++ {
		entry, err := mappingStore.Get(ctx, key)
		if errors.Is(err, ErrKeyNotFound) {
			return
		}
		if err != nil {
			log.With(errKey, err).WarnContext(ctx, "failed to read committee member create claim for release; it will expire")
			return
		}
		var claim memberCreateClaim
		if isTombstonedMapping(entry.Value) || json.Unmarshal(entry.Value, &claim) != nil || !claim.holds(recordSFID) {
			return
		}
		remaining := make([]string, 0, len(claim.RecordSFIDs))
		for _, sfid := range claim.RecordSFIDs {
			if sfid != recordSFID {
				remaining = append(remaining, sfid)
			}
		}
		value := []byte(tombstoneMarker)
		if len(remaining) > 0 {
			claim.RecordSFIDs = remaining
			if value, err = json.Marshal(claim); err != nil {
				log.With(errKey, err).WarnContext(ctx, "failed to encode committee member create claim for release; it will expire")
				return
			}
		}
		if _, err = mappingStore.Update(ctx, key, value, entry.Revision); errors.Is(err, ErrRevisionMismatch) {
			continue
		} else if err != nil {
			log.With(errKey, err).WarnContext(ctx, "failed to release committee member create claim; it will expire")
		}
		return
	}
	log.WarnContext(ctx, "committee member create claim kept changing during release; it will expire")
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
