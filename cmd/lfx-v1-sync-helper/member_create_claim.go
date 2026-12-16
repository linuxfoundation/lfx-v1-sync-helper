// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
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
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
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

// memberCreateClaim is the stored claim value. Every create in flight for this
// committee + email is a holder, one per handler invocation; only the last
// holder to leave releases the claim, so one invocation's failure cannot
// uncover another's in-flight create (two v1 contacts can share an email, and
// two updates of one record can be handled on different pods). Each holder
// expires on its own, so a holder kept after an ambiguous outcome is not kept
// alive by later joins.
type memberCreateClaim struct {
	Holders []memberCreateClaimHolder `json:"holders"`
}

// memberCreateClaimHolder is one handler invocation holding the claim.
type memberCreateClaimHolder struct {
	// RecordSFID is the platform-community__c record SFID. The member delete
	// path matches on it (hasFreshMemberCreateClaimForRecord).
	RecordSFID string `json:"record_sfid"`
	// Token is a random per-invocation nonce; release removes only the
	// holder with the caller's token.
	Token string `json:"token"`
	// ClaimedAt is the unix-second time this invocation joined.
	ClaimedAt int64 `json:"claimed_at"`
}

// fresh reports whether the holder joined within memberCreateClaimFreshness.
// A time further in the future than the window (clock skew, corruption) is
// not trusted.
func (h memberCreateClaimHolder) fresh(now time.Time) bool {
	if h.ClaimedAt <= 0 || h.RecordSFID == "" {
		return false
	}
	age := now.Sub(time.Unix(h.ClaimedAt, 0))
	return age <= memberCreateClaimFreshness && age >= -memberCreateClaimFreshness
}

func (c memberCreateClaim) holds(token string) bool {
	for _, h := range c.Holders {
		if h.Token == token {
			return true
		}
	}
	return false
}

// without returns the claim minus the holder with token.
func (c memberCreateClaim) without(token string) memberCreateClaim {
	holders := make([]memberCreateClaimHolder, 0, len(c.Holders))
	for _, h := range c.Holders {
		if h.Token != token {
			holders = append(holders, h)
		}
	}
	return memberCreateClaim{Holders: holders}
}

// memberCreateClaimKey returns (normalizeMemberEmail: trimmed, lowercased)
// pending.v1_to_v2.create.committee_member.<committeeUID>.<sha256(normalized email)>.
// The email is hashed (unkeyed sha256, so not anonymised; store errors and logs
// show the key through redactMappingKey) so it does not appear in the key. A "." separates the
// committee UID and the hash because NATS KV keys do not allow ":".
func memberCreateClaimKey(committeeUID, email string) string {
	sum := sha256.Sum256([]byte(normalizeMemberEmail(email)))
	return pendingMarkerKey(markerV1ToV2, markerOpCreate, markerResourceCommitteeMember,
		committeeUID+"."+hex.EncodeToString(sum[:]))
}

// memberCreateClaimKeyPrefix is the key prefix shared by every claim.
var memberCreateClaimKeyPrefix = pendingMarkerKey(markerV1ToV2, markerOpCreate, markerResourceCommitteeMember, "")

// redactMappingKey returns key for use in errors and logs. A member create
// claim key embeds an unkeyed email hash, which can be dictionary-checked, so
// its hash segment is replaced; every other key is returned unchanged.
func redactMappingKey(key string) string {
	rest, ok := strings.CutPrefix(key, memberCreateClaimKeyPrefix)
	if !ok {
		return key
	}
	if i := strings.LastIndex(rest, "."); i >= 0 {
		return memberCreateClaimKeyPrefix + rest[:i] + ".<redacted>"
	}
	return memberCreateClaimKeyPrefix + "<redacted>"
}

// newMemberCreateClaimToken returns a random holder token.
func newMemberCreateClaimToken() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

// decodeMemberCreateClaim parses a stored claim and keeps only its fresh
// holders. ok is false when none is left, or for a tombstone or an
// unparseable value, all of which count as no claim.
func decodeMemberCreateClaim(value []byte, now time.Time) (memberCreateClaim, bool) {
	var stored memberCreateClaim
	if isTombstonedMapping(value) || json.Unmarshal(value, &stored) != nil {
		return memberCreateClaim{}, false
	}
	claim := memberCreateClaim{Holders: make([]memberCreateClaimHolder, 0, len(stored.Holders))}
	for _, h := range stored.Holders {
		if h.fresh(now) {
			claim.Holders = append(claim.Holders, h)
		}
	}
	return claim, len(claim.Holders) > 0
}

// claimMemberCreate adds a holder for this handler invocation to the pre-create
// claim before the committee-service create call, and returns the holder's
// token for releaseMemberCreateClaim. It creates the claim, replaces a
// tombstoned or unreadable one, or joins one held by other invocations
// (dropping their expired holders). A redelivery of the same record adds a new
// holder; the earlier one expires on its own. All writes are revision-checked.
// A store error is returned so the caller can redeliver instead of creating
// without a claim.
func claimMemberCreate(ctx context.Context, committeeUID, email, recordSFID string) (string, error) {
	key := memberCreateClaimKey(committeeUID, email)
	token, err := newMemberCreateClaimToken()
	if err != nil {
		return "", err
	}
	for attempt := 0; attempt < memberCreateClaimCASAttempts; attempt++ {
		now := time.Now()
		self := memberCreateClaimHolder{RecordSFID: recordSFID, Token: token, ClaimedAt: now.Unix()}
		entry, err := mappingStore.Get(ctx, key)
		if errors.Is(err, ErrKeyNotFound) {
			value, marshalErr := json.Marshal(memberCreateClaim{Holders: []memberCreateClaimHolder{self}})
			if marshalErr != nil {
				return "", marshalErr
			}
			if _, err = mappingStore.Create(ctx, key, value); errors.Is(err, ErrKeyExists) {
				continue
			} else if err != nil {
				return "", err
			}
			return token, nil
		}
		if err != nil {
			return "", err
		}
		claim, _ := decodeMemberCreateClaim(entry.Value, now)
		if len(claim.Holders) > 0 {
			logger.With("committee_uid", committeeUID, "member_sfid", recordSFID, "claim_holders", len(claim.Holders)).
				InfoContext(ctx, "joining committee member create claim held by another create with the same email")
		}
		claim.Holders = append(claim.Holders, self)
		value, err := json.Marshal(claim)
		if err != nil {
			return "", err
		}
		if _, err = mappingStore.Update(ctx, key, value, entry.Revision); errors.Is(err, ErrRevisionMismatch) {
			continue
		} else if err != nil {
			return "", err
		}
		return token, nil
	}
	return "", fmt.Errorf("committee member create claim for committee %s, record %s: %w after %d attempts",
		committeeUID, recordSFID, ErrRevisionMismatch, memberCreateClaimCASAttempts)
}

// releaseMemberCreateClaim removes the holder with token from the claim. The
// last fresh holder tombstones it with a revision-checked Update (the store has
// no conditional delete), so an invocation that joins concurrently is never
// released by another. decodeMemberCreateClaim treats the tombstone as no claim, and the
// next claim on this key replaces it. Best-effort: a failure is logged and the
// freshness window bounds the claim.
func releaseMemberCreateClaim(ctx context.Context, committeeUID, email, recordSFID, token string) {
	key := memberCreateClaimKey(committeeUID, email)
	// The key embeds the email hash, so it is not logged.
	log := logger.With("committee_uid", committeeUID, "member_sfid", recordSFID)
	for attempt := 0; attempt < memberCreateClaimCASAttempts; attempt++ {
		entry, err := mappingStore.Get(ctx, key)
		if errors.Is(err, ErrKeyNotFound) {
			return
		}
		if err != nil {
			log.With(errKey, err).WarnContext(ctx, "failed to read committee member create claim for release; it will expire")
			return
		}
		current, _ := decodeMemberCreateClaim(entry.Value, time.Now())
		if !current.holds(token) {
			return
		}
		remaining := current.without(token)
		value := []byte(tombstoneMarker)
		if len(remaining.Holders) > 0 {
			if value, err = json.Marshal(remaining); err != nil {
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

// hasFreshMemberCreateClaimForRecord reports whether a fresh holder of the
// committee + email claim is creating this v1 record. The member delete path
// uses it to wait for a create racing the delete of the same row. A store read
// error is returned so the caller redelivers.
func hasFreshMemberCreateClaimForRecord(ctx context.Context, committeeUID, email, recordSFID string) (bool, error) {
	entry, err := mappingStore.Get(ctx, memberCreateClaimKey(committeeUID, email))
	if errors.Is(err, ErrKeyNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	claim, _ := decodeMemberCreateClaim(entry.Value, time.Now())
	for _, holder := range claim.Holders {
		if holder.RecordSFID == recordSFID {
			return true, nil
		}
	}
	return false, nil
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
