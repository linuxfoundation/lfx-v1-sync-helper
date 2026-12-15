// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/auth0/go-auth0/management"
)

const (
	// v1-objects KV key prefixes as replicated by Meltano.
	v1MergedUserKVPrefix     = "salesforce-merged_user."
	v1AlternateEmailKVPrefix = "salesforce-alternate_email__c."
)

// auth0CallTimeout bounds Auth0 Management API work on handler-blocking paths.
// Chosen comfortably under the JetStream AckWait (30s, see main.go) so the
// handler always ACKs/NACKs before server-side redelivery. The 10s slack
// covers rate-limiter waits, logging, and the ACK/NACK roundtrip.
const auth0CallTimeout = 20 * time.Second

// syncProfileToAuth0Fn is the function handleMergedUserUpdate calls to push
// a profile to Auth0. Swappable in tests; production leaves it pointing at
// the real Management-API implementation.
var syncProfileToAuth0Fn = syncProfileToAuth0

// syncAlternateEmailToAuth0 dependencies, split out so tests can inject fakes
// for the v1 platform DB reads and Auth0 identity operations without needing
// a live database or Management API.
var (
	lookupMergedUserFn    = lookupMergedUser
	linkEmailIdentityFn   = linkEmailIdentity
	unlinkEmailIdentityFn = unlinkEmailIdentity
)

// handleMergedUserDelete dependencies, split out so tests can inject fakes
// without needing a live NATS connection or database.
var (
	publishUserDeletedEventFn = publishUserDeletedEvent
	getPrimaryEmailForUserFn  = dbGetLastKnownPrimaryEmailForUser
)

// isSoleQualifyingAlternateEmailFn is injectable for tests.
var isSoleQualifyingAlternateEmailFn = dbIsSoleQualifyingAlternateEmail

// normalizeUserIdentifier normalizes a user-provided username or email for
// case-insensitive, whitespace-trimmed matching against the v1 platform
// database: TrimSpace → ToLower. No Unicode normalization is applied — the
// database column values are not normalized either, and both fields are
// expected to be ASCII in practice, so an input-only NFC pass would be
// misleading without actually guaranteeing canonical-equivalence matches.
func normalizeUserIdentifier(s string) string {
	return strings.ToLower(strings.TrimSpace(s))
}

// handleMergedUserUpdate processes merged user updates and syncs profile
// fields from the v1 platform DB to Auth0 user_metadata. Username and email
// lookups query the v1 platform database live, so no secondary index
// maintenance is needed here.
//
// The Auth0 profile sync runs synchronously before ACKing the JetStream
// message. Retryable Auth0 errors (429, 5xx) return true to NACK the
// message so JetStream redelivery provides backoff; non-retryable errors
// are logged and dropped. WithNoRetries is set on the management client so
// the handler controls retry behaviour directly.
//
// Targeted re-sync is handled separately by --sync-user / --sync-users-file.
func handleMergedUserUpdate(ctx context.Context, key string, v1Data map[string]any) bool {
	sfid, ok := v1Data["sfid"].(string)
	if !ok || sfid == "" {
		logger.With("key", key).WarnContext(ctx, "merged_user missing sfid, skipping")
		return false
	}

	username, _ := v1Data["username__c"].(string)
	if normalizeUserIdentifier(username) == "" {
		logger.With("key", key).DebugContext(ctx, "merged_user has no username, skipping profile sync")
		return false
	}

	auth0UserID := mapUsernameToAuthSub(username)
	return syncMergedUserProfile(ctx, key, auth0UserID, v1Data)
}

// handleMergedUserDelete processes deletion of a merged user record by
// publishing a user-deleted event so v2 committee data is scrubbed of the
// username. Lookups query the v1 platform database live, so there are no
// secondary indexes to clean up.
// Soft deletes and hard KV deletes both arrive here; v1Data is nil for a hard KV delete.
// Returns true if the operation should be retried, false otherwise.
func handleMergedUserDelete(ctx context.Context, key, userSfid string, v1Data map[string]any) bool {
	if v1Data == nil {
		// Hard KV delete — the payload is gone so we cannot resolve the
		// username to publish a scrub event. Soft deletes should always
		// carry a payload, so log a warning if we see this.
		logger.With("key", key, "user_sfid", userSfid).
			WarnContext(ctx, "merged_user hard-deleted with no payload; cannot publish user-deleted event")
		return false
	}

	username, _ := v1Data["username__c"].(string)
	if normalizedUsername := normalizeUserIdentifier(username); normalizedUsername != "" {
		// Best-effort primary email lookup: the alternate email rows may
		// already be soft-deleted, so this queries without liveness filters.
		email, emailErr := getPrimaryEmailForUserFn(ctx, userSfid)
		if emailErr != nil {
			logger.With(errKey, emailErr, "key", key, "user_sfid", userSfid).
				DebugContext(ctx, "failed to look up primary email for deleted user; publishing user-deleted event without email")
		} else if email == "" {
			logger.With("key", key, "user_sfid", userSfid).
				DebugContext(ctx, "no primary email found for deleted user; publishing user-deleted event without email")
		}
		publishUserDeletedEventFn(ctx, key, normalizedUsername, email)
	}

	return false
}

// userDeletedEvent is the payload published to "lfx.v1-sync-helper.user.deleted" when a
// merged user is soft-deleted. Username is the normalized LFID; Email is the deleted
// account's primary email when available so downstream scrubbers can distinguish LFID reuse.
type userDeletedEvent struct {
	Username string `json:"username"`
	Email    string `json:"email,omitempty"`
}

const v1SyncHelperUserDeletedSubject = "lfx.v1-sync-helper.user.deleted"

// publishUserDeletedEvent publishes a user-deleted NATS event. Best-effort: publish
// errors are logged and do not affect the delete handler's return value (the JetStream
// KV delete is already ACKed). A failed publish can leave username PII in v2 settings
// until a manual re-sync; scrub subscribers treat the event as idempotent.
var natsPublishBytesFn = func(subject string, data []byte) error {
	return natsConn.Publish(subject, data)
}

func publishUserDeletedEvent(ctx context.Context, key, username, email string) {
	payload, err := json.Marshal(userDeletedEvent{Username: username, Email: email})
	if err != nil {
		logger.With(errKey, err, "key", key).
			ErrorContext(ctx, "failed to marshal user-deleted event; committee username scrub skipped")
		return
	}
	if err := natsPublishBytesFn(v1SyncHelperUserDeletedSubject, payload); err != nil {
		logger.With(errKey, err, "key", key).
			ErrorContext(ctx, "failed to publish user-deleted event; committee username scrub skipped")
		return
	}
	logger.With("key", key).
		InfoContext(ctx, "published user-deleted event for committee username scrub")
}

// syncMergedUserProfile calls syncProfileToAuth0Fn synchronously and returns
// true if the error is retryable so the caller can NACK the JetStream message.
func syncMergedUserProfile(ctx context.Context, key, auth0UserID string, v1Data map[string]any) bool {
	syncCtx, cancel := context.WithTimeout(ctx, auth0CallTimeout)
	defer cancel()

	auth0User, err := fetchAuth0User(syncCtx, auth0UserID)
	if err != nil {
		if isRetryableAuth0Error(err) {
			logger.With(errKey, err, "key", key, "auth0_user_id", auth0UserID).
				WarnContext(ctx, "retryable Auth0 error fetching user for profile sync, NACKing for redelivery")
			return true
		}
		logger.With(errKey, err, "key", key, "auth0_user_id", auth0UserID).
			ErrorContext(ctx, "failed to fetch Auth0 user for profile sync, dropping non-retryable error")
		return false
	}

	// includeSkills=false: this live path races handleUserSkillsUpdate's own
	// live write of the same field (see syncProfileToAuth0's doc comment).
	if _, err := syncProfileToAuth0Fn(syncCtx, auth0UserID, auth0User, v1Data, false, false); err != nil {
		if isRetryableAuth0Error(err) {
			logger.With(errKey, err, "key", key, "auth0_user_id", auth0UserID).
				WarnContext(ctx, "retryable Auth0 error during profile sync, NACKing for redelivery")
			return true
		}
		logger.With(errKey, err, "key", key, "auth0_user_id", auth0UserID).
			ErrorContext(ctx, "failed to sync profile to Auth0, dropping non-retryable error")
	}
	return false
}

// handleAlternateEmailUpdate processes additive alternate email updates by
// linking the email as an identity on the user's Auth0 account. Username and
// email lookups query the v1 platform database live, so no secondary index
// maintenance is needed here. Soft deletes are intercepted by handleKVPut
// before reaching this function and routed to handleAlternateEmailDelete
// instead; withdrawals by active__c=false or the ".old" rename are routed
// there by this function before its own payload checks.
// Returns true if the operation should be retried, false otherwise.
func handleAlternateEmailUpdate(ctx context.Context, key string, v1Data map[string]any) bool {
	// active__c=false means the user-service deactivated the email without
	// deleting the row. A ".old" domain suffix is a v1 convention for the
	// same intent without flipping active__c. Treat both the same as a soft
	// delete; handleAlternateEmailDelete strips the ".old" suffix so the
	// originally linked address is the one unlinked. This runs before the
	// leadorcontactid and sfid checks below, so a withdrawal missing either
	// field is reported and retried by handleAlternateEmailDelete like a soft
	// delete, rather than dropped as an additive update would be.
	emailAddr, _ := v1Data["alternate_email_address__c"].(string)
	isOld := hasOldDomainSuffix(strings.TrimSpace(emailAddr))
	if isActive, ok := v1Data["active__c"].(bool); (ok && !isActive) || isOld {
		emailSfid, _ := v1Data["sfid"].(string)
		if emailSfid == "" {
			// handleResourceDelete takes the record id from the key; do the
			// same so the active-row guard can still ignore the event's own row.
			_, emailSfid, _ = strings.Cut(key, ".")
		}
		logger.With("key", key, "email_sfid", emailSfid, "old_domain", isOld).
			DebugContext(ctx, "alternate email inactive (active__c=false or .old domain), routing to delete handler")
		return handleAlternateEmailDelete(ctx, key, emailSfid, v1Data)
	}

	leadorcontactid, ok := v1Data["leadorcontactid"].(string)
	if !ok || leadorcontactid == "" {
		logger.With("key", key).WarnContext(ctx, "alternate email missing leadorcontactid, skipping")
		return false
	}

	emailSfid, ok := v1Data["sfid"].(string)
	if !ok || emailSfid == "" {
		logger.With("key", key).WarnContext(ctx, "alternate email missing sfid, skipping")
		return false
	}

	// Primary emails are not linked as Auth0 identities (they are the Auth0
	// user's own email).
	if isPrimary, _ := v1Data["primary_email__c"].(bool); isPrimary {
		return false
	}

	// If this is the user's only qualifying alternate email, treat it as
	// though it were flagged primary (see dbIsSoleQualifyingAlternateEmail):
	// v1 lazy-sync may not have created/synced the primary row yet.
	//
	// Known limitation: if this row is skipped here as sole, and a second
	// qualifying row (including a later primary-flagged row) arrives after
	// it, only the new row is considered by its own event — this row is not
	// revisited until a backfill run reconciles it. See LFXV2-2662.
	sole, err := isSoleQualifyingAlternateEmailFn(ctx, leadorcontactid)
	if err != nil {
		if errors.Is(err, errAmbiguousDefactoPrimaryEmail) {
			// Deterministic v1 data condition (multiple qualifying rows,
			// none flagged primary) — retrying will reach the same result
			// until the data is fixed, so drop rather than requesting
			// redelivery. This requires a manual data fix or a backfill
			// run once the ambiguity is resolved at the source.
			logger.With(errKey, err, "key", key, "user_sfid", leadorcontactid).
				ErrorContext(ctx, "cannot determine de-facto primary alternate email, dropping (requires manual data fix)")
			return false
		}
		// A read failure could just as easily be masking a true sole-email
		// case as a true multi-email case, so don't guess non-sole and risk
		// wrongly linking a row that should be de-facto primary. This may
		// well be transient, so request redelivery instead of silently
		// dropping the message — otherwise this valid link could go missing
		// until a backfill happens to run.
		logger.With(errKey, err, "key", key, "user_sfid", leadorcontactid).
			WarnContext(ctx, "failed to determine sole-qualifying-email status, requesting retry")
		return true
	}
	if sole {
		logger.With("key", key, "email_sfid", emailSfid, "user_sfid", leadorcontactid).
			DebugContext(ctx, "treating sole qualifying alternate email as de-facto primary, skipping Auth0 link")
		return false
	}

	// Only link verified, non-empty emails.
	isVerified, _ := v1Data["email_verified__c"].(bool)
	if !isVerified {
		logger.With("key", key, "email_sfid", emailSfid).
			DebugContext(ctx, "alternate email not verified, skipping Auth0 link")
		return false
	}
	if emailAddr == "" {
		return false
	}

	// Bound with auth0CallTimeout (< AckWait) so a stuck Auth0 request can't
	// stall the handler past JetStream's redelivery window.
	syncCtx, cancel := context.WithTimeout(ctx, auth0CallTimeout)
	defer cancel()
	if retry := linkAlternateEmailToAuth0(syncCtx, key, leadorcontactid, emailAddr); retry {
		return true
	}

	return false
}

var getPrimaryAlternateEmailsForUserFn = dbGetPrimaryAlternateEmailsForUser

// handleAlternateEmailDelete processes a withdrawal of an alternate email
// record (soft delete, active__c=false, or the v1 ".old" rename, see
// handleAlternateEmailUpdate) by unlinking the corresponding linked identity
// from the user's Auth0 account. This is the only live path that drives Auth0
// unlinks (lfx-self-serve-ops#1935).
//
// The identity was linked under the address the row held before it was
// withdrawn, so a trailing ".old" is stripped before the unlink. The unlink is
// skipped when another active row of the same user (any row other than this
// event's own sfid, which a lagging replica may still show as active) holds
// that address, since the user still owns it.
//
// The message is ACKed once the identity is confirmed gone or never linked:
// unlinked, not linked (idempotent miss), primary row, address still active
// on another row, Auth0 account not found, or a hard KV delete with no payload.
// Every other outcome (missing user id or address, v1 user lookup failure,
// alternate email read failure, or any Auth0 fetch/unlink error) is logged and
// returns true so the withdrawal is redelivered (bounded by the consumer's
// MaxDeliver) instead of leaving a stale identity behind silently.
//
// This deliberately departs from the drop rule the link path applies to
// deterministic failures (see the ambiguous de-facto primary case in
// handleAlternateEmailUpdate): a missing user id or address, or a
// non-retryable Auth0 error, is NAKed too, even though redelivery cannot fix
// it. A withdrawal that cannot confirm the identity is gone leaves the former
// owner credited with a verified address, so it is never ACKed as handled;
// the ERROR logged on each delivery is the operator surface once MaxDeliver is
// exhausted (lfx-self-serve-ops#1935).
// Returns true if the operation should be retried, false otherwise.
func handleAlternateEmailDelete(ctx context.Context, key, emailSfid string, v1Data map[string]any) bool {
	if v1Data == nil {
		// Hard KV delete — the payload is gone, so we
		// can't resolve the user or email. Soft deletes should always carry
		// a payload, so log a warning if we see this.
		logger.With("key", key, "email_sfid", emailSfid).
			WarnContext(ctx, "alternate email hard-deleted with no payload; cannot unlink Auth0 identity")
		return false
	}

	// Skip primary emails — the primary email is the Auth0 user's own email
	// field, not a linked identity, so it is out of scope for this handler.
	if isPrimary, _ := v1Data["primary_email__c"].(bool); isPrimary {
		return false
	}

	userSfid, _ := v1Data["leadorcontactid"].(string)
	emailAddr, _ := v1Data["alternate_email_address__c"].(string)

	if userSfid == "" {
		logger.With("key", key, "email_sfid", emailSfid).
			ErrorContext(ctx, "alternate email withdrawal missing leadorcontactid, cannot unlink Auth0 identity; requesting retry")
		return true
	}

	// v1 withdraws an address by renaming it with a ".old" suffix; the
	// identity was linked under the original address.
	linkedAddr := stripOldDomainSuffix(emailAddr)
	if linkedAddr == "" {
		logger.With("key", key, "email_sfid", emailSfid, "user_sfid", userSfid).
			ErrorContext(ctx, "alternate email withdrawal missing address, cannot unlink Auth0 identity; requesting retry")
		return true
	}

	v1User, err := lookupMergedUserFn(ctx, userSfid)
	if err != nil {
		logger.With(errKey, err, "key", key, "email_sfid", emailSfid, "user_sfid", userSfid).
			ErrorContext(ctx, "failed to resolve v1 user for Auth0 email unlink, requesting retry")
		return true
	}
	if v1User.Username == "" {
		logger.With("key", key, "email_sfid", emailSfid, "user_sfid", userSfid).
			ErrorContext(ctx, "v1 user has no username, cannot resolve Auth0 ID for unlink; requesting retry")
		return true
	}

	rows, err := getAlternateEmailsForUserFn(ctx, userSfid)
	if err != nil {
		logger.With(errKey, err, "key", key, "email_sfid", emailSfid, "user_sfid", userSfid).
			ErrorContext(ctx, "failed to read alternate emails for Auth0 email unlink, requesting retry")
		return true
	}
	if _, held := addressHeldByOtherActiveRow(rows, emailSfid, linkedAddr); held {
		// A lagging replica can show each of two withdrawn rows as still
		// owned by the other. Only a primary-verified read can justify ACK.
		rows, err = getPrimaryAlternateEmailsForUserFn(ctx, userSfid)
		if err != nil {
			logger.With(errKey, safeWithdrawalError{err}, "key", key, "email_sfid", emailSfid, "user_sfid", userSfid).
				ErrorContext(ctx, "cannot verify current alternate email ownership, requesting retry")
			return true
		}
		if otherSfid, held := addressHeldByOtherActiveRow(rows, emailSfid, linkedAddr); held {
			logger.With("key", key, "email_sfid", emailSfid, "user_sfid", userSfid, "active_email_sfid", otherSfid).
				DebugContext(ctx, "withdrawn alternate email address still active on another primary-verified row, skipping Auth0 unlink")
			return false
		}
	}

	auth0UserID := mapUsernameToAuthSub(v1User.Username)

	syncCtx, cancel := context.WithTimeout(ctx, auth0CallTimeout)
	defer cancel()

	auth0User, err := fetchAuth0User(syncCtx, auth0UserID)
	if err != nil {
		if isRetryableAuth0Error(err) {
			logger.With(errKey, safeWithdrawalError{err}, "key", key, "auth0_user_id", auth0UserID, "email_sfid", emailSfid).
				WarnContext(syncCtx, "retryable Auth0 error fetching user for unlink, NACKing for redelivery")
			return true
		}
		var mgmtErr management.Error
		if errors.As(err, &mgmtErr) && mgmtErr.Status() == http.StatusNotFound {
			// No Auth0 account means no linked identity to remove.
			logger.With("key", key, "auth0_user_id", auth0UserID, "email_sfid", emailSfid).
				InfoContext(syncCtx, "Auth0 user not found, no email identity to unlink")
			return false
		}
		logger.With(errKey, safeWithdrawalError{err}, "key", key, "auth0_user_id", auth0UserID, "email_sfid", emailSfid).
			ErrorContext(syncCtx, "failed to fetch Auth0 user for email unlink, requesting retry")
		return true
	}

	if err := unlinkEmailIdentityFn(syncCtx, auth0User, linkedAddr); err != nil {
		if isRetryableAuth0Error(err) {
			logger.With(errKey, safeWithdrawalError{err}, "key", key, "auth0_user_id", auth0UserID, "email_sfid", emailSfid).
				WarnContext(syncCtx, "retryable Auth0 error during unlink, NACKing for redelivery")
			return true
		}
		logger.With(errKey, safeWithdrawalError{err}, "key", key, "auth0_user_id", auth0UserID, "email_sfid", emailSfid).
			ErrorContext(syncCtx, "failed to unlink email identity from Auth0, requesting retry")
		return true
	}
	return false
}

// addressHeldByOtherActiveRow reports whether a row other than emailSfid is
// active (see emailRowIsActive) and holds addr (trimmed, case-insensitive),
// returning that row's sfid.
func addressHeldByOtherActiveRow(rows []alternateEmailRow, emailSfid, addr string) (string, bool) {
	for i := range rows {
		row := &rows[i]
		if row.SFID == emailSfid || !emailRowIsActive(row) {
			continue
		}
		if strings.EqualFold(strings.TrimSpace(row.EmailAddress.String), addr) {
			return row.SFID, true
		}
	}
	return "", false
}

// linkAlternateEmailToAuth0 links an alternate email as an Auth0 identity on
// the user's primary account. The caller is responsible for all field checks
// (primary, verified, active, non-empty address) before calling this function.
// Returns true if the operation should be retried (transient failure).
func linkAlternateEmailToAuth0(ctx context.Context, key, userSfid, email string) bool {
	v1User, err := lookupMergedUserFn(ctx, userSfid)
	if err != nil {
		logger.With(errKey, err, "key", key, "user_sfid", userSfid).
			WarnContext(ctx, "failed to resolve v1 user for Auth0 email link")
		return false
	}
	if v1User.Username == "" {
		logger.With("key", key, "user_sfid", userSfid).
			WarnContext(ctx, "v1 user has no username, cannot resolve Auth0 ID")
		return false
	}
	auth0UserID := mapUsernameToAuthSub(v1User.Username)

	auth0User, err := fetchAuth0User(ctx, auth0UserID)
	if err != nil {
		if isRetryableAuth0Error(err) {
			logger.With(errKey, err, "key", key, "auth0_user_id", auth0UserID, "email", email).
				WarnContext(ctx, "retryable Auth0 error fetching user for link, NACKing for redelivery")
			return true
		}
		logger.With(errKey, err, "key", key, "auth0_user_id", auth0UserID, "email", email).
			ErrorContext(ctx, "failed to fetch Auth0 user for email link, dropping non-retryable error")
		return false
	}

	if _, err := linkEmailIdentityFn(ctx, auth0User, email); err != nil {
		if isRetryableAuth0Error(err) {
			logger.With(errKey, err, "key", key, "auth0_user_id", auth0UserID, "email", email).
				WarnContext(ctx, "retryable Auth0 error during link, NACKing for redelivery")
			return true
		}
		logger.With(errKey, err, "key", key, "auth0_user_id", auth0UserID, "email", email).
			ErrorContext(ctx, "failed to link email identity to Auth0, dropping non-retryable error")
	}
	return false
}

const (
	// kvObjectsStream is the JetStream stream backing the v1-objects KV bucket.
	kvObjectsStream = "KV_v1-objects"
)
