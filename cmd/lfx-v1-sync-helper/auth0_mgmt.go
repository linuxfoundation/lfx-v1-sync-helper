// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

// Auth0 Management API client for syncing v1 profile data to Auth0 user_metadata.
//
// This client uses the same Auth0 credentials as the v1 API gateway client but
// targets the Management API audience (https://{tenant}.auth0.com/api/v2/) with
// create:users, read:users and update:users scopes granted via auth0-terraform
// M2M config (create:users creates the email-connection users that alternate
// emails are linked through).

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"

	"github.com/auth0/go-auth0"
	"github.com/auth0/go-auth0/management"
	"golang.org/x/text/cases"
	"golang.org/x/time/rate"
)

// auth0UserAPI defines the subset of Auth0 Management API user operations
// used by this package. Satisfied by *management.UserManager in production
// and by a fake in tests.
type auth0UserAPI interface {
	Read(ctx context.Context, id string, opts ...management.RequestOption) (*management.User, error)
	ListByEmail(ctx context.Context, email string, opts ...management.RequestOption) ([]*management.User, error)
	Search(ctx context.Context, opts ...management.RequestOption) (*management.UserList, error)
	Create(ctx context.Context, u *management.User, opts ...management.RequestOption) error
	Update(ctx context.Context, id string, u *management.User, opts ...management.RequestOption) error
	Link(ctx context.Context, id string, il *management.UserIdentityLink, opts ...management.RequestOption) ([]management.UserIdentity, error)
	Unlink(ctx context.Context, id, provider, userID string, opts ...management.RequestOption) ([]management.UserIdentity, error)
}

// auth0Users is the user operations interface, set at init.
// Tests can replace this with a fake.
var auth0Users auth0UserAPI

// getSkillsForUserFn is injectable for tests, mirroring getAlternateEmailsForUserFn.
var getSkillsForUserFn = dbGetSkillsForUser

// v1ToAuth0Fields maps v1 platform DB column names to Auth0 user_metadata keys.
// Address fields use the Salesforce MailingAddress columns (mailingstreet, etc.);
// merged_user has no bare street/city/state/country/postalcode columns.
// Name fields (given_name, family_name, name) are intentionally omitted: they
// are owned by whoever receives the profile-update action (auth service for v2
// writes; v1 pushes them directly on its own path). The same rationale applies
// as for primary email — v1-sync-helper is not the authoritative writer.
var v1ToAuth0Fields = map[string]string{
	"title":             "job_title",
	"mailingstreet":     "address",
	"mailingcity":       "city",
	"mailingstate":      "state_province",
	"mailingcountry":    "country",
	"mailingpostalcode": "postal_code",
	"phone":             "phone_number",
	"tshirt_size__c":    "t_shirt_size",
	"photo_url__c":      "picture",
	"timezone__c":       "zoneinfo",
	"bio__c":            "bio",
}

// v1NoAccountPlaceholder is the v1 sentinel org name for individuals with no
// company affiliation. It is not a real organization and is never written to
// Auth0 user_metadata; when resolved as a user's org it is treated as "no org".
const v1NoAccountPlaceholder = "Individual - No Account"

// initAuth0MgmtClient initializes the Auth0 Management API client using
// private key JWT with no SDK-level retries. All callers (live handler and
// backfill) use WithNoRetries: the live path NACKs on retryable errors so
// JetStream redelivery provides backoff; the backfill commands (--sync-user,
// --sync-users-file) do not retry and count the user as failed.
func initAuth0MgmtClient(cfg *Config) error {
	domain := fmt.Sprintf("%s.auth0.com", cfg.Auth0Tenant)

	opts := []management.Option{
		management.WithClientCredentialsPrivateKeyJwt(
			context.Background(),
			cfg.Auth0ClientID,
			cfg.Auth0PrivateKey,
			"RS256",
		),
		management.WithNoRetries(),
	}

	mgmt, err := management.New(domain, opts...)
	if err != nil {
		return fmt.Errorf("failed to create Auth0 Management API client: %w", err)
	}

	auth0Users = mgmt.User
	return nil
}

// isRetryableAuth0Error reports whether an Auth0 Management API error is
// transient and safe to retry via JetStream redelivery. The live handlers
// consult it: they NACK retryable errors and ACK the rest. The backfill
// commands (--sync-user, --sync-users-file) do not retry and count the user as
// failed.
//
// Retryable: HTTP 429 and any 5xx, plus network-level errors (timeouts, DNS
// failures, connection resets) that surface as net.Error or context deadline /
// cancellation errors from the per-call timeout wrapper.
func isRetryableAuth0Error(err error) bool {
	if err == nil {
		return false
	}
	var mgmtErr management.Error
	if errors.As(err, &mgmtErr) {
		status := mgmtErr.Status()
		return status == 429 || status >= 500
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)
}

// auth0SkillsMaxCount and auth0SkillsMaxLength mirror the caps auth-service's
// own UserMetadata sanitizer applies to user_metadata.skills (skillsMaxCount /
// skillsMaxLength in lfx-v2-auth-service's internal/domain/model/user.go).
// This repo writes skills to Auth0 directly via the Management API on both
// the live WAL path (syncSkillsToAuth0) and the backfill path
// (syncProfileToAuth0), bypassing that sanitizer entirely. Without mirroring
// it here, a v1-sourced list that exceeds these caps or contains
// case-duplicate entries would be written outside the v2 contract; the next
// unrelated auth-service write would then apply its sanitizer, appear to
// shrink the list, and reconcileV1Skills would read that shrinkage as a real
// v2-side removal and delete the "missing" skills from v1.
const (
	auth0SkillsMaxCount  = 50
	auth0SkillsMaxLength = 2000
)

// normalizeSkillsForAuth0 joins skill names into the same comma-separated,
// capped, deduplicated form auth-service's sanitizer would itself produce:
// trim each item, drop empties, fold case for Unicode-aware deduplication
// (so "GO" and "go" collapse, matching auth-service's use of cases.Fold()
// over strings.ToLower), keep at most auth0SkillsMaxCount items in their
// original order, then join and truncate to auth0SkillsMaxLength runes
// without leaving a dangling separator.
func normalizeSkillsForAuth0(skillNames []string) string {
	folder := cases.Fold()
	cleaned := make([]string, 0, len(skillNames))
	seen := make(map[string]struct{}, len(skillNames))
	for _, item := range skillNames {
		if len(cleaned) == auth0SkillsMaxCount {
			break
		}
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		key := folder.String(item)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		cleaned = append(cleaned, item)
	}

	joined := strings.Join(cleaned, ", ")
	if runes := []rune(joined); len(runes) > auth0SkillsMaxLength {
		joined = strings.TrimRight(string(runes[:auth0SkillsMaxLength]), ", ")
	}
	return joined
}

// buildAuth0Metadata diffs v1 platform DB fields against the existing Auth0
// user_metadata and returns a patch map containing only the keys that changed.
// The orgName parameter is the resolved organization name (empty or the
// individual placeholder to skip org mapping). The skills parameter is the
// resolved, comma-joined skill list; nil means "not resolved this call, leave
// untouched" and a non-nil empty string means "user has no skills, clear the
// field" — the same nil-vs-empty convention as orgName, needed because skills
// (like organization) lives outside v1Data (it comes from a separate
// salesforce.user_skills join, not a merged_user column). The patch map is
// safe to send as the user_metadata body of an Auth0 Management API PATCH:
// Auth0 merges top-level keys, so sending only changed keys avoids
// unnecessary writes and is race-safer than sending the full metadata object.
// An empty patch map means nothing changed.
func buildAuth0Metadata(existing map[string]interface{}, v1Data map[string]any, orgName string, skills *string) map[string]interface{} {
	patch := make(map[string]interface{})

	// Map each v1 field to the corresponding Auth0 user_metadata key.
	for v1Key, auth0Key := range v1ToAuth0Fields {
		v1Val, _ := v1Data[v1Key].(string)
		existingVal, _ := existing[auth0Key].(string)

		if v1Val != existingVal {
			patch[auth0Key] = v1Val
		}
	}

	// Organization mapping: skip v1's individual-placeholder sentinel entirely;
	// the v2 organization field is either already set by the auth service or is
	// legitimately empty — the v1 placeholder is not meaningful in v2.
	if orgName != "" && orgName != v1NoAccountPlaceholder {
		existingOrg, _ := existing["organization"].(string)
		if orgName != existingOrg {
			patch["organization"] = orgName
		}
	}

	// Skills mapping: nil means the caller didn't resolve a v1 username for
	// this user, so skills are left untouched rather than wiped.
	if skills != nil {
		existingSkills, _ := existing["skills"].(string)
		if *skills != existingSkills {
			patch["skills"] = *skills
		}
	}

	return patch
}

// auth0RateLimiter throttles Auth0 Management API calls in the backfill and
// batch-sync outer loops (one token consumed per user before processing). Not
// used on the live handler path, which relies on NACK-based backoff instead.
//
// Burst is 1, so this is a strict pacer with no catch-up allowance: a token
// regenerates every 1/rate seconds and the bucket never holds more than one.
// The default of 2/s is a 500ms floor, chosen to match observed per-user work
// (~0.55s) rather than to cap the API — in practice it rarely blocks. Lower it
// with --auth0-rate to deliberately slow a run down.
var auth0RateLimiter = rate.NewLimiter(rate.Limit(defaultAuth0RateLimit), 1)

// defaultAuth0RateLimit is the per-user token rate, in users per second, used
// by the backfill and batch-sync loops unless --auth0-rate overrides it.
const defaultAuth0RateLimit = 2

// luceneQuoteEscape escapes the two characters that have meaning inside an
// Auth0 v3 search-engine quoted phrase: backslash and double-quote.
func luceneQuoteEscape(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `"`, `\"`)
	return s
}

// fetchAuth0User reads a single Auth0 user by ID. Callers that need multiple
// checks on the same user (blocked, identities, metadata) should call this
// once and pass the result through, avoiding redundant Management API reads.
func fetchAuth0User(ctx context.Context, auth0UserID string) (*management.User, error) {
	user, err := auth0Users.Read(ctx, auth0UserID)
	if err != nil {
		return nil, fmt.Errorf("failed to read Auth0 user %s: %w", auth0UserID, err)
	}
	return user, nil
}

// syncProfileToAuth0 maps v1 merged_user fields to Auth0 user_metadata and
// pushes the update via the Management API. The caller must pass the
// pre-fetched Auth0 user so that multiple operations on the same user share a
// single Management API read. The returned bool is true only when
// user_metadata was actually written (or, in dry-run mode, would have been
// written), so callers (in particular backfill summaries) can distinguish an
// update from a no-op skip. When dryRun is true, all eligibility and diff
// checks still run but the Management API write is skipped.
//
// includeSkills controls whether this call also resolves and writes the
// "skills" field. handleUserSkillsUpdate (see handlers_user_skills.go) is a
// second, independent live writer of that same field, keyed and serialized
// by lfid via userSkillsStaleGuard — but this function is keyed by SFID and
// isn't serialized against that guard at all, so if both ran live at once, a
// merged_user event here could read a stale skill list and overwrite a
// concurrent user_skills write with an older value. To avoid that race, the
// live merged_user handler (handlers_users.go) passes includeSkills=false,
// leaving skills exclusively owned by the live user_skills handler; only the
// administrative, on-demand backfill/single-user-resync call sites
// (backfill_email_profile.go) pass true, since those aren't a second
// continuously-racing live writer.
func syncProfileToAuth0(ctx context.Context, auth0UserID string, primaryUser *management.User, v1Data map[string]any, includeSkills, dryRun bool) (bool, error) {
	// Blocked accounts are treated as inactive/deprovisioned: don't push new
	// profile data to them. This is a no-op skip, not an error.
	if primaryUser.GetBlocked() {
		logger.With("auth0_user_id", auth0UserID).
			WarnContext(ctx, "Auth0 user is blocked, skipping profile sync")
		return false, nil
	}

	// Start from existing user_metadata (or empty map) for diffing.
	existingMetadata := make(map[string]interface{})
	if primaryUser.UserMetadata != nil {
		for k, v := range *primaryUser.UserMetadata {
			existingMetadata[k] = v
		}
	}

	// Resolve organization name from v1 accountid. An unresolvable account
	// (missing, soft-deleted, another record type, or empty name) leaves
	// orgName empty, so the existing Auth0 organization is left untouched while
	// the other profile fields still sync. A database failure is surfaced to
	// the caller.
	var orgName string
	if accountID, ok := v1Data["accountid"].(string); ok && accountID != "" {
		org, orgErr := lookupV1Org(ctx, accountID)
		if orgErr != nil && !errors.Is(orgErr, errV1OrgUnresolved) {
			return false, fmt.Errorf("failed to resolve v1 org %s: %w", accountID, orgErr)
		}
		if org != nil && org.Name != "" {
			orgName = org.Name
		}
	}

	// Resolve skills from salesforce.user_skills, keyed by v1 username (lfid) —
	// skills has no merged_user column, so it can't come from v1Data directly.
	// A missing/blank username__c leaves skills nil (untouched), matching how
	// orgName is skipped above when accountid is absent. Skipped entirely when
	// includeSkills is false (see the doc comment above for why).
	var skills *string
	if includeSkills {
		if username, ok := v1Data["username__c"].(string); ok && normalizeUserIdentifier(username) != "" {
			skillNames, skillErr := getSkillsForUserFn(ctx, username)
			if skillErr != nil {
				return false, fmt.Errorf("failed to resolve v1 skills for %s: %w", username, skillErr)
			}
			joined := normalizeSkillsForAuth0(skillNames)
			skills = &joined
		}
	}

	metadata := buildAuth0Metadata(existingMetadata, v1Data, orgName, skills)

	if len(metadata) == 0 {
		logger.With("auth0_user_id", auth0UserID).
			DebugContext(ctx, "no profile field changes detected, skipping Auth0 update")
		return false, nil
	}

	if dryRun {
		logger.With("auth0_user_id", auth0UserID).
			InfoContext(ctx, "[dry-run] would sync profile to Auth0 user_metadata")
		return true, nil
	}

	// Push the updated user_metadata to Auth0.
	if err := auth0Users.Update(ctx, auth0UserID, &management.User{
		UserMetadata: &metadata,
	}); err != nil {
		return false, fmt.Errorf("failed to update Auth0 user %s: %w", auth0UserID, err)
	}

	logger.With("auth0_user_id", auth0UserID).
		InfoContext(ctx, "synced v1 profile to Auth0 user_metadata")
	return true, nil
}

// syncSkillsToAuth0 pushes a user's current v1 skill list to Auth0
// user_metadata, touching only the "skills" key. This exists separately from
// syncProfileToAuth0 because the user_skills WAL trigger never carries
// merged_user's other profile columns (job_title, bio, address, ...) —
// running those through buildAuth0Metadata's full field diff would read every
// missing column as "cleared" and wipe out unrelated profile data that this
// event has nothing to do with. The caller must pass the pre-fetched Auth0
// user. The returned bool is true only when user_metadata was actually
// written (or would have been, in dry-run mode).
func syncSkillsToAuth0(ctx context.Context, auth0UserID string, primaryUser *management.User, skillNames []string, dryRun bool) (bool, error) {
	if primaryUser.GetBlocked() {
		logger.With("auth0_user_id", auth0UserID).
			WarnContext(ctx, "Auth0 user is blocked, skipping skills sync")
		return false, nil
	}

	var existingSkills string
	if primaryUser.UserMetadata != nil {
		existingSkills, _ = (*primaryUser.UserMetadata)["skills"].(string)
	}

	joined := normalizeSkillsForAuth0(skillNames)
	if joined == existingSkills {
		logger.With("auth0_user_id", auth0UserID).
			DebugContext(ctx, "no skills change detected, skipping Auth0 update")
		return false, nil
	}

	if dryRun {
		logger.With("auth0_user_id", auth0UserID).
			InfoContext(ctx, "[dry-run] would sync skills to Auth0 user_metadata")
		return true, nil
	}

	metadata := map[string]interface{}{"skills": joined}
	if err := auth0Users.Update(ctx, auth0UserID, &management.User{
		UserMetadata: &metadata,
	}); err != nil {
		return false, fmt.Errorf("failed to update Auth0 user %s skills: %w", auth0UserID, err)
	}

	logger.With("auth0_user_id", auth0UserID).
		InfoContext(ctx, "synced v1 skills to Auth0 user_metadata")
	return true, nil
}

// emailLinkEligibility checks whether linkEmailIdentity would actually attempt
// to link the given email to the pre-fetched primary Auth0 user: it returns
// false when the account is blocked or when the email matches the primary
// account's own top-level email (redundant link).
func emailLinkEligibility(ctx context.Context, primaryUser *management.User, email string) bool {
	primaryAuth0ID := primaryUser.GetID()

	// Blocked accounts are treated as inactive/deprovisioned: don't link new
	// secondary identities to them. This is a no-op skip, not an error.
	if primaryUser.GetBlocked() {
		logger.With("auth0_user_id", primaryAuth0ID, "email", email).
			WarnContext(ctx, "Auth0 user is blocked, skipping email link")
		return false
	}

	// If the email matches the primary account's own login email, there is
	// nothing to link: the account already has this email as its top-level
	// identity. Linking it as a secondary "email" identity would just create
	// a redundant duplicate.
	if strings.EqualFold(primaryUser.GetEmail(), email) {
		logger.With("auth0_user_id", primaryAuth0ID, "email", email).
			WarnContext(ctx, "email matches primary account's own email, skipping link")
		return false
	}

	return true
}

// errEmailUserNotAdoptable is returned when Create reports that an
// email-connection user already exists for the address but that user is not an
// unclaimed stub that is safe to verify and link (lfx-self-serve-ops#1934). It
// is not a management.Error, so isRetryableAuth0Error treats it as
// non-retryable: the live handler logs and ACKs, and the backfill counts the
// user as failed. Retrying would refuse the same user again, so the condition
// needs manual review.
var errEmailUserNotAdoptable = errors.New("existing Auth0 email user is not safe to adopt")

// errLinkedEmailUnverified is returned when the address is linked to the
// primary account as an email identity whose profileData.email_verified is not
// true. auth-service ignores unverified identities, so reporting success would
// hide an address its owner cannot use. It is non-retryable for the same reason
// as errEmailUserNotAdoptable: a retry sees the same identity. The repair is
// manual (unlink the identity, verify the email user, relink).
var errLinkedEmailUnverified = errors.New("linked Auth0 email identity is not verified")

// Reasons logged when a pre-existing email-connection user is refused.
const (
	adoptRefusedNotEmailConnectionUser = "not_email_connection_user"
	adoptRefusedEmailMismatch          = "email_mismatch"
	adoptRefusedIdentityCount          = "identity_count"
	adoptRefusedNotEmailConnection     = "not_email_connection"
	adoptRefusedBlocked                = "blocked"
	adoptRefusedHasLoggedIn            = "has_logged_in"
	adoptRefusedSystemManaged          = "system_managed"
	adoptRefusedMultipleEmailUsers     = "multiple_email_users"
)

// emailIdentityVerified reports whether a linked identity's profileData marks
// its email as verified. Only a JSON boolean true counts; a missing key or any
// other type is unverified, matching auth-service's hasVerifiedEmail
// (lfx-v2-auth-service internal/infrastructure/auth0/filter.go).
func emailIdentityVerified(identity *management.UserIdentity) bool {
	if identity == nil {
		return false
	}
	verified, ok := identity.GetProfileData()["email_verified"].(bool)
	return ok && verified
}

// emailUserAdoptability reports whether a pre-existing email-connection user,
// freshly read from Auth0, is an unclaimed stub that may be verified and linked
// to the primary account for email. It is based on auth-service's
// isOrphanedEmailStub (lfx-v2-auth-service internal/infrastructure/auth0/user.go)
// but differs both ways. It drops the minimum-age and unverified-only rules, so
// a stub nobody has logged into is adoptable whether or not it is verified. It
// adds two refusals auth-service does not have: blocked users and users who
// have logged in. Keep these two refusals when aligning it with auth-service.
// When the user is refused, the second return value names the first rule it
// failed.
func emailUserAdoptability(user *management.User, email string) (bool, string) {
	if !strings.HasPrefix(user.GetID(), "email|") {
		return false, adoptRefusedNotEmailConnectionUser
	}
	if !strings.EqualFold(strings.TrimSpace(user.GetEmail()), strings.TrimSpace(email)) {
		return false, adoptRefusedEmailMismatch
	}
	if len(user.Identities) != 1 {
		return false, adoptRefusedIdentityCount
	}
	if user.Identities[0].GetConnection() != "email" {
		return false, adoptRefusedNotEmailConnection
	}
	if user.GetBlocked() {
		return false, adoptRefusedBlocked
	}
	if user.GetLoginsCount() > 0 || user.LastLogin != nil {
		return false, adoptRefusedHasLoggedIn
	}
	if systemManaged, _ := user.GetAppMetadata()["system_managed"].(bool); systemManaged {
		return false, adoptRefusedSystemManaged
	}
	return true, ""
}

// linkedEmailUnverifiedError logs that email is linked to the primary account
// as an unverified identity and returns a wrapped errLinkedEmailUnverified.
// stage says where it was found: "already_linked" (an idempotency check) or
// "after_link" (the identities returned by the link call).
func linkedEmailUnverifiedError(ctx context.Context, primaryAuth0ID, email, linkedUserID, stage string) error {
	logger.With("auth0_user_id", primaryAuth0ID, "email", email, "linked_identity_user_id", linkedUserID, "stage", stage).
		ErrorContext(ctx, "linked email identity is unverified; auth-service will not recognise it; manual repair: unlink the identity, verify the email user and relink")
	return fmt.Errorf("email %s on user %s: %w", email, primaryAuth0ID, errLinkedEmailUnverified)
}

// findExistingEmailUser looks up the email-connection user for email and
// applies the adoption gate. It returns nil and no error when there is no such
// user. It reads the user afresh and refuses it unless emailUserAdoptability
// accepts it; more than one such user is refused as well. A refusal is
// ERROR-logged and returned as errEmailUserNotAdoptable. It makes no writes.
// Read errors are wrapped with %w so isRetryableAuth0Error still classifies
// them.
func findExistingEmailUser(ctx context.Context, primaryAuth0ID, email string) (*management.User, error) {
	users, err := auth0Users.ListByEmail(ctx, email)
	if err != nil {
		return nil, fmt.Errorf("failed to find existing email user for %s: %w", email, err)
	}
	var candidates []*management.User
	for _, u := range users {
		if strings.HasPrefix(u.GetID(), "email|") {
			candidates = append(candidates, u)
		}
	}
	switch len(candidates) {
	case 0:
		return nil, nil
	case 1:
	default:
		logger.With("auth0_user_id", primaryAuth0ID, "email", email, "candidate_count", len(candidates), "reason", adoptRefusedMultipleEmailUsers).
			ErrorContext(ctx, "refusing to link pre-existing Auth0 email user: manual review required")
		return nil, fmt.Errorf("email %s for user %s: %s: %w", email, primaryAuth0ID, adoptRefusedMultipleEmailUsers, errEmailUserNotAdoptable)
	}

	candidateID := candidates[0].GetID()
	fresh, err := auth0Users.Read(ctx, candidateID)
	if err != nil {
		return nil, fmt.Errorf("failed to read existing email user %s for %s: %w", candidateID, email, err)
	}
	if ok, reason := emailUserAdoptability(fresh, email); !ok {
		logger.With("auth0_user_id", primaryAuth0ID, "email", email, "candidate_user_id", candidateID, "reason", reason).
			ErrorContext(ctx, "refusing to link pre-existing Auth0 email user: manual review required")
		return nil, fmt.Errorf("email %s for user %s: candidate %s: %s: %w", email, primaryAuth0ID, candidateID, reason, errEmailUserNotAdoptable)
	}
	return fresh, nil
}

// adoptExistingEmailUser resolves the email-connection user that made Create
// return 409 for email and decides whether it may be linked to the primary
// account. findExistingEmailUser reads it afresh and applies the adoption gate
// (no Update or Link is made for a refused user). An adoptable unverified stub
// is marked email_verified=true before it is returned, so the identity the
// caller links is verified. The Update is not rolled back if the link then
// fails; the next run adopts the same stub again. Read and Update errors are
// wrapped with %w so isRetryableAuth0Error still classifies them.
func adoptExistingEmailUser(ctx context.Context, primaryAuth0ID, email string) (*management.User, error) {
	fresh, err := findExistingEmailUser(ctx, primaryAuth0ID, email)
	if err != nil {
		return nil, err
	}
	if fresh == nil {
		return nil, fmt.Errorf("email user conflict for %s but could not find existing email| user", email)
	}

	if !fresh.GetEmailVerified() {
		candidateID := fresh.GetID()
		if err := auth0Users.Update(ctx, candidateID, &management.User{EmailVerified: auth0.Bool(true)}); err != nil {
			return nil, fmt.Errorf("failed to mark existing email user %s verified for %s: %w", candidateID, email, err)
		}
		logger.With("auth0_user_id", primaryAuth0ID, "email", email, "candidate_user_id", candidateID).
			InfoContext(ctx, "marked pre-existing email user verified before link")
	}
	return fresh, nil
}

// existingEmailLink runs linkEmailIdentity's read-only idempotency checks for
// email: the primary account's own identities, then a Lucene search for the
// address as a linked identity on any user. It returns true when the address
// is linked to this user as a verified identity or is linked to another user,
// and errLinkedEmailUnverified when it is linked to this user unverified.
// false with a nil error means nothing links the address yet.
func existingEmailLink(ctx context.Context, primaryUser *management.User, email string) (bool, error) {
	primaryAuth0ID := primaryUser.GetID()

	// Check if the email is already linked to this user. A linked identity
	// that is not verified is reported rather than treated as success:
	// auth-service ignores it, so the address would stay unusable.
	for _, identity := range primaryUser.Identities {
		if identity.GetProvider() == "email" && identity.GetConnection() == "email" {
			if profileEmail, _ := identity.GetProfileData()["email"].(string); strings.EqualFold(profileEmail, email) {
				if !emailIdentityVerified(identity) {
					return false, linkedEmailUnverifiedError(ctx, primaryAuth0ID, email, identity.GetUserID(), "already_linked")
				}
				logger.With("auth0_user_id", primaryAuth0ID, "email", email).
					DebugContext(ctx, "email already linked to user, skipping")
				return true, nil
			}
		}
	}

	// Check if the email is already linked as a secondary identity on any
	// Auth0 user. ListByEmail can't see this — it only matches users whose
	// *primary* account email is the queried address. Use the v3 user search
	// against nested-identity profile data instead, which surfaces the
	// primary user that owns the linked identity (and never returns the
	// detached email|... account, since its own primary identity has no
	// profileData).
	query := fmt.Sprintf(`identities.profileData.email:"%s" AND identities.provider:"email"`, luceneQuoteEscape(email))
	searchResult, err := auth0Users.Search(ctx, management.Query(query))
	if err != nil {
		return false, fmt.Errorf("failed to search Auth0 users by linked email %s: %w", email, err)
	}
	for _, u := range searchResult.Users {
		// The Lucene query is loose (matches any identity with this email OR
		// any identity with provider=email). Walk identities to confirm both
		// match on the same identity entry before treating it as a conflict.
		for _, identity := range u.Identities {
			if identity.GetProvider() != "email" {
				continue
			}
			profileEmail, _ := identity.GetProfileData()["email"].(string)
			if !strings.EqualFold(profileEmail, email) {
				continue
			}
			// Search is eventually consistent. Revalidate same-user hits by
			// ID, then apply the verification gate to the fresh identity.
			if u.GetID() == primaryAuth0ID {
				current, readErr := fetchAuth0User(ctx, primaryAuth0ID)
				if readErr != nil {
					return false, fmt.Errorf("verifying current email identity ownership: %w", readErr)
				}
				currentID := linkedEmailIdentityUserID(current, email)
				if currentID == "" {
					continue
				}
				for _, currentIdentity := range current.Identities {
					if currentIdentity.GetProvider() == "email" && currentIdentity.GetConnection() == "email" && currentIdentity.GetUserID() == currentID && !emailIdentityVerified(currentIdentity) {
						return false, linkedEmailUnverifiedError(ctx, primaryAuth0ID, email, currentID, "already_linked")
					}
				}
			}
			// Email is already linked somewhere. Even if it happens to be
			// to our primary user, abort: idempotency is satisfied either way.
			logger.With("auth0_user_id", primaryAuth0ID, "email", email, "other_user", u.GetID()).
				WarnContext(ctx, "email already linked as a secondary identity, aborting link")
			return true, nil
		}
	}
	return false, nil
}

// Email link dry-run outcomes reported by previewEmailLink.
const (
	// emailLinkPreviewSkip: not eligible (blocked primary, or the primary's own
	// email); a live run makes no call.
	emailLinkPreviewSkip = "skip"
	// emailLinkPreviewAlreadyLinked: linked to this user as a verified
	// identity, or linked to another user; a live run makes no write.
	emailLinkPreviewAlreadyLinked = "already_linked"
	// emailLinkPreviewCreate: no email-connection user exists; a live run
	// creates one and links it.
	emailLinkPreviewCreate = "create_and_link"
	// emailLinkPreviewAdopt: a verified, adoptable email-connection user
	// exists; a live run links it.
	emailLinkPreviewAdopt = "adopt_and_link"
	// emailLinkPreviewVerifyAdopt: an unverified, adoptable email-connection
	// user exists; a live run marks it verified and links it.
	emailLinkPreviewVerifyAdopt = "verify_adopt_and_link"
)

// previewEmailLink predicts what linkEmailIdentity would do for email, for a
// dry run, using only Management API reads. It runs the same eligibility and
// idempotency checks, then, in place of Create, looks up an existing
// email-connection user with the same adoption gate (findExistingEmailUser).
// It returns the action a live run would take, or the error a live run would
// return (errLinkedEmailUnverified, errEmailUserNotAdoptable or a read error),
// logged as a live run logs it. It assumes Create returns 409 exactly when an
// email-connection user exists for the address, and cannot predict the link
// response, so a live run can still report the identity unverified at
// stage=after_link.
func previewEmailLink(ctx context.Context, primaryUser *management.User, email string) (string, error) {
	if !emailLinkEligibility(ctx, primaryUser, email) {
		return emailLinkPreviewSkip, nil
	}
	linked, err := existingEmailLink(ctx, primaryUser, email)
	if err != nil {
		return "", err
	}
	if linked {
		return emailLinkPreviewAlreadyLinked, nil
	}
	existing, err := findExistingEmailUser(ctx, primaryUser.GetID(), email)
	switch {
	case err != nil:
		return "", err
	case existing == nil:
		return emailLinkPreviewCreate, nil
	case existing.GetEmailVerified():
		return emailLinkPreviewAdopt, nil
	default:
		return emailLinkPreviewVerifyAdopt, nil
	}
}

// linkEmailIdentity creates an email connection user in Auth0 and links it to the
// primary account. This is the two-step M2M flow: create secondary user (with
// email_verified=true), then link. The caller must pass the pre-fetched primary
// Auth0 user so that multiple link operations on the same user share a single
// Management API read.
//
// If Create reports that an email-connection user already exists for the
// address (409), adoptExistingEmailUser reads it afresh and links it only if it
// is an unclaimed stub (one email identity, not blocked, never logged in, not
// system_managed, matching email), marking it verified first when needed.
// Anything else is refused with errEmailUserNotAdoptable and no link call is
// made (lfx-self-serve-ops#1934).
//
// It is idempotent: if the email is already linked to this user as a verified
// identity, or is linked to another user, it returns (true, nil). If the
// primary's identities, the linked-email search or the link response show it
// linked to this user but unverified, it returns errLinkedEmailUnverified
// instead of success. A 409 from the link call is treated as already linked
// and returns (true, nil) without reading the identity; if that identity is
// unverified, the next run reports it from the identities check. Both
// sentinels are non-retryable: callers log them, and the live handler ACKs
// while the backfill counts the user as failed. The returned bool is false
// only for the no-op skip cases (blocked account, or email matching the
// primary account's own email) and on error.
func linkEmailIdentity(ctx context.Context, primaryUser *management.User, email string) (bool, error) {
	primaryAuth0ID := primaryUser.GetID()

	eligible := emailLinkEligibility(ctx, primaryUser, email)
	if !eligible {
		return false, nil
	}

	linked, err := existingEmailLink(ctx, primaryUser, email)
	if err != nil || linked {
		return linked, err
	}

	// Step 1: Create secondary user in the "email" connection with email_verified=true.
	secondaryUser := &management.User{
		Connection:    auth0.String("email"),
		Email:         auth0.String(email),
		EmailVerified: auth0.Bool(true),
	}
	// Create unmarshals the API response back into secondaryUser, populating user_id.
	err = auth0Users.Create(ctx, secondaryUser)
	if err != nil {
		// If the user already exists (409), adopt it only if it is safe to.
		var mgmtErr management.Error
		if !errors.As(err, &mgmtErr) || mgmtErr.Status() != http.StatusConflict {
			return false, fmt.Errorf("failed to create email user for %s: %w", email, err)
		}
		existing, adoptErr := adoptExistingEmailUser(ctx, primaryAuth0ID, email)
		if adoptErr != nil {
			return false, adoptErr
		}
		secondaryUser = existing
	}

	// Extract the secondary user ID (strip the "email|" prefix for the link call).
	secondaryID := secondaryUser.GetID()
	secondaryID = strings.TrimPrefix(secondaryID, "email|")

	// Step 2: Link the secondary user to the primary.
	identities, err := auth0Users.Link(ctx, primaryAuth0ID, &management.UserIdentityLink{
		Provider: auth0.String("email"),
		UserID:   auth0.String(secondaryID),
	})
	if err != nil {
		// 409 means already linked (idempotent). After the upstream Lucene
		// pre-check this should be rare — log it as a warning so we have
		// visibility into races between the pre-check and the link call.
		var mgmtErr management.Error
		if errors.As(err, &mgmtErr) && mgmtErr.Status() == http.StatusConflict {
			logger.With("auth0_user_id", primaryAuth0ID, "email", email).
				WarnContext(ctx, "email identity already linked (conflict on link call)")
			return true, nil
		}
		return false, fmt.Errorf("failed to link email %s to user %s: %w", email, primaryAuth0ID, err)
	}

	// Link returns the primary's identities. If the new identity is there but
	// not verified, the verified flag did not carry over to the link: report
	// it rather than leave an identity auth-service ignores. An empty response
	// cannot confirm either way and is treated as success.
	for i := range identities {
		identity := &identities[i]
		if identity.GetProvider() != "email" {
			continue
		}
		if profileEmail, _ := identity.GetProfileData()["email"].(string); !strings.EqualFold(profileEmail, email) {
			continue
		}
		if !emailIdentityVerified(identity) {
			return false, linkedEmailUnverifiedError(ctx, primaryAuth0ID, email, identity.GetUserID(), "after_link")
		}
	}

	logger.With("auth0_user_id", primaryAuth0ID, "email", email).
		InfoContext(ctx, "linked email identity to Auth0 user")
	return true, nil
}

// linkedEmailIdentityUserID returns the user ID of the "email" connection
// identity linked to primaryUser whose profile email equals email
// (case-insensitive), or "" when no such identity is linked. Identities from
// other providers or connections are never matched.
func linkedEmailIdentityUserID(primaryUser *management.User, email string) string {
	if primaryUser == nil {
		return ""
	}
	for _, identity := range primaryUser.Identities {
		if identity.GetProvider() != "email" || identity.GetConnection() != "email" {
			continue
		}
		if profileEmail, _ := identity.GetProfileData()["email"].(string); strings.EqualFold(profileEmail, email) {
			return identity.GetUserID()
		}
	}
	return ""
}

// safeWithdrawalError preserves retry classification without exposing Auth0
// response bodies (which can contain personal data) in withdrawal logs.
type safeWithdrawalError struct{ cause error }

func (e safeWithdrawalError) Error() string {
	var mgmtErr management.Error
	if errors.As(e.cause, &mgmtErr) {
		return fmt.Sprintf("Auth0 withdrawal request failed (status %d)", mgmtErr.Status())
	}
	return "Auth0 withdrawal request failed"
}

func (e safeWithdrawalError) Unwrap() error { return e.cause }

// unlinkEmailIdentity removes a linked email identity from the primary Auth0 account.
// It is idempotent: if the email is not linked, it returns nil. The caller must
// pass the pre-fetched primary Auth0 user to avoid a redundant Management API read.
func unlinkEmailIdentity(ctx context.Context, primaryUser *management.User, email string) error {
	primaryAuth0ID := primaryUser.GetID()

	secondaryUserID := linkedEmailIdentityUserID(primaryUser, email)
	if secondaryUserID == "" {
		// Expected for a redelivered withdrawal whose unlink already
		// succeeded, and for an address that was never linked (unverified,
		// or withdrawn before it was synced). Idempotent — return nil.
		logger.With("auth0_user_id", primaryAuth0ID).
			InfoContext(ctx, "email not linked to user, nothing to unlink")
		return nil
	}

	// Unlink the identity.
	_, err := auth0Users.Unlink(ctx, primaryAuth0ID, "email", secondaryUserID)
	if err != nil {
		// 404 means already unlinked (idempotent).
		var mgmtErr management.Error
		if errors.As(err, &mgmtErr) && mgmtErr.Status() == http.StatusNotFound {
			return nil
		}
		return safeWithdrawalError{err}
	}

	logger.With("auth0_user_id", primaryAuth0ID, "email_identity_id", secondaryUserID).
		InfoContext(ctx, "unlinked email identity from Auth0 user")
	return nil
}
