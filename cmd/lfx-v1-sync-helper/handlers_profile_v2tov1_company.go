// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

// v2-to-v1 profile company sync (lfx-self-serve#7282): maps the Auth0
// user_metadata "organization" (the company a user picks on LFX One's
// Personal information page) to the v1 user's account
// (salesforce.merged_user.accountid), which the public profile reads its
// company name and logo from.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"time"
)

// v1NoAccountSFID is the "Individual - No Account" placeholder account
// (one of v1IndividualPlaceholderAccountSFIDs). user-service uses it as its own
// no-account default, and the public profile hides any account whose name
// contains "Individual", so a cleared v2 company is written as this account.
const v1NoAccountSFID = "0014100001NrJWnAAN"

// v1CompanyPatchTimeout bounds the AccountID PATCH. v1HTTPClient has no
// client-level timeout, and the PATCH runs while profileSkillsStaleGuard's
// per-sfid lock is held (see v1SkillsCallTimeout).
const v1CompanyPatchTimeout = 20 * time.Second

// profileCompanySyncedKeyPrefix keys the fingerprint of the last v2 company
// synced to a v1 user (profileCompanySyncedKeyPrefix + v1 user sfid), a
// helper bookkeeping row in the mapping store.
const profileCompanySyncedKeyPrefix = "profile_company_synced."

// profileCompanyFingerprint identifies a v2 company by its organization
// (case-insensitive) and normalized organization_domain. Only the hash is
// stored.
func profileCompanyFingerprint(organization, domain string) string {
	sum := sha256.Sum256([]byte(strings.ToLower(organization) + "\x00" + normalizeDomain(domain)))
	return hex.EncodeToString(sum[:])
}

// v1CompanyOutcome is what v1CompanyTarget decided for the v1 account.
type v1CompanyOutcome int

const (
	// v1CompanyLeftUnchanged: unresolved or an error; the next profile save
	// tries again.
	v1CompanyLeftUnchanged v1CompanyOutcome = iota
	// v1CompanyInSync: the v1 account already reflects the v2 company.
	v1CompanyInSync
	// v1CompanyWrite: the v1 account must be set to the returned target.
	v1CompanyWrite
)

// resolveV1OrgIDFn is injectable for tests.
var resolveV1OrgIDFn = resolveV1OrgID

// syncV1CompanyFn is injectable for tests.
var syncV1CompanyFn = syncV1Company

// syncV1Company sets the v1 user's account to the company in metadata, the
// user's live Auth0 user_metadata.
//
//   - No "organization" key: the company is not managed here, nothing is done.
//   - An empty (trimmed) organization is a clear: the account becomes the
//     "Individual - No Account" placeholder (v1NoAccountSFID), unless the user
//     has no account or already has a placeholder (AC-2).
//   - Otherwise, when the current account already is this company (same name,
//     trimmed and case-insensitive, or a website or primary domain matching
//     organization_domain), nothing is done. Else the company is resolved with
//     resolveV1OrgID, the committee member org resolution: a B2C account
//     domain search, then an Organization Service create when none matches,
//     then a search for the account a create conflict names (AC-1).
//
// A company that cannot be resolved (no organization_domain, no match, a
// rejected create, a search error) leaves the v1 account unchanged and is
// logged: it never falls back to the placeholder, which would hide the
// company the user had. An organization without organization_domain (such as
// one the v1->Auth0 sync wrote) never resolves, because resolveV1OrgID neither
// searches nor creates without a website.
//
// The account is written with its own PATCH, separate from the top-level
// profile PATCH: user-service rejects a whole PATCH whose AccountID is not an
// existing 18-char account, which must not block job title, bio and the other
// fields (AC-3). user-service records our client identity in
// lastmodifiedbyid, so the WAL echo of this write is dropped by
// shouldSkipSync and does not replace the user's company name with the v1
// account name. A later v1-originated edit of the row still syncs the account
// name to Auth0 when lookupV1Org returns the account (the v1->Auth0 direction
// is unchanged; it writes nothing for a placeholder or another record type).
//
// Every profile save carries the full metadata, including an organization
// the user did not change, and the v1->Auth0 sync does not write every v1
// account change back to Auth0 (a placeholder, or an account lookupV1Org does
// not return). So the company is synced only when it changed in v2: the
// fingerprint of the last company synced (written to v1, or found to match
// the v1 account already) is kept in the mapping store under
// profileCompanySyncedKeyPrefix, and an unchanged company leaves the v1
// account as it is. Without this, a later v1-side change would be reverted by
// the next unrelated LFX One save. A store read error skips the sync.
//
// Nothing is retried: the subscription has no redelivery, so a failure is
// logged and the user's next profile save tries again.
func syncV1Company(ctx context.Context, log *slog.Logger, sfid string, metadata map[string]any) {
	rawOrganization, ok := metadata["organization"]
	if !ok {
		return
	}
	log = log.With("sfid", sfid)
	organization, ok := rawOrganization.(string)
	if !ok {
		log.WarnContext(ctx, "organization field present but not a string, skipping v1 company sync")
		return
	}
	organization = strings.TrimSpace(organization)
	domain, _ := metadata["organization_domain"].(string)
	domain = strings.TrimSpace(domain)
	log = log.With("organization", organization, "organization_domain", domain)

	syncedKey := profileCompanySyncedKeyPrefix + sfid
	fingerprint := profileCompanyFingerprint(organization, domain)
	entry, err := mappingStore.Get(ctx, syncedKey)
	switch {
	case err == nil && string(entry.Value) == fingerprint:
		log.DebugContext(ctx, "v2 company unchanged since the last sync, v1 account left as is")
		return
	case err != nil && !errors.Is(err, ErrKeyNotFound):
		log.With(errKey, err).ErrorContext(ctx, "failed to read the last synced v2 company, skipping v1 company sync")
		return
	}

	storedAccountID, err := lookupV1UserAccountIDFn(ctx, sfid)
	if err != nil {
		log.With(errKey, err).ErrorContext(ctx, "failed to read v1 user account, skipping v1 company sync")
		return
	}
	current := normalizeAccountSFID(storedAccountID)
	log = log.With("current_account_sfid", current)

	target, outcome := v1CompanyTarget(ctx, log, current, organization, domain)
	switch outcome {
	case v1CompanyLeftUnchanged:
		return
	case v1CompanyInSync:
		recordSyncedV1Company(ctx, log, syncedKey, fingerprint)
		return
	}

	patchCtx, cancel := context.WithTimeout(ctx, v1CompanyPatchTimeout)
	defer cancel()
	if err := patchV1User(patchCtx, sfid, map[string]any{"AccountID": target}); err != nil {
		log.With(errKey, err, "account_sfid", target).ErrorContext(ctx, "failed to patch v1 user account, v1 account left unchanged")
		return
	}
	log.With("account_sfid", target).InfoContext(ctx, "synced v2 company to v1 account")
	recordSyncedV1Company(ctx, log, syncedKey, fingerprint)
}

// recordSyncedV1Company stores the fingerprint of the company now reflected
// in v1. A failed write is logged; the next save then checks the company
// against v1 again.
func recordSyncedV1Company(ctx context.Context, log *slog.Logger, key, fingerprint string) {
	if _, err := mappingStore.Put(ctx, key, []byte(fingerprint)); err != nil {
		log.With(errKey, err).WarnContext(ctx, "failed to record the synced v2 company, the next profile save re-checks it")
	}
}

// v1CompanyTarget returns the account SFID to write for the v2 company with
// v1CompanyWrite, v1CompanyInSync when the v1 account already reflects it, or
// v1CompanyLeftUnchanged when it is unresolved or an error occurred (each
// logged here). current is the user's normalized account SFID.
func v1CompanyTarget(ctx context.Context, log *slog.Logger, current, organization, domain string) (string, v1CompanyOutcome) {
	if organization == "" {
		if current == "" || isIndividualPlaceholderAccount(current) {
			return "", v1CompanyInSync
		}
		return v1NoAccountSFID, v1CompanyWrite
	}

	// A user with no account or a placeholder has no company to compare.
	if current != "" && !isIndividualPlaceholderAccount(current) {
		same, err := v1AccountIsCompany(ctx, current, organization, domain)
		if err != nil {
			log.With(errKey, err).ErrorContext(ctx, "failed to read current v1 account, skipping v1 company sync")
			return "", v1CompanyLeftUnchanged
		}
		if same {
			return "", v1CompanyInSync
		}
	}

	resolveCtx, cancel := orgResolutionContext(ctx)
	resolved, err := resolveV1OrgIDFn(resolveCtx, organization, domain)
	cancel()
	switch {
	case errors.Is(err, errV1OrgCreateConflict):
		log.With(errKey, err).WarnContext(ctx, "v1 organization create conflicts with an existing org that the website and name search did not find, v1 account left unchanged")
		return "", v1CompanyLeftUnchanged
	case errors.Is(err, errV1OrgSearchFailed):
		log.With(errKey, err).ErrorContext(ctx, "v1 organization search failed, v1 account left unchanged")
		return "", v1CompanyLeftUnchanged
	case errors.Is(err, errV1OrgCreateFailed):
		log.With(errKey, err).ErrorContext(ctx, "v1 organization create failed, v1 account left unchanged")
		return "", v1CompanyLeftUnchanged
	case err != nil:
		log.With(errKey, err).ErrorContext(ctx, "v1 organization resolution failed, v1 account left unchanged")
		return "", v1CompanyLeftUnchanged
	}

	target := normalizeAccountSFID(resolved)
	switch {
	case target == "":
		log.WarnContext(ctx, "v2 company did not resolve to a v1 account (no organization_domain or no match), v1 account left unchanged")
		return "", v1CompanyLeftUnchanged
	case target == current:
		return "", v1CompanyInSync
	case isIndividualPlaceholderAccount(target):
		log.With("account_sfid", target).WarnContext(ctx, "v2 company resolved to an individual placeholder account, v1 account left unchanged")
		return "", v1CompanyLeftUnchanged
	case len(target) != 18:
		log.With("account_sfid", target).WarnContext(ctx, "v2 company resolved to an account id that is not 18 characters, v1 account left unchanged")
		return "", v1CompanyLeftUnchanged
	}
	return target, v1CompanyWrite
}

// v1AccountIsCompany reports whether the live v1 account accountSFID already
// is the v2 company. It is when its website or primary domain matches
// organization_domain (accountMatchesPrimaryDomain), on any record type; or
// when it is an account lookupV1Org returns (a Company or Project Account)
// whose name equals organization (trimmed, case-insensitive). This keeps a
// save from searching for a company the account already is, and from
// switching the user to another account that shares its primary domain. A
// domain alias alone does not count: alias lists roll subsidiary domains up
// onto parent accounts, so a user moving from a parent to its subsidiary
// would otherwise keep the parent, and the recorded fingerprint would stop
// later saves from retrying. An alias-only match goes through resolveV1OrgID,
// whose search ranks primary-domain matches first; when it returns the
// current account nothing is written. A missing or soft-deleted account is
// not the company; a database error is returned.
func v1AccountIsCompany(ctx context.Context, accountSFID, organization, domain string) (bool, error) {
	row, err := lookupB2CAccountBySFIDFn(ctx, accountSFID)
	if err != nil {
		return false, err
	}
	if row == nil || row.IsDeleted.Bool {
		return false, nil
	}
	if wantDomain := normalizeDomain(domain); wantDomain != "" && accountMatchesPrimaryDomain(row, wantDomain) {
		return true, nil
	}
	return row.IsDeleted.Valid && slices.Contains(v1OrgServiceRecordTypeIDs, row.RecordTypeID.String) &&
		strings.EqualFold(strings.TrimSpace(row.Name.String), organization), nil
}
