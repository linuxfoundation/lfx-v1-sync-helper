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
//     trimmed and case-insensitive, or a website, primary domain or domain
//     alias matching organization_domain, as the domain search matches),
//     nothing is done. Else the company is resolved with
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
// name to Auth0 (the v1->Auth0 direction is unchanged).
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

	storedAccountID, err := lookupV1UserAccountIDFn(ctx, sfid)
	if err != nil {
		log.With(errKey, err).ErrorContext(ctx, "failed to read v1 user account, skipping v1 company sync")
		return
	}
	current := normalizeAccountSFID(storedAccountID)
	log = log.With("current_account_sfid", current)

	target, ok := v1CompanyTarget(ctx, log, current, organization, domain)
	if !ok {
		return
	}

	patchCtx, cancel := context.WithTimeout(ctx, v1CompanyPatchTimeout)
	defer cancel()
	if err := patchV1User(patchCtx, sfid, map[string]any{"AccountID": target}); err != nil {
		log.With(errKey, err, "account_sfid", target).ErrorContext(ctx, "failed to patch v1 user account, v1 account left unchanged")
		return
	}
	log.With("account_sfid", target).InfoContext(ctx, "synced v2 company to v1 account")
}

// v1CompanyTarget returns the account SFID to write for the v2 company, and
// false when the v1 account must be left as it is (already this company,
// unresolved, or an error, each logged here). current is the user's
// normalized account SFID.
func v1CompanyTarget(ctx context.Context, log *slog.Logger, current, organization, domain string) (string, bool) {
	if organization == "" {
		if current == "" || isIndividualPlaceholderAccount(current) {
			return "", false
		}
		return v1NoAccountSFID, true
	}

	// A user with no account or a placeholder has no company to compare.
	if current != "" && !isIndividualPlaceholderAccount(current) {
		same, err := v1AccountIsCompany(ctx, current, organization, domain)
		if err != nil {
			log.With(errKey, err).ErrorContext(ctx, "failed to read current v1 account, skipping v1 company sync")
			return "", false
		}
		if same {
			return "", false
		}
	}

	resolveCtx, cancel := orgResolutionContext(ctx)
	resolved, err := resolveV1OrgIDFn(resolveCtx, organization, domain)
	cancel()
	switch {
	case errors.Is(err, errV1OrgCreateConflict):
		log.With(errKey, err).WarnContext(ctx, "v1 organization create conflicts with an existing org that the website and name search did not find, v1 account left unchanged")
		return "", false
	case errors.Is(err, errV1OrgSearchFailed):
		log.With(errKey, err).ErrorContext(ctx, "v1 organization search failed, v1 account left unchanged")
		return "", false
	case errors.Is(err, errV1OrgCreateFailed):
		log.With(errKey, err).ErrorContext(ctx, "v1 organization create failed, v1 account left unchanged")
		return "", false
	case err != nil:
		log.With(errKey, err).ErrorContext(ctx, "v1 organization resolution failed, v1 account left unchanged")
		return "", false
	}

	target := normalizeAccountSFID(resolved)
	switch {
	case target == "":
		log.WarnContext(ctx, "v2 company did not resolve to a v1 account (no organization_domain or no match), v1 account left unchanged")
		return "", false
	case target == current:
		return "", false
	case isIndividualPlaceholderAccount(target):
		log.With("account_sfid", target).WarnContext(ctx, "v2 company resolved to an individual placeholder account, v1 account left unchanged")
		return "", false
	case len(target) != 18:
		log.With("account_sfid", target).WarnContext(ctx, "v2 company resolved to an account id that is not 18 characters, v1 account left unchanged")
		return "", false
	}
	return target, true
}

// v1AccountIsCompany reports whether the live v1 account accountSFID already
// is the v2 company. It is when its website, primary domain or a domain alias
// matches organization_domain (accountMatchesDomain), the rule the domain
// search in resolveV1OrgID matches candidates by, on any record type; or when
// it is an account lookupV1Org returns (a Company or Project Account) whose
// name equals organization (trimmed, case-insensitive). This keeps a profile
// save that did not change the company from searching for it again, and from
// switching the user to another account the search ranks first for the same
// domain. A missing or soft-deleted account is not the company; a database
// error is returned.
func v1AccountIsCompany(ctx context.Context, accountSFID, organization, domain string) (bool, error) {
	row, err := lookupB2CAccountBySFIDFn(ctx, accountSFID)
	if err != nil {
		return false, err
	}
	if row == nil || row.IsDeleted.Bool {
		return false, nil
	}
	if wantDomain := normalizeDomain(domain); wantDomain != "" && accountMatchesDomain(row, wantDomain) {
		return true, nil
	}
	return row.IsDeleted.Valid && slices.Contains(v1OrgServiceRecordTypeIDs, row.RecordTypeID.String) &&
		strings.EqualFold(strings.TrimSpace(row.Name.String), organization), nil
}
