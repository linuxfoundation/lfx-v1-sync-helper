// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
)

// Identity email handlers. Each handler re-reads
// the user's current v2 state from the auth service before writing, and then
// writes only what v1 is missing. A late, replayed or out-of-order event
// therefore converges to the current v2 state instead of reapplying an old
// change, and a replay of an applied event writes nothing.

// identityEmailData is the data of email_added and email_removed.
type identityEmailData struct {
	Email string `json:"email"`
}

// identityEmailChangeData is the data of primary_email_changed and
// meeting_email_changed.
type identityEmailChangeData struct {
	OldEmail string `json:"old_email"`
	NewEmail string `json:"new_email"`
}

// identityHandlerLog returns the logger for one identity handler run. It
// never carries an email address.
func identityHandlerLog(evt identityEvent, handler string) *slog.Logger {
	return logger.With("handler", handler, "user", redactIdentitySub(evt.User.Sub))
}

// decodeIdentityEmail decodes the data of an event that names one address.
func decodeIdentityEmail(evt identityEvent) (string, error) {
	var data identityEmailData
	if err := json.Unmarshal(evt.Data, &data); err != nil {
		return "", fmt.Errorf("%w: %v", errIdentityMalformed, err)
	}
	email := strings.TrimSpace(data.Email)
	if email == "" {
		return "", fmt.Errorf("%w: data.email is required", errIdentityMalformed)
	}
	return email, nil
}

// resolveIdentityV1User returns the v1 SFID of the event's user. ok is false
// when the username has no v1 user: the event is ACKed with a warning.
func resolveIdentityV1User(ctx context.Context, evt identityEvent, log *slog.Logger) (sfid string, ok bool, err error) {
	sfid, err = resolveV1UserSFIDByUsernameFn(ctx, evt.User.Username)
	if err != nil {
		// The username lookup only fails on a v1 database error, which is
		// retried (bounded) like any other transient failure.
		return "", false, fmt.Errorf("resolve v1 user: %w", err)
	}
	if sfid == "" {
		log.WarnContext(ctx, "identity event user has no v1 user, skipping")
		return "", false, nil
	}
	return sfid, true, nil
}

// readIdentityV2Account reads the user's current v2 emails. ok is false when
// the account no longer exists in v2: the event is stale and is ACKed.
func readIdentityV2Account(ctx context.Context, evt identityEvent, log *slog.Logger) (account v2Account, ok bool, err error) {
	account, err = readV2UserAccount(ctx, evt.User.Sub)
	if errors.Is(err, errAuthServiceUserNotFound) {
		log.InfoContext(ctx, "identity event user no longer exists in v2, skipping as stale")
		return v2Account{}, false, nil
	}
	if err != nil {
		return v2Account{}, false, fmt.Errorf("read v2 account: %w", err)
	}
	return account, true, nil
}

// readIdentityV1Emails reads the user's v1 email rows. ok is false when the v1
// user is gone (404): the event is ACKed with a warning.
func readIdentityV1Emails(ctx context.Context, sfid string, log *slog.Logger) (emails []v1UserEmail, ok bool, err error) {
	emails, err = getV1UserEmails(ctx, sfid)
	if errors.Is(err, errV1UserServiceNotFound) {
		log.WarnContext(ctx, "v1 user not found in user-service, skipping")
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("read v1 emails: %w", err)
	}
	return emails, true, nil
}

// findV1Email returns the v1 row for an address, compared case-insensitively.
func findV1Email(emails []v1UserEmail, address string) *v1UserEmail {
	for i := range emails {
		if strings.EqualFold(strings.TrimSpace(emails[i].EmailAddress), address) {
			return &emails[i]
		}
	}
	return nil
}

// processEmailAdded applies lfx-events.identity.email_added: the address is
// made an active, verified v1 row (inserted, or reactivated if inactive).
// It is stale, and nothing is written, when v2 no longer holds the address
// as verified (for example a remove that was applied while this handler
// was paused). Before returning or adding, restore v2's verified primary
// whenever v1 differs, including missing or multiple primary rows left by
// an interrupted bootstrap. Without a verified v2 primary, a roster with
// zero or multiple primaries retries without a bulk write, which user-service
// would reject with a 400.
func processEmailAdded(ctx context.Context, evt identityEvent) error {
	log := identityHandlerLog(evt, "email_added")
	email, err := decodeIdentityEmail(evt)
	if err != nil {
		return err
	}
	sfid, ok, err := resolveIdentityV1User(ctx, evt, log)
	if err != nil || !ok {
		return err
	}
	log = log.With("sfid", sfid)

	account, ok, err := readIdentityV2Account(ctx, evt, log)
	if err != nil || !ok {
		return err
	}
	if _, verified := account.Verified[strings.ToLower(email)]; !verified {
		log.InfoContext(ctx, "added address is no longer verified in v2, skipping as stale")
		return nil
	}

	emails, ok, err := readIdentityV1Emails(ctx, sfid, log)
	if err != nil || !ok {
		return err
	}
	v2Primary := account.Verified[account.Primary]
	primaryRow := findV1Email(emails, v2Primary)
	if v2Primary == "" && countV1Primaries(emails) != 1 {
		return fmt.Errorf("%w: v1 does not have exactly one primary and v2 has no verified primary", errIdentityRetryLater)
	}
	if v2Primary != "" && (countV1Primaries(emails) != 1 || primaryRow == nil || !primaryRow.IsPrimary || !primaryRow.Active || !primaryRow.IsVerified) {
		primaryRow, _, err = convergeV1Primary(ctx, sfid, emails, v2Primary, account, log)
		if err != nil {
			return fmt.Errorf("restore the v1 primary before addition: %w", err)
		}
		if primaryRow == nil || strings.EqualFold(email, v2Primary) {
			return nil
		}
	}
	address := email
	if row := findV1Email(emails, email); row != nil {
		if row.Active && row.IsVerified {
			log.DebugContext(ctx, "v1 already has the added address, nothing to write")
			return nil
		}
		address = row.EmailAddress
	}
	if err := patchV1UserEmails(ctx, sfid, []v1EmailPatch{{
		EmailAddress: address,
		Active:       boolPtr(true),
		IsVerified:   boolPtr(true),
	}}); err != nil {
		return fmt.Errorf("write added address to v1: %w", err)
	}
	log.InfoContext(ctx, "added address written to v1")
	return nil
}

// processEmailRemoved applies lfx-events.identity.email_removed: the v1 row
// is deactivated (Active false). It is stale when v2 holds the address as
// verified again. Before deactivation, v1's primary is converged to v2's
// current verified primary when available, even if a failed earlier attempt
// already demoted the removed row. This does not wait for a separate
// primary_email_changed event. If the removed row is still primary and v2
// has no verified primary to move to, the event is retried later.
func processEmailRemoved(ctx context.Context, evt identityEvent) error {
	log := identityHandlerLog(evt, "email_removed")
	email, err := decodeIdentityEmail(evt)
	if err != nil {
		return err
	}
	sfid, ok, err := resolveIdentityV1User(ctx, evt, log)
	if err != nil || !ok {
		return err
	}
	log = log.With("sfid", sfid)

	account, ok, err := readIdentityV2Account(ctx, evt, log)
	if err != nil || !ok {
		return err
	}
	if _, verified := account.Verified[strings.ToLower(email)]; verified {
		log.InfoContext(ctx, "removed address is verified in v2 again, skipping as stale")
		return nil
	}

	emails, ok, err := readIdentityV1Emails(ctx, sfid, log)
	if err != nil || !ok {
		return err
	}
	row := findV1Email(emails, email)
	if row == nil || !row.Active {
		log.DebugContext(ctx, "v1 has no active row for the removed address, nothing to write")
		return nil
	}
	v2Primary := account.Verified[account.Primary]
	primaryRow := findV1Email(emails, v2Primary)
	if row.IsPrimary || (v2Primary != "" && (primaryRow == nil || !primaryRow.IsPrimary || !primaryRow.Active || !primaryRow.IsVerified || countV1Primaries(emails) != 1)) {
		// A retry must finish the whole primary move, not just demote this row.
		if v2Primary == "" {
			return fmt.Errorf("%w: removed address is still primary in v1 and v2 has no verified primary", errIdentityRetryLater)
		}
		primaryRow, demoted, err := convergeV1Primary(ctx, sfid, emails, v2Primary, account, log)
		if err != nil {
			return fmt.Errorf("move the v1 primary before removal: %w", err)
		}
		if primaryRow == nil {
			return nil
		}
		log.With("email_sfid", primaryRow.ID, "demoted", demoted).InfoContext(ctx, "v1 primary moved to the v2 primary before removal")
	}
	if err := patchV1UserEmailBySFID(ctx, sfid, row.ID, v1EmailPatch{
		EmailAddress: row.EmailAddress,
		Active:       boolPtr(false),
	}); err != nil {
		return fmt.Errorf("deactivate removed address in v1: %w", err)
	}
	log.With("email_sfid", row.ID).InfoContext(ctx, "removed address deactivated in v1")
	return nil
}

// processPrimaryEmailChanged applies lfx-events.identity.primary_email_changed.
// It is stale when v2's primary is no longer new_email, or when v2 does not
// hold new_email as verified: the steps below mark the v1 row verified, so an
// unverified v2 primary is never written. The v1 user-service
// has no route that moves the primary in one write (PATCH /emails keeps every
// stored primary flag), so v1 is converged in steps:
//  1. insert new_email as an active, verified row if v1 has none. v1
//     rejects that insert unless the result holds exactly one primary, so
//     extra primary rows are first demoted by their SFID down to one, and
//     with no primary, an existing active row verified in v2 is promoted first;
//  2. promote the new row (IsPrimary, Active and IsVerified true) by its SFID;
//  3. demote every other primary row by its SFID. The old address stays active.
//
// A failure between steps can leave two primaries for a moment; the retry
// re-reads v1 and finishes, so v1 ends with exactly one primary. When v1
// already has exactly that primary, nothing is written.
func processPrimaryEmailChanged(ctx context.Context, evt identityEvent) error {
	log := identityHandlerLog(evt, "primary_email_changed")
	var data identityEmailChangeData
	if err := json.Unmarshal(evt.Data, &data); err != nil {
		return fmt.Errorf("%w: %v", errIdentityMalformed, err)
	}
	newEmail := strings.TrimSpace(data.NewEmail)
	if newEmail == "" {
		return fmt.Errorf("%w: data.new_email is required", errIdentityMalformed)
	}
	sfid, ok, err := resolveIdentityV1User(ctx, evt, log)
	if err != nil || !ok {
		return err
	}
	log = log.With("sfid", sfid)

	account, ok, err := readIdentityV2Account(ctx, evt, log)
	if err != nil || !ok {
		return err
	}
	newKey := strings.ToLower(newEmail)
	if account.Primary != newKey {
		log.InfoContext(ctx, "v2 primary is no longer the new address, skipping as stale")
		return nil
	}
	if _, verified := account.Verified[newKey]; !verified {
		log.InfoContext(ctx, "new primary address is not verified in v2, skipping as stale")
		return nil
	}

	emails, ok, err := readIdentityV1Emails(ctx, sfid, log)
	if err != nil || !ok {
		return err
	}
	newRow := findV1Email(emails, newEmail)
	if newRow != nil && newRow.IsPrimary && newRow.Active && newRow.IsVerified && countV1Primaries(emails) == 1 {
		log.DebugContext(ctx, "v1 already has the new primary, nothing to write")
		return nil
	}

	newRow, demoted, err := convergeV1Primary(ctx, sfid, emails, newEmail, account, log)
	if err != nil || newRow == nil {
		return err
	}
	log.With("email_sfid", newRow.ID, "demoted", demoted).InfoContext(ctx, "primary address changed in v1")
	return nil
}

// convergeV1Primary makes address the only primary v1 row, given the user's
// current v1 rows (emails), in the steps processPrimaryEmailChanged describes:
// insert the address if missing, promote it by its SFID, then demote every
// other primary row by its SFID. It returns the primary row and the number of
// rows demoted. A nil row with a nil error means the v1 user is gone (404,
// already logged): the caller ACKs the event.
func convergeV1Primary(ctx context.Context, sfid string, emails []v1UserEmail, address string, account v2Account, log *slog.Logger) (*v1UserEmail, int, error) {
	newRow := findV1Email(emails, address)

	// Step 1: insert the address. PATCH /emails overwrites the primary flag
	// even for unknown addresses, so the stored roster must have one primary.
	if newRow == nil {
		switch primaries := countV1Primaries(emails); {
		case primaries == 0:
			var bootstrap *v1UserEmail
			for i := range emails {
				row := &emails[i]
				_, verified := account.Verified[strings.ToLower(strings.TrimSpace(row.EmailAddress))]
				if row.ID != "" && row.Active && row.IsVerified && verified {
					bootstrap = row
					break
				}
			}
			if bootstrap == nil {
				return nil, 0, fmt.Errorf("%w: no safe existing row to bootstrap the v1 primary; manual repair required", errIdentityRetryLater)
			}
			if err := patchV1UserEmailBySFID(ctx, sfid, bootstrap.ID, v1EmailPatch{
				EmailAddress: bootstrap.EmailAddress,
				IsPrimary:    boolPtr(true),
			}); err != nil {
				return nil, 0, fmt.Errorf("bootstrap the v1 primary: %w", err)
			}
		case primaries > 1:
			// An earlier change stopped between promote and demote. Keep one
			// primary until the address is promoted, and demote the rest.
			if err := demoteExtraV1Primaries(ctx, sfid, emails); err != nil {
				return nil, 0, err
			}
		}
		if err := patchV1UserEmails(ctx, sfid, []v1EmailPatch{{
			EmailAddress: address,
			Active:       boolPtr(true),
			IsVerified:   boolPtr(true),
		}}); err != nil {
			return nil, 0, fmt.Errorf("insert new primary address in v1: %w", err)
		}
		var ok bool
		var err error
		emails, ok, err = readIdentityV1Emails(ctx, sfid, log)
		if err != nil || !ok {
			return nil, 0, err
		}
		if newRow = findV1Email(emails, address); newRow == nil {
			return nil, 0, errors.New("new primary address not found in v1 after insert")
		}
	}

	// Step 2: promote the new row.
	if !newRow.IsPrimary || !newRow.Active || !newRow.IsVerified {
		if err := patchV1UserEmailBySFID(ctx, sfid, newRow.ID, v1EmailPatch{
			EmailAddress: newRow.EmailAddress,
			IsPrimary:    boolPtr(true),
			Active:       boolPtr(true),
			IsVerified:   boolPtr(true),
		}); err != nil {
			return nil, 0, fmt.Errorf("promote new primary address in v1: %w", err)
		}
	}

	// Step 3: demote every other primary row.
	demoted := 0
	for i := range emails {
		row := &emails[i]
		if row.ID == newRow.ID || !row.IsPrimary {
			continue
		}
		if err := patchV1UserEmailBySFID(ctx, sfid, row.ID, v1EmailPatch{
			EmailAddress: row.EmailAddress,
			IsPrimary:    boolPtr(false),
		}); err != nil {
			return nil, 0, fmt.Errorf("demote previous primary address in v1: %w", err)
		}
		demoted++
	}
	return newRow, demoted, nil
}

// demoteExtraV1Primaries demotes, by SFID, every primary row after the first,
// so v1 holds exactly one primary and accepts a PATCH /emails insert.
func demoteExtraV1Primaries(ctx context.Context, sfid string, emails []v1UserEmail) error {
	kept := false
	for i := range emails {
		row := &emails[i]
		if !row.IsPrimary {
			continue
		}
		if !kept {
			kept = true
			continue
		}
		if err := patchV1UserEmailBySFID(ctx, sfid, row.ID, v1EmailPatch{
			EmailAddress: row.EmailAddress,
			IsPrimary:    boolPtr(false),
		}); err != nil {
			return fmt.Errorf("demote extra primary address in v1 before insert: %w", err)
		}
	}
	return nil
}

// countV1Primaries counts the rows flagged primary.
func countV1Primaries(emails []v1UserEmail) int {
	n := 0
	for _, e := range emails {
		if e.IsPrimary {
			n++
		}
	}
	return n
}
