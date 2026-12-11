// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

// One-shot migration of the v1 meeting-invitation e-mail preference into the
// Auth0 profile (linuxfoundation/lfx-self-serve-ops#2368):
//
//   --migrate-meeting-email-file <path> --meeting-email-report <path> [--dry-run]
//
// For each username in the file, the user's newest v1 preference of type
// meeting is copied to Auth0 user_metadata.meeting_email as a lower-cased bare
// address, when that address is active in v1 and verified on the Auth0
// account. The v2 store of the preference (#2128) lives on the Auth0 user. The
// auth-service user replica (#2278) emits no events for a user its silent
// backfill loads for the first time, but once it holds a user, a write made
// here is an Auth0 update that adds meeting_email and emits a
// meeting_email_changed event. So finish every live run (re-runs included) in
// each environment before the replica is enabled there.
//
// Actionable skips are written to a new 0600 CSV report for Support. Log lines
// carry the username, the outcome and the Auth0 user ID, never an address.
//
// Everything lives in this file so it can be removed as one unit once every
// environment has run it.

import (
	"context"
	"database/sql"
	"encoding/csv"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"

	"github.com/auth0/go-auth0/management"
)

// meetingEmailOutcome is the per-user result of the migration. It is also the
// "reason" column of the report.
type meetingEmailOutcome string

const (
	// meetingEmailNoPreference: no v1 preference of type meeting, or a blank address (R1).
	meetingEmailNoPreference meetingEmailOutcome = "no_meeting_preference"
	// meetingEmailInactiveInV1: the preferred address is inactive in v1 (R2).
	meetingEmailInactiveInV1 meetingEmailOutcome = "inactive_in_v1"
	// meetingEmailUnverified: the address is not a verified address of the Auth0 account (R3).
	meetingEmailUnverified meetingEmailOutcome = "unverified_in_auth0"
	// meetingEmailDiffers: Auth0 already holds another non-empty value, which is left alone.
	meetingEmailDiffers meetingEmailOutcome = "differs_in_auth0"
	// meetingEmailAlreadySet: Auth0 already holds the address (R4 skip).
	meetingEmailAlreadySet meetingEmailOutcome = "already_set"
	// meetingEmailWouldWrite: a write is needed; a dry run stops here.
	meetingEmailWouldWrite meetingEmailOutcome = "would_write"
	// meetingEmailWritten: user_metadata.meeting_email was written (R4).
	meetingEmailWritten meetingEmailOutcome = "written"
	// meetingEmailV1UserNotFound: no live v1 user holds the username.
	meetingEmailV1UserNotFound meetingEmailOutcome = "v1_user_not_found"
	// meetingEmailV1UserAmbiguous: more than one live v1 user holds the username.
	meetingEmailV1UserAmbiguous meetingEmailOutcome = "v1_user_ambiguous"
	// meetingEmailAuth0UserNotFound: the Auth0 Management API returned 404.
	meetingEmailAuth0UserNotFound meetingEmailOutcome = "auth0_user_not_found"
)

// meetingEmailOutcomes lists every outcome in summary-log order.
var meetingEmailOutcomes = []meetingEmailOutcome{
	meetingEmailWritten,
	meetingEmailWouldWrite,
	meetingEmailAlreadySet,
	meetingEmailNoPreference,
	meetingEmailInactiveInV1,
	meetingEmailUnverified,
	meetingEmailDiffers,
	meetingEmailV1UserNotFound,
	meetingEmailV1UserAmbiguous,
	meetingEmailAuth0UserNotFound,
}

// reportable reports whether the outcome needs Support's attention and so
// gets a row in the CSV report. The other outcomes are summary counts only.
func (o meetingEmailOutcome) reportable() bool {
	switch o {
	case meetingEmailUnverified, meetingEmailDiffers, meetingEmailV1UserNotFound,
		meetingEmailV1UserAmbiguous, meetingEmailAuth0UserNotFound:
		return true
	default:
		return false
	}
}

// meetingEmailPreference is a user's newest v1 e-mail preference of type
// meeting, with the liveness columns of the joined alternate_email__c row.
type meetingEmailPreference struct {
	Address   sql.NullString
	IsActive  sql.NullBool
	IsDeleted sql.NullBool
}

// dbGetMeetingEmailPreference reads a v1 user's newest e-mail preference of
// type meeting. It selects the same row as dbGetMeetingEmailForUser and also
// returns ae.active__c and ae.isdeleted, so the migration can skip an
// inactive address. found is false when the user has no such preference.
func dbGetMeetingEmailPreference(ctx context.Context, userSfid string) (meetingEmailPreference, bool, error) {
	var pref meetingEmailPreference
	qCtx, cancel := withQueryTimeout(ctx)
	defer cancel()
	err := v1DB.NewRaw(`
SELECT ae.alternate_email_address__c, ae.active__c, ae.isdeleted
FROM platform.user_email_preference AS uep
JOIN salesforce.alternate_email__c AS ae ON ae.sfid = uep.emailid
WHERE uep.userid = ? AND LOWER(uep.type) = 'meeting'
ORDER BY uep.createddate DESC, uep.id DESC
LIMIT 1`, userSfid).Scan(qCtx, &pref.Address, &pref.IsActive, &pref.IsDeleted)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return meetingEmailPreference{}, false, nil
		}
		return meetingEmailPreference{}, false, fmt.Errorf("failed to query meeting email preference: %w", err)
	}
	return pref, true, nil
}

// getMeetingEmailPreferenceFn is injectable for tests.
var getMeetingEmailPreferenceFn = dbGetMeetingEmailPreference

// lookupMeetingEmailUserRowFn reads the resolved v1 user's merged_user row for
// its stored username. Injectable for tests.
var lookupMeetingEmailUserRowFn = dbLookupMergedUserRowBySFID

// auth0EmailConnection is the Auth0 connection of linked passwordless e-mail
// identities.
const auth0EmailConnection = "email"

// verifiedAuth0Emails returns the verified addresses of an Auth0 account,
// keyed by lower-case address and mapped to the address as stored: the
// top-level email when email_verified is true, plus the profileData.email of
// every identity on the "email" connection whose profileData.email_verified
// is true. It mirrors snapshot.verifiedEmails of the auth-service user
// replica (lfx-v2-auth-service#132, internal/service/userreplica/snapshot.go),
// including its trimming, so the migration writes only values the replica
// accepts.
func verifiedAuth0Emails(u *management.User) map[string]string {
	emails := map[string]string{}
	if u == nil {
		return emails
	}
	if email := strings.TrimSpace(u.GetEmail()); u.GetEmailVerified() && email != "" {
		emails[strings.ToLower(email)] = email
	}
	for _, identity := range u.Identities {
		if identity == nil || identity.GetConnection() != auth0EmailConnection {
			continue
		}
		data := identity.GetProfileData()
		verified, _ := data["email_verified"].(bool)
		email, _ := data["email"].(string)
		email = strings.TrimSpace(email)
		if verified && email != "" {
			emails[strings.ToLower(email)] = email
		}
	}
	return emails
}

// v1MeetingEmailSkip applies the v1-only rules: no preference or a blank
// address (R1), and an inactive address (R2). Liveness has the meaning of
// activeEmailFilter and emailRowIsActive: not soft-deleted, active__c true,
// and no ".old" suffix.
func v1MeetingEmailSkip(pref meetingEmailPreference, found bool) (meetingEmailOutcome, bool) {
	address := strings.TrimSpace(pref.Address.String)
	if !found || !pref.Address.Valid || address == "" {
		return meetingEmailNoPreference, true
	}
	if (pref.IsDeleted.Valid && pref.IsDeleted.Bool) || !pref.IsActive.Valid || !pref.IsActive.Bool || hasOldDomainSuffix(address) {
		return meetingEmailInactiveInV1, true
	}
	return "", false
}

// planMeetingEmailMigration decides the outcome for one user (R1-R4). desired
// is the lower-cased v1 address, set from R3 on. existing is the current
// Auth0 value, set for already_set and differs_in_auth0. would_write means a
// write is needed. An existing value that differs, or is not a string, is left
// alone and reported.
func planMeetingEmailMigration(pref meetingEmailPreference, found bool, u *management.User) (outcome meetingEmailOutcome, desired, existing string) {
	if skip, ok := v1MeetingEmailSkip(pref, found); ok {
		return skip, "", ""
	}
	desired = strings.ToLower(strings.TrimSpace(pref.Address.String))
	if _, ok := verifiedAuth0Emails(u)[desired]; !ok {
		return meetingEmailUnverified, desired, ""
	}
	raw, present := u.GetUserMetadata()["meeting_email"]
	if !present {
		return meetingEmailWouldWrite, desired, ""
	}
	current, isString := raw.(string)
	if !isString {
		return meetingEmailDiffers, desired, fmt.Sprintf("%v", raw)
	}
	current = strings.TrimSpace(current)
	switch {
	case current == "":
		return meetingEmailWouldWrite, desired, ""
	case strings.EqualFold(current, desired):
		return meetingEmailAlreadySet, desired, current
	default:
		return meetingEmailDiffers, desired, current
	}
}

// meetingEmailRow is the result for one user. V1MeetingEmail and
// Auth0MeetingEmail are only ever written to the report, never logged.
type meetingEmailRow struct {
	Username          string
	Auth0UserID       string
	Outcome           meetingEmailOutcome
	V1MeetingEmail    string
	Auth0MeetingEmail string
	Blocked           bool
}

// migrateMeetingEmailForUser migrates one user. A returned error is a
// transient failure (a database or Auth0 error) that a re-run can retry; every
// other result is an outcome. Blocked accounts are written like any other.
func migrateMeetingEmailForUser(ctx context.Context, username string, dryRun bool) (meetingEmailRow, error) {
	row := meetingEmailRow{Username: username, Auth0UserID: mapUsernameToAuthSub(username)}

	// The strict resolver never picks one of two v1 users that share a username.
	userSfid, err := resolveUniqueUserSFIDByUsernameFn(ctx, username)
	if err != nil {
		if errors.Is(err, errAmbiguousProjectStaffContact) {
			row.Outcome = meetingEmailV1UserAmbiguous
			return row, nil
		}
		return row, fmt.Errorf("resolving v1 user: %w", err)
	}
	if userSfid == "" {
		row.Outcome = meetingEmailV1UserNotFound
		return row, nil
	}

	pref, found, err := getMeetingEmailPreferenceFn(ctx, userSfid)
	if err != nil {
		return row, fmt.Errorf("reading v1 meeting email preference: %w", err)
	}
	// R1 and R2 need no Auth0 data, so they skip the Auth0 read.
	if skip, ok := v1MeetingEmailSkip(pref, found); ok {
		row.Outcome = skip
		return row, nil
	}

	// The v1 lookup ignores case but mapUsernameToAuthSub does not, so derive
	// the Auth0 ID from the stored username, as the skills sync does. A blank
	// stored username keeps the listed one.
	v1User, err := lookupMeetingEmailUserRowFn(ctx, userSfid)
	if err != nil {
		return row, fmt.Errorf("reading v1 username: %w", err)
	}
	if v1User != nil && v1User.Username.Valid && v1User.Username.String != "" {
		row.Auth0UserID = mapUsernameToAuthSub(v1User.Username.String)
	}

	user, err := fetchAuth0User(ctx, row.Auth0UserID)
	if err != nil {
		var mgmtErr management.Error
		if errors.As(err, &mgmtErr) && mgmtErr.Status() == http.StatusNotFound {
			row.Outcome = meetingEmailAuth0UserNotFound
			return row, nil
		}
		return row, err
	}
	row.Blocked = user.GetBlocked()

	outcome, desired, existing := planMeetingEmailMigration(pref, found, user)
	row.Outcome, row.V1MeetingEmail = outcome, desired
	if outcome == meetingEmailDiffers {
		row.Auth0MeetingEmail = existing
	}
	if outcome != meetingEmailWouldWrite || dryRun {
		return row, nil
	}

	// Send only meeting_email: Auth0 merges user_metadata at the top level,
	// so every other key is left as it is.
	metadata := map[string]interface{}{"meeting_email": desired}
	if err := auth0Users.Update(ctx, row.Auth0UserID, &management.User{UserMetadata: &metadata}); err != nil {
		// Keep only the status of an Auth0 rejection: its message is Auth0's
		// text and could echo the submitted address into the logs.
		var mgmtErr management.Error
		if errors.As(err, &mgmtErr) {
			return row, fmt.Errorf("failed to update Auth0 user %s meeting_email: Auth0 status %d", row.Auth0UserID, mgmtErr.Status())
		}
		return row, fmt.Errorf("failed to update Auth0 user %s meeting_email: %w", row.Auth0UserID, err)
	}
	row.Outcome = meetingEmailWritten
	return row, nil
}

// meetingEmailReportHeader is the header row of the CSV report.
var meetingEmailReportHeader = []string{"username", "auth0_user_id", "reason", "v1_meeting_email", "auth0_meeting_email"}

// meetingEmailReport is the CSV skip report. Each row is flushed as it is
// written, so an interrupted run keeps the rows written so far.
type meetingEmailReport struct {
	path string
	file *os.File
	csv  *csv.Writer
}

// openMeetingEmailReport creates path (it must not exist) with mode 0600 and
// writes the header row.
func openMeetingEmailReport(path string) (*meetingEmailReport, error) {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600) //nolint:gosec // operator-supplied path
	if err != nil {
		return nil, fmt.Errorf("create meeting email report: %w", err)
	}
	report := &meetingEmailReport{path: path, file: f, csv: csv.NewWriter(f)}
	if err := report.write(meetingEmailReportHeader); err != nil {
		report.discard()
		return nil, err
	}
	return report, nil
}

// append writes one report row.
func (r *meetingEmailReport) append(row meetingEmailRow) error {
	return r.write([]string{row.Username, row.Auth0UserID, string(row.Outcome), row.V1MeetingEmail, row.Auth0MeetingEmail})
}

func (r *meetingEmailReport) write(record []string) error {
	safe := make([]string, len(record))
	for i, field := range record {
		safe[i] = csvSafeField(field)
	}
	if err := r.csv.Write(safe); err != nil {
		return fmt.Errorf("write meeting email report: %w", err)
	}
	r.csv.Flush()
	if err := r.csv.Error(); err != nil {
		return fmt.Errorf("write meeting email report: %w", err)
	}
	return nil
}

// close flushes and closes the report.
func (r *meetingEmailReport) close() error {
	r.csv.Flush()
	if err := errors.Join(r.csv.Error(), r.file.Close()); err != nil {
		return fmt.Errorf("close meeting email report: %w", err)
	}
	return nil
}

// discard closes and removes a report that holds no user rows.
func (r *meetingEmailReport) discard() {
	_ = r.file.Close()
	_ = os.Remove(r.path)
}

// csvSafeField prefixes a field that a spreadsheet would read as a formula
// with a single quote. Users can write their own user_metadata, so the
// auth0_meeting_email column is user-controlled, and Support opens the report
// in a spreadsheet.
func csvSafeField(field string) string {
	if field != "" && strings.ContainsRune("=+-@\t\r", rune(field[0])) {
		return "'" + field
	}
	return field
}

// meetingEmailMigrationResult holds the summary counts of a run.
type meetingEmailMigrationResult struct {
	processed         int
	failed            int
	reported          int
	writtenBlocked    int
	wouldWriteBlocked int
	outcomes          map[meetingEmailOutcome]int
}

// logFields returns the summary log fields: processed, one count per
// outcome, the blocked-account counts, reported and failed.
func (r meetingEmailMigrationResult) logFields() []any {
	fields := []any{"processed", r.processed}
	for _, outcome := range meetingEmailOutcomes {
		fields = append(fields, string(outcome), r.outcomes[outcome])
	}
	return append(fields,
		"written_blocked", r.writtenBlocked,
		"would_write_blocked", r.wouldWriteBlocked,
		"reported", r.reported,
		"failed", r.failed,
	)
}

// migrateMeetingEmailsFromFile runs migrateMeetingEmailForUser for each
// username in path, paced by auth0RateLimiter and bounded per user by
// syncUserTimeout, like syncUsersFromFile. The user list is read before the
// report is created, so a report path that names a missing list fails instead
// of creating it, and an existing report path fails before any user is
// processed. A failed user is
// logged and counted without stopping the batch; the caller exits non-zero
// when any user failed. The report is written on dry runs too: it is the file
// reviewed before the live run.
func migrateMeetingEmailsFromFile(ctx context.Context, path, reportPath string, dryRun bool) (res meetingEmailMigrationResult, err error) {
	res.outcomes = map[meetingEmailOutcome]int{}

	usernames, err := readUsernames(path)
	if err != nil {
		return res, err
	}
	report, err := openMeetingEmailReport(reportPath)
	if err != nil {
		return res, err
	}
	defer func() {
		if closeErr := report.close(); closeErr != nil && err == nil {
			err = closeErr
		}
	}()

	logger.With("file", path, "report", reportPath, "users", len(usernames), "dry_run", dryRun).
		InfoContext(ctx, "meeting email migration starting")

	for i, username := range usernames {
		// Pace entries, as syncUsersFromFile does.
		if err := auth0RateLimiter.Wait(ctx); err != nil {
			return res, fmt.Errorf("rate limiter: %w", err)
		}
		res.processed++

		userCtx, cancel := context.WithTimeout(ctx, syncUserTimeout)
		row, userErr := migrateMeetingEmailForUser(userCtx, username, dryRun)
		cancel()

		log := logger.With(
			"username", username,
			"auth0_user_id", row.Auth0UserID,
			"index", i+1,
			"total", len(usernames),
			"dry_run", dryRun,
		)
		if userErr != nil {
			res.failed++
			log.With(errKey, userErr).WarnContext(ctx, "meeting email migration failed for user, continuing")
			continue
		}

		res.outcomes[row.Outcome]++
		switch {
		case row.Blocked && row.Outcome == meetingEmailWritten:
			res.writtenBlocked++
		case row.Blocked && row.Outcome == meetingEmailWouldWrite:
			res.wouldWriteBlocked++
		}
		if row.Outcome.reportable() {
			res.reported++
			if err := report.append(row); err != nil {
				return res, err
			}
		}
		log.With("outcome", string(row.Outcome), "blocked", row.Blocked).
			InfoContext(ctx, "meeting email migration: user")
	}
	return res, nil
}
