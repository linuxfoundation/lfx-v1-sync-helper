// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/csv"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/auth0/go-auth0"
	"github.com/auth0/go-auth0/management"
	"github.com/uptrace/bun"
	"github.com/uptrace/bun/dialect/pgdialect"
	"golang.org/x/time/rate"
)

// livePref is an active, not-deleted v1 meeting preference for address.
func livePref(address string) meetingEmailPreference {
	return meetingEmailPreference{
		Address:   sql.NullString{String: address, Valid: true},
		IsActive:  sql.NullBool{Bool: true, Valid: true},
		IsDeleted: sql.NullBool{Bool: false, Valid: true},
	}
}

// emailIdentity builds a linked identity on connection with the given
// profileData email and email_verified value (nil leaves it out).
func emailIdentity(connection, email string, verified any) *management.UserIdentity {
	data := map[string]interface{}{"email": email}
	if verified != nil {
		data["email_verified"] = verified
	}
	return &management.UserIdentity{
		Connection:  auth0.String(connection),
		Provider:    auth0.String(connection),
		UserID:      auth0.String(connection + "-id"),
		ProfileData: &data,
	}
}

// meetingEmailAuth0User builds an Auth0 user with a primary address, its
// verified flag, optional user_metadata and linked identities.
func meetingEmailAuth0User(email string, verified bool, metadata map[string]interface{}, identities ...*management.UserIdentity) *management.User {
	u := &management.User{
		Email:         auth0.String(email),
		EmailVerified: auth0.Bool(verified),
		Identities:    identities,
	}
	if metadata != nil {
		u.UserMetadata = &metadata
	}
	return u
}

func TestPlanMeetingEmailMigration(t *testing.T) {
	const addr = "Person@Example.ORG"
	const lower = "person@example.org"
	verified := meetingEmailAuth0User(lower, true, nil)
	inactive := livePref(addr)
	inactive.IsActive = sql.NullBool{Bool: false, Valid: true}
	activeNull := livePref(addr)
	activeNull.IsActive = sql.NullBool{}
	deleted := livePref(addr)
	deleted.IsDeleted = sql.NullBool{Bool: true, Valid: true}
	blocked := meetingEmailAuth0User(lower, true, nil)
	blocked.Blocked = auth0.Bool(true)

	for _, tc := range []struct {
		name         string
		pref         meetingEmailPreference
		found        bool
		user         *management.User
		wantOutcome  meetingEmailOutcome
		wantDesired  string
		wantExisting string
	}{
		{name: "R1 no row", user: verified, wantOutcome: meetingEmailNoPreference},
		{name: "R1 NULL address", pref: meetingEmailPreference{IsActive: sql.NullBool{Bool: true, Valid: true}}, found: true, user: verified, wantOutcome: meetingEmailNoPreference},
		{name: "R1 blank address", pref: livePref("   "), found: true, user: verified, wantOutcome: meetingEmailNoPreference},
		{name: "R2 active__c false", pref: inactive, found: true, user: verified, wantOutcome: meetingEmailInactiveInV1},
		{name: "R2 active__c NULL", pref: activeNull, found: true, user: verified, wantOutcome: meetingEmailInactiveInV1},
		{name: "R2 soft-deleted", pref: deleted, found: true, user: verified, wantOutcome: meetingEmailInactiveInV1},
		{name: "R2 .old address", pref: livePref(addr + ".OLD"), found: true, user: verified, wantOutcome: meetingEmailInactiveInV1},
		{name: "R3 unverified primary", pref: livePref(addr), found: true, user: meetingEmailAuth0User(lower, false, nil), wantOutcome: meetingEmailUnverified, wantDesired: lower},
		{name: "R3 unverified email identity", pref: livePref(addr), found: true,
			user: meetingEmailAuth0User("other@example.org", true, nil, emailIdentity("email", lower, false)), wantOutcome: meetingEmailUnverified, wantDesired: lower},
		{name: "R3 email identity without email_verified", pref: livePref(addr), found: true,
			user: meetingEmailAuth0User("other@example.org", true, nil, emailIdentity("email", lower, nil)), wantOutcome: meetingEmailUnverified, wantDesired: lower},
		{name: "R3 email_verified not a bool", pref: livePref(addr), found: true,
			user: meetingEmailAuth0User("other@example.org", true, nil, emailIdentity("email", lower, "true")), wantOutcome: meetingEmailUnverified, wantDesired: lower},
		{name: "R3 verified identity on a non-email connection", pref: livePref(addr), found: true,
			user: meetingEmailAuth0User("other@example.org", true, nil, emailIdentity("google-oauth2", lower, true)), wantOutcome: meetingEmailUnverified, wantDesired: lower},
		{name: "R3 no Auth0 user", pref: livePref(addr), found: true, wantOutcome: meetingEmailUnverified, wantDesired: lower},
		{name: "R4 verified primary, mixed case", pref: livePref(" " + addr + " "), found: true,
			user: meetingEmailAuth0User(" PERSON@example.org ", true, nil), wantOutcome: meetingEmailWouldWrite, wantDesired: lower},
		{name: "R4 verified email identity, mixed case", pref: livePref(addr), found: true,
			user: meetingEmailAuth0User("other@example.org", false, nil, emailIdentity("email", "pErson@example.org", true)), wantOutcome: meetingEmailWouldWrite, wantDesired: lower},
		{name: "R4 empty existing value", pref: livePref(addr), found: true,
			user: meetingEmailAuth0User(lower, true, map[string]interface{}{"meeting_email": "  "}), wantOutcome: meetingEmailWouldWrite, wantDesired: lower},
		{name: "R4 equal existing value, case differs", pref: livePref(addr), found: true,
			user: meetingEmailAuth0User(lower, true, map[string]interface{}{"meeting_email": " PERSON@Example.org "}), wantOutcome: meetingEmailAlreadySet, wantDesired: lower, wantExisting: "PERSON@Example.org"},
		{name: "D2 different existing value", pref: livePref(addr), found: true,
			user: meetingEmailAuth0User(lower, true, map[string]interface{}{"meeting_email": "other@example.org"}), wantOutcome: meetingEmailDiffers, wantDesired: lower, wantExisting: "other@example.org"},
		{name: "D2 non-string existing value", pref: livePref(addr), found: true,
			user: meetingEmailAuth0User(lower, true, map[string]interface{}{"meeting_email": true}), wantOutcome: meetingEmailDiffers, wantDesired: lower, wantExisting: "true"},
		{name: "D3 blocked account", pref: livePref(addr), found: true, user: blocked, wantOutcome: meetingEmailWouldWrite, wantDesired: lower},
	} {
		t.Run(tc.name, func(t *testing.T) {
			outcome, desired, existing := planMeetingEmailMigration(tc.pref, tc.found, tc.user)
			if outcome != tc.wantOutcome || desired != tc.wantDesired || existing != tc.wantExisting {
				t.Errorf("plan = (%q, %q, %q), want (%q, %q, %q)", outcome, desired, existing, tc.wantOutcome, tc.wantDesired, tc.wantExisting)
			}
		})
	}
}

// meetingEmailPrefTestRows returns synthetic three-column preference rows.
type meetingEmailPrefTestRows struct{ rows [][]driver.Value }

func (*meetingEmailPrefTestRows) Columns() []string {
	return []string{"alternate_email_address__c", "active__c", "isdeleted"}
}
func (*meetingEmailPrefTestRows) Close() error { return nil }
func (r *meetingEmailPrefTestRows) Next(values []driver.Value) error {
	if len(r.rows) == 0 {
		return io.EOF
	}
	copy(values, r.rows[0])
	r.rows = r.rows[1:]
	return nil
}

func TestDBGetMeetingEmailPreference(t *testing.T) {
	const userSfid = "003SYNTHETIC000002"
	queryFailure := errors.New("synthetic database failure")
	for _, tc := range []struct {
		name      string
		rows      [][]driver.Value
		queryErr  error
		wantFound bool
		want      meetingEmailPreference
		wantErr   error
	}{
		{name: "no row"},
		{name: "NULL address and flags", rows: [][]driver.Value{{nil, nil, nil}}, wantFound: true},
		{name: "a live address", rows: [][]driver.Value{{"Person@Example.org", true, false}}, wantFound: true, want: livePref("Person@Example.org")},
		{name: "a deleted inactive address", rows: [][]driver.Value{{"p@example.org", false, true}}, wantFound: true, want: meetingEmailPreference{
			Address:   sql.NullString{String: "p@example.org", Valid: true},
			IsActive:  sql.NullBool{Bool: false, Valid: true},
			IsDeleted: sql.NullBool{Bool: true, Valid: true},
		}},
		{name: "a database failure", queryErr: queryFailure, wantErr: queryFailure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			connector := &meetingEmailTestConnector{query: func(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
				calls++
				if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > v1DBQueryTimeout {
					t.Error("meeting email preference query has no bounded deadline")
				}
				if len(args) != 0 {
					t.Errorf("query has %d bound arguments, want none: %v", len(args), args)
				}
				statement := strings.Join(strings.Fields(query), " ")
				for _, fragment := range []string{
					"SELECT ae.alternate_email_address__c, ae.active__c, ae.isdeleted",
					"FROM platform.user_email_preference AS uep",
					"JOIN salesforce.alternate_email__c AS ae ON ae.sfid = uep.emailid",
					"WHERE uep.userid = '" + userSfid + "' AND LOWER(uep.type) = 'meeting'",
					"ORDER BY uep.createddate DESC, uep.id DESC",
					"LIMIT 1",
				} {
					if !strings.Contains(statement, fragment) {
						t.Errorf("query lacks %q: %s", fragment, statement)
					}
				}
				if tc.queryErr != nil {
					return nil, tc.queryErr
				}
				return &meetingEmailPrefTestRows{rows: tc.rows}, nil
			}}
			original := v1DB
			v1DB = bun.NewDB(sql.OpenDB(connector), pgdialect.New())
			t.Cleanup(func() {
				_ = v1DB.Close()
				v1DB = original
			})
			got, found, err := dbGetMeetingEmailPreference(t.Context(), userSfid)
			if calls != 1 {
				t.Fatalf("query calls = %d, want 1", calls)
			}
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) || !strings.HasPrefix(err.Error(), "failed to query meeting email preference") {
					t.Fatalf("error = %v, want a prefixed error wrapping %v", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if found != tc.wantFound || got != tc.want {
				t.Errorf("got (%+v, %v), want (%+v, %v)", got, found, tc.want, tc.wantFound)
			}
		})
	}
}

// meetingEmailAuth0Fake records Update targets and fails Read or Update for
// chosen Auth0 user IDs.
type meetingEmailAuth0Fake struct {
	*fakeAuth0Users
	readErrs   map[string]error
	updateErrs map[string]error
	updateIDs  []string
}

func (f *meetingEmailAuth0Fake) Read(ctx context.Context, id string, opts ...management.RequestOption) (*management.User, error) {
	if err := f.readErrs[id]; err != nil {
		return nil, err
	}
	return f.fakeAuth0Users.Read(ctx, id, opts...)
}

func (f *meetingEmailAuth0Fake) Update(ctx context.Context, id string, u *management.User, opts ...management.RequestOption) error {
	f.updateIDs = append(f.updateIDs, id)
	if err := f.updateErrs[id]; err != nil {
		return err
	}
	return f.fakeAuth0Users.Update(ctx, id, u, opts...)
}

// meetingEmailMigrationFixture installs injected resolvers, a fake Auth0
// API, an unthrottled limiter and a captured logger for one batch test.
type meetingEmailMigrationFixture struct {
	auth0         *meetingEmailAuth0Fake
	resolverCalls int
	logs          *lockedLogBuffer
	usersPath     string
	reportPath    string
}

const meetingEmailFixtureUsers = "writer\nblocked\n# comment\n\nalready\ndiffers\nunverified\nnopref\ninactive\nghost\nshared\nnoauth0\ndberr\npreferr\nauth0err\nupdateerr\n"

func setupMeetingEmailMigration(t *testing.T) *meetingEmailMigrationFixture {
	t.Helper()
	origResolve, origPref, origUserRow, origUsers, origLimiter, origLogger := resolveUniqueUserSFIDByUsernameFn, getMeetingEmailPreferenceFn, lookupMeetingEmailUserRowFn, auth0Users, auth0RateLimiter, logger
	t.Cleanup(func() {
		resolveUniqueUserSFIDByUsernameFn, getMeetingEmailPreferenceFn, lookupMeetingEmailUserRowFn, auth0Users, auth0RateLimiter, logger = origResolve, origPref, origUserRow, origUsers, origLimiter, origLogger
	})
	auth0RateLimiter = rate.NewLimiter(rate.Inf, 1)

	fx := &meetingEmailMigrationFixture{logs: &lockedLogBuffer{}}
	logger = slog.New(slog.NewJSONHandler(fx.logs, &slog.HandlerOptions{Level: slog.LevelDebug}))

	resolverCalls := &fx.resolverCalls
	resolveUniqueUserSFIDByUsernameFn = func(ctx context.Context, username string) (string, error) {
		*resolverCalls++
		if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > syncUserTimeout {
			t.Errorf("user %s: context has no per-user deadline", username)
		}
		switch username {
		case "ghost":
			return "", nil
		case "shared":
			return "", errAmbiguousProjectStaffContact
		case "dberr":
			return "", errors.New("synthetic resolver failure")
		}
		return "sfid-" + username, nil
	}
	inactive := livePref("inactive@example.org")
	inactive.IsActive = sql.NullBool{Bool: false, Valid: true}
	getMeetingEmailPreferenceFn = func(_ context.Context, userSfid string) (meetingEmailPreference, bool, error) {
		switch username := strings.TrimPrefix(userSfid, "sfid-"); username {
		case "nopref":
			return meetingEmailPreference{}, false, nil
		case "inactive":
			return inactive, true, nil
		case "preferr":
			return meetingEmailPreference{}, false, errors.New("synthetic preference failure")
		default:
			return livePref(strings.ToUpper(username[:1]) + username[1:] + "@Example.ORG"), true, nil
		}
	}

	// The stored v1 username is the listed one, so Auth0 IDs are unchanged.
	lookupMeetingEmailUserRowFn = func(_ context.Context, userSfid string) (*mergedUserRow, error) {
		return &mergedUserRow{SFID: userSfid, Username: sql.NullString{String: strings.TrimPrefix(userSfid, "sfid-"), Valid: true}}, nil
	}

	sub := mapUsernameToAuthSub
	verifiedUser := func(username string, metadata map[string]interface{}) *management.User {
		u := meetingEmailAuth0User(username+"@example.org", true, metadata)
		u.ID = auth0.String(sub(username))
		return u
	}
	blocked := verifiedUser("blocked", nil)
	blocked.Blocked = auth0.Bool(true)
	fx.auth0 = &meetingEmailAuth0Fake{
		fakeAuth0Users: &fakeAuth0Users{users: map[string]*management.User{
			sub("writer"):     verifiedUser("writer", map[string]interface{}{"skills": "go"}),
			sub("blocked"):    blocked,
			sub("already"):    verifiedUser("already", map[string]interface{}{"meeting_email": "Already@example.org"}),
			sub("differs"):    verifiedUser("differs", map[string]interface{}{"meeting_email": "=other@example.org"}),
			sub("unverified"): meetingEmailAuth0User("unverified@example.org", false, nil),
			sub("updateerr"):  verifiedUser("updateerr", nil),
		}},
		readErrs:   map[string]error{sub("auth0err"): &mgmtError{status: http.StatusInternalServerError, message: "synthetic Auth0 failure"}},
		updateErrs: map[string]error{sub("updateerr"): &mgmtError{status: http.StatusTooManyRequests, message: "synthetic rate limit for updateerr@example.org"}},
	}
	auth0Users = fx.auth0

	dir := t.TempDir()
	fx.usersPath = filepath.Join(dir, "users.txt")
	fx.reportPath = filepath.Join(dir, "report.csv")
	if err := os.WriteFile(fx.usersPath, []byte(meetingEmailFixtureUsers), 0o600); err != nil {
		t.Fatalf("writing users file: %v", err)
	}
	return fx
}

func readMeetingEmailReport(t *testing.T, path string) [][]string {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat report: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Errorf("report mode = %o, want 600", perm)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open report: %v", err)
	}
	defer f.Close() //nolint:errcheck // read-only test file
	records, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatalf("parse report: %v", err)
	}
	if len(records) == 0 || strings.Join(records[0], ",") != "username,auth0_user_id,reason,v1_meeting_email,auth0_meeting_email" {
		t.Fatalf("report header = %v", records)
	}
	return records[1:]
}

// wantMeetingEmailReport is the reportable rows of the fixture, in file order.
var wantMeetingEmailReport = [][]string{
	{"differs", "auth0|differs", "differs_in_auth0", "differs@example.org", "'=other@example.org"},
	{"unverified", "auth0|unverified", "unverified_in_auth0", "unverified@example.org", ""},
	{"ghost", "auth0|ghost", "v1_user_not_found", "", ""},
	{"shared", "auth0|shared", "v1_user_ambiguous", "", ""},
	{"noauth0", "auth0|noauth0", "auth0_user_not_found", "", ""},
}

func checkMeetingEmailCounts(t *testing.T, res meetingEmailMigrationResult, want map[string]int) {
	t.Helper()
	fields := res.logFields()
	got := map[string]int{}
	for i := 0; i+1 < len(fields); i += 2 {
		got[fields[i].(string)] = fields[i+1].(int)
	}
	for key, n := range want {
		if got[key] != n {
			t.Errorf("%s = %d, want %d (all: %v)", key, got[key], n, got)
		}
	}
}

func TestMigrateMeetingEmailsFromFileLive(t *testing.T) {
	fx := setupMeetingEmailMigration(t)

	res, err := migrateMeetingEmailsFromFile(t.Context(), fx.usersPath, fx.reportPath, false)
	if err != nil {
		t.Fatalf("migrateMeetingEmailsFromFile() error = %v", err)
	}
	checkMeetingEmailCounts(t, res, map[string]int{
		"processed": 14, "written": 2, "written_blocked": 1, "would_write": 0, "already_set": 1,
		"no_meeting_preference": 1, "inactive_in_v1": 1, "unverified_in_auth0": 1, "differs_in_auth0": 1,
		"v1_user_not_found": 1, "v1_user_ambiguous": 1, "auth0_user_not_found": 1,
		"reported": 5, "failed": 4,
	})

	// updateerr is attempted and fails; only writer and blocked succeed.
	if got := strings.Join(fx.auth0.updateIDs, ","); got != "auth0|writer,auth0|blocked,auth0|updateerr" {
		t.Errorf("Update targets = %s", got)
	}
	wantValues := []string{"writer@example.org", "blocked@example.org"}
	if len(fx.auth0.updated) != len(wantValues) {
		t.Fatalf("successful Updates = %d, want %d", len(fx.auth0.updated), len(wantValues))
	}
	for i, u := range fx.auth0.updated {
		if u.UserMetadata == nil || len(*u.UserMetadata) != 1 || (*u.UserMetadata)["meeting_email"] != wantValues[i] {
			t.Errorf("Update %d user_metadata = %v, want only meeting_email=%s", i, u.GetUserMetadata(), wantValues[i])
		}
		if u.Email != nil || u.AppMetadata != nil || u.Blocked != nil {
			t.Errorf("Update %d sends fields other than user_metadata: %+v", i, u)
		}
	}

	rows := readMeetingEmailReport(t, fx.reportPath)
	if len(rows) != len(wantMeetingEmailReport) {
		t.Fatalf("report rows = %v, want %v", rows, wantMeetingEmailReport)
	}
	for i := range rows {
		if strings.Join(rows[i], ",") != strings.Join(wantMeetingEmailReport[i], ",") {
			t.Errorf("report row %d = %v, want %v", i, rows[i], wantMeetingEmailReport[i])
		}
	}

	// D6: no address reaches the logs.
	logged := fx.logs.String()
	if strings.Contains(strings.ToLower(logged), "example.org") {
		t.Errorf("log contains an e-mail address:\n%s", logged)
	}
	if !strings.Contains(logged, "auth0|writer") || !strings.Contains(logged, "\"outcome\":\"written\"") {
		t.Errorf("log lacks the per-user outcome line:\n%s", logged)
	}
	// The Auth0 rejection of updateerr echoes an address; only its status is logged.
	if !strings.Contains(logged, "Auth0 status 429") {
		t.Errorf("log lacks the Auth0 update status:\n%s", logged)
	}
}

// TestMigrateMeetingEmailForUserStoredUsername checks that the Auth0 ID comes
// from the stored v1 username, since the v1 lookup ignores case and the Auth0
// ID does not.
func TestMigrateMeetingEmailForUserStoredUsername(t *testing.T) {
	cases := []struct {
		name       string
		stored     sql.NullString
		lookupErr  error
		wantID     string
		wantErr    bool
		wantUpdate bool
	}{
		{name: "stored casing", stored: sql.NullString{String: "Alice", Valid: true}, wantID: "auth0|Alice", wantUpdate: true},
		{name: "blank stored username keeps the listed one", stored: sql.NullString{}, wantID: "auth0|alice", wantUpdate: true},
		{name: "lookup error fails the user", lookupErr: errors.New("synthetic merged_user failure"), wantID: "auth0|alice", wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fx := setupMeetingEmailMigration(t)
			lookupMeetingEmailUserRowFn = func(_ context.Context, userSfid string) (*mergedUserRow, error) {
				if userSfid != "sfid-alice" {
					t.Errorf("merged_user lookup for %q, want sfid-alice", userSfid)
				}
				if tc.lookupErr != nil {
					return nil, tc.lookupErr
				}
				return &mergedUserRow{SFID: userSfid, Username: tc.stored}, nil
			}
			for _, id := range []string{"auth0|Alice", "auth0|alice"} {
				u := meetingEmailAuth0User("alice@example.org", true, nil)
				u.ID = auth0.String(id)
				fx.auth0.users[id] = u
			}

			ctx, cancel := context.WithTimeout(t.Context(), syncUserTimeout)
			defer cancel()
			row, err := migrateMeetingEmailForUser(ctx, "alice", false)
			if (err != nil) != tc.wantErr {
				t.Fatalf("error = %v, wantErr %v", err, tc.wantErr)
			}
			if row.Username != "alice" || row.Auth0UserID != tc.wantID {
				t.Errorf("row = (%s, %s), want (alice, %s)", row.Username, row.Auth0UserID, tc.wantID)
			}
			wantUpdates := ""
			if tc.wantUpdate {
				wantUpdates = tc.wantID
				if row.Outcome != meetingEmailWritten {
					t.Errorf("outcome = %s, want %s", row.Outcome, meetingEmailWritten)
				}
			}
			if got := strings.Join(fx.auth0.updateIDs, ","); got != wantUpdates {
				t.Errorf("Update targets = %q, want %q", got, wantUpdates)
			}
		})
	}
}

func TestMigrateMeetingEmailsFromFileDryRun(t *testing.T) {
	fx := setupMeetingEmailMigration(t)

	res, err := migrateMeetingEmailsFromFile(t.Context(), fx.usersPath, fx.reportPath, true)
	if err != nil {
		t.Fatalf("migrateMeetingEmailsFromFile() error = %v", err)
	}
	if len(fx.auth0.updateIDs) != 0 {
		t.Errorf("dry run called Update for %v", fx.auth0.updateIDs)
	}
	// updateerr is only failed by Update, so a dry run counts it as would_write.
	checkMeetingEmailCounts(t, res, map[string]int{
		"processed": 14, "written": 0, "would_write": 3, "would_write_blocked": 1, "written_blocked": 0,
		"reported": 5, "failed": 3,
	})
	if rows := readMeetingEmailReport(t, fx.reportPath); len(rows) != len(wantMeetingEmailReport) {
		t.Errorf("dry-run report rows = %v, want %d rows", rows, len(wantMeetingEmailReport))
	}
	if logged := fx.logs.String(); strings.Count(logged, "\"outcome\":\"would_write\"") != 3 {
		t.Errorf("dry run logs %d would_write lines, want 3:\n%s", strings.Count(logged, "\"outcome\":\"would_write\""), logged)
	}
}

func TestMigrateMeetingEmailsFromFileExistingReport(t *testing.T) {
	fx := setupMeetingEmailMigration(t)
	if err := os.WriteFile(fx.reportPath, []byte("earlier report\n"), 0o600); err != nil {
		t.Fatalf("writing report: %v", err)
	}

	if _, err := migrateMeetingEmailsFromFile(t.Context(), fx.usersPath, fx.reportPath, false); err == nil {
		t.Fatal("migrateMeetingEmailsFromFile() error = nil, want an error for an existing report")
	}
	if fx.resolverCalls != 0 {
		t.Errorf("resolver calls = %d, want 0", fx.resolverCalls)
	}
	if got, _ := os.ReadFile(fx.reportPath); string(got) != "earlier report\n" {
		t.Errorf("existing report was changed: %q", got)
	}
}

func TestMigrateMeetingEmailsFromFileMissingUsersFile(t *testing.T) {
	fx := setupMeetingEmailMigration(t)

	if _, err := migrateMeetingEmailsFromFile(t.Context(), fx.usersPath+".missing", fx.reportPath, false); err == nil {
		t.Fatal("migrateMeetingEmailsFromFile() error = nil, want an error for a missing users file")
	}
	if _, err := os.Stat(fx.reportPath); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("report left behind after a users-file error: %v", err)
	}
}

func TestMigrateMeetingEmailsFromFileReportPathIsMissingUsersFile(t *testing.T) {
	fx := setupMeetingEmailMigration(t)
	path := filepath.Join(t.TempDir(), "users.csv")

	if _, err := migrateMeetingEmailsFromFile(t.Context(), path, path, false); err == nil {
		t.Fatal("migrateMeetingEmailsFromFile() error = nil, want an error for a missing users file")
	}
	if fx.resolverCalls != 0 {
		t.Errorf("resolver calls = %d, want 0", fx.resolverCalls)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("report created at the users-file path: %v", err)
	}
}

func TestMigrateMeetingEmailsFromFileContextCancellation(t *testing.T) {
	fx := setupMeetingEmailMigration(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	res, err := migrateMeetingEmailsFromFile(ctx, fx.usersPath, fx.reportPath, false)
	if err == nil || !strings.Contains(err.Error(), "rate limiter") {
		t.Fatalf("error = %v, want a rate limiter error", err)
	}
	if res.processed != 0 || fx.resolverCalls != 0 {
		t.Errorf("processed = %d, resolver calls = %d, want 0", res.processed, fx.resolverCalls)
	}
	if rows := readMeetingEmailReport(t, fx.reportPath); len(rows) != 0 {
		t.Errorf("report rows = %v, want none", rows)
	}
}

func TestMeetingEmailReportFormulaEscaping(t *testing.T) {
	for in, want := range map[string]string{
		"":                   "",
		"person@example.org": "person@example.org",
		"=HYPERLINK(1)":      "'=HYPERLINK(1)",
		"+1":                 "'+1",
		"-1":                 "'-1",
		"@SUM(1)":            "'@SUM(1)",
		"\tx":                "'\tx",
	} {
		if got := csvSafeField(in); got != want {
			t.Errorf("csvSafeField(%q) = %q, want %q", in, got, want)
		}
	}
}
