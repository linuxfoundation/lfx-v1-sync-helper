// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/auth0/go-auth0"
	"github.com/auth0/go-auth0/management"
	"golang.org/x/time/rate"

	"github.com/uptrace/bun"
	"github.com/uptrace/bun/dialect/pgdialect"
)

func TestSyncSingleUserDryRun(t *testing.T) {
	for _, tc := range []struct {
		name     string
		identity management.UserIdentity
		wantErr  error
	}{
		{"unverified linked identity fails", newUnverifiedEmailIdentity("alternate", "alt@example.com"), errLinkedEmailUnverified},
		{"verified linked identity succeeds", newEmailIdentity("alternate", "alt@example.com"), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const userSFID = "003000000000001AAA"
			primaryID := mapUsernameToAuthSub("dry-run-user")
			fake := &fakeAuth0Users{users: map[string]*management.User{
				primaryID: {ID: auth0.String(primaryID), Identities: []*management.UserIdentity{&tc.identity}},
			}}
			t.Cleanup(setupLinkTest(t, fake))

			originalDB, originalKV, originalEmails := v1DB, v1KV, getAlternateEmailsForUserFn
			originalLink := linkEmailIdentityFn
			linkEmailIdentityFn = func(context.Context, *management.User, string) (bool, error) {
				t.Fatal("dry run reached the live email-link path")
				return false, nil
			}
			connector := &staffContactTestConnector{query: func(_ context.Context, _ string) (driver.Rows, error) {
				return &staffContactTestRows{contacts: []string{userSFID}}, nil
			}}
			db := bun.NewDB(sql.OpenDB(connector), pgdialect.New())
			v1DB = db
			v1KV = newFakeKV() // No merged profile: isolate the alternate-email branch.
			getAlternateEmailsForUserFn = func(_ context.Context, sfid string) ([]alternateEmailRow, error) {
				if sfid != userSFID {
					t.Fatalf("user SFID = %q, want %q", sfid, userSFID)
				}
				return []alternateEmailRow{
					{SFID: "primary", IsActive: nullBool(true), IsPrimary: nullBool(true), EmailAddress: nullString("primary@example.com")},
					{SFID: "alternate", IsActive: nullBool(true), IsVerified: nullBool(true), EmailAddress: nullString("alt@example.com")},
				}, nil
			}
			t.Cleanup(func() {
				_ = db.Close()
				v1DB, v1KV, getAlternateEmailsForUserFn = originalDB, originalKV, originalEmails
				linkEmailIdentityFn = originalLink
			})

			err := syncSingleUser(context.Background(), "dry-run-user", true)
			if !errors.Is(err, tc.wantErr) {
				t.Errorf("syncSingleUser(dryRun=true) error = %v, want %v", err, tc.wantErr)
			}
			if fake.readCtx == nil {
				t.Error("expected Auth0 user read")
			}
			if len(fake.created)+len(fake.updated)+len(fake.linked)+len(fake.unlinked)+len(fake.calls) != 0 {
				t.Fatalf("dry run wrote to Auth0: %+v", fake)
			}
		})
	}
}

func TestCollectEmailLinkCandidates(t *testing.T) {
	origFn := getAlternateEmailsForUserFn
	t.Cleanup(func() { getAlternateEmailsForUserFn = origFn })

	tests := []struct {
		name           string
		rows           []alternateEmailRow
		wantCandidates []emailCandidate
		wantQualifying int
		wantSawPrimary bool
		wantRejected   int
	}{
		{
			name:           "no rows",
			rows:           nil,
			wantCandidates: nil,
			wantQualifying: 0,
			wantSawPrimary: false,
			wantRejected:   0,
		},
		{
			name: "primary row is rejected as a candidate but counts as qualifying",
			rows: []alternateEmailRow{
				{SFID: "ae-1", IsActive: nullBool(true), IsPrimary: nullBool(true), EmailAddress: nullString("primary@example.com")},
			},
			wantCandidates: nil,
			wantQualifying: 1,
			wantSawPrimary: true,
			wantRejected:   1,
		},
		{
			name: "verified non-primary active row is a candidate",
			rows: []alternateEmailRow{
				{SFID: "ae-2", IsActive: nullBool(true), IsVerified: nullBool(true), EmailAddress: nullString("secondary@example.com")},
			},
			wantCandidates: []emailCandidate{{emailSfid: "ae-2", email: "secondary@example.com"}},
			wantQualifying: 1,
			wantSawPrimary: false,
			wantRejected:   0,
		},
		{
			name: "inactive row is rejected and does not qualify",
			rows: []alternateEmailRow{
				{SFID: "ae-3", IsActive: nullBool(false), IsVerified: nullBool(true), EmailAddress: nullString("inactive@example.com")},
			},
			wantCandidates: nil,
			wantQualifying: 0,
			wantSawPrimary: false,
			wantRejected:   1,
		},
		{
			name: "unverified non-primary row is rejected and does not qualify",
			rows: []alternateEmailRow{
				{SFID: "ae-4", IsActive: nullBool(true), IsVerified: nullBool(false), EmailAddress: nullString("unverified@example.com")},
			},
			wantCandidates: nil,
			wantQualifying: 0,
			wantSawPrimary: false,
			wantRejected:   1,
		},
		{
			name: "empty address row is rejected as a candidate but still counts as qualifying",
			rows: []alternateEmailRow{
				{SFID: "ae-5", IsActive: nullBool(true), IsVerified: nullBool(true), EmailAddress: nullString("")},
			},
			wantCandidates: nil,
			wantQualifying: 1,
			wantSawPrimary: false,
			wantRejected:   1,
		},
		{
			name: "duplicate address is deduplicated and rejected",
			rows: []alternateEmailRow{
				{SFID: "ae-6", IsActive: nullBool(true), IsVerified: nullBool(true), EmailAddress: nullString("dup@example.com")},
				{SFID: "ae-7", IsActive: nullBool(true), IsVerified: nullBool(true), EmailAddress: nullString("Dup@Example.com")},
			},
			wantCandidates: []emailCandidate{{emailSfid: "ae-6", email: "dup@example.com"}},
			wantQualifying: 2,
			wantSawPrimary: false,
			wantRejected:   1,
		},
		{
			name: "every rejected row is accounted for in the rejected total",
			rows: []alternateEmailRow{
				{SFID: "ae-8", IsActive: nullBool(true), IsPrimary: nullBool(true), EmailAddress: nullString("primary@example.com")},
				{SFID: "ae-9", IsActive: nullBool(false), IsVerified: nullBool(true), EmailAddress: nullString("inactive@example.com")},
				{SFID: "ae-10", IsActive: nullBool(true), IsVerified: nullBool(true), EmailAddress: nullString("candidate@example.com")},
			},
			wantCandidates: []emailCandidate{{emailSfid: "ae-10", email: "candidate@example.com"}},
			wantQualifying: 2,
			wantSawPrimary: true,
			wantRejected:   2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			getAlternateEmailsForUserFn = func(_ context.Context, _ string) ([]alternateEmailRow, error) {
				return tt.rows, nil
			}

			candidates, qualifying, sawPrimary, rejected, err := collectEmailLinkCandidates(context.Background(), "user-sfid")
			if err != nil {
				t.Fatalf("collectEmailLinkCandidates() error = %v", err)
			}
			if len(candidates) != len(tt.wantCandidates) {
				t.Fatalf("candidates = %+v, want %+v", candidates, tt.wantCandidates)
			}
			for i, c := range candidates {
				if c != tt.wantCandidates[i] {
					t.Errorf("candidates[%d] = %+v, want %+v", i, c, tt.wantCandidates[i])
				}
			}
			if qualifying != tt.wantQualifying {
				t.Errorf("qualifying = %d, want %d", qualifying, tt.wantQualifying)
			}
			if sawPrimary != tt.wantSawPrimary {
				t.Errorf("sawPrimary = %v, want %v", sawPrimary, tt.wantSawPrimary)
			}
			if rejected != tt.wantRejected {
				t.Errorf("rejected = %d, want %d", rejected, tt.wantRejected)
			}
			// The candidates + rejected rows should always account for every
			// fetched row, so emailsSkipped totals in callers stay accurate.
			if len(candidates)+rejected != len(tt.rows) {
				t.Errorf("len(candidates) + rejected = %d, want len(rows) = %d", len(candidates)+rejected, len(tt.rows))
			}
		})
	}
}

func TestCollectWithdrawnEmailAddresses(t *testing.T) {
	origFn := getAllAlternateEmailsForUserFn
	origPrimary := getPrimaryAlternateEmailsForUserFn
	t.Cleanup(func() {
		getAllAlternateEmailsForUserFn = origFn
		getPrimaryAlternateEmailsForUserFn = origPrimary
	})
	getPrimaryAlternateEmailsForUserFn = func(ctx context.Context, userSfid string) ([]alternateEmailRow, error) {
		rows, err := getAllAlternateEmailsForUserFn(ctx, userSfid)
		live := make([]alternateEmailRow, 0, len(rows))
		for _, row := range rows {
			if !row.IsDeleted.Valid || !row.IsDeleted.Bool {
				live = append(live, row)
			}
		}
		return live, err
	}

	tests := []struct {
		name string
		rows []alternateEmailRow
		want map[string]string
	}{
		{
			name: "no rows",
			want: map[string]string{},
		},
		{
			name: "inactive row is withdrawn",
			rows: []alternateEmailRow{
				{SFID: "ae-1", IsActive: nullBool(false), IsVerified: nullBool(true), EmailAddress: nullString("inactive@example.com")},
			},
			want: map[string]string{"inactive@example.com": "inactive@example.com"},
		},
		{
			name: "null active flag is withdrawn",
			rows: []alternateEmailRow{
				{SFID: "ae-1", IsVerified: nullBool(true), EmailAddress: nullString("nullactive@example.com")},
			},
			want: map[string]string{"nullactive@example.com": "nullactive@example.com"},
		},
		{
			name: ".old rename is withdrawn under the original address",
			rows: []alternateEmailRow{
				{SFID: "ae-2", IsActive: nullBool(true), IsVerified: nullBool(true), EmailAddress: nullString("Renamed@Example.com.OLD")},
			},
			want: map[string]string{"renamed@example.com": "Renamed@Example.com"},
		},
		{
			name: "padded .OLD rename is withdrawn",
			rows: []alternateEmailRow{
				{SFID: "ae-padded", IsActive: nullBool(true), EmailAddress: nullString(" Alt@Example.com.OLD ")},
			},
			want: map[string]string{"alt@example.com": "Alt@Example.com"},
		},
		{
			name: "padded withdrawal protected by padded active row",
			rows: []alternateEmailRow{
				{SFID: "ae-old", IsActive: nullBool(true), EmailAddress: nullString(" Alt@Example.com.OLD ")},
				{SFID: "ae-active", IsActive: nullBool(true), EmailAddress: nullString(" alt@example.com ")},
			},
			want: map[string]string{},
		},
		{
			name: "soft-deleted active row is withdrawn",
			rows: []alternateEmailRow{
				{SFID: "ae-3", IsActive: nullBool(true), IsVerified: nullBool(true), IsDeleted: nullBool(true), EmailAddress: nullString("deleted@example.com")},
			},
			want: map[string]string{"deleted@example.com": "deleted@example.com"},
		},
		{
			name: "address re-added on an active row is excluded",
			rows: []alternateEmailRow{
				{SFID: "ae-4", IsActive: nullBool(true), IsVerified: nullBool(true), EmailAddress: nullString("readded@example.com.old")},
				{SFID: "ae-5", IsActive: nullBool(true), IsVerified: nullBool(true), EmailAddress: nullString(" ReAdded@example.com ")},
			},
			want: map[string]string{},
		},
		{
			name: "address held by an active unverified or primary row is excluded",
			rows: []alternateEmailRow{
				{SFID: "ae-6", IsActive: nullBool(false), EmailAddress: nullString("unverified@example.com")},
				{SFID: "ae-7", IsActive: nullBool(true), EmailAddress: nullString("unverified@example.com")},
				{SFID: "ae-8", IsDeleted: nullBool(true), EmailAddress: nullString("primary@example.com")},
				{SFID: "ae-9", IsActive: nullBool(true), IsPrimary: nullBool(true), EmailAddress: nullString("primary@example.com")},
			},
			want: map[string]string{},
		},
		{
			name: "address held only by a soft-deleted active row is not protected",
			rows: []alternateEmailRow{
				{SFID: "ae-10", IsActive: nullBool(false), EmailAddress: nullString("gone@example.com")},
				{SFID: "ae-11", IsActive: nullBool(true), IsDeleted: nullBool(true), EmailAddress: nullString("gone@example.com")},
			},
			want: map[string]string{"gone@example.com": "gone@example.com"},
		},
		{
			name: "empty address is ignored",
			rows: []alternateEmailRow{
				{SFID: "ae-12", IsActive: nullBool(false), EmailAddress: nullString("  ")},
				{SFID: "ae-13", IsActive: nullBool(false)},
				{SFID: "ae-14", IsActive: nullBool(true), EmailAddress: nullString(".old")},
			},
			want: map[string]string{},
		},
		{
			name: "duplicate withdrawn addresses keep the first spelling",
			rows: []alternateEmailRow{
				{SFID: "ae-15", IsActive: nullBool(false), EmailAddress: nullString("Dup@example.com")},
				{SFID: "ae-16", IsDeleted: nullBool(true), EmailAddress: nullString("dup@example.com.old")},
			},
			want: map[string]string{"dup@example.com": "Dup@example.com"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			getAllAlternateEmailsForUserFn = func(_ context.Context, _ string) ([]alternateEmailRow, error) {
				return tt.rows, nil
			}
			got, err := collectWithdrawnEmailAddresses(context.Background(), "user-sfid")
			if err != nil {
				t.Fatalf("collectWithdrawnEmailAddresses() error = %v", err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("collectWithdrawnEmailAddresses() = %v, want %v", got, tt.want)
			}
		})
	}

	t.Run("read error is returned", func(t *testing.T) {
		getAllAlternateEmailsForUserFn = func(_ context.Context, _ string) ([]alternateEmailRow, error) {
			return nil, errors.New("db unavailable")
		}
		if _, err := collectWithdrawnEmailAddresses(context.Background(), "user-sfid"); err == nil {
			t.Fatal("expected error")
		}
	})
}

// TestReconcileAlternateEmailIdentities covers the re-sync reconcile of Auth0
// email identities against v1 rows (lfx-self-serve-ops#1935): withdrawn
// v1-known identities are unlinked, candidates are linked, and identities v1
// never recorded, other providers and active rows are left alone.
func TestReconcileAlternateEmailIdentities(t *testing.T) {
	stubWithdrawalPrimaryRows(t)
	origAll := getAllAlternateEmailsForUserFn
	origLive := getAlternateEmailsForUserFn
	origLink := linkEmailIdentityFn
	origUnlink := unlinkEmailIdentityFn
	t.Cleanup(func() {
		getAllAlternateEmailsForUserFn = origAll
		getAlternateEmailsForUserFn = origLive
		linkEmailIdentityFn = origLink
		unlinkEmailIdentityFn = origUnlink
	})

	socialProfile := map[string]interface{}{"email": "social@example.com"}
	socialIdentity := management.UserIdentity{
		Provider:    auth0.String("google-oauth2"),
		Connection:  auth0.String("google-oauth2"),
		UserID:      auth0.String("google123"),
		ProfileData: &socialProfile,
	}
	newUser := func() *management.User {
		return &management.User{
			ID:    auth0.String("auth0|alice"),
			Email: auth0.String("primary@example.com"),
			Identities: []*management.UserIdentity{
				ptr(newEmailIdentity("w1", "withdrawn@example.com")),
				ptr(newEmailIdentity("o1", "old@example.com")),
				ptr(newEmailIdentity("v2", "v2only@example.com")),
				ptr(newEmailIdentity("u1", "unverified@example.com")),
				ptr(newEmailIdentity("c1", "cand@example.com")),
				&socialIdentity,
			},
		}
	}

	primaryRow := alternateEmailRow{SFID: "ae-p", IsActive: nullBool(true), IsPrimary: nullBool(true), EmailAddress: nullString("primary@example.com")}
	candRow := alternateEmailRow{SFID: "ae-c", IsActive: nullBool(true), IsVerified: nullBool(true), EmailAddress: nullString("cand@example.com")}
	cand2Row := alternateEmailRow{SFID: "ae-c2", IsActive: nullBool(true), IsVerified: nullBool(true), EmailAddress: nullString("cand2@example.com")}
	inactiveRow := alternateEmailRow{SFID: "ae-w", IsActive: nullBool(false), IsVerified: nullBool(true), EmailAddress: nullString("withdrawn@example.com")}
	oldRow := alternateEmailRow{SFID: "ae-o", IsActive: nullBool(true), IsVerified: nullBool(true), EmailAddress: nullString("old@example.com.old")}
	unverifiedRow := alternateEmailRow{SFID: "ae-u", IsActive: nullBool(true), EmailAddress: nullString("unverified@example.com")}
	socialDeletedRow := alternateEmailRow{SFID: "ae-s", IsActive: nullBool(true), IsVerified: nullBool(true), IsDeleted: nullBool(true), EmailAddress: nullString("social@example.com")}
	notLinkedDeletedRow := alternateEmailRow{SFID: "ae-n", IsActive: nullBool(false), IsDeleted: nullBool(true), EmailAddress: nullString("notlinked@example.com")}

	liveRows := []alternateEmailRow{primaryRow, candRow, inactiveRow, oldRow, unverifiedRow}
	allRows := append(append([]alternateEmailRow{}, liveRows...), socialDeletedRow, notLinkedDeletedRow)

	tests := []struct {
		name      string
		allRows   []alternateEmailRow
		allErr    error
		liveRows  []alternateEmailRow
		dryRun    bool
		unlinkErr error

		wantUnlinks []string
		wantLinks   []string
		wantErr     string // substring; "" = no error
	}{
		{
			name:        "withdrawn identities unlinked and candidates linked",
			allRows:     allRows,
			liveRows:    liveRows,
			wantUnlinks: []string{"old@example.com", "withdrawn@example.com"},
			wantLinks:   []string{"cand@example.com"},
		},
		{
			name:     "dry run writes nothing",
			allRows:  allRows,
			liveRows: liveRows,
			dryRun:   true,
		},
		{
			name:        "ambiguous primary still unlinks withdrawn, then returns the gate error",
			allRows:     []alternateEmailRow{candRow, cand2Row, inactiveRow},
			liveRows:    []alternateEmailRow{candRow, cand2Row, inactiveRow},
			wantUnlinks: []string{"withdrawn@example.com"},
			wantErr:     "none is flagged primary",
		},
		{
			name:        "unlink error is returned and linking continues",
			allRows:     allRows,
			liveRows:    liveRows,
			unlinkErr:   errors.New("auth0 down"),
			wantUnlinks: []string{"old@example.com", "withdrawn@example.com"},
			wantLinks:   []string{"cand@example.com"},
			wantErr:     "unlinking email identity o1",
		},
		{
			name:      "withdrawn read error is returned and linking continues",
			allErr:    errors.New("db unavailable"),
			liveRows:  liveRows,
			wantLinks: []string{"cand@example.com"},
			wantErr:   "collecting withdrawn emails",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			getAllAlternateEmailsForUserFn = func(_ context.Context, _ string) ([]alternateEmailRow, error) {
				return tt.allRows, tt.allErr
			}
			getAlternateEmailsForUserFn = func(_ context.Context, _ string) ([]alternateEmailRow, error) {
				return tt.liveRows, nil
			}
			var unlinks, links []string
			unlinkEmailIdentityFn = func(_ context.Context, _ *management.User, email string) error {
				unlinks = append(unlinks, email)
				return tt.unlinkErr
			}
			linkEmailIdentityFn = func(_ context.Context, _ *management.User, email string) (bool, error) {
				links = append(links, email)
				return true, nil
			}

			err := reconcileAlternateEmailIdentities(context.Background(), newUser(), "user-sfid", tt.dryRun)

			if tt.wantErr == "" && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if tt.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErr)) {
				t.Fatalf("error = %v, want substring %q", err, tt.wantErr)
			}
			if !reflect.DeepEqual(unlinks, tt.wantUnlinks) {
				t.Errorf("unlinks = %v, want %v", unlinks, tt.wantUnlinks)
			}
			if !reflect.DeepEqual(links, tt.wantLinks) {
				t.Errorf("links = %v, want %v", links, tt.wantLinks)
			}
		})
	}
}

func TestReadUsernames(t *testing.T) {
	tests := []struct {
		name    string
		content string
		want    []string
	}{
		{
			name:    "simple list",
			content: "alice\nbob\ncarol\n",
			want:    []string{"alice", "bob", "carol"},
		},
		{
			name:    "blank lines and comments skipped",
			content: "alice\n\n# a comment\n  \nbob\n#another\n",
			want:    []string{"alice", "bob"},
		},
		{
			name:    "whitespace trimmed",
			content: "  alice  \n\tbob\t\n",
			want:    []string{"alice", "bob"},
		},
		{
			name:    "empty file",
			content: "",
			want:    nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "users.txt")
			if err := os.WriteFile(path, []byte(tt.content), 0o600); err != nil {
				t.Fatalf("writing test file: %v", err)
			}

			got, err := readUsernames(path)
			if err != nil {
				t.Fatalf("readUsernames() error = %v", err)
			}
			if len(got) != len(tt.want) {
				t.Fatalf("readUsernames() = %+v, want %+v", got, tt.want)
			}
			for i := range got {
				if got[i] != tt.want[i] {
					t.Errorf("readUsernames()[%d] = %q, want %q", i, got[i], tt.want[i])
				}
			}
		})
	}
}

func TestReadUsernamesMissingFile(t *testing.T) {
	if _, err := readUsernames(filepath.Join(t.TempDir(), "does-not-exist.txt")); err == nil {
		t.Fatal("readUsernames() error = nil, want error for missing file")
	}
}

func TestSyncUsersFromFile(t *testing.T) {
	origFn := syncSingleUserFn
	origLimiter := auth0RateLimiter
	t.Cleanup(func() {
		syncSingleUserFn = origFn
		auth0RateLimiter = origLimiter
	})
	// Unthrottled for the test, pacing behavior is exercised elsewhere.
	auth0RateLimiter = rate.NewLimiter(rate.Inf, 1)

	dir := t.TempDir()
	path := filepath.Join(dir, "users.txt")
	content := "alice\n# a comment\n\nbob\ncarol\n"
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("writing test file: %v", err)
	}

	var seen []string
	syncSingleUserFn = func(_ context.Context, username string, _ bool) error {
		seen = append(seen, username)
		if username == "bob" {
			return errors.New("sync failed")
		}
		return nil
	}

	result, err := syncUsersFromFile(context.Background(), path, false)
	if err != nil {
		t.Fatalf("syncUsersFromFile() error = %v", err)
	}

	wantSeen := []string{"alice", "bob", "carol"}
	if len(seen) != len(wantSeen) {
		t.Fatalf("processed users = %+v, want %+v", seen, wantSeen)
	}
	for i := range seen {
		if seen[i] != wantSeen[i] {
			t.Errorf("processed users[%d] = %q, want %q", i, seen[i], wantSeen[i])
		}
	}

	if result.processed != 3 {
		t.Errorf("processed = %d, want 3", result.processed)
	}
	if result.succeeded != 2 {
		t.Errorf("succeeded = %d, want 2", result.succeeded)
	}
	if result.failed != 1 {
		t.Errorf("failed = %d, want 1", result.failed)
	}
}

func TestSyncUsersFromFileContextCancellation(t *testing.T) {
	origFn := syncSingleUserFn
	origLimiter := auth0RateLimiter
	t.Cleanup(func() {
		syncSingleUserFn = origFn
		auth0RateLimiter = origLimiter
	})
	auth0RateLimiter = rate.NewLimiter(rate.Inf, 1)

	dir := t.TempDir()
	path := filepath.Join(dir, "users.txt")
	if err := os.WriteFile(path, []byte("alice\nbob\n"), 0o600); err != nil {
		t.Fatalf("writing test file: %v", err)
	}

	syncSingleUserFn = func(ctx context.Context, _ string, _ bool) error {
		return ctx.Err()
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := syncUsersFromFile(ctx, path, false); err == nil {
		t.Fatal("syncUsersFromFile() error = nil, want error for cancelled context")
	}
}

func TestSyncUsersFromFileStalledUserTimesOut(t *testing.T) {
	origFn := syncSingleUserFn
	origLimiter := auth0RateLimiter
	origTimeout := syncUserTimeout
	t.Cleanup(func() {
		syncSingleUserFn = origFn
		auth0RateLimiter = origLimiter
		syncUserTimeout = origTimeout
	})
	auth0RateLimiter = rate.NewLimiter(rate.Inf, 1)
	syncUserTimeout = 20 * time.Millisecond

	dir := t.TempDir()
	path := filepath.Join(dir, "users.txt")
	if err := os.WriteFile(path, []byte("alice\nbob\n"), 0o600); err != nil {
		t.Fatalf("writing test file: %v", err)
	}

	var seen []string
	syncSingleUserFn = func(ctx context.Context, username string, _ bool) error {
		seen = append(seen, username)
		if username == "alice" {
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}

	result, err := syncUsersFromFile(context.Background(), path, false)
	if err != nil {
		t.Fatalf("syncUsersFromFile() error = %v", err)
	}

	if len(seen) != 2 {
		t.Fatalf("processed users = %+v, want both users attempted", seen)
	}
	if result.failed != 1 {
		t.Errorf("failed = %d, want 1 (the stalled user should be cancelled and counted as failed)", result.failed)
	}
	if result.succeeded != 1 {
		t.Errorf("succeeded = %d, want 1", result.succeeded)
	}
}
