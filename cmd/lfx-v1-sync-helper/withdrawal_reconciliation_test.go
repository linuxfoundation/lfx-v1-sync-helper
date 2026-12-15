// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"testing"

	"github.com/auth0/go-auth0"
	"github.com/auth0/go-auth0/management"
)

func TestWithdrawalReactivatedAddressSnapshot(t *testing.T) {
	stubWithdrawalPrimaryRows(t)
	for _, outcome := range []string{"success", "failure", "dry-run"} {
		t.Run(outcome, func(t *testing.T) {
			origAll, origLive := getAllAlternateEmailsForUserFn, getAlternateEmailsForUserFn
			origUnlink, origLink := unlinkEmailIdentityFn, linkEmailIdentityFn
			t.Cleanup(func() {
				getAllAlternateEmailsForUserFn, getAlternateEmailsForUserFn = origAll, origLive
				unlinkEmailIdentityFn, linkEmailIdentityFn = origUnlink, origLink
			})
			const email = "reactivated@example.com"
			user := &management.User{ID: auth0.String("auth0|alice"), Identities: []*management.UserIdentity{
				ptr(newEmailIdentity("removed", email)), ptr(newEmailIdentity("kept", "other@example.com")),
			}}
			getAllAlternateEmailsForUserFn = func(context.Context, string) ([]alternateEmailRow, error) {
				return []alternateEmailRow{{IsActive: nullBool(false), EmailAddress: nullString(email)}}, nil
			}
			getAlternateEmailsForUserFn = func(context.Context, string) ([]alternateEmailRow, error) {
				return []alternateEmailRow{
					{IsActive: nullBool(true), IsPrimary: nullBool(true), EmailAddress: nullString("primary@example.com")},
					{IsActive: nullBool(true), IsVerified: nullBool(true), EmailAddress: nullString(email)},
				}, nil
			}
			unlinkEmailIdentityFn = func(context.Context, *management.User, string) error {
				if outcome == "failure" {
					return errors.New("unavailable")
				}
				return nil
			}
			linked := false
			linkEmailIdentityFn = func(_ context.Context, snapshot *management.User, address string) (bool, error) {
				// Model linkEmailIdentity's existing-identity short circuit.
				if linkedEmailIdentityUserID(snapshot, address) == "" {
					linked = true
				}
				return true, nil
			}
			err := reconcileAlternateEmailIdentities(t.Context(), user, "user-sfid", outcome == "dry-run")
			if (err != nil) != (outcome == "failure") {
				t.Fatalf("unexpected outcome: %v", err)
			}
			if linked != (outcome == "success") {
				t.Fatalf("relinked = %v", linked)
			}
			if (linkedEmailIdentityUserID(user, email) == "") != (outcome == "success") {
				t.Fatal("wrong snapshot state")
			}
			if linkedEmailIdentityUserID(user, "other@example.com") != "kept" {
				t.Fatal("unrelated identity removed")
			}
		})
	}
}

func TestWithdrawalLogsExcludeAddresses(t *testing.T) {
	stubWithdrawalPrimaryRows(t)
	const email = "private@example.com"
	for _, outcome := range []string{"success", "failure", "dry-run"} {
		t.Run(outcome, func(t *testing.T) {
			var logs strings.Builder
			origLogger, origAll, origLive, origUsers := logger, getAllAlternateEmailsForUserFn, getAlternateEmailsForUserFn, auth0Users
			origUnlink := unlinkEmailIdentityFn
			t.Cleanup(func() {
				logger, getAllAlternateEmailsForUserFn, getAlternateEmailsForUserFn, auth0Users = origLogger, origAll, origLive, origUsers
				unlinkEmailIdentityFn = origUnlink
			})
			logger = slog.New(slog.NewJSONHandler(&logs, nil))
			fake := &fakeAuth0Users{}
			if outcome == "failure" {
				fake.unlinkErr = &mgmtError{status: 429, message: "cannot unlink " + email}
			}
			auth0Users = fake
			unlinkEmailIdentityFn = unlinkEmailIdentity
			getAllAlternateEmailsForUserFn = func(context.Context, string) ([]alternateEmailRow, error) {
				return []alternateEmailRow{{IsActive: nullBool(false), EmailAddress: nullString(email)}}, nil
			}
			getAlternateEmailsForUserFn = func(context.Context, string) ([]alternateEmailRow, error) { return nil, nil }
			user := &management.User{ID: auth0.String("auth0|alice"), Identities: []*management.UserIdentity{ptr(newEmailIdentity("opaque-id", email))}}
			err := reconcileAlternateEmailIdentities(t.Context(), user, "user-sfid", outcome == "dry-run")
			if outcome == "failure" {
				if err == nil || !isRetryableAuth0Error(err) {
					t.Fatalf("retry classification lost: %v", err)
				}
				if strings.Contains(err.Error(), email) {
					t.Fatal("address in returned error")
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(logs.String(), email) {
				t.Fatal("address in withdrawal log")
			}
			if !strings.Contains(logs.String(), "opaque-id") {
				t.Fatal("missing opaque correlation ID")
			}
		})
	}
}

func TestWithdrawalHandlerLogsExcludeAddresses(t *testing.T) {
	for _, operation := range []string{"fetch", "unlink"} {
		t.Run(operation, func(t *testing.T) {
			withdrawalTestDeps(t)
			var logs strings.Builder
			logger = slog.New(slog.NewJSONHandler(&logs, nil))
			const email = "private@example.com"
			lookupMergedUserFn = func(context.Context, string) (*V1User, error) { return &V1User{Username: "alice"}, nil }
			getAlternateEmailsForUserFn = func(context.Context, string) ([]alternateEmailRow, error) { return nil, nil }
			fake := &fakeAuth0Users{users: map[string]*management.User{
				mapUsernameToAuthSub("alice"): {ID: auth0.String(mapUsernameToAuthSub("alice"))},
			}}
			failure := &mgmtError{status: http.StatusTooManyRequests, message: email}
			if operation == "fetch" {
				fake.readErr = failure
			} else {
				unlinkEmailIdentityFn = func(context.Context, *management.User, string) error { return failure }
			}
			auth0Users = fake
			if !handleAlternateEmailDelete(t.Context(), "salesforce-alternate_email__c.row-id", "row-id", map[string]interface{}{
				"sfid": "row-id", "leadorcontactid": "user-id", "alternate_email_address__c": email,
			}) {
				t.Fatal("expected retry")
			}
			if strings.Contains(logs.String(), email) {
				t.Fatal("address in handler log")
			}
			if !strings.Contains(logs.String(), "row-id") {
				t.Fatal("missing row correlation ID")
			}
		})
	}
}

func TestWithdrawalReactivationThroughRealLink(t *testing.T) {
	stubWithdrawalPrimaryRows(t)
	for _, outcome := range []string{"stale", "current", "read-error"} {
		t.Run(outcome, func(t *testing.T) {
			origAll, origLive, origUsers := getAllAlternateEmailsForUserFn, getAlternateEmailsForUserFn, auth0Users
			origUnlink, origLink := unlinkEmailIdentityFn, linkEmailIdentityFn
			t.Cleanup(func() {
				getAllAlternateEmailsForUserFn, getAlternateEmailsForUserFn, auth0Users = origAll, origLive, origUsers
				unlinkEmailIdentityFn, linkEmailIdentityFn = origUnlink, origLink
			})
			const email = "reactivated@example.com"
			user := &management.User{ID: auth0.String("auth0|alice"), Identities: []*management.UserIdentity{ptr(newEmailIdentity("old-id", email))}}
			// Search retains an independent pre-unlink copy; user-ID reads do not.
			stale := &management.User{ID: user.ID, Identities: append([]*management.UserIdentity(nil), user.Identities...)}
			current := &management.User{ID: user.ID}
			if outcome == "current" {
				current.Identities = stale.Identities
			}
			fake := &fakeAuth0Users{users: map[string]*management.User{user.GetID(): current}, searchUsers: []*management.User{stale}}
			if outcome == "read-error" {
				fake.readErr = errors.New("read unavailable")
			}
			auth0Users = fake
			unlinkEmailIdentityFn, linkEmailIdentityFn = unlinkEmailIdentity, linkEmailIdentity
			getAllAlternateEmailsForUserFn = func(context.Context, string) ([]alternateEmailRow, error) {
				return []alternateEmailRow{{IsActive: nullBool(false), EmailAddress: nullString(email)}}, nil
			}
			getAlternateEmailsForUserFn = func(context.Context, string) ([]alternateEmailRow, error) {
				return []alternateEmailRow{
					{IsActive: nullBool(true), IsPrimary: nullBool(true), EmailAddress: nullString("primary@example.com")},
					{IsActive: nullBool(true), IsVerified: nullBool(true), EmailAddress: nullString(email)},
				}, nil
			}
			err := reconcileAlternateEmailIdentities(t.Context(), user, "user-id", false)
			if (err != nil) != (outcome == "read-error") {
				t.Fatalf("unexpected error: %v", err)
			}
			if (len(fake.linked) == 1) != (outcome == "stale") {
				t.Fatalf("link calls = %v", fake.linked)
			}
			if outcome == "read-error" && len(fake.created) != 0 {
				t.Fatal("created after failed ownership read")
			}
		})
	}
}

func TestWithdrawalPaddedCandidateAndEntry(t *testing.T) {
	withdrawalTestDeps(t)
	stubWithdrawalPrimaryRows(t)
	origAll, origLink := getAllAlternateEmailsForUserFn, linkEmailIdentityFn
	t.Cleanup(func() { getAllAlternateEmailsForUserFn, linkEmailIdentityFn = origAll, origLink })
	const email = "alt@example.com"
	getAllAlternateEmailsForUserFn = func(context.Context, string) ([]alternateEmailRow, error) {
		return []alternateEmailRow{{IsActive: nullBool(true), EmailAddress: nullString(" Alt@Example.com.OLD ")}}, nil
	}
	getAlternateEmailsForUserFn = func(context.Context, string) ([]alternateEmailRow, error) {
		// Allocate fresh rows so normalization cannot accidentally leak between reads.
		return []alternateEmailRow{
			{IsActive: nullBool(true), IsPrimary: nullBool(true), EmailAddress: nullString("primary@example.com")},
			{IsActive: nullBool(true), IsVerified: nullBool(true), EmailAddress: nullString(" Alt@Example.com.OLD ")},
		}, nil
	}
	unlinks := 0
	unlinkEmailIdentityFn = func(_ context.Context, _ *management.User, address string) error {
		if !strings.EqualFold(address, email) {
			t.Fatalf("wrong unlink address: %q", address)
		}
		unlinks++
		return nil
	}
	linkEmailIdentityFn = func(context.Context, *management.User, string) (bool, error) {
		t.Fatal("linked withdrawn candidate")
		return false, nil
	}
	user := &management.User{ID: auth0.String(mapUsernameToAuthSub("alice")), Identities: []*management.UserIdentity{ptr(newEmailIdentity("opaque", email))}}
	if err := reconcileAlternateEmailIdentities(t.Context(), user, "user-id", false); err != nil {
		t.Fatal(err)
	}
	lookupMergedUserFn = func(context.Context, string) (*V1User, error) { return &V1User{Username: "alice"}, nil }
	auth0Users = &fakeAuth0Users{users: map[string]*management.User{user.GetID(): user}}
	if handleAlternateEmailUpdate(t.Context(), "salesforce-alternate_email__c.row-id", map[string]any{
		"sfid": "row-id", "leadorcontactid": "user-id", "active__c": true, "alternate_email_address__c": " Alt@Example.com.OLD ",
	}) {
		t.Fatal("unexpected retry")
	}
	if unlinks != 2 {
		t.Fatalf("unlink calls = %d, want reconcile and live entry", unlinks)
	}
}

func TestWithdrawalPrimaryOwnershipRecheck(t *testing.T) {
	for _, outcome := range []string{"held", "withdrawn", "replica-or-error"} {
		t.Run(outcome, func(t *testing.T) {
			withdrawalTestDeps(t)
			const email = "alt@example.com"
			lookupMergedUserFn = func(context.Context, string) (*V1User, error) { return &V1User{Username: "alice"}, nil }
			getAlternateEmailsForUserFn = func(context.Context, string) ([]alternateEmailRow, error) {
				return []alternateEmailRow{{SFID: "other", IsActive: nullBool(true), EmailAddress: nullString(email)}}, nil
			}
			getPrimaryAlternateEmailsForUserFn = func(_ context.Context, _ string) ([]alternateEmailRow, error) {
				if outcome == "replica-or-error" {
					return nil, errors.New("primary not verified")
				}
				return []alternateEmailRow{{SFID: "other", IsActive: nullBool(outcome == "held"), EmailAddress: nullString(email)}}, nil
			}
			auth0Users = &fakeAuth0Users{users: map[string]*management.User{mapUsernameToAuthSub("alice"): {ID: auth0.String(mapUsernameToAuthSub("alice"))}}}
			unlinked := false
			unlinkEmailIdentityFn = func(context.Context, *management.User, string) error { unlinked = true; return nil }
			retry := handleAlternateEmailDelete(t.Context(), "salesforce-alternate_email__c.own", "own", map[string]any{
				"leadorcontactid": "user-id", "alternate_email_address__c": email,
			})
			if retry != (outcome == "replica-or-error") || unlinked != (outcome == "withdrawn") {
				t.Fatalf("retry=%v unlinked=%v", retry, unlinked)
			}
		})
	}
}

func TestWithdrawalCleanupPrimaryOwnership(t *testing.T) {
	for _, outcome := range []string{"held", "withdrawn", "read-error"} {
		t.Run(outcome, func(t *testing.T) {
			origAll, origPrimary := getAllAlternateEmailsForUserFn, getPrimaryAlternateEmailsForUserFn
			t.Cleanup(func() { getAllAlternateEmailsForUserFn, getPrimaryAlternateEmailsForUserFn = origAll, origPrimary })
			getAllAlternateEmailsForUserFn = func(context.Context, string) ([]alternateEmailRow, error) {
				return []alternateEmailRow{
					{SFID: "old-a", IsActive: nullBool(false), EmailAddress: nullString("a@example.com")},
					{SFID: "old-b", IsActive: nullBool(false), EmailAddress: nullString("b@example.com")},
					{SFID: "stale-a", IsActive: nullBool(true), EmailAddress: nullString("a@example.com")},
					{SFID: "stale-b", IsActive: nullBool(true), EmailAddress: nullString("b@example.com")},
				}, nil
			}
			reads := 0
			getPrimaryAlternateEmailsForUserFn = func(context.Context, string) ([]alternateEmailRow, error) {
				reads++
				if outcome == "read-error" {
					return nil, errors.New("primary ownership requires a primary v1 database source")
				}
				return []alternateEmailRow{
					{SFID: "current-a", IsActive: nullBool(outcome == "held"), EmailAddress: nullString(" A@example.com ")},
					{SFID: "current-b", IsActive: nullBool(outcome == "held"), EmailAddress: nullString("b@example.com")},
				}, nil
			}
			withdrawn, err := collectWithdrawnEmailAddresses(t.Context(), "user-id")
			if reads != 1 {
				t.Fatalf("primary reads = %d, want one", reads)
			}
			if outcome == "read-error" {
				if err == nil || !strings.Contains(err.Error(), "requires a primary") {
					t.Fatalf("diagnostic lost: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			want := 0
			if outcome == "withdrawn" {
				want = 2
			}
			if len(withdrawn) != want {
				t.Fatalf("withdrawn count = %d, want %d", len(withdrawn), want)
			}
		})
	}
}

func TestWithdrawalPrimaryFailureDiagnostic(t *testing.T) {
	withdrawalTestDeps(t)
	var logs strings.Builder
	logger = slog.New(slog.NewJSONHandler(&logs, nil))
	lookupMergedUserFn = func(context.Context, string) (*V1User, error) { return &V1User{Username: "alice"}, nil }
	getAlternateEmailsForUserFn = func(context.Context, string) ([]alternateEmailRow, error) {
		return []alternateEmailRow{{SFID: "other", IsActive: nullBool(true), EmailAddress: nullString("alt@example.com")}}, nil
	}
	getPrimaryAlternateEmailsForUserFn = func(context.Context, string) ([]alternateEmailRow, error) {
		return nil, errors.New("alternate email ownership requires a primary v1 database source")
	}
	if !handleAlternateEmailDelete(t.Context(), "salesforce-alternate_email__c.own", "own", map[string]any{
		"leadorcontactid": "user-id", "alternate_email_address__c": "alt@example.com",
	}) {
		t.Fatal("expected retry")
	}
	if !strings.Contains(logs.String(), "requires a primary v1 database source") || strings.Contains(logs.String(), "Auth0 withdrawal request failed") {
		t.Fatal("misleading primary failure diagnostic")
	}
}

// stubWithdrawalPrimaryRows models a primary snapshot at the withdrawal read,
// separate from the later link-candidate query. Individual freshness tests inject
// their own independent primary result instead.
func stubWithdrawalPrimaryRows(t *testing.T) {
	t.Helper()
	orig := getPrimaryAlternateEmailsForUserFn
	t.Cleanup(func() { getPrimaryAlternateEmailsForUserFn = orig })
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
}

func TestWithdrawalReplicaMissPreservesUnverifiedReplacement(t *testing.T) {
	withdrawalTestDeps(t)
	origAll := getAllAlternateEmailsForUserFn
	t.Cleanup(func() { getAllAlternateEmailsForUserFn = origAll })
	const email = "alt@example.com"
	getAlternateEmailsForUserFn = func(context.Context, string) ([]alternateEmailRow, error) { return nil, nil }
	getAllAlternateEmailsForUserFn = func(context.Context, string) ([]alternateEmailRow, error) {
		return []alternateEmailRow{{SFID: "own", IsActive: nullBool(false), EmailAddress: nullString(email)}}, nil
	}
	getPrimaryAlternateEmailsForUserFn = func(context.Context, string) ([]alternateEmailRow, error) {
		return []alternateEmailRow{{SFID: "replacement", IsActive: nullBool(true), IsVerified: nullBool(false), EmailAddress: nullString(email)}}, nil
	}
	lookupMergedUserFn = func(context.Context, string) (*V1User, error) { return &V1User{Username: "alice"}, nil }
	unlinkEmailIdentityFn = func(context.Context, *management.User, string) error { t.Fatal("unlinked owned address"); return nil }
	if handleAlternateEmailDelete(t.Context(), "salesforce-alternate_email__c.own", "own", map[string]any{
		"leadorcontactid": "user-id", "alternate_email_address__c": email,
	}) {
		t.Fatal("unexpected retry")
	}
	withdrawn, err := collectWithdrawnEmailAddresses(t.Context(), "user-id")
	if err != nil || len(withdrawn) != 0 {
		t.Fatalf("owned address selected: %v %v", withdrawn, err)
	}
	getPrimaryAlternateEmailsForUserFn = func(context.Context, string) ([]alternateEmailRow, error) {
		return nil, errors.New("primary unavailable")
	}
	if !handleAlternateEmailDelete(t.Context(), "salesforce-alternate_email__c.own", "own", map[string]any{
		"leadorcontactid": "user-id", "alternate_email_address__c": email,
	}) {
		t.Fatal("missing primary must retry despite empty replica")
	}
	if _, err := collectWithdrawnEmailAddresses(t.Context(), "user-id"); err == nil {
		t.Fatal("missing primary must fail cleanup despite empty replica")
	}
}

func TestWithdrawalSameRowReactivationBeforeRedelivery(t *testing.T) {
	for _, verified := range []bool{false, true} {
		for _, withdrawnAgain := range []bool{false, true} {
			t.Run(fmt.Sprintf("verified=%v/withdrawn-again=%v", verified, withdrawnAgain), func(t *testing.T) {
				withdrawalTestDeps(t)
				const email = "restored@example.com"
				lookupMergedUserFn = func(context.Context, string) (*V1User, error) { return &V1User{Username: "alice"}, nil }
				getPrimaryAlternateEmailsForUserFn = func(context.Context, string) ([]alternateEmailRow, error) {
					return []alternateEmailRow{{SFID: "own", IsActive: nullBool(!withdrawnAgain), IsVerified: nullBool(verified), EmailAddress: nullString(email)}}, nil
				}
				auth0Users = &fakeAuth0Users{users: map[string]*management.User{mapUsernameToAuthSub("alice"): {ID: auth0.String(mapUsernameToAuthSub("alice"))}}}
				unlinked := false
				unlinkEmailIdentityFn = func(context.Context, *management.User, string) error { unlinked = true; return nil }
				if handleAlternateEmailDelete(t.Context(), "salesforce-alternate_email__c.own", "own", map[string]any{
					"leadorcontactid": "user-id", "alternate_email_address__c": email + ".old",
				}) {
					t.Fatal("unexpected retry")
				}
				if unlinked != withdrawnAgain {
					t.Fatalf("unlinked=%v, withdrawn again=%v", unlinked, withdrawnAgain)
				}
			})
		}
	}
}
