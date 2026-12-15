// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
)

// fakeIdentityV1 is an in-memory v1 user for the identity handler tests. Its
// PATCH /emails keeps every stored primary flag, as user-service does for
// non-/me callers (setPrimaryEmailStatuses), so a test cannot pass by
// "swapping" the primary through that route. Unknown addresses have their
// supplied IsPrimary replaced with false, and the write is rejected with a
// 400 unless the stored roster holds exactly one primary (validateEmailsCount).
type fakeIdentityV1 struct {
	emails      []v1UserEmail
	writes      []string
	nextID      int
	failBySFID  map[string]error
	preferences []v1EmailPreference
}

func (f *fakeIdentityV1) find(address string) *v1UserEmail {
	return findV1Email(f.emails, address)
}

func (f *fakeIdentityV1) primaries() []string {
	var out []string
	for _, e := range f.emails {
		if e.IsPrimary {
			out = append(out, strings.ToLower(e.EmailAddress))
		}
	}
	return out
}

// installIdentityStubs replaces the identity handlers' v1/v2 dependencies.
// v2 is the account the auth service returns; a nil v2 means "user not found".
func installIdentityStubs(t *testing.T, v1 *fakeIdentityV1, v2 *v2Account, v1SFID string) {
	t.Helper()
	origResolve, origRead := resolveV1UserSFIDByUsernameFn, readV2UserAccount
	origGet, origPatch, origPatchBySFID := getV1UserEmails, patchV1UserEmails, patchV1UserEmailBySFID
	t.Cleanup(func() {
		resolveV1UserSFIDByUsernameFn, readV2UserAccount = origResolve, origRead
		getV1UserEmails, patchV1UserEmails, patchV1UserEmailBySFID = origGet, origPatch, origPatchBySFID
	})
	resolveV1UserSFIDByUsernameFn = func(context.Context, string) (string, error) { return v1SFID, nil }
	readV2UserAccount = func(context.Context, string) (v2Account, error) {
		if v2 == nil {
			return v2Account{}, errAuthServiceUserNotFound
		}
		return *v2, nil
	}
	getV1UserEmails = func(context.Context, string) ([]v1UserEmail, error) {
		return append([]v1UserEmail(nil), v1.emails...), nil
	}
	patchV1UserEmails = func(_ context.Context, _ string, patches []v1EmailPatch) error {
		primaries := 0
		for _, e := range v1.emails {
			if e.IsPrimary {
				primaries++
			}
		}
		if primaries != 1 {
			v1.writes = append(v1.writes, "patch-emails-rejected")
			return errors.New("user-service returned status 400")
		}
		for _, p := range patches {
			v1.writes = append(v1.writes, "patch-emails")
			row := v1.find(p.EmailAddress)
			if row == nil {
				v1.nextID++
				v1.emails = append(v1.emails, v1UserEmail{ID: fmt.Sprintf("a2gNEW%012d", v1.nextID), EmailAddress: strings.ToLower(p.EmailAddress), Active: true})
				row = &v1.emails[len(v1.emails)-1]
			}
			if p.Active != nil {
				row.Active = *p.Active
			}
			if p.IsVerified != nil {
				row.IsVerified = *p.IsVerified
			}
		}
		return nil
	}
	patchV1UserEmailBySFID = func(_ context.Context, _ string, emailSFID string, p v1EmailPatch) error {
		v1.writes = append(v1.writes, "patch-by-sfid:"+emailSFID)
		if err := v1.failBySFID[emailSFID]; err != nil {
			return err
		}
		for i := range v1.emails {
			if v1.emails[i].ID != emailSFID {
				continue
			}
			if p.IsPrimary != nil {
				v1.emails[i].IsPrimary = *p.IsPrimary
			}
			if p.Active != nil {
				v1.emails[i].Active = *p.Active
			}
			if p.IsVerified != nil {
				v1.emails[i].IsVerified = *p.IsVerified
			}
			return nil
		}
		return errV1UserServiceNotFound
	}
}

func identityTestEvent(t *testing.T, data any) identityEvent {
	t.Helper()
	raw, err := json.Marshal(data)
	if err != nil {
		t.Fatal(err)
	}
	return identityEvent{OccurredAt: "2026-12-02T23:10:49Z", User: identityEventUser{Sub: "auth0|identitytest", Username: "identitytest"}, Data: raw}
}

func v2With(primary string, verified ...string) *v2Account {
	account := &v2Account{Primary: strings.ToLower(primary), Verified: map[string]string{}}
	for _, v := range verified {
		account.Verified[strings.ToLower(v)] = v
	}
	return account
}

func row(id, address string, primary, verified, active bool) v1UserEmail {
	return v1UserEmail{ID: id, EmailAddress: address, IsPrimary: primary, IsVerified: verified, Active: active}
}

// --- email_added ---

func TestEmailAddedInsertsAndReplayIsNoop(t *testing.T) {
	v1 := &fakeIdentityV1{emails: []v1UserEmail{row("a2g1", "jdoe@example.test", true, true, true)}}
	installIdentityStubs(t, v1, v2With("jdoe@example.test", "jdoe@example.test", "New@Example.test"), identityTestUserSFID)
	evt := identityTestEvent(t, identityEmailData{Email: "New@Example.test"})

	if err := processEmailAdded(context.Background(), evt); err != nil {
		t.Fatal(err)
	}
	added := v1.find("new@example.test")
	if added == nil || !added.Active || !added.IsVerified || added.IsPrimary {
		t.Fatalf("added row = %+v", added)
	}
	if len(v1.emails) != 2 || len(v1.writes) != 1 {
		t.Fatalf("emails = %+v writes = %v", v1.emails, v1.writes)
	}

	if err := processEmailAdded(context.Background(), evt); err != nil {
		t.Fatal(err)
	}
	if len(v1.emails) != 2 || len(v1.writes) != 1 {
		t.Fatalf("replay must not write or create rows: emails = %d writes = %v", len(v1.emails), v1.writes)
	}
}

func TestEmailAddedReactivatesInactiveRow(t *testing.T) {
	v1 := &fakeIdentityV1{emails: []v1UserEmail{
		row("a2g1", "jdoe@example.test", true, true, true),
		row("a2g2", "back@example.test", false, false, false),
	}}
	installIdentityStubs(t, v1, v2With("jdoe@example.test", "jdoe@example.test", "back@example.test"), identityTestUserSFID)
	if err := processEmailAdded(context.Background(), identityTestEvent(t, identityEmailData{Email: "back@example.test"})); err != nil {
		t.Fatal(err)
	}
	r := v1.find("back@example.test")
	if !r.Active || !r.IsVerified || len(v1.emails) != 2 {
		t.Fatalf("row = %+v, rows = %d", r, len(v1.emails))
	}
}

func TestEmailAddedSkipsWhenAlreadyMatching(t *testing.T) {
	v1 := &fakeIdentityV1{emails: []v1UserEmail{row("a2g1", "jdoe@example.test", true, true, true), row("a2g2", "x@example.test", false, true, true)}}
	installIdentityStubs(t, v1, v2With("jdoe@example.test", "jdoe@example.test", "x@example.test"), identityTestUserSFID)
	if err := processEmailAdded(context.Background(), identityTestEvent(t, identityEmailData{Email: "X@example.test"})); err != nil {
		t.Fatal(err)
	}
	if len(v1.writes) != 0 {
		t.Fatalf("writes = %v", v1.writes)
	}
}

func TestEmailAddedRestoresSingleWrongPrimary(t *testing.T) {
	for _, alreadyAdded := range []bool{false, true} {
		t.Run(fmt.Sprintf("already_added=%t", alreadyAdded), func(t *testing.T) {
			v1 := &fakeIdentityV1{emails: []v1UserEmail{
				row("a2gOld", "old@example.test", true, true, true),
				row("a2gPrimary", "primary@example.test", false, true, true),
			}}
			if alreadyAdded {
				v1.emails = append(v1.emails, row("a2gAdded", "added@example.test", false, true, true))
			}
			installIdentityStubs(t, v1, v2With("primary@example.test", "old@example.test", "primary@example.test", "added@example.test"), identityTestUserSFID)
			evt := identityTestEvent(t, identityEmailData{Email: "added@example.test"})
			if err := processEmailAdded(context.Background(), evt); err != nil {
				t.Fatal(err)
			}
			if p := v1.primaries(); len(p) != 1 || p[0] != "primary@example.test" {
				t.Fatalf("primaries = %v", p)
			}
			if r := v1.find("added@example.test"); r == nil || !r.Active || !r.IsVerified {
				t.Fatalf("added row = %+v", r)
			}
			writes, rows := len(v1.writes), len(v1.emails)
			if writes < 2 {
				t.Fatalf("wrong primary was not promoted/demoted: %v", v1.writes)
			}
			if err := processEmailAdded(context.Background(), evt); err != nil || len(v1.writes) != writes || len(v1.emails) != rows {
				t.Fatalf("replay err=%v writes=%v", err, v1.writes)
			}
		})
	}
}

func TestEmailAddedStaleWhenNoLongerVerifiedInV2(t *testing.T) {
	v1 := &fakeIdentityV1{emails: []v1UserEmail{row("a2g1", "jdoe@example.test", true, true, true)}}
	installIdentityStubs(t, v1, v2With("jdoe@example.test", "jdoe@example.test"), identityTestUserSFID)
	if err := processEmailAdded(context.Background(), identityTestEvent(t, identityEmailData{Email: "gone@example.test"})); err != nil {
		t.Fatal(err)
	}
	if len(v1.writes) != 0 || len(v1.emails) != 1 {
		t.Fatalf("a stale add must not write: writes = %v", v1.writes)
	}
}

func TestEmailAddedRetriesWhileV1HasSeveralPrimaries(t *testing.T) {
	// Without a verified v2 primary, a bulk insert cannot repair two primaries.
	v1 := &fakeIdentityV1{emails: []v1UserEmail{
		row("a2g1", "old@example.test", true, true, true),
		row("a2g2", "new@example.test", true, true, true),
	}}
	installIdentityStubs(t, v1, v2With("", "added@example.test"), identityTestUserSFID)
	err := processEmailAdded(context.Background(), identityTestEvent(t, identityEmailData{Email: "added@example.test"}))
	if !errors.Is(err, errIdentityRetryLater) {
		t.Fatalf("err = %v, want errIdentityRetryLater", err)
	}
	if len(v1.writes) != 0 {
		t.Fatalf("writes = %v, want none while v1 has several primaries", v1.writes)
	}

	// Once v2 provides a verified target, the add completes the primary move.
	installIdentityStubs(t, v1, v2With("new@example.test", "new@example.test", "old@example.test", "added@example.test"), identityTestUserSFID)
	if err := processEmailAdded(context.Background(), identityTestEvent(t, identityEmailData{Email: "added@example.test"})); err != nil {
		t.Fatal(err)
	}
	if p := v1.primaries(); len(p) != 1 || p[0] != "new@example.test" {
		t.Fatalf("primaries = %v", p)
	}
	if r := v1.find("added@example.test"); r == nil || !r.Active || !r.IsVerified {
		t.Fatalf("added row = %+v", r)
	}
}

func TestEmailAddedRestoresMissingPrimary(t *testing.T) {
	for _, primaryExists := range []bool{false, true} {
		for _, addingPrimary := range []bool{false, true} {
			t.Run(fmt.Sprintf("primary_exists=%t/adding_primary=%t", primaryExists, addingPrimary), func(t *testing.T) {
				v1 := &fakeIdentityV1{emails: []v1UserEmail{row("a2gOld", "old@example.test", false, true, true)}}
				if primaryExists {
					v1.emails = append(v1.emails, row("a2gPrimary", "primary@example.test", false, false, false))
				}
				installIdentityStubs(t, v1, v2With("primary@example.test", "old@example.test", "primary@example.test", "added@example.test"), identityTestUserSFID)
				address := "added@example.test"
				if addingPrimary {
					address = "primary@example.test"
				}
				evt := identityTestEvent(t, identityEmailData{Email: address})
				if err := processEmailAdded(context.Background(), evt); err != nil {
					t.Fatal(err)
				}
				if p := v1.primaries(); len(p) != 1 || p[0] != "primary@example.test" {
					t.Fatalf("primaries = %v", p)
				}
				for _, email := range []string{address, "primary@example.test"} {
					if r := v1.find(email); r == nil || !r.Active || !r.IsVerified {
						t.Fatalf("expected active, verified row for %s: %+v", email, r)
					}
				}
				writes := len(v1.writes)
				if err := processEmailAdded(context.Background(), evt); err != nil || len(v1.writes) != writes {
					t.Fatalf("replay: err=%v, writes=%v", err, v1.writes)
				}
			})
		}
	}
}

func TestEmailAddedMissingPrimaryRetriesWithoutVerifiedV2Primary(t *testing.T) {
	for _, primary := range []string{"", "unverified@example.test"} {
		t.Run(primary, func(t *testing.T) {
			v1 := &fakeIdentityV1{emails: []v1UserEmail{row("a2gOld", "old@example.test", false, true, true)}}
			installIdentityStubs(t, v1, v2With(primary, "added@example.test"), identityTestUserSFID)
			err := processEmailAdded(context.Background(), identityTestEvent(t, identityEmailData{Email: "added@example.test"}))
			if !errors.Is(err, errIdentityRetryLater) || len(v1.writes) != 0 {
				t.Fatalf("err=%v, writes=%v; want retry without writes", err, v1.writes)
			}
		})
	}
}

func TestEmailAddedRetriesFailedPrimaryRestoration(t *testing.T) {
	v1 := &fakeIdentityV1{emails: []v1UserEmail{row("a2gPrimary", "primary@example.test", false, true, true)},
		failBySFID: map[string]error{"a2gPrimary": errors.New("temporary failure")}}
	installIdentityStubs(t, v1, v2With("primary@example.test", "primary@example.test", "added@example.test"), identityTestUserSFID)
	evt := identityTestEvent(t, identityEmailData{Email: "added@example.test"})
	if err := processEmailAdded(context.Background(), evt); err == nil || errors.Is(err, errIdentityPermanent) {
		t.Fatalf("err=%v, want retryable failure", err)
	}
	if v1.find("added@example.test") != nil {
		t.Fatal("addition must wait for primary restoration")
	}
	delete(v1.failBySFID, "a2gPrimary")
	if err := processEmailAdded(context.Background(), evt); err != nil {
		t.Fatal(err)
	}
	if r := v1.find("added@example.test"); r == nil || !r.Active || !r.IsVerified {
		t.Fatalf("added row = %+v", r)
	}
}

func TestEmailAddedRetriesAdditionAfterPrimaryRestoration(t *testing.T) {
	for _, reactivating := range []bool{false, true} {
		t.Run(fmt.Sprintf("reactivating=%t", reactivating), func(t *testing.T) {
			v1 := &fakeIdentityV1{emails: []v1UserEmail{row("a2gPrimary", "primary@example.test", false, true, true)}}
			if reactivating {
				v1.emails = append(v1.emails, row("a2gAdded", "added@example.test", false, false, false))
			}
			installIdentityStubs(t, v1, v2With("primary@example.test", "primary@example.test", "added@example.test"), identityTestUserSFID)
			patch := patchV1UserEmails
			patchV1UserEmails = func(context.Context, string, []v1EmailPatch) error {
				return errors.New("temporary addition failure")
			}
			evt := identityTestEvent(t, identityEmailData{Email: "added@example.test"})
			if err := processEmailAdded(context.Background(), evt); err == nil || errors.Is(err, errIdentityPermanent) {
				t.Fatalf("err=%v, want retryable addition failure", err)
			}
			if p := v1.primaries(); len(p) != 1 || p[0] != "primary@example.test" {
				t.Fatalf("primary must already be restored: %v", p)
			}
			if r := v1.find("added@example.test"); r != nil && r.Active {
				t.Fatalf("failed addition unexpectedly active: %+v", r)
			}
			patchV1UserEmails = patch
			if err := processEmailAdded(context.Background(), evt); err != nil {
				t.Fatal(err)
			}
			if r := v1.find("added@example.test"); r == nil || !r.Active || !r.IsVerified || r.IsPrimary {
				t.Fatalf("added row = %+v", r)
			}
			if p := v1.primaries(); len(p) != 1 || p[0] != "primary@example.test" {
				t.Fatalf("primaries = %v", p)
			}
		})
	}
}

func TestEmailAddedSkipsWithoutV1UserOrV2Account(t *testing.T) {
	v1 := &fakeIdentityV1{}
	installIdentityStubs(t, v1, v2With("", "x@example.test"), "")
	if err := processEmailAdded(context.Background(), identityTestEvent(t, identityEmailData{Email: "x@example.test"})); err != nil {
		t.Fatalf("no v1 user: %v", err)
	}
	installIdentityStubs(t, v1, nil, identityTestUserSFID)
	if err := processEmailAdded(context.Background(), identityTestEvent(t, identityEmailData{Email: "x@example.test"})); err != nil {
		t.Fatalf("no v2 account: %v", err)
	}
	if len(v1.writes) != 0 {
		t.Fatalf("writes = %v", v1.writes)
	}
}

func TestEmailAddedMalformedDataAndErrors(t *testing.T) {
	v1 := &fakeIdentityV1{}
	installIdentityStubs(t, v1, v2With("", "x@example.test"), identityTestUserSFID)
	if err := processEmailAdded(context.Background(), identityTestEvent(t, map[string]string{})); !errors.Is(err, errIdentityMalformed) {
		t.Fatalf("missing email: %v", err)
	}
	readV2UserAccount = func(context.Context, string) (v2Account, error) { return v2Account{}, errors.New("unavailable") }
	err := processEmailAdded(context.Background(), identityTestEvent(t, identityEmailData{Email: "x@example.test"}))
	if err == nil || errors.Is(err, errIdentityPermanent) {
		t.Fatalf("auth-service outage must be transient: %v", err)
	}
	readV2UserAccount = func(context.Context, string) (v2Account, error) { return *v2With("", "x@example.test"), nil }
	getV1UserEmails = func(context.Context, string) ([]v1UserEmail, error) { return nil, errV1UserServiceNotFound }
	if err := processEmailAdded(context.Background(), identityTestEvent(t, identityEmailData{Email: "x@example.test"})); err != nil {
		t.Fatalf("v1 user 404 must be skipped: %v", err)
	}
}

// --- email_removed ---

func TestEmailRemovedDeactivatesAndReplayIsNoop(t *testing.T) {
	v1 := &fakeIdentityV1{emails: []v1UserEmail{row("a2g1", "jdoe@example.test", true, true, true), row("a2g2", "old@example.test", false, true, true)}}
	installIdentityStubs(t, v1, v2With("jdoe@example.test", "jdoe@example.test"), identityTestUserSFID)
	evt := identityTestEvent(t, identityEmailData{Email: "Old@example.test"})
	if err := processEmailRemoved(context.Background(), evt); err != nil {
		t.Fatal(err)
	}
	if r := v1.find("old@example.test"); r.Active || len(v1.emails) != 2 {
		t.Fatalf("row = %+v", r)
	}
	if len(v1.writes) != 1 || v1.writes[0] != "patch-by-sfid:a2g2" {
		t.Fatalf("writes = %v", v1.writes)
	}
	if err := processEmailRemoved(context.Background(), evt); err != nil {
		t.Fatal(err)
	}
	if len(v1.writes) != 1 {
		t.Fatalf("replay must not write: %v", v1.writes)
	}
}

func TestEmailRemovedRetriesWithoutEmailArray(t *testing.T) {
	for name, data := range map[string]string{
		"missing emails": `{"success":true,"data":{}}`,
		"null emails":    `{"success":true,"data":{"emails":null}}`,
	} {
		t.Run(name, func(t *testing.T) {
			v1 := &fakeIdentityV1{emails: []v1UserEmail{
				row("a2g1", "primary@example.test", true, true, true),
				row("a2g2", "removed@example.test", false, true, true),
			}}
			installIdentityStubs(t, v1, v2With("", ""), identityTestUserSFID)
			readV2UserAccount = func(context.Context, string) (v2Account, error) {
				return parseUserAccountReadResponse([]byte(data))
			}
			getV1UserEmails = func(context.Context, string) ([]v1UserEmail, error) {
				t.Fatal("malformed current v2 state must stop processing before the v1 read")
				return nil, nil
			}
			err := processEmailRemoved(context.Background(), identityTestEvent(t, identityEmailData{Email: "removed@example.test"}))
			if err == nil || errors.Is(err, errIdentityPermanent) {
				t.Fatalf("err = %v, want a retryable error", err)
			}
			if len(v1.writes) != 0 || !v1.find("removed@example.test").Active {
				t.Fatalf("malformed v2 state changed v1: writes=%v", v1.writes)
			}
		})
	}
}

func TestEmailRemovedSkipsMissingRow(t *testing.T) {
	v1 := &fakeIdentityV1{emails: []v1UserEmail{row("a2g1", "jdoe@example.test", true, true, true)}}
	installIdentityStubs(t, v1, v2With("jdoe@example.test", "jdoe@example.test"), identityTestUserSFID)
	if err := processEmailRemoved(context.Background(), identityTestEvent(t, identityEmailData{Email: "never@example.test"})); err != nil {
		t.Fatal(err)
	}
	if len(v1.writes) != 0 {
		t.Fatalf("writes = %v", v1.writes)
	}
}

func TestEmailRemovedStaleWhenVerifiedInV2Again(t *testing.T) {
	v1 := &fakeIdentityV1{emails: []v1UserEmail{row("a2g2", "old@example.test", false, true, true)}}
	installIdentityStubs(t, v1, v2With("jdoe@example.test", "jdoe@example.test", "old@example.test"), identityTestUserSFID)
	if err := processEmailRemoved(context.Background(), identityTestEvent(t, identityEmailData{Email: "old@example.test"})); err != nil {
		t.Fatal(err)
	}
	if !v1.find("old@example.test").Active || len(v1.writes) != 0 {
		t.Fatalf("a stale remove must not write: %v", v1.writes)
	}
}

// v1 and v2 disagree on the primary (v1 X, v2 Y) and the user removes X. No
// primary_email_changed is published, so the removal itself must move the v1
// primary to Y before deactivating X instead of waiting for an event.
func TestEmailRemovedMovesPrimaryToV2PrimaryFirst(t *testing.T) {
	v1 := &fakeIdentityV1{emails: []v1UserEmail{row("a2g1", "jdoe@example.test", true, true, true), row("a2g2", "new@example.test", false, true, true)}}
	installIdentityStubs(t, v1, v2With("new@example.test", "new@example.test"), identityTestUserSFID)
	evt := identityTestEvent(t, identityEmailData{Email: "jdoe@example.test"})
	if err := processEmailRemoved(context.Background(), evt); err != nil {
		t.Fatal(err)
	}
	if p := v1.primaries(); len(p) != 1 || p[0] != "new@example.test" {
		t.Fatalf("primaries = %v, want only the v2 primary", p)
	}
	if old := v1.find("jdoe@example.test"); old.Active || old.IsPrimary {
		t.Fatalf("removed row = %+v, want inactive and non-primary", old)
	}
	want := []string{"patch-by-sfid:a2g2", "patch-by-sfid:a2g1", "patch-by-sfid:a2g1"}
	if fmt.Sprint(v1.writes) != fmt.Sprint(want) {
		t.Fatalf("writes = %v, want promote, demote, deactivate %v", v1.writes, want)
	}
	if err := processEmailRemoved(context.Background(), evt); err != nil {
		t.Fatal(err)
	}
	if len(v1.writes) != len(want) {
		t.Fatalf("replay must not write: %v", v1.writes)
	}
}

func TestEmailRemovedInsertsMissingV2PrimaryFirst(t *testing.T) {
	v1 := &fakeIdentityV1{emails: []v1UserEmail{row("a2g1", "jdoe@example.test", true, true, true)}}
	installIdentityStubs(t, v1, v2With("new@example.test", "New@example.test"), identityTestUserSFID)
	if err := processEmailRemoved(context.Background(), identityTestEvent(t, identityEmailData{Email: "jdoe@example.test"})); err != nil {
		t.Fatal(err)
	}
	n := v1.find("new@example.test")
	if n == nil || !n.IsPrimary || !n.Active || !n.IsVerified {
		t.Fatalf("v2 primary row = %+v, want active, verified primary", n)
	}
	if old := v1.find("jdoe@example.test"); old.Active || old.IsPrimary {
		t.Fatalf("removed row = %+v, want inactive and non-primary", old)
	}
	if v1.writes[0] != "patch-emails" || len(v1.writes) != 4 {
		t.Fatalf("writes = %v, want insert, promote, demote, deactivate", v1.writes)
	}
}

// The removed address is one of two v1 primaries left by an interrupted
// change, and v2's primary is not in v1 yet: the extra primary is demoted
// before the insert, then the removed row is deactivated.
func TestEmailRemovedRecoversFromSeveralPrimariesWithMissingV2Primary(t *testing.T) {
	v1 := &fakeIdentityV1{emails: []v1UserEmail{
		row("a2g1", "a@example.test", true, true, true),
		row("a2g2", "b@example.test", true, true, true),
	}}
	installIdentityStubs(t, v1, v2With("c@example.test", "a@example.test", "c@example.test"), identityTestUserSFID)
	if err := processEmailRemoved(context.Background(), identityTestEvent(t, identityEmailData{Email: "b@example.test"})); err != nil {
		t.Fatal(err)
	}
	if p := v1.primaries(); len(p) != 1 || p[0] != "c@example.test" {
		t.Fatalf("primaries = %v", p)
	}
	if b := v1.find("b@example.test"); b == nil || b.Active {
		t.Fatalf("removed row = %+v", b)
	}
	for _, w := range v1.writes {
		if w == "patch-emails-rejected" {
			t.Fatalf("insert was rejected: %v", v1.writes)
		}
	}
}

func TestEmailRemovedRetriesWhileV2HasNoVerifiedPrimary(t *testing.T) {
	for name, v2 := range map[string]*v2Account{
		"no v2 primary":         v2With("", "other@example.test"),
		"unverified v2 primary": v2With("new@example.test", "other@example.test"),
	} {
		t.Run(name, func(t *testing.T) {
			v1 := &fakeIdentityV1{emails: []v1UserEmail{row("a2g1", "jdoe@example.test", true, true, true)}}
			installIdentityStubs(t, v1, v2, identityTestUserSFID)
			err := processEmailRemoved(context.Background(), identityTestEvent(t, identityEmailData{Email: "jdoe@example.test"}))
			if !errors.Is(err, errIdentityRetryLater) {
				t.Fatalf("err = %v, want errIdentityRetryLater", err)
			}
			if len(v1.writes) != 0 {
				t.Fatalf("writes = %v", v1.writes)
			}
		})
	}
}

func TestEmailRemovedRetriesWhenMovingPrimaryFails(t *testing.T) {
	v1 := &fakeIdentityV1{
		emails:     []v1UserEmail{row("a2g1", "jdoe@example.test", true, true, true), row("a2g2", "new@example.test", false, true, true)},
		failBySFID: map[string]error{"a2g1": errors.New("user-service returned status 503")},
	}
	installIdentityStubs(t, v1, v2With("new@example.test", "new@example.test"), identityTestUserSFID)
	evt := identityTestEvent(t, identityEmailData{Email: "jdoe@example.test"})
	if err := processEmailRemoved(context.Background(), evt); err == nil || errors.Is(err, errIdentityPermanent) {
		t.Fatalf("a failed demote must be retried: %v", err)
	}
	if !v1.find("jdoe@example.test").Active {
		t.Fatal("the removed row must stay active until the primary has moved")
	}
	delete(v1.failBySFID, "a2g1")
	if err := processEmailRemoved(context.Background(), evt); err != nil {
		t.Fatal(err)
	}
	if p := v1.primaries(); len(p) != 1 || p[0] != "new@example.test" || v1.find("jdoe@example.test").Active {
		t.Fatalf("primaries = %v, removed row = %+v", p, v1.find("jdoe@example.test"))
	}
}

func TestEmailRemovedRetriesAfterRemovedRowWasDemoted(t *testing.T) {
	for _, phase := range []string{"preparatory demotion", "final demotion"} {
		t.Run(phase, func(t *testing.T) {
			v1 := &fakeIdentityV1{emails: []v1UserEmail{
				row("a2gFirst", "first@example.test", true, true, true),
				row("a2gRemoved", "removed@example.test", true, true, true),
				row("a2gLast", "last@example.test", true, true, true),
			}, failBySFID: map[string]error{"a2gLast": errors.New("temporary demotion failure")}}
			if phase == "final demotion" {
				v1.emails = append(v1.emails, row("a2gTarget", "target@example.test", false, true, true))
			}
			installIdentityStubs(t, v1, v2With("target@example.test", "target@example.test"), identityTestUserSFID)
			evt := identityTestEvent(t, identityEmailData{Email: "removed@example.test"})
			if err := processEmailRemoved(context.Background(), evt); err == nil || errors.Is(err, errIdentityPermanent) {
				t.Fatalf("err=%v, want retryable failure", err)
			}
			if r := v1.find("removed@example.test"); r.IsPrimary || !r.Active {
				t.Fatalf("partial attempt should demote but not deactivate removed row: %+v", r)
			}
			// The same failure must still prevent deactivation on redelivery.
			if err := processEmailRemoved(context.Background(), evt); err == nil {
				t.Fatal("retry must not ACK unfinished primary convergence")
			}
			if !v1.find("removed@example.test").Active {
				t.Fatal("removed row deactivated before convergence completed")
			}
			delete(v1.failBySFID, "a2gLast")
			if err := processEmailRemoved(context.Background(), evt); err != nil {
				t.Fatal(err)
			}
			if p := v1.primaries(); len(p) != 1 || p[0] != "target@example.test" {
				t.Fatalf("primaries = %v", p)
			}
			if r := v1.find("removed@example.test"); r.Active || r.IsPrimary {
				t.Fatalf("removed row = %+v", r)
			}
			writes := len(v1.writes)
			if err := processEmailRemoved(context.Background(), evt); err != nil || len(v1.writes) != writes {
				t.Fatalf("replay: err=%v, writes=%v", err, v1.writes)
			}
		})
	}
}

// --- primary_email_changed ---

func TestPrimaryEmailChangedSwapsExistingRows(t *testing.T) {
	v1 := &fakeIdentityV1{emails: []v1UserEmail{row("a2g1", "old@example.test", true, true, true), row("a2g2", "new@example.test", false, true, true)}}
	installIdentityStubs(t, v1, v2With("new@example.test", "old@example.test", "new@example.test"), identityTestUserSFID)
	evt := identityTestEvent(t, identityEmailChangeData{OldEmail: "old@example.test", NewEmail: "New@example.test"})
	if err := processPrimaryEmailChanged(context.Background(), evt); err != nil {
		t.Fatal(err)
	}
	if p := v1.primaries(); len(p) != 1 || p[0] != "new@example.test" {
		t.Fatalf("primaries = %v", p)
	}
	if old := v1.find("old@example.test"); !old.Active || old.IsPrimary {
		t.Fatalf("old row = %+v, want active and non-primary", old)
	}
	want := []string{"patch-by-sfid:a2g2", "patch-by-sfid:a2g1"}
	if fmt.Sprint(v1.writes) != fmt.Sprint(want) {
		t.Fatalf("writes = %v, want promote then demote %v", v1.writes, want)
	}

	if err := processPrimaryEmailChanged(context.Background(), evt); err != nil {
		t.Fatal(err)
	}
	if len(v1.writes) != 2 || len(v1.emails) != 2 {
		t.Fatalf("replay must not write: %v", v1.writes)
	}
}

func TestPrimaryEmailChangedInsertsMissingAddress(t *testing.T) {
	v1 := &fakeIdentityV1{emails: []v1UserEmail{row("a2g1", "old@example.test", true, true, true)}}
	installIdentityStubs(t, v1, v2With("new@example.test", "old@example.test", "new@example.test"), identityTestUserSFID)
	if err := processPrimaryEmailChanged(context.Background(), identityTestEvent(t, identityEmailChangeData{OldEmail: "old@example.test", NewEmail: "new@example.test"})); err != nil {
		t.Fatal(err)
	}
	n := v1.find("new@example.test")
	if n == nil || !n.IsPrimary || !n.Active || !n.IsVerified {
		t.Fatalf("new row = %+v", n)
	}
	if p := v1.primaries(); len(p) != 1 {
		t.Fatalf("primaries = %v", p)
	}
	if v1.writes[0] != "patch-emails" || len(v1.writes) != 3 {
		t.Fatalf("writes = %v, want insert, promote, demote", v1.writes)
	}
}

func TestPrimaryEmailChangedRecoversFromPartialWrite(t *testing.T) {
	v1 := &fakeIdentityV1{
		emails:     []v1UserEmail{row("a2g1", "old@example.test", true, true, true), row("a2g2", "new@example.test", false, true, true)},
		failBySFID: map[string]error{"a2g1": errors.New("user-service returned status 503")},
	}
	installIdentityStubs(t, v1, v2With("new@example.test", "old@example.test", "new@example.test"), identityTestUserSFID)
	evt := identityTestEvent(t, identityEmailChangeData{OldEmail: "old@example.test", NewEmail: "new@example.test"})
	if err := processPrimaryEmailChanged(context.Background(), evt); err == nil || errors.Is(err, errIdentityPermanent) {
		t.Fatalf("a failed demote must be retried: %v", err)
	}
	if p := v1.primaries(); len(p) != 2 {
		t.Fatalf("the partial state has both primaries: %v", p)
	}
	delete(v1.failBySFID, "a2g1")
	if err := processPrimaryEmailChanged(context.Background(), evt); err != nil {
		t.Fatal(err)
	}
	if p := v1.primaries(); len(p) != 1 || p[0] != "new@example.test" {
		t.Fatalf("primaries after retry = %v", p)
	}
}

func TestPrimaryEmailChangedLeavesOnePrimaryFromSeveral(t *testing.T) {
	v1 := &fakeIdentityV1{emails: []v1UserEmail{
		row("a2g1", "a@example.test", true, true, true),
		row("a2g2", "b@example.test", true, true, true),
		row("a2g3", "new@example.test", true, true, true),
	}}
	installIdentityStubs(t, v1, v2With("new@example.test", "a@example.test", "b@example.test", "new@example.test"), identityTestUserSFID)
	if err := processPrimaryEmailChanged(context.Background(), identityTestEvent(t, identityEmailChangeData{NewEmail: "new@example.test"})); err != nil {
		t.Fatal(err)
	}
	if p := v1.primaries(); len(p) != 1 || p[0] != "new@example.test" {
		t.Fatalf("primaries = %v", p)
	}
}

// An A→B change promoted B but failed to demote A, and v2 moved to C before
// the retry, so the A→B retry is stale. Inserting C must not hit user-service's
// one-primary check: one of the two primaries is demoted first.
func TestPrimaryEmailChangedInsertsAfterSupersededPartialChange(t *testing.T) {
	v1 := &fakeIdentityV1{emails: []v1UserEmail{
		row("a2g1", "a@example.test", true, true, true),
		row("a2g2", "b@example.test", true, true, true),
	}}
	installIdentityStubs(t, v1, v2With("c@example.test", "a@example.test", "b@example.test", "c@example.test"), identityTestUserSFID)
	if err := processPrimaryEmailChanged(context.Background(), identityTestEvent(t, identityEmailChangeData{OldEmail: "b@example.test", NewEmail: "c@example.test"})); err != nil {
		t.Fatal(err)
	}
	if p := v1.primaries(); len(p) != 1 || p[0] != "c@example.test" {
		t.Fatalf("primaries = %v", p)
	}
	c := v1.find("c@example.test")
	if c == nil || !c.Active || !c.IsVerified {
		t.Fatalf("new row = %+v", c)
	}
	want := []string{"patch-by-sfid:a2g2", "patch-emails", "patch-by-sfid:" + c.ID, "patch-by-sfid:a2g1"}
	if strings.Join(v1.writes, ",") != strings.Join(want, ",") {
		t.Fatalf("writes = %v, want %v", v1.writes, want)
	}
}

// With no primary in v1, promote a safe existing row before inserting the target.
func TestPrimaryEmailChangedBootstrapsWhenV1HasNone(t *testing.T) {
	v1 := &fakeIdentityV1{emails: []v1UserEmail{row("a2g1", "a@example.test", false, true, true)}}
	installIdentityStubs(t, v1, v2With("c@example.test", "a@example.test", "c@example.test"), identityTestUserSFID)
	if err := processPrimaryEmailChanged(context.Background(), identityTestEvent(t, identityEmailChangeData{NewEmail: "c@example.test"})); err != nil {
		t.Fatal(err)
	}
	if p := v1.primaries(); len(p) != 1 || p[0] != "c@example.test" {
		t.Fatalf("primaries = %v", p)
	}
	want := []string{"patch-by-sfid:a2g1", "patch-emails", "patch-by-sfid:" + v1.find("c@example.test").ID, "patch-by-sfid:a2g1"}
	if fmt.Sprint(v1.writes) != fmt.Sprint(want) {
		t.Fatalf("writes = %v, want %v", v1.writes, want)
	}
}

func TestPrimaryEmailChangedSkipsWhenAlreadyPrimary(t *testing.T) {
	v1 := &fakeIdentityV1{emails: []v1UserEmail{row("a2g1", "old@example.test", false, true, true), row("a2g2", "new@example.test", true, true, true)}}
	installIdentityStubs(t, v1, v2With("new@example.test", "old@example.test", "new@example.test"), identityTestUserSFID)
	if err := processPrimaryEmailChanged(context.Background(), identityTestEvent(t, identityEmailChangeData{OldEmail: "old@example.test", NewEmail: "new@example.test"})); err != nil {
		t.Fatal(err)
	}
	if len(v1.writes) != 0 {
		t.Fatalf("writes = %v", v1.writes)
	}
}

func TestPrimaryEmailChangedStaleWhenV2PrimaryDiffers(t *testing.T) {
	v1 := &fakeIdentityV1{emails: []v1UserEmail{row("a2g1", "old@example.test", true, true, true), row("a2g2", "new@example.test", false, true, true)}}
	installIdentityStubs(t, v1, v2With("third@example.test", "old@example.test", "new@example.test", "third@example.test"), identityTestUserSFID)
	if err := processPrimaryEmailChanged(context.Background(), identityTestEvent(t, identityEmailChangeData{OldEmail: "old@example.test", NewEmail: "new@example.test"})); err != nil {
		t.Fatal(err)
	}
	if len(v1.writes) != 0 {
		t.Fatalf("a stale primary change must not write: %v", v1.writes)
	}
}

func TestPrimaryEmailChangedStaleWhenV2PrimaryUnverified(t *testing.T) {
	v1 := &fakeIdentityV1{emails: []v1UserEmail{row("a2g1", "old@example.test", true, true, true), row("a2g2", "new@example.test", false, false, false)}}
	installIdentityStubs(t, v1, v2With("new@example.test", "old@example.test"), identityTestUserSFID)
	if err := processPrimaryEmailChanged(context.Background(), identityTestEvent(t, identityEmailChangeData{OldEmail: "old@example.test", NewEmail: "new@example.test"})); err != nil {
		t.Fatal(err)
	}
	if len(v1.writes) != 0 {
		t.Fatalf("an unverified v2 primary must not be written to v1: %v", v1.writes)
	}
	if n := v1.find("new@example.test"); n.IsVerified || n.Active || n.IsPrimary {
		t.Fatalf("new row = %+v, want unchanged", n)
	}
}

func TestPrimaryEmailChangedMalformedData(t *testing.T) {
	installIdentityStubs(t, &fakeIdentityV1{}, v2With(""), identityTestUserSFID)
	if err := processPrimaryEmailChanged(context.Background(), identityTestEvent(t, identityEmailChangeData{OldEmail: "old@example.test"})); !errors.Is(err, errIdentityMalformed) {
		t.Fatalf("err = %v", err)
	}
}

func TestIdentityPrimaryBootstrapFailsClosedWithoutSafeRow(t *testing.T) {
	for name, emails := range map[string][]v1UserEmail{
		"empty":            nil,
		"inactive":         {row("a2g1", "old@example.test", false, true, false)},
		"unverified in v1": {row("a2g1", "old@example.test", false, false, true)},
		"unverified in v2": {row("a2g1", "unknown@example.test", false, true, true)},
		"missing id":       {row("", "old@example.test", false, true, true)},
	} {
		t.Run(name, func(t *testing.T) {
			for _, handler := range []string{"primary", "add", "remove"} {
				t.Run(handler, func(t *testing.T) {
					v1 := &fakeIdentityV1{emails: append([]v1UserEmail(nil), emails...)}
					account := v2With("new@example.test", "old@example.test", "new@example.test", "added@example.test")
					installIdentityStubs(t, v1, account, identityTestUserSFID)
					var err error
					switch handler {
					case "primary":
						err = processPrimaryEmailChanged(context.Background(), identityTestEvent(t, identityEmailChangeData{NewEmail: "new@example.test"}))
					case "add":
						err = processEmailAdded(context.Background(), identityTestEvent(t, identityEmailData{Email: "added@example.test"}))
					case "remove":
						v1.emails = append(v1.emails, row("a2gRemoved", "removed@example.test", false, true, true))
						err = processEmailRemoved(context.Background(), identityTestEvent(t, identityEmailData{Email: "removed@example.test"}))
					}
					if !errors.Is(err, errIdentityRetryLater) || len(v1.writes) != 0 {
						t.Fatalf("err=%v writes=%v, want retry without writes", err, v1.writes)
					}
				})
			}
		})
	}
}

func TestPrimaryBootstrapRetriesPartialFailure(t *testing.T) {
	for _, phase := range []string{"bootstrap", "insert", "demote"} {
		t.Run(phase, func(t *testing.T) {
			v1 := &fakeIdentityV1{emails: []v1UserEmail{row("a2g1", "old@example.test", false, true, true)}, failBySFID: map[string]error{}}
			installIdentityStubs(t, v1, v2With("new@example.test", "old@example.test", "new@example.test"), identityTestUserSFID)
			bySFID, bulk := patchV1UserEmailBySFID, patchV1UserEmails
			patchV1UserEmailBySFID = func(ctx context.Context, sfid, id string, p v1EmailPatch) error {
				if id == "a2g1" && p.IsPrimary != nil && ((phase == "bootstrap" && *p.IsPrimary) || (phase == "demote" && !*p.IsPrimary)) {
					return errors.New("temporary write failure")
				}
				return bySFID(ctx, sfid, id, p)
			}
			patchV1UserEmails = func(ctx context.Context, sfid string, p []v1EmailPatch) error {
				if phase == "insert" {
					return errors.New("temporary insert failure")
				}
				return bulk(ctx, sfid, p)
			}
			evt := identityTestEvent(t, identityEmailChangeData{NewEmail: "new@example.test"})
			if err := processPrimaryEmailChanged(context.Background(), evt); err == nil || errors.Is(err, errIdentityPermanent) {
				t.Fatalf("err=%v, want retryable failure", err)
			}
			patchV1UserEmailBySFID, patchV1UserEmails = bySFID, bulk
			if err := processPrimaryEmailChanged(context.Background(), evt); err != nil {
				t.Fatal(err)
			}
			if p := v1.primaries(); len(p) != 1 || p[0] != "new@example.test" {
				t.Fatalf("primaries=%v", p)
			}
			writes := len(v1.writes)
			if err := processPrimaryEmailChanged(context.Background(), evt); err != nil || len(v1.writes) != writes {
				t.Fatalf("replay err=%v writes=%v", err, v1.writes)
			}
		})
	}
}

func TestEmailAddedCompletesInterruptedBootstrap(t *testing.T) {
	for _, phase := range []string{"insert", "promote", "demote"} {
		for _, addingPrimary := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/adding_primary=%t", phase, addingPrimary), func(t *testing.T) {
				v1 := &fakeIdentityV1{emails: []v1UserEmail{row("a2gOld", "old@example.test", false, true, true)}}
				installIdentityStubs(t, v1, v2With("primary@example.test", "old@example.test", "primary@example.test", "added@example.test"), identityTestUserSFID)
				bulk, bySFID := patchV1UserEmails, patchV1UserEmailBySFID
				patchV1UserEmails = func(ctx context.Context, sfid string, p []v1EmailPatch) error {
					if phase == "insert" {
						return errors.New("temporary insert failure")
					}
					return bulk(ctx, sfid, p)
				}
				patchV1UserEmailBySFID = func(ctx context.Context, sfid, id string, p v1EmailPatch) error {
					if (phase == "promote" && id != "a2gOld") || (phase == "demote" && id == "a2gOld" && p.IsPrimary != nil && !*p.IsPrimary) {
						return errors.New("temporary promotion failure")
					}
					return bySFID(ctx, sfid, id, p)
				}
				address := "added@example.test"
				if addingPrimary {
					address = "primary@example.test"
				}
				evt := identityTestEvent(t, identityEmailData{Email: address})
				if err := processEmailAdded(context.Background(), evt); err == nil {
					t.Fatal("partial bootstrap must retry")
				}
				if p := v1.primaries(); (phase != "demote" && (len(p) != 1 || p[0] != "old@example.test")) || (phase == "demote" && len(p) != 2) {
					t.Fatalf("partial primary state=%v", p)
				}
				patchV1UserEmails, patchV1UserEmailBySFID = bulk, bySFID
				if err := processEmailAdded(context.Background(), evt); err != nil {
					t.Fatal(err)
				}
				if p := v1.primaries(); len(p) != 1 || p[0] != "primary@example.test" {
					t.Fatalf("primary after retry=%v", p)
				}
				writes := len(v1.writes)
				if err := processEmailAdded(context.Background(), evt); err != nil || len(v1.writes) != writes {
					t.Fatalf("replay err=%v writes=%v", err, v1.writes)
				}
			})
		}
	}
}
