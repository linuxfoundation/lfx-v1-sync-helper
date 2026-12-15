// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

// installMeetingStubs adds in-memory preference routes to a fake v1 user.
// The fake preserves supplied order so tests can exercise unordered API results.
func installMeetingStubs(t *testing.T, v1 *fakeIdentityV1) {
	t.Helper()
	installIdentityStubs(t, v1, v2With(""), identityTestUserSFID)
	origList, origCreate, origPatch, origDelete := listV1EmailPreferences, createV1EmailPreference, patchV1EmailPreference, deleteV1EmailPreference
	t.Cleanup(func() {
		listV1EmailPreferences, createV1EmailPreference, patchV1EmailPreference, deleteV1EmailPreference = origList, origCreate, origPatch, origDelete
	})
	readV2UserAccount = func(context.Context, string) (v2Account, error) {
		t.Fatal("the meeting handler must not read v2")
		return v2Account{}, nil
	}
	listV1EmailPreferences = func(context.Context, string) ([]v1EmailPreference, error) {
		return append([]v1EmailPreference(nil), v1.preferences...), nil
	}
	createV1EmailPreference = func(_ context.Context, _ string, p v1EmailPreferenceCreate) error {
		v1.writes = append(v1.writes, "create:"+p.EmailID)
		v1.nextID++
		v1.preferences = append([]v1EmailPreference{{ID: fmt.Sprintf("pNEW%d", v1.nextID), EmailID: p.EmailID, Type: p.Type, IsDefault: boolPtr(p.IsDefault)}}, v1.preferences...)
		return nil
	}
	patchV1EmailPreference = func(_ context.Context, _ string, id string, u v1EmailPreferenceUpdate) error {
		v1.writes = append(v1.writes, "patch:"+id+"->"+u.EmailID)
		for i := range v1.preferences {
			if v1.preferences[i].ID == id {
				v1.preferences[i].EmailID = u.EmailID
				v1.preferences[i].IsDefault = u.IsDefault
				return nil
			}
		}
		return errV1UserServiceNotFound
	}
	deleteV1EmailPreference = func(_ context.Context, _ string, id string) error {
		v1.writes = append(v1.writes, "delete:"+id)
		for i := range v1.preferences {
			if v1.preferences[i].ID == id {
				v1.preferences = append(v1.preferences[:i], v1.preferences[i+1:]...)
				return nil
			}
		}
		return errV1UserServiceNotFound
	}
}

func meetingRows(v1 *fakeIdentityV1) []v1EmailPreference {
	var out []v1EmailPreference
	for _, p := range v1.preferences {
		if p.Type == v1MeetingPreferenceType {
			out = append(out, p)
		}
	}
	return out
}

func meetingTestEmails() []v1UserEmail {
	return []v1UserEmail{
		row("a2g1", "jdoe@example.test", true, true, true),
		row("a2g2", "meet@example.test", false, true, true),
		row("a2g3", "other@example.test", false, true, true),
	}
}

func meetingProjectPref() v1EmailPreference {
	return v1EmailPreference{ID: "pProject", EmailID: "a2g1", ProjectID: "a0941000002wByaAAE", Type: "Project"}
}

func TestMeetingEmailChangedSetCreatesAndReplayIsNoop(t *testing.T) {
	v1 := &fakeIdentityV1{emails: meetingTestEmails(), preferences: []v1EmailPreference{meetingProjectPref()}}
	installMeetingStubs(t, v1)
	evt := identityTestEvent(t, identityEmailChangeData{OldEmail: "", NewEmail: "Meet@example.test"})
	if err := processMeetingEmailChanged(context.Background(), evt); err != nil {
		t.Fatal(err)
	}
	m := meetingRows(v1)
	if len(m) != 1 || m[0].EmailID != "a2g2" || boolPtrToBool(m[0].IsDefault) {
		t.Fatalf("meeting rows = %+v", m)
	}
	if fmt.Sprint(v1.writes) != "[create:a2g2]" {
		t.Fatalf("writes = %v", v1.writes)
	}
	if err := processMeetingEmailChanged(context.Background(), evt); err != nil {
		t.Fatal(err)
	}
	if len(v1.writes) != 1 {
		t.Fatalf("replay must not write: %v", v1.writes)
	}
	if len(v1.preferences) != 2 {
		t.Fatal("the Project preference must be left alone")
	}
}

func TestMeetingEmailChangedChangePatches(t *testing.T) {
	v1 := &fakeIdentityV1{emails: meetingTestEmails(), preferences: []v1EmailPreference{
		{ID: "pMeet", EmailID: "a2g3", Type: "Meeting", IsDefault: boolPtr(false)}, meetingProjectPref(),
	}}
	installMeetingStubs(t, v1)
	if err := processMeetingEmailChanged(context.Background(), identityTestEvent(t, identityEmailChangeData{OldEmail: "other@example.test", NewEmail: "meet@example.test"})); err != nil {
		t.Fatal(err)
	}
	if m := meetingRows(v1); len(m) != 1 || m[0].ID != "pMeet" || m[0].EmailID != "a2g2" {
		t.Fatalf("meeting rows = %+v", m)
	}
	if fmt.Sprint(v1.writes) != "[patch:pMeet->a2g2]" {
		t.Fatalf("writes = %v", v1.writes)
	}
}

func TestMeetingEmailChangedResetDeletesAll(t *testing.T) {
	v1 := &fakeIdentityV1{emails: meetingTestEmails(), preferences: []v1EmailPreference{
		{ID: "pMeet2", EmailID: "a2g2", Type: "Meeting"}, meetingProjectPref(), {ID: "pMeet1", EmailID: "a2g3", Type: "meeting"},
	}}
	installMeetingStubs(t, v1)
	evt := identityTestEvent(t, identityEmailChangeData{OldEmail: "meet@example.test", NewEmail: ""})
	if err := processMeetingEmailChanged(context.Background(), evt); err != nil {
		t.Fatal(err)
	}
	if len(meetingRows(v1)) != 0 || len(v1.preferences) != 1 {
		t.Fatalf("preferences = %+v", v1.preferences)
	}
	if err := processMeetingEmailChanged(context.Background(), evt); err != nil {
		t.Fatal(err)
	}
	if len(v1.writes) != 2 {
		t.Fatalf("a replayed reset must not write: %v", v1.writes)
	}
}

func TestMeetingEmailChangedCleansUpDuplicates(t *testing.T) {
	v1 := &fakeIdentityV1{emails: meetingTestEmails(), preferences: []v1EmailPreference{
		{ID: "pNewest", EmailID: "a2g3", Type: "Meeting", CreatedDate: "2026-01-02T00:00:00Z"},
		{ID: "pOlder", EmailID: "a2g2", Type: "Meeting", CreatedDate: "2026-01-01T00:00:00Z"},
	}}
	installMeetingStubs(t, v1)
	if err := processMeetingEmailChanged(context.Background(), identityTestEvent(t, identityEmailChangeData{NewEmail: "meet@example.test"})); err != nil {
		t.Fatal(err)
	}
	m := meetingRows(v1)
	if len(m) != 1 || m[0].ID != "pNewest" || m[0].EmailID != "a2g2" {
		t.Fatalf("meeting rows = %+v", m)
	}
	if fmt.Sprint(v1.writes) != "[patch:pNewest->a2g2 delete:pOlder]" {
		t.Fatalf("writes = %v", v1.writes)
	}
}

func TestMeetingEmailChangedSelectsNewestLocally(t *testing.T) {
	for _, tc := range []struct {
		name, firstDate, secondDate, keep string
	}{
		{"unordered", "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z", "pB"},
		{"timezone", "2026-01-02T01:00:00+02:00", "2026-01-02T00:00:00Z", "pB"},
		{"fractional", "2026-01-02T00:00:00.1Z", "2026-01-02T00:00:00.2Z", "pB"},
		{"equal_dates", "2026-01-02T00:00:00Z", "2026-01-02T01:00:00+01:00", "pB"},
		{"missing_date", "", "2026-01-02T00:00:00Z", "pB"},
		{"invalid_date", "not-a-date", "2026-01-02T00:00:00Z", "pB"},
		{"unavailable_dates", "", "not-a-date", "pB"},
	} {
		for _, reverse := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/reverse=%t", tc.name, reverse), func(t *testing.T) {
				prefs := []v1EmailPreference{
					{ID: "pA", EmailID: "a2g3", Type: "Meeting", CreatedDate: tc.firstDate},
					{ID: "pB", EmailID: "a2g3", Type: "Meeting", CreatedDate: tc.secondDate},
				}
				if reverse {
					prefs[0], prefs[1] = prefs[1], prefs[0]
				}
				v1 := &fakeIdentityV1{emails: meetingTestEmails(), preferences: append(prefs, meetingProjectPref())}
				installMeetingStubs(t, v1)
				evt := identityTestEvent(t, identityEmailChangeData{NewEmail: "meet@example.test"})
				if err := processMeetingEmailChanged(context.Background(), evt); err != nil {
					t.Fatal(err)
				}
				m := meetingRows(v1)
				if len(m) != 1 || m[0].ID != tc.keep || m[0].EmailID != "a2g2" || boolPtrToBool(m[0].IsDefault) {
					t.Fatalf("meeting rows = %+v", m)
				}
				deleted := "pA"
				if tc.keep == "pA" {
					deleted = "pB"
				}
				want := fmt.Sprintf("[patch:%s->a2g2 delete:%s]", tc.keep, deleted)
				if fmt.Sprint(v1.writes) != want || len(v1.preferences) != 2 {
					t.Fatalf("writes = %v, want %s; preferences = %+v", v1.writes, want, v1.preferences)
				}
				if err := processMeetingEmailChanged(context.Background(), evt); err != nil {
					t.Fatal(err)
				}
				if fmt.Sprint(v1.writes) != want {
					t.Fatalf("replay must not write: %v", v1.writes)
				}
			})
		}
	}
}

func TestMeetingEmailChangedSkipsWhenEqual(t *testing.T) {
	v1 := &fakeIdentityV1{emails: meetingTestEmails(), preferences: []v1EmailPreference{{ID: "pMeet", EmailID: "a2g2", Type: "Meeting", IsDefault: boolPtr(false)}}}
	installMeetingStubs(t, v1)
	if err := processMeetingEmailChanged(context.Background(), identityTestEvent(t, identityEmailChangeData{OldEmail: "other@example.test", NewEmail: "meet@example.test"})); err != nil {
		t.Fatal(err)
	}
	if len(v1.writes) != 0 {
		t.Fatalf("writes = %v", v1.writes)
	}
}

func TestMeetingEmailChangedClearsDefaultFlag(t *testing.T) {
	v1 := &fakeIdentityV1{emails: meetingTestEmails(), preferences: []v1EmailPreference{{ID: "pMeet", EmailID: "a2g2", Type: "Meeting", IsDefault: boolPtr(true)}}}
	installMeetingStubs(t, v1)
	if err := processMeetingEmailChanged(context.Background(), identityTestEvent(t, identityEmailChangeData{NewEmail: "meet@example.test"})); err != nil {
		t.Fatal(err)
	}
	if m := meetingRows(v1); boolPtrToBool(m[0].IsDefault) || len(v1.writes) != 1 {
		t.Fatalf("meeting rows = %+v writes = %v", m, v1.writes)
	}
}

func TestMeetingEmailChangedRetriesWithoutEmailID(t *testing.T) {
	for name, emails := range map[string][]v1UserEmail{
		"missing":    {row("a2g1", "jdoe@example.test", true, true, true)},
		"unverified": {row("a2g2", "meet@example.test", false, false, true)},
		"inactive":   {row("a2g2", "meet@example.test", false, true, false)},
	} {
		t.Run(name, func(t *testing.T) {
			v1 := &fakeIdentityV1{emails: emails}
			installMeetingStubs(t, v1)
			err := processMeetingEmailChanged(context.Background(), identityTestEvent(t, identityEmailChangeData{NewEmail: "meet@example.test"}))
			if !errors.Is(err, errIdentityRetryLater) {
				t.Fatalf("err = %v, want errIdentityRetryLater", err)
			}
			if len(v1.writes) != 0 {
				t.Fatalf("writes = %v", v1.writes)
			}
		})
	}
}

func TestMeetingEmailChangedRequiresNewEmailKey(t *testing.T) {
	v1 := &fakeIdentityV1{emails: meetingTestEmails(), preferences: []v1EmailPreference{{ID: "pMeet", EmailID: "a2g2", Type: "Meeting"}}}
	installMeetingStubs(t, v1)
	err := processMeetingEmailChanged(context.Background(), identityTestEvent(t, map[string]string{"old_email": "meet@example.test"}))
	if !errors.Is(err, errIdentityMalformed) {
		t.Fatalf("err = %v, want errIdentityMalformed", err)
	}
	if len(v1.writes) != 0 || len(meetingRows(v1)) != 1 {
		t.Fatalf("a missing new_email must not reset the preference: %v", v1.writes)
	}
}

func TestMeetingEmailChangedSkipsWithoutV1User(t *testing.T) {
	v1 := &fakeIdentityV1{}
	installMeetingStubs(t, v1)
	resolveV1UserSFIDByUsernameFn = func(context.Context, string) (string, error) { return "", nil }
	if err := processMeetingEmailChanged(context.Background(), identityTestEvent(t, identityEmailChangeData{NewEmail: "meet@example.test"})); err != nil {
		t.Fatal(err)
	}
	resolveV1UserSFIDByUsernameFn = func(context.Context, string) (string, error) { return identityTestUserSFID, nil }
	listV1EmailPreferences = func(context.Context, string) ([]v1EmailPreference, error) { return nil, errV1UserServiceNotFound }
	if err := processMeetingEmailChanged(context.Background(), identityTestEvent(t, identityEmailChangeData{NewEmail: "meet@example.test"})); err != nil {
		t.Fatal(err)
	}
	if len(v1.writes) != 0 {
		t.Fatalf("writes = %v", v1.writes)
	}
}
