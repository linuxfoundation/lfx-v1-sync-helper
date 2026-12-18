// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"reflect"
	"testing"

	committeeservice "github.com/linuxfoundation/lfx-v2-committee-service/gen/committee_service"
)

const (
	joinModeTestCommitteeUID = "00000000-0000-4000-8000-0000000000c4"
	joinModeTestProjectUID   = "00000000-0000-4000-8000-0000000000a1"
)

// joinModeTestBase is a current v2 base with every v2-only field set, so a
// test can tell whether the v1 → v2 update payload carries them through.
func joinModeTestBase() *committeeservice.CommitteeBaseWithReadonlyAttributes {
	return &committeeservice.CommitteeBaseWithReadonlyAttributes{
		UID:            sptr(joinModeTestCommitteeUID),
		Name:           sptr("Committee"),
		ProjectUID:     sptr(joinModeTestProjectUID),
		Category:       sptr("Governance"),
		Description:    sptr("desc"),
		JoinMode:       "closed",
		RequiresReview: true,
		Calendar:       &struct{ Public bool }{Public: true},
		Repository:     sptr("https://git.example/repo"),
		Scope:          []string{"scope"},
		Deliverables:   []string{"deliverable"},
		KeyDates:       []*committeeservice.KeyDate{{Date: "2027-01", Label: "kickoff"}},
	}
}

func joinModeTestV1Data(extra map[string]any) map[string]any {
	data := map[string]any{
		"mailing_list__c": "Committee",
		"project_name__c": "project-a",
		"description__c":  "desc",
	}
	for k, v := range extra {
		data[k] = v
	}
	return data
}

func TestV1CommitteeUpdateJoinMode(t *testing.T) {
	h := setupSyncTest(t, 200, "{}")
	h.seed(t, "project.sfid.project-a", joinModeTestProjectUID)

	t.Run("join_mode-only change issues an update", func(t *testing.T) {
		base := joinModeTestBase()
		payload, err := mapV1DataToCommitteeUpdateBasePayload(t.Context(), joinModeTestCommitteeUID,
			joinModeTestV1Data(map[string]any{"join_mode": "open"}), base)
		if err != nil {
			t.Fatal(err)
		}
		if payload.JoinMode != "open" {
			t.Fatalf("JoinMode = %q, want open", payload.JoinMode)
		}
		if committeeBasesEqual(base, committeeBaseFromUpdatePayload(base.UID, payload)) {
			t.Fatal("join_mode-only v1 change must trigger a v2 update")
		}
	})

	t.Run("unrelated v1 edit keeps v2-only fields", func(t *testing.T) {
		base := joinModeTestBase()
		payload, err := mapV1DataToCommitteeUpdateBasePayload(t.Context(), joinModeTestCommitteeUID,
			joinModeTestV1Data(map[string]any{"description__c": "new desc"}), base)
		if err != nil {
			t.Fatal(err)
		}
		if payload.Description == nil || *payload.Description != "new desc" {
			t.Fatalf("Description = %v, want new desc", payload.Description)
		}
		if payload.JoinMode != "closed" {
			t.Errorf("JoinMode = %q, want closed", payload.JoinMode)
		}
		if !payload.RequiresReview {
			t.Error("RequiresReview was reset")
		}
		if payload.Calendar == nil || !payload.Calendar.Public {
			t.Errorf("Calendar = %v, want public", payload.Calendar)
		}
		if payload.Repository == nil || *payload.Repository != *base.Repository {
			t.Errorf("Repository = %v", payload.Repository)
		}
		if !reflect.DeepEqual(payload.Scope, base.Scope) ||
			!reflect.DeepEqual(payload.Deliverables, base.Deliverables) ||
			!reflect.DeepEqual(payload.KeyDates, base.KeyDates) {
			t.Errorf("Scope/Deliverables/KeyDates not preserved: %v %v %v", payload.Scope, payload.Deliverables, payload.KeyDates)
		}
		if committeeBasesEqual(base, committeeBaseFromUpdatePayload(base.UID, payload)) {
			t.Fatal("description change not detected")
		}
	})

	for _, tc := range []struct {
		name  string
		value any
	}{
		{"empty", ""},
		{"whitespace", "  "},
		{"null", nil},
		{"unknown", "bogus"},
		{"wrong case", "Open"},
		{"wrong type", 3},
	} {
		t.Run("invalid v1 join_mode keeps v2: "+tc.name, func(t *testing.T) {
			base := joinModeTestBase()
			payload, err := mapV1DataToCommitteeUpdateBasePayload(t.Context(), joinModeTestCommitteeUID,
				joinModeTestV1Data(map[string]any{"join_mode": tc.value}), base)
			if err != nil {
				t.Fatal(err)
			}
			if payload.JoinMode != "closed" {
				t.Fatalf("JoinMode = %q, want closed", payload.JoinMode)
			}
			if !committeeBasesEqual(base, committeeBaseFromUpdatePayload(base.UID, payload)) {
				t.Fatal("unchanged committee reported as changed")
			}
		})
	}

	t.Run("nil current base", func(t *testing.T) {
		payload, err := mapV1DataToCommitteeUpdateBasePayload(t.Context(), joinModeTestCommitteeUID,
			joinModeTestV1Data(map[string]any{"join_mode": " application "}), nil)
		if err != nil {
			t.Fatal(err)
		}
		if payload.JoinMode != "application" || payload.Name != "Committee" || payload.ProjectUID != joinModeTestProjectUID {
			t.Fatalf("payload = %+v", payload)
		}
	})
}

func TestV1CommitteeCreateJoinMode(t *testing.T) {
	h := setupSyncTest(t, 200, "{}")
	h.seed(t, "project.sfid.project-a", joinModeTestProjectUID)
	for _, tc := range []struct {
		value any
		want  string
	}{
		{"invite_only", "invite_only"},
		{"closed", "closed"},
		{"bogus", ""},
		{"", ""},
		{nil, ""},
	} {
		payload, err := mapV1DataToCommitteeCreatePayload(t.Context(), map[string]any{
			"mailing_list__c": "Committee", "project_name__c": "project-a", "join_mode": tc.value,
		})
		if err != nil {
			t.Fatal(err)
		}
		if payload.JoinMode != tc.want {
			t.Errorf("join_mode %v: JoinMode = %q, want %q", tc.value, payload.JoinMode, tc.want)
		}
	}
}

func TestCommitteeBasesEqual_JoinModeOnly(t *testing.T) {
	a := joinModeTestBase()
	b := joinModeTestBase()
	b.JoinMode = "open"
	if committeeBasesEqual(a, b) {
		t.Fatal("JoinMode-only difference must be detected")
	}
}
