// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/linuxfoundation/lfx-v2-project-service/pkg/events"
	nats "github.com/nats-io/nats.go"
)

const (
	bridgeTestProjectUID  = "037853e2-9835-410f-a369-8cf4528b8f47"
	bridgeTestProjectSFID = "a0941000002wBycAAE"
	bridgeTestPMSFID      = "0032M00003EhB73QAF"
)

// staffBridgeSpy records PATCH requests received by the httptest server
// standing in for the v1 API Gateway.
type staffBridgeSpy struct {
	patchCalls        int
	lastMethod        string
	lastPath          string
	lastBody          map[string]string
	lastJSON          map[string]json.RawMessage
	patchStatus       int
	onPatch           func()
	liveFormationLead *events.FormationLead
	getBypassedCache  bool
}

// setupStaffBridgeTest initialises the package-level globals and
// function-variable seams that handleProjectSettingsUpdated depends on, and
// registers cleanup restoring the originals (pattern: setupMembersTestGlobals
// in client_members_test.go). Defaults: project mapped, v1 staff empty, user
// resolution misses. Tests override the seams as needed.
func setupStaffBridgeTest(t *testing.T, patchStatus int) *staffBridgeSpy {
	t.Helper()

	spy := &staffBridgeSpy{patchStatus: patchStatus}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			spy.getBypassedCache = r.Header.Get("X-LFX-CACHE") == "false"
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"FormationLead": spy.liveFormationLead})
			return
		}
		spy.patchCalls++
		spy.lastMethod = r.Method
		spy.lastPath = r.URL.Path
		spy.lastBody = map[string]string{}
		body, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(body, &spy.lastBody)
		_ = json.Unmarshal(body, &spy.lastJSON)
		if spy.onPatch != nil {
			spy.onPatch()
		}
		w.WriteHeader(spy.patchStatus)
	}))
	t.Cleanup(srv.Close)

	origCfg := cfg
	origLogger := logger
	origV1HTTPClient := v1HTTPClient
	origGetSFID := getV1ProjectSFIDByUID
	origSnapshot := readV1ProjectStaffSnapshot
	origByUsername := resolveV1UserSFIDByUsername
	origByEmail := resolveV1UserSFIDByEmail
	origWrites := recentV1StaffWrites
	origNow := staffWriteNow
	origStore := mappingStore

	logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	gwURL, err := url.Parse(srv.URL + "/")
	if err != nil {
		t.Fatalf("failed to parse test server URL: %v", err)
	}
	cfg = &Config{
		HeimdallClientID: "test-heimdall-client",
		LFXAPIGateway:    gwURL,
	}
	v1HTTPClient = srv.Client()

	getV1ProjectSFIDByUID = func(context.Context, string) (string, error) { return bridgeTestProjectSFID, nil }
	readV1ProjectStaffSnapshot = func(context.Context, string) (*v1ProjectStaffSnapshot, error) {
		return &v1ProjectStaffSnapshot{staff: map[string]string{}, revision: 1}, nil
	}
	resolveV1UserSFIDByUsername = func(context.Context, string) (string, error) { return "", nil }
	resolveV1UserSFIDByEmail = func(context.Context, string) (string, error) { return "", nil }
	recentV1StaffWrites = newV1StaffWriteLog()
	mappingStore = newFakeMappingStore()

	t.Cleanup(func() {
		cfg = origCfg
		logger = origLogger
		v1HTTPClient = origV1HTTPClient
		getV1ProjectSFIDByUID = origGetSFID
		readV1ProjectStaffSnapshot = origSnapshot
		resolveV1UserSFIDByUsername = origByUsername
		resolveV1UserSFIDByEmail = origByEmail
		recentV1StaffWrites = origWrites
		staffWriteNow = origNow
		mappingStore = origStore
	})

	return spy
}

// settingsUpdatedMsg marshals a ProjectSettingsUpdatedMessage carrying the
// given old/new staff snapshots into a NATS message.
func settingsUpdatedMsg(t *testing.T, actor string, oldSettings, newSettings events.ProjectSettings, origins ...string) *nats.Msg {
	t.Helper()
	msg := events.ProjectSettingsUpdatedMessage{
		ProjectUID:  bridgeTestProjectUID,
		OldSettings: oldSettings,
		NewSettings: newSettings,
		Actor:       events.Actor{Username: actor},
	}
	if len(origins) > 0 {
		msg.Origin = origins[0]
	}
	data, err := json.Marshal(msg)
	if err != nil {
		t.Fatalf("failed to marshal event: %v", err)
	}
	return &nats.Msg{Data: data}
}

func TestHandleProjectSettingsUpdated_StaffChangeWritesV1(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusOK)
	resolveV1UserSFIDByUsername = func(_ context.Context, username string) (string, error) {
		if username == "staffpm" {
			return bridgeTestPMSFID, nil
		}
		return "", nil
	}

	msg := settingsUpdatedMsg(t, "test-actor",
		events.ProjectSettings{},
		events.ProjectSettings{ProgramManager: &events.UserInfo{Username: "staffpm", Email: "staffpm@example.com"}})
	handleProjectSettingsUpdated(msg)

	if spy.patchCalls != 1 {
		t.Fatalf("PATCH calls = %d, want 1", spy.patchCalls)
	}
	if spy.lastMethod != http.MethodPatch {
		t.Errorf("method = %s, want PATCH", spy.lastMethod)
	}
	if want := "/project-service/v1/projects/" + bridgeTestProjectSFID; spy.lastPath != want {
		t.Errorf("path = %s, want %s", spy.lastPath, want)
	}
	if got := spy.lastBody["ProgramManagerID"]; got != bridgeTestPMSFID {
		t.Errorf("ProgramManagerID = %q, want %q", got, bridgeTestPMSFID)
	}
	// The unchanged ED must be omitted entirely: the v1 PATCH is partial, and
	// re-sending it from the (possibly stale) v1-objects replica could revert a
	// newer v1 assignment.
	if got, present := spy.lastBody["ExecutiveDirectorID"]; present {
		t.Errorf("ExecutiveDirectorID = %q in payload, want omitted (unchanged field)", got)
	}
}

func TestHandleProjectSettingsUpdated_NoStaffChangeSkips(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusOK)

	pm := &events.UserInfo{Username: "staffpm", Email: "staffpm@example.com"}
	msg := settingsUpdatedMsg(t, "test-actor",
		events.ProjectSettings{ProgramManager: pm, MissionStatement: "old"},
		events.ProjectSettings{ProgramManager: pm, MissionStatement: "new"})
	handleProjectSettingsUpdated(msg)

	if spy.patchCalls != 0 {
		t.Fatalf("PATCH calls = %d, want 0 (mission-only change must not sync staff)", spy.patchCalls)
	}
}

func TestHandleProjectSettingsUpdated_FormationLead(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusOK)
	lead := &events.FormationLead{Name: "Alice Example", Email: "alice@example.com", Avatar: "https://example.com/avatar.png"}
	msg := settingsUpdatedMsg(t, "test-actor", events.ProjectSettings{}, events.ProjectSettings{FormationLead: lead})
	handleProjectSettingsUpdated(msg)
	if spy.patchCalls != 1 {
		t.Fatalf("PATCH calls = %d, want 1", spy.patchCalls)
	}
	var got struct{ Name, Email, Avatar string }
	if err := json.Unmarshal(spy.lastJSON["FormationLead"], &got); err != nil {
		t.Fatalf("decode FormationLead: %v", err)
	}
	if got.Name != lead.Name || got.Email != lead.Email || got.Avatar != lead.Avatar {
		t.Errorf("FormationLead = %+v, want %+v", got, lead)
	}
	if _, ok := spy.lastJSON["ProgramManagerID"]; ok {
		t.Error("unchanged program manager must be omitted")
	}

	// Clearing must send an empty object, not omit/null (which v1 preserves).
	readV1ProjectStaffSnapshot = func(context.Context, string) (*v1ProjectStaffSnapshot, error) {
		return &v1ProjectStaffSnapshot{staff: map[string]string{
			"formation_lead_name": lead.Name, "formation_lead_email": lead.Email, "formation_lead_avatar": lead.Avatar,
		}, revision: 2}, nil
	}
	handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor", events.ProjectSettings{FormationLead: lead}, events.ProjectSettings{}))
	if spy.patchCalls != 2 {
		t.Fatalf("PATCH calls = %d, want 2", spy.patchCalls)
	}
	if string(spy.lastJSON["FormationLead"]) != `{"Name":"","Email":"","Avatar":""}` {
		t.Errorf("clear FormationLead = %s, want empty subfields", spy.lastJSON["FormationLead"])
	}

	// An echo from the v1 project record must not cause another v1 PATCH.
	readV1ProjectStaffSnapshot = func(context.Context, string) (*v1ProjectStaffSnapshot, error) {
		return &v1ProjectStaffSnapshot{staff: map[string]string{
			"formation_lead_name": lead.Name, "formation_lead_email": lead.Email, "formation_lead_avatar": lead.Avatar,
		}, revision: 3}, nil
	}
	handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor", events.ProjectSettings{}, events.ProjectSettings{FormationLead: lead}, events.OriginV1SyncHelper))
	if spy.patchCalls != 2 {
		t.Fatalf("PATCH calls = %d, want 2 (v1-origin event must skip)", spy.patchCalls)
	}
}

func TestHandleProjectSettingsUpdated_FormationLeadFullWriteTracked(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusGatewayTimeout)
	oldLead := &events.FormationLead{Name: "Alice Example", Email: "old@example.com", Avatar: "https://example.com/avatar.png"}
	spy.liveFormationLead = oldLead
	newLead := &events.FormationLead{Name: oldLead.Name, Email: "new@example.com", Avatar: oldLead.Avatar}
	readV1ProjectStaffSnapshot = func(context.Context, string) (*v1ProjectStaffSnapshot, error) {
		return &v1ProjectStaffSnapshot{staff: map[string]string{
			"formation_lead_name": oldLead.Name, "formation_lead_email": oldLead.Email,
			"formation_lead_avatar": oldLead.Avatar,
		}, revision: 1}, nil
	}
	handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor",
		events.ProjectSettings{FormationLead: oldLead}, events.ProjectSettings{FormationLead: newLead}))
	if spy.patchCalls != 1 {
		t.Fatalf("PATCH calls = %d, want 1", spy.patchCalls)
	}
	// Even though only the email differed, v1 received all three fields.
	// The timed-out request might finish late, so each transmitted value must
	// remain in the pending-write log until replication can confirm it.
	for field, want := range map[string]string{
		"formation_lead_name": newLead.Name, "formation_lead_email": newLead.Email,
		"formation_lead_avatar": newLead.Avatar,
	} {
		writes := recentV1StaffWrites.writes[v1StaffWriteKey(bridgeTestProjectSFID, field)]
		if len(writes) != 1 || writes[0].value != want || writes[0].confirmed {
			t.Errorf("pending %s = %+v, want one unconfirmed write of %q", field, writes, want)
		}
	}
}

func TestHandleProjectSettingsUpdated_FormationLeadPreservesLiveSubfields(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusOK)
	oldLead := &events.FormationLead{Name: "Alice Example", Email: "old@example.com", Avatar: "https://example.com/old.png"}
	newLead := &events.FormationLead{Name: oldLead.Name, Email: oldLead.Email, Avatar: "https://example.com/new.png"}
	spy.liveFormationLead = &events.FormationLead{Name: "Alice Example", Email: "newer@example.com", Avatar: oldLead.Avatar}
	readV1ProjectStaffSnapshot = func(context.Context, string) (*v1ProjectStaffSnapshot, error) {
		return &v1ProjectStaffSnapshot{staff: map[string]string{
			"formation_lead_name": oldLead.Name, "formation_lead_email": oldLead.Email, "formation_lead_avatar": oldLead.Avatar,
		}, revision: 1}, nil
	}
	handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor",
		events.ProjectSettings{FormationLead: oldLead}, events.ProjectSettings{FormationLead: newLead}))
	if spy.patchCalls != 1 {
		t.Fatalf("PATCH calls = %d, want 1", spy.patchCalls)
	}
	if !spy.getBypassedCache {
		t.Error("live Formation Lead GET must bypass v1 cache")
	}
	var got events.FormationLead
	if err := json.Unmarshal(spy.lastJSON["FormationLead"], &got); err != nil {
		t.Fatal(err)
	}
	if got.Name != oldLead.Name || got.Email != "newer@example.com" || got.Avatar != newLead.Avatar {
		t.Errorf("FormationLead = %+v, want live name/email with updated avatar", got)
	}
}

func TestHandleProjectSettingsUpdated_FormationLeadPreservesPendingIntent(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusGatewayTimeout)
	oldLead := &events.FormationLead{Name: "Alice Example", Email: "old@example.com", Avatar: "https://example.com/old.png"}
	newEmail := &events.FormationLead{Name: oldLead.Name, Email: "new@example.com", Avatar: oldLead.Avatar}
	newAvatar := &events.FormationLead{Name: oldLead.Name, Email: newEmail.Email, Avatar: "https://example.com/new.png"}
	spy.liveFormationLead = oldLead // The timed-out email PATCH has not reached v1 yet.
	readV1ProjectStaffSnapshot = func(context.Context, string) (*v1ProjectStaffSnapshot, error) {
		return &v1ProjectStaffSnapshot{staff: map[string]string{
			"formation_lead_name": oldLead.Name, "formation_lead_email": oldLead.Email, "formation_lead_avatar": oldLead.Avatar,
		}, revision: 1}, nil
	}
	handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor", events.ProjectSettings{FormationLead: oldLead}, events.ProjectSettings{FormationLead: newEmail}))
	if spy.patchCalls != 1 {
		t.Fatalf("email PATCH calls = %d, want 1", spy.patchCalls)
	}
	marker, err := mappingStore.Get(t.Context(), formationReconcilePrefix+bridgeTestProjectUID)
	if err != nil || len(marker.Value) == 0 || bytes.Contains(marker.Value, []byte("new@example.com")) {
		t.Fatalf("timeout must retain identifier-only repair obligation: marker=%s err=%v", marker.Value, err)
	}
	spy.patchStatus = http.StatusOK
	handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor", events.ProjectSettings{FormationLead: newEmail}, events.ProjectSettings{FormationLead: newAvatar}))
	if spy.patchCalls != 2 {
		t.Fatalf("PATCH calls = %d, want 2", spy.patchCalls)
	}
	var got events.FormationLead
	if err := json.Unmarshal(spy.lastJSON["FormationLead"], &got); err != nil {
		t.Fatal(err)
	}
	if got.Email != newEmail.Email || got.Avatar != newAvatar.Avatar {
		t.Errorf("later PATCH = %+v, want pending email %q and new avatar %q", got, newEmail.Email, newAvatar.Avatar)
	}
}

func TestHandleProjectSettingsUpdated_FormationLeadPreservesLiveAfterConfirmed(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusOK)
	oldLead := &events.FormationLead{Name: "Alice Example", Email: "old@example.com", Avatar: "https://example.com/old.png"}
	newEmail := &events.FormationLead{Name: oldLead.Name, Email: "new@example.com", Avatar: oldLead.Avatar}
	newAvatar := &events.FormationLead{Name: oldLead.Name, Email: newEmail.Email, Avatar: "https://example.com/new.png"}
	spy.liveFormationLead = oldLead
	readV1ProjectStaffSnapshot = func(context.Context, string) (*v1ProjectStaffSnapshot, error) {
		return &v1ProjectStaffSnapshot{staff: map[string]string{
			"formation_lead_name": oldLead.Name, "formation_lead_email": oldLead.Email, "formation_lead_avatar": oldLead.Avatar,
		}, revision: 1}, nil
	}
	handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor", events.ProjectSettings{FormationLead: oldLead}, events.ProjectSettings{FormationLead: newEmail}))
	if spy.patchCalls != 1 {
		t.Fatalf("email PATCH calls = %d, want 1", spy.patchCalls)
	}
	// The completed PATCH cannot still finish late. PCC has since renamed the
	// live contact; a later v2 avatar-only edit must preserve that new name.
	spy.liveFormationLead = &events.FormationLead{Name: "Carol Fixture", Email: newEmail.Email, Avatar: oldLead.Avatar}
	handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor", events.ProjectSettings{FormationLead: newEmail}, events.ProjectSettings{FormationLead: newAvatar}))
	if spy.patchCalls != 2 {
		t.Fatalf("PATCH calls = %d, want 2", spy.patchCalls)
	}
	var got events.FormationLead
	if err := json.Unmarshal(spy.lastJSON["FormationLead"], &got); err != nil {
		t.Fatal(err)
	}
	if got.Name != "Carol Fixture" || got.Email != newEmail.Email || got.Avatar != newAvatar.Avatar {
		t.Errorf("later PATCH = %+v, want live PCC name, confirmed email and new avatar", got)
	}
}

func TestHandleProjectSettingsUpdated_FormationLeadComparesLiveV1(t *testing.T) {
	for _, tt := range []struct {
		name            string
		replica         map[string]string
		old, next, live *events.FormationLead
		wantName        string
	}{
		{
			name:     "restore replica value after newer PCC edit",
			replica:  map[string]string{"formation_lead_name": "Alice Example"},
			old:      &events.FormationLead{Name: "Bob Fixture"},
			next:     &events.FormationLead{Name: "Alice Example"},
			live:     &events.FormationLead{Name: "Bob Fixture"},
			wantName: "Alice Example",
		},
		{
			name:     "clear contact absent in replica but present in v1",
			replica:  map[string]string{},
			old:      &events.FormationLead{Name: "Bob Fixture"},
			live:     &events.FormationLead{Name: "Bob Fixture"},
			wantName: "",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			spy := setupStaffBridgeTest(t, http.StatusOK)
			spy.liveFormationLead = tt.live
			readV1ProjectStaffSnapshot = func(context.Context, string) (*v1ProjectStaffSnapshot, error) {
				return &v1ProjectStaffSnapshot{staff: tt.replica, revision: 1}, nil
			}
			handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor", events.ProjectSettings{FormationLead: tt.old}, events.ProjectSettings{FormationLead: tt.next}))
			if spy.patchCalls != 1 {
				t.Fatalf("PATCH calls = %d, want 1 even though replica matches target", spy.patchCalls)
			}
			var got events.FormationLead
			if err := json.Unmarshal(spy.lastJSON["FormationLead"], &got); err != nil {
				t.Fatal(err)
			}
			if got.Name != tt.wantName {
				t.Errorf("FormationLead.Name = %q, want %q", got.Name, tt.wantName)
			}
		})
	}
}

func TestHandleProjectSettingsUpdated_FormationReadFailurePreservesOtherStaff(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusOK)
	origFetch := fetchLiveFormationLead
	fetchLiveFormationLead = func(ctx context.Context, _ string) (*events.FormationLead, error) {
		if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > 10*time.Second || time.Until(deadline) < 9*time.Second {
			t.Errorf("Formation Lead GET deadline = %v, want about 10s", deadline)
		}
		return nil, errors.New("test v1 GET unavailable")
	}
	t.Cleanup(func() { fetchLiveFormationLead = origFetch })
	resolveV1UserSFIDByUsername = func(_ context.Context, username string) (string, error) {
		if username == "staffpm" {
			return bridgeTestPMSFID, nil
		}
		return "", nil
	}
	handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor", events.ProjectSettings{}, events.ProjectSettings{
		ProgramManager: &events.UserInfo{Username: "staffpm"}, FormationLead: &events.FormationLead{Name: "Alice Example"},
	}))
	if spy.patchCalls != 1 || spy.lastBody["ProgramManagerID"] != bridgeTestPMSFID {
		t.Errorf("PATCH calls = %d, body = %v; want independent PM update", spy.patchCalls, spy.lastBody)
	}
	if _, ok := spy.lastJSON["FormationLead"]; ok {
		t.Error("failed Formation Lead GET must omit only FormationLead")
	}
	marker, err := mappingStore.Get(t.Context(), formationReconcilePrefix+bridgeTestProjectUID)
	if err != nil || len(marker.Value) == 0 {
		t.Errorf("failed live read lost Formation Lead recovery marker: err=%v", err)
	}
}

func TestHandleProjectSettingsUpdated_FormationBeforeReplica(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusOK)
	readV1ProjectStaffSnapshot = func(context.Context, string) (*v1ProjectStaffSnapshot, error) {
		return nil, nil // v1 create succeeded but its WAL record has not arrived.
	}
	handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor", events.ProjectSettings{}, events.ProjectSettings{
		FormationLead:  &events.FormationLead{Name: "Alice Example", Email: "alice@example.com"},
		ProgramManager: &events.UserInfo{Username: "staffpm"},
	}))
	if spy.patchCalls != 1 {
		t.Fatalf("PATCH calls = %d, want Formation Lead update against live v1", spy.patchCalls)
	}
	if _, ok := spy.lastJSON["FormationLead"]; !ok {
		t.Error("FormationLead omitted before v1 replica appeared")
	}
	if _, ok := spy.lastJSON["ProgramManagerID"]; ok {
		t.Error("PM cannot sync without a v1 replica of contact IDs")
	}
}

func TestHandleProjectSettingsUpdated_OpportunityOwnerOnlyIgnored(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusOK)

	// AC-2: opportunity_owner diffs are logged and ignored — SFDC-owned,
	// one-way v1->v2.
	msg := settingsUpdatedMsg(t, "test-actor",
		events.ProjectSettings{},
		events.ProjectSettings{OpportunityOwner: &events.UserInfo{Username: "staffowner"}})
	handleProjectSettingsUpdated(msg)

	if spy.patchCalls != 0 {
		t.Fatalf("PATCH calls = %d, want 0 (opportunity_owner must never sync v2->v1)", spy.patchCalls)
	}
}

func TestHandleProjectSettingsUpdated_OriginSkip(t *testing.T) {
	for _, tc := range []struct {
		name, actor, origin string
		wantCalls           int
	}{
		{name: "signed human relay", actor: "test-user", origin: events.OriginV1SyncHelper},
		{name: "signed machine relay", actor: "other-client@clients", origin: events.OriginV1SyncHelper},
		{name: "legacy service actor", actor: "test-heimdall-client@clients"},
		{name: "same human direct edit", actor: "test-user", wantCalls: 1},
		{name: "unknown event origin is not v1", actor: "test-user", origin: "future_source", wantCalls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spy := setupStaffBridgeTest(t, http.StatusOK)
			resolveV1UserSFIDByUsername = func(context.Context, string) (string, error) { return bridgeTestPMSFID, nil }
			handleProjectSettingsUpdated(settingsUpdatedMsg(t, tc.actor,
				events.ProjectSettings{},
				events.ProjectSettings{ProgramManager: &events.UserInfo{Username: "test-pm"}}, tc.origin))
			if spy.patchCalls != tc.wantCalls {
				t.Fatalf("PATCH calls = %d, want %d", spy.patchCalls, tc.wantCalls)
			}
		})
	}
}

func TestHandleProjectSettingsUpdated_OtherMachineActorStillSyncs(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusOK)
	resolveV1UserSFIDByUsername = func(context.Context, string) (string, error) { return bridgeTestPMSFID, nil }

	// Only our own client ID is skipped; a different M2M actor (e.g. a manual
	// API correction) must still sync.
	msg := settingsUpdatedMsg(t, "some-other-client@clients",
		events.ProjectSettings{},
		events.ProjectSettings{ProgramManager: &events.UserInfo{Username: "staffpm"}})
	handleProjectSettingsUpdated(msg)

	if spy.patchCalls != 1 {
		t.Fatalf("PATCH calls = %d, want 1", spy.patchCalls)
	}
}

func TestHandleProjectSettingsUpdated_UnmappedProjectSkips(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusOK)
	getV1ProjectSFIDByUID = func(context.Context, string) (string, error) { return "", nil }

	msg := settingsUpdatedMsg(t, "test-actor",
		events.ProjectSettings{},
		events.ProjectSettings{ProgramManager: &events.UserInfo{Username: "staffpm"}})
	handleProjectSettingsUpdated(msg)

	if spy.patchCalls != 0 {
		t.Fatalf("PATCH calls = %d, want 0 (unmapped project must be skipped)", spy.patchCalls)
	}
}

func TestHandleProjectSettingsUpdated_NoDiffVsV1Skips(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusOK)
	resolveV1UserSFIDByUsername = func(context.Context, string) (string, error) { return bridgeTestPMSFID, nil }
	// AC-4: v1 already holds the resolved value (PCC-originated edit).
	readV1ProjectStaffSnapshot = func(context.Context, string) (*v1ProjectStaffSnapshot, error) {
		return &v1ProjectStaffSnapshot{staff: map[string]string{"program_manager__c": bridgeTestPMSFID}, revision: 1}, nil
	}

	msg := settingsUpdatedMsg(t, "test-actor",
		events.ProjectSettings{},
		events.ProjectSettings{ProgramManager: &events.UserInfo{Username: "staffpm"}})
	handleProjectSettingsUpdated(msg)

	if spy.patchCalls != 0 {
		t.Fatalf("PATCH calls = %d, want 0 (no staff diff vs v1)", spy.patchCalls)
	}
}

func TestHandleProjectSettingsUpdated_ClearWritesNone(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusOK)
	readV1ProjectStaffSnapshot = func(context.Context, string) (*v1ProjectStaffSnapshot, error) {
		return &v1ProjectStaffSnapshot{staff: map[string]string{"program_manager__c": bridgeTestPMSFID}, revision: 1}, nil
	}

	msg := settingsUpdatedMsg(t, "test-actor",
		events.ProjectSettings{ProgramManager: &events.UserInfo{Username: "staffpm"}},
		events.ProjectSettings{})
	handleProjectSettingsUpdated(msg)

	if spy.patchCalls != 1 {
		t.Fatalf("PATCH calls = %d, want 1", spy.patchCalls)
	}
	if got := spy.lastBody["ProgramManagerID"]; got != v1ClearStaffValue {
		t.Errorf("ProgramManagerID = %q, want %q (clear literal)", got, v1ClearStaffValue)
	}
}

// A user assigned in v2 with no v1 contact — e.g. an LFXSS manual staff entry,
// which carries name + email and an empty username (updateProjectStaff in
// lfx-self-serve apps/lfx-one/src/server/services/project.service.ts) — must
// leave the existing v1 assignment alone rather than clearing it.
func TestHandleProjectSettingsUpdated_UnresolvableUserLeavesV1Unchanged(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusOK)
	readV1ProjectStaffSnapshot = func(context.Context, string) (*v1ProjectStaffSnapshot, error) {
		return &v1ProjectStaffSnapshot{staff: map[string]string{"program_manager__c": bridgeTestPMSFID}, revision: 1}, nil
	}
	// Default seams resolve nothing for this user.

	msg := settingsUpdatedMsg(t, "test-actor",
		events.ProjectSettings{ProgramManager: &events.UserInfo{Username: "staffpm"}},
		events.ProjectSettings{ProgramManager: &events.UserInfo{Name: "Ghost User", Email: "ghost@example.com"}})
	handleProjectSettingsUpdated(msg)

	if spy.patchCalls != 0 {
		t.Fatalf("PATCH calls = %d, want 0 (unresolvable assignee must not clear the v1 field)", spy.patchCalls)
	}
}

// An unresolvable field must not block the sibling field that did resolve.
func TestHandleProjectSettingsUpdated_UnresolvableFieldDoesNotBlockSibling(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusOK)
	resolveV1UserSFIDByUsername = func(_ context.Context, username string) (string, error) {
		if username == "staffpm" {
			return bridgeTestPMSFID, nil
		}
		return "", nil
	}

	msg := settingsUpdatedMsg(t, "test-actor",
		events.ProjectSettings{},
		events.ProjectSettings{
			ExecutiveDirector: &events.UserInfo{Name: "Ghost User", Email: "ghost@example.com"},
			ProgramManager:    &events.UserInfo{Username: "staffpm"},
		})
	handleProjectSettingsUpdated(msg)

	if spy.patchCalls != 1 {
		t.Fatalf("PATCH calls = %d, want 1", spy.patchCalls)
	}
	if got := spy.lastBody["ProgramManagerID"]; got != bridgeTestPMSFID {
		t.Errorf("ProgramManagerID = %q, want %q", got, bridgeTestPMSFID)
	}
	if got, present := spy.lastBody["ExecutiveDirectorID"]; present {
		t.Errorf("ExecutiveDirectorID = %q in payload, want omitted (unresolvable)", got)
	}
}

func TestHandleProjectSettingsUpdated_EmailFallback(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusOK)
	usernameCalled := false
	resolveV1UserSFIDByUsername = func(context.Context, string) (string, error) {
		usernameCalled = true
		return "", nil
	}
	resolveV1UserSFIDByEmail = func(_ context.Context, email string) (string, error) {
		if email == "staffemail@example.com" {
			return "0032M00002cQF7WQAW", nil
		}
		return "", nil
	}

	msg := settingsUpdatedMsg(t, "test-actor",
		events.ProjectSettings{},
		events.ProjectSettings{ProgramManager: &events.UserInfo{Email: "staffemail@example.com"}})
	handleProjectSettingsUpdated(msg)

	if usernameCalled {
		t.Error("username resolver called for empty username; want email fallback only")
	}
	if spy.patchCalls != 1 {
		t.Fatalf("PATCH calls = %d, want 1", spy.patchCalls)
	}
	if got := spy.lastBody["ProgramManagerID"]; got != "0032M00002cQF7WQAW" {
		t.Errorf("ProgramManagerID = %q, want %q", got, "0032M00002cQF7WQAW")
	}
}

// An email that more than one live v1 contact holds must not pick one of them
// (lfx-self-serve-ops#1937): the field is left unchanged like any unresolved
// user, and the sibling field that did resolve is still written.
func TestHandleProjectSettingsUpdated_AmbiguousEmailLeavesV1Unchanged(t *testing.T) {
	const edSFID = "0032M00002cQF7WQAW"
	spy := setupStaffBridgeTest(t, http.StatusOK)
	resolveV1UserSFIDByUsername = func(_ context.Context, username string) (string, error) {
		if username == "staffed" {
			return edSFID, nil
		}
		return "", nil
	}
	var emails []string
	resolveV1UserSFIDByEmail = func(_ context.Context, email string) (string, error) {
		emails = append(emails, email)
		return "", fmt.Errorf("resolve: %w", errAmbiguousV1Contact)
	}

	msg := settingsUpdatedMsg(t, "test-actor",
		events.ProjectSettings{},
		events.ProjectSettings{
			ExecutiveDirector: &events.UserInfo{Username: "staffed"},
			ProgramManager:    &events.UserInfo{Email: "shared-1937@example.invalid"},
		})
	handleProjectSettingsUpdated(msg)

	if len(emails) != 1 || emails[0] != "shared-1937@example.invalid" {
		t.Errorf("email resolver called with %q; want one call for the program manager", emails)
	}
	if spy.patchCalls != 1 {
		t.Fatalf("PATCH calls = %d, want 1", spy.patchCalls)
	}
	if got := spy.lastBody["ExecutiveDirectorID"]; got != edSFID {
		t.Errorf("ExecutiveDirectorID = %q, want %q", got, edSFID)
	}
	if got, present := spy.lastBody["ProgramManagerID"]; present {
		t.Errorf("ProgramManagerID = %q in payload, want omitted (ambiguous email)", got)
	}
}

func TestHandleProjectSettingsUpdated_ResolutionErrorAborts(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusOK)
	resolveV1UserSFIDByUsername = func(context.Context, string) (string, error) {
		return "", errors.New("v1 DB unavailable")
	}

	msg := settingsUpdatedMsg(t, "test-actor",
		events.ProjectSettings{},
		events.ProjectSettings{ProgramManager: &events.UserInfo{Username: "staffpm"}})
	handleProjectSettingsUpdated(msg)

	if spy.patchCalls != 0 {
		t.Fatalf("PATCH calls = %d, want 0 (transient resolution failure must not write)", spy.patchCalls)
	}
}

func TestHandleProjectSettingsUpdated_MissingV1RecordSkips(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusOK)
	resolveV1UserSFIDByUsername = func(context.Context, string) (string, error) { return bridgeTestPMSFID, nil }
	readV1ProjectStaffSnapshot = func(context.Context, string) (*v1ProjectStaffSnapshot, error) { return nil, nil }

	msg := settingsUpdatedMsg(t, "test-actor",
		events.ProjectSettings{},
		events.ProjectSettings{ProgramManager: &events.UserInfo{Username: "staffpm"}})
	handleProjectSettingsUpdated(msg)

	if spy.patchCalls != 0 {
		t.Fatalf("PATCH calls = %d, want 0 (missing v1 record must be skipped)", spy.patchCalls)
	}
}

func TestHandleProjectSettingsUpdated_Patch404IsTerminalSkip(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusNotFound)
	resolveV1UserSFIDByUsername = func(context.Context, string) (string, error) { return bridgeTestPMSFID, nil }

	// Platform-native (lf...) projects 404 on the v1 API; the handler warns and
	// moves on without retrying.
	msg := settingsUpdatedMsg(t, "test-actor",
		events.ProjectSettings{},
		events.ProjectSettings{ProgramManager: &events.UserInfo{Username: "staffpm"}})
	handleProjectSettingsUpdated(msg)

	if spy.patchCalls != 1 {
		t.Fatalf("PATCH calls = %d, want exactly 1 (no retry on 404)", spy.patchCalls)
	}
}

func TestHandleProjectSettingsUpdated_EDChangeOmitsUnchangedPM(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusOK)
	resolveV1UserSFIDByUsername = func(_ context.Context, username string) (string, error) {
		if username == "staffed" {
			return "0034100001oQRLDAA4", nil
		}
		return "", nil
	}
	readV1ProjectStaffSnapshot = func(context.Context, string) (*v1ProjectStaffSnapshot, error) {
		return &v1ProjectStaffSnapshot{staff: map[string]string{"program_manager__c": bridgeTestPMSFID}, revision: 1}, nil
	}

	msg := settingsUpdatedMsg(t, "test-actor",
		events.ProjectSettings{ProgramManager: &events.UserInfo{Username: "staffpm"}},
		events.ProjectSettings{
			ProgramManager:    &events.UserInfo{Username: "staffpm"},
			ExecutiveDirector: &events.UserInfo{Username: "staffed"},
		})
	handleProjectSettingsUpdated(msg)

	if spy.patchCalls != 1 {
		t.Fatalf("PATCH calls = %d, want 1", spy.patchCalls)
	}
	if got := spy.lastBody["ExecutiveDirectorID"]; got != "0034100001oQRLDAA4" {
		t.Errorf("ExecutiveDirectorID = %q, want %q", got, "0034100001oQRLDAA4")
	}
	// The unchanged PM is left out of the partial PATCH entirely.
	if got, present := spy.lastBody["ProgramManagerID"]; present {
		t.Errorf("ProgramManagerID = %q in payload, want omitted (unchanged field)", got)
	}
}

// Regression (GH-1802): the LFXSS staff dialog saves one role at a time, so a
// second edit can arrive while v1-objects still shows the pre-first-edit value
// for the other role. That stale value must never be echoed back to v1.
func TestHandleProjectSettingsUpdated_StaleReplicaDoesNotRevertSiblingField(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusOK)
	resolveV1UserSFIDByUsername = func(_ context.Context, username string) (string, error) {
		if username == "staffpm" {
			return bridgeTestPMSFID, nil
		}
		return "", nil
	}
	// v1 already carries the new ED from the first edit, but the KV replica
	// still holds the previous one because the WAL pipeline has not caught up.
	readV1ProjectStaffSnapshot = func(context.Context, string) (*v1ProjectStaffSnapshot, error) {
		return &v1ProjectStaffSnapshot{staff: map[string]string{"executive_director__c": "0034100001staleED"}, revision: 1}, nil
	}

	ed := &events.UserInfo{Username: "staffed"}
	msg := settingsUpdatedMsg(t, "test-actor",
		events.ProjectSettings{ExecutiveDirector: ed},
		events.ProjectSettings{ExecutiveDirector: ed, ProgramManager: &events.UserInfo{Username: "staffpm"}})
	handleProjectSettingsUpdated(msg)

	if spy.patchCalls != 1 {
		t.Fatalf("PATCH calls = %d, want 1", spy.patchCalls)
	}
	if got := spy.lastBody["ProgramManagerID"]; got != bridgeTestPMSFID {
		t.Errorf("ProgramManagerID = %q, want %q", got, bridgeTestPMSFID)
	}
	if got, present := spy.lastBody["ExecutiveDirectorID"]; present {
		t.Errorf("ExecutiveDirectorID = %q sent from the stale replica, want omitted", got)
	}
}

// staleStaffReplica stubs a v1-objects ED value that tests change between
// events to model WAL replication lag, and resolves usernames from a fixed
// table of synthetic contacts.
func staleStaffReplica(t *testing.T, replicatedED *string) {
	t.Helper()
	contacts := map[string]string{"stafforiginal": "0034100001origED", "staffnew": "0034100001newED", "staffpcc": "0034100001pccED"}
	resolveV1UserSFIDByUsername = func(_ context.Context, username string) (string, error) {
		return contacts[username], nil
	}
	readV1ProjectStaffSnapshot = func(context.Context, string) (*v1ProjectStaffSnapshot, error) {
		return &v1ProjectStaffSnapshot{staff: map[string]string{"executive_director__c": *replicatedED}, revision: 1}, nil
	}
}

// Regression (lfx-self-serve#5034): assign a new ED, then restore the original
// before v1-objects replicates the first PATCH. The stale replica still shows
// the original, but v1 holds the new ED, so the restore must be sent.
func TestHandleProjectSettingsUpdated_RevertBeforeReplicationPatches(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusOK)
	replicatedED := "0034100001origED"
	staleStaffReplica(t, &replicatedED)

	original := &events.UserInfo{Username: "stafforiginal"}
	assigned := &events.UserInfo{Username: "staffnew"}
	handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor",
		events.ProjectSettings{ExecutiveDirector: original},
		events.ProjectSettings{ExecutiveDirector: assigned}))
	handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor",
		events.ProjectSettings{ExecutiveDirector: assigned},
		events.ProjectSettings{ExecutiveDirector: original}))

	if spy.patchCalls != 2 {
		t.Fatalf("PATCH calls = %d, want 2 (assign, then restore)", spy.patchCalls)
	}
	if got := spy.lastBody["ExecutiveDirectorID"]; got != "0034100001origED" {
		t.Errorf("ExecutiveDirectorID = %q, want the restored original", got)
	}
}

// Regression (lfx-self-serve#5034): assign an ED to a project that had none,
// then clear it before v1-objects replicates. The stale replica is still
// empty, but v1 holds the assignment, so the clear must be sent.
func TestHandleProjectSettingsUpdated_ClearBeforeReplicationPatches(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusOK)
	replicatedED := ""
	staleStaffReplica(t, &replicatedED)

	assigned := &events.UserInfo{Username: "staffnew"}
	handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor",
		events.ProjectSettings{},
		events.ProjectSettings{ExecutiveDirector: assigned}))
	handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor",
		events.ProjectSettings{ExecutiveDirector: assigned},
		events.ProjectSettings{}))

	if spy.patchCalls != 2 {
		t.Fatalf("PATCH calls = %d, want 2 (assign, then clear)", spy.patchCalls)
	}
	if got := spy.lastBody["ExecutiveDirectorID"]; got != v1ClearStaffValue {
		t.Errorf("ExecutiveDirectorID = %q, want %q", got, v1ClearStaffValue)
	}
}

// Once v1-objects shows the bridge's write, the replica is authoritative
// again: a later PCC edit echoed through v1->v2 must still no-op.
func TestHandleProjectSettingsUpdated_ReplicatedWriteNoLongerShadowsV1(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusOK)
	replicatedED := "0034100001origED"
	staleStaffReplica(t, &replicatedED)

	assigned := &events.UserInfo{Username: "staffnew"}
	handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor",
		events.ProjectSettings{ExecutiveDirector: &events.UserInfo{Username: "stafforiginal"}},
		events.ProjectSettings{ExecutiveDirector: assigned}))

	// The write replicates, then is superseded by a PCC edit whose v1->v2 echo
	// arrives after v1-objects carries it.
	replicatedED = "0034100001newED"
	replicateBridgeStaff(t, 2, map[string]any{"executive_director__c": replicatedED})
	replicatedED = "0034100001pccED"
	readV1ProjectStaffSnapshot = func(context.Context, string) (*v1ProjectStaffSnapshot, error) {
		return &v1ProjectStaffSnapshot{staff: map[string]string{"executive_director__c": replicatedED}, revision: 3}, nil
	}
	handleProjectSettingsUpdated(settingsUpdatedMsg(t, "v1-user",
		events.ProjectSettings{ExecutiveDirector: assigned},
		events.ProjectSettings{ExecutiveDirector: &events.UserInfo{Username: "staffpcc"}}))

	if spy.patchCalls != 1 {
		t.Fatalf("PATCH calls = %d, want 1 (the v2 assignment only; echoes no-op)", spy.patchCalls)
	}
}

// A write that never shows up in v1-objects stops shadowing it after
// v1StaffWriteFreshness, so the replica decides again.
func TestHandleProjectSettingsUpdated_ExpiredWriteFallsBackToReplica(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusOK)
	replicatedED := "0034100001origED"
	staleStaffReplica(t, &replicatedED)
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	staffWriteNow = func() time.Time { return now }

	original := &events.UserInfo{Username: "stafforiginal"}
	assigned := &events.UserInfo{Username: "staffnew"}
	handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor",
		events.ProjectSettings{ExecutiveDirector: original},
		events.ProjectSettings{ExecutiveDirector: assigned}))
	now = now.Add(v1StaffWriteFreshness + time.Second)
	handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor",
		events.ProjectSettings{ExecutiveDirector: assigned},
		events.ProjectSettings{ExecutiveDirector: original}))

	if spy.patchCalls != 1 {
		t.Fatalf("PATCH calls = %d, want 1 (expired write no longer overrides the replica)", spy.patchCalls)
	}
}

// A 5xx may have reached v1, so the attempted value is remembered and a revert
// is still sent; a 4xx was rejected, so the replica decides.
func TestHandleProjectSettingsUpdated_FailedWriteOutcome(t *testing.T) {
	tests := []struct {
		name        string
		firstStatus int
		wantCalls   int
	}{
		{"5xx outcome unknown, revert sent", http.StatusBadGateway, 2},
		{"4xx rejected, revert matches replica", http.StatusBadRequest, 1},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			spy := setupStaffBridgeTest(t, tc.firstStatus)
			replicatedED := "0034100001origED"
			staleStaffReplica(t, &replicatedED)

			original := &events.UserInfo{Username: "stafforiginal"}
			assigned := &events.UserInfo{Username: "staffnew"}
			handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor",
				events.ProjectSettings{ExecutiveDirector: original},
				events.ProjectSettings{ExecutiveDirector: assigned}))
			spy.patchStatus = http.StatusOK
			handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor",
				events.ProjectSettings{ExecutiveDirector: assigned},
				events.ProjectSettings{ExecutiveDirector: original}))

			if spy.patchCalls != tc.wantCalls {
				t.Fatalf("PATCH calls = %d, want %d", spy.patchCalls, tc.wantCalls)
			}
		})
	}
}

// Replication acknowledgements pass through the real KV handler, which must
// retire them before shouldSkipSync drops service-authored WAL echoes.
func replicateBridgeStaff(t *testing.T, revision uint64, fields map[string]any) {
	t.Helper()
	fields["lastmodifiedbyid"] = cfg.Auth0ClientID + "@clients"
	data, err := json.Marshal(fields)
	if err != nil {
		t.Fatal(err)
	}
	if handleKVPut(t.Context(), &fakeKVEntry{key: "salesforce-project__c." + bridgeTestProjectSFID, value: data, revision: revision}) {
		t.Error("own WAL echo must not request retry")
	}
}

func TestHandleProjectSettingsUpdated_WALAckBeforeHTTPResponse(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusOK)
	replicatedED := "0034100001origED"
	staleStaffReplica(t, &replicatedED)
	spy.onPatch = func() {
		replicateBridgeStaff(t, 2, map[string]any{"executive_director__c": "0034100001newED"})
	}
	assigned := &events.UserInfo{Username: "staffnew"}
	handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor",
		events.ProjectSettings{ExecutiveDirector: &events.UserInfo{Username: "stafforiginal"}},
		events.ProjectSettings{ExecutiveDirector: assigned}))
	replicatedED = "0034100001pccED"
	readV1ProjectStaffSnapshot = func(context.Context, string) (*v1ProjectStaffSnapshot, error) {
		return &v1ProjectStaffSnapshot{staff: map[string]string{"executive_director__c": replicatedED}, revision: 3}, nil
	}
	handleProjectSettingsUpdated(settingsUpdatedMsg(t, "v1-user",
		events.ProjectSettings{ExecutiveDirector: assigned},
		events.ProjectSettings{ExecutiveDirector: &events.UserInfo{Username: "staffpcc"}}))
	if spy.patchCalls != 1 {
		t.Fatalf("PATCH calls = %d, want initial write only after early WAL acknowledgement", spy.patchCalls)
	}
}

func TestHandleProjectSettingsUpdated_FormationMarkerBeforePatch(t *testing.T) {
	for _, failMarker := range []bool{false, true} {
		name := "marker visible during PATCH"
		if failMarker {
			name = "marker failure aborts PATCH"
		}
		t.Run(name, func(t *testing.T) {
			spy := setupStaffBridgeTest(t, http.StatusOK)
			if failMarker {
				mappingStore.(*fakeMappingStore).nextCreateErr = errors.New("test marker unavailable")
			}
			spy.onPatch = func() {
				marker, found, err := formationLeadObligation(t.Context(), bridgeTestProjectUID)
				if err != nil || !found || marker.Completed {
					t.Errorf("reverse PATCH was sent without active durable obligation: marker=%+v found=%t err=%v", marker, found, err)
				}
			}
			handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor", events.ProjectSettings{}, events.ProjectSettings{
				FormationLead: &events.FormationLead{Email: "alice@example.com"},
			}))
			if failMarker && spy.patchCalls != 0 || !failMarker && spy.patchCalls != 1 {
				t.Errorf("reverse PATCH calls=%d, failMarker=%t", spy.patchCalls, failMarker)
			}
		})
	}
}

func TestHandleProjectSettingsUpdated_MarkerFailurePreservesIndependentStaff(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusOK)
	resolveV1UserSFIDByUsername = func(_ context.Context, username string) (string, error) {
		if username == "staffpm" {
			return bridgeTestPMSFID, nil
		}
		return "", nil
	}
	mappingStore.(*fakeMappingStore).nextCreateErr = errors.New("test marker unavailable")
	handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor", events.ProjectSettings{}, events.ProjectSettings{
		ProgramManager: &events.UserInfo{Username: "staffpm"},
		FormationLead:  &events.FormationLead{Email: "alice@example.com"},
	}))
	if spy.patchCalls != 1 || spy.lastBody["ProgramManagerID"] != bridgeTestPMSFID {
		t.Errorf("independent PM update lost after Formation Lead marker failure: calls=%d body=%v", spy.patchCalls, spy.lastBody)
	}
	if _, ok := spy.lastJSON["FormationLead"]; ok {
		t.Error("Formation Lead PATCH dispatched without durable repair marker")
	}
}

func TestHandleProjectSettingsUpdated_RejectedLaterWritePreservesPending(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusOK)
	replicatedED := "0034100001origED"
	staleStaffReplica(t, &replicatedED)
	original := &events.UserInfo{Username: "stafforiginal"}
	assigned := &events.UserInfo{Username: "staffnew"}
	rejected := &events.UserInfo{Username: "staffpcc"}
	handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor",
		events.ProjectSettings{ExecutiveDirector: original}, events.ProjectSettings{ExecutiveDirector: assigned}))
	spy.patchStatus = http.StatusBadRequest
	handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor",
		events.ProjectSettings{ExecutiveDirector: assigned}, events.ProjectSettings{ExecutiveDirector: rejected}))
	spy.patchStatus = http.StatusOK
	handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor",
		events.ProjectSettings{ExecutiveDirector: rejected}, events.ProjectSettings{ExecutiveDirector: original}))
	if spy.patchCalls != 3 || spy.lastBody["ExecutiveDirectorID"] != replicatedED {
		t.Fatalf("PATCH calls = %d, body = %v; want revert after rejected later write", spy.patchCalls, spy.lastBody)
	}
}

func TestV1StaffWriteLogAcknowledgements(t *testing.T) {
	const field = "executive_director__c"
	now := time.Now()
	t.Run("human row at confirmed write dispatch floor is stale", func(t *testing.T) {
		l := newV1StaffWriteLog()
		id := l.record("test-project", map[string]string{"formation_lead_name": "Bob Fixture"}, 10, now)
		l.confirm(id)
		_, pending, _ := l.current("test-project", "formation_lead_name", "Alice Example", 10, now)
		if !pending || !l.hasConfirmedWithoutNewerReplica("test-project", "formation_lead_name", 10) {
			t.Error("human row at dispatch revision must not replace the completed v2 contact")
		}
		if l.hasConfirmedWithoutNewerReplica("test-project", "formation_lead_name", 11) {
			t.Error("newer human revision must be allowed to update v2")
		}
	})
	t.Run("late own echo cannot erase intervening human delivery", func(t *testing.T) {
		l := newV1StaffWriteLog()
		id := l.record("test-project", map[string]string{"formation_lead_email": "late@example.com"}, 10, now)
		l.confirm(id)
		l.observeReplication("test-project", map[string]any{"formation_lead_email": "late@example.com"}, 12)
		if !l.humanDeliveryOverwrittenByEcho("test-project", "formation_lead_email", 11, "human@example.com") {
			t.Error("human revision 11 after dispatch 10 and before late echo 12 must be retained")
		}
		if l.humanDeliveryOverwrittenByEcho("test-project", "formation_lead_email", 10, "human@example.com") ||
			l.humanDeliveryOverwrittenByEcho("test-project", "formation_lead_email", 13, "human@example.com") {
			t.Error("delivery outside the dispatch/echo interval is not the suppressed human edit")
		}
	})
	t.Run("unrelated staff row cannot forge a lead echo", func(t *testing.T) {
		l := newV1StaffWriteLog()
		l.record("test-project", map[string]string{"formation_lead_email": "new@example.com"}, 10, now)
		l.observeReplication("test-project", map[string]any{"formation_lead_email": "old@example.com"}, 11)
		if l.humanDeliveryOverwrittenByEcho("test-project", "formation_lead_email", 9, "old@example.com") ||
			l.humanDeliveryOverwrittenByEcho("test-project", "formation_lead_email", 10, "old@example.com") {
			t.Error("an unrelated WAL row is not a matching Formation Lead echo")
		}
	})
	t.Run("base-only human event does not become a lead edit", func(t *testing.T) {
		l := newV1StaffWriteLog()
		l.record("test-project", map[string]string{"formation_lead_email": "new@example.com"}, 10, now,
			map[string]string{"formation_lead_email": "old@example.com"})
		if l.hasUnconfirmedAfter("test-project", "formation_lead_email", 11, "old@example.com") {
			t.Error("base-only edit with unchanged pre-dispatch email must preserve the pending v2 lead")
		}
		if !l.hasUnconfirmedAfter("test-project", "formation_lead_email", 11, "human@example.com") {
			t.Error("genuine human email edit after dispatch must be reconciled")
		}
		if !l.staleFormationField("test-project", "formation_lead_email", "old@example.com") {
			t.Error("stale email must be omitted from a partial contact merge")
		}
	})
	t.Run("mixed stale email and valid PCC name", func(t *testing.T) {
		l := newV1StaffWriteLog()
		l.record("test-project", map[string]string{
			"formation_lead_name": "Carol Fixture", "formation_lead_email": "new@example.com",
		}, 10, now, map[string]string{
			"formation_lead_name": "Carol Fixture", "formation_lead_email": "old@example.com",
		})
		if l.staleFormationField("test-project", "formation_lead_name", "Carol Fixture") ||
			!l.staleFormationField("test-project", "formation_lead_email", "old@example.com") {
			t.Error("PCC name must survive while pre-dispatch email is suppressed")
		}
	})
	t.Run("failed human delivery retried after late echo retains stale field evidence", func(t *testing.T) {
		l := newV1StaffWriteLog()
		l.record("test-project", map[string]string{"formation_lead_email": "new@example.com"}, 10, now,
			map[string]string{"formation_lead_email": "old@example.com"})
		// A failed human name-only delivery at 11 carries the old email.
		// Before its retry the timed-out email PATCH reaches v1 and its
		// echo at 12 acknowledges and retires the in-memory attempt.
		l.observeReplication("test-project", map[string]any{"formation_lead_email": "new@example.com"}, 12)
		if !l.staleFormationField("test-project", "formation_lead_email", "old@example.com", 11) {
			t.Error("redelivery 11 restored pre-dispatch email after echo 12")
		}
		if l.staleFormationField("test-project", "formation_lead_email", "old@example.com", 13) {
			t.Error("human edit after matching echo is not stale")
		}
	})
	t.Run("first unrelated WAL row cannot acknowledge unconfirmed unchanged field", func(t *testing.T) {
		l := newV1StaffWriteLog()
		l.record("test-project", map[string]string{"formation_lead_name": "Alice Example"}, 10, now,
			map[string]string{"formation_lead_name": "Alice Example"})
		l.observeReplication("test-project", map[string]any{"formation_lead_name": "Alice Example"}, 11)
		if !l.hasUnconfirmed("test-project", "formation_lead_name") {
			t.Error("base-only WAL row retired an in-flight unchanged name")
		}
		if !l.hasUnconfirmedAfter("test-project", "formation_lead_name", 12, "Carol Fixture") {
			t.Error("later PCC name edit was not recognized while PATCH remained uncertain")
		}
	})
	t.Run("repeated successful whole-object writes retire unchanged subfields", func(t *testing.T) {
		l := newV1StaffWriteLog()
		const sfid = "test-project"
		first := l.record(sfid, map[string]string{
			"formation_lead_name": "Alice Example", "formation_lead_email": "first@example.com", "formation_lead_avatar": "https://example.com/avatar.png",
		}, 1, now)
		l.confirm(first)
		l.observeReplication(sfid, map[string]any{
			"formation_lead_name": "Alice Example", "formation_lead_email": "first@example.com", "formation_lead_avatar": "https://example.com/avatar.png",
		}, 2)
		second := l.record(sfid, map[string]string{
			"formation_lead_name": "Alice Example", "formation_lead_email": "second@example.com", "formation_lead_avatar": "https://example.com/avatar.png",
		}, 2, now)
		l.confirm(second)
		l.observeReplication(sfid, map[string]any{
			"formation_lead_name": "Alice Example", "formation_lead_email": "second@example.com", "formation_lead_avatar": "https://example.com/avatar.png",
		}, 3)
		for _, field := range []string{"formation_lead_name", "formation_lead_email", "formation_lead_avatar"} {
			_, pending, _ := l.current(sfid, field, "human edit", 4, now)
			if pending || l.hasUnconfirmed(sfid, field) {
				t.Errorf("%s still pending after two successful, replicated PATCHes", field)
			}
		}
	})
	t.Run("timed-out same-value write stays uncertain", func(t *testing.T) {
		l := newV1StaffWriteLog()
		first := l.record("test-project", map[string]string{"formation_lead_name": "Alice Example"}, 1, now)
		l.confirm(first)
		l.observeReplication("test-project", map[string]any{"formation_lead_name": "Alice Example"}, 2)
		l.record("test-project", map[string]string{"formation_lead_name": "Alice Example"}, 2, now)
		l.observeReplication("test-project", map[string]any{"formation_lead_name": "Alice Example"}, 3)
		if !l.hasUnconfirmed("test-project", "formation_lead_name") {
			t.Error("unconfirmed write retired without a successful response")
		}
	})
	t.Run("old and duplicate acknowledgements preserve later attempts", func(t *testing.T) {
		l := newV1StaffWriteLog()
		l.record("project", map[string]string{field: "B"}, 1, now)
		l.record("project", map[string]string{field: "A"}, 1, now)
		l.record("project", map[string]string{field: "B"}, 1, now)
		for i := 0; i < 2; i++ {
			l.observeReplication("project", map[string]any{field: "B"}, 2)
		}
		if got, pending, _ := l.current("project", field, "B", 2, now); got != "B" || !pending {
			t.Fatalf("duplicate acknowledgement retired a later write: %q, %t", got, pending)
		}
		l.observeReplication("project", map[string]any{field: "A"}, 3)
		if got, pending, _ := l.current("project", field, "A", 3, now); got != "B" || !pending {
			t.Fatalf("earlier revert retired latest write: %q, %t", got, pending)
		}
		l.observeReplication("project", map[string]any{field: "B"}, 4)
		if _, pending, _ := l.current("project", field, "C", 5, now); pending {
			t.Fatal("acknowledged writes must not shadow a later PCC edit")
		}
	})
	t.Run("acknowledgement before rejection is not restored", func(t *testing.T) {
		l := newV1StaffWriteLog()
		l.record("project", map[string]string{field: "B"}, 1, now)
		rejected := l.record("project", map[string]string{field: "C"}, 1, now)
		l.observeReplication("project", map[string]any{field: "B"}, 2)
		l.discard(rejected)
		if _, pending, _ := l.current("project", field, "D", 3, now); pending {
			t.Fatal("rejection restored an already acknowledged earlier write")
		}
	})
	t.Run("stale WAL cannot acknowledge a new attempt", func(t *testing.T) {
		l := newV1StaffWriteLog()
		l.record("project", map[string]string{field: "B"}, 5, now)
		l.observeReplication("project", map[string]any{field: "B"}, 5)
		if got, pending, _ := l.current("project", field, "A", 5, now); got != "B" || !pending {
			t.Fatal("old replica revision retired an unreplicated write")
		}
		l.observeReplication("project", map[string]any{field: "B"}, 6)
		if _, pending, _ := l.current("project", field, "B", 6, now); pending {
			t.Fatal("new acknowledgement did not retire write")
		}
	})
	t.Run("partial fields and null clear acknowledgements", func(t *testing.T) {
		l := newV1StaffWriteLog()
		l.record("project", map[string]string{field: v1ClearStaffValue, "program_manager__c": "PM"}, 1, now)
		l.observeReplication("project", map[string]any{}, 2)
		l.observeReplication("project", map[string]any{field: false}, 3)
		if _, pending, _ := l.current("project", field, "A", 1, now); !pending {
			t.Fatal("missing/malformed field acknowledged a clear")
		}
		l.observeReplication("project", map[string]any{field: nil}, 4)
		if _, pending, _ := l.current("project", field, "C", 5, now); pending {
			t.Fatal("null did not acknowledge a clear")
		}
		if got, pending, _ := l.current("project", "program_manager__c", "old", 5, now); got != "PM" || !pending {
			t.Fatal("ED acknowledgement retired PM")
		}
	})
}

func TestHandleProjectSettingsUpdated_InvalidEventSkips(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusOK)
	handleProjectSettingsUpdated(&nats.Msg{Data: []byte("not-json")})
	if spy.patchCalls != 0 {
		t.Fatalf("PATCH calls = %d, want 0", spy.patchCalls)
	}
}

// The reconciliation reads the same v1 record as the bridge, plus its
// v1-objects revision; the bridge's field reader must return the same staff.
func TestHandleProjectSettingsUpdated_VersionedSnapshotMatchesFieldReader(t *testing.T) {
	origKV := v1KV
	kv := newFakeKV()
	v1KV = kv
	t.Cleanup(func() { v1KV = origKV })

	key := "salesforce-project__c." + bridgeTestProjectSFID
	kv.data[key] = []byte(`{"sfid":"` + bridgeTestProjectSFID + `","executive_director__c":" 0034100001oQRLDAA4 ","program_manager__c":"` + bridgeTestPMSFID + `","formation_lead_name":" Alice Example ","formation_lead_email":" alice@example.com ","formation_lead_avatar":" https://example.com/avatar.png ","expected_announcement_date__c":"2027-03-15T00:00:00Z"}`)
	kv.rev[key] = 12

	snapshot, err := readV1ProjectStaffSnapshot(t.Context(), bridgeTestProjectSFID)
	if err != nil || snapshot == nil {
		t.Fatalf("readV1ProjectStaffSnapshot = %v, %v", snapshot, err)
	}
	if snapshot.revision != 12 {
		t.Errorf("revision = %d, want 12", snapshot.revision)
	}
	if got := snapshot.staff["executive_director__c"]; got != "0034100001oQRLDAA4" {
		t.Errorf("executive_director__c = %q, want trimmed value", got)
	}
	for field, want := range map[string]string{
		"formation_lead_name": " Alice Example ", "formation_lead_email": " alice@example.com ",
		"formation_lead_avatar": " https://example.com/avatar.png ",
	} {
		if got := snapshot.staff[field]; got != want {
			t.Errorf("%s = %q, want exact value %q", field, got, want)
		}
	}
	if got := snapshot.staff["expected_announcement_date__c"]; got != "2027-03-15" {
		t.Errorf("expected_announcement_date__c = %q, want date only", got)
	}
	staff, err := getV1ProjectStaffSFIDs(t.Context(), bridgeTestProjectSFID)
	if err != nil || staff["program_manager__c"] != bridgeTestPMSFID || staff["executive_director__c"] != "0034100001oQRLDAA4" {
		t.Errorf("getV1ProjectStaffSFIDs = %v, %v; want the snapshot's staff", staff, err)
	}

	kv.data[key] = []byte(`{"sfid":"` + bridgeTestProjectSFID + `","isdeleted":true}`)
	if snapshot, err := readV1ProjectStaffSnapshot(t.Context(), bridgeTestProjectSFID); err != nil || snapshot != nil {
		t.Errorf("soft-deleted record = %v, %v; want nil, nil", snapshot, err)
	}
	if staff, err := getV1ProjectStaffSFIDs(t.Context(), "a0941000002wABSENT"); err != nil || staff != nil {
		t.Errorf("absent record = %v, %v; want nil, nil", staff, err)
	}
}

// Bridge logs name the staff field, never the person or the contact SFID.
func TestHandleProjectSettingsUpdated_LogsOmitStaffIdentity(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusOK)
	var logs bytes.Buffer
	logger = slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	resolveV1UserSFIDByUsername = func(_ context.Context, username string) (string, error) {
		if username == "canary-pm-username" {
			return bridgeTestPMSFID, nil
		}
		return "", nil
	}

	msg := settingsUpdatedMsg(t, "test-actor",
		events.ProjectSettings{},
		events.ProjectSettings{
			ExecutiveDirector: &events.UserInfo{Name: "Canary Manual", Email: "canary-manual@example.invalid"},
			ProgramManager:    &events.UserInfo{Username: "canary-pm-username", Email: "canary-pm@example.invalid"},
		})
	handleProjectSettingsUpdated(msg)

	if spy.patchCalls != 1 || spy.lastBody["ProgramManagerID"] != bridgeTestPMSFID {
		t.Fatalf("PATCH calls = %d body = %v; want the resolved PM only", spy.patchCalls, spy.lastBody)
	}
	out := logs.String()
	for _, value := range []string{"canary-manual@example.invalid", "Canary Manual", "canary-pm-username", "canary-pm@example.invalid", bridgeTestPMSFID} {
		if strings.Contains(out, value) {
			t.Errorf("logs contain staff identity value %q", value)
		}
	}
	if !strings.Contains(out, "ProgramManagerID") || !strings.Contains(out, `"field":"executive_director"`) {
		t.Errorf("logs should still name the fields: %s", out)
	}
}

func TestStaffUserInfosEqual(t *testing.T) {
	staffpm := &events.UserInfo{Username: "staffpm", Email: "staffpm@example.com"}
	tests := []struct {
		name string
		a, b *events.UserInfo
		want bool
	}{
		{"both nil", nil, nil, true},
		{"nil vs set", nil, staffpm, false},
		{"set vs nil", staffpm, nil, false},
		{"identical", staffpm, &events.UserInfo{Username: "staffpm", Email: "staffpm@example.com"}, true},
		{"name/avatar drift only", staffpm, &events.UserInfo{Username: "staffpm", Email: "staffpm@example.com", Name: "Staff PM", Avatar: "x"}, true},
		{"username differs", staffpm, &events.UserInfo{Username: "staffpm2", Email: "staffpm@example.com"}, false},
		{"email differs", staffpm, &events.UserInfo{Username: "staffpm", Email: "other@example.com"}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := staffUserInfosEqual(tc.a, tc.b); got != tc.want {
				t.Errorf("staffUserInfosEqual() = %t, want %t", got, tc.want)
			}
		})
	}
}

func TestStaffValueOrNone(t *testing.T) {
	if got := staffValueOrNone(""); got != v1ClearStaffValue {
		t.Errorf("staffValueOrNone(\"\") = %q, want %q", got, v1ClearStaffValue)
	}
	if got := staffValueOrNone(bridgeTestPMSFID); got != bridgeTestPMSFID {
		t.Errorf("staffValueOrNone(%q) = %q, want unchanged", bridgeTestPMSFID, got)
	}
}

func TestPatchV1ProjectStaff(t *testing.T) {
	tests := []struct {
		name       string
		status     int
		wantErr    bool
		wantNotFnd bool
	}{
		{"200 OK", http.StatusOK, false, false},
		{"204 No Content", http.StatusNoContent, false, false},
		{"404 maps to sentinel", http.StatusNotFound, true, true},
		{"500 is a plain error", http.StatusInternalServerError, true, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			spy := setupStaffBridgeTest(t, tc.status)

			err := patchV1ProjectStaff(context.Background(), bridgeTestProjectSFID, map[string]string{
				"ExecutiveDirectorID": "0034100001oQRLDAA4",
				"ProgramManagerID":    v1ClearStaffValue,
			})

			if tc.wantErr && err == nil {
				t.Fatal("expected error, got nil")
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if tc.wantNotFnd && !errors.Is(err, errV1ProjectNotFound) {
				t.Errorf("error = %v, want errors.Is(errV1ProjectNotFound)", err)
			}
			if !tc.wantNotFnd && tc.wantErr && errors.Is(err, errV1ProjectNotFound) {
				t.Errorf("error = %v, must not wrap errV1ProjectNotFound", err)
			}
			if !tc.wantNotFnd && tc.wantErr {
				var statusErr *v1ProjectStaffStatusError
				if !errors.As(err, &statusErr) || statusErr.status != tc.status {
					t.Errorf("error = %v, want *v1ProjectStaffStatusError with status %d", err, tc.status)
				}
			}
			if spy.patchCalls != 1 {
				t.Fatalf("PATCH calls = %d, want 1", spy.patchCalls)
			}
			if got := spy.lastBody["ExecutiveDirectorID"]; got != "0034100001oQRLDAA4" {
				t.Errorf("ExecutiveDirectorID = %q, want %q", got, "0034100001oQRLDAA4")
			}
			if got := spy.lastBody["ProgramManagerID"]; got != v1ClearStaffValue {
				t.Errorf("ProgramManagerID = %q, want %q", got, v1ClearStaffValue)
			}
		})
	}
}

func TestHandleProjectSettingsUpdated_WALAckAfterSnapshotPreservesRevert(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusOK)
	replicatedED := "0034100001origED"
	staleStaffReplica(t, &replicatedED)
	original := &events.UserInfo{Username: "stafforiginal"}
	assigned := &events.UserInfo{Username: "staffnew"}
	handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor",
		events.ProjectSettings{ExecutiveDirector: original}, events.ProjectSettings{ExecutiveDirector: assigned}))

	resolve := resolveV1UserSFIDByUsername
	resolveV1UserSFIDByUsername = func(ctx context.Context, username string) (string, error) {
		// The handler has already read A@1. WAL now acknowledges B@2,
		// retiring B before current compares the revert against that old read.
		replicateBridgeStaff(t, 2, map[string]any{"executive_director__c": "0034100001newED"})
		return resolve(ctx, username)
	}
	handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor",
		events.ProjectSettings{ExecutiveDirector: assigned}, events.ProjectSettings{ExecutiveDirector: original}))
	if spy.patchCalls != 2 || spy.lastBody["ExecutiveDirectorID"] != replicatedED {
		t.Fatalf("PATCH calls = %d, body = %v; want revert despite WAL acknowledging after snapshot read", spy.patchCalls, spy.lastBody)
	}
}

func TestV1StaffWriteLogObservedReplica(t *testing.T) {
	const field = "executive_director__c"
	now := time.Now()
	l := newV1StaffWriteLog()
	l.record("project", map[string]string{field: "B"}, 1, now)
	l.observeReplication("project", map[string]any{field: "B"}, 2)
	if got, pending, _ := l.current("project", field, "A", 1, now); got != "B" || pending {
		t.Fatalf("old snapshot replaced acknowledged B@2: %q, pending=%t", got, pending)
	}
	// A new revert registered from the stale read must inherit B's revision.
	l.record("project", map[string]string{field: "A"}, 1, now)
	l.observeReplication("project", map[string]any{field: "A"}, 2)
	if got, pending, _ := l.current("project", field, "A", 1, now); got != "A" || !pending {
		t.Fatalf("old acknowledgement retired new revert: %q, pending=%t", got, pending)
	}
	l.observeReplication("project", map[string]any{field: "A"}, 3)
	if got, pending, _ := l.current("project", field, "B", 2, now); got != "A" || pending {
		t.Fatalf("old snapshot replaced acknowledged revert: %q, pending=%t", got, pending)
	}
	if got, pending, _ := l.current("project", field, "C", 4, now); got != "C" || pending {
		t.Fatalf("newer PCC snapshot must win: %q, pending=%t", got, pending)
	}
	if got, pending, _ := l.current("project", field, "old", 1, now.Add(v1StaffWriteFreshness+time.Second)); got != "old" || pending {
		t.Fatalf("expired observations must not shadow the replica: %q, pending=%t", got, pending)
	}
}

// A point read can overtake the KV callback. It is not proof that the
// pending write failed to replicate, nor may it block its queued WAL ack.
func TestHandleProjectSettingsUpdated_SnapshotOvertakesWALAcknowledgements(t *testing.T) {
	for _, repeated := range []bool{false, true} {
		name := "PCC snapshot overtakes a pending write"
		if repeated {
			name = "final B snapshot overtakes B A B deliveries"
		}
		t.Run(name, func(t *testing.T) {
			spy := setupStaffBridgeTest(t, http.StatusOK)
			const field = "executive_director__c"
			replicatedED := "0034100001origED"
			staleStaffReplica(t, &replicatedED)
			revision := uint64(1)
			readV1ProjectStaffSnapshot = func(context.Context, string) (*v1ProjectStaffSnapshot, error) {
				return &v1ProjectStaffSnapshot{staff: map[string]string{field: replicatedED}, revision: revision}, nil
			}
			original := &events.UserInfo{Username: "stafforiginal"}
			assigned := &events.UserInfo{Username: "staffnew"}
			pcc := &events.UserInfo{Username: "staffpcc"}
			handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor",
				events.ProjectSettings{ExecutiveDirector: original}, events.ProjectSettings{ExecutiveDirector: assigned}))
			if repeated {
				handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor",
					events.ProjectSettings{ExecutiveDirector: assigned}, events.ProjectSettings{ExecutiveDirector: original}))
				handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor",
					events.ProjectSettings{ExecutiveDirector: original}, events.ProjectSettings{ExecutiveDirector: assigned}))
				replicatedED, revision = "0034100001newED", 4
				// Reading final B@4 must not consume the first B and strand A,B.
				handleProjectSettingsUpdated(settingsUpdatedMsg(t, "v1-user",
					events.ProjectSettings{ExecutiveDirector: original}, events.ProjectSettings{ExecutiveDirector: assigned}))
			}
			replicatedED, revision = "0034100001pccED", revision+2
			// The PCC-to-v2 event is service-authored and deliberately skipped.
			handleProjectSettingsUpdated(settingsUpdatedMsg(t, cfg.HeimdallClientID+"@clients",
				events.ProjectSettings{ExecutiveDirector: assigned}, events.ProjectSettings{ExecutiveDirector: pcc}))
			before := spy.patchCalls
			handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor",
				events.ProjectSettings{ExecutiveDirector: pcc}, events.ProjectSettings{ExecutiveDirector: assigned}))
			if spy.patchCalls != before+1 || spy.lastBody["ExecutiveDirectorID"] != "0034100001newED" {
				t.Errorf("PATCH calls = %d, body = %v; want reassignment despite the older pending B", spy.patchCalls, spy.lastBody)
			}
			// Deliver the earlier records only now, followed by the new write.
			replicateBridgeStaff(t, 2, map[string]any{field: "0034100001newED"})
			if repeated {
				replicateBridgeStaff(t, 3, map[string]any{field: "0034100001origED"})
				replicateBridgeStaff(t, 4, map[string]any{field: "0034100001newED"})
			}
			replicateBridgeStaff(t, revision, map[string]any{field: replicatedED})
			replicateBridgeStaff(t, revision+1, map[string]any{field: "0034100001newED"})
			if writes := recentV1StaffWrites.writes[v1StaffWriteKey(bridgeTestProjectSFID, field)]; len(writes) != 0 {
				t.Fatalf("%d attempts still pending after complete WAL replication", len(writes))
			}
		})
	}
}

func TestV1StaffWriteLogSnapshotDoesNotBlockWAL(t *testing.T) {
	const field = "executive_director__c"
	now := time.Now()
	l := newV1StaffWriteLog()
	l.record("project", map[string]string{field: "B"}, 1, now)
	l.current("project", field, "C", 3, now)
	l.observeReplication("project", map[string]any{field: "B"}, 2)
	if writes := l.writes[v1StaffWriteKey("project", field)]; len(writes) != 0 {
		t.Fatal("newer snapshot blocked an older queued WAL acknowledgement")
	}
	if replica := l.observed[v1StaffWriteKey("project", field)]; replica.value != "C" || replica.revision != 3 {
		t.Fatalf("older WAL replaced newer snapshot evidence: %+v", replica)
	}
}

func TestV1StaffWriteLogRepeatedSnapshotBeforeWAL(t *testing.T) {
	const field = "executive_director__c"
	now := time.Now()
	l := newV1StaffWriteLog()
	for _, value := range []string{"B", "A", "B"} {
		l.record("project", map[string]string{field: value}, 1, now)
	}
	l.current("project", field, "B", 4, now)
	key := v1StaffWriteKey("project", field)
	for _, delivery := range []struct {
		value    string
		revision uint64
		pending  int
	}{
		{"B", 2, 2},
		{"B", 2, 2}, // duplicate must not consume the final B
		{"A", 3, 1},
		{"B", 4, 0},
	} {
		l.observeReplication("project", map[string]any{field: delivery.value}, delivery.revision)
		if got := len(l.writes[key]); got != delivery.pending {
			t.Fatalf("after %s@%d: %d pending, want %d", delivery.value, delivery.revision, got, delivery.pending)
		}
	}
	if got, pending, uncertain := l.current("project", field, "C", 5, now); got != "C" || pending || uncertain {
		t.Fatalf("fully replicated attempts shadowed PCC C@5: %q, pending=%t uncertain=%t", got, pending, uncertain)
	}
	// A new write inherits the snapshot floor, not the lagging WAL watermark.
	l.record("project", map[string]string{field: "B"}, 1, now)
	l.observeReplication("project", map[string]any{field: "B"}, 4)
	if got := len(l.writes[key]); got != 1 {
		t.Fatalf("old WAL retired a new attempt: %d pending, want 1", got)
	}
	l.observeReplication("project", map[string]any{field: "B"}, 6)
	if len(l.writes[key]) != 0 {
		t.Fatal("new WAL did not retire the new attempt")
	}
}

func TestHandleProjectSettingsUpdated_ConflictingWALPreservesUncertainty(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusBadGateway)
	const field = "executive_director__c"
	replicatedED := "0034100001origED"
	staleStaffReplica(t, &replicatedED)
	assigned := &events.UserInfo{Username: "staffnew"}
	pcc := &events.UserInfo{Username: "staffpcc"}
	handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor",
		events.ProjectSettings{ExecutiveDirector: &events.UserInfo{Username: "stafforiginal"}},
		events.ProjectSettings{ExecutiveDirector: assigned}))
	// The failed PATCH may not have reached v1, which still holds PCC's C.
	replicateBridgeStaff(t, 2, map[string]any{field: "0034100001pccED"})
	readV1ProjectStaffSnapshot = func(context.Context, string) (*v1ProjectStaffSnapshot, error) {
		return &v1ProjectStaffSnapshot{staff: map[string]string{field: "0034100001pccED"}, revision: 2}, nil
	}
	spy.patchStatus = http.StatusOK
	handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor",
		events.ProjectSettings{ExecutiveDirector: pcc}, events.ProjectSettings{ExecutiveDirector: assigned}))
	if spy.patchCalls != 2 || spy.lastBody["ExecutiveDirectorID"] != "0034100001newED" {
		t.Fatalf("PATCH calls = %d, body = %v; conflicting WAL must not suppress a deliberate reassignment", spy.patchCalls, spy.lastBody)
	}
}

func TestV1StaffWriteLogAcknowledgementEvidence(t *testing.T) {
	const field = "executive_director__c"
	now := time.Now()
	t.Run("unchanged sibling rows cannot consume a non-head attempt", func(t *testing.T) {
		l := newV1StaffWriteLog()
		for _, value := range []string{"B", "A", "B"} {
			l.record("project", map[string]string{field: value}, 1, now)
		}
		l.observeReplication("project", map[string]any{field: "B"}, 2)
		l.observeReplication("project", map[string]any{field: "B", "program_manager__c": "PM"}, 3)
		key := v1StaffWriteKey("project", field)
		if got := len(l.writes[key]); got != 2 {
			t.Fatalf("unchanged ED row discarded %d pending attempts; want A and final B retained", 2-got)
		}
		l.observeReplication("project", map[string]any{field: "A"}, 4)
		if got, pending, _ := l.current("project", field, "A", 4, now); got != "B" || !pending {
			t.Fatalf("pending B lost before its replication: %q, pending=%t", got, pending)
		}
		l.observeReplication("project", map[string]any{field: "B"}, 5)
		if len(l.writes[key]) != 0 {
			t.Fatal("ordered transitions failed to retire all attempts")
		}
	})
	t.Run("unchanged rows do not prove a repeated same-value write", func(t *testing.T) {
		l := newV1StaffWriteLog()
		l.record("project", map[string]string{field: "B"}, 1, now)
		l.record("project", map[string]string{field: "B"}, 1, now)
		l.observeReplication("project", map[string]any{field: "B"}, 2)
		l.observeReplication("project", map[string]any{field: "B"}, 3)
		if got := len(l.writes[v1StaffWriteKey("project", field)]); got != 1 {
			t.Fatalf("unchanged row consumed a repeated write: %d pending, want 1", got)
		}
		l.observeReplication("project", map[string]any{field: "C"}, 4)
		if _, pending, uncertain := l.current("project", field, "C", 4, now); !pending || !uncertain {
			t.Fatal("conflicting WAL must keep dispatch uncertainty")
		}
		l.observeReplication("project", map[string]any{field: "B"}, 5)
		if len(l.writes[v1StaffWriteKey("project", field)]) != 0 {
			t.Fatal("a later transition did not retire the pending write")
		}
	})
	t.Run("delayed pre-dispatch rows cannot acknowledge a new write", func(t *testing.T) {
		l := newV1StaffWriteLog()
		l.record("project", map[string]string{field: "B"}, 5, now)
		l.observeReplication("project", map[string]any{field: "B"}, 4)
		if got := len(l.writes[v1StaffWriteKey("project", field)]); got != 1 {
			t.Fatalf("pre-dispatch row retired a new write: %d pending", got)
		}
		l.observeReplication("project", map[string]any{field: "C"}, 6)
		if _, pending, uncertain := l.current("project", field, "C", 6, now); !pending || !uncertain {
			t.Fatal("a conflicting delivery replaced the immutable dispatch evidence")
		}
		l.observeReplication("project", map[string]any{field: "B"}, 7)
		if len(l.writes[v1StaffWriteKey("project", field)]) != 0 {
			t.Fatal("post-dispatch transition failed to acknowledge the write")
		}
	})
}

func TestHandleProjectSettingsUpdated_UnconfirmedWriteAfterRejectedAttempt(t *testing.T) {
	for _, tc := range []struct {
		name           string
		firstStatus    int
		wantPatches    int
		wantLastTarget string
	}{
		{"unknown B must be sent again", http.StatusBadGateway, 3, "0034100001newED"},
		{"confirmed B need not be sent again", http.StatusOK, 2, "0034100001pccED"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spy := setupStaffBridgeTest(t, tc.firstStatus)
			replicatedED := "0034100001origED"
			staleStaffReplica(t, &replicatedED)
			original := &events.UserInfo{Username: "stafforiginal"}
			assigned := &events.UserInfo{Username: "staffnew"}
			rejected := &events.UserInfo{Username: "staffpcc"}
			handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor",
				events.ProjectSettings{ExecutiveDirector: original}, events.ProjectSettings{ExecutiveDirector: assigned}))
			spy.patchStatus = http.StatusUnprocessableEntity
			handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor",
				events.ProjectSettings{ExecutiveDirector: assigned}, events.ProjectSettings{ExecutiveDirector: rejected}))
			spy.patchStatus = http.StatusOK
			handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor",
				events.ProjectSettings{ExecutiveDirector: rejected}, events.ProjectSettings{ExecutiveDirector: assigned}))
			if spy.patchCalls != tc.wantPatches || spy.lastBody["ExecutiveDirectorID"] != tc.wantLastTarget {
				t.Fatalf("PATCH calls = %d, body = %v; want %d with last target %s", spy.patchCalls, spy.lastBody, tc.wantPatches, tc.wantLastTarget)
			}
		})
	}
}
func TestHandleProjectSettingsUpdated_DelayedSignedEchoPreservesNewerPCCEdit(t *testing.T) {
	for _, role := range []string{"executive_director__c", "program_manager__c"} {
		t.Run(role, func(t *testing.T) {
			spy := setupStaffBridgeTest(t, http.StatusBadGateway)
			const actor = "test-user"
			settings := func(username string) events.ProjectSettings {
				user := &events.UserInfo{Username: username}
				if role == "executive_director__c" {
					return events.ProjectSettings{ExecutiveDirector: user}
				}
				return events.ProjectSettings{ProgramManager: user}
			}
			replicated := "003SYNTHETIC-A"
			readV1ProjectStaffSnapshot = func(context.Context, string) (*v1ProjectStaffSnapshot, error) {
				return &v1ProjectStaffSnapshot{staff: map[string]string{role: replicated}, revision: 1}, nil
			}
			resolveV1UserSFIDByUsername = func(_ context.Context, username string) (string, error) {
				return "003SYNTHETIC-" + username, nil
			}
			// A -> B has an unknown HTTP outcome and must remain pending.
			handleProjectSettingsUpdated(settingsUpdatedMsg(t, actor, settings("A"), settings("B")))
			key := v1StaffWriteKey(bridgeTestProjectSFID, role)
			if spy.patchCalls != 1 || len(recentV1StaffWrites.writes[key]) != 1 {
				t.Fatal("expected one unknown-outcome B attempt")
			}
			pending := recentV1StaffWrites.writes[key][0]
			if pending.confirmed {
				t.Fatal("5xx must not confirm B")
			}
			// PCC edits C, whose settings echo is delayed until PCC already holds D.
			replicated = "003SYNTHETIC-C"
			livePCC := "003SYNTHETIC-D"
			spy.patchStatus = http.StatusOK
			spy.onPatch = func() { livePCC = "003SYNTHETIC-C" }
			getV1ProjectSFIDByUID = func(context.Context, string) (string, error) {
				t.Fatal("signed echo must be dropped before mapping, snapshot or pending comparison")
				return "", nil
			}
			handleProjectSettingsUpdated(settingsUpdatedMsg(t, actor, settings("B"), settings("C"), events.OriginV1SyncHelper))
			if spy.patchCalls != 1 || livePCC != "003SYNTHETIC-D" {
				t.Fatal("delayed C echo overwrote newer PCC D")
			}
			if len(recentV1StaffWrites.writes[key]) != 1 || recentV1StaffWrites.writes[key][0] != pending {
				t.Fatal("ignored echo altered pending-write state")
			}
		})
	}
}

func TestV1StaffWriteLogOlderUnconfirmedAttemptKeepsUncertainty(t *testing.T) {
	const field = "executive_director__c"
	now := time.Now()
	l := newV1StaffWriteLog()
	older := l.record("project", map[string]string{field: "B"}, 1, now)
	later := l.record("project", map[string]string{field: "C"}, 1, now.Add(time.Second))
	l.confirm(later)
	if value, pending, uncertain := l.current("project", field, "A", 1, now); value != "C" || !pending || !uncertain {
		t.Fatalf("older unknown B makes confirmed C uncertain: value=%q pending=%t uncertain=%t", value, pending, uncertain)
	}
	// Discarding the only unknown attempt must restore the confirmed no-op.
	l.discard(older)
	if value, pending, uncertain := l.current("project", field, "A", 1, now); value != "C" || !pending || uncertain {
		t.Fatalf("discarded B still affects confirmed C: value=%q pending=%t uncertain=%t", value, pending, uncertain)
	}

	// The existing bounded freshness policy still expires an older unknown.
	l = newV1StaffWriteLog()
	l.record("project", map[string]string{field: "B"}, 1, now)
	later = l.record("project", map[string]string{field: "C"}, 1, now.Add(time.Second))
	l.confirm(later)
	if value, pending, uncertain := l.current("project", field, "A", 1, now.Add(v1StaffWriteFreshness+500*time.Millisecond)); value != "C" || !pending || uncertain {
		t.Fatalf("expired B still affects fresh confirmed C: value=%q pending=%t uncertain=%t", value, pending, uncertain)
	}

	// Ordered WAL acknowledgements retire both attempts normally.
	l = newV1StaffWriteLog()
	l.record("project", map[string]string{field: "B"}, 1, now)
	later = l.record("project", map[string]string{field: "C"}, 1, now)
	l.confirm(later)
	l.observeReplication("project", map[string]any{field: "B"}, 2)
	l.observeReplication("project", map[string]any{field: "C"}, 3)
	if value, pending, uncertain := l.current("project", field, "C", 3, now); value != "C" || pending || uncertain {
		t.Fatalf("acknowledged attempts still affect C: value=%q pending=%t uncertain=%t", value, pending, uncertain)
	}
}

func TestHandleProjectSettingsUpdated_LateEarlierWriteCannotSuppressReassignment(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusBadGateway)
	const field = "executive_director__c"
	settings := func(value string) events.ProjectSettings {
		return events.ProjectSettings{ExecutiveDirector: &events.UserInfo{Username: value}}
	}
	readV1ProjectStaffSnapshot = func(context.Context, string) (*v1ProjectStaffSnapshot, error) {
		return &v1ProjectStaffSnapshot{staff: map[string]string{field: "003SYNTHETIC-A"}, revision: 1}, nil
	}
	resolveV1UserSFIDByUsername = func(_ context.Context, username string) (string, error) {
		return "003SYNTHETIC-" + username, nil
	}
	var mu sync.Mutex
	livePCC := "003SYNTHETIC-A"
	spy.onPatch = func() {
		if spy.patchStatus >= 200 && spy.patchStatus < 300 {
			mu.Lock()
			livePCC = spy.lastBody["ExecutiveDirectorID"]
			mu.Unlock()
		}
	}
	handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-user", settings("A"), settings("B")))
	spy.patchStatus = http.StatusOK
	handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-user", settings("B"), settings("C")))
	spy.patchStatus = http.StatusUnprocessableEntity
	handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-user", settings("C"), settings("D")))
	// Unknown B completes late, after successful C and rejected D. WAL still
	// exposes A@1; the earlier unknown attempt is the only warning of this risk.
	mu.Lock()
	livePCC = "003SYNTHETIC-B"
	mu.Unlock()
	spy.patchStatus = http.StatusOK
	handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-user", settings("D"), settings("C")))
	mu.Lock()
	got := livePCC
	mu.Unlock()
	if spy.patchCalls != 4 || got != "003SYNTHETIC-C" {
		t.Fatalf("late B suppressed required C: PATCHes=%d livePCC=%q; want 4 and C", spy.patchCalls, got)
	}
}

// settingsWithDate is a settings snapshot carrying only an announcement date;
// an empty string means no date.
func settingsWithDate(t *testing.T, date string) events.ProjectSettings {
	t.Helper()
	if date == "" {
		return events.ProjectSettings{}
	}
	parsed, err := time.Parse(time.DateOnly, date)
	if err != nil {
		t.Fatal(err)
	}
	return events.ProjectSettings{AnnouncementDate: &parsed}
}

func sendDateChange(t *testing.T, from, to string, origins ...string) {
	t.Helper()
	handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor",
		settingsWithDate(t, from), settingsWithDate(t, to), origins...))
}

// staleDateReplica stubs the v1-objects announcement date, which tests change
// between events to model WAL replication lag and PCC edits.
func staleDateReplica(t *testing.T, replicated *string, revision *uint64) {
	t.Helper()
	readV1ProjectStaffSnapshot = func(context.Context, string) (*v1ProjectStaffSnapshot, error) {
		return &v1ProjectStaffSnapshot{
			staff:    map[string]string{"expected_announcement_date__c": *replicated},
			revision: *revision,
		}, nil
	}
}

func TestHandleProjectSettingsUpdated_AnnouncementDate(t *testing.T) {
	for _, tc := range []struct {
		name             string
		replica          string
		from, to         string
		origins          []string
		wantCalls        int
		wantPayloadValue string
	}{
		{name: "edit reaches v1 as date only", replica: "2027-01-10", from: "2027-01-10", to: "2027-03-15", wantCalls: 1, wantPayloadValue: "2027-03-15"},
		{name: "first date", from: "", to: "2027-03-15", wantCalls: 1, wantPayloadValue: "2027-03-15"},
		{name: "clear", replica: "2027-01-10", from: "2027-01-10", to: "", wantCalls: 1, wantPayloadValue: "0001-01-01"},
		{name: "already matches v1", replica: "2027-03-15", from: "2027-01-10", to: "2027-03-15"},
		{name: "already clear in v1", from: "2027-01-10", to: ""},
		{name: "unchanged date", replica: "2027-01-10", from: "2027-03-15", to: "2027-03-15"},
		{name: "v1 sync origin echo", replica: "2027-01-10", from: "2027-01-10", to: "2027-03-15", origins: []string{events.OriginV1SyncHelper}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spy := setupStaffBridgeTest(t, http.StatusOK)
			replica, revision := tc.replica, uint64(1)
			staleDateReplica(t, &replica, &revision)

			sendDateChange(t, tc.from, tc.to, tc.origins...)

			if spy.patchCalls != tc.wantCalls {
				t.Fatalf("PATCH calls = %d, want %d", spy.patchCalls, tc.wantCalls)
			}
			if tc.wantCalls == 0 {
				return
			}
			want := map[string]string{"ExpectedAnnouncementDate": tc.wantPayloadValue}
			if !maps.Equal(spy.lastBody, want) {
				t.Errorf("PATCH body = %v, want %v", spy.lastBody, want)
			}
		})
	}
}

func TestHandleProjectSettingsUpdated_StaffChangeOmitsUnchangedAnnouncementDate(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusOK)
	replicated := "0034100001origED"
	staleStaffReplica(t, &replicated)

	old := settingsWithDate(t, "2027-03-15")
	next := settingsWithDate(t, "2027-03-15")
	next.ExecutiveDirector = &events.UserInfo{Username: "staffnew"}
	handleProjectSettingsUpdated(settingsUpdatedMsg(t, "test-actor", old, next))

	if spy.patchCalls != 1 {
		t.Fatalf("PATCH calls = %d, want 1", spy.patchCalls)
	}
	if got, present := spy.lastBody["ExpectedAnnouncementDate"]; present {
		t.Errorf("ExpectedAnnouncementDate = %q sent, want omitted", got)
	}
}

// Reverting or clearing before v1-objects replicates the first PATCH must still
// be sent: the replica shows the old value, but v1 holds the new one.
func TestHandleProjectSettingsUpdated_AnnouncementDateRevertBeforeReplication(t *testing.T) {
	for name, original := range map[string]string{"restore": "2027-01-10", "clear": ""} {
		t.Run(name, func(t *testing.T) {
			spy := setupStaffBridgeTest(t, http.StatusOK)
			replica, revision := original, uint64(1)
			staleDateReplica(t, &replica, &revision)

			sendDateChange(t, original, "2027-03-15")
			sendDateChange(t, "2027-03-15", original)

			if spy.patchCalls != 2 {
				t.Fatalf("PATCH calls = %d, want 2", spy.patchCalls)
			}
			want := original
			if want == "" {
				want = "0001-01-01"
			}
			if got := spy.lastBody["ExpectedAnnouncementDate"]; got != want {
				t.Errorf("ExpectedAnnouncementDate = %q, want %q", got, want)
			}
		})
	}
}

// Our own WAL echo acknowledges the write without another PATCH; a later PCC
// edit is then authoritative, and a v2 edit over it is sent like a staff edit.
func TestHandleProjectSettingsUpdated_AnnouncementDateEchoAndPCCEdit(t *testing.T) {
	spy := setupStaffBridgeTest(t, http.StatusOK)
	replica, revision := "2027-01-10", uint64(1)
	staleDateReplica(t, &replica, &revision)

	sendDateChange(t, "2027-01-10", "2027-03-15")
	replica, revision = "2027-03-15", 2
	replicateBridgeStaff(t, revision, map[string]any{"expected_announcement_date__c": replica + "T00:00:00Z"})
	if spy.patchCalls != 1 {
		t.Fatalf("PATCH calls after own echo = %d, want 1", spy.patchCalls)
	}
	if _, pending, _ := recentV1StaffWrites.current(bridgeTestProjectSFID, "expected_announcement_date__c", replica, revision, staffWriteNow()); pending {
		t.Error("write still pending after its WAL echo")
	}

	// PCC moves the date; the v1->v2 echo of that edit is not sent back.
	replica, revision = "2027-05-01", 3
	sendDateChange(t, "2027-03-15", "2027-05-01", events.OriginV1SyncHelper)
	if spy.patchCalls != 1 {
		t.Fatalf("PATCH calls after PCC echo = %d, want 1", spy.patchCalls)
	}

	// A deliberate v2 edit over the PCC value is sent.
	sendDateChange(t, "2027-05-01", "2027-03-15")
	if spy.patchCalls != 2 || spy.lastBody["ExpectedAnnouncementDate"] != "2027-03-15" {
		t.Errorf("PATCH calls = %d, body = %v; want 2 with 2027-03-15", spy.patchCalls, spy.lastBody)
	}
}
