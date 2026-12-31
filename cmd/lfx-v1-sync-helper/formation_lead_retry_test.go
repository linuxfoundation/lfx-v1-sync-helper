// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	projectservice "github.com/linuxfoundation/lfx-v2-project-service/api/project/v1/gen/project_service"
	"github.com/linuxfoundation/lfx-v2-project-service/pkg/events"
)

// failingTombstoneStore rejects tombstone writes and nothing else, so that
// the cleanup fails while the marker itself stays writable.
type failingTombstoneStore struct{ MappingStore }

func (s failingTombstoneStore) Update(ctx context.Context, key string, value []byte, revision uint64) (uint64, error) {
	if isTombstonedMapping(value) {
		return 0, errors.New("test store unavailable")
	}
	return s.MappingStore.Update(ctx, key, value, revision)
}

func TestFormationStampsMatch(t *testing.T) {
	const live = "2026-11-11T10:00:00.123Z"
	for _, tt := range []struct {
		name          string
		replica, live any
		want          bool
	}{
		{"microseconds with zone", "2026-11-11T10:00:00.123456Z", live, true},
		{"microseconds without zone", "2026-11-11T10:00:00.123999", live, true},
		{"space separated", "2026-11-11 10:00:00.123456", live, true},
		{"numeric offset", "2026-11-11T10:00:00.123456+00:00", live, true},
		{"short offset", "2026-11-11 12:00:00.123456+02", live, true},
		{"whole seconds", "2026-11-11T10:00:00Z", "2026-11-11T10:00:00.000Z", true},
		{"one millisecond apart", "2026-11-11T10:00:00.124000Z", live, false},
		{"one second apart", "2026-11-11T10:00:01Z", "2026-11-11T10:00:00.000Z", false},
		{"missing replica", nil, live, false},
		{"unparseable live", "2026-11-11T10:00:00Z", "yesterday", false},
	} {
		if got := formationStampsMatch(tt.replica, tt.live); got != tt.want {
			t.Errorf("%s: formationStampsMatch(%v, %v) = %t, want %t", tt.name, tt.replica, tt.live, got, tt.want)
		}
	}
}

func TestAttemptFormationLeadReconcile_ParksAndUnparks(t *testing.T) {
	origStore, origCfg, origLogger, origWrites := mappingStore, cfg, logger, recentV1StaffWrites
	origNow, origRead := formationReconcileNow, readLatestV1ProjectRow
	origSettings, origLive, origPatch := fetchDeferredFormationSettings, fetchLiveFormationLeadState, patchDeferredFormationLead
	t.Cleanup(func() {
		mappingStore, cfg, logger, recentV1StaffWrites = origStore, origCfg, origLogger, origWrites
		formationReconcileNow, readLatestV1ProjectRow = origNow, origRead
		fetchDeferredFormationSettings, fetchLiveFormationLeadState, patchDeferredFormationLead = origSettings, origLive, origPatch
	})
	store := newFakeMappingStore()
	mappingStore = store
	cfg = &Config{Auth0ClientID: "test-client-id"}
	recentV1StaffWrites = newV1StaffWriteLog()
	var logs bytes.Buffer
	logger = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	now := time.Date(2026, 11, 11, 0, 0, 0, 0, time.UTC)
	formationReconcileNow = func() time.Time { return now }

	const uid = "00000000-0000-4000-8000-000000000001"
	const key = formationReconcilePrefix + uid
	versions := map[string]uint64{"name": 0, "email": 0, "avatar": 0}
	if err := markFormationLeadReconcile(t.Context(), uid, "test-sfid", 10, versions); err != nil {
		t.Fatal(err)
	}
	replicaStamp, liveStamp := "2026-11-10T00:00:00.000001Z", "2026-11-10T00:00:05.000Z"
	rowReads, liveReads, patches := 0, 0, 0
	readLatestV1ProjectRow = func(context.Context, string) (map[string]any, uint64, error) {
		rowReads++
		return map[string]any{"sfid": "test-sfid", "lastmodifiedbyid": "test-client-id@clients", "systemmodstamp": replicaStamp, formationLeadVersionsKey: map[string]any{"name": float64(0), "email": float64(0), "avatar": float64(0)}}, 11, nil
	}
	fetchDeferredFormationSettings = func(context.Context, string) (*projectservice.ProjectSettings, string, error) {
		return &projectservice.ProjectSettings{FormationLead: &projectservice.FormationLead{Email: stringToStringPtr("new@example.com")}}, "1", nil
	}
	fetchLiveFormationLeadState = func(context.Context, string) (*liveFormationLeadState, error) {
		liveReads++
		return &liveFormationLeadState{Lead: &events.FormationLead{}, SystemModStamp: liveStamp}, nil
	}
	patchDeferredFormationLead = func(context.Context, string, any) error {
		patches++
		return nil
	}
	marker := func() formationReconcileObligation {
		t.Helper()
		m, _, err := readFormationLeadMarker(t.Context(), key)
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	pass := func(after time.Duration) {
		now = now.Add(after)
		attemptFormationLeadReconcile(t.Context(), key)
	}
	count := func(level string) int { return strings.Count(logs.String(), "level="+level) }

	// A pass before the marker is due is neither a failure nor progress.
	pass(time.Minute)
	if marker().Failure != nil {
		t.Fatal("undue marker recorded a failure")
	}
	pass(v1StaffWriteFreshness)
	pass(time.Minute)
	pass(formationReconcileParkAfter - 2*time.Minute)
	if f := marker().Failure; f == nil || f.Attempts != 3 || f.ParkedAt != nil {
		t.Fatalf("before the cap: failure = %+v, want 3 attempts, not parked", f)
	}
	pass(time.Minute)
	if f := marker().Failure; f == nil || f.ParkedAt == nil || f.ParkedLiveStamp != liveStamp {
		t.Fatalf("after the cap: failure = %+v, want parked on the live stamp", f)
	}
	if count("ERROR") != 1 || count("WARN") != 1 {
		t.Fatalf("errors=%d warnings=%d, want 1 and 1:\n%s", count("ERROR"), count("WARN"), logs.String())
	}
	for _, want := range []string{key, "project_uid=" + uid, "replica_stamp=" + replicaStamp, "live_stamp=" + liveStamp} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("logs lack %q:\n%s", want, logs.String())
		}
	}

	if liveReads != 4 {
		t.Fatalf("live reads = %d, want one per attempt and none extra at parking", liveReads)
	}

	rows, lives := rowReads, liveReads
	pass(time.Minute)
	if rowReads != rows || liveReads != lives {
		t.Fatal("parked marker was retried inside the check interval")
	}
	pass(formationReconcileParkedCheck)
	if rowReads != rows || liveReads != lives+1 || marker().Failure.ParkedAt == nil {
		t.Fatal("unchanged live stamp must cost one live read and stay parked")
	}
	if count("WARN") != 1 {
		t.Fatalf("parked marker warned again:\n%s", logs.String())
	}

	// A live change un-parks; the replica now matches at millisecond precision.
	replicaStamp, liveStamp = "2026-11-12T00:00:00.123456Z", "2026-11-12T00:00:00.123Z"
	pass(formationReconcileParkedCheck)
	if patches != 1 {
		t.Fatalf("changed live stamp: patches=%d, want the repair to run", patches)
	}
	if m := marker(); m.Failure != nil {
		t.Fatalf("un-parked marker kept failure state: %+v", m.Failure)
	}

	// A confirmed repair PATCH restarts the retry window.
	liveStamp = "2026-11-13T00:00:00.000Z"
	pass(v1StaffWriteFreshness + time.Second)
	if marker().Failure == nil {
		t.Fatal("expected a recorded failure")
	}
	replicaStamp = liveStamp
	pass(formationReconcileParkAfter)
	if m := marker(); patches != 2 || m.Failure != nil || m.Completed {
		t.Fatalf("after a confirmed repair: patches=%d marker=%+v, want no failure state", patches, m)
	}

	// A re-arm restarts the retry window of a failing marker.
	liveStamp = "2026-11-14T00:00:00.000Z"
	pass(v1StaffWriteFreshness + time.Second)
	if marker().Failure == nil {
		t.Fatal("expected a recorded failure")
	}
	if err := rearmFormationLeadReconcile(t.Context(), uid, "test-sfid", 12, versions); err != nil {
		t.Fatal(err)
	}
	if marker().Failure != nil {
		t.Fatal("re-arm kept the old retry window")
	}

	// Parked while v1 is unreadable: the first successful read un-parks.
	readLive := fetchLiveFormationLeadState
	fetchLiveFormationLeadState = func(context.Context, string) (*liveFormationLeadState, error) {
		return nil, errors.New("test v1 unavailable")
	}
	pass(v1StaffWriteFreshness + time.Second)
	pass(formationReconcileParkAfter)
	if f := marker().Failure; f == nil || f.ParkedAt == nil || f.ParkedLiveStamp != "" {
		t.Fatalf("parked while v1 is unreadable: failure = %+v", f)
	}
	fetchLiveFormationLeadState = readLive
	replicaStamp = liveStamp
	pass(formationReconcileParkedCheck)
	if patches != 3 || marker().Failure != nil {
		t.Fatalf("v1 readable again: patches=%d failure=%+v, want the repair to run", patches, marker().Failure)
	}
	replicaStamp = "2026-11-10T00:00:00Z"

	// A parked marker of a deleted project is still tombstoned.
	pass(v1StaffWriteFreshness + time.Second)
	pass(formationReconcileParkAfter)
	if marker().Failure.ParkedAt == nil {
		t.Fatal("expected a parked marker")
	}
	if _, err := store.Put(t.Context(), "project.uid."+uid, []byte(tombstoneMarker)); err != nil {
		t.Fatal(err)
	}
	warnings := count("WARN")
	mappingStore = failingTombstoneStore{store}
	pass(time.Minute)
	if count("WARN") != warnings || marker().Failure.ParkedAt == nil {
		t.Fatalf("failed cleanup warned again:\n%s", logs.String())
	}
	mappingStore = store
	pass(time.Minute)
	if entry, err := store.Get(t.Context(), key); err != nil || !isTombstonedMapping(entry.Value) {
		t.Fatalf("parked marker of a deleted project = %s, error %v; want tombstoned", entry.Value, err)
	}
}
