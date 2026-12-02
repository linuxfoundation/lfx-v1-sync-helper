// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"errors"
	"flag"
	"slices"
	"strings"
	"testing"
	"time"

	committeeservice "github.com/linuxfoundation/lfx-v2-committee-service/gen/committee_service"
)

func TestAbandonCommitteeSettingsHolds(t *testing.T) {
	h := setupMemberBackfillTest(t)
	v2 := &fakeV2Committee{enableVoting: true} // fixed by hand
	v2.install(t)
	seedSettingsHold(t, h.store, committeeSettingsHold{
		CommitteeUID: "stuck-uid", State: holdStateRelaxed, OriginalEnableVoting: true, RelaxedFields: []string{holdFieldEnableVoting},
	})
	restoredAt := time.Now().Add(-time.Hour)
	seedSettingsHold(t, h.store, committeeSettingsHold{CommitteeUID: "done-uid", State: holdStateRestored, RestoredAt: &restoredAt})

	// A dry run only reports.
	if err := abandonCommitteeSettingsHolds(t.Context(), []string{"stuck-uid"}, true, false); err != nil {
		t.Fatal(err)
	}
	if hold, _, _ := getCommitteeSettingsHold(t.Context(), "stuck-uid"); hold.State != holdStateRelaxed {
		t.Fatalf("dry run changed the hold: %+v", hold)
	}

	if err := abandonCommitteeSettingsHolds(t.Context(), []string{"stuck-uid", "done-uid"}, false, false); err != nil {
		t.Fatal(err)
	}
	hold, _, _ := getCommitteeSettingsHold(t.Context(), "stuck-uid")
	if hold.State != holdStateRestored || hold.RestoreNote != holdNoteAbandoned || hold.RestoredAt == nil {
		t.Errorf("hold = %+v", hold)
	}
	if v2.baseWrites != 0 || v2.settingsWrites != 0 {
		t.Errorf("abandoning must not write v2: %+v", v2)
	}
	if done, _, _ := getCommitteeSettingsHold(t.Context(), "done-uid"); done.RestoreNote != "" {
		t.Errorf("an already restored hold must be left alone: %+v", done)
	}
	assertLockReleased(t, h)

	// The next live run is no longer blocked by it.
	holds, err := listCommitteeSettingsHolds(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, stored := range holds {
		if stored.hold.State != holdStateRestored {
			t.Errorf("hold still pending: %+v", stored.hold)
		}
	}
}

func TestAbandonCommitteeSettingsHoldsErrors(t *testing.T) {
	h := setupMemberBackfillTest(t)
	if err := abandonCommitteeSettingsHolds(t.Context(), []string{"no-such-uid"}, false, false); err == nil || !strings.Contains(err.Error(), "no-such-uid") {
		t.Errorf("a missing hold must fail: %v", err)
	}
	// A running backfill owns the holds.
	h.seed(t, memberBackfillLockKey, lockJSON(t, memberBackfillLock{Owner: "live-run", HeartbeatAt: time.Now()}))
	seedSettingsHold(t, h.store, committeeSettingsHold{CommitteeUID: "stuck-uid", State: holdStateRelaxed})
	if err := abandonCommitteeSettingsHolds(t.Context(), []string{"stuck-uid"}, false, false); err == nil || !strings.Contains(err.Error(), "another committee member backfill is running") {
		t.Errorf("err = %v", err)
	}
	if hold, _, _ := getCommitteeSettingsHold(t.Context(), "stuck-uid"); hold.State != holdStateRelaxed {
		t.Errorf("hold = %+v", hold)
	}
}

func TestInitReadOnlyMappingStore(t *testing.T) {
	origPool := pgPool
	t.Cleanup(func() { pgPool = origPool })
	pgPool = nil
	for _, mode := range []V1MappingsStoreMode{V1MappingsStoreModeKV, V1MappingsStoreModeDual} {
		store, err := initReadOnlyMappingStore(t.Context(), &Config{V1MappingsStoreMode: mode}, nil)
		if err != nil {
			t.Fatalf("%s: %v", mode, err)
		}
		if _, ok := store.(*kvMappingStore); !ok {
			t.Errorf("%s: store = %T, want the KV adapter (no schema apply, no mirror worker)", mode, store)
		}
		if pgPool != nil {
			t.Errorf("%s: a Postgres pool was opened", mode)
		}
	}
	if _, err := initReadOnlyMappingStore(t.Context(), &Config{V1MappingsStoreMode: "bogus"}, nil); err == nil {
		t.Error("an invalid mode must fail")
	}
}

func TestAbandonCommitteeSettingsHoldsStopsWhenLeaseIsLost(t *testing.T) {
	h := setupMemberBackfillTest(t)
	origBeat := memberBackfillLockHeartbeat
	memberBackfillLockHeartbeat = 5 * time.Millisecond
	t.Cleanup(func() { memberBackfillLockHeartbeat = origBeat })
	v2 := &fakeV2Committee{enableVoting: true}
	v2.install(t)
	for _, uid := range []string{"first-uid", "second-uid"} {
		seedSettingsHold(t, h.store, committeeSettingsHold{
			CommitteeUID: uid, State: holdStateRelaxed, OriginalEnableVoting: true, RelaxedFields: []string{holdFieldEnableVoting},
		})
	}
	// Another run takes the lock while the first hold's v2 values are read.
	installed := fetchCommitteeBase
	fetchCommitteeBase = func(ctx context.Context, uid string) (*committeeservice.CommitteeBaseWithReadonlyAttributes, string, error) {
		h.seed(t, memberBackfillLockKey, lockJSON(t, memberBackfillLock{Owner: "other-run", HeartbeatAt: time.Now()}))
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
			t.Error("losing the lease must cancel the abandon run")
		}
		return installed(ctx, uid)
	}

	err := abandonCommitteeSettingsHolds(t.Context(), []string{"first-uid", "second-uid"}, false, false)
	if err == nil || !strings.Contains(err.Error(), "first-uid") || !strings.Contains(err.Error(), "second-uid") {
		t.Fatalf("err = %v, want both holds reported as not abandoned", err)
	}
	for _, uid := range []string{"first-uid", "second-uid"} {
		if hold, _, _ := getCommitteeSettingsHold(t.Context(), uid); hold.State != holdStateRelaxed {
			t.Errorf("%s: a run that lost the lease must not abandon the hold: %+v", uid, hold)
		}
	}
}

func TestAbandonCommitteeSettingsHoldRequiresFixedV2(t *testing.T) {
	h := setupMemberBackfillTest(t)
	// v2 still has the relaxed value: enable_voting was on before the relax.
	v2 := &fakeV2Committee{businessEmailRequired: true}
	v2.install(t)
	seed := func() {
		seedSettingsHold(t, h.store, committeeSettingsHold{
			CommitteeUID: "stuck-uid", State: holdStateRelaxed, OriginalEnableVoting: true, OriginalBusinessEmailRequired: true,
			RelaxedFields: []string{holdFieldEnableVoting},
		})
	}
	seed()
	assertState := func(want string) {
		t.Helper()
		if hold, _, _ := getCommitteeSettingsHold(t.Context(), "stuck-uid"); hold.State != want {
			t.Fatalf("hold = %+v, want state %s", hold, want)
		}
	}

	// Both the dry run and the live run refuse while v2 differs.
	for _, dryRun := range []bool{true, false} {
		err := abandonCommitteeSettingsHolds(t.Context(), []string{"stuck-uid"}, dryRun, false)
		if err == nil || !strings.Contains(err.Error(), "stuck-uid") {
			t.Errorf("dry run %t: err = %v, want a refusal", dryRun, err)
		}
		assertState(holdStateRelaxed)
	}

	// A v2 read failure is refused too.
	installed := fetchCommitteeBase
	fetchCommitteeBase = func(context.Context, string) (*committeeservice.CommitteeBaseWithReadonlyAttributes, string, error) {
		return nil, "", errors.New("gateway down")
	}
	if err := abandonCommitteeSettingsHolds(t.Context(), []string{"stuck-uid"}, false, false); err == nil {
		t.Error("an unreadable v2 must be refused")
	}
	assertState(holdStateRelaxed)

	// --force abandons anyway, still without writing v2.
	if err := abandonCommitteeSettingsHolds(t.Context(), []string{"stuck-uid"}, false, true); err != nil {
		t.Fatal(err)
	}
	assertState(holdStateRestored)
	fetchCommitteeBase = installed

	// Once v2 is fixed, no --force is needed. business_email_required is not
	// relaxed, so its v2 value is not compared.
	seed()
	v2.enableVoting, v2.businessEmailRequired = true, false
	if err := abandonCommitteeSettingsHolds(t.Context(), []string{"stuck-uid"}, false, false); err != nil {
		t.Fatal(err)
	}
	assertState(holdStateRestored)
	if v2.baseWrites != 0 || v2.settingsWrites != 0 {
		t.Errorf("abandoning must not write v2: %+v", v2)
	}
}

func TestCheckAbandonedHoldV2(t *testing.T) {
	both := &committeeSettingsHold{OriginalEnableVoting: true, OriginalBusinessEmailRequired: true}
	if err := checkAbandonedHoldV2(both, true, true, nil); err != nil {
		t.Errorf("matching v2: %v", err)
	}
	// A hold without recorded fields compares both, like the guards.
	if err := checkAbandonedHoldV2(both, true, false, nil); err == nil || !strings.Contains(err.Error(), holdFieldBusinessEmailRequired) {
		t.Errorf("err = %v", err)
	}
	if err := checkAbandonedHoldV2(both, true, true, errors.New("boom")); err == nil {
		t.Error("a read error must be reported")
	}
}

func TestSetFlagsAmong(t *testing.T) {
	orig := flag.CommandLine
	t.Cleanup(func() { flag.CommandLine = orig })
	flag.CommandLine = flag.NewFlagSet("test", flag.ContinueOnError)
	flag.String("committee", "", "")
	flag.Int("limit", 1000, "")
	flag.Bool("dry-run", false, "")
	if err := flag.CommandLine.Parse([]string{"--committee", "x", "--dry-run"}); err != nil {
		t.Fatal(err)
	}
	if got := setFlagsAmong(memberBackfillRunFlags); !slices.Equal(got, []string{"--committee"}) {
		t.Errorf("set flags = %v, want [--committee]", got)
	}
}
