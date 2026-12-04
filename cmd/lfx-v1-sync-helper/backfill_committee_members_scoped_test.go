// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const (
	scopedCommitteeSFID = "a0a000000000002AAA"
	scopedCommitteeUID  = "00000000-0000-4000-8000-0000000000c1"
	scopedOtherSFID     = "a0a000000000003AAA"
)

// scopedMemberFixture is one committee's v1 rows: a mapped member, a second
// row for its contact (duplicate_contact), another mapped member and a row
// with its email (duplicate_contact), and a member with no org (org_missing
// while enable_voting is on).
func scopedMemberFixture(t *testing.T, h *syncTestHarness) map[string][]byte {
	t.Helper()
	h.seed(t, "committee.sfid."+scopedCommitteeSFID, scopedCommitteeUID)
	h.seed(t, committeeMemberSFIDMappingPrefix+"m1", scopedCommitteeUID+":00000000-0000-4000-8000-0000000000e1")
	h.seed(t, committeeMemberSFIDMappingPrefix+"m5", scopedCommitteeUID+":00000000-0000-4000-8000-0000000000e5")
	sameEmail := memberObject(t, "m6", scopedCommitteeSFID, "k6", "")
	sameEmail = []byte(strings.Replace(string(sameEmail), "m6@example.org", " M5@Example.org", 1))
	return map[string][]byte{
		committeeMemberObjectSubjectPrefix + "m1": memberObject(t, "m1", scopedCommitteeSFID, "k1", ""),
		committeeMemberObjectSubjectPrefix + "m2": memberObject(t, "m2", scopedCommitteeSFID, "k1", ""),
		committeeMemberObjectSubjectPrefix + "m3": memberObject(t, "m3", scopedCommitteeSFID, "k3", ""),
		committeeMemberObjectSubjectPrefix + "m5": memberObject(t, "m5", scopedCommitteeSFID, "k5", ""),
		committeeMemberObjectSubjectPrefix + "m6": sameEmail,
	}
}

// installScopedReads serves objects through the scoped-read seams. The v1
// database lists every object's sfid whose collaboration_name__c is queried.
func installScopedReads(t *testing.T, objects map[string][]byte, queried *[]string) {
	t.Helper()
	scanSubjectDataFn = func(context.Context, jetstream.JetStream, string, string, time.Duration) (map[string][]byte, error) {
		t.Error("a --committee run must not scan v1-objects")
		return nil, errors.New("unexpected scan")
	}
	memberBackfillListMemberSFIDsFn = func(_ context.Context, committeeSFIDs []string) ([]string, error) {
		if queried != nil {
			*queried = append(*queried, committeeSFIDs...)
		}
		var sfids []string
		for subject, raw := range objects {
			data, err := decodeV1CommitteeRow(raw)
			if err != nil {
				t.Fatal(err)
			}
			if committee, _ := data["collaboration_name__c"].(string); slices.Contains(committeeSFIDs, committee) {
				sfids = append(sfids, strings.TrimPrefix(subject, committeeMemberObjectSubjectPrefix))
			}
		}
		sort.Strings(sfids)
		return sfids, nil
	}
	memberBackfillGetV1ObjectFn = func(_ context.Context, key string) ([]byte, bool, error) {
		raw, ok := objects[committeeMemberObjectSubjectPrefix+strings.TrimPrefix(key, committeeMemberObjectKeyPrefix)]
		return raw, ok, nil
	}
}

func TestScopedMemberReadsMatchFullScan(t *testing.T) {
	for _, committee := range []string{scopedCommitteeSFID, scopedCommitteeSFID[:15], scopedCommitteeUID} {
		t.Run(committee, func(t *testing.T) {
			h := setupMemberBackfillTest(t)
			cfg.NATSFetchMaxWait = time.Second
			v2 := &fakeV2Committee{enableVoting: true}
			v2.install(t)
			objects := scopedMemberFixture(t, h)
			opts := backfillCommitteeMembersOptions{dryRun: true, committees: []string{committee}, emitRate: 1, settleTimeout: time.Second}

			scanSubjectDataFn = func(context.Context, jetstream.JetStream, string, string, time.Duration) (map[string][]byte, error) {
				return objects, nil
			}
			memberBackfillListMemberSFIDsFn = func(context.Context, []string) ([]string, error) {
				t.Error("an unscoped run must not query the v1 database")
				return nil, nil
			}
			full, err := backfillCommitteeMembers(t.Context(), backfillCommitteeMembersOptions{dryRun: true, emitRate: 1, settleTimeout: time.Second})
			if err != nil {
				t.Fatal(err)
			}

			var queried []string
			installScopedReads(t, objects, &queried)
			h.store.mu.Lock()
			puts, updates, creates, deletes := h.store.putCalls, h.store.updateCalls, h.store.createCalls, h.store.deleteCalls
			h.store.mu.Unlock()
			scoped, err := backfillCommitteeMembers(t.Context(), opts)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Contains(queried, scopedCommitteeSFID) || !slices.Contains(queried, scopedCommitteeSFID[:15]) {
				t.Errorf("queried committees %v, want both SFID forms", queried)
			}
			if full.memberSource != memberSourceScan || scoped.memberSource != memberSourceV1DB {
				t.Errorf("member_source full=%q scoped=%q", full.memberSource, scoped.memberSource)
			}
			full.memberSource = scoped.memberSource
			if !reflect.DeepEqual(full, scoped) {
				t.Errorf("scoped run differs from the full scan:\nfull   %+v\nscoped %+v", full, scoped)
			}
			if scoped.candidates != 3 || scoped.skippedMapped != 2 || scoped.causes[memberCauseDuplicateContact] != 2 || scoped.causes[memberCauseOrgMissing] != 1 {
				t.Errorf("unexpected classification %+v", scoped)
			}
			h.store.mu.Lock()
			defer h.store.mu.Unlock()
			if h.store.putCalls != puts || h.store.updateCalls != updates || h.store.createCalls != creates || h.store.deleteCalls != deletes {
				t.Error("a scoped dry run wrote to the mapping store")
			}
		})
	}
}

func TestScopedMemberReadsOnlyReadSelectedCommittees(t *testing.T) {
	h := setupMemberBackfillTest(t)
	cfg.NATSFetchMaxWait = time.Second
	v2 := &fakeV2Committee{}
	v2.install(t)
	objects := scopedMemberFixture(t, h)
	h.seed(t, "committee.sfid."+scopedOtherSFID, "00000000-0000-4000-8000-0000000000c2")
	objects[committeeMemberObjectSubjectPrefix+"x1"] = memberObject(t, "x1", scopedOtherSFID, "kx", "")
	installScopedReads(t, objects, nil)
	var read []string
	memberBackfillGetV1ObjectFn = func(_ context.Context, key string) ([]byte, bool, error) {
		read = append(read, key)
		raw, ok := objects[committeeMemberObjectSubjectPrefix+strings.TrimPrefix(key, committeeMemberObjectKeyPrefix)]
		return raw, ok, nil
	}

	res, err := backfillCommitteeMembers(t.Context(), backfillCommitteeMembersOptions{dryRun: true, committees: []string{scopedCommitteeSFID}, emitRate: 1, settleTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(read, committeeMemberObjectKeyPrefix+"x1") || len(read) != 5 || res.scanned != 5 || res.committees != 1 {
		t.Errorf("read %v, res %+v", read, res)
	}
}

func TestScopedMemberReadsCountRowsMissingFromKV(t *testing.T) {
	h := setupMemberBackfillTest(t)
	cfg.NATSFetchMaxWait = time.Second
	v2 := &fakeV2Committee{}
	v2.install(t)
	objects := scopedMemberFixture(t, h)
	installScopedReads(t, objects, nil)
	list := memberBackfillListMemberSFIDsFn
	memberBackfillListMemberSFIDsFn = func(ctx context.Context, committees []string) ([]string, error) {
		sfids, err := list(ctx, committees)
		return append(sfids, "m9", "bad key"), err
	}

	res, err := backfillCommitteeMembers(t.Context(), backfillCommitteeMembersOptions{dryRun: true, committees: []string{scopedCommitteeSFID}, emitRate: 1, settleTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if res.skippedNotInKV != 1 || res.skippedInvalidKey != 1 || res.scanned != 5 {
		t.Errorf("unexpected result %+v", res)
	}
}

func TestScopedMemberReadsFailClosed(t *testing.T) {
	for name, install := range map[string]func(){
		"database": func() {
			memberBackfillListMemberSFIDsFn = func(context.Context, []string) ([]string, error) { return nil, errors.New("db down") }
		},
		"kv": func() {
			memberBackfillGetV1ObjectFn = func(context.Context, string) ([]byte, bool, error) { return nil, false, context.DeadlineExceeded }
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := setupMemberBackfillTest(t)
			cfg.NATSFetchMaxWait = time.Second
			v2 := &fakeV2Committee{}
			v2.install(t)
			installScopedReads(t, scopedMemberFixture(t, h), nil)
			install()
			logs := captureMemberBackfillLogs(t)

			_, err := backfillCommitteeMembers(t.Context(), backfillCommitteeMembersOptions{dryRun: true, committees: []string{scopedCommitteeSFID}, emitRate: 1, settleTimeout: time.Second})
			if err == nil || !strings.Contains(err.Error(), "failed to read v1 committee member objects") {
				t.Fatalf("err = %v", err)
			}
			assertSummaryLine(t, logs, "committee member backfill dry run", "interrupted=true", "member_source=v1_db")
		})
	}
}

func TestScopedMemberReadsUnmappedUIDQueriesOnlyItself(t *testing.T) {
	h := setupMemberBackfillTest(t)
	cfg.NATSFetchMaxWait = time.Second
	v2 := &fakeV2Committee{}
	v2.install(t)
	var queried []string
	installScopedReads(t, scopedMemberFixture(t, h), &queried)
	uid := "00000000-0000-4000-8000-0000000000ff"

	res, err := backfillCommitteeMembers(t.Context(), backfillCommitteeMembersOptions{dryRun: true, committees: []string{uid}, emitRate: 1, settleTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(queried, []string{uid}) || res.scanned != 0 || res.committees != 0 {
		t.Errorf("queried %v, res %+v", queried, res)
	}
}

func TestResolveScopedCommitteeSFIDs(t *testing.T) {
	live := map[string]string{scopedCommitteeSFID: scopedCommitteeUID, scopedOtherSFID: "uid-2"}
	got := resolveScopedCommitteeSFIDs([]string{scopedCommitteeUID, scopedOtherSFID[:15]}, live)
	want := []string{scopedCommitteeUID, scopedCommitteeSFID[:15], scopedCommitteeSFID, scopedOtherSFID[:15], scopedOtherSFID}
	sort.Strings(want)
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestDBListCommitteeMemberRecordSFIDsRequiresDB(t *testing.T) {
	orig := v1DB
	v1DB = nil
	t.Cleanup(func() { v1DB = orig })
	if _, err := dbListCommitteeMemberRecordSFIDs(t.Context(), []string{scopedCommitteeSFID}); err == nil {
		t.Error("want an error without a v1 database")
	}
}

func TestScopedMemberReadsLiveRunReEmits(t *testing.T) {
	h := setupMemberBackfillTest(t)
	cfg.NATSFetchMaxWait = time.Second
	v2 := &fakeV2Committee{}
	v2.install(t)
	installScopedReads(t, scopedMemberFixture(t, h), nil)
	var emitted []string
	reEmitCommitteeMemberV1ObjectFn = func(_ context.Context, key, committeeUID string) (string, error) {
		if committeeUID != scopedCommitteeUID {
			t.Errorf("committee uid = %q", committeeUID)
		}
		emitted = append(emitted, key)
		return "", nil
	}
	lookupCommitteeMemberMappingFn = func(context.Context, string) bool { return true }

	res, err := backfillCommitteeMembers(t.Context(), backfillCommitteeMembersOptions{committees: []string{scopedCommitteeSFID}, emitRate: 1000, settleTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(emitted, []string{committeeMemberObjectKeyPrefix + "m3"}) || res.emitted != 1 || res.settled != 1 {
		t.Errorf("emitted %v, res %+v", emitted, res)
	}
}
