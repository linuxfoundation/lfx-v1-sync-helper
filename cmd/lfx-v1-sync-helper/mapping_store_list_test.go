// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"errors"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go/jetstream"
)

// listingFakeStore is a fakeMappingStore that enumerates key families itself,
// standing in for pgMappingStore (postgres mode) in listMappingsWithPrefix.
type listingFakeStore struct {
	*fakeMappingStore
	listErr error
}

func newListingFakeStore(seed map[string]string) *listingFakeStore {
	f := newFakeMappingStore()
	for k, v := range seed {
		f.data[k] = MappingEntry{Value: []byte(v), Revision: 1}
	}
	return &listingFakeStore{fakeMappingStore: f}
}

func (f *listingFakeStore) ListPrefix(_ context.Context, prefix string) (map[string][]byte, error) {
	if f.listErr != nil {
		return nil, f.listErr
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	out := map[string][]byte{}
	for k, e := range f.data {
		if strings.HasPrefix(k, prefix) {
			out[k] = append([]byte(nil), e.Value...)
		}
	}
	return out, nil
}

// useMappingStore swaps the package mappingStore and cfg for one test.
func useMappingStore(t *testing.T, store MappingStore) {
	t.Helper()
	origStore, origCfg := mappingStore, cfg
	mappingStore = store
	cfg = &Config{NATSFetchMaxWait: time.Second}
	t.Cleanup(func() { mappingStore, cfg = origStore, origCfg })
}

// stubScan replaces scanSubjectDataFn for one test.
func stubScan(t *testing.T, fn func(stream, filter string) (map[string][]byte, error)) {
	t.Helper()
	orig := scanSubjectDataFn
	scanSubjectDataFn = func(_ context.Context, _ jetstream.JetStream, stream, filter string, _ time.Duration) (map[string][]byte, error) {
		return fn(stream, filter)
	}
	t.Cleanup(func() { scanSubjectDataFn = orig })
}

// failOnMappingsScan fails the test if the KV_v1-mappings stream is scanned:
// in postgres mode that bucket is stale.
func failOnMappingsScan(t *testing.T, other map[string]map[string][]byte) {
	t.Helper()
	stubScan(t, func(stream, filter string) (map[string][]byte, error) {
		if stream == kvMappingsStreamName {
			t.Errorf("scanned stale %s (%s) with a listing store", stream, filter)
			return nil, errors.New("unexpected KV mappings scan")
		}
		return other[stream], nil
	})
}

func TestListMappingsWithPrefixScansKVStream(t *testing.T) {
	useMappingStore(t, newFakeMappingStore())
	stubScan(t, func(stream, filter string) (map[string][]byte, error) {
		if stream != "KV_v1-mappings" || filter != "$KV.v1-mappings.project.sfid.*" {
			t.Errorf("scan(%q, %q), want KV_v1-mappings and $KV.v1-mappings.project.sfid.*", stream, filter)
		}
		return map[string][]byte{
			"$KV.v1-mappings.project.sfid.a1": []byte("uid-1"),
			"$KV.v1-mappings.project.sfid.a2": []byte(tombstoneMarker),
		}, nil
	})

	got, err := listMappingsWithPrefix(t.Context(), projectSFIDMappingKeyPrefix)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string][]byte{"project.sfid.a1": []byte("uid-1"), "project.sfid.a2": []byte(tombstoneMarker)}
	if !maps.EqualFunc(got, want, func(a, b []byte) bool { return string(a) == string(b) }) {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestListMappingsWithPrefixUsesListingStore(t *testing.T) {
	useMappingStore(t, newListingFakeStore(map[string]string{
		"project.sfid.a1":       "uid-1",
		"project.sfid.a2":       tombstoneMarker,
		"project.sfid.a3.extra": "deeper key, not matched by KV project.sfid.*",
		"project.sfid.":         "empty token, not matched by KV project.sfid.*",
		"project.uid.u1":        "other family",
		"projectXsfid.a4":       "LIKE-style wildcard match, must not leak",
	}))
	failOnMappingsScan(t, nil)

	got, err := listMappingsWithPrefix(t.Context(), projectSFIDMappingKeyPrefix)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string][]byte{"project.sfid.a1": []byte("uid-1"), "project.sfid.a2": []byte(tombstoneMarker)}
	if !maps.EqualFunc(got, want, func(a, b []byte) bool { return string(a) == string(b) }) {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestListMappingsWithPrefixPropagatesListError(t *testing.T) {
	store := newListingFakeStore(nil)
	store.listErr = errors.New("pg down")
	useMappingStore(t, store)
	failOnMappingsScan(t, nil)

	if _, err := listMappingsWithPrefix(t.Context(), projectSFIDMappingKeyPrefix); err == nil {
		t.Fatal("want error from ListPrefix")
	}
}

// TestCollectMappingStatesFromListingStore covers the enumeration helpers the
// one-shots use, in postgres mode: every one must read the store, not the
// KV_v1-mappings stream.
func TestCollectMappingStatesFromListingStore(t *testing.T) {
	useMappingStore(t, newListingFakeStore(map[string]string{
		"project.sfid.p1":   "project-uid-1",
		"project.sfid.p2":   tombstoneMarker,
		"project.sfid.p3":   "",
		"committee.sfid.c1": "committee-uid-1",
		"committee.sfid.c2": tombstoneMarker,
	}))
	failOnMappingsScan(t, nil)

	live, tombstoned, err := collectProjectSFIDMappingStates(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(live) != 1 || live["p1"] != "project-uid-1" {
		t.Errorf("project live = %v, want p1 only", live)
	}
	if _, ok := tombstoned["p2"]; !ok || len(tombstoned) != 1 {
		t.Errorf("project tombstoned = %v, want p2 only", tombstoned)
	}

	live, tombstoned, err = collectCommitteeSFIDMappingStates(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(live) != 1 || live["c1"] != "committee-uid-1" {
		t.Errorf("committee live = %v, want c1 only", live)
	}
	if _, ok := tombstoned["c2"]; !ok || len(tombstoned) != 1 {
		t.Errorf("committee tombstoned = %v, want c2 only", tombstoned)
	}

	acs, err := collectProjectSFIDMappings(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(acs) != 1 || acs["p1"] != "project-uid-1" {
		t.Errorf("ACS project mappings = %v, want p1 only", acs)
	}
}

func TestListFormationLeadReconcilesFromListingStore(t *testing.T) {
	useMappingStore(t, newListingFakeStore(map[string]string{
		formationReconcilePrefix + "u1": `{"pending":true}`,
		formationReconcilePrefix + "u2": tombstoneMarker,
	}))
	failOnMappingsScan(t, nil)

	got, err := listFormationLeadReconciles(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || string(got[formationReconcilePrefix+"u1"]) != `{"pending":true}` {
		t.Errorf("got %q, want the live u1 entry only", got)
	}
}

// TestReconcileCommitteeMemberVotingReadsMappingsFromStore checks that the
// voting reconcile joins against the store's mappings (postgres mode) while
// still scanning committee-members and v1-objects from KV.
func TestReconcileCommitteeMemberVotingReadsMappingsFromStore(t *testing.T) {
	reconcileTestLogger(t)
	useMappingStore(t, newListingFakeStore(map[string]string{
		"committee_member.uid.m1":                              reconcileTestProject + ":" + reconcileTestCommittee + ":" + reconcileTestContactA,
		"committee_member.record_sfid.m1":                      reconcileTestRecordA,
		"committee_member.sfid." + reconcileTestRecordA:        "cu:m1",
		"committee_member.uid.m2":                              reconcileTestProject + ":" + reconcileTestCommittee + ":" + reconcileTestContactB,
		"committee_member.record_sfid.m2":                      reconcileTestRecordB,
		"committee_member.sfid." + reconcileTestRecordB:        "cu:m2",
		"committee_member.uid.m3.unrelated":                    "deeper key, ignored",
		"committee_member.sfid." + reconcileTestRecordA + ".x": "deeper key, ignored",
	}))
	failOnMappingsScan(t, map[string]map[string][]byte{
		"KV_committee-members": {
			"$KV.committee-members.m1": []byte(`{"uid":"m1","committee_uid":"cu","voting":{"status":""}}`),
			"$KV.committee-members.m2": []byte(`{"uid":"m2","committee_uid":"cu","voting":{"status":""}}`),
		},
		"KV_v1-objects": {
			"$KV.v1-objects.platform-community__c." + reconcileTestRecordA: []byte(`{"collaboration_name__c":"` + reconcileTestCommittee + `","contact_name__c":"` + reconcileTestContactA + `","voting_status__c":"Voting Rep"}`),
			"$KV.v1-objects.platform-community__c." + reconcileTestRecordB: []byte(`{"collaboration_name__c":"` + reconcileTestCommittee + `","contact_name__c":"` + reconcileTestContactB + `","voting_status__c":"Observer"}`),
		},
	})

	res, err := reconcileCommitteeMemberVoting(t.Context(), reconcileCommitteeMemberVotingOpts{dryRun: true, emitRate: 1})
	if err != nil {
		t.Fatal(err)
	}
	if res.inspected != 2 || res.mismatched != 1 || res.matched != 1 || res.noMapping != 0 || res.mappingsMissing != 0 {
		t.Errorf("inspected=%d mismatched=%d matched=%d no_mapping=%d mappings_missing=%d; want 2, 1, 1, 0, 0",
			res.inspected, res.mismatched, res.matched, res.noMapping, res.mappingsMissing)
	}
}

func TestOpenOneShotMappingStore(t *testing.T) {
	origOpen, origCheck, origLogger := oneShotOpenPGPool, oneShotCheckPGTable, logger
	origStore := oneShotOpenPGStore
	t.Cleanup(func() {
		oneShotOpenPGPool, oneShotCheckPGTable, logger = origOpen, origCheck, origLogger
		oneShotOpenPGStore = origStore
	})
	oneShotOpenPGStore = func(_ context.Context, pool *pgxpool.Pool, _ V1MappingsStoreMode) (*pgMappingStore, error) {
		return newPGMappingStore(pool), nil
	}
	reconcileTestLogger(t)

	var opened, checked int
	var checkErr, openErr error
	oneShotOpenPGPool = func(context.Context, *Config) (*pgxpool.Pool, error) {
		opened++
		return nil, openErr
	}
	oneShotCheckPGTable = func(context.Context, *pgxpool.Pool) error {
		checked++
		return checkErr
	}
	open := func(mode V1MappingsStoreMode) (MappingStore, func(), error) {
		return openOneShotMappingStore(t.Context(), &Config{V1MappingsStoreMode: mode}, newFakeKV())
	}

	t.Run("kv opens no pool", func(t *testing.T) {
		opened, checked = 0, 0
		store, closeStore, err := open(V1MappingsStoreModeKV)
		if err != nil {
			t.Fatal(err)
		}
		defer closeStore()
		if _, ok := store.(*kvMappingStore); !ok || opened != 0 || checked != 0 {
			t.Errorf("store %T, opened %d, checked %d; want *kvMappingStore and no pool", store, opened, checked)
		}
	})
	t.Run("postgres uses the table without applying schema", func(t *testing.T) {
		opened, checked = 0, 0
		store, closeStore, err := open(V1MappingsStoreModePostgres)
		if err != nil {
			t.Fatal(err)
		}
		defer closeStore()
		if _, ok := store.(*pgMappingStore); !ok || opened != 1 || checked != 1 {
			t.Errorf("store %T, opened %d, checked %d; want *pgMappingStore, one pool, one table check", store, opened, checked)
		}
		if _, ok := store.(mappingPrefixLister); !ok {
			t.Error("pgMappingStore must implement mappingPrefixLister")
		}
	})
	t.Run("dual stays KV-authoritative for listing", func(t *testing.T) {
		opened, checked = 0, 0
		store, closeStore, err := open(V1MappingsStoreModeDual)
		if err != nil {
			t.Fatal(err)
		}
		closeStore()
		if _, ok := store.(*dualMappingStore); !ok || opened != 1 || checked != 1 {
			t.Errorf("store %T, opened %d, checked %d; want *dualMappingStore, one pool, one table check", store, opened, checked)
		}
		if _, ok := store.(mappingPrefixLister); ok {
			t.Error("dual store must enumerate the authoritative KV stream, not Postgres")
		}
	})
	t.Run("missing table fails", func(t *testing.T) {
		checkErr = errors.New("v1-mappings table v1_mappings does not exist")
		defer func() { checkErr = nil }()
		if _, _, err := open(V1MappingsStoreModePostgres); err == nil {
			t.Fatal("want error for a missing table")
		}
	})
	t.Run("pool error fails", func(t *testing.T) {
		openErr = errors.New("connection refused")
		defer func() { openErr = nil }()
		if _, _, err := open(V1MappingsStoreModeDual); err == nil {
			t.Fatal("want error when the pool cannot open")
		}
	})
	t.Run("invalid mode fails", func(t *testing.T) {
		if _, _, err := open("bogus"); err == nil {
			t.Fatal("want error for an invalid mode")
		}
	})
	t.Run("nil KV bucket fails", func(t *testing.T) {
		if _, _, err := openOneShotMappingStore(t.Context(), &Config{V1MappingsStoreMode: V1MappingsStoreModeKV}, nil); err == nil {
			t.Fatal("want error for a nil KV bucket")
		}
		if _, _, err := openOneShotMappingStore(t.Context(), &Config{V1MappingsStoreMode: V1MappingsStoreModeDual}, nil); err == nil {
			t.Fatal("want error for a nil KV bucket in dual mode")
		}
	})
	t.Run("postgres works with the KV bucket absent", func(t *testing.T) {
		opened, checked = 0, 0
		store, closeStore, err := openOneShotMappingStore(t.Context(), &Config{V1MappingsStoreMode: V1MappingsStoreModePostgres}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer closeStore()
		if _, ok := store.(*pgMappingStore); !ok || opened != 1 || checked != 1 {
			t.Errorf("store %T, opened %d, checked %d; want *pgMappingStore", store, opened, checked)
		}
	})
}

func TestNeedsMappingsKV(t *testing.T) {
	for _, tc := range []struct {
		mode         V1MappingsStoreMode
		backfillToPG bool
		want         bool
	}{
		{V1MappingsStoreModeKV, false, true},
		{V1MappingsStoreModeDual, false, true},
		{V1MappingsStoreModePostgres, false, false},
		{V1MappingsStoreModePostgres, true, true},
	} {
		if got := needsMappingsKV(tc.mode, tc.backfillToPG); got != tc.want {
			t.Errorf("needsMappingsKV(%q, %v) = %v, want %v", tc.mode, tc.backfillToPG, got, tc.want)
		}
	}
}

func TestInitMappingStoreNilKVBucket(t *testing.T) {
	for _, mode := range []V1MappingsStoreMode{V1MappingsStoreModeKV, V1MappingsStoreModeDual} {
		if _, err := initMappingStore(t.Context(), &Config{V1MappingsStoreMode: mode}, nil); err == nil || !strings.Contains(err.Error(), "KV bucket is not open") {
			t.Errorf("mode %q with a nil bucket: err = %v, want KV bucket not open", mode, err)
		}
	}
	// Postgres mode must not require the bucket. With no database configured
	// it fails on the missing DSN, which proves the Postgres path was reached.
	_, err := initMappingStore(t.Context(), &Config{V1MappingsStoreMode: V1MappingsStoreModePostgres}, nil)
	if err == nil || !strings.Contains(err.Error(), "V1_MAPPINGS_DATABASE_URL is empty") {
		t.Errorf("postgres mode with a nil bucket: err = %v, want the missing database configuration error", err)
	}
}
