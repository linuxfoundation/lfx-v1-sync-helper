// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

//go:build integration

// Integration test for one-shot mapping enumeration and lookups in postgres
// mode: the production pgMappingStore (against a scratch table) is installed
// as mappingStore, and any scan of the stale KV_v1-mappings stream fails the
// test.
//
// Requires V1_MAPPINGS_TEST_DATABASE_URL (see mapping_store_pg_integration_test.go).
//
//	go test -tags=integration -v -run TestPGOneShot ./cmd/lfx-v1-sync-helper/

package main

import (
	"context"
	"testing"
)

func TestPGOneShotMappingEnumerationAndLookups(t *testing.T) {
	pool := openTestPool(t)
	defer pool.Close()
	store, cleanup := newTestPGMappingStore(t, pool)
	defer cleanup()
	useMappingStore(t, store)
	failOnMappingsScan(t, nil)

	ctx := context.Background()
	for key, value := range map[string]string{
		"project.sfid.p1":         "project-uid-1",
		"project.sfid.p2":         tombstoneMarker,
		"project.sfid.p3.extra":   "deeper key",
		"projectXsfid.p4":         "LIKE wildcard neighbour",
		"committee.sfid.c1":       "committee-uid-1",
		"committee.sfid.c2":       tombstoneMarker,
		"committee_member.uid.m1": "proj:cmt:contact",
	} {
		if _, err := store.Put(ctx, key, []byte(value)); err != nil {
			t.Fatalf("Put %s: %v", key, err)
		}
	}

	live, tombstoned, err := collectProjectSFIDMappingStates(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(live) != 1 || live["p1"] != "project-uid-1" || len(tombstoned) != 1 {
		t.Errorf("project live = %v, tombstoned = %v; want p1 live and p2 tombstoned", live, tombstoned)
	}
	live, tombstoned, err = collectCommitteeSFIDMappingStates(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(live) != 1 || live["c1"] != "committee-uid-1" || len(tombstoned) != 1 {
		t.Errorf("committee live = %v, tombstoned = %v; want c1 live and c2 tombstoned", live, tombstoned)
	}
	reverse, err := listMappingsWithPrefix(ctx, "committee_member.uid.")
	if err != nil {
		t.Fatal(err)
	}
	if len(reverse) != 1 || string(reverse["committee_member.uid.m1"]) != "proj:cmt:contact" {
		t.Errorf("reverse mappings = %q", reverse)
	}

	// Point lookups translate a missing row to "unmapped", not an error.
	for sfid, want := range map[string]bool{"p1": true, "p2": false, "p9": false} {
		got, err := lookupProjectMappingErr(ctx, sfid)
		if err != nil || got != want {
			t.Errorf("lookupProjectMappingErr(%s) = %v, %v; want %v, nil", sfid, got, err, want)
		}
	}
	if uid, err := projectUIDForSFID(ctx, "p1"); err != nil || uid != "project-uid-1" {
		t.Errorf("projectUIDForSFID(p1) = %q, %v", uid, err)
	}
	if _, err := projectUIDForSFID(ctx, "p9"); err == nil {
		t.Error("projectUIDForSFID(p9) succeeded for a missing mapping")
	}
	if !lookupCommitteeMapping(ctx, "c1") || lookupCommitteeMapping(ctx, "c2") {
		t.Error("lookupCommitteeMapping: want c1 live and c2 not")
	}
}
