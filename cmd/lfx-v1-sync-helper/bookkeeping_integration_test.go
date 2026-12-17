// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

//go:build integration

package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/linuxfoundation/lfx-v1-sync-helper/internal/schema"
)

func openBookkeepingTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	base := openTestPool(t)
	t.Cleanup(base.Close)
	suffix, err := randomHex8()
	if err != nil {
		t.Fatal(err)
	}
	name := "bookkeeping_test_" + suffix
	if _, err := base.Exec(t.Context(), "CREATE SCHEMA "+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := base.Exec(context.Background(), "DROP SCHEMA "+name+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	config := base.Config()
	config.ConnConfig.RuntimeParams["search_path"] = name
	pool, err := pgxpool.NewWithConfig(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err := schema.Apply(t.Context(), pool); err != nil {
		t.Fatal(err)
	}
	reconcileTestLogger(t)
	return pool
}

func TestPGBookkeepingMigration(t *testing.T) {
	pool := openBookkeepingTestPool(t)
	ctx := t.Context()
	legacy := newPGMappingStore(pool)
	hash := strings.Repeat("a", 64)
	claim := memberCreateClaimPrefix + "committee-1." + hash
	fixtures := bookkeepingLegacyFixtures()
	fixtures["backfill.profiles.cursor.v2"] = "2026-01-02T03:04:05Z"
	fixtures["v1_org.retired"] = "legacy-org"
	for key, value := range fixtures {
		if _, err := legacy.Put(ctx, key, []byte(value)); err != nil {
			t.Fatal(err)
		}
	}
	for _, key := range []string{"project.sfid.p1", "meeting.uid.historical-1"} {
		if _, err := legacy.Put(ctx, key, []byte("translation")); err != nil {
			t.Fatal(err)
		}
	}
	if err := migrateBookkeeping(ctx, pool, "dry-run"); err != nil {
		t.Fatal(err)
	}
	if active, err := bookkeepingActive(ctx, pool); err != nil || active {
		t.Fatalf("dry run activated bookkeeping: active=%v; err=%v", active, err)
	}
	for _, mode := range []string{"apply", "apply", "verify"} {
		if err := migrateBookkeeping(ctx, pool, mode); err != nil {
			t.Fatalf("%s: %v", mode, err)
		}
	}
	active, err := openPGMappingStore(ctx, pool, V1MappingsStoreModePostgres)
	if err != nil || !active.bookkeeping {
		t.Fatalf("open migrated store: %v", err)
	}
	if _, err := openPGMappingStore(ctx, pool, V1MappingsStoreModeDual); err == nil {
		t.Fatal("dual opened a migrated database")
	}
	for _, prefix := range []string{committeeSettingsHoldKeyPrefix, formationReconcilePrefix} {
		rows, err := active.ListPrefix(ctx, prefix)
		if err != nil || len(rows) != 1 {
			t.Fatalf("list %s: %d rows, %v", prefix, len(rows), err)
		}
	}
	oldClaim, err := active.Get(ctx, claim)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := active.Update(ctx, claim, []byte(tombstoneMarker), oldClaim.Revision); err != nil {
		t.Fatal(err)
	}
	if _, err := active.Create(ctx, claim, oldClaim.Value); !errors.Is(err, ErrKeyExists) {
		t.Fatalf("tombstoned holder set stopped claiming its identity: %v", err)
	}
	if _, err := active.Update(ctx, claim, oldClaim.Value, oldClaim.Revision); !errors.Is(err, ErrRevisionMismatch) {
		t.Fatalf("stale holder revision accepted: %v", err)
	}
	if err := migrateBookkeeping(ctx, pool, "verify"); err == nil {
		t.Fatal("verification accepted diverged live state")
	}
	if err := migrateBookkeeping(ctx, pool, "cleanup"); err != nil {
		t.Fatal(err)
	}
	if err := migrateBookkeeping(ctx, pool, "cleanup"); err != nil {
		t.Fatal(err)
	}
	for key := range fixtures {
		if _, err := legacy.Get(ctx, key); !errors.Is(err, ErrKeyNotFound) {
			t.Fatalf("legacy source still present after cleanup: %v", err)
		}
	}
	if entry, err := active.Get(ctx, claim); err != nil || !isTombstonedMapping(entry.Value) {
		t.Fatalf("current claim was affected by legacy cleanup: %v", err)
	}
	for _, key := range []string{"project.sfid.p1", "meeting.uid.historical-1"} {
		if _, err := active.Get(ctx, key); err != nil {
			t.Fatalf("cleanup touched non-helper state: %v", err)
		}
	}
	if _, err := pool.Exec(ctx, `DROP TABLE sync_create_deletions`); err != nil {
		t.Fatal(err)
	}
	if _, err := openPGMappingStore(ctx, pool, V1MappingsStoreModePostgres); err == nil {
		t.Fatal("an activated database opened without its deletion fences table")
	}
	originalConfig := cfg
	cfg = &Config{}
	t.Cleanup(func() { cfg = originalConfig })
	if _, err := backfillV1MappingsToPostgres(ctx, pool, false); err == nil || !strings.Contains(err.Error(), "cannot import legacy KV") {
		t.Fatalf("legacy import did not reject activated database before DDL: %v", err)
	}
	if _, err := openPGMappingStore(ctx, pool, V1MappingsStoreModePostgres); err == nil {
		t.Fatal("rejected legacy import recreated a missing fence table")
	}
}

func TestPGBookkeepingMissingActivation(t *testing.T) {
	pool := openBookkeepingTestPool(t)
	ctx := t.Context()
	legacy := newPGMappingStore(pool)
	if _, err := legacy.Put(ctx, "create_deleted.committee.c1", []byte("1")); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"apply", "cleanup"} {
		if err := migrateBookkeeping(ctx, pool, mode); err != nil {
			t.Fatal(err)
		}
	}
	for _, statement := range []string{"DELETE FROM sync_bookkeeping_migrations", "DROP TABLE sync_bookkeeping_migrations"} {
		if _, err := pool.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
		if _, err := openPGMappingStore(ctx, pool, V1MappingsStoreModePostgres); err == nil || !strings.Contains(err.Error(), "sync_create_deletions contains rows") {
			t.Fatalf("missing activation allowed fallback to legacy rows: %v", err)
		}
	}
}

func TestPGBookkeepingMalformedSourceDiagnostic(t *testing.T) {
	pool := openBookkeepingTestPool(t)
	const key = "pending.v1_to_v2.delete.committee.sensitive-source"
	const value = "sensitive-original-value"
	revision, err := newPGMappingStore(pool).Put(t.Context(), key, []byte(value))
	if err != nil {
		t.Fatal(err)
	}
	err = migrateBookkeeping(t.Context(), pool, "dry-run")
	if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("source revision %d", revision)) ||
		strings.Contains(err.Error(), key) || strings.Contains(err.Error(), value) {
		t.Fatalf("expected source revision without key or payload, got %v", err)
	}
}

func TestPGBookkeepingConflictsAndConcurrentOwnership(t *testing.T) {
	pool := openBookkeepingTestPool(t)
	ctx := t.Context()
	legacy := newPGMappingStore(pool)
	marker := "pending.v1_to_v2.delete.project.p1"
	if _, err := legacy.Put(ctx, marker, []byte("1700000000")); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO sync_pending_operations (direction,operation,resource,source_id,written_at) VALUES ('v1_to_v2','delete','project','p1',1700000001)`); err != nil {
		t.Fatal(err)
	}
	if err := migrateBookkeeping(ctx, pool, "apply"); err == nil {
		t.Fatal("migration overwrote conflicting state")
	}
	if active, err := bookkeepingActive(ctx, pool); err == nil || active {
		t.Fatalf("conflicting destination without receipt was not rejected: active=%v; err=%v", active, err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM sync_pending_operations`); err != nil {
		t.Fatal(err)
	}
	if err := migrateBookkeeping(ctx, pool, "apply"); err != nil {
		t.Fatal(err)
	}
	active, err := openPGMappingStore(ctx, pool, V1MappingsStoreModePostgres)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := legacy.Put(ctx, marker, []byte("1700000002")); err != nil {
		t.Fatal(err)
	}
	if err := migrateBookkeeping(ctx, pool, "cleanup"); err == nil {
		t.Fatal("cleanup deleted changed legacy state")
	}
	key := "create_deleted.committee.committee-1"
	const workers = 12
	var wg sync.WaitGroup
	results := make(chan error, workers)
	start := make(chan struct{})
	for range workers {
		wg.Go(func() {
			<-start
			_, err := active.Create(ctx, key, []byte("1"))
			results <- err
		})
	}
	close(start)
	wg.Wait()
	close(results)
	winners := 0
	for err := range results {
		if err == nil {
			winners++
		} else if !errors.Is(err, ErrKeyExists) {
			t.Fatal(err)
		}
	}
	if winners != 1 {
		t.Fatalf("insert-only delete fence had %d owners, want 1", winners)
	}
	before, err := active.Get(ctx, marker)
	if err != nil {
		t.Fatal(err)
	}
	if err := active.Delete(ctx, marker); err != nil {
		t.Fatal(err)
	}
	if _, err := active.Put(ctx, marker, []byte("1700000003")); err != nil {
		t.Fatal(err)
	}
	if _, err := active.Update(ctx, marker, before.Value, before.Revision); !errors.Is(err, ErrRevisionMismatch) {
		t.Fatalf("stale CAS accepted after delete/recreate: %v", err)
	}
	current, err := active.Get(ctx, marker)
	if err != nil {
		t.Fatal(err)
	}
	results = make(chan error, workers)
	start = make(chan struct{})
	for range workers {
		wg.Go(func() {
			<-start
			_, err := active.Update(ctx, marker, []byte("1700000004"), current.Revision)
			results <- err
		})
	}
	close(start)
	wg.Wait()
	close(results)
	winners = 0
	for err := range results {
		if err == nil {
			winners++
		} else if !errors.Is(err, ErrRevisionMismatch) {
			t.Fatal(err)
		}
	}
	if winners != 1 {
		t.Fatalf("CAS accepted %d writes against one revision, want 1", winners)
	}
}
