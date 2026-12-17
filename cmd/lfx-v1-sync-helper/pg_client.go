// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/linuxfoundation/lfx-v1-sync-helper/internal/schema"
)

// pgPool is the process-wide pgxpool used by the online MappingStore
// (dual and postgres modes). Nil in kv-only mode. main.go owns the
// lifecycle: opened by initMappingStore and closed in graceful shutdown.
var pgPool *pgxpool.Pool

// initPGPool opens a pgx connection pool from the effective
// V1_MAPPINGS_DATABASE_URL (see Config.ResolveV1MappingsDatabaseURL). Callers
// own pool lifecycle; typical usage is a `defer pool.Close()` in the caller.
//
// This helper is intentionally not called from the main hot path (NATS
// watchers, request/reply handlers). It opens the pool once at start-up for
// the online store (initMappingStore), for one-shot
// jobs in dual and postgres mode (openOneShotMappingStore), for the
// postgres-mode reader of --reconcile-project-staff-file, and for
// --backfill-v1-mappings-to-postgres.
//
// Schema bootstrap is intentionally NOT run here.
// Splitting the two lets callers (--backfill-v1-mappings-to-postgres --dry-run
// in particular) open a read-only-behaving pool without executing DDL.
func initPGPool(ctx context.Context, cfg *Config) (*pgxpool.Pool, error) {
	dsn, err := cfg.ResolveV1MappingsDatabaseURL()
	if err != nil {
		return nil, err
	}

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("open pgx pool: %w", err)
	}

	return pool, nil
}

// initMappingStore constructs the online MappingStore selected by
// cfg.V1MappingsStoreMode. In kv mode no Postgres pool is opened — the
// returned store is a straight adapter over kv. In dual and postgres
// mode a pgxpool is opened and stored in the process-wide pgPool for graceful
// shutdown by main. Check an existing bookkeeping activation before applying
// the schema, so a partially restored database cannot recreate empty fences.
//
// Boot-time contract:
//   - Any mode requiring Postgres (dual, postgres) validates the DSN
//     eagerly and fails fast on any pgxpool.New / schema.Apply error.
//     The store is never returned in a half-initialised state.
//   - kv is the only mode that can run without Postgres available.
//   - kv may be nil only in postgres mode; kv and dual return an error when
//     the bucket is not open.
func initMappingStore(ctx context.Context, cfg *Config, kv jetstream.KeyValue) (MappingStore, error) {
	if kv == nil && cfg.V1MappingsStoreMode != V1MappingsStoreModePostgres {
		return nil, errors.New("v1-mappings KV bucket is not open")
	}
	var kvStore *kvMappingStore
	if kv != nil {
		kvStore = newKVMappingStore(kv)
	}
	switch cfg.V1MappingsStoreMode {
	case V1MappingsStoreModeKV:
		return kvStore, nil
	case V1MappingsStoreModePostgres, V1MappingsStoreModeDual:
		pool, err := initPGPool(ctx, cfg)
		if err != nil {
			return nil, fmt.Errorf("v1-mappings store (%s): %w", cfg.V1MappingsStoreMode, err)
		}
		pgStore, err := openPGMappingStore(ctx, pool, cfg.V1MappingsStoreMode)
		if err != nil {
			pool.Close()
			return nil, err
		}
		if err := schema.Apply(ctx, pool); err != nil {
			pool.Close()
			return nil, fmt.Errorf("v1-mappings store (%s): apply schema: %w", cfg.V1MappingsStoreMode, err)
		}
		pgPool = pool
		if cfg.V1MappingsStoreMode == V1MappingsStoreModePostgres {
			logger.InfoContext(ctx, "Postgres mapping store ready", "helper_bookkeeping_active", pgStore.bookkeeping)
			return pgStore, nil
		}
		return newDualMappingStore(pgStore, kvStore, nil), nil
	default:
		// parseV1MappingsStoreModeEnv guards against this on boot, but
		// keep the fallback defensive so an out-of-band field mutation
		// cannot silently disable dual-write.
		return nil, fmt.Errorf("invalid v1-mappings store mode %q", cfg.V1MappingsStoreMode)
	}
}

func openPGMappingStore(ctx context.Context, pool *pgxpool.Pool, mode V1MappingsStoreMode) (*pgMappingStore, error) {
	store := newPGMappingStore(pool)
	qCtx, cancel := store.withTimeout(ctx)
	defer cancel()
	active, err := bookkeepingActive(qCtx, pool)
	if err != nil {
		return nil, fmt.Errorf("check sync-helper bookkeeping activation: %w", err)
	}
	if active && mode != V1MappingsStoreModePostgres {
		return nil, errors.New("sync-helper bookkeeping has been migrated; postgres mode is required")
	}
	if active {
		if err := checkBookkeepingTables(qCtx, pool); err != nil {
			return nil, err
		}
	}
	store.bookkeeping = active
	return store, nil
}
