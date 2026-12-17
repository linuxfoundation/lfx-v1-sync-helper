// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/linuxfoundation/lfx-v1-sync-helper/internal/schema"
)

var bookkeepingSourceNamespaces = []string{
	"create_attempt", "create_scope", "create_deleted", "cleanup_attempt", "pending",
	"backfill", "formation-lead-reconcile", "committee_review_reconcile", "committee_review_write", "workspace",
	"v1_org", "v1_org_lock",
}

func bookkeepingSourceNamespace(key string) bool {
	namespace, _, _ := strings.Cut(key, ".")
	for _, candidate := range bookkeepingSourceNamespaces {
		if candidate == namespace {
			return true
		}
	}
	return false
}

func retiredBookkeepingKey(key string) bool {
	namespace, _, _ := strings.Cut(key, ".")
	if namespace == "v1_org" || namespace == "v1_org_lock" {
		return true
	}
	switch key {
	case "backfill.alternate-emails.cursor", "backfill.profiles.cursor", "backfill.profiles.cursor.v2":
		return true
	default:
		return false
	}
}

const bookkeepingMigrationTimeout = 30 * time.Minute

func runBookkeepingMigration(mode string) error {
	cfg := LoadMinimalConfig()
	if cfg.V1MappingsStoreMode != V1MappingsStoreModePostgres {
		return errors.New("bookkeeping migration requires V1_MAPPINGS_STORE_MODE=postgres")
	}
	signalCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(signalCtx, bookkeepingMigrationTimeout)
	defer cancel()
	pool, err := initPGPool(ctx, cfg)
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := checkV1MappingsTableExists(ctx, pool); err != nil {
		return err
	}
	if mode == "apply" {
		store, err := openPGMappingStore(ctx, pool, cfg.V1MappingsStoreMode)
		if err != nil {
			return err
		}
		if !store.bookkeeping {
			if err := schema.Apply(ctx, pool); err != nil {
				return err
			}
		}
	}
	return migrateBookkeeping(ctx, pool, mode)
}

type bookkeepingSource struct {
	key, value string
	version    int64
	tombstoned bool
}

func migrateBookkeeping(ctx context.Context, pool *pgxpool.Pool, mode string) error {
	options := pgx.TxOptions{AccessMode: pgx.ReadOnly, IsoLevel: pgx.RepeatableRead}
	if mode == "apply" || mode == "cleanup" {
		options = pgx.TxOptions{}
	}
	tx, err := pool.BeginTx(ctx, options)
	if err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), defaultPGMappingStoreTimeout)
		defer cancel()
		_ = tx.Rollback(cleanup)
	}()
	var replica bool
	if err := tx.QueryRow(ctx, `SELECT pg_is_in_recovery()`).Scan(&replica); err != nil {
		return err
	}
	if replica {
		return errors.New("bookkeeping migration requires the Postgres primary")
	}
	if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout = '10s'; SET LOCAL statement_timeout = '5min'`); err != nil {
		return err
	}
	if mode == "apply" || mode == "cleanup" {
		// Serializes operators and excludes legacy SQL writers for the
		// transaction. Operators still must stop old workers and drain API
		// requests: a DB table lock cannot fence a previously dispatched POST.
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, v1MappingsBackfillLockKey); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `LOCK TABLE v1_mappings IN SHARE ROW EXCLUSIVE MODE`); err != nil {
			return err
		}
	}
	active, err := bookkeepingActive(ctx, tx)
	if err != nil {
		return err
	}
	if mode == "cleanup" {
		if !active {
			return errors.New("bookkeeping cutover has not been applied")
		}
		if err := checkBookkeepingTables(ctx, tx); err != nil {
			return err
		}
		removed, err := cleanupBookkeepingSources(ctx, tx)
		if err != nil {
			return err
		}
		if err := tx.Commit(ctx); err != nil {
			return err
		}
		logger.InfoContext(ctx, "bookkeeping cleanup complete", "removed", removed)
		return nil
	}
	if mode == "verify" && !active {
		return errors.New("bookkeeping cutover has not been applied")
	}
	apply := mode == "apply" && !active
	compare := mode == "verify" || mode == "apply"
	if compare && active {
		var cleaned bool
		if err := tx.QueryRow(ctx, `SELECT cleaned_at IS NOT NULL FROM sync_bookkeeping_migrations WHERE name = $1`, bookkeepingMigrationName).Scan(&cleaned); err != nil {
			return err
		}
		if cleaned {
			return errors.New("legacy bookkeeping was already cleaned up; no source remains to verify")
		}
	}

	counts := map[string]int{}
	var copied, retired int
	err = visitBookkeepingSources(ctx, tx, func(source bookkeepingSource) error {
		if retiredBookkeepingKey(source.key) {
			retired++
			if apply {
				return recordBookkeepingSource(ctx, tx, source)
			}
			return nil
		}
		record, known, err := bookkeepingRecordForKey(source.key)
		if !known && err == nil {
			namespace, _, _ := strings.Cut(source.key, ".")
			counts["unclassified:"+namespace]++
			return nil
		}
		if err != nil {
			return err
		}
		value := []byte(source.value)
		if source.tombstoned {
			value = []byte(tombstoneMarker)
		}
		expected, err := record.row(value)
		if err != nil {
			return err
		}
		counts[record.family.table]++
		if !compare {
			return nil
		}
		if apply {
			if _, err := record.write(ctx, tx, bookkeepingCreate, value, 0); err != nil && !errors.Is(err, ErrKeyExists) {
				return err
			}
			if err := recordBookkeepingSource(ctx, tx, source); err != nil {
				return err
			}
		}
		entry, err := record.get(ctx, tx)
		if err != nil {
			return err
		}
		actual, err := record.row(entry.Value)
		if err != nil || !bytes.Equal(expected, actual) {
			return fmt.Errorf("destination disagrees with source in %s", record.family.table)
		}
		copied++
		return nil
	})
	if err != nil {
		return err
	}
	logger.InfoContext(ctx, "bookkeeping source inventory", "mode", mode, "families", counts, "compared", copied, "retired_cleanup_only", retired)
	for name := range counts {
		if strings.HasPrefix(name, "unclassified:") {
			return errors.New("unclassified helper namespace entries require review")
		}
	}
	if compare {
		if err := verifyBookkeepingCounts(ctx, tx, counts, copied+retired); err != nil {
			return err
		}
	}
	if apply {
		if _, err := tx.Exec(ctx, `INSERT INTO sync_bookkeeping_migrations (name) VALUES ($1)`, bookkeepingMigrationName); err != nil {
			return err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	logger.InfoContext(ctx, "bookkeeping migration complete", "mode", mode, "active", active || apply)
	return nil
}

func recordBookkeepingSource(ctx context.Context, tx pgx.Tx, source bookkeepingSource) error {
	if _, err := tx.Exec(ctx, `INSERT INTO sync_bookkeeping_sources (mapping_key, source_revision) VALUES ($1,$2) ON CONFLICT DO NOTHING`, source.key, source.version); err != nil {
		return bookkeepingDBError("sync_bookkeeping_sources", "record migration source", err)
	}
	return nil
}

// Bound memory independently of the number of source rows. The cursor and
// per-batch writes share a transaction; drain each FETCH before issuing SQL.
func visitBookkeepingSources(ctx context.Context, tx pgx.Tx, visit func(bookkeepingSource) error) error {
	names := "'" + strings.Join(bookkeepingSourceNamespaces, "','") + "'"
	if _, err := tx.Exec(ctx, `DECLARE bookkeeping_sources CURSOR FOR
		SELECT mapping_key, mapping_value, version, tombstoned FROM v1_mappings
		WHERE split_part(mapping_key, '.', 1) IN (`+names+`)`); err != nil {
		return err
	}
	for {
		rows, err := tx.Query(ctx, `FETCH 256 FROM bookkeeping_sources`)
		if err != nil {
			return err
		}
		batch, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (bookkeepingSource, error) {
			var source bookkeepingSource
			err := row.Scan(&source.key, &source.value, &source.version, &source.tombstoned)
			return source, err
		})
		if err != nil || len(batch) == 0 {
			return err
		}
		for _, source := range batch {
			if err := visit(source); err != nil {
				return fmt.Errorf("source revision %d: %w", source.version, err)
			}
		}
	}
}

func verifyBookkeepingCounts(ctx context.Context, tx pgx.Tx, counts map[string]int, copied int) error {
	for _, family := range bookkeepingFamilies {
		var count int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM `+family.table).Scan(&count); err != nil {
			return err
		}
		if count != counts[family.table] {
			return fmt.Errorf("%s destination count %d differs from source count %d", family.table, count, counts[family.table])
		}
	}
	var receipts, unchanged int
	if err := tx.QueryRow(ctx, `SELECT count(*), count(m.version) FROM sync_bookkeeping_sources AS s
		LEFT JOIN v1_mappings AS m ON m.mapping_key = s.mapping_key AND m.version = s.source_revision`).Scan(&receipts, &unchanged); err != nil {
		return err
	}
	if receipts != copied || unchanged != copied {
		return errors.New("bookkeeping source revisions do not match the migration receipt")
	}
	return nil
}

func cleanupBookkeepingSources(ctx context.Context, tx pgx.Tx) (int64, error) {
	var cleaned bool
	if err := tx.QueryRow(ctx, `SELECT cleaned_at IS NOT NULL FROM sync_bookkeeping_migrations WHERE name = $1`, bookkeepingMigrationName).Scan(&cleaned); err != nil {
		return 0, err
	}
	// Detect old writers before deleting anything, including a new legacy key
	// absent from the receipt. The source is frozen by the caller's table lock.
	var drift bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM v1_mappings AS m
		WHERE split_part(m.mapping_key, '.', 1) = ANY($1)
		AND NOT EXISTS (SELECT 1 FROM sync_bookkeeping_sources AS s
		WHERE s.mapping_key = m.mapping_key AND s.source_revision = m.version))`, bookkeepingSourceNamespaces).Scan(&drift); err != nil {
		return 0, err
	}
	if drift {
		return 0, errors.New("legacy bookkeeping changed after migration; cleanup refused")
	}
	if cleaned {
		return 0, nil
	}
	var expected int64
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM sync_bookkeeping_sources`).Scan(&expected); err != nil {
		return 0, err
	}
	result, err := tx.Exec(ctx, `DELETE FROM v1_mappings AS m USING sync_bookkeeping_sources AS s
		WHERE m.mapping_key = s.mapping_key AND m.version = s.source_revision`)
	if err != nil {
		return 0, err
	}
	if result.RowsAffected() != expected {
		return 0, errors.New("legacy bookkeeping receipt no longer matches the source; cleanup refused")
	}
	if _, err := tx.Exec(ctx, `DELETE FROM sync_bookkeeping_sources`); err != nil {
		return 0, err
	}
	_, err = tx.Exec(ctx, `UPDATE sync_bookkeeping_migrations SET cleaned_at = now() WHERE name = $1`, bookkeepingMigrationName)
	return result.RowsAffected(), err
}
