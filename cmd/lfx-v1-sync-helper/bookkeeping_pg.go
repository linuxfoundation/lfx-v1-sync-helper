// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type bookkeepingDB interface {
	QueryRow(context.Context, string, ...any) pgx.Row
	Query(context.Context, string, ...any) (pgx.Rows, error)
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

const bookkeepingMigrationName = "helper-bookkeeping-v1"

func bookkeepingActive(ctx context.Context, db bookkeepingDB) (bool, error) {
	var exists bool
	if err := db.QueryRow(ctx, `SELECT to_regclass('sync_bookkeeping_migrations') IS NOT NULL`).Scan(&exists); err != nil {
		return false, err
	}
	if exists {
		var active bool
		err := db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM sync_bookkeeping_migrations WHERE name = $1)`, bookkeepingMigrationName).Scan(&active)
		if err != nil || active {
			return active, err
		}
	}
	// An empty schema is normal before cutover. Retained destination rows or
	// source receipts without activation indicate an inconsistent restore;
	// falling back to the legacy table could hide live fences.
	var present []string
	if err := db.QueryRow(ctx, `SELECT ARRAY(SELECT name FROM unnest($1::text[]) AS names(name) WHERE to_regclass(name) IS NOT NULL)`, bookkeepingTables()).Scan(&present); err != nil {
		return false, err
	}
	for _, table := range present {
		var hasRows bool
		query := `SELECT EXISTS (SELECT 1 FROM ` + pgx.Identifier{table}.Sanitize() + `)`
		if err := db.QueryRow(ctx, query).Scan(&hasRows); err != nil {
			return false, bookkeepingDBError(table, "check for retained rows", err)
		}
		if hasRows {
			return false, fmt.Errorf("bookkeeping activation receipt is missing but %s contains rows", table)
		}
	}
	return false, nil
}

func bookkeepingTables() []string {
	tables := make([]string, 0, len(bookkeepingFamilies)+1)
	tables = append(tables, "sync_bookkeeping_sources")
	for _, family := range bookkeepingFamilies {
		tables = append(tables, family.table)
	}
	return tables
}

func checkBookkeepingTables(ctx context.Context, db bookkeepingDB) error {
	var missing []string
	err := db.QueryRow(ctx, `SELECT ARRAY(SELECT name FROM unnest($1::text[]) AS names(name) WHERE to_regclass(name) IS NULL)`, bookkeepingTables()).Scan(&missing)
	if err != nil {
		return fmt.Errorf("check activated bookkeeping tables: %w", err)
	}
	if len(missing) != 0 {
		return fmt.Errorf("activated bookkeeping tables are missing: %s", strings.Join(missing, ", "))
	}
	return nil
}

// Postgres can include payload fields in server errors (e.g. constraint
// diagnostics). Keep the family and SQLSTATE available without leaking values.
func bookkeepingDBError(family, operation string, err error) error {
	var dbErr *pgconn.PgError
	if errors.As(err, &dbErr) {
		return fmt.Errorf("%s %s: PostgreSQL %s", family, operation, dbErr.Code)
	}
	return fmt.Errorf("%s %s: %w", family, operation, err)
}

func (r bookkeepingRecord) pointArgs() (string, []any) {
	cols := strings.Split(r.family.keys, ",")
	conditions := make([]string, len(cols))
	args := make([]any, len(cols))
	for i, col := range cols {
		conditions[i] = col + " = $" + strconv.Itoa(i+1)
		args[i] = r.identity[i]
	}
	return strings.Join(conditions, " AND "), args
}

func (family bookkeepingFamily) payloadSQL() string {
	return `jsonb_strip_nulls(to_jsonb(stored) - ARRAY['revision','` + strings.ReplaceAll(family.keys, ",", "','") + `'])`
}

func (r bookkeepingRecord) get(ctx context.Context, db bookkeepingDB) (MappingEntry, error) {
	where, args := r.pointArgs()
	var revision uint64
	var payload []byte
	err := db.QueryRow(ctx, `SELECT revision, `+r.family.payloadSQL()+` FROM `+r.family.table+` AS stored WHERE `+where, args...).Scan(&revision, &payload)
	if errors.Is(err, pgx.ErrNoRows) {
		return MappingEntry{}, ErrKeyNotFound
	}
	if err != nil {
		return MappingEntry{}, bookkeepingDBError(r.family.table, "read", err)
	}
	value, err := r.family.legacyValue(payload)
	return MappingEntry{Revision: revision, Value: value}, err
}

func (r bookkeepingRecord) delete(ctx context.Context, db bookkeepingDB) error {
	where, args := r.pointArgs()
	if _, err := db.Exec(ctx, `DELETE FROM `+r.family.table+` WHERE `+where, args...); err != nil {
		return bookkeepingDBError(r.family.table, "delete", err)
	}
	return nil
}

type bookkeepingWrite int

const (
	bookkeepingCreate bookkeepingWrite = iota
	bookkeepingPut
	bookkeepingUpdate
)

const nextBookkeepingRevision = `nextval('v1_mappings_version_seq')`

func (r bookkeepingRecord) write(ctx context.Context, db bookkeepingDB, mode bookkeepingWrite, value []byte, expected uint64) (uint64, error) {
	row, err := r.row(value)
	if err != nil {
		return 0, err
	}
	args := []any{row}
	var query string
	if mode == bookkeepingUpdate {
		args = append(args, expected)
		var match []string
		for _, key := range strings.Split(r.family.keys, ",") {
			match = append(match, "stored."+key+" = incoming."+key)
		}
		query = `UPDATE ` + r.family.table + ` AS stored SET ` + r.family.assignments("incoming") +
			` FROM jsonb_populate_record(NULL::` + r.family.table + `,$1::jsonb) AS incoming WHERE ` +
			strings.Join(match, " AND ") + ` AND stored.revision = $2 RETURNING stored.revision`
	} else {
		columns := r.family.keys
		if r.family.fields != "" {
			columns += "," + r.family.fields
		}
		query = `INSERT INTO ` + r.family.table + ` (` + columns + `) SELECT ` + columns +
			` FROM jsonb_populate_record(NULL::` + r.family.table + `,$1::jsonb) ON CONFLICT (` + r.family.keys + `) DO NOTHING`
		if mode == bookkeepingPut {
			query = strings.TrimSuffix(query, "NOTHING") + `UPDATE SET ` + r.family.assignments("excluded")
		}
		query += ` RETURNING revision`
	}
	var revision uint64
	err = db.QueryRow(ctx, query, args...).Scan(&revision)
	if errors.Is(err, pgx.ErrNoRows) {
		if mode == bookkeepingUpdate {
			return 0, ErrRevisionMismatch
		}
		return 0, ErrKeyExists
	}
	if err != nil {
		return 0, bookkeepingDBError(r.family.table, "write", err)
	}
	return revision, nil
}

func (family bookkeepingFamily) assignments(source string) string {
	parts := []string{"revision = " + nextBookkeepingRevision}
	if family.fields != "" {
		for _, field := range strings.Split(family.fields, ",") {
			parts = append(parts, field+" = "+source+"."+field)
		}
	}
	return strings.Join(parts, ", ")
}

func (family bookkeepingFamily) list(ctx context.Context, db bookkeepingDB) (map[string][]byte, error) {
	rows, err := db.Query(ctx, `SELECT `+family.keys+`, `+family.payloadSQL()+` FROM `+family.table+` AS stored`)
	if err != nil {
		return nil, bookkeepingDBError(family.table, "list", err)
	}
	defer rows.Close()
	result := map[string][]byte{}
	for rows.Next() {
		var identity string
		var payload []byte
		if err := rows.Scan(&identity, &payload); err != nil {
			return nil, bookkeepingDBError(family.table, "list", err)
		}
		value, err := family.legacyValue(payload)
		if err != nil {
			return nil, err
		}
		result[family.prefix+identity] = value
	}
	if err := rows.Err(); err != nil {
		return nil, bookkeepingDBError(family.table, "list", err)
	}
	return result, nil
}
