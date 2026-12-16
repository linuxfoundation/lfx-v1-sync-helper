// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/uptrace/bun"
	"github.com/uptrace/bun/dialect/pgdialect"
)

type primaryEmailTestConnector struct {
	*staffContactTestConnector
	t          *testing.T
	committed  bool
	rolledBack bool
}

func (c *primaryEmailTestConnector) Connect(context.Context) (driver.Conn, error) {
	return &primaryEmailTestConn{staffContactTestConn: &staffContactTestConn{connector: c.staffContactTestConnector}, owner: c}, nil
}

type primaryEmailTestConn struct {
	*staffContactTestConn
	owner *primaryEmailTestConnector
}

func (c *primaryEmailTestConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if !opts.ReadOnly {
		c.owner.t.Error("ownership transaction must be read-only")
	}
	if _, ok := ctx.Deadline(); !ok {
		c.owner.t.Error("ownership transaction must be bounded")
	}
	return primaryEmailTestTx{owner: c.owner}, nil
}

type primaryEmailTestTx struct{ owner *primaryEmailTestConnector }

func (tx primaryEmailTestTx) Commit() error   { tx.owner.committed = true; return nil }
func (tx primaryEmailTestTx) Rollback() error { tx.owner.rolledBack = true; return nil }

type primaryEmailTestRows struct {
	values []driver.Value
	column string
}

func (r *primaryEmailTestRows) Columns() []string { return []string{r.column} }
func (*primaryEmailTestRows) Close() error        { return nil }
func (r *primaryEmailTestRows) Next(values []driver.Value) error {
	if len(r.values) == 0 {
		return io.EOF
	}
	values[0], r.values = r.values[0], r.values[1:]
	return nil
}

func TestDBPrimaryAlternateEmailOwnership(t *testing.T) {
	for _, outcome := range []string{"primary", "replica", "check-error", "row-error"} {
		t.Run(outcome, func(t *testing.T) {
			calls := 0
			connector := &primaryEmailTestConnector{t: t}
			connector.staffContactTestConnector = &staffContactTestConnector{query: func(ctx context.Context, query string) (driver.Rows, error) {
				calls++
				if _, ok := ctx.Deadline(); !ok {
					t.Error("unbounded query")
				}
				if calls == 1 {
					if !strings.Contains(query, "pg_is_in_recovery()") {
						t.Fatal("missing primary check")
					}
					if outcome == "check-error" {
						return nil, errors.New("unavailable")
					}
					return &primaryEmailTestRows{column: "pg_is_in_recovery", values: []driver.Value{outcome == "replica"}}, nil
				}
				if !strings.Contains(query, "ae.leadorcontactid = 'user-id'") || !strings.Contains(query, "ae.isdeleted IS NOT TRUE") {
					t.Fatal("wrong ownership query")
				}
				if outcome == "row-error" {
					return nil, errors.New("unavailable")
				}
				return &primaryEmailTestRows{column: "sfid", values: []driver.Value{"current-row"}}, nil
			}}
			sqlDB := sql.OpenDB(connector)
			db := bun.NewDB(sqlDB, pgdialect.New())
			origDB := v1DB
			v1DB = db
			t.Cleanup(func() { v1DB = origDB; _ = db.Close() })
			rows, err := dbGetPrimaryAlternateEmailsForUser(t.Context(), "user-id")
			if (err == nil) != (outcome == "primary") {
				t.Fatalf("unexpected error: %v", err)
			}
			if outcome == "primary" {
				if len(rows) != 1 || rows[0].SFID != "current-row" || !connector.committed {
					t.Fatal("primary read not committed")
				}
			} else if !connector.rolledBack {
				t.Fatal("failed primary read not rolled back")
			}
			if (outcome == "replica" || outcome == "check-error") && calls != 1 {
				t.Fatal("read rows without primary proof")
			}
		})
	}
}
