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
	"time"

	"github.com/uptrace/bun"
	"github.com/uptrace/bun/dialect/pgdialect"
)

// Exercise the real Bun query/scan path without a live database or an extra
// mocking dependency. The connector returns synthetic DISTINCT contact rows.
type staffContactTestConnector struct {
	query func(context.Context, string) (driver.Rows, error)
}

func (c *staffContactTestConnector) Connect(context.Context) (driver.Conn, error) {
	return &staffContactTestConn{connector: c}, nil
}
func (c *staffContactTestConnector) Driver() driver.Driver { return staffContactTestDriver{} }

type staffContactTestDriver struct{}

func (staffContactTestDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("use connector")
}

type staffContactTestConn struct{ connector *staffContactTestConnector }

func (*staffContactTestConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("unexpected prepared statement")
}
func (*staffContactTestConn) Close() error { return nil }
func (*staffContactTestConn) Begin() (driver.Tx, error) {
	return nil, errors.New("unexpected transaction")
}
func (c *staffContactTestConn) QueryContext(ctx context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	return c.connector.query(ctx, query)
}

type staffContactTestRows struct{ contacts []string }

func (*staffContactTestRows) Columns() []string { return []string{"sfid"} }
func (*staffContactTestRows) Close() error      { return nil }
func (r *staffContactTestRows) Next(values []driver.Value) error {
	if len(r.contacts) == 0 {
		return io.EOF
	}
	values[0] = r.contacts[0]
	r.contacts = r.contacts[1:]
	return nil
}

// TestDBEmailHeldByAnyRow checks the row check that guards a committee member
// POST without MemberID (lfx-self-serve-ops#1937). It must match v1's own
// email resolution, which ignores every row and contact state, so the query
// carries no liveness or verification filter. A miss authorizes that POST, so
// the rows are read only after a primary check on the same read-only
// transaction; a standby or a failed check is an error.
func TestDBEmailHeldByAnyRow(t *testing.T) {
	queryFailure := errors.New("synthetic database failure")
	for _, tc := range []struct {
		name      string
		contacts  []string
		standby   bool
		checkErr  error
		queryErr  error
		want      bool
		wantErr   error
		wantCalls int
	}{
		{name: "no row", wantCalls: 2},
		{name: "a row of any state", contacts: []string{"003SYNTHETIC000001"}, want: true, wantCalls: 2},
		{name: "standby", standby: true, wantCalls: 1},
		{name: "primary check error", checkErr: queryFailure, wantErr: queryFailure, wantCalls: 1},
		{name: "database error", queryErr: queryFailure, wantErr: queryFailure, wantCalls: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			connector := &primaryEmailTestConnector{t: t}
			connector.staffContactTestConnector = &staffContactTestConnector{query: func(ctx context.Context, query string) (driver.Rows, error) {
				calls++
				if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > v1DBQueryTimeout {
					t.Error("row check has no bounded deadline")
				}
				if calls == 1 {
					if !strings.Contains(query, "pg_is_in_recovery()") {
						t.Fatalf("first query is not the primary check: %s", query)
					}
					if tc.checkErr != nil {
						return nil, tc.checkErr
					}
					return &primaryEmailTestRows{column: "pg_is_in_recovery", values: []driver.Value{tc.standby}}, nil
				}
				for _, fragment := range []string{"ae.leadorcontactid", "JOIN salesforce.merged_user AS mu ON mu.sfid = ae.leadorcontactid", "LOWER(ae.alternate_email_address__c) = 'shared@example.invalid'", "LIMIT 1"} {
					if !strings.Contains(query, fragment) {
						t.Errorf("query lacks %q: %s", fragment, query)
					}
				}
				for _, fragment := range []string{"isdeleted", "active__c", "email_verified__c", "primary_email__c", ".old"} {
					if strings.Contains(query, fragment) {
						t.Errorf("query filters on %q, which v1 does not: %s", fragment, query)
					}
				}
				return &staffContactTestRows{contacts: append([]string(nil), tc.contacts...)}, tc.queryErr
			}}
			original := v1DB
			v1DB = bun.NewDB(sql.OpenDB(connector), pgdialect.New())
			t.Cleanup(func() {
				_ = v1DB.Close()
				v1DB = original
			})
			got, err := dbEmailHeldByAnyRow(t.Context(), " SHARED@EXAMPLE.INVALID ")
			wantFailure := tc.wantErr != nil || tc.standby
			if got != tc.want || (err != nil) != wantFailure || (tc.wantErr != nil && !errors.Is(err, tc.wantErr)) || calls != tc.wantCalls {
				t.Fatalf("dbEmailHeldByAnyRow = %v, %v; want %v, failure %v; query calls=%d, want %d", got, err, tc.want, wantFailure, calls, tc.wantCalls)
			}
			if wantFailure && !connector.rolledBack {
				t.Fatal("failed row check not rolled back")
			}
			if !wantFailure && !connector.committed {
				t.Fatal("row check transaction not committed")
			}
			if got, err := dbEmailHeldByAnyRow(t.Context(), " \t "); got || err != nil || calls != tc.wantCalls {
				t.Fatal("blank address should not query the database")
			}
		})
	}
}

func TestDBResolveUniqueV1Contact(t *testing.T) {
	queryFailure := errors.New("synthetic database failure")
	for _, lookup := range []struct {
		name     string
		resolve  func(context.Context, string) (string, error)
		input    string
		expected []string
		// forbidden fragments must not appear in the query.
		forbidden []string
	}{
		{
			name: "username", resolve: dbResolveUniqueStaffSFIDByUsername, input: " SYNTHETIC-STAFF ",
			expected: []string{"DISTINCT mu.sfid", "LOWER(mu.username__c) = 'synthetic-staff'", "mu.isdeleted IS NOT TRUE", "mu.sfid IS NOT NULL"},
		},
		{
			// An unverified, non-primary row must never resolve an address,
			// and a shared address must not be settled by row order
			// (lfx-self-serve-ops#1937).
			name: "email", resolve: dbResolveUserSFIDByEmail, input: " SHARED@EXAMPLE.INVALID ",
			expected:  []string{"DISTINCT ae.leadorcontactid", "LOWER(ae.alternate_email_address__c) = 'shared@example.invalid'", "ae.isdeleted IS NOT TRUE", "ae.active__c IS TRUE", "NOT LIKE '%.old'", "mu.isdeleted IS NOT TRUE", "ae.leadorcontactid IS NOT NULL", "JOIN salesforce.merged_user", "(ae.email_verified__c IS TRUE OR ae.primary_email__c IS TRUE)"},
			forbidden: []string{"ORDER BY"},
		},
	} {
		t.Run(lookup.name, func(t *testing.T) {
			for _, tc := range []struct {
				name     string
				contacts []string
				queryErr error
				want     string
				wantErr  error
			}{
				{name: "no live match"},
				{name: "one distinct owner", contacts: []string{"003SYNTHETIC000001"}, want: "003SYNTHETIC000001"},
				{name: "two distinct owners", contacts: []string{"003SYNTHETIC000001", "003SYNTHETIC000002"}, wantErr: errAmbiguousV1Contact},
				{name: "database error", queryErr: queryFailure, wantErr: queryFailure},
			} {
				t.Run(tc.name, func(t *testing.T) {
					calls := 0
					connector := &staffContactTestConnector{query: func(ctx context.Context, query string) (driver.Rows, error) {
						calls++
						if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > v1DBQueryTimeout {
							t.Error("contact query has no bounded deadline")
						}
						for _, fragment := range append(append([]string(nil), lookup.expected...), "LIMIT 2") {
							if !strings.Contains(query, fragment) {
								t.Errorf("query lacks %q: %s", fragment, query)
							}
						}
						for _, fragment := range lookup.forbidden {
							if strings.Contains(query, fragment) {
								t.Errorf("query has %q: %s", fragment, query)
							}
						}
						return &staffContactTestRows{contacts: append([]string(nil), tc.contacts...)}, tc.queryErr
					}}
					original := v1DB
					v1DB = bun.NewDB(sql.OpenDB(connector), pgdialect.New())
					t.Cleanup(func() {
						_ = v1DB.Close()
						v1DB = original
					})
					got, err := lookup.resolve(t.Context(), lookup.input)
					if got != tc.want || !errors.Is(err, tc.wantErr) || calls != 1 {
						t.Fatalf("resolve = %q, %v; want %q, %v; query calls=%d", got, err, tc.want, tc.wantErr, calls)
					}
					if got, err := lookup.resolve(t.Context(), " \t "); got != "" || err != nil || calls != 1 {
						t.Fatal("blank identifier should not query the database")
					}
				})
			}
		})
	}
}
