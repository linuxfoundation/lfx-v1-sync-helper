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

// Exercise the real Bun query/scan path of dbGetMeetingEmailForUser without a
// live database or an extra mocking dependency. The connector returns
// synthetic single-column address rows; a nil value is a SQL NULL.
type meetingEmailTestConnector struct {
	query func(context.Context, string, []driver.NamedValue) (driver.Rows, error)
}

func (c *meetingEmailTestConnector) Connect(context.Context) (driver.Conn, error) {
	return &meetingEmailTestConn{connector: c}, nil
}
func (c *meetingEmailTestConnector) Driver() driver.Driver { return meetingEmailTestDriver{} }

type meetingEmailTestDriver struct{}

func (meetingEmailTestDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("use connector")
}

type meetingEmailTestConn struct{ connector *meetingEmailTestConnector }

func (*meetingEmailTestConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("unexpected prepared statement")
}
func (*meetingEmailTestConn) Close() error { return nil }
func (*meetingEmailTestConn) Begin() (driver.Tx, error) {
	return nil, errors.New("unexpected transaction")
}
func (c *meetingEmailTestConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	return c.connector.query(ctx, query, args)
}

type meetingEmailTestRows struct{ addresses []driver.Value }

func (*meetingEmailTestRows) Columns() []string { return []string{"alternate_email_address__c"} }
func (*meetingEmailTestRows) Close() error      { return nil }
func (r *meetingEmailTestRows) Next(values []driver.Value) error {
	if len(r.addresses) == 0 {
		return io.EOF
	}
	values[0] = r.addresses[0]
	r.addresses = r.addresses[1:]
	return nil
}

func TestDBGetMeetingEmailForUser(t *testing.T) {
	const userSfid = "003SYNTHETIC000001"
	queryFailure := errors.New("synthetic database failure")
	for _, tc := range []struct {
		name      string
		addresses []driver.Value
		queryErr  error
		want      string
		wantErr   error
	}{
		{name: "no row"},
		{name: "SQL NULL", addresses: []driver.Value{nil}},
		{name: "blank", addresses: []driver.Value{"   "}},
		{name: "an address", addresses: []driver.Value{" Person@Example.org "}, want: "Person@Example.org"},
		{name: "a database failure", queryErr: queryFailure, wantErr: queryFailure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			connector := &meetingEmailTestConnector{query: func(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
				calls++
				if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > v1DBQueryTimeout {
					t.Error("meeting email query has no bounded deadline")
				}
				// Bun interpolates the user ID into the statement, so it must
				// not also travel as a bound argument.
				if len(args) != 0 {
					t.Errorf("query has %d bound arguments, want none: %v", len(args), args)
				}
				// Compare with white space collapsed, so line breaks in the
				// statement do not matter.
				statement := strings.Join(strings.Fields(query), " ")
				for _, fragment := range []string{
					"SELECT ae.alternate_email_address__c",
					"FROM platform.user_email_preference AS uep",
					"JOIN salesforce.alternate_email__c AS ae ON ae.sfid = uep.emailid",
					"WHERE uep.userid = '" + userSfid + "' AND LOWER(uep.type) = 'meeting'",
					"ORDER BY uep.createddate DESC, uep.id DESC",
					"LIMIT 1",
				} {
					if !strings.Contains(statement, fragment) {
						t.Errorf("query lacks %q: %s", fragment, statement)
					}
				}
				// No liveness filter: the reply is what the v1 user service
				// returns, so the address may be inactive.
				for _, fragment := range []string{"isdeleted", "active__c", ".old"} {
					if strings.Contains(statement, fragment) {
						t.Errorf("query must not contain %q: %s", fragment, statement)
					}
				}
				if tc.queryErr != nil {
					return nil, tc.queryErr
				}
				return &meetingEmailTestRows{addresses: append([]driver.Value(nil), tc.addresses...)}, nil
			}}
			original := v1DB
			v1DB = bun.NewDB(sql.OpenDB(connector), pgdialect.New())
			t.Cleanup(func() {
				_ = v1DB.Close()
				v1DB = original
			})
			got, err := dbGetMeetingEmailForUser(t.Context(), userSfid)
			if calls != 1 {
				t.Fatalf("query calls = %d, want 1", calls)
			}
			if got != tc.want {
				t.Errorf("address = %q, want %q", got, tc.want)
			}
			if tc.wantErr == nil {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("error = %v, want one wrapping %v", err, tc.wantErr)
			}
			if !strings.HasPrefix(err.Error(), "failed to query user_email_preference") {
				t.Errorf("error text = %q, want the prefix %q", err.Error(), "failed to query user_email_preference")
			}
		})
	}
}
