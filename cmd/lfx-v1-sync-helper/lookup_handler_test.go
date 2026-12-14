// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/uptrace/bun"
	"github.com/uptrace/bun/dialect/pgdialect"
)

func TestLookupHandlerMappingStates(t *testing.T) {
	// Exercise the real request/reply envelope, including the legacy plain-ID
	// and empty responses. Tests are serial because the handler uses globals.
	nc, err := nats.Connect(startCommitteeEventsTestBroker(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	if _, err := nc.QueueSubscribe(lookupSubject, natsQueue, lookupHandler); err != nil {
		t.Fatal(err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatal(err)
	}

	for _, tt := range []struct {
		name   string
		key    string
		value  *string
		getErr error
		want   string
	}{
		{name: "live project", key: "project.sfid.project-1", value: new("00000000-0000-4000-8000-0000000000a1"), want: "00000000-0000-4000-8000-0000000000a1"},
		{name: "compound committee", key: "committee.uid.committee-1", value: new("project-1:committee-1"), want: "project-1:committee-1"},
		{name: "missing", key: "committee.sfid.absent", want: ""},
		{name: "wrapped missing", key: "committee.sfid.absent", getErr: fmt.Errorf("lookup: %w", ErrKeyNotFound), want: ""},
		{name: "tombstoned", key: "committee.sfid.deleted", value: new(tombstoneMarker), want: "error: mapping_tombstoned"},
		{name: "reverse tombstoned", key: "committee.uid.deleted", value: new(tombstoneMarker), want: "error: mapping_tombstoned"},
		{name: "store failure", key: "committee.sfid.unavailable", getErr: errors.New("store unavailable"), want: "error: store unavailable"},
		{name: "store deadline", key: "committee.sfid.unavailable", getErr: context.DeadlineExceeded, want: "error: context deadline exceeded"},
		{name: "store canceled", key: "committee.sfid.unavailable", getErr: context.Canceled, want: "error: context canceled"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			store := setupPendingMarkerTest(t)
			if tt.value != nil {
				if _, err := store.Put(t.Context(), tt.key, []byte(*tt.value)); err != nil {
					t.Fatal(err)
				}
			}
			store.nextGetErr = tt.getErr
			putsBefore := store.putCalls
			msg, err := nc.Request(lookupSubject, []byte(tt.key), 5*time.Second)
			if err != nil {
				t.Fatal(err)
			}
			if got := string(msg.Data); got != tt.want {
				t.Fatalf("reply = %q, want %q", got, tt.want)
			}
			if tt.want == "error: mapping_tombstoned" && !strings.HasPrefix(string(msg.Data), "error: ") {
				t.Fatal("legacy clients must recognize the tombstone reply as an error")
			}
			if store.getCalls != 1 || store.putCalls != putsBefore || store.createCalls != 0 || store.updateCalls != 0 || store.deleteCalls != 0 {
				t.Fatal("lookup must perform exactly one read and no mapping mutations")
			}
		})
	}
}

func TestLookupUserMeetingEmailByUsernameSubject(t *testing.T) {
	if got, want := lookupUserMeetingEmailByUsernameSubject, "lfx.lookup_v1_user_meeting_email.by_username"; got != want {
		t.Fatalf("lookupUserMeetingEmailByUsernameSubject = %q, want %q", got, want)
	}
}

// meetingEmailLookupSpy replaces the two database steps of the meeting-invite
// e-mail lookup and records how the handler called them. The handler runs on
// the subscription's goroutine, so the record is guarded by a mutex.
type meetingEmailLookupSpy struct {
	sfid       string
	resolveErr error
	email      string
	readErr    error

	mu            sync.Mutex
	usernames     []string
	sfids         []string
	deadlines     []time.Time
	hasNoDeadline bool
}

func (s *meetingEmailLookupSpy) record(ctx context.Context, calls *[]string, arg string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	*calls = append(*calls, arg)
	deadline, ok := ctx.Deadline()
	if !ok {
		s.hasNoDeadline = true
	}
	s.deadlines = append(s.deadlines, deadline)
}

// calls returns a copy of what the two steps received so far.
func (s *meetingEmailLookupSpy) calls() (usernames, sfids []string, deadlines []time.Time, hasNoDeadline bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.usernames...), append([]string(nil), s.sfids...),
		append([]time.Time(nil), s.deadlines...), s.hasNoDeadline
}

// install points the handler's two function variables at the spy and restores
// them when the test ends.
func (s *meetingEmailLookupSpy) install(t *testing.T) {
	t.Helper()
	origResolve, origRead := resolveUniqueUserSFIDByUsernameFn, getMeetingEmailForUserFn
	t.Cleanup(func() {
		resolveUniqueUserSFIDByUsernameFn, getMeetingEmailForUserFn = origResolve, origRead
	})
	resolveUniqueUserSFIDByUsernameFn = func(ctx context.Context, username string) (string, error) {
		s.record(ctx, &s.usernames, username)
		return s.sfid, s.resolveErr
	}
	getMeetingEmailForUserFn = func(ctx context.Context, userSfid string) (string, error) {
		s.record(ctx, &s.sfids, userSfid)
		return s.email, s.readErr
	}
}

// connectMeetingEmailLookupTest subscribes the real handler on the embedded
// broker, as main does, and returns the connection to request through.
func connectMeetingEmailLookupTest(t *testing.T) *nats.Conn {
	t.Helper()
	nc, err := nats.Connect(startCommitteeEventsTestBroker(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	if _, err := nc.QueueSubscribe(lookupUserMeetingEmailByUsernameSubject, natsQueue, userMeetingEmailByUsernameHandler); err != nil {
		t.Fatal(err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatal(err)
	}
	return nc
}

func requestMeetingEmailLookup(t *testing.T, nc *nats.Conn, payload string) string {
	t.Helper()
	msg, err := nc.Request(lookupUserMeetingEmailByUsernameSubject, []byte(payload), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return string(msg.Data)
}

func TestUserMeetingEmailByUsernameHandler(t *testing.T) {
	// Exercise the real request/reply envelope. Tests are serial because the
	// handler uses globals.
	nc := connectMeetingEmailLookupTest(t)

	for _, tt := range []struct {
		name          string
		payload       string
		sfid          string
		resolveErr    error
		email         string
		readErr       error
		want          string
		wantUsernames []string
		wantSFIDs     []string
	}{
		{
			name: "H-1 an address", payload: "jdoe", sfid: "003A", email: "person@example.org",
			want: "person@example.org", wantUsernames: []string{"jdoe"}, wantSFIDs: []string{"003A"},
		},
		{
			name: "H-2 no preference", payload: "jdoe", sfid: "003A", email: "",
			want: "", wantUsernames: []string{"jdoe"}, wantSFIDs: []string{"003A"},
		},
		{
			name: "H-3 no user", payload: "jdoe", sfid: "", email: "person@example.org",
			want: "error: user_not_found", wantUsernames: []string{"jdoe"},
		},
		{
			name: "H-4 ambiguous", payload: "jdoe",
			resolveErr: fmt.Errorf("resolve: %w", errAmbiguousProjectStaffContact), email: "person@example.org",
			want: "error: ambiguous_user", wantUsernames: []string{"jdoe"},
		},
		{
			name: "H-5 resolver fails", payload: "jdoe",
			resolveErr: errors.New("permission denied for table merged_user"), email: "person@example.org",
			want: "error: lookup_failed", wantUsernames: []string{"jdoe"},
		},
		{
			name: "H-6 reader fails", payload: "jdoe", sfid: "003A",
			readErr: errors.New("permission denied for table user_email_preference"),
			want:    "error: lookup_failed", wantUsernames: []string{"jdoe"}, wantSFIDs: []string{"003A"},
		},
		{
			name: "H-7 empty payload", payload: "", sfid: "003A", email: "person@example.org",
			want: "error: user_not_found",
		},
		{
			name: "H-7 blank payload", payload: "   ", sfid: "003A", email: "person@example.org",
			want: "error: user_not_found",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			spy := &meetingEmailLookupSpy{sfid: tt.sfid, resolveErr: tt.resolveErr, email: tt.email, readErr: tt.readErr}
			spy.install(t)

			if got := requestMeetingEmailLookup(t, nc, tt.payload); got != tt.want {
				t.Fatalf("reply = %q, want %q", got, tt.want)
			}
			usernames, sfids, _, _ := spy.calls()
			if !slices.Equal(usernames, tt.wantUsernames) {
				t.Errorf("resolver called with %q, want %q", usernames, tt.wantUsernames)
			}
			if !slices.Equal(sfids, tt.wantSFIDs) {
				t.Errorf("address reader called with %q, want %q", sfids, tt.wantSFIDs)
			}
		})
	}
}

// lockedLogBuffer lets the test read the log while the subscription's
// goroutine may still be writing to it.
type lockedLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// H-8: the handler's logs name neither the person nor the address, at any
// level, and a failure's cause is logged although it never reaches the reply.
func TestUserMeetingEmailByUsernameHandlerLogsOmitIdentity(t *testing.T) {
	nc := connectMeetingEmailLookupTest(t)

	const (
		username = "jdoe-h8"
		address  = "person-h8@example.org"
		cause    = "permission denied for table user_email_preference"
	)

	for _, tt := range []struct {
		name      string
		readErr   error
		email     string
		want      string
		wantInLog string
	}{
		{name: "H-1 an address", email: address, want: address},
		{name: "H-6 reader fails", email: address, readErr: errors.New(cause), want: "error: lookup_failed", wantInLog: cause},
	} {
		t.Run(tt.name, func(t *testing.T) {
			origLogger := logger
			t.Cleanup(func() { logger = origLogger })
			var logs lockedLogBuffer
			logger = slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))

			spy := &meetingEmailLookupSpy{sfid: "003A", email: tt.email, readErr: tt.readErr}
			spy.install(t)

			if got := requestMeetingEmailLookup(t, nc, username); got != tt.want {
				t.Fatalf("reply = %q, want %q", got, tt.want)
			}
			// A second round trip on the same subscription returns only after
			// the handler of the first has finished, so its log is complete.
			if got := requestMeetingEmailLookup(t, nc, ""); got != "error: user_not_found" {
				t.Fatalf("blank reply = %q, want %q", got, "error: user_not_found")
			}

			logged := logs.String()
			for _, secret := range []string{username, address} {
				if strings.Contains(logged, secret) {
					t.Errorf("log contains %q:\n%s", secret, logged)
				}
			}
			if tt.wantInLog != "" && !strings.Contains(logged, tt.wantInLog) {
				t.Errorf("log does not contain %q:\n%s", tt.wantInLog, logged)
			}
			if tt.wantInLog == "" && logged != "" {
				t.Errorf("a successful lookup logged:\n%s", logged)
			}
		})
	}
}

// TestUserSFIDByEmailHandler drives the lfx.lookup_v1_user_sfid.by_email
// responder through the real request/reply envelope and the real email
// resolver query (lfx-self-serve-ops#1937). The fake connector cannot evaluate
// SQL, so it checks that the query keeps only verified or primary rows and
// returns the DISTINCT contacts the database would. Zero contacts is what an
// address held only by unverified, non-primary rows yields.
func TestUserSFIDByEmailHandler(t *testing.T) {
	nc, err := nats.Connect(startCommitteeEventsTestBroker(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	if _, err := nc.QueueSubscribe(lookupUserSFIDByEmailSubject, natsQueue, userSFIDByEmailHandler); err != nil {
		t.Fatal(err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatal(err)
	}

	const email = "shared-1937@example.invalid"
	for _, tt := range []struct {
		name     string
		contacts []string
		queryErr error
		want     string
		wantWarn bool
	}{
		{name: "no verified or primary row", want: ""},
		{name: "one contact", contacts: []string{"003SYNTHETIC000001"}, want: "003SYNTHETIC000001"},
		{name: "two contacts", contacts: []string{"003SYNTHETIC000001", "003SYNTHETIC000002"}, want: "", wantWarn: true},
		{name: "query error", queryErr: errors.New("synthetic database failure"), want: "error: "},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var mu sync.Mutex
			calls := 0
			connector := &staffContactTestConnector{query: func(_ context.Context, query string) (driver.Rows, error) {
				mu.Lock()
				calls++
				mu.Unlock()
				for _, fragment := range []string{
					"(ae.email_verified__c IS TRUE OR ae.primary_email__c IS TRUE)",
					"DISTINCT ae.leadorcontactid",
					"LOWER(ae.alternate_email_address__c) = '" + email + "'",
					"LIMIT 2",
				} {
					if !strings.Contains(query, fragment) {
						t.Errorf("query lacks %q: %s", fragment, query)
					}
				}
				if tt.queryErr != nil {
					return nil, tt.queryErr
				}
				return &staffContactTestRows{contacts: append([]string(nil), tt.contacts...)}, nil
			}}
			original := v1DB
			v1DB = bun.NewDB(sql.OpenDB(connector), pgdialect.New())
			t.Cleanup(func() {
				_ = v1DB.Close()
				v1DB = original
			})
			origLogger := logger
			t.Cleanup(func() { logger = origLogger })
			var logs lockedLogBuffer
			logger = slog.New(slog.NewJSONHandler(&logs, nil))

			msg, err := nc.Request(lookupUserSFIDByEmailSubject, []byte(email), 5*time.Second)
			if err != nil {
				t.Fatal(err)
			}
			got := string(msg.Data)
			if tt.want == "error: " {
				if !strings.HasPrefix(got, "error: ") {
					t.Fatalf("reply = %q, want an \"error: \" reply", got)
				}
			} else if got != tt.want {
				t.Fatalf("reply = %q, want %q", got, tt.want)
			}
			mu.Lock()
			if calls != 1 {
				t.Errorf("query calls = %d, want 1", calls)
			}
			mu.Unlock()

			// The handler logs before it responds, so the log is complete.
			logged := logs.String()
			warned := strings.Contains(logged, "more than one live v1 contact holds the email")
			if warned != tt.wantWarn {
				t.Errorf("ambiguity WARN logged = %v, want %v:\n%s", warned, tt.wantWarn, logged)
			}
			if tt.wantWarn {
				if !strings.Contains(logged, `"level":"WARN"`) {
					t.Errorf("ambiguity log is not a WARN:\n%s", logged)
				}
				for _, secret := range append([]string{email}, tt.contacts...) {
					if strings.Contains(logged, secret) {
						t.Errorf("ambiguity log contains %q:\n%s", secret, logged)
					}
				}
			}
		})
	}
}

// H-9: the address reader's own shaping of the scanned column.
func TestMeetingEmailFromColumn(t *testing.T) {
	for _, tt := range []struct {
		name    string
		address sql.NullString
		want    string
	}{
		{name: "NULL", address: sql.NullString{}, want: ""},
		{name: "blank", address: sql.NullString{String: "  ", Valid: true}, want: ""},
		{name: "trimmed, case kept", address: sql.NullString{String: " Person@Example.org ", Valid: true}, want: "Person@Example.org"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := meetingEmailFromColumn(tt.address); got != tt.want {
				t.Errorf("meetingEmailFromColumn() = %q, want %q", got, tt.want)
			}
		})
	}
}

// H-10: both database steps share one deadline, 10 seconds from the request.
func TestUserMeetingEmailByUsernameHandlerUsesOneDeadline(t *testing.T) {
	// deliveryTolerance covers the delivery of the request to the handler
	// through the test broker, not the lookup itself.
	const deliveryTolerance = time.Second

	nc := connectMeetingEmailLookupTest(t)
	spy := &meetingEmailLookupSpy{sfid: "003A", email: "person@example.org"}
	spy.install(t)

	// The bounds are anchored before the request is made, so the time the
	// lookup and its reply take is no allowance for a longer deadline. The
	// handler sets its deadline once the request has reached it, which is
	// never before the request was sent and at most deliveryTolerance after.
	sent := time.Now()
	if got := requestMeetingEmailLookup(t, nc, "jdoe"); got != "person@example.org" {
		t.Fatalf("reply = %q, want %q", got, "person@example.org")
	}
	earliest := sent.Add(10 * time.Second)
	latest := sent.Add(10*time.Second + deliveryTolerance)

	_, _, deadlines, hasNoDeadline := spy.calls()
	if len(deadlines) != 2 {
		t.Fatalf("recorded %d contexts, want 2 (resolver and address reader)", len(deadlines))
	}
	if hasNoDeadline {
		t.Fatal("both contexts must have a deadline")
	}
	if !deadlines[0].Equal(deadlines[1]) {
		t.Errorf("resolver deadline %v != address reader deadline %v", deadlines[0], deadlines[1])
	}
	if deadlines[0].Before(earliest) {
		t.Errorf("deadline %v is less than 10s after the request sent at %v", deadlines[0], sent)
	}
	if deadlines[0].After(latest) {
		t.Errorf("deadline %v is more than 10s (plus %v for delivery) after the request sent at %v", deadlines[0], deliveryTolerance, sent)
	}
}
