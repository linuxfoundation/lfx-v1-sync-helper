// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/auth0/go-auth0"
	"github.com/auth0/go-auth0/management"
)

func init() {
	if logger == nil {
		logger = slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	}
}

// mgmtError implements management.Error for test stubs.
type mgmtError struct {
	status  int
	message string
}

func (e *mgmtError) Error() string   { return e.message }
func (e *mgmtError) Status() int     { return e.status }
func (e *mgmtError) Message() string { return e.message }

// fakeAuth0Users is a test double for auth0UserAPI.
type fakeAuth0Users struct {
	// users stores users by ID for Read calls.
	users map[string]*management.User
	// usersByEmail stores users by email for ListByEmail calls.
	usersByEmail map[string][]*management.User
	// searchUsers is the result returned by Search calls (Lucene v3
	// identities.profileData.email lookup). Order doesn't matter.
	searchUsers []*management.User
	// searchErr, when non-nil, is returned by Search.
	searchErr error
	// readErr, when non-nil, is returned by Read instead of the default
	// not-found behavior.
	readErr error
	// readErrByID, when it has an entry for the requested ID, is returned by
	// Read for that ID only.
	readErrByID map[string]error
	// readCtx captures the context passed to the most recent Read call, so
	// tests can assert callers bound it with a deadline.
	readCtx context.Context

	// createErr is returned by Create. If nil and the user already exists
	// (based on email), a 409 is returned.
	createErr error
	// created tracks users passed to Create.
	created []*management.User

	// updateErr is returned by Update.
	updateErr error
	// updated tracks users passed to successful Update calls; updatedIDs holds
	// the matching target IDs.
	updated    []*management.User
	updatedIDs []string

	// linkErr is returned by Link.
	linkErr error
	// linked tracks (primaryID, provider, userID) tuples.
	linked []linkCall
	// linkResult is the identity list returned by a successful Link call.
	linkResult []management.UserIdentity

	// calls is an ordered log of Update and Link calls ("update:<id>",
	// "link:<userID>"), so tests can assert their order.
	calls []string

	// unlinkErr is returned by Unlink.
	unlinkErr error
	// unlinked tracks (primaryID, provider, userID) tuples.
	unlinked []linkCall
}

type linkCall struct {
	primaryID, provider, userID string
}

func (f *fakeAuth0Users) Read(ctx context.Context, id string, _ ...management.RequestOption) (*management.User, error) {
	f.readCtx = ctx
	if f.readErr != nil {
		return nil, f.readErr
	}
	if err, ok := f.readErrByID[id]; ok {
		return nil, err
	}
	if u, ok := f.users[id]; ok {
		return u, nil
	}
	return nil, &mgmtError{status: http.StatusNotFound, message: "user not found"}
}

func (f *fakeAuth0Users) ListByEmail(_ context.Context, email string, _ ...management.RequestOption) ([]*management.User, error) {
	return f.usersByEmail[email], nil
}

func (f *fakeAuth0Users) Search(_ context.Context, _ ...management.RequestOption) (*management.UserList, error) {
	if f.searchErr != nil {
		return nil, f.searchErr
	}
	return &management.UserList{Users: f.searchUsers}, nil
}

func (f *fakeAuth0Users) Create(_ context.Context, u *management.User, _ ...management.RequestOption) error {
	if f.createErr != nil {
		return f.createErr
	}
	// Assign a generated ID if none set.
	if u.GetID() == "" {
		u.ID = auth0.String("email|generated123")
	}
	f.created = append(f.created, u)
	return nil
}

func (f *fakeAuth0Users) Update(_ context.Context, id string, u *management.User, _ ...management.RequestOption) error {
	f.calls = append(f.calls, "update:"+id)
	if f.updateErr != nil {
		return f.updateErr
	}
	f.updated = append(f.updated, u)
	f.updatedIDs = append(f.updatedIDs, id)
	return nil
}

func (f *fakeAuth0Users) Link(_ context.Context, id string, il *management.UserIdentityLink, _ ...management.RequestOption) ([]management.UserIdentity, error) {
	f.calls = append(f.calls, "link:"+il.GetUserID())
	if f.linkErr != nil {
		return nil, f.linkErr
	}
	f.linked = append(f.linked, linkCall{primaryID: id, provider: il.GetProvider(), userID: il.GetUserID()})
	return f.linkResult, nil
}

func (f *fakeAuth0Users) Unlink(_ context.Context, id, provider, userID string, _ ...management.RequestOption) ([]management.UserIdentity, error) {
	if f.unlinkErr != nil {
		return nil, f.unlinkErr
	}
	f.unlinked = append(f.unlinked, linkCall{primaryID: id, provider: provider, userID: userID})
	return nil, nil
}

// newEmailIdentity builds a verified UserIdentity for the "email"
// provider/connection.
func newEmailIdentity(userID, email string) management.UserIdentity {
	profileData := map[string]interface{}{"email": email, "email_verified": true}
	return management.UserIdentity{
		Provider:    auth0.String("email"),
		Connection:  auth0.String("email"),
		UserID:      auth0.String(userID),
		ProfileData: &profileData,
	}
}

// newUnverifiedEmailIdentity builds an email identity whose profileData marks
// the email unverified.
func newUnverifiedEmailIdentity(userID, email string) management.UserIdentity {
	identity := newEmailIdentity(userID, email)
	(*identity.ProfileData)["email_verified"] = false
	return identity
}

// newEmailStubUser builds a standalone email-connection user as the
// Management API returns it: one "email" identity and no logins. It is
// adoptable as built; tests mutate it to cover each refusal rule.
func newEmailStubUser(id, email string, verified bool) *management.User {
	return &management.User{
		ID:            auth0.String(id),
		Email:         auth0.String(email),
		EmailVerified: auth0.Bool(verified),
		LoginsCount:   ptr(int64(0)),
		Identities: []*management.UserIdentity{
			{
				Provider:   auth0.String("email"),
				Connection: auth0.String("email"),
				UserID:     auth0.String(strings.TrimPrefix(id, "email|")),
			},
		},
	}
}

// newStubConflictFake returns a fake where Create reports 409 for
// alt@example.com and ListByEmail and Read both return stub.
func newStubConflictFake(stub *management.User) *fakeAuth0Users {
	return &fakeAuth0Users{
		users: map[string]*management.User{
			"auth0|primary": {ID: auth0.String("auth0|primary")},
			stub.GetID():    stub,
		},
		usersByEmail: map[string][]*management.User{
			"alt@example.com": {{ID: auth0.String(stub.GetID())}},
		},
		createErr: &mgmtError{status: http.StatusConflict, message: "user exists"},
	}
}

func setupLinkTest(t *testing.T, fake *fakeAuth0Users) func() {
	t.Helper()
	origUsers := auth0Users
	auth0Users = fake
	return func() {
		auth0Users = origUsers
	}
}

func TestLinkEmailIdentity(t *testing.T) {
	t.Run("happy path: create + link", func(t *testing.T) {
		fake := &fakeAuth0Users{
			users: map[string]*management.User{
				"auth0|primary": {ID: auth0.String("auth0|primary")},
			},
			usersByEmail: map[string][]*management.User{},
		}
		cleanup := setupLinkTest(t, fake)
		defer cleanup()

		linked, err := linkEmailIdentity(context.Background(), fake.users["auth0|primary"], "alt@example.com")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !linked {
			t.Error("expected linked=true for happy path")
		}
		if len(fake.created) != 1 {
			t.Fatalf("expected 1 create call, got %d", len(fake.created))
		}
		if len(fake.linked) != 1 {
			t.Fatalf("expected 1 link call, got %d", len(fake.linked))
		}
		if fake.linked[0].primaryID != "auth0|primary" {
			t.Errorf("linked to wrong primary: %s", fake.linked[0].primaryID)
		}
	})

	t.Run("already linked is idempotent", func(t *testing.T) {
		fake := &fakeAuth0Users{
			users: map[string]*management.User{
				"auth0|primary": {
					ID: auth0.String("auth0|primary"),
					Identities: []*management.UserIdentity{
						ptr(newEmailIdentity("generated123", "alt@example.com")),
					},
				},
			},
		}
		cleanup := setupLinkTest(t, fake)
		defer cleanup()

		linked, err := linkEmailIdentity(context.Background(), fake.users["auth0|primary"], "alt@example.com")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !linked {
			t.Error("expected linked=true for already-linked idempotent case")
		}
		if len(fake.created) != 0 {
			t.Errorf("expected no create calls, got %d", len(fake.created))
		}
		if len(fake.linked) != 0 {
			t.Errorf("expected no link calls, got %d", len(fake.linked))
		}
		if len(fake.calls) != 0 {
			t.Errorf("expected no update or link calls, got %v", fake.calls)
		}
	})

	t.Run("email matches primary account's own email is skipped", func(t *testing.T) {
		fake := &fakeAuth0Users{
			users: map[string]*management.User{
				"auth0|primary": {
					ID:    auth0.String("auth0|primary"),
					Email: auth0.String("alt@example.com"),
				},
			},
		}
		cleanup := setupLinkTest(t, fake)
		defer cleanup()

		linked, err := linkEmailIdentity(context.Background(), fake.users["auth0|primary"], "alt@example.com")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if linked {
			t.Error("expected linked=false when email matches primary")
		}
		if len(fake.created) != 0 {
			t.Errorf("expected no create calls, got %d", len(fake.created))
		}
		if len(fake.linked) != 0 {
			t.Errorf("expected no link calls, got %d", len(fake.linked))
		}
	})

	t.Run("email matches primary account's own email case-insensitive is skipped", func(t *testing.T) {
		fake := &fakeAuth0Users{
			users: map[string]*management.User{
				"auth0|primary": {
					ID:    auth0.String("auth0|primary"),
					Email: auth0.String("Alt@Example.COM"),
				},
			},
		}
		cleanup := setupLinkTest(t, fake)
		defer cleanup()

		linked, err := linkEmailIdentity(context.Background(), fake.users["auth0|primary"], "alt@example.com")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if linked {
			t.Error("expected linked=false when email matches primary (case-insensitive)")
		}
		if len(fake.created) != 0 {
			t.Errorf("expected no create calls, got %d", len(fake.created))
		}
		if len(fake.linked) != 0 {
			t.Errorf("expected no link calls, got %d", len(fake.linked))
		}
	})

	t.Run("blocked primary account is skipped", func(t *testing.T) {
		fake := &fakeAuth0Users{
			users: map[string]*management.User{
				"auth0|primary": {
					ID:      auth0.String("auth0|primary"),
					Blocked: auth0.Bool(true),
				},
			},
		}
		cleanup := setupLinkTest(t, fake)
		defer cleanup()

		linked, err := linkEmailIdentity(context.Background(), fake.users["auth0|primary"], "alt@example.com")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if linked {
			t.Error("expected linked=false for blocked account")
		}
		if len(fake.created) != 0 {
			t.Errorf("expected no create calls, got %d", len(fake.created))
		}
		if len(fake.linked) != 0 {
			t.Errorf("expected no link calls, got %d", len(fake.linked))
		}
	})

	t.Run("already linked case-insensitive", func(t *testing.T) {
		fake := &fakeAuth0Users{
			users: map[string]*management.User{
				"auth0|primary": {
					ID: auth0.String("auth0|primary"),
					Identities: []*management.UserIdentity{
						ptr(newEmailIdentity("generated123", "Alt@Example.COM")),
					},
				},
			},
		}
		cleanup := setupLinkTest(t, fake)
		defer cleanup()

		linked, err := linkEmailIdentity(context.Background(), fake.users["auth0|primary"], "alt@example.com")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !linked {
			t.Error("expected linked=true for already-linked case-insensitive match")
		}
		if len(fake.created) != 0 {
			t.Errorf("expected no create calls for case-insensitive match")
		}
	})

	t.Run("email already linked to a different user (Lucene): skip", func(t *testing.T) {
		// Lucene returns the OTHER primary that has this email linked as a
		// secondary email identity. We must abort, never re-link.
		fake := &fakeAuth0Users{
			users: map[string]*management.User{
				"auth0|primary": {ID: auth0.String("auth0|primary")},
			},
			searchUsers: []*management.User{
				{
					ID: auth0.String("auth0|other-user"),
					Identities: []*management.UserIdentity{
						ptr(newEmailIdentity("secondary999", "alt@example.com")),
					},
				},
			},
		}
		cleanup := setupLinkTest(t, fake)
		defer cleanup()

		linked, err := linkEmailIdentity(context.Background(), fake.users["auth0|primary"], "alt@example.com")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !linked {
			t.Error("expected linked=true when email is already linked (idempotent)")
		}
		if len(fake.created) != 0 {
			t.Errorf("should not create when email is linked to another user")
		}
		if len(fake.linked) != 0 {
			t.Errorf("should not link when email is linked to another user")
		}
	})

	t.Run("Lucene match without an email-provider identity: proceed", func(t *testing.T) {
		// Lucene's AND query is loose; if a returned user has the email on a
		// non-email identity (e.g. a LinkedIn social with the same address),
		// we must NOT treat that as a conflict and should proceed to create.
		fake := &fakeAuth0Users{
			users: map[string]*management.User{
				"auth0|primary": {ID: auth0.String("auth0|primary")},
			},
			searchUsers: []*management.User{
				{
					ID: auth0.String("auth0|social-user"),
					Identities: []*management.UserIdentity{
						{
							Provider:    auth0.String("linkedin"),
							Connection:  auth0.String("linkedin"),
							UserID:      auth0.String("xyz"),
							ProfileData: ptr(map[string]interface{}{"email": "alt@example.com"}),
						},
					},
				},
			},
		}
		cleanup := setupLinkTest(t, fake)
		defer cleanup()

		linked, err := linkEmailIdentity(context.Background(), fake.users["auth0|primary"], "alt@example.com")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !linked {
			t.Error("expected linked=true when only non-email identities match")
		}
		if len(fake.created) != 1 {
			t.Errorf("should proceed to create when only non-email identities match, got %d creates", len(fake.created))
		}
	})

	t.Run("Lucene match with case-insensitive email: skip", func(t *testing.T) {
		fake := &fakeAuth0Users{
			users: map[string]*management.User{
				"auth0|primary": {ID: auth0.String("auth0|primary")},
			},
			searchUsers: []*management.User{
				{
					ID: auth0.String("auth0|other-user"),
					Identities: []*management.UserIdentity{
						ptr(newEmailIdentity("secondary999", "Alt@Example.COM")),
					},
				},
			},
		}
		cleanup := setupLinkTest(t, fake)
		defer cleanup()

		linked, err := linkEmailIdentity(context.Background(), fake.users["auth0|primary"], "alt@example.com")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !linked {
			t.Error("expected linked=true for case-insensitive collision (idempotent)")
		}
		if len(fake.created) != 0 {
			t.Errorf("case-insensitive collision should still abort the link")
		}
	})

	t.Run("Lucene error propagates", func(t *testing.T) {
		fake := &fakeAuth0Users{
			users: map[string]*management.User{
				"auth0|primary": {ID: auth0.String("auth0|primary")},
			},
			searchErr: fmt.Errorf("network error"),
		}
		cleanup := setupLinkTest(t, fake)
		defer cleanup()

		if _, err := linkEmailIdentity(context.Background(), fake.users["auth0|primary"], "alt@example.com"); err == nil {
			t.Fatal("expected Lucene search error to propagate")
		}
	})

	t.Run("create 409: verified adoptable stub is linked without update", func(t *testing.T) {
		fake := newStubConflictFake(newEmailStubUser("email|existing789", "alt@example.com", true))
		cleanup := setupLinkTest(t, fake)
		defer cleanup()

		linked, err := linkEmailIdentity(context.Background(), fake.users["auth0|primary"], "alt@example.com")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !linked {
			t.Error("expected linked=true for 409+resolve path")
		}
		if len(fake.linked) != 1 {
			t.Fatalf("expected 1 link call, got %d", len(fake.linked))
		}
		if fake.linked[0].userID != "existing789" {
			t.Errorf("linked wrong user ID: got %s, want existing789", fake.linked[0].userID)
		}
		if len(fake.updatedIDs) != 0 {
			t.Errorf("expected no update for an already verified stub, got %v", fake.updatedIDs)
		}
	})

	t.Run("create 409 but no email| user found: error", func(t *testing.T) {
		// Create returns 409, but ListByEmail returns no email| user,
		// so we can't resolve the secondary user ID → error.
		fake := &fakeAuth0Users{
			users: map[string]*management.User{
				"auth0|primary": {ID: auth0.String("auth0|primary")},
			},
			usersByEmail: map[string][]*management.User{},
			createErr:    &mgmtError{status: http.StatusConflict, message: "user exists"},
		}
		cleanup := setupLinkTest(t, fake)
		defer cleanup()

		if _, err := linkEmailIdentity(context.Background(), fake.users["auth0|primary"], "alt@example.com"); err == nil {
			t.Fatal("expected error when 409 but no email| user found")
		}
	})

	t.Run("link 409 is idempotent", func(t *testing.T) {
		fake := &fakeAuth0Users{
			users: map[string]*management.User{
				"auth0|primary": {ID: auth0.String("auth0|primary")},
			},
			usersByEmail: map[string][]*management.User{},
			linkErr:      &mgmtError{status: http.StatusConflict, message: "already linked"},
		}
		cleanup := setupLinkTest(t, fake)
		defer cleanup()

		linked, err := linkEmailIdentity(context.Background(), fake.users["auth0|primary"], "alt@example.com")
		if err != nil {
			t.Fatalf("link 409 should be treated as success, got: %v", err)
		}
		if !linked {
			t.Error("expected linked=true for link 409 idempotent case")
		}
	})

	t.Run("link wrapped 409 is still idempotent (errors.As unwraps)", func(t *testing.T) {
		fake := &fakeAuth0Users{
			users: map[string]*management.User{
				"auth0|primary": {ID: auth0.String("auth0|primary")},
			},
			usersByEmail: map[string][]*management.User{},
			linkErr:      fmt.Errorf("auth0 sdk wrap: %w", &mgmtError{status: http.StatusConflict, message: "already linked"}),
		}
		cleanup := setupLinkTest(t, fake)
		defer cleanup()

		linked, err := linkEmailIdentity(context.Background(), fake.users["auth0|primary"], "alt@example.com")
		if err != nil {
			t.Fatalf("wrapped 409 should unwrap and be treated as success, got: %v", err)
		}
		if !linked {
			t.Error("expected linked=true for wrapped link 409 idempotent case")
		}
	})

	t.Run("create wrapped 409 unwraps and resolves existing user", func(t *testing.T) {
		fake := &fakeAuth0Users{
			users: map[string]*management.User{
				"auth0|primary":    {ID: auth0.String("auth0|primary")},
				"email|wrapped789": newEmailStubUser("email|wrapped789", "alt@example.com", true),
			},
			usersByEmail: map[string][]*management.User{
				"alt@example.com": {
					{ID: auth0.String("email|wrapped789")},
				},
			},
			createErr: fmt.Errorf("sdk wrap: %w", &mgmtError{status: http.StatusConflict, message: "user exists"}),
		}
		cleanup := setupLinkTest(t, fake)
		defer cleanup()

		linked, err := linkEmailIdentity(context.Background(), fake.users["auth0|primary"], "alt@example.com")
		if err != nil {
			t.Fatalf("wrapped create 409 should unwrap and proceed to link, got: %v", err)
		}
		if !linked {
			t.Error("expected linked=true for wrapped create 409 path")
		}
		if len(fake.linked) != 1 {
			t.Fatalf("expected 1 link call, got %d", len(fake.linked))
		}
	})

	t.Run("create 409: unverified adoptable stub is verified before link", func(t *testing.T) {
		fake := newStubConflictFake(newEmailStubUser("email|stub1", "alt@example.com", false))
		cleanup := setupLinkTest(t, fake)
		defer cleanup()

		linked, err := linkEmailIdentity(context.Background(), fake.users["auth0|primary"], "alt@example.com")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !linked {
			t.Error("expected linked=true after verifying and linking the stub")
		}
		if !reflect.DeepEqual(fake.updatedIDs, []string{"email|stub1"}) {
			t.Fatalf("expected one update of email|stub1, got %v", fake.updatedIDs)
		}
		if !fake.updated[0].GetEmailVerified() {
			t.Error("expected the update to set email_verified=true")
		}
		if want := []string{"update:email|stub1", "link:stub1"}; !reflect.DeepEqual(fake.calls, want) {
			t.Errorf("expected calls %v, got %v", want, fake.calls)
		}
		if len(fake.linked) != 1 || fake.linked[0].primaryID != "auth0|primary" {
			t.Errorf("expected one link to auth0|primary, got %+v", fake.linked)
		}
	})

	t.Run("create 409: unsafe pre-existing users are refused without update or link", func(t *testing.T) {
		tests := []struct {
			name   string
			mutate func(stub *management.User)
		}{
			{"multiple identities", func(stub *management.User) {
				stub.Identities = append(stub.Identities, &management.UserIdentity{
					Provider:   auth0.String("auth0"),
					Connection: auth0.String("Username-Password-Authentication"),
					UserID:     auth0.String("someone"),
				})
			}},
			{"blocked", func(stub *management.User) { stub.Blocked = auth0.Bool(true) }},
			{"logins_count > 0", func(stub *management.User) { stub.LoginsCount = ptr(int64(3)) }},
			{"last_login set", func(stub *management.User) { stub.LastLogin = auth0.Time(time.Now()) }},
			{"system_managed", func(stub *management.User) {
				stub.AppMetadata = &map[string]interface{}{"system_managed": true}
			}},
			{"email mismatch", func(stub *management.User) { stub.Email = auth0.String("other@example.com") }},
			{"non-email connection", func(stub *management.User) {
				stub.Identities[0].Connection = auth0.String("sms")
			}},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				stub := newEmailStubUser("email|stub1", "alt@example.com", false)
				tt.mutate(stub)
				fake := newStubConflictFake(stub)
				cleanup := setupLinkTest(t, fake)
				defer cleanup()

				linked, err := linkEmailIdentity(context.Background(), fake.users["auth0|primary"], "alt@example.com")
				if !errors.Is(err, errEmailUserNotAdoptable) {
					t.Fatalf("expected errEmailUserNotAdoptable, got %v", err)
				}
				if isRetryableAuth0Error(err) {
					t.Error("errEmailUserNotAdoptable must not be retryable")
				}
				if linked {
					t.Error("expected linked=false for a refused user")
				}
				if len(fake.linked) != 0 || len(fake.updatedIDs) != 0 || len(fake.calls) != 0 {
					t.Errorf("expected no update or link calls, got calls=%v", fake.calls)
				}
			})
		}
	})

	t.Run("create 409: multiple email| users are refused", func(t *testing.T) {
		fake := newStubConflictFake(newEmailStubUser("email|stub1", "alt@example.com", false))
		fake.users["email|stub2"] = newEmailStubUser("email|stub2", "alt@example.com", false)
		fake.usersByEmail["alt@example.com"] = append(fake.usersByEmail["alt@example.com"], &management.User{ID: auth0.String("email|stub2")})
		cleanup := setupLinkTest(t, fake)
		defer cleanup()

		_, err := linkEmailIdentity(context.Background(), fake.users["auth0|primary"], "alt@example.com")
		if !errors.Is(err, errEmailUserNotAdoptable) {
			t.Fatalf("expected errEmailUserNotAdoptable, got %v", err)
		}
		if len(fake.calls) != 0 {
			t.Errorf("expected no update or link calls, got %v", fake.calls)
		}
	})

	t.Run("create 409: fresh read 429 is retryable and nothing is linked", func(t *testing.T) {
		fake := newStubConflictFake(newEmailStubUser("email|stub1", "alt@example.com", false))
		fake.readErrByID = map[string]error{"email|stub1": &mgmtError{status: http.StatusTooManyRequests, message: "rate limited"}}
		cleanup := setupLinkTest(t, fake)
		defer cleanup()

		_, err := linkEmailIdentity(context.Background(), fake.users["auth0|primary"], "alt@example.com")
		if err == nil {
			t.Fatal("expected the read error to propagate")
		}
		if !isRetryableAuth0Error(err) {
			t.Errorf("expected a wrapped 429 to stay retryable, got %v", err)
		}
		if len(fake.calls) != 0 {
			t.Errorf("expected no update or link calls, got %v", fake.calls)
		}
	})

	t.Run("create 409: update error stops before link", func(t *testing.T) {
		fake := newStubConflictFake(newEmailStubUser("email|stub1", "alt@example.com", false))
		fake.updateErr = &mgmtError{status: http.StatusServiceUnavailable, message: "unavailable"}
		cleanup := setupLinkTest(t, fake)
		defer cleanup()

		_, err := linkEmailIdentity(context.Background(), fake.users["auth0|primary"], "alt@example.com")
		if err == nil {
			t.Fatal("expected the update error to propagate")
		}
		if !isRetryableAuth0Error(err) {
			t.Errorf("expected a wrapped 503 to stay retryable, got %v", err)
		}
		if len(fake.linked) != 0 {
			t.Errorf("expected no link after a failed update, got %d", len(fake.linked))
		}
	})

	t.Run("already linked but unverified on the primary is reported", func(t *testing.T) {
		fake := &fakeAuth0Users{
			users: map[string]*management.User{
				"auth0|primary": {
					ID: auth0.String("auth0|primary"),
					Identities: []*management.UserIdentity{
						ptr(newUnverifiedEmailIdentity("secondary123", "alt@example.com")),
					},
				},
			},
		}
		cleanup := setupLinkTest(t, fake)
		defer cleanup()

		linked, err := linkEmailIdentity(context.Background(), fake.users["auth0|primary"], "alt@example.com")
		if !errors.Is(err, errLinkedEmailUnverified) {
			t.Fatalf("expected errLinkedEmailUnverified, got %v", err)
		}
		if isRetryableAuth0Error(err) {
			t.Error("errLinkedEmailUnverified must not be retryable")
		}
		if linked {
			t.Error("expected linked=false for an unverified linked identity")
		}
		if len(fake.created) != 0 || len(fake.calls) != 0 {
			t.Errorf("expected no create, update or link calls, got created=%d calls=%v", len(fake.created), fake.calls)
		}
	})

	t.Run("Lucene match on the same primary and unverified is reported", func(t *testing.T) {
		fake := &fakeAuth0Users{
			users: map[string]*management.User{
				"auth0|primary": {ID: auth0.String("auth0|primary"), Identities: []*management.UserIdentity{
					ptr(newUnverifiedEmailIdentity("secondary123", "alt@example.com")),
				}},
			},
			searchUsers: []*management.User{
				{
					ID: auth0.String("auth0|primary"),
					Identities: []*management.UserIdentity{
						ptr(newUnverifiedEmailIdentity("secondary123", "alt@example.com")),
					},
				},
			},
		}
		cleanup := setupLinkTest(t, fake)
		defer cleanup()

		// The initial snapshot missed this identity; the fresh ID read must
		// still enforce verification on the identity actually present now.
		linked, err := linkEmailIdentity(context.Background(), &management.User{ID: auth0.String("auth0|primary")}, "alt@example.com")
		if !errors.Is(err, errLinkedEmailUnverified) {
			t.Fatalf("expected errLinkedEmailUnverified, got %v", err)
		}
		if linked {
			t.Error("expected linked=false for an unverified linked identity")
		}
		if len(fake.created) != 0 || len(fake.calls) != 0 {
			t.Errorf("expected no create, update or link calls, got created=%d calls=%v", len(fake.created), fake.calls)
		}
	})

	t.Run("Lucene match on the same primary and verified is idempotent", func(t *testing.T) {
		fake := &fakeAuth0Users{
			users: map[string]*management.User{
				"auth0|primary": {ID: auth0.String("auth0|primary")},
			},
			searchUsers: []*management.User{
				{
					ID: auth0.String("auth0|primary"),
					Identities: []*management.UserIdentity{
						ptr(newEmailIdentity("secondary123", "alt@example.com")),
					},
				},
			},
		}
		cleanup := setupLinkTest(t, fake)
		defer cleanup()

		linked, err := linkEmailIdentity(context.Background(), fake.users["auth0|primary"], "alt@example.com")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !linked {
			t.Error("expected linked=true for a verified identity on the same primary")
		}
	})

	t.Run("Lucene match on another user stays idempotent even when unverified", func(t *testing.T) {
		fake := &fakeAuth0Users{
			users: map[string]*management.User{
				"auth0|primary": {ID: auth0.String("auth0|primary")},
			},
			searchUsers: []*management.User{
				{
					ID: auth0.String("auth0|other-user"),
					Identities: []*management.UserIdentity{
						ptr(newUnverifiedEmailIdentity("secondary999", "alt@example.com")),
					},
				},
			},
		}
		cleanup := setupLinkTest(t, fake)
		defer cleanup()

		linked, err := linkEmailIdentity(context.Background(), fake.users["auth0|primary"], "alt@example.com")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !linked {
			t.Error("expected linked=true (unchanged behaviour for another owner)")
		}
		if len(fake.created) != 0 || len(fake.calls) != 0 {
			t.Errorf("expected no create, update or link calls, got created=%d calls=%v", len(fake.created), fake.calls)
		}
	})

	t.Run("link response with an unverified identity is reported", func(t *testing.T) {
		fake := &fakeAuth0Users{
			users: map[string]*management.User{
				"auth0|primary": {ID: auth0.String("auth0|primary")},
			},
			linkResult: []management.UserIdentity{
				{Provider: auth0.String("auth0"), Connection: auth0.String("Username-Password-Authentication"), UserID: auth0.String("primary")},
				newUnverifiedEmailIdentity("generated123", "Alt@Example.com"),
			},
		}
		cleanup := setupLinkTest(t, fake)
		defer cleanup()

		linked, err := linkEmailIdentity(context.Background(), fake.users["auth0|primary"], "alt@example.com")
		if !errors.Is(err, errLinkedEmailUnverified) {
			t.Fatalf("expected errLinkedEmailUnverified, got %v", err)
		}
		if linked {
			t.Error("expected linked=false when the link response shows an unverified identity")
		}
		if len(fake.linked) != 1 {
			t.Errorf("expected exactly one link call, got %d", len(fake.linked))
		}
	})

	t.Run("link response with a verified identity succeeds", func(t *testing.T) {
		fake := &fakeAuth0Users{
			users: map[string]*management.User{
				"auth0|primary": {ID: auth0.String("auth0|primary")},
			},
			linkResult: []management.UserIdentity{
				newUnverifiedEmailIdentity("unrelated1", "someone-else@example.com"),
				newEmailIdentity("generated123", "alt@example.com"),
			},
		}
		cleanup := setupLinkTest(t, fake)
		defer cleanup()

		linked, err := linkEmailIdentity(context.Background(), fake.users["auth0|primary"], "alt@example.com")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !linked {
			t.Error("expected linked=true when the link response shows a verified identity")
		}
	})

	t.Run("link non-409 error propagates", func(t *testing.T) {
		fake := &fakeAuth0Users{
			users: map[string]*management.User{
				"auth0|primary": {ID: auth0.String("auth0|primary")},
			},
			usersByEmail: map[string][]*management.User{},
			linkErr:      fmt.Errorf("network error"),
		}
		cleanup := setupLinkTest(t, fake)
		defer cleanup()

		if _, err := linkEmailIdentity(context.Background(), fake.users["auth0|primary"], "alt@example.com"); err == nil {
			t.Fatal("expected error to propagate")
		}
	})
}

func TestPreviewEmailLink(t *testing.T) {
	// assertNoWrites fails the test if the preview created, updated or linked
	// anything: a dry run makes only reads.
	assertNoWrites := func(t *testing.T, fake *fakeAuth0Users) {
		t.Helper()
		if len(fake.created) != 0 || len(fake.calls) != 0 || len(fake.unlinked) != 0 {
			t.Errorf("expected no writes, got created=%d calls=%v unlinked=%d", len(fake.created), fake.calls, len(fake.unlinked))
		}
	}

	t.Run("no email user: would create and link", func(t *testing.T) {
		fake := &fakeAuth0Users{
			users:        map[string]*management.User{"auth0|primary": {ID: auth0.String("auth0|primary")}},
			usersByEmail: map[string][]*management.User{},
		}
		defer setupLinkTest(t, fake)()

		action, err := previewEmailLink(context.Background(), fake.users["auth0|primary"], "alt@example.com")
		if err != nil || action != emailLinkPreviewCreate {
			t.Fatalf("got (%q, %v), want (%q, nil)", action, err, emailLinkPreviewCreate)
		}
		assertNoWrites(t, fake)
	})

	t.Run("verified adoptable stub: would adopt and link", func(t *testing.T) {
		fake := newStubConflictFake(newEmailStubUser("email|stub1", "alt@example.com", true))
		defer setupLinkTest(t, fake)()

		action, err := previewEmailLink(context.Background(), fake.users["auth0|primary"], "alt@example.com")
		if err != nil || action != emailLinkPreviewAdopt {
			t.Fatalf("got (%q, %v), want (%q, nil)", action, err, emailLinkPreviewAdopt)
		}
		assertNoWrites(t, fake)
	})

	t.Run("unverified adoptable stub: would verify, adopt and link without updating", func(t *testing.T) {
		fake := newStubConflictFake(newEmailStubUser("email|stub1", "alt@example.com", false))
		defer setupLinkTest(t, fake)()

		action, err := previewEmailLink(context.Background(), fake.users["auth0|primary"], "alt@example.com")
		if err != nil || action != emailLinkPreviewVerifyAdopt {
			t.Fatalf("got (%q, %v), want (%q, nil)", action, err, emailLinkPreviewVerifyAdopt)
		}
		assertNoWrites(t, fake)
	})

	t.Run("stub that has logged in: reports the refusal a live run would return", func(t *testing.T) {
		stub := newEmailStubUser("email|stub1", "alt@example.com", false)
		stub.LoginsCount = ptr(int64(2))
		fake := newStubConflictFake(stub)
		defer setupLinkTest(t, fake)()

		action, err := previewEmailLink(context.Background(), fake.users["auth0|primary"], "alt@example.com")
		if !errors.Is(err, errEmailUserNotAdoptable) {
			t.Fatalf("expected errEmailUserNotAdoptable, got (%q, %v)", action, err)
		}
		if isRetryableAuth0Error(err) {
			t.Error("errEmailUserNotAdoptable must not be retryable")
		}
		assertNoWrites(t, fake)
	})

	t.Run("multiple email users: reports the refusal", func(t *testing.T) {
		fake := newStubConflictFake(newEmailStubUser("email|stub1", "alt@example.com", false))
		fake.users["email|stub2"] = newEmailStubUser("email|stub2", "alt@example.com", false)
		fake.usersByEmail["alt@example.com"] = append(fake.usersByEmail["alt@example.com"], &management.User{ID: auth0.String("email|stub2")})
		defer setupLinkTest(t, fake)()

		if _, err := previewEmailLink(context.Background(), fake.users["auth0|primary"], "alt@example.com"); !errors.Is(err, errEmailUserNotAdoptable) {
			t.Fatalf("expected errEmailUserNotAdoptable, got %v", err)
		}
		assertNoWrites(t, fake)
	})

	t.Run("linked to the primary unverified: reports errLinkedEmailUnverified", func(t *testing.T) {
		primary := &management.User{
			ID:         auth0.String("auth0|primary"),
			Identities: []*management.UserIdentity{ptr(newUnverifiedEmailIdentity("linked1", "alt@example.com"))},
		}
		fake := &fakeAuth0Users{users: map[string]*management.User{"auth0|primary": primary}}
		defer setupLinkTest(t, fake)()

		if _, err := previewEmailLink(context.Background(), primary, "alt@example.com"); !errors.Is(err, errLinkedEmailUnverified) {
			t.Fatalf("expected errLinkedEmailUnverified, got %v", err)
		}
		assertNoWrites(t, fake)
	})

	t.Run("linked to the primary verified: already linked", func(t *testing.T) {
		primary := &management.User{
			ID:         auth0.String("auth0|primary"),
			Identities: []*management.UserIdentity{ptr(newEmailIdentity("linked1", "alt@example.com"))},
		}
		fake := &fakeAuth0Users{users: map[string]*management.User{"auth0|primary": primary}}
		defer setupLinkTest(t, fake)()

		action, err := previewEmailLink(context.Background(), primary, "alt@example.com")
		if err != nil || action != emailLinkPreviewAlreadyLinked {
			t.Fatalf("got (%q, %v), want (%q, nil)", action, err, emailLinkPreviewAlreadyLinked)
		}
		assertNoWrites(t, fake)
	})

	t.Run("primary's own email: skip", func(t *testing.T) {
		primary := &management.User{ID: auth0.String("auth0|primary"), Email: auth0.String("Alt@Example.com")}
		fake := &fakeAuth0Users{users: map[string]*management.User{"auth0|primary": primary}}
		defer setupLinkTest(t, fake)()

		action, err := previewEmailLink(context.Background(), primary, "alt@example.com")
		if err != nil || action != emailLinkPreviewSkip {
			t.Fatalf("got (%q, %v), want (%q, nil)", action, err, emailLinkPreviewSkip)
		}
		assertNoWrites(t, fake)
	})

	t.Run("fresh read 429 stays retryable", func(t *testing.T) {
		fake := newStubConflictFake(newEmailStubUser("email|stub1", "alt@example.com", false))
		fake.readErrByID = map[string]error{"email|stub1": &mgmtError{status: http.StatusTooManyRequests, message: "rate limited"}}
		defer setupLinkTest(t, fake)()

		_, err := previewEmailLink(context.Background(), fake.users["auth0|primary"], "alt@example.com")
		if err == nil || !isRetryableAuth0Error(err) {
			t.Fatalf("expected a retryable wrapped 429, got %v", err)
		}
		assertNoWrites(t, fake)
	})
}

func TestEmailIdentityVerified(t *testing.T) {
	withProfile := func(profile map[string]interface{}) *management.UserIdentity {
		return &management.UserIdentity{Provider: auth0.String("email"), ProfileData: &profile}
	}
	tests := []struct {
		name     string
		identity *management.UserIdentity
		want     bool
	}{
		{"bool true", withProfile(map[string]interface{}{"email_verified": true}), true},
		{"bool false", withProfile(map[string]interface{}{"email_verified": false}), false},
		{"missing key", withProfile(map[string]interface{}{"email": "alt@example.com"}), false},
		{"string true", withProfile(map[string]interface{}{"email_verified": "true"}), false},
		{"nil profileData", &management.UserIdentity{Provider: auth0.String("email")}, false},
		{"nil identity", nil, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := emailIdentityVerified(tt.identity); got != tt.want {
				t.Errorf("emailIdentityVerified() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestEmailUserAdoptability(t *testing.T) {
	tests := []struct {
		name       string
		mutate     func(u *management.User)
		email      string
		wantOK     bool
		wantReason string
	}{
		{name: "adoptable unverified stub", wantOK: true},
		{name: "adoptable verified stub", mutate: func(u *management.User) { u.EmailVerified = auth0.Bool(true) }, wantOK: true},
		{name: "logins_count absent is adoptable", mutate: func(u *management.User) { u.LoginsCount = nil }, wantOK: true},
		{name: "email matches after trim and case fold", email: "  ALT@example.com ", wantOK: true},
		{name: "not an email| user", mutate: func(u *management.User) { u.ID = auth0.String("auth0|stub1") }, wantReason: adoptRefusedNotEmailConnectionUser},
		{name: "email mismatch", mutate: func(u *management.User) { u.Email = auth0.String("other@example.com") }, wantReason: adoptRefusedEmailMismatch},
		{name: "no identities", mutate: func(u *management.User) { u.Identities = nil }, wantReason: adoptRefusedIdentityCount},
		{name: "two identities", mutate: func(u *management.User) {
			u.Identities = append(u.Identities, &management.UserIdentity{Connection: auth0.String("email")})
		}, wantReason: adoptRefusedIdentityCount},
		{name: "non-email connection", mutate: func(u *management.User) {
			u.Identities[0].Connection = auth0.String("Username-Password-Authentication")
		}, wantReason: adoptRefusedNotEmailConnection},
		{name: "blocked", mutate: func(u *management.User) { u.Blocked = auth0.Bool(true) }, wantReason: adoptRefusedBlocked},
		{name: "has logins", mutate: func(u *management.User) { u.LoginsCount = ptr(int64(1)) }, wantReason: adoptRefusedHasLoggedIn},
		{name: "has last_login", mutate: func(u *management.User) { u.LastLogin = auth0.Time(time.Now()) }, wantReason: adoptRefusedHasLoggedIn},
		{name: "system_managed", mutate: func(u *management.User) {
			u.AppMetadata = &map[string]interface{}{"system_managed": true}
		}, wantReason: adoptRefusedSystemManaged},
		{name: "system_managed false is adoptable", mutate: func(u *management.User) {
			u.AppMetadata = &map[string]interface{}{"system_managed": false}
		}, wantOK: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			user := newEmailStubUser("email|stub1", "alt@example.com", false)
			if tt.mutate != nil {
				tt.mutate(user)
			}
			email := tt.email
			if email == "" {
				email = "alt@example.com"
			}
			ok, reason := emailUserAdoptability(user, email)
			if ok != tt.wantOK || reason != tt.wantReason {
				t.Errorf("emailUserAdoptability() = (%v, %q), want (%v, %q)", ok, reason, tt.wantOK, tt.wantReason)
			}
		})
	}
}

func TestUnlinkEmailIdentity(t *testing.T) {
	t.Run("happy path: find and unlink", func(t *testing.T) {
		fake := &fakeAuth0Users{
			users: map[string]*management.User{
				"auth0|primary": {
					ID: auth0.String("auth0|primary"),
					Identities: []*management.UserIdentity{
						ptr(newEmailIdentity("secondary123", "alt@example.com")),
					},
				},
			},
		}
		cleanup := setupLinkTest(t, fake)
		defer cleanup()

		err := unlinkEmailIdentity(context.Background(), fake.users["auth0|primary"], "alt@example.com")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(fake.unlinked) != 1 {
			t.Fatalf("expected 1 unlink call, got %d", len(fake.unlinked))
		}
		if fake.unlinked[0].userID != "secondary123" {
			t.Errorf("unlinked wrong user: got %s, want secondary123", fake.unlinked[0].userID)
		}
	})

	t.Run("email not linked: no-op", func(t *testing.T) {
		fake := &fakeAuth0Users{
			users: map[string]*management.User{
				"auth0|primary": {ID: auth0.String("auth0|primary")},
			},
		}
		cleanup := setupLinkTest(t, fake)
		defer cleanup()

		err := unlinkEmailIdentity(context.Background(), fake.users["auth0|primary"], "alt@example.com")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(fake.unlinked) != 0 {
			t.Errorf("expected no unlink calls, got %d", len(fake.unlinked))
		}
	})

	t.Run("unlink 404 is idempotent", func(t *testing.T) {
		fake := &fakeAuth0Users{
			users: map[string]*management.User{
				"auth0|primary": {
					ID: auth0.String("auth0|primary"),
					Identities: []*management.UserIdentity{
						ptr(newEmailIdentity("secondary123", "alt@example.com")),
					},
				},
			},
			unlinkErr: &mgmtError{status: http.StatusNotFound, message: "not found"},
		}
		cleanup := setupLinkTest(t, fake)
		defer cleanup()

		err := unlinkEmailIdentity(context.Background(), fake.users["auth0|primary"], "alt@example.com")
		if err != nil {
			t.Fatalf("unlink 404 should be treated as success, got: %v", err)
		}
	})

	t.Run("unlink wrapped 404 is still idempotent (errors.As unwraps)", func(t *testing.T) {
		fake := &fakeAuth0Users{
			users: map[string]*management.User{
				"auth0|primary": {
					ID: auth0.String("auth0|primary"),
					Identities: []*management.UserIdentity{
						ptr(newEmailIdentity("secondary123", "alt@example.com")),
					},
				},
			},
			unlinkErr: fmt.Errorf("sdk wrap: %w", &mgmtError{status: http.StatusNotFound, message: "not found"}),
		}
		cleanup := setupLinkTest(t, fake)
		defer cleanup()

		err := unlinkEmailIdentity(context.Background(), fake.users["auth0|primary"], "alt@example.com")
		if err != nil {
			t.Fatalf("wrapped 404 should unwrap and be treated as success, got: %v", err)
		}
	})

	t.Run("unlink non-404 error propagates", func(t *testing.T) {
		fake := &fakeAuth0Users{
			users: map[string]*management.User{
				"auth0|primary": {
					ID: auth0.String("auth0|primary"),
					Identities: []*management.UserIdentity{
						ptr(newEmailIdentity("secondary123", "alt@example.com")),
					},
				},
			},
			unlinkErr: fmt.Errorf("network error"),
		}
		cleanup := setupLinkTest(t, fake)
		defer cleanup()

		err := unlinkEmailIdentity(context.Background(), fake.users["auth0|primary"], "alt@example.com")
		if err == nil {
			t.Fatal("expected error to propagate")
		}
	})

	t.Run("case-insensitive email match", func(t *testing.T) {
		fake := &fakeAuth0Users{
			users: map[string]*management.User{
				"auth0|primary": {
					ID: auth0.String("auth0|primary"),
					Identities: []*management.UserIdentity{
						ptr(newEmailIdentity("secondary123", "Alt@Example.COM")),
					},
				},
			},
		}
		cleanup := setupLinkTest(t, fake)
		defer cleanup()

		err := unlinkEmailIdentity(context.Background(), fake.users["auth0|primary"], "alt@example.com")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(fake.unlinked) != 1 {
			t.Errorf("expected case-insensitive match to find and unlink")
		}
	})
}

func TestLinkedEmailIdentityUserID(t *testing.T) {
	googleProfile := map[string]interface{}{"email": "alt@example.com"}
	googleIdentity := management.UserIdentity{
		Provider:    auth0.String("google-oauth2"),
		Connection:  auth0.String("google-oauth2"),
		UserID:      auth0.String("google123"),
		ProfileData: &googleProfile,
	}
	otherConnection := newEmailIdentity("otherconn123", "alt@example.com")
	otherConnection.Connection = auth0.String("passwordless-email")

	tests := []struct {
		name  string
		user  *management.User
		email string
		want  string
	}{
		{
			name: "exact match",
			user: &management.User{Identities: []*management.UserIdentity{
				ptr(newEmailIdentity("secondary123", "alt@example.com")),
			}},
			email: "alt@example.com",
			want:  "secondary123",
		},
		{
			name: "case-insensitive match",
			user: &management.User{Identities: []*management.UserIdentity{
				ptr(newEmailIdentity("secondary123", "Alt@Example.COM")),
			}},
			email: "alt@example.com",
			want:  "secondary123",
		},
		{
			name: "matching identity among others",
			user: &management.User{Identities: []*management.UserIdentity{
				ptr(newEmailIdentity("first", "first@example.com")),
				ptr(newEmailIdentity("second", "alt@example.com")),
			}},
			email: "alt@example.com",
			want:  "second",
		},
		{
			name:  "non-email provider with the same address ignored",
			user:  &management.User{Identities: []*management.UserIdentity{&googleIdentity}},
			email: "alt@example.com",
			want:  "",
		},
		{
			name:  "email provider on another connection ignored",
			user:  &management.User{Identities: []*management.UserIdentity{&otherConnection}},
			email: "alt@example.com",
			want:  "",
		},
		{
			name: "miss",
			user: &management.User{Identities: []*management.UserIdentity{
				ptr(newEmailIdentity("secondary123", "other@example.com")),
			}},
			email: "alt@example.com",
			want:  "",
		},
		{
			name:  "no identities",
			user:  &management.User{},
			email: "alt@example.com",
			want:  "",
		},
		{
			name:  "nil user",
			user:  nil,
			email: "alt@example.com",
			want:  "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := linkedEmailIdentityUserID(tt.user, tt.email); got != tt.want {
				t.Errorf("linkedEmailIdentityUserID(%q) = %q, want %q", tt.email, got, tt.want)
			}
		})
	}
}

func ptr[T any](v T) *T { return &v }
