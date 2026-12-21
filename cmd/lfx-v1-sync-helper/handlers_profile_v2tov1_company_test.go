// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	nats "github.com/nats-io/nats.go"
	"github.com/uptrace/bun"
	"github.com/uptrace/bun/dialect/pgdialect"
)

// Synthetic 18-char account SFIDs; none is a placeholder.
const (
	testCompanyCurrentAccount = "001SYNTHETICCUR001"
	testCompanyNewAccount     = "001SYNTHETICNEW001"
	// testCompanyRealPair15 normalizes to testCompanyRealPair18.
	testCompanyRealPair15 = "0014100000Te22P"
	testCompanyRealPair18 = "0014100000Te22PAAR"
)

// companyPatchServer records the user-service PATCH bodies sent to it and
// answers each with status(body).
type companyPatchServer struct {
	mu     sync.Mutex
	paths  []string
	bodies []map[string]any
}

func (s *companyPatchServer) requests() ([]string, []map[string]any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.paths...), append([]map[string]any(nil), s.bodies...)
}

// setupCompanySyncTest points patchV1User at an httptest user-service, sends
// the global logger to the returned buffer, and restores every global the
// company sync reads when the test ends. The lookups default to failing the
// test if called.
func setupCompanySyncTest(t *testing.T, status func(body map[string]any) int) (*companyPatchServer, *bytes.Buffer) {
	t.Helper()
	recorder := &companyPatchServer{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		raw, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(raw, &body); err != nil {
			t.Errorf("PATCH body is not JSON: %v", err)
		}
		if r.Method != http.MethodPatch {
			t.Errorf("method = %s, want PATCH", r.Method)
		}
		recorder.mu.Lock()
		recorder.paths = append(recorder.paths, r.URL.Path)
		recorder.bodies = append(recorder.bodies, body)
		recorder.mu.Unlock()
		code := http.StatusOK
		if status != nil {
			code = status(body)
		}
		w.WriteHeader(code)
	}))
	t.Cleanup(srv.Close)
	gateway, err := url.Parse(srv.URL + "/")
	if err != nil {
		t.Fatal(err)
	}

	origCfg, origClient, origLogger := cfg, v1HTTPClient, logger
	origAccountID, origB2C, origResolve := lookupV1UserAccountIDFn, lookupB2CAccountBySFIDFn, resolveV1OrgIDFn
	origSFID, origSkillsMeta, origReconcile, origCompany := resolveV1UserSFIDByUsernameFn, resolveSkillsMetadataFn, reconcileV1SkillsFn, syncV1CompanyFn
	origStore := mappingStore
	t.Cleanup(func() {
		mappingStore = origStore
		cfg, v1HTTPClient, logger = origCfg, origClient, origLogger
		lookupV1UserAccountIDFn, lookupB2CAccountBySFIDFn, resolveV1OrgIDFn = origAccountID, origB2C, origResolve
		resolveV1UserSFIDByUsernameFn, resolveSkillsMetadataFn, reconcileV1SkillsFn, syncV1CompanyFn = origSFID, origSkillsMeta, origReconcile, origCompany
	})

	var logs bytes.Buffer
	cfg = &Config{LFXAPIGateway: gateway, Auth0ClientID: "test-client-id"}
	v1HTTPClient = srv.Client()
	v1HTTPClient.Timeout = 5 * time.Second
	logger = slog.New(slog.NewTextHandler(&logs, nil))
	mappingStore = newFakeMappingStore()
	lookupV1UserAccountIDFn = func(context.Context, string) (string, error) {
		t.Error("unexpected v1 user account read")
		return "", nil
	}
	lookupB2CAccountBySFIDFn = func(context.Context, string) (*accountRow, error) {
		t.Error("unexpected v1 account lookup")
		return nil, nil
	}
	resolveV1OrgIDFn = func(context.Context, string, string) (string, error) {
		t.Error("unexpected v1 org resolution")
		return "", nil
	}
	return recorder, &logs
}

// companySyncStore is the in-memory mapping store setupCompanySyncTest
// installs.
func companySyncStore(t *testing.T) *fakeMappingStore {
	t.Helper()
	store, ok := mappingStore.(*fakeMappingStore)
	if !ok {
		t.Fatalf("mappingStore is %T, want *fakeMappingStore", mappingStore)
	}
	return store
}

// companyAccountRow is a live Company Account row as lookupV1Org accepts it.
func companyAccountRow(id, name, domain string) *accountRow {
	return &accountRow{
		ID:           id,
		Name:         sql.NullString{String: name, Valid: name != ""},
		Domain:       sql.NullString{String: domain, Valid: domain != ""},
		IsDeleted:    sql.NullBool{Bool: false, Valid: true},
		RecordTypeID: sql.NullString{String: v1OrgServiceRecordTypeIDs[0], Valid: true},
	}
}

// withAccountFields sets row's website and domain aliases.
func withAccountFields(row *accountRow, website, aliases string) *accountRow {
	row.Website = sql.NullString{String: website, Valid: website != ""}
	row.DomainAlias = sql.NullString{String: aliases, Valid: aliases != ""}
	return row
}

// withDeleted marks row soft-deleted.
func withDeleted(row *accountRow) *accountRow {
	row.IsDeleted = accountDeleted
	return row
}

func TestSyncV1Company(t *testing.T) {
	const sfid = "003SYNTHETICUSR001"
	createErr := errors.New("org service returned status 409")
	for _, tc := range []struct {
		name     string
		metadata map[string]any
		// current is the stored merged_user.accountid; currentErr fails its read.
		current    string
		currentErr error
		// account is what lookupB2CAccountBySFIDFn returns for current.
		account    *accountRow
		accountErr error
		resolved   string
		resolveErr error
		patchCode  int

		wantRead     bool
		wantLookup   bool
		wantResolve  bool
		wantPatch    string // the AccountID sent; "" means no PATCH
		wantRecorded bool   // the company fingerprint is stored as synced
		wantLog      string
		wantResolved [2]string // organization, organization_domain passed to resolution
	}{
		{name: "organization key absent", metadata: map[string]any{"job_title": "Engineer"}},
		{name: "organization not a string", metadata: map[string]any{"organization": 42}, wantLog: "organization field present but not a string"},
		{
			name: "account read error", metadata: map[string]any{"organization": "Acme"},
			currentErr: errors.New("synthetic database failure"), wantRead: true,
			wantLog: "failed to read v1 user account",
		},
		{
			name: "clear with an account sets the placeholder", wantRecorded: true, metadata: map[string]any{"organization": "  ", "organization_domain": "acme.com"},
			current: testCompanyCurrentAccount, wantRead: true, wantPatch: v1NoAccountSFID,
			wantLog: "synced v2 company to v1 account",
		},
		{name: "clear with no account", wantRecorded: true, metadata: map[string]any{"organization": ""}, wantRead: true},
		{name: "clear with a 15-char placeholder account", wantRecorded: true, metadata: map[string]any{"organization": ""}, current: "0014100001NrJWn", wantRead: true},
		{
			name: "same name, case and space differ", wantRecorded: true, metadata: map[string]any{"organization": "  acme corp ", "organization_domain": "acme-new.com"},
			current: testCompanyCurrentAccount, account: companyAccountRow(testCompanyCurrentAccount, "Acme Corp", "acme.com"),
			wantRead: true, wantLookup: true,
		},
		{
			name: "same account domain", wantRecorded: true, metadata: map[string]any{"organization": "Acme Incorporated", "organization_domain": " https://www.ACME.com/about "},
			current: testCompanyCurrentAccount, account: companyAccountRow(testCompanyCurrentAccount, "Acme Corp", "acme.com"),
			wantRead: true, wantLookup: true,
		},
		{
			name: "same website, no account domain, another account ranks first", wantRecorded: true, metadata: map[string]any{"organization": "Acme", "organization_domain": "acme.com"},
			current: testCompanyCurrentAccount, account: withAccountFields(companyAccountRow(testCompanyCurrentAccount, "Acme Corporation", ""), "https://www.acme.com/", ""),
			resolved: testCompanyNewAccount, wantRead: true, wantLookup: true,
		},
		{
			name: "domain alias only resolves to another account", wantRecorded: true, metadata: map[string]any{"organization": "Acme", "organization_domain": "acme.io"},
			current: testCompanyCurrentAccount, account: withAccountFields(companyAccountRow(testCompanyCurrentAccount, "Acme Corporation", "acme.com"), "acme.com", "acme.net, acme.io"),
			resolved: testCompanyNewAccount, wantRead: true, wantLookup: true, wantResolve: true, wantPatch: testCompanyNewAccount,
			wantResolved: [2]string{"Acme", "acme.io"}, wantLog: "synced v2 company to v1 account",
		},
		{
			name: "domain alias only resolves to the current account", wantRecorded: true, metadata: map[string]any{"organization": "Acme", "organization_domain": "acme.io"},
			current: testCompanyCurrentAccount, account: withAccountFields(companyAccountRow(testCompanyCurrentAccount, "Acme Corporation", "acme.com"), "acme.com", "acme.net, acme.io"),
			resolved: testCompanyCurrentAccount, wantRead: true, wantLookup: true, wantResolve: true,
			wantResolved: [2]string{"Acme", "acme.io"},
		},
		{
			name: "domain matches an account of another record type", wantRecorded: true, metadata: map[string]any{"organization": "Acme", "organization_domain": "acme.com"},
			current: testCompanyCurrentAccount, account: withRecordType(withAccountFields(companyAccountRow(testCompanyCurrentAccount, "Acme Corporation", ""), "acme.com", ""), "012SYNTHETICOTHER1"),
			resolved: testCompanyNewAccount, wantRead: true, wantLookup: true,
		},
		{
			name: "soft-deleted current account with a matching domain resolves", wantRecorded: true, metadata: map[string]any{"organization": "Acme", "organization_domain": "acme.com"},
			current: testCompanyCurrentAccount, account: withDeleted(companyAccountRow(testCompanyCurrentAccount, "Acme", "acme.com")),
			resolved: testCompanyNewAccount, wantRead: true, wantLookup: true, wantResolve: true, wantPatch: testCompanyNewAccount,
			wantResolved: [2]string{"Acme", "acme.com"},
		},
		{
			name: "same name on another record type resolves", wantRecorded: true, metadata: map[string]any{"organization": "Acme", "organization_domain": "acme-new.com"},
			current: testCompanyCurrentAccount, account: withRecordType(companyAccountRow(testCompanyCurrentAccount, "Acme", "acme.com"), "012SYNTHETICOTHER1"),
			resolved: testCompanyNewAccount, wantRead: true, wantLookup: true, wantResolve: true, wantPatch: testCompanyNewAccount,
			wantResolved: [2]string{"Acme", "acme-new.com"},
		},
		{
			name: "current account lookup error", metadata: map[string]any{"organization": "Acme", "organization_domain": "acme.com"},
			current: testCompanyCurrentAccount, accountErr: errors.New("synthetic database failure"),
			wantRead: true, wantLookup: true, wantLog: "failed to read current v1 account",
		},
		{
			name: "new company resolves to another account", wantRecorded: true, metadata: map[string]any{"organization": " Acme ", "organization_domain": " acme.com "},
			current: testCompanyCurrentAccount, account: companyAccountRow(testCompanyCurrentAccount, "Other Co", "other.com"),
			resolved: testCompanyNewAccount, wantRead: true, wantLookup: true, wantResolve: true, wantPatch: testCompanyNewAccount,
			wantResolved: [2]string{"Acme", "acme.com"}, wantLog: "synced v2 company to v1 account",
		},
		{
			name: "no current account resolves without lookup", wantRecorded: true, metadata: map[string]any{"organization": "Acme", "organization_domain": "acme.com"},
			resolved: testCompanyNewAccount, wantRead: true, wantResolve: true, wantPatch: testCompanyNewAccount,
			wantResolved: [2]string{"Acme", "acme.com"},
		},
		{
			name: "placeholder current account resolves without lookup", wantRecorded: true, metadata: map[string]any{"organization": "Acme", "organization_domain": "acme.com"},
			current: v1NoAccountSFID, resolved: testCompanyNewAccount, wantRead: true, wantResolve: true, wantPatch: testCompanyNewAccount,
			wantResolved: [2]string{"Acme", "acme.com"},
		},
		{
			name: "unresolved current account, resolved equals the 15-char current", wantRecorded: true, metadata: map[string]any{"organization": "Acme", "organization_domain": "acme.com"},
			current: testCompanyRealPair15, resolved: testCompanyRealPair18,
			wantRead: true, wantLookup: true, wantResolve: true, wantResolved: [2]string{"Acme", "acme.com"},
		},
		{
			name: "empty result", metadata: map[string]any{"organization": "Acme"},
			current: testCompanyCurrentAccount, account: companyAccountRow(testCompanyCurrentAccount, "Other Co", ""),
			wantRead: true, wantLookup: true, wantResolve: true, wantResolved: [2]string{"Acme", ""},
			wantLog: "did not resolve to a v1 account",
		},
		{
			name: "create conflict", metadata: map[string]any{"organization": "Acme", "organization_domain": "acme.com"},
			resolveErr: fmt.Errorf("%w: %w: %w", errV1OrgCreateFailed, errV1OrgCreateConflict, createErr),
			wantRead:   true, wantResolve: true, wantResolved: [2]string{"Acme", "acme.com"}, wantLog: "create conflicts with an existing org",
		},
		{
			name: "search failed", metadata: map[string]any{"organization": "Acme", "organization_domain": "acme.com"},
			resolveErr: fmt.Errorf("%w: %w", errV1OrgSearchFailed, errors.New("synthetic database failure")),
			wantRead:   true, wantResolve: true, wantResolved: [2]string{"Acme", "acme.com"}, wantLog: "v1 organization search failed",
		},
		{
			name: "create failed", metadata: map[string]any{"organization": "Acme", "organization_domain": "acme.com"},
			resolveErr: fmt.Errorf("%w: %w", errV1OrgCreateFailed, errors.New("status 400")),
			wantRead:   true, wantResolve: true, wantResolved: [2]string{"Acme", "acme.com"}, wantLog: "v1 organization create failed",
		},
		{
			name: "result is not 18 characters", metadata: map[string]any{"organization": "Acme", "organization_domain": "acme.com"},
			resolved: "lfshortid", wantRead: true, wantResolve: true, wantResolved: [2]string{"Acme", "acme.com"},
			wantLog: "not 18 characters",
		},
		{
			name: "result is a placeholder", metadata: map[string]any{"organization": "Acme", "organization_domain": "acme.com"},
			resolved: "001QP00000d1O8QYAU", wantRead: true, wantResolve: true, wantResolved: [2]string{"Acme", "acme.com"},
			wantLog: "individual placeholder",
		},
		{
			name: "user-service rejects the account", metadata: map[string]any{"organization": "Acme", "organization_domain": "acme.com"},
			resolved: testCompanyNewAccount, patchCode: http.StatusBadRequest,
			wantRead: true, wantResolve: true, wantPatch: testCompanyNewAccount, wantResolved: [2]string{"Acme", "acme.com"},
			wantLog: "failed to patch v1 user account",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, logs := setupCompanySyncTest(t, func(map[string]any) int {
				if tc.patchCode != 0 {
					return tc.patchCode
				}
				return http.StatusOK
			})
			var reads, lookups, resolves int
			lookupV1UserAccountIDFn = func(_ context.Context, gotSFID string) (string, error) {
				reads++
				if gotSFID != sfid {
					t.Errorf("account read sfid = %q, want %q", gotSFID, sfid)
				}
				return tc.current, tc.currentErr
			}
			lookupB2CAccountBySFIDFn = func(_ context.Context, gotSFID string) (*accountRow, error) {
				lookups++
				if want := normalizeAccountSFID(tc.current); gotSFID != want {
					t.Errorf("account lookup sfid = %q, want %q", gotSFID, want)
				}
				return tc.account, tc.accountErr
			}
			resolveV1OrgIDFn = func(ctx context.Context, name, website string) (string, error) {
				resolves++
				if got := [2]string{name, website}; got != tc.wantResolved {
					t.Errorf("resolve(name, website) = %q, want %q", got, tc.wantResolved)
				}
				if _, ok := ctx.Deadline(); !ok {
					t.Error("org resolution has no deadline")
				}
				return tc.resolved, tc.resolveErr
			}

			syncV1Company(t.Context(), logger, sfid, tc.metadata)

			if got := reads > 0; got != tc.wantRead {
				t.Errorf("account read = %d calls, want called=%v", reads, tc.wantRead)
			}
			if got := lookups > 0; got != tc.wantLookup {
				t.Errorf("account lookup = %d calls, want called=%v", lookups, tc.wantLookup)
			}
			if got := resolves > 0; got != tc.wantResolve {
				t.Errorf("org resolution = %d calls, want called=%v", resolves, tc.wantResolve)
			}
			paths, bodies := server.requests()
			if tc.wantPatch == "" {
				if len(bodies) != 0 {
					t.Fatalf("PATCH bodies = %v, want none", bodies)
				}
			} else {
				if len(bodies) != 1 {
					t.Fatalf("PATCH bodies = %v, want one", bodies)
				}
				want := map[string]any{"AccountID": tc.wantPatch}
				if len(bodies[0]) != 1 || bodies[0]["AccountID"] != tc.wantPatch {
					t.Errorf("PATCH body = %v, want exactly %v", bodies[0], want)
				}
				if paths[0] != "/user-service/v1/users/"+sfid {
					t.Errorf("PATCH path = %q", paths[0])
				}
			}
			if tc.wantLog != "" && !strings.Contains(logs.String(), tc.wantLog) {
				t.Errorf("logs lack %q:\n%s", tc.wantLog, logs.String())
			}
			entry, err := companySyncStore(t).Get(t.Context(), profileCompanySyncedKeyPrefix+sfid)
			if tc.wantRecorded {
				organization, _ := tc.metadata["organization"].(string)
				domain, _ := tc.metadata["organization_domain"].(string)
				want := profileCompanyFingerprint(strings.TrimSpace(organization), strings.TrimSpace(domain))
				if err != nil || string(entry.Value) != want {
					t.Errorf("synced company record = %q, %v; want %q", entry.Value, err, want)
				}
			} else if !errors.Is(err, ErrKeyNotFound) {
				t.Errorf("synced company record = %q, %v; want none", entry.Value, err)
			}
		})
	}
}

// TestSyncV1CompanyUnchangedSinceLastSync checks that a save whose company
// matches the last synced one leaves v1 alone, even when v1 now holds a
// placeholder the v1->Auth0 sync never wrote back (a v1-side clear).
func TestSyncV1CompanyUnchangedSinceLastSync(t *testing.T) {
	server, _ := setupCompanySyncTest(t, nil)
	const sfid = "003SYNTHETICUNC001"
	key := profileCompanySyncedKeyPrefix + sfid
	if _, err := mappingStore.Put(t.Context(), key, []byte(profileCompanyFingerprint("Acme", "acme.com"))); err != nil {
		t.Fatal(err)
	}

	// Case and URL form differ from the recorded company; it is the same one.
	syncV1Company(t.Context(), logger, sfid, map[string]any{"organization": " ACME ", "organization_domain": "https://www.acme.com/"})

	if _, bodies := server.requests(); len(bodies) != 0 {
		t.Fatalf("PATCH bodies = %v, want none", bodies)
	}

	// A different company is synced and replaces the record.
	lookupV1UserAccountIDFn = func(context.Context, string) (string, error) { return v1NoAccountSFID, nil }
	resolveV1OrgIDFn = func(context.Context, string, string) (string, error) { return testCompanyNewAccount, nil }
	syncV1Company(t.Context(), logger, sfid, map[string]any{"organization": "Beta", "organization_domain": "beta.example"})

	if _, bodies := server.requests(); len(bodies) != 1 || bodies[0]["AccountID"] != testCompanyNewAccount {
		t.Fatalf("PATCH bodies = %v, want one AccountID %q", bodies, testCompanyNewAccount)
	}
	entry, err := mappingStore.Get(t.Context(), key)
	if err != nil || string(entry.Value) != profileCompanyFingerprint("Beta", "beta.example") {
		t.Errorf("synced company record = %q, %v; want the Beta fingerprint", entry.Value, err)
	}
}

// TestSyncV1CompanyStoreErrors checks that a failed record read skips the
// sync, and a failed record write after a successful PATCH is only logged.
func TestSyncV1CompanyStoreErrors(t *testing.T) {
	const sfid = "003SYNTHETICERR001"
	metadata := map[string]any{"organization": "Acme", "organization_domain": "acme.com"}

	t.Run("read error skips the sync", func(t *testing.T) {
		server, logs := setupCompanySyncTest(t, nil)
		companySyncStore(t).nextGetErr = errors.New("synthetic store failure")

		syncV1Company(t.Context(), logger, sfid, metadata)

		if _, bodies := server.requests(); len(bodies) != 0 {
			t.Fatalf("PATCH bodies = %v, want none", bodies)
		}
		if !strings.Contains(logs.String(), "failed to read the last synced v2 company") {
			t.Errorf("logs lack the read failure:\n%s", logs.String())
		}
	})

	t.Run("write error after the PATCH is logged", func(t *testing.T) {
		server, logs := setupCompanySyncTest(t, nil)
		companySyncStore(t).nextPutErr = errors.New("synthetic store failure")
		lookupV1UserAccountIDFn = func(context.Context, string) (string, error) { return "", nil }
		resolveV1OrgIDFn = func(context.Context, string, string) (string, error) { return testCompanyNewAccount, nil }

		syncV1Company(t.Context(), logger, sfid, metadata)

		if _, bodies := server.requests(); len(bodies) != 1 {
			t.Fatalf("PATCH bodies = %v, want one", bodies)
		}
		if !strings.Contains(logs.String(), "failed to record the synced v2 company") {
			t.Errorf("logs lack the record failure:\n%s", logs.String())
		}
	})
}

// TestSyncV1CompanyPlaceholderIsKnown pins the clear target to a placeholder
// the rest of the helper (and the public profile) treats as no company.
func TestSyncV1CompanyPlaceholderIsKnown(t *testing.T) {
	if !isIndividualPlaceholderAccount(v1NoAccountSFID) {
		t.Fatalf("v1NoAccountSFID %q is not in v1IndividualPlaceholderAccountSFIDs", v1NoAccountSFID)
	}
	if normalizeAccountSFID(testCompanyRealPair15) != testCompanyRealPair18 {
		t.Fatalf("test fixture %q does not normalize to %q", testCompanyRealPair15, testCompanyRealPair18)
	}
}

func newProfileUpdatedMsg(t *testing.T, userID string, metadata map[string]any) *nats.Msg {
	t.Helper()
	data, err := json.Marshal(userProfileUpdatedEvent{UserID: userID, Principal: userID, Metadata: metadata, Timestamp: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	return &nats.Msg{Subject: "lfx.user_profile.updated", Data: data}
}

// TestHandleUserProfileUpdatedCompanyUsesLiveSnapshot checks that the company
// sync reads the live Auth0 snapshot inside the guard, not the event's
// embedded metadata, and runs before skills on the same snapshot.
func TestHandleUserProfileUpdatedCompanyUsesLiveSnapshot(t *testing.T) {
	server, _ := setupCompanySyncTest(t, nil)
	const sfid = "003SYNTHETICLIVE01"
	resolveV1UserSFIDByUsernameFn = func(context.Context, string) (string, error) { return sfid, nil }
	live := map[string]any{"organization": "Live Co", "organization_domain": "live.example"}
	resolveSkillsMetadataFn = func(context.Context, *slog.Logger, string, userProfileUpdatedEvent) map[string]any { return live }

	var order []string
	var companyMetadata, skillsMetadata map[string]any
	syncV1CompanyFn = func(_ context.Context, _ *slog.Logger, gotSFID string, metadata map[string]any) {
		if gotSFID != sfid {
			t.Errorf("company sfid = %q, want %q", gotSFID, sfid)
		}
		order = append(order, "company")
		companyMetadata = metadata
	}
	reconcileV1SkillsFn = func(_ context.Context, _ string, metadata map[string]any) error {
		order = append(order, "skills")
		skillsMetadata = metadata
		return nil
	}

	handleUserProfileUpdated(newProfileUpdatedMsg(t, "user-live-snapshot", map[string]any{"organization": "Event Co"}))

	if strings.Join(order, ",") != "company,skills" {
		t.Fatalf("order = %v, want company then skills", order)
	}
	if companyMetadata["organization"] != "Live Co" || skillsMetadata["organization"] != "Live Co" {
		t.Errorf("company got %v, skills got %v; both want the live snapshot", companyMetadata, skillsMetadata)
	}
	if _, bodies := server.requests(); len(bodies) != 0 {
		t.Errorf("PATCH bodies = %v, want none (organization is not a top-level field)", bodies)
	}
}

// TestHandleUserProfileUpdatedCompanySeparatePatch checks that the account is
// written with its own PATCH after the top-level one, so a rejected account
// leaves job title and bio synced (AC-3).
func TestHandleUserProfileUpdatedCompanySeparatePatch(t *testing.T) {
	server, logs := setupCompanySyncTest(t, func(body map[string]any) int {
		if _, ok := body["AccountID"]; ok {
			return http.StatusBadRequest
		}
		return http.StatusOK
	})
	const sfid = "003SYNTHETICSEP001"
	resolveV1UserSFIDByUsernameFn = func(context.Context, string) (string, error) { return sfid, nil }
	resolveSkillsMetadataFn = func(_ context.Context, _ *slog.Logger, _ string, event userProfileUpdatedEvent) map[string]any {
		return event.Metadata
	}
	reconcileV1SkillsFn = func(context.Context, string, map[string]any) error { return nil }
	lookupV1UserAccountIDFn = func(context.Context, string) (string, error) { return "", nil }
	resolveV1OrgIDFn = func(context.Context, string, string) (string, error) { return testCompanyNewAccount, nil }

	handleUserProfileUpdated(newProfileUpdatedMsg(t, "user-separate-patch", map[string]any{
		"job_title":           "Engineer",
		"bio":                 "About me",
		"organization":        "Acme",
		"organization_domain": "acme.com",
	}))

	_, bodies := server.requests()
	if len(bodies) != 2 {
		t.Fatalf("PATCH bodies = %v, want the profile PATCH then the account PATCH", bodies)
	}
	if bodies[0]["Title"] != "Engineer" || bodies[0]["Bio"] != "About me" {
		t.Errorf("profile PATCH = %v, want Title and Bio", bodies[0])
	}
	if _, ok := bodies[0]["AccountID"]; ok {
		t.Errorf("profile PATCH = %v carries AccountID", bodies[0])
	}
	if len(bodies[1]) != 1 || bodies[1]["AccountID"] != testCompanyNewAccount {
		t.Errorf("account PATCH = %v, want exactly AccountID %q", bodies[1], testCompanyNewAccount)
	}
	for _, want := range []string{"synced v2 profile to v1 user-service", "failed to patch v1 user account"} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("logs lack %q:\n%s", want, logs.String())
		}
	}
}

// accountIDTestRows serves one accountid column through the staff contact
// test connector (reconcile_project_staff_db_test.go).
type accountIDTestRows struct{ values []string }

func (*accountIDTestRows) Columns() []string { return []string{"coalesce"} }
func (*accountIDTestRows) Close() error      { return nil }
func (r *accountIDTestRows) Next(values []driver.Value) error {
	if len(r.values) == 0 {
		return io.EOF
	}
	values[0] = r.values[0]
	r.values = r.values[1:]
	return nil
}

func TestDBLookupV1UserAccountID(t *testing.T) {
	queryFailure := errors.New("synthetic database failure")
	for _, tc := range []struct {
		name     string
		rows     []string
		queryErr error
		want     string
		wantErr  error
	}{
		{name: "account set", rows: []string{testCompanyRealPair15}, want: testCompanyRealPair15},
		{name: "no account", rows: []string{""}},
		{name: "no live row"},
		{name: "database error", queryErr: queryFailure, wantErr: queryFailure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			connector := &staffContactTestConnector{query: func(ctx context.Context, query string) (driver.Rows, error) {
				calls++
				if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > v1DBQueryTimeout {
					t.Error("account query has no bounded deadline")
				}
				for _, fragment := range []string{"COALESCE(mu.accountid, '')", "salesforce.merged_user AS mu", "mu.sfid = '003SYNTHETICUSR001'", "mu.isdeleted IS NOT TRUE", "LIMIT 1"} {
					if !strings.Contains(query, fragment) {
						t.Errorf("query lacks %q: %s", fragment, query)
					}
				}
				if tc.queryErr != nil {
					return nil, tc.queryErr
				}
				return &accountIDTestRows{values: append([]string(nil), tc.rows...)}, nil
			}}
			original := v1DB
			v1DB = bun.NewDB(sql.OpenDB(connector), pgdialect.New())
			t.Cleanup(func() {
				_ = v1DB.Close()
				v1DB = original
			})
			got, err := dbLookupV1UserAccountID(t.Context(), "003SYNTHETICUSR001")
			if got != tc.want || !errors.Is(err, tc.wantErr) || calls != 1 {
				t.Fatalf("dbLookupV1UserAccountID = %q, %v; want %q, %v; query calls=%d", got, err, tc.want, tc.wantErr, calls)
			}
			if got, err := dbLookupV1UserAccountID(t.Context(), ""); got != "" || err != nil || calls != 1 {
				t.Fatal("blank sfid should not query the database")
			}
		})
	}
}
