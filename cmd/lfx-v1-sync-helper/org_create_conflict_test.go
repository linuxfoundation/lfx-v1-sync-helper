// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	committeeservice "github.com/linuxfoundation/lfx-v2-committee-service/gen/committee_service"
	"github.com/uptrace/bun"
)

const (
	conflictTestMemberUID    = "00000000-0000-4000-8000-0000000000e2"
	conflictTestCommitteeUID = "00000000-0000-4000-8000-0000000000c2"
	conflictTestOrgSFID      = "001000000000002AAA"
)

// Organization Service POST /v1/orgs 409 bodies, as its handlers and
// swagger.ErrorHandler write them.
const (
	conflictBodyWebsite    = `{"Code":"409","Message":"organization-service - website already exists: conflict","XRequestID":"00000000-0000-4000-8000-000000000001"}`
	conflictBodyName       = `{"Code":"409","Message":"organization-service - name already exists: conflict","XRequestID":"00000000-0000-4000-8000-000000000002"}`
	conflictBodyOrgExists  = `{"Code":"409","Message":"organization exists","XRequestID":"00000000-0000-4000-8000-000000000003"}`
	conflictBodyPending    = `{"Code":"409","Message":"This organisation already exists and waiting for its approval","XRequestID":"00000000-0000-4000-8000-000000000004"}`
	conflictBodyClearbit   = `{"Code":"409","Message":"organization-service - the website provided is linked to another existing organization: Example Holdings Inc: conflict","XRequestID":"00000000-0000-4000-8000-000000000005"}`
	conflictBodyConcurrent = `{"Code":"409","Message":"the same organization is being created at the same time","XRequestID":"00000000-0000-4000-8000-000000000006"}`
	badRequestBody         = `{"Code":"400","Message":"organization-service - something failed","XRequestID":"00000000-0000-4000-8000-000000000007"}`
)

// orgResolutionStub replaces the v1 org domain search, the Organization
// Service create, and the create conflict account query for one test, and
// records how they were called.
type orgResolutionStub struct {
	domainSearches int
	creates        int
	conflictFinds  int
	findWebsite    string
	findNames      []string
	findExclude    []string
}

func stubOrgResolution(t *testing.T, createErr error, rows []accountRow, findErr error) *orgResolutionStub {
	t.Helper()
	stub := &orgResolutionStub{}
	origDomain, origCreate, origFind := searchV1B2CAccountByDomainFn, createV1OrgInOrgSvcFn, findAccountsForOrgCreateConflictFn
	t.Cleanup(func() {
		searchV1B2CAccountByDomainFn, createV1OrgInOrgSvcFn, findAccountsForOrgCreateConflictFn = origDomain, origCreate, origFind
	})
	searchV1B2CAccountByDomainFn = func(_ context.Context, domain string) (string, error) {
		if domain != "example.com" {
			t.Errorf("domain search for %q, want example.com", domain)
		}
		stub.domainSearches++
		return "", nil
	}
	createV1OrgInOrgSvcFn = func(context.Context, string, string) (*V1Organization, error) {
		stub.creates++
		if createErr != nil {
			return nil, createErr
		}
		return &V1Organization{ID: "001000000000009AAA"}, nil
	}
	findAccountsForOrgCreateConflictFn = func(_ context.Context, website string, names, exclude []string) ([]accountRow, error) {
		stub.conflictFinds++
		stub.findWebsite, stub.findNames, stub.findExclude = website, names, exclude
		return rows, findErr
	}
	return stub
}

// captureLogs sends the package logger to a buffer for one test.
func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	orig := logger
	logger = slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	t.Cleanup(func() { logger = orig })
	return &buf
}

// sqlTime returns a valid createddate on January 1 of year.
func sqlTime(year int) sql.NullTime {
	return sql.NullTime{Time: time.Date(year, 1, 1, 0, 0, 0, 0, time.UTC), Valid: true}
}

func createStatusErr(status int, body string) error {
	return &v1OrgCreateStatusError{StatusCode: status, Name: "Example Org", Website: "https://example.com", Body: body}
}

// TestCreateV1OrgInOrgSvcStatusError verifies that a rejected create returns
// the status error resolveV1OrgID classifies.
func TestCreateV1OrgInOrgSvcStatusError(t *testing.T) {
	setupSyncTest(t, http.StatusConflict, conflictBodyName)
	_, err := createV1OrgInOrgSvc(t.Context(), "Example Org", "https://example.com")
	conflict := v1OrgCreateConflict(err)
	if conflict == nil || conflict.message() != "organization-service - name already exists: conflict" {
		t.Fatalf("createV1OrgInOrgSvc() error = %v; want a 409 status error with the body message", err)
	}
}

func TestV1OrgCreateConflict(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "409", err: createStatusErr(http.StatusConflict, conflictBodyWebsite), want: true},
		{name: "wrapped 409", err: errors.Join(errors.New("context"), createStatusErr(http.StatusConflict, conflictBodyName)), want: true},
		{name: "400 is not a conflict", err: createStatusErr(http.StatusBadRequest, badRequestBody)},
		{name: "500 is not a conflict", err: createStatusErr(http.StatusInternalServerError, "already exists")},
		{name: "transport error", err: errors.New("failed to send org create request: connection reset")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := v1OrgCreateConflict(tt.err) != nil; got != tt.want {
				t.Fatalf("v1OrgCreateConflict(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}

func TestClearbitConflictName(t *testing.T) {
	tests := map[string]string{
		"organization-service - the website provided is linked to another existing organization: Example Holdings Inc: conflict": "Example Holdings Inc",
		"the website provided is linked to another existing organization: Example: Holdings":                                     "Example: Holdings",
		"organization-service - name already exists: conflict":                                                                   "",
		"": "",
	}
	for message, want := range tests {
		if got := clearbitConflictName(message); got != want {
			t.Errorf("clearbitConflictName(%q) = %q, want %q", message, got, want)
		}
	}
}

// TestTrimV1OrgServiceWebsite pins the mirror of the Organization Service's
// TrimWebsiteValue and trimmedWebsiteField.
func TestTrimV1OrgServiceWebsite(t *testing.T) {
	for in, want := range map[string]string{
		"https://www.Example.com/about": "example.com",
		"example.com":                   "example.com",
		"http://example.com:8080/":      "example.com:8080",
		"WWW.example.com":               "example.com",
		"https://sub.example.com":       "sub.example.com",
	} {
		if got := trimV1OrgServiceWebsite(in); got != want {
			t.Errorf("trimV1OrgServiceWebsite(%q) = %q, want %q", in, got, want)
		}
	}
	for in, want := range map[string]string{
		"https://www.example.com/": "example.com",
		"http://example.com//":     "example.com",
		"example.com/about":        "example.com/about",
		"Example.com":              "Example.com",
		// The service trims no whitespace from stored values, so neither
		// does the mirror (see v1OrgServiceTrimmedWebsiteSQL).
		"\u00a0https://example.com/": "\u00a0example.com",
	} {
		if got := v1OrgServiceTrimmedWebsite(in); got != want {
			t.Errorf("v1OrgServiceTrimmedWebsite(%q) = %q, want %q", in, got, want)
		}
	}
}

// TestV1OrgServiceTrimmedWebsiteSQL pins the SQL mirror of the Organization
// Service's trimmedWebsiteField and checks that it binds no placeholder.
func TestV1OrgServiceTrimmedWebsiteSQL(t *testing.T) {
	db := testBunDB(t)
	got := db.NewSelect().ColumnExpr(v1OrgServiceTrimmedWebsiteSQL("a.website")+" = ?", "example.com").String()
	want := `SELECT RTRIM(REPLACE(REPLACE(REPLACE(a.website, 'https://', ''), 'http://', ''), 'www.', ''), '/') = 'example.com'`
	if got != want {
		t.Errorf("query =\n%s\nwant\n%s", got, want)
	}
}

// TestOrgCreateConflictQueryOrdersWebsiteMatchesFirst pins the conflict
// query: website matches are ordered before the limit, so name-only matches
// cannot crowd them out, then B2B-backed accounts. The website comparison
// trims no whitespace, like the Organization Service, and the filter is the
// service's uniqueness checks (ordering is the only addition).
func TestOrgCreateConflictQueryOrdersWebsiteMatchesFirst(t *testing.T) {
	db := testBunDB(t)
	base := func() *bun.SelectQuery {
		return db.NewSelect().ColumnExpr("a.sfid").TableExpr("salesforce.account AS a")
	}
	trimmed := func(column string) string {
		return `RTRIM(REPLACE(REPLACE(REPLACE(` + column + `, 'https://', ''), 'http://', ''), 'www.', ''), '/')`
	}
	b2b := `(a.sfid_b2b IS NOT NULL AND btrim(a.sfid_b2b, ` + whitespaceTrimSetSQL + `) <> '')`
	got := orgCreateConflictQuery(base(), "example.com", []string{"example org"}, []string{"001000000000001AAA"}).String()
	want := `SELECT a.sfid FROM salesforce.account AS a WHERE (a.isdeleted = false) AND ((` +
		trimmed("a.website") + ` = 'example.com') OR (` + trimmed("a.account_domain__c") + ` = 'example.com') OR (lower(a.name) IN ('example org'))) ` +
		`AND (a.sfid NOT IN ('001000000000001AAA')) ` +
		`ORDER BY (` + trimmed("a.website") + ` = 'example.com' OR ` + trimmed("a.account_domain__c") + ` = 'example.com') DESC NULLS LAST, ` +
		b2b + ` DESC, a.createddate ASC NULLS LAST, a.sfid ASC LIMIT 100`
	if got != want {
		t.Errorf("query =\n%s\nwant\n%s", got, want)
	}

	got = orgCreateConflictQuery(base(), "", []string{"example org"}, nil).String()
	want = `SELECT a.sfid FROM salesforce.account AS a WHERE (a.isdeleted = false) AND ((lower(a.name) IN ('example org'))) ` +
		`ORDER BY ` + b2b + ` DESC, a.createddate ASC NULLS LAST, a.sfid ASC LIMIT 100`
	if got != want {
		t.Errorf("name-only query =\n%s\nwant\n%s", got, want)
	}
}

// TestResolveOrgIDOrFallbackBoundsHungCreate verifies that a hung
// Organization Service create gives up at the org resolution deadline,
// leaving the handler context alive for the member write: before the final
// delivery the error takes the delayed NAK, on it the member has no org.
func TestResolveOrgIDOrFallbackBoundsHungCreate(t *testing.T) {
	for _, final := range []bool{false, true} {
		t.Run(map[bool]string{false: "before final delivery", true: "final delivery"}[final], func(t *testing.T) {
			captureLogs(t)
			stubOrgResolution(t, nil, nil, nil)
			createV1OrgInOrgSvcFn = func(ctx context.Context, _, _ string) (*V1Organization, error) {
				<-ctx.Done()
				return nil, fmt.Errorf("failed to send org create request: %w", ctx.Err())
			}
			origTimeout, origReserve := orgResolutionTimeout, orgResolutionReserve
			t.Cleanup(func() { orgResolutionTimeout, orgResolutionReserve = origTimeout, origReserve })
			orgResolutionTimeout, orgResolutionReserve = time.Hour, 5*time.Second

			// The handler deadline leaves the org resolution 50 ms.
			ctx, cancel := context.WithTimeout(t.Context(), orgResolutionReserve+50*time.Millisecond)
			defer cancel()
			if final {
				ctx = withFinalCommitteeEventDelivery(ctx)
			}
			data := conflictTestMemberEventData()
			org := data["organization"].(map[string]any)
			got, err := resolveOrgIDOrFallback(ctx, data, "", org["name"].(string), org["website"].(string))
			if ctx.Err() != nil {
				t.Fatalf("handler context ended (%v); want time left for the member write", ctx.Err())
			}
			if final {
				if err != nil || got != "" {
					t.Fatalf("resolveOrgIDOrFallback() = %q, %v; want no organization and no error", got, err)
				}
				return
			}
			if !errors.Is(err, errV1OrgCreateFailed) || !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("resolveOrgIDOrFallback() error = %v; want errV1OrgCreateFailed wrapping the deadline", err)
			}
		})
	}
}

// TestOrgResolutionContextDeadline checks the org resolution deadline:
// orgResolutionTimeout, or orgResolutionReserve before the caller's
// deadline when that is sooner, and never later than the caller's.
func TestOrgResolutionContextDeadline(t *testing.T) {
	origTimeout, origReserve := orgResolutionTimeout, orgResolutionReserve
	t.Cleanup(func() { orgResolutionTimeout, orgResolutionReserve = origTimeout, origReserve })
	orgResolutionTimeout, orgResolutionReserve = 25*time.Second, 30*time.Second
	tests := []struct {
		name     string
		parent   time.Duration // 0: no deadline
		wantLeft time.Duration
	}{
		{name: "no caller deadline", wantLeft: 25 * time.Second},
		{name: "ample caller deadline", parent: 65 * time.Second, wantLeft: 25 * time.Second},
		{name: "short caller deadline", parent: 40 * time.Second, wantLeft: 10 * time.Second},
		{name: "caller deadline inside the reserve", parent: 20 * time.Second, wantLeft: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			parent := t.Context()
			if tt.parent > 0 {
				var cancel context.CancelFunc
				parent, cancel = context.WithTimeout(parent, tt.parent)
				defer cancel()
			}
			ctx, cancel := orgResolutionContext(parent)
			defer cancel()
			deadline, ok := ctx.Deadline()
			if !ok {
				t.Fatal("org resolution context has no deadline")
			}
			if left := time.Until(deadline); left > tt.wantLeft || left < tt.wantLeft-time.Second {
				t.Fatalf("deadline in %v, want about %v", left, tt.wantLeft)
			}
		})
	}
}

// TestResolveOrgIDAccountLookupError verifies that a database error in the
// live account lookup of an SFID-shaped id takes the org search retry.
func TestResolveOrgIDAccountLookupError(t *testing.T) {
	errDB := errors.New("connection refused")
	orig := lookupLiveV1B2CAccountSFIDFn
	t.Cleanup(func() { lookupLiveV1B2CAccountSFIDFn = orig })
	lookupLiveV1B2CAccountSFIDFn = func(context.Context, string) (*liveV1Account, error) { return nil, errDB }
	_, err := resolveOrgID(t.Context(), conflictTestOrgSFID, "Example Org", "https://example.com")
	if !errors.Is(err, errV1OrgSearchFailed) || !errors.Is(err, errDB) {
		t.Fatalf("resolveOrgID() error = %v; want errV1OrgSearchFailed wrapping the database error", err)
	}
}

// TestResolveV1OrgIDCreateConflict covers resolveV1OrgID after the
// Organization Service rejects a create with each of its 409 messages and
// with other errors.
func TestResolveV1OrgIDCreateConflict(t *testing.T) {
	errDB := errors.New("connection refused")
	byWebsite := accountRow{ID: conflictTestOrgSFID, Name: nullString("Example Organization"), Website: nullString("https://www.example.com/")}
	byDomain := accountRow{ID: conflictTestOrgSFID, Name: nullString("Example Organization"), Website: nullString("example.net"), Domain: nullString("example.com")}
	byName := accountRow{ID: conflictTestOrgSFID, Name: nullString("EXAMPLE ORG"), Website: nullString("example.org")}
	byClearbitName := accountRow{ID: conflictTestOrgSFID, Name: nullString("Example Holdings Inc"), Website: nullString("example-holdings.example")}
	tests := []struct {
		name         string
		createErr    error
		rows         []accountRow
		findErr      error
		want         string
		wantNames    []string
		wantFailed   bool
		wantConflict bool
		wantFind     int
	}{
		{name: "website already exists, found by website", createErr: createStatusErr(http.StatusConflict, conflictBodyWebsite), rows: []accountRow{byWebsite}, want: conflictTestOrgSFID, wantNames: []string{"Example Org"}, wantFind: 1},
		{name: "website already exists, found by primary domain", createErr: createStatusErr(http.StatusConflict, conflictBodyWebsite), rows: []accountRow{byDomain}, want: conflictTestOrgSFID, wantNames: []string{"Example Org"}, wantFind: 1},
		{name: "name already exists, found by name", createErr: createStatusErr(http.StatusConflict, conflictBodyName), rows: []accountRow{byName}, want: conflictTestOrgSFID, wantNames: []string{"Example Org"}, wantFind: 1},
		{name: "organization exists, found by name", createErr: createStatusErr(http.StatusConflict, conflictBodyOrgExists), rows: []accountRow{byName}, want: conflictTestOrgSFID, wantNames: []string{"Example Org"}, wantFind: 1},
		{name: "pending approval, found by name", createErr: createStatusErr(http.StatusConflict, conflictBodyPending), rows: []accountRow{byName}, want: conflictTestOrgSFID, wantNames: []string{"Example Org"}, wantFind: 1},
		{name: "clearbit name, found by domain", createErr: createStatusErr(http.StatusConflict, conflictBodyClearbit), rows: []accountRow{byDomain}, want: conflictTestOrgSFID, wantNames: []string{"Example Org", "Example Holdings Inc"}, wantFind: 1},
		{name: "clearbit name, found by legal name", createErr: createStatusErr(http.StatusConflict, conflictBodyClearbit), rows: []accountRow{byClearbitName}, want: conflictTestOrgSFID, wantNames: []string{"Example Org", "Example Holdings Inc"}, wantFind: 1},
		{name: "conflict not found", createErr: createStatusErr(http.StatusConflict, conflictBodyName), wantNames: []string{"Example Org"}, wantFailed: true, wantConflict: true, wantFind: 1},
		{name: "conflict search error is transient", createErr: createStatusErr(http.StatusConflict, conflictBodyWebsite), findErr: errDB, wantNames: []string{"Example Org"}, wantFind: 1},
		{name: "concurrent create retries without a search", createErr: createStatusErr(http.StatusConflict, conflictBodyConcurrent), wantFailed: true},
		{name: "server error is not a conflict", createErr: createStatusErr(http.StatusBadGateway, "bad gateway"), wantFailed: true},
		{name: "bad request is not a conflict", createErr: createStatusErr(http.StatusBadRequest, badRequestBody), wantFailed: true},
		{name: "transport error", createErr: errors.New("failed to send org create request: connection reset"), wantFailed: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			captureLogs(t)
			stub := stubOrgResolution(t, tt.createErr, tt.rows, tt.findErr)
			got, err := resolveV1OrgID(t.Context(), "Example Org", "https://example.com")
			if got != tt.want {
				t.Errorf("resolveV1OrgID() = %q, want %q", got, tt.want)
			}
			wantErr := tt.wantFailed || tt.findErr != nil
			if (err != nil) != wantErr {
				t.Fatalf("resolveV1OrgID() error = %v, want error %v", err, wantErr)
			}
			if errors.Is(err, errV1OrgCreateFailed) != tt.wantFailed || errors.Is(err, errV1OrgCreateConflict) != tt.wantConflict {
				t.Errorf("error %v: failed=%v conflict=%v; want failed=%v conflict=%v", err,
					errors.Is(err, errV1OrgCreateFailed), errors.Is(err, errV1OrgCreateConflict), tt.wantFailed, tt.wantConflict)
			}
			if tt.findErr != nil && (!errors.Is(err, tt.findErr) || !errors.Is(err, errV1OrgSearchFailed)) {
				t.Errorf("error %v does not wrap the search error and errV1OrgSearchFailed", err)
			}
			if stub.creates != 1 || stub.domainSearches != 1 || stub.conflictFinds != tt.wantFind {
				t.Errorf("creates=%d domain searches=%d conflict finds=%d; want 1, 1, %d",
					stub.creates, stub.domainSearches, stub.conflictFinds, tt.wantFind)
			}
			if tt.wantFind == 0 {
				return
			}
			if stub.findWebsite != "example.com" || !reflect.DeepEqual(stub.findNames, tt.wantNames) ||
				!reflect.DeepEqual(stub.findExclude, v1IndividualPlaceholderAccountSFIDs) {
				t.Errorf("conflict find website=%q names=%v exclude=%v; want example.com, %v, the individual placeholders",
					stub.findWebsite, stub.findNames, stub.findExclude, tt.wantNames)
			}
		})
	}
}

// TestFindV1OrgAfterCreateConflictRanking verifies that a website match
// ranks above a name-only match, that ties use
// compareAccountsForDomainMatch, and that several matches are logged at WARN.
func TestFindV1OrgAfterCreateConflictRanking(t *testing.T) {
	logs := captureLogs(t)
	older := accountRow{ID: "001000000000001AAA", Name: nullString("Example Org"), Website: nullString("example.org"), CreatedDate: sqlTime(2010)}
	websiteNewer := accountRow{ID: "001000000000005AAA", Name: nullString("Example Organization"), Website: nullString("https://example.com"), CreatedDate: sqlTime(2020)}
	websiteOlder := accountRow{ID: "001000000000004AAA", Name: nullString("Example Co"), Domain: nullString("example.com"), CreatedDate: sqlTime(2015)}
	stubOrgResolution(t, nil, []accountRow{older, websiteNewer, websiteOlder}, nil)

	got, err := findV1OrgAfterCreateConflict(t.Context(), "Example Org", "https://example.com", "")
	if err != nil || got != websiteOlder.ID {
		t.Fatalf("findV1OrgAfterCreateConflict() = %q, %v; want the oldest website match %s", got, err, websiteOlder.ID)
	}
	out := logs.String()
	for _, want := range []string{"level=WARN", "several accounts match the website or name", older.ID, websiteNewer.ID, websiteOlder.ID} {
		if !strings.Contains(out, want) {
			t.Errorf("logs missing %q:\n%s", want, out)
		}
	}
}

// conflictTestMemberEventData is the member as an lfx.committee_member.updated
// indexer event body carries it, uid and committee_uid included.
func conflictTestMemberEventData() map[string]any {
	return map[string]any{
		"uid":           conflictTestMemberUID,
		"committee_uid": conflictTestCommitteeUID,
		"email":         "first.last@example.com",
		"first_name":    "First",
		"last_name":     "Last",
		"organization":  map[string]any{"name": "Example Org", "website": "https://example.com"},
	}
}

// stubConflictTestMember makes committee-service return the conflict test
// member, so the create path reads it through currentMemberCreateData; the
// uid and committee_uid in its data come from there, not from a fixture.
func stubConflictTestMember(t *testing.T) {
	t.Helper()
	origFetch, origRead := fetchMemberForCreate, readMemberCreateData
	t.Cleanup(func() { fetchMemberForCreate, readMemberCreateData = origFetch, origRead })
	readMemberCreateData = currentMemberCreateData
	fetchMemberForCreate = func(_ context.Context, committeeUID, uid string) (*committeeservice.CommitteeMemberFullWithReadonlyAttributes, string, error) {
		if committeeUID != conflictTestCommitteeUID || uid != conflictTestMemberUID {
			t.Errorf("fetched member %s/%s, want %s/%s", committeeUID, uid, conflictTestCommitteeUID, conflictTestMemberUID)
		}
		return &committeeservice.CommitteeMemberFullWithReadonlyAttributes{
			UID: ptr(uid), CommitteeUID: ptr(committeeUID), Email: ptr("first.last@example.com"),
			FirstName: ptr("First"), LastName: ptr("Last"),
			Organization: &struct {
				ID      *string
				Name    *string
				Website *string
			}{Name: ptr("Example Org"), Website: ptr("https://example.com")},
		}, "1", nil
	}
}

// TestCommitteeEventsHandlerOrgResolutionFailure drives an org resolution
// failure on the member create path through the committee-events handler:
// before the final delivery a failed create (unresolved conflict, concurrent
// create, or other) or a database error in the domain search or the
// conflict re-search is retried with the delayed NAK; on the final delivery
// the member proceeds without an organization, is ACKed, and the fallback is
// logged at WARN with the member and organization. The member's ids come
// from currentMemberCreateData.
func TestCommitteeEventsHandlerOrgResolutionFailure(t *testing.T) {
	errDB := errors.New("connection refused")
	tests := []struct {
		name         string
		createErr    error
		searchErr    error
		findErr      error
		deliveries   uint64
		wantNakDelay bool
		wantFallback string
	}{
		{name: "domain search error before final delivery", searchErr: errDB, deliveries: 1, wantNakDelay: true},
		{name: "domain search error on final delivery", searchErr: errDB, deliveries: 3, wantFallback: "search failed with a database error"},
		{name: "conflict search error before final delivery", createErr: createStatusErr(http.StatusConflict, conflictBodyName), findErr: errDB, deliveries: 2, wantNakDelay: true},
		{name: "conflict search error on final delivery", createErr: createStatusErr(http.StatusConflict, conflictBodyName), findErr: errDB, deliveries: 3, wantFallback: "search failed with a database error"},
		{name: "conflict before final delivery", createErr: createStatusErr(http.StatusConflict, conflictBodyName), deliveries: 1, wantNakDelay: true},
		{name: "conflict on final delivery", createErr: createStatusErr(http.StatusConflict, conflictBodyName), deliveries: 3, wantFallback: "create conflicts with an existing org"},
		{name: "concurrent create before final delivery", createErr: createStatusErr(http.StatusConflict, conflictBodyConcurrent), deliveries: 2, wantNakDelay: true},
		{name: "concurrent create on final delivery", createErr: createStatusErr(http.StatusConflict, conflictBodyConcurrent), deliveries: 3, wantFallback: "could not be resolved on the final delivery"},
		{name: "server error before final delivery", createErr: createStatusErr(http.StatusBadGateway, ""), deliveries: 2, wantNakDelay: true},
		{name: "server error on final delivery", createErr: createStatusErr(http.StatusBadGateway, ""), deliveries: 3, wantFallback: "could not be resolved on the final delivery"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := captureLogs(t)
			stubOrgResolution(t, tt.createErr, nil, tt.findErr)
			if tt.searchErr != nil {
				searchV1B2CAccountByDomainFn = func(context.Context, string) (string, error) { return "", tt.searchErr }
			}
			stubConflictTestMember(t)
			var gotOrgID string
			proc := func(ctx context.Context, _ string, _ []byte) error {
				data, err := currentMemberCreateData(ctx, conflictTestCommitteeUID, conflictTestMemberUID)
				if err != nil {
					t.Fatalf("currentMemberCreateData: %v", err)
				}
				orgID, err := resolveOrgIDFromEventData(ctx, data)
				gotOrgID = orgID
				return err
			}
			msg := &fakeMsg{subject: "lfx.committee_member.created", deliveries: tt.deliveries}
			newCommitteeEventsIngestHandler(proc, proc, proc)(msg)

			if tt.wantNakDelay {
				if msg.ackCalls != 0 || msg.nakCalls != 1 || msg.nakDelay != committeeEventsMappingRetryDelay {
					t.Fatalf("ack=%d nak=%d delay=%v; want one delayed NAK", msg.ackCalls, msg.nakCalls, msg.nakDelay)
				}
				return
			}
			if msg.ackCalls != 1 || msg.nakCalls != 0 || gotOrgID != "" {
				t.Fatalf("ack=%d nak=%d org=%q; want ACK without an organization", msg.ackCalls, msg.nakCalls, gotOrgID)
			}
			out := logs.String()
			for _, want := range []string{"level=WARN", tt.wantFallback, "member_uid=" + conflictTestMemberUID, "committee_uid=" + conflictTestCommitteeUID, "organization_name=\"Example Org\"", "organization_website=https://example.com"} {
				if !strings.Contains(out, want) {
					t.Errorf("logs missing %q:\n%s", want, out)
				}
			}
			if strings.Contains(out, "retries exhausted") {
				t.Errorf("logs report exhausted retries for a member synced without an organization:\n%s", out)
			}
		})
	}
}

// TestSyncCommitteeMemberCreateToV1OrgCreateConflict verifies the member
// create path: an unresolved org conflict retries before the final delivery
// without POSTing the member, and on the final delivery POSTs the member
// with no OrganizationID.
func TestSyncCommitteeMemberCreateToV1OrgCreateConflict(t *testing.T) {
	const (
		projectSFID   = "a0a000000000001AAA"
		committeeSFID = "a0a000000000002AAA"
	)
	path := "/project-service/v2/projects/" + projectSFID + "/committees/" + committeeSFID + "/members"
	for _, final := range []bool{false, true} {
		t.Run(map[bool]string{false: "before final delivery", true: "final delivery"}[final], func(t *testing.T) {
			h := setupSyncTest(t, http.StatusOK, `{"ID":"11111111-2222-3333-4444-555555555556","MemberID":"lfContactSFID00002"}`)
			logs := captureLogs(t)
			stubOrgResolution(t, createStatusErr(http.StatusConflict, conflictBodyName), nil, nil)
			origResolve, origHeld := resolveV1UserSFIDByEmailFn, v1EmailHeldByAnyRowFn
			t.Cleanup(func() { resolveV1UserSFIDByEmailFn, v1EmailHeldByAnyRowFn = origResolve, origHeld })
			resolveV1UserSFIDByEmailFn = func(context.Context, string) (string, error) { return "", nil }
			v1EmailHeldByAnyRowFn = func(context.Context, string) (bool, error) { return false, nil }
			stubConflictTestMember(t)

			ctx := t.Context()
			if final {
				ctx = withFinalCommitteeEventDelivery(ctx)
			}
			err := syncCommitteeMemberCreateToV1(ctx, conflictTestMemberUID, conflictTestCommitteeUID, projectSFID, committeeSFID, nil)
			requests := h.recordedRequests()
			if !final {
				if !errors.Is(err, errV1OrgCreateConflict) || len(requests) != 0 {
					t.Fatalf("err = %v, requests = %+v; want the conflict error and no member POST", err, requests)
				}
				return
			}
			if err != nil {
				t.Fatalf("syncCommitteeMemberCreateToV1: %v", err)
			}
			// currentMemberCreateData sends an empty role and voting status
			// as v1NoRole and v1NoVotingStatus; there is no OrganizationID.
			want := map[string]any{"Email": "first.last@example.com", "FirstName": "First", "LastName": "Last", "Role": v1NoRole, "VotingStatus": v1NoVotingStatus}
			if len(requests) != 1 || requests[0].Method != http.MethodPost || requests[0].Path != path || !reflect.DeepEqual(requests[0].Body, want) {
				t.Fatalf("requests = %+v; want one POST %s with body %v", requests, path, want)
			}
			out := logs.String()
			for _, want := range []string{"create conflicts with an existing org", "member_uid=" + conflictTestMemberUID, "committee_uid=" + conflictTestCommitteeUID} {
				if !strings.Contains(out, want) {
					t.Errorf("logs missing %q:\n%s", want, out)
				}
			}
		})
	}
}

// TestSyncCommitteeMemberUpdateToV1OrgFallbackKeepsAccount verifies that an
// update synced without an organization omits OrganizationID from the PATCH,
// which leaves the v1 member's existing account in place.
func TestSyncCommitteeMemberUpdateToV1OrgFallbackKeepsAccount(t *testing.T) {
	h := setupSyncTest(t, http.StatusOK, `{}`)
	captureLogs(t)
	stubOrgResolution(t, createStatusErr(http.StatusConflict, conflictBodyWebsite), nil, nil)
	data := conflictTestMemberEventData()
	ctx := withFinalCommitteeEventDelivery(t.Context())
	if err := syncCommitteeMemberUpdateToV1(ctx, conflictTestMemberUID, "a0a000000000001AAA", "a0a000000000002AAA", "lfContactSFID00002", "", data); err != nil {
		t.Fatalf("syncCommitteeMemberUpdateToV1: %v", err)
	}
	assertMemberPatch(t, h, map[string]any{"Email": "first.last@example.com"})
}

// TestRedeliveredMemberUpdateDoesNotOverwriteNewerEdit covers an older update
// event (edit A) that is redelivered after a newer edit (B) already reached
// v2 and v1. A NAK, such as the delayed one an org resolution failure gets,
// lets B's event run first. On a redelivery, and on the final delivery that
// syncs without an organization, the PATCH must carry the member's current
// v2 state, not A's body. The first delivery still PATCHes from the body.
// A failed re-read takes the delayed NAK and never PATCHes A's body.
func TestRedeliveredMemberUpdateDoesNotOverwriteNewerEdit(t *testing.T) {
	const (
		projectSFID   = "a0a000000000001AAA"
		committeeSFID = "a0a000000000002AAA"
		contactSFID   = "lfContactSFID00002"
		orgSFID       = "001000000000009AAA"
	)
	staleBody := map[string]any{
		"Email": "first.last@example.com", "Title": "Old Title", "Role": "Old Role", "RoleStartDate": "", "RoleEndDate": "",
		"VotingStatus": "Voting Rep", "VotingStartDate": "", "VotingEndDate": "",
	}
	currentBody := map[string]any{
		"Email": "first.last@example.com", "Title": "New Title", "Role": "New Role", "RoleStartDate": "", "RoleEndDate": "",
		"VotingStatus": "Alternate Voting Rep", "VotingStartDate": "", "VotingEndDate": "",
	}
	withOrg := func(body map[string]any) map[string]any {
		out := map[string]any{"OrganizationID": orgSFID}
		for k, v := range body {
			out[k] = v
		}
		return out
	}
	tests := []struct {
		name       string
		deliveries uint64
		createErr  error
		deleted    bool
		fetchErr   error
		wantNak    bool           // delayed NAK instead of ACK
		wantBody   map[string]any // nil: no PATCH
	}{
		{name: "first delivery PATCHes the event body", deliveries: 1, wantBody: withOrg(staleBody)},
		{name: "retry PATCHes the current v2 member", deliveries: 2, wantBody: withOrg(currentBody)},
		{name: "final delivery fallback PATCHes the current v2 member", deliveries: 3, createErr: createStatusErr(http.StatusConflict, conflictBodyName), wantBody: currentBody},
		{name: "retry of a member deleted in v2 is skipped", deliveries: 2, deleted: true},
		{name: "retry with a failed re-read takes the delayed NAK", deliveries: 2, fetchErr: errors.New("committee-service unavailable"), wantNak: true},
		{name: "final delivery with a failed re-read sends nothing", deliveries: 3, fetchErr: errors.New("committee-service unavailable"), wantNak: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := setupSyncTest(t, http.StatusOK, `{}`)
			captureLogs(t)
			stubOrgResolution(t, tt.createErr, nil, nil)
			h.seed(t, "committee_member.uid."+conflictTestMemberUID, projectSFID+":"+committeeSFID+":"+contactSFID)
			fetches := 0
			readMemberCreateData = currentMemberCreateData
			fetchMemberForCreate = func(_ context.Context, committeeUID, uid string) (*committeeservice.CommitteeMemberFullWithReadonlyAttributes, string, error) {
				fetches++
				if committeeUID != conflictTestCommitteeUID || uid != conflictTestMemberUID {
					t.Errorf("fetched member %s/%s, want %s/%s", committeeUID, uid, conflictTestCommitteeUID, conflictTestMemberUID)
				}
				if tt.deleted {
					return nil, "", &committeeservice.NotFoundError{Message: "gone"}
				}
				if tt.fetchErr != nil {
					return nil, "", tt.fetchErr
				}
				// Edit B: the current v2 member.
				member := &committeeservice.CommitteeMemberFullWithReadonlyAttributes{
					UID: ptr(uid), CommitteeUID: ptr(committeeUID), Email: ptr("first.last@example.com"),
					FirstName: ptr("First"), LastName: ptr("Last"), JobTitle: ptr("New Title"),
					Organization: &struct {
						ID      *string
						Name    *string
						Website *string
					}{Name: ptr("Example Org"), Website: ptr("https://example.com")},
				}
				member.Role = &struct {
					Name      string
					StartDate *string
					EndDate   *string
				}{Name: "New Role"}
				member.Voting = &struct {
					Status    string
					StartDate *string
					EndDate   *string
				}{Status: "Alternate Voting Rep"}
				return member, "2", nil
			}

			// Edit A: the redelivered event body.
			data := conflictTestMemberEventData()
			data["job_title"] = "Old Title"
			data["role"] = map[string]any{"name": "Old Role"}
			data["voting"] = map[string]any{"status": "Voting Rep"}
			body, err := json.Marshal(indexingEventBody{Data: data})
			if err != nil {
				t.Fatal(err)
			}
			payload, err := json.Marshal(indexingEvent{ObjectID: conflictTestMemberUID, ObjectType: string(markerResourceCommitteeMember), Action: "updated", Body: body})
			if err != nil {
				t.Fatal(err)
			}
			msg := &fakeMsg{subject: "lfx.committee_member.updated", data: payload, deliveries: tt.deliveries}
			newCommitteeEventsIngestHandler(processCommitteeIndexingEvent, processCommitteeMemberIndexingEvent, processCommitteeSettingsIndexingEvent)(msg)

			if tt.wantNak {
				if msg.ackCalls != 0 || msg.nakCalls != 1 || msg.nakDelay != committeeEventsMappingRetryDelay {
					t.Fatalf("ack=%d nak=%d delay=%v; want one delayed NAK", msg.ackCalls, msg.nakCalls, msg.nakDelay)
				}
			} else if msg.ackCalls != 1 || msg.nakCalls != 0 {
				t.Fatalf("ack=%d nak=%d; want ACK", msg.ackCalls, msg.nakCalls)
			}
			if wantFetches := map[bool]int{false: 0, true: 1}[tt.deliveries > 1]; fetches != wantFetches {
				t.Errorf("v2 member fetches = %d, want %d", fetches, wantFetches)
			}
			if tt.wantBody == nil {
				if requests := h.recordedRequests(); len(requests) != 0 {
					t.Fatalf("requests = %+v; want none", requests)
				}
				return
			}
			assertMemberPatch(t, h, tt.wantBody)
		})
	}
}
