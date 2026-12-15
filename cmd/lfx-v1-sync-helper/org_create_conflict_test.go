// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"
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
			if tt.findErr != nil && !errors.Is(err, tt.findErr) {
				t.Errorf("error %v does not wrap the search error", err)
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

func conflictTestMemberData() map[string]any {
	return map[string]any{
		"uid":           conflictTestMemberUID,
		"committee_uid": conflictTestCommitteeUID,
		"email":         "first.last@example.com",
		"first_name":    "First",
		"last_name":     "Last",
		"organization":  map[string]any{"name": "Example Org", "website": "https://example.com"},
	}
}

// TestCommitteeEventsHandlerOrgResolutionFailure drives an org resolution
// failure through the committee-events handler: before the final delivery
// a failed create (unresolved conflict, concurrent create, or other) is
// retried with the delayed NAK; on the final delivery the member proceeds
// without an organization, is ACKed, and the fallback is logged at WARN with
// the member and organization.
func TestCommitteeEventsHandlerOrgResolutionFailure(t *testing.T) {
	tests := []struct {
		name         string
		createErr    error
		deliveries   uint64
		wantNakDelay bool
		wantFallback string
	}{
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
			stubOrgResolution(t, tt.createErr, nil, nil)
			var gotOrgID string
			proc := func(ctx context.Context, _ string, _ []byte) error {
				orgID, err := resolveOrgIDFromEventData(ctx, conflictTestMemberData())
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
			for _, want := range []string{"level=WARN", tt.wantFallback, conflictTestMemberUID, conflictTestCommitteeUID, "organization_name=\"Example Org\"", "organization_website=https://example.com"} {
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
			captureLogs(t)
			stubOrgResolution(t, createStatusErr(http.StatusConflict, conflictBodyName), nil, nil)
			origResolve := resolveV1UserSFIDByEmailFn
			t.Cleanup(func() { resolveV1UserSFIDByEmailFn = origResolve })
			resolveV1UserSFIDByEmailFn = func(context.Context, string) (string, error) { return "", nil }
			data := conflictTestMemberData()
			readMemberCreateData = func(context.Context, string, string) (map[string]any, error) { return data, nil }

			ctx := t.Context()
			if final {
				ctx = withFinalCommitteeEventDelivery(ctx)
			}
			err := syncCommitteeMemberCreateToV1(ctx, conflictTestMemberUID, conflictTestCommitteeUID, projectSFID, committeeSFID, data)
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
			want := map[string]any{"Email": "first.last@example.com", "FirstName": "First", "LastName": "Last"}
			if len(requests) != 1 || requests[0].Method != http.MethodPost || requests[0].Path != path || !reflect.DeepEqual(requests[0].Body, want) {
				t.Fatalf("requests = %+v; want one POST %s with body %v", requests, path, want)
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
	data := conflictTestMemberData()
	ctx := withFinalCommitteeEventDelivery(t.Context())
	if err := syncCommitteeMemberUpdateToV1(ctx, conflictTestMemberUID, "a0a000000000001AAA", "a0a000000000002AAA", "lfContactSFID00002", "", data); err != nil {
		t.Fatalf("syncCommitteeMemberUpdateToV1: %v", err)
	}
	assertMemberPatch(t, h, map[string]any{"Email": "first.last@example.com"})
}
