// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// Synthetic account ids. The sparse ids follow the Organization Service
// format ("lf" + 16 alphanumerics); the B2B-backed ids are Salesforce ids.
const (
	sparseOrgID1 = "lfSparse0000000001"
	sparseOrgID2 = "lfSparse0000000002"
	b2bOrgID1    = "001000000000101AAA"
	b2bOrgID2    = "001000000000102AAA"
)

// b2bTestAccount returns a live B2B-backed account row.
func b2bTestAccount(id, name, website, domain string, year int) accountRow {
	row := withWebsite(testAccountRow(id, name, domain, accountLive), website)
	row.CreatedDate = sqlTime(year)
	return *row
}

// sparseTestAccount returns a live sparse (no sfid_b2b) account row.
func sparseTestAccount(id, name, website, domain string, year int) accountRow {
	row := b2bTestAccount(id, name, website, domain, year)
	return *sparseAccount(&row)
}

// stubDomainCandidates replaces the domain candidate query for one test.
func stubDomainCandidates(t *testing.T, fn func(context.Context, string, []string) ([]accountRow, error)) {
	t.Helper()
	orig := findB2CAccountCandidatesByDomainFn
	findB2CAccountCandidatesByDomainFn = fn
	t.Cleanup(func() { findB2CAccountCandidatesByDomainFn = orig })
}

// TestDomainSearchPrefersB2BBackedAccounts runs the domain search over the
// duplicate patterns seen in v1: a sparse Organization Service account
// (Prospect, no B2B account) beside the company's B2B-backed account. The
// sparse account is often older, so ranking by age alone picks it.
func TestDomainSearchPrefersB2BBackedAccounts(t *testing.T) {
	tests := []struct {
		name       string
		domain     string
		candidates []accountRow
		want       string
		wantB2B    []string
	}{
		{
			name:   "same name and website, sparse account older",
			domain: "maps.example",
			candidates: []accountRow{
				sparseTestAccount(sparseOrgID1, "Maps Foundation", "https://maps.example", "", 2023),
				b2bTestAccount(b2bOrgID1, "Maps Foundation", "maps.example", "maps.example", 2024),
			},
			want:    b2bOrgID1,
			wantB2B: []string{b2bOrgID1},
		},
		{
			name:   "same website, different names",
			domain: "plane.example",
			candidates: []accountRow{
				sparseTestAccount(sparseOrgID1, "Plane Ltd.", "plane.example", "plane.example", 2019),
				b2bTestAccount(b2bOrgID1, "Plane-Corp", "https://www.plane.example/", "", 2021),
			},
			want:    b2bOrgID1,
			wantB2B: []string{b2bOrgID1},
		},
		{
			name:   "sparse website is a subdomain",
			domain: "bigco.example",
			candidates: []accountRow{
				sparseTestAccount(sparseOrgID1, "BigCo", "learn.bigco.example", "", 2020),
				b2bTestAccount(b2bOrgID1, "BigCo Corporation", "bigco.example", "bigco.example", 2015),
			},
			want:    b2bOrgID1,
			wantB2B: []string{b2bOrgID1},
		},
		{
			name:   "B2B account matches only by alias: searched, not a replacement",
			domain: "sub.example",
			candidates: []accountRow{
				sparseTestAccount(sparseOrgID1, "Sub", "sub.example", "sub.example", 2018),
				func() accountRow {
					row := b2bTestAccount(b2bOrgID1, "Parent", "parent.example", "parent.example", 2020)
					row.DomainAlias = nullString("sub.example")
					return row
				}(),
			},
			want: b2bOrgID1,
		},
		{
			name:   "two B2B accounts fall back to primary match, then age",
			domain: "tie.example",
			candidates: []accountRow{
				sparseTestAccount(sparseOrgID1, "Tie", "tie.example", "", 2001),
				b2bTestAccount(b2bOrgID2, "Tie Newer", "tie.example", "", 2022),
				b2bTestAccount(b2bOrgID1, "Tie Older", "tie.example", "", 2012),
			},
			want:    b2bOrgID1,
			wantB2B: []string{b2bOrgID1, b2bOrgID2},
		},
		{
			name:   "no B2B match keeps the oldest sparse account",
			domain: "fresh.example",
			candidates: []accountRow{
				sparseTestAccount(sparseOrgID2, "Fresh", "fresh.example", "", 2025),
				sparseTestAccount(sparseOrgID1, "Fresh Inc", "fresh.example", "", 2024),
			},
			want: sparseOrgID1,
		},
		{
			name:   "B2B account without a website does not match",
			domain: "react.example",
			candidates: []accountRow{
				sparseTestAccount(sparseOrgID1, "React Org", "react.example", "", 2025),
				b2bTestAccount(b2bOrgID1, "React Org", "", "", 2026),
			},
			want: sparseOrgID1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			captureLogs(t)
			stubDomainCandidates(t, func(_ context.Context, domain string, exclude []string) ([]accountRow, error) {
				if domain != tt.domain {
					t.Errorf("candidate query domain = %q, want %q", domain, tt.domain)
				}
				if !reflect.DeepEqual(exclude, v1IndividualPlaceholderAccountSFIDs) {
					t.Errorf("candidate query exclusions = %v, want the placeholder accounts", exclude)
				}
				return slices.Clone(tt.candidates), nil
			})
			got, err := searchV1B2CAccountByDomain(t.Context(), tt.domain)
			if err != nil || got != tt.want {
				t.Fatalf("searchV1B2CAccountByDomain() = %q, %v; want %q", got, err, tt.want)
			}
			gotB2B, err := findB2BBackedAccountsByDomain(t.Context(), tt.domain)
			if err != nil || !reflect.DeepEqual(gotB2B, tt.wantB2B) {
				t.Fatalf("findB2BBackedAccountsByDomain() = %q, %v; want %q", gotB2B, err, tt.wantB2B)
			}
		})
	}
}

func TestFindB2BBackedAccountsByDomainError(t *testing.T) {
	errDB := errors.New("connection refused")
	stubDomainCandidates(t, func(context.Context, string, []string) ([]accountRow, error) { return nil, errDB })
	if got, err := findB2BBackedAccountsByDomain(t.Context(), "acme.example"); !errors.Is(err, errDB) || got != nil {
		t.Fatalf("findB2BBackedAccountsByDomain() = %q, %v; want the database error", got, err)
	}
	if got, err := findB2BBackedAccountsByDomain(t.Context(), ""); err != nil || got != nil {
		t.Fatalf("findB2BBackedAccountsByDomain(\"\") = %q, %v; want no search", got, err)
	}
}

func TestCompareAccountsForDomainMatchB2BFirst(t *testing.T) {
	const domain = "acme.example"
	sparsePrimaryOld := sparseTestAccount("sparse-primary-old", "", "acme.example", "", 2001)
	b2bAliasNew := b2bTestAccount("b2b-alias-new", "", "parent.example", "", 2025)
	b2bAliasNew.DomainAlias = nullString("acme.example")
	b2bPrimaryNew := b2bTestAccount("b2b-primary-new", "", "acme.example", "", 2024)
	b2bPrimaryOld := b2bTestAccount("b2b-primary-old", "", "acme.example", "", 2010)
	// A blank sfid_b2b is not a B2B account.
	blankB2B := b2bTestAccount("blank-b2b", "", "acme.example", "", 2000)
	blankB2B.SFIDB2B = nullString("  ")

	rows := []accountRow{sparsePrimaryOld, blankB2B, b2bAliasNew, b2bPrimaryNew, b2bPrimaryOld}
	slices.SortStableFunc(rows, func(a, b accountRow) int { return compareAccountsForDomainMatch(a, b, domain) })
	got := accountRowIDs(rows)
	want := []string{"b2b-primary-old", "b2b-primary-new", "b2b-alias-new", "blank-b2b", "sparse-primary-old"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("sorted = %v, want %v", got, want)
	}
}

// TestFindV1OrgAfterCreateConflictPrefersB2B checks the conflict re-search
// ranking: a website match still beats a name-only match, and among website
// matches a B2B-backed account beats an older sparse duplicate.
func TestFindV1OrgAfterCreateConflictPrefersB2B(t *testing.T) {
	tests := []struct {
		name string
		rows []accountRow
		want string
	}{
		{
			name: "B2B website match beats older sparse website match",
			rows: []accountRow{
				sparseTestAccount(sparseOrgID1, "Example Org", "https://example.com", "", 2020),
				b2bTestAccount(b2bOrgID1, "Example Org", "example.com", "", 2023),
			},
			want: b2bOrgID1,
		},
		{
			name: "B2B name-only match does not beat a sparse website match",
			rows: []accountRow{
				b2bTestAccount(b2bOrgID1, "Example Org", "other.example", "", 2010),
				sparseTestAccount(sparseOrgID1, "Example Org Ltd", "example.com", "", 2020),
			},
			want: sparseOrgID1,
		},
		{
			name: "B2B name-only match beats sparse name-only match",
			rows: []accountRow{
				sparseTestAccount(sparseOrgID1, "Example Org", "", "", 2010),
				b2bTestAccount(b2bOrgID1, "example org", "", "", 2020),
			},
			want: b2bOrgID1,
		},
		{
			name: "no B2B match keeps the oldest website match",
			rows: []accountRow{
				sparseTestAccount(sparseOrgID2, "Example Org", "example.com", "", 2024),
				sparseTestAccount(sparseOrgID1, "Example", "example.com", "", 2022),
			},
			want: sparseOrgID1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stub := stubOrgResolution(t, nil, tt.rows, nil)
			logs := captureLogs(t)
			got, err := findV1OrgAfterCreateConflict(t.Context(), "Example Org", "https://example.com", "")
			if err != nil || got != tt.want {
				t.Fatalf("findV1OrgAfterCreateConflict() = %q, %v; want %q", got, err, tt.want)
			}
			if stub.findWebsite != "example.com" || !reflect.DeepEqual(stub.findNames, []string{"Example Org"}) {
				t.Errorf("conflict query website = %q, names = %v; the filter inputs must not change", stub.findWebsite, stub.findNames)
			}
			if !strings.Contains(logs.String(), "B2B account") {
				t.Errorf("WARN does not name the B2B ranking:\n%s", logs.String())
			}
		})
	}
}

// TestResolveOrgIDPrefersB2BBackedAccount covers the v2→v1 pass-through of
// an SFID-shaped organization id: a sparse account is replaced by the
// B2B-backed account for its own domain, or with none, for the v2 website's
// domain.
func TestResolveOrgIDPrefersB2BBackedAccount(t *testing.T) {
	errDB := errors.New("connection refused")
	tests := []struct {
		name         string
		row          *accountRow
		website      string
		b2b          map[string][]string // domain -> B2B-backed matches
		b2bErr       error
		wantSearched []string
		want         string
		wantErrType  error
	}{
		{
			name: "B2B-backed account passes through without a search",
			row:  testAccountRow(b2bOrgID2, "Example Org", "example.com", accountLive),
			want: b2bOrgID2,
		},
		{
			name:         "the account's own domain is searched first",
			row:          sparseAccount(testAccountRow(sparseOrgID1, "Acme Labs", "acmelabs.example", accountLive)),
			website:      "https://bigcorp.example",
			b2b:          map[string][]string{"acmelabs.example": {b2bOrgID1}, "bigcorp.example": {b2bOrgID2}},
			wantSearched: []string{"acmelabs.example"},
			want:         b2bOrgID1,
		},
		{
			name:         "the v2 website's domain is searched when the account's finds none",
			row:          sparseAccount(withWebsite(testAccountRow(sparseOrgID1, "Example Org", "", accountLive), "learn.example.com")),
			website:      "https://www.example.com/about",
			b2b:          map[string][]string{"example.com": {b2bOrgID1, b2bOrgID2}},
			wantSearched: []string{"learn.example.com", "example.com"},
			want:         b2bOrgID1,
		},
		{
			name:         "a v2 website with the account's domain is searched once",
			row:          sparseAccount(testAccountRow(sparseOrgID1, "Example Org", "example.com", accountLive)),
			website:      "https://example.com",
			wantSearched: []string{"example.com"},
			want:         sparseOrgID1,
		},
		{
			name:         "the account's website is used when it has no primary domain",
			row:          sparseAccount(withWebsite(testAccountRow(sparseOrgID1, "Example Org", "", accountLive), "http://example.com")),
			b2b:          map[string][]string{"example.com": {b2bOrgID1}},
			wantSearched: []string{"example.com"},
			want:         b2bOrgID1,
		},
		{
			name:         "no B2B match passes the sparse account through",
			row:          sparseAccount(testAccountRow(sparseOrgID1, "Example Org", "example.com", accountLive)),
			website:      "other.example",
			wantSearched: []string{"example.com", "other.example"},
			want:         sparseOrgID1,
		},
		{
			name: "no domain passes the sparse account through without a search",
			row:  sparseAccount(testAccountRow(sparseOrgID1, "Example Org", "", accountLive)),
			want: sparseOrgID1,
		},
		{
			name:         "a search database error is a search failure",
			row:          sparseAccount(testAccountRow(sparseOrgID1, "Example Org", "example.com", accountLive)),
			b2bErr:       errDB,
			wantSearched: []string{"example.com"},
			wantErrType:  errV1OrgSearchFailed,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			captureLogs(t)
			origLookup, origFind := lookupB2CAccountBySFIDFn, findB2BBackedAccountsByDomainFn
			t.Cleanup(func() { lookupB2CAccountBySFIDFn, findB2BBackedAccountsByDomainFn = origLookup, origFind })
			lookupB2CAccountBySFIDFn = func(_ context.Context, sfid string) (*accountRow, error) {
				if sfid != tt.row.ID {
					t.Errorf("account lookup for %q, want %q", sfid, tt.row.ID)
				}
				return tt.row, nil
			}
			var searched []string
			findB2BBackedAccountsByDomainFn = func(_ context.Context, domain string) ([]string, error) {
				searched = append(searched, domain)
				return tt.b2b[domain], tt.b2bErr
			}

			got, err := resolveOrgID(t.Context(), tt.row.ID, "Example Org", tt.website)
			if tt.wantErrType != nil {
				if !errors.Is(err, tt.wantErrType) || !errors.Is(err, tt.b2bErr) {
					t.Fatalf("resolveOrgID() = %q, %v; want %v wrapping %v", got, err, tt.wantErrType, tt.b2bErr)
				}
			} else if err != nil || got != tt.want {
				t.Fatalf("resolveOrgID() = %q, %v; want %q", got, err, tt.want)
			}
			if !reflect.DeepEqual(searched, tt.wantSearched) {
				t.Fatalf("B2B domain searches = %v, want %v", searched, tt.wantSearched)
			}
		})
	}
}

// TestLookupV1MemberOrg covers the v1→v2 organization of a committee member
// whose account__c is a sparse account.
func TestLookupV1MemberOrg(t *testing.T) {
	errDB := errors.New("connection refused")
	b2bRow := withWebsite(testAccountRow(b2bOrgID1, "Example Org", "example.com", accountLive), "https://example.com")
	tests := []struct {
		name           string
		sfid           string
		rows           map[string]*accountRow
		lookupErr      error
		b2b            []string
		b2bErr         error
		wantSearch     string
		want           *V1Organization
		wantErr        error
		wantUnresolved bool
	}{
		{
			name: "B2B-backed account resolves as lookupV1Org",
			sfid: b2bOrgID1,
			rows: map[string]*accountRow{b2bOrgID1: b2bRow},
			want: &V1Organization{ID: b2bOrgID1, Name: "Example Org", Domain: "example.com"},
		},
		{
			name:           "B2B-backed account of another record type is still unresolved",
			sfid:           b2bOrgID1,
			rows:           map[string]*accountRow{b2bOrgID1: withRecordType(testAccountRow(b2bOrgID1, "Example Org", "example.com", accountLive), "012000000000001AAA")},
			wantUnresolved: true,
		},
		{
			name:           "missing account is unresolved",
			sfid:           sparseOrgID1,
			wantUnresolved: true,
		},
		{
			name:           "soft-deleted sparse account is unresolved without a search",
			sfid:           sparseOrgID1,
			rows:           map[string]*accountRow{sparseOrgID1: sparseAccount(testAccountRow(sparseOrgID1, "Example Org", "example.com", accountDeleted))},
			wantUnresolved: true,
		},
		{
			name: "sparse account is replaced through its primary domain",
			sfid: sparseOrgID1,
			rows: map[string]*accountRow{
				sparseOrgID1: sparseAccount(testAccountRow(sparseOrgID1, "Example Org", "Example.com", accountLive)),
				b2bOrgID1:    b2bRow,
			},
			b2b:        []string{b2bOrgID1},
			wantSearch: "example.com",
			want:       &V1Organization{ID: b2bOrgID1, Name: "Example Org", Domain: "example.com"},
		},
		{
			name: "sparse account is replaced through its website",
			sfid: sparseOrgID1,
			rows: map[string]*accountRow{
				sparseOrgID1: sparseAccount(withWebsite(testAccountRow(sparseOrgID1, "Example Org", "", accountLive), "https://www.example.com/")),
				b2bOrgID1:    b2bRow,
			},
			b2b:        []string{b2bOrgID1},
			wantSearch: "example.com",
			want:       &V1Organization{ID: b2bOrgID1, Name: "Example Org", Domain: "example.com"},
		},
		{
			name: "a B2B match with another name keeps the sparse account",
			sfid: sparseOrgID1,
			rows: map[string]*accountRow{
				sparseOrgID1: sparseAccount(testAccountRow(sparseOrgID1, "Other Org", "example.com", accountLive)),
				b2bOrgID1:    b2bRow,
			},
			b2b:        []string{b2bOrgID1},
			wantSearch: "example.com",
			want:       &V1Organization{ID: sparseOrgID1, Name: "Other Org", Domain: "example.com"},
		},
		{
			name: "a name that differs only in case and whitespace is replaced",
			sfid: sparseOrgID1,
			rows: map[string]*accountRow{
				sparseOrgID1: sparseAccount(testAccountRow(sparseOrgID1, "  example ORG ", "example.com", accountLive)),
				b2bOrgID1:    b2bRow,
			},
			b2b:        []string{b2bOrgID1},
			wantSearch: "example.com",
			want:       &V1Organization{ID: b2bOrgID1, Name: "Example Org", Domain: "example.com"},
		},
		{
			name: "a B2B match with another name is skipped for the next",
			sfid: sparseOrgID1,
			rows: map[string]*accountRow{
				sparseOrgID1: sparseAccount(testAccountRow(sparseOrgID1, "Example Org", "example.com", accountLive)),
				b2bOrgID2:    testAccountRow(b2bOrgID2, "Victim Corp", "example.com", accountLive),
				b2bOrgID1:    b2bRow,
			},
			b2b:        []string{b2bOrgID2, b2bOrgID1},
			wantSearch: "example.com",
			want:       &V1Organization{ID: b2bOrgID1, Name: "Example Org", Domain: "example.com"},
		},
		{
			name: "no B2B match keeps the sparse account's id, name and website, whatever its record type",
			sfid: sparseOrgID1,
			rows: map[string]*accountRow{
				sparseOrgID1: sparseAccount(withRecordType(withWebsite(testAccountRow(sparseOrgID1, "Example Org", "", accountLive), "https://example.com"), "")),
			},
			wantSearch: "example.com",
			want:       &V1Organization{ID: sparseOrgID1, Name: "Example Org", Domain: "example.com"},
		},
		{
			name: "an unresolvable B2B match keeps the sparse account",
			sfid: sparseOrgID1,
			rows: map[string]*accountRow{
				sparseOrgID1: sparseAccount(testAccountRow(sparseOrgID1, "Example Org", "example.com", accountLive)),
				b2bOrgID1:    testAccountRow(b2bOrgID1, "", "example.com", accountLive),
			},
			b2b:        []string{b2bOrgID1},
			wantSearch: "example.com",
			want:       &V1Organization{ID: sparseOrgID1, Name: "Example Org", Domain: "example.com"},
		},
		{
			name: "a replacement matched by website without a primary domain keeps the matched domain",
			sfid: sparseOrgID1,
			rows: map[string]*accountRow{
				sparseOrgID1: sparseAccount(testAccountRow(sparseOrgID1, "Example Org", "example.com", accountLive)),
				b2bOrgID1:    withWebsite(testAccountRow(b2bOrgID1, "Example Org", "", accountLive), "https://www.example.com"),
			},
			b2b:        []string{b2bOrgID1},
			wantSearch: "example.com",
			want:       &V1Organization{ID: b2bOrgID1, Name: "Example Org", Domain: "example.com"},
		},
		{
			name: "a B2B match of another record type is skipped for the next",
			sfid: sparseOrgID1,
			rows: map[string]*accountRow{
				sparseOrgID1: sparseAccount(testAccountRow(sparseOrgID1, "Example Org", "example.com", accountLive)),
				b2bOrgID2:    withRecordType(testAccountRow(b2bOrgID2, "Example Org Old", "example.com", accountLive), "012000000000001AAA"),
				b2bOrgID1:    b2bRow,
			},
			b2b:        []string{b2bOrgID2, b2bOrgID1},
			wantSearch: "example.com",
			want:       &V1Organization{ID: b2bOrgID1, Name: "Example Org", Domain: "example.com"},
		},
		{
			name: "sparse account without a domain keeps its name",
			sfid: sparseOrgID1,
			rows: map[string]*accountRow{sparseOrgID1: sparseAccount(testAccountRow(sparseOrgID1, "Example Org", "", accountLive))},
			want: &V1Organization{ID: sparseOrgID1, Name: "Example Org"},
		},
		{
			name:           "sparse account with an empty name and no B2B match is unresolved",
			sfid:           sparseOrgID1,
			rows:           map[string]*accountRow{sparseOrgID1: sparseAccount(testAccountRow(sparseOrgID1, "", "example.com", accountLive))},
			wantSearch:     "example.com",
			wantUnresolved: true,
		},
		{
			name:      "account lookup database error",
			sfid:      sparseOrgID1,
			lookupErr: errDB,
			wantErr:   errDB,
		},
		{
			name:       "B2B search database error",
			sfid:       sparseOrgID1,
			rows:       map[string]*accountRow{sparseOrgID1: sparseAccount(testAccountRow(sparseOrgID1, "Example Org", "example.com", accountLive))},
			b2bErr:     errDB,
			wantSearch: "example.com",
			wantErr:    errDB,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stubAccountRowLookup(t, func(_ context.Context, sfid string) (*accountRow, error) {
				if tt.lookupErr != nil {
					return nil, tt.lookupErr
				}
				return tt.rows[sfid], nil
			})
			origFind := findB2BBackedAccountsByDomainFn
			t.Cleanup(func() { findB2BBackedAccountsByDomainFn = origFind })
			var searched []string
			findB2BBackedAccountsByDomainFn = func(_ context.Context, domain string) ([]string, error) {
				searched = append(searched, domain)
				return tt.b2b, tt.b2bErr
			}

			org, err := lookupV1MemberOrg(t.Context(), tt.sfid)
			switch {
			case tt.wantErr != nil:
				if !errors.Is(err, tt.wantErr) || errors.Is(err, errV1OrgUnresolved) {
					t.Fatalf("lookupV1MemberOrg() = %+v, %v; want a retryable %v", org, err, tt.wantErr)
				}
			case tt.wantUnresolved:
				if !errors.Is(err, errV1OrgUnresolved) {
					t.Fatalf("lookupV1MemberOrg() = %+v, %v; want errV1OrgUnresolved", org, err)
				}
			default:
				if err != nil || !reflect.DeepEqual(org, tt.want) {
					t.Fatalf("lookupV1MemberOrg() = %+v, %v; want %+v", org, err, tt.want)
				}
			}
			var wantSearched []string
			if tt.wantSearch != "" {
				wantSearched = []string{tt.wantSearch}
			}
			if !reflect.DeepEqual(searched, wantSearched) {
				t.Fatalf("B2B domain searches = %v, want %v", searched, wantSearched)
			}
		})
	}
}

// TestMapV1CommitteeMemberSparseOrganization checks both member mappers: a
// sparse account__c becomes the B2B-backed organization with the same
// domain, or with none, the account's id, name and website, so a committee
// that requires an organization accepts the member.
func TestMapV1CommitteeMemberSparseOrganization(t *testing.T) {
	sparse := sparseAccount(withWebsite(testAccountRow(sparseOrgID1, "Example Org", "", accountLive), "https://example.com"))
	b2b := withWebsite(testAccountRow(b2bOrgID1, "Example Org", "example.com", accountLive), "example.com")
	tests := []struct {
		name                          string
		b2b                           []string
		wantID, wantName, wantWebsite string
	}{
		{name: "B2B-backed account with the same domain", b2b: []string{b2bOrgID1}, wantID: b2bOrgID1, wantName: "Example Org", wantWebsite: "http://example.com"},
		{name: "no B2B-backed account", wantID: sparseOrgID1, wantName: "Example Org", wantWebsite: "http://example.com"},
	}
	for _, tt := range tests {
		for _, op := range []string{"create", "update"} {
			t.Run(tt.name+"/"+op, func(t *testing.T) {
				origStore := mappingStore
				mappingStore = newFakeMappingStore()
				t.Cleanup(func() { mappingStore = origStore })
				stubAccountRowLookup(t, func(_ context.Context, sfid string) (*accountRow, error) {
					return map[string]*accountRow{sparseOrgID1: sparse, b2bOrgID1: b2b}[sfid], nil
				})
				origFind := findB2BBackedAccountsByDomainFn
				t.Cleanup(func() { findB2BBackedAccountsByDomainFn = origFind })
				findB2BBackedAccountsByDomainFn = func(context.Context, string) ([]string, error) { return tt.b2b, nil }

				v1Data := map[string]any{"account__c": sparseOrgID1}
				var id, name, website *string
				switch op {
				case "create":
					payload, err := mapV1DataToCommitteeMemberCreatePayload(t.Context(), "cmt-uid", v1Data)
					if err != nil || payload.Organization == nil {
						t.Fatalf("map create payload: %+v, %v", payload, err)
					}
					id, name, website = payload.Organization.ID, payload.Organization.Name, payload.Organization.Website
				case "update":
					payload, err := mapV1DataToCommitteeMemberUpdatePayload(t.Context(), "cmt-uid", "00000000-0000-4000-8000-0000000000e1", v1Data)
					if err != nil || payload.Organization == nil {
						t.Fatalf("map update payload: %+v, %v", payload, err)
					}
					id, name, website = payload.Organization.ID, payload.Organization.Name, payload.Organization.Website
				}
				got := []string{deref(id), deref(name), deref(website)}
				want := []string{tt.wantID, tt.wantName, tt.wantWebsite}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("organization = %q, want %q", got, want)
				}
			})
		}
	}
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
