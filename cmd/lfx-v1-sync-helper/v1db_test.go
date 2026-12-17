// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"database/sql"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/uptrace/bun"
	"github.com/uptrace/bun/dialect/pgdialect"
)

// boolPtr and stringPtr help build sql.NullBool/sql.NullString literals
// concisely in table-driven tests below.
func nullBool(v bool) sql.NullBool {
	return sql.NullBool{Bool: v, Valid: true}
}

func nullString(v string) sql.NullString {
	return sql.NullString{String: v, Valid: true}
}

func TestHasOldDomainSuffix(t *testing.T) {
	tests := []struct {
		name  string
		email string
		want  bool
	}{
		{"no suffix", "user@example.com", false},
		{"old suffix", "user@example.com.old", true},
		{"old suffix mixed case", "User@Example.COM.OLD", true},
		{"old substring but not suffix", "user@example.com.older", false},
		{"empty", "", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := hasOldDomainSuffix(tt.email); got != tt.want {
				t.Errorf("hasOldDomainSuffix(%q) = %v, want %v", tt.email, got, tt.want)
			}
		})
	}
}

func TestStripOldDomainSuffix(t *testing.T) {
	tests := []struct {
		name  string
		email string
		want  string
	}{
		{"no suffix", "user@example.com", "user@example.com"},
		{"old suffix", "user@example.com.old", "user@example.com"},
		{"old suffix upper case", "User@Example.COM.OLD", "User@Example.COM"},
		{"surrounding whitespace", "  user@example.com.old \t", "user@example.com"},
		{"whitespace without suffix", " user@example.com ", "user@example.com"},
		{"only one suffix removed", "user@example.com.old.old", "user@example.com.old"},
		{"old without dot", "user@example.comold", "user@example.comold"},
		{"old substring but not suffix", "user@example.com.older", "user@example.com.older"},
		{"empty", "", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := stripOldDomainSuffix(tt.email); got != tt.want {
				t.Errorf("stripOldDomainSuffix(%q) = %q, want %q", tt.email, got, tt.want)
			}
		})
	}
}

func TestEmailRowIsActive(t *testing.T) {
	tests := []struct {
		name string
		row  alternateEmailRow
		want bool
	}{
		{
			name: "active, no old suffix",
			row:  alternateEmailRow{IsActive: nullBool(true), EmailAddress: nullString("user@example.com")},
			want: true,
		},
		{
			name: "active flag false",
			row:  alternateEmailRow{IsActive: nullBool(false), EmailAddress: nullString("user@example.com")},
			want: false,
		},
		{
			name: "active flag NULL",
			row:  alternateEmailRow{IsActive: sql.NullBool{}, EmailAddress: nullString("user@example.com")},
			want: false,
		},
		{
			name: "active but .old suffix",
			row:  alternateEmailRow{IsActive: nullBool(true), EmailAddress: nullString("user@example.com.old")},
			want: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := emailRowIsActive(&tt.row); got != tt.want {
				t.Errorf("emailRowIsActive() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestSelectPrimaryEmailFromRows(t *testing.T) {
	tests := []struct {
		name string
		rows []alternateEmailRow
		want string
	}{
		{
			name: "no rows",
			rows: nil,
			want: "",
		},
		{
			name: "primary flagged row wins over first active row",
			rows: []alternateEmailRow{
				{IsActive: nullBool(true), EmailAddress: nullString("secondary@example.com")},
				{IsActive: nullBool(true), IsPrimary: nullBool(true), EmailAddress: nullString("primary@example.com")},
			},
			want: "primary@example.com",
		},
		{
			name: "falls back to first active row when none flagged primary",
			rows: []alternateEmailRow{
				{IsActive: nullBool(false), EmailAddress: nullString("inactive@example.com")},
				{IsActive: nullBool(true), EmailAddress: nullString("first-active@example.com")},
				{IsActive: nullBool(true), EmailAddress: nullString("second-active@example.com")},
			},
			want: "first-active@example.com",
		},
		{
			name: "skips inactive and .old rows",
			rows: []alternateEmailRow{
				{IsActive: nullBool(true), EmailAddress: nullString("user@example.com.old")},
				{IsActive: nullBool(false), EmailAddress: nullString("inactive@example.com")},
			},
			want: "",
		},
		{
			name: "skips rows with empty address even if flagged primary",
			rows: []alternateEmailRow{
				{IsActive: nullBool(true), IsPrimary: nullBool(true), EmailAddress: nullString("")},
				{IsActive: nullBool(true), EmailAddress: nullString("fallback@example.com")},
			},
			want: "fallback@example.com",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := selectPrimaryEmailFromRows(tt.rows); got != tt.want {
				t.Errorf("selectPrimaryEmailFromRows() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestCountQualifyingAlternateEmails(t *testing.T) {
	tests := []struct {
		name           string
		rows           []alternateEmailRow
		wantQualifying int
		wantSawPrimary bool
	}{
		{
			name:           "no rows",
			rows:           nil,
			wantQualifying: 0,
			wantSawPrimary: false,
		},
		{
			name: "single verified row qualifies",
			rows: []alternateEmailRow{
				{IsActive: nullBool(true), IsVerified: nullBool(true)},
			},
			wantQualifying: 1,
			wantSawPrimary: false,
		},
		{
			name: "primary row qualifies even if unverified",
			rows: []alternateEmailRow{
				{IsActive: nullBool(true), IsPrimary: nullBool(true), IsVerified: nullBool(false)},
			},
			wantQualifying: 1,
			wantSawPrimary: true,
		},
		{
			name: "inactive row does not qualify",
			rows: []alternateEmailRow{
				{IsActive: nullBool(false), IsVerified: nullBool(true)},
			},
			wantQualifying: 0,
			wantSawPrimary: false,
		},
		{
			name: "unverified non-primary row does not qualify",
			rows: []alternateEmailRow{
				{IsActive: nullBool(true), IsVerified: nullBool(false)},
			},
			wantQualifying: 0,
			wantSawPrimary: false,
		},
		{
			name: "multiple qualifying rows, one primary",
			rows: []alternateEmailRow{
				{IsActive: nullBool(true), IsVerified: nullBool(true)},
				{IsActive: nullBool(true), IsPrimary: nullBool(true)},
			},
			wantQualifying: 2,
			wantSawPrimary: true,
		},
		{
			name: "multiple qualifying rows, none primary (ambiguous)",
			rows: []alternateEmailRow{
				{IsActive: nullBool(true), IsVerified: nullBool(true)},
				{IsActive: nullBool(true), IsVerified: nullBool(true)},
			},
			wantQualifying: 2,
			wantSawPrimary: false,
		},
		{
			name: ".old-suffixed active+verified row does not qualify",
			rows: []alternateEmailRow{
				{IsActive: nullBool(true), IsVerified: nullBool(true), EmailAddress: nullString("user@example.com.old")},
			},
			wantQualifying: 0,
			wantSawPrimary: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			qualifying, sawPrimary := countQualifyingAlternateEmails(tt.rows)
			if qualifying != tt.wantQualifying {
				t.Errorf("qualifying = %d, want %d", qualifying, tt.wantQualifying)
			}
			if sawPrimary != tt.wantSawPrimary {
				t.Errorf("sawPrimary = %v, want %v", sawPrimary, tt.wantSawPrimary)
			}
		})
	}
}

// TestNormalizedWebsiteSQLBindsOnlyItsPlaceholder guards against "?" in the
// normalization expression: bun binds every "?" in a fragment, so a regex
// quantifier there would swallow the domain argument and break the query.
func TestNormalizedWebsiteSQLBindsOnlyItsPlaceholder(t *testing.T) {
	sqlDB, err := sql.Open("pgx", "postgres://localhost/unused")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sqlDB.Close() }()
	db := bun.NewDB(sqlDB, pgdialect.New())

	got := db.NewSelect().ColumnExpr(normalizedWebsiteSQL("a.website")+" = ?", "acme.io").String()
	want := `SELECT split_part(regexp_replace(lower(btrim(a.website, E'\t\n\x0b\f\r \u0085\u00A0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200A\u2028\u2029\u202F\u205F\u3000')), '^(https://){0,1}(http://){0,1}(www\.){0,1}', ''), '/', 1) = 'acme.io'`
	if got != want {
		t.Errorf("query =\n%s\nwant\n%s", got, want)
	}
}

// TestWhitespaceTrimSetMatchesTrimSpace checks that the set the SQL btrim
// strips is exactly the set strings.TrimSpace strips in normalizeDomain, so
// a website padded with any Go whitespace (such as a no-break space) still
// matches in SQL.
func TestWhitespaceTrimSetMatchesTrimSpace(t *testing.T) {
	var want strings.Builder
	for r := rune(0); r <= utf8.MaxRune; r++ {
		if !utf8.ValidRune(r) {
			continue
		}
		if s := string(r); strings.TrimSpace(s) == "" {
			want.WriteRune(r)
		}
	}
	if whitespaceTrimSet != want.String() {
		t.Errorf("whitespaceTrimSet = %+q, want %+q", whitespaceTrimSet, want.String())
	}

	// The SQL literal must decode to the same set. Its escapes (\t, \n,
	// \x0b, \f, \r, \uXXXX) are also valid Go escapes, so strconv decodes
	// it the way Postgres decodes an E'...' string.
	body, ok := strings.CutPrefix(whitespaceTrimSetSQL, "E'")
	if !ok || !strings.HasSuffix(body, "'") {
		t.Fatalf("whitespaceTrimSetSQL = %s, want an E'...' literal", whitespaceTrimSetSQL)
	}
	body = strings.TrimSuffix(body, "'")
	if strings.ContainsAny(body, "?'") || strings.Contains(body, `\v`) {
		t.Fatalf("whitespaceTrimSetSQL = %s contains ?, ' or \\v", whitespaceTrimSetSQL)
	}
	decoded, err := strconv.Unquote(`"` + body + `"`)
	if err != nil {
		t.Fatalf("decode %s: %v", whitespaceTrimSetSQL, err)
	}
	if decoded != whitespaceTrimSet {
		t.Errorf("whitespaceTrimSetSQL decodes to %+q, want %+q", decoded, whitespaceTrimSet)
	}

	for _, website := range []string{"\u00a0https://www.example.com/", "\u3000example.com\u2028", "\u0085\texample.com "} {
		if got := normalizeDomain(website); got != "example.com" {
			t.Errorf("normalizeDomain(%+q) = %q, want example.com", website, got)
		}
	}
}

// TestDomainCandidateQueryOrdersB2BFirst pins the domain candidate query:
// B2B-backed accounts are ordered first, then website or primary-domain
// matches, before the limit, matching the leading keys of
// compareAccountsForDomainMatch, and the filter is unchanged.
func TestDomainCandidateQueryOrdersB2BFirst(t *testing.T) {
	db := testBunDB(t)
	base := db.NewSelect().ColumnExpr("a.sfid").TableExpr("salesforce.account AS a")
	got := domainCandidateQuery(base, "example.com", []string{"001000000000001AAA"}).String()
	website := strings.ReplaceAll(normalizedWebsiteSQL("a.website"), "?", "")
	primary := strings.ReplaceAll(normalizedWebsiteSQL("a.account_domain__c"), "?", "")
	pattern := domainAliasTokenPattern("example.com")
	want := `SELECT a.sfid FROM salesforce.account AS a WHERE (a.isdeleted IS NOT TRUE) AND ((` +
		website + ` = 'example.com') OR (` + primary + ` = 'example.com') OR ` +
		`((strpos(lower(a.domain_alias__c), 'example.com') > 0 AND a.domain_alias__c ~* '` + pattern + `'))) ` +
		`AND (a.sfid NOT IN ('001000000000001AAA')) ` +
		`ORDER BY (a.sfid_b2b IS NOT NULL AND btrim(a.sfid_b2b, ` + whitespaceTrimSetSQL + `) <> '') DESC, ` +
		`(` + website + ` = 'example.com' OR ` + primary + ` = 'example.com') DESC NULLS LAST, ` +
		`a.createddate ASC NULLS LAST, a.sfid ASC LIMIT 100`
	if got != want {
		t.Errorf("query =\n%s\nwant\n%s", got, want)
	}
}

// testBunDB returns a bun handle that formats queries without connecting.
func testBunDB(t *testing.T) *bun.DB {
	t.Helper()
	sqlDB, err := sql.Open("pgx", "postgres://localhost/unused")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	return bun.NewDB(sqlDB, pgdialect.New())
}
