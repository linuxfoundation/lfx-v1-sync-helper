// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

// Live PostgreSQL access to the LFX v1 platform database (replicated
// Salesforce schema). This replaces the NATS KV secondary indexes
// (v1-user.username.*, v1-user.email.*, v1-merged-user.alternate-emails.*,
// v1-user.primary-email.*) that previously required event-driven maintenance
// and periodic full rebuilds, and the v1 Organization Service lookup by
// account SFID and search by website. Queries here are read-only; the tables
// are owned by the v1 platform replication pipeline, not this service.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/uptrace/bun"
	"github.com/uptrace/bun/dialect/pgdialect"
)

// v1DB is the bun handle for the v1 platform database, initialized by initV1DB.
var v1DB *bun.DB

// v1DBQueryTimeout bounds every db* query below with its own deadline,
// independent of the caller's context. NATS lookup handlers invoke these
// resolvers with context.Background(), so without a bounded deadline here a
// stalled database query would hang the handler goroutine indefinitely
// instead of returning an error.
const v1DBQueryTimeout = 10 * time.Second

// withQueryTimeout returns a context bounded by v1DBQueryTimeout and its
// cancel function. Callers must defer the returned cancel.
func withQueryTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, v1DBQueryTimeout)
}

// mergedUserRow maps the columns we need from salesforce.merged_user.
type mergedUserRow struct {
	bun.BaseModel `bun:"table:salesforce.merged_user,alias:mu"`

	SFID      string         `bun:"sfid"`
	Username  sql.NullString `bun:"username__c"`
	FirstName sql.NullString `bun:"firstname"`
	LastName  sql.NullString `bun:"lastname"`
	PhotoURL  sql.NullString `bun:"photo_url__c"`
	IsDeleted sql.NullBool   `bun:"isdeleted"`
}

// alternateEmailRow maps the columns we need from salesforce.alternate_email__c.
type alternateEmailRow struct {
	bun.BaseModel `bun:"table:salesforce.alternate_email__c,alias:ae"`

	SFID             string         `bun:"sfid"`
	LeadOrContactID  sql.NullString `bun:"leadorcontactid"`
	EmailAddress     sql.NullString `bun:"alternate_email_address__c"`
	IsPrimary        sql.NullBool   `bun:"primary_email__c"`
	IsVerified       sql.NullBool   `bun:"email_verified__c"`
	IsActive         sql.NullBool   `bun:"active__c"`
	IsDeleted        sql.NullBool   `bun:"isdeleted"`
	LastModifiedDate sql.NullTime   `bun:"lastmodifieddate"`
}

// userSkillRow maps the columns we need from salesforce.user_skills joined to
// salesforce.skills. It is keyed by lfid, not sfid: user_skills is a plain
// platform table, not a Salesforce __c object.
type userSkillRow struct {
	bun.BaseModel `bun:"table:salesforce.user_skills,alias:usk"`

	ID   string `bun:"id"`
	Name string `bun:"sk_name"`
}

// initV1DB opens a pgx connection pool against the v1 platform database and
// wires bun on top of it. The DSN comes from cfg.DatabaseURL (DATABASE_URL).
func initV1DB(ctx context.Context, cfg *Config) error {
	if cfg.DatabaseURL == "" {
		return errors.New("DATABASE_URL environment variable is required")
	}

	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("failed to create pgx pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return fmt.Errorf("failed to ping v1 platform database: %w", err)
	}
	if cfg.CommitteeReviewSyncEnabled {
		var standby bool
		if err := pool.QueryRow(ctx, "SELECT pg_is_in_recovery()").Scan(&standby); err != nil {
			pool.Close()
			return fmt.Errorf("failed to verify primary v1 committee review source: %w", err)
		}
		if standby {
			pool.Close()
			return errors.New("committee review sync requires a primary v1 database read source")
		}
	}

	// Wrap the pgx pool as a *sql.DB for bun.
	sqlDB := stdlib.OpenDBFromPool(pool)
	v1DB = bun.NewDB(sqlDB, pgdialect.New())
	return nil
}

// activeEmailFilter appends the shared liveness conditions for alternate
// email rows: not soft-deleted, active__c true, not a ".old"-suffixed
// address (a v1 convention for deactivating an address without flipping
// active__c), and belonging to a merged_user that is itself not
// soft-deleted (otherwise a soft-deleted user's stale email rows could
// still resolve an SFID).
func activeEmailFilter(q *bun.SelectQuery) *bun.SelectQuery {
	return q.
		Join("JOIN salesforce.merged_user AS mu ON mu.sfid = ae.leadorcontactid").
		Where("ae.isdeleted IS NOT TRUE").
		Where("ae.active__c IS TRUE").
		Where("LOWER(ae.alternate_email_address__c) NOT LIKE '%.old'").
		Where("mu.isdeleted IS NOT TRUE")
}

// resolvableEmailFilter appends the conditions an alternate email row must
// meet before it may resolve an address to a contact: the liveness conditions
// of activeEmailFilter, and the row is verified or flagged primary. That is
// the qualifying rule of countQualifyingAlternateEmails (LFXV2-2662). An
// active but unverified, non-primary row can be added for an address its
// holder does not control, so it must never decide who owns that address
// (lfx-self-serve-ops#1937). IS TRUE treats a NULL flag as false.
func resolvableEmailFilter(q *bun.SelectQuery) *bun.SelectQuery {
	return activeEmailFilter(q).
		Where("(ae.email_verified__c IS TRUE OR ae.primary_email__c IS TRUE)")
}

// dbResolveUserSFIDByUsername resolves a v1 user SFID by username with
// case-insensitive matching. The input is normalized with
// normalizeUserIdentifier (trim + lower) in Go; column values are matched via
// LOWER(...) only (no TRIM: confirmed via direct query against dev/staging/prod
// that no rows have leading/trailing whitespace in username__c or
// alternate_email_address__c, and wrapping the column in TRIM() prevents the
// planner from using the existing lower(...) functional indexes, forcing a
// full sequential scan). Returns ("", nil) on miss.
func dbResolveUserSFIDByUsername(ctx context.Context, username string) (string, error) {
	row, err := dbLookupMergedUserRowByUsername(ctx, username)
	if err != nil || row == nil {
		return "", err
	}
	return row.SFID, nil
}

// dbLookupMergedUserRowByUsername fetches the live merged_user row for a
// username. Returns (nil, nil) on miss (including blank input and deleted rows).
func dbLookupMergedUserRowByUsername(ctx context.Context, username string) (*mergedUserRow, error) {
	normalized := normalizeUserIdentifier(username)
	if normalized == "" {
		return nil, nil
	}
	row := &mergedUserRow{}
	qCtx, cancel := withQueryTimeout(ctx)
	defer cancel()
	err := v1DB.NewSelect().Model(row).
		Where("LOWER(mu.username__c) = ?", normalized).
		Where("mu.isdeleted IS NOT TRUE").
		Limit(1).
		Scan(qCtx)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to query merged_user by username: %w", err)
	}
	return row, nil
}

// lookupMergedUserRowByUsernameFn is injectable for tests.
var lookupMergedUserRowByUsernameFn = dbLookupMergedUserRowByUsername

// dbLookupMergedUserRowBySFID fetches the live merged_user row for an SFID.
// Returns (nil, nil) on miss (including deleted rows).
func dbLookupMergedUserRowBySFID(ctx context.Context, sfid string) (*mergedUserRow, error) {
	if sfid == "" {
		return nil, nil
	}
	row := &mergedUserRow{}
	qCtx, cancel := withQueryTimeout(ctx)
	defer cancel()
	err := v1DB.NewSelect().Model(row).
		Where("mu.sfid = ?", sfid).
		Where("mu.isdeleted IS NOT TRUE").
		Limit(1).
		Scan(qCtx)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to query merged_user by sfid: %w", err)
	}
	return row, nil
}

// lookupV1UserAccountIDFn is injectable for tests.
var lookupV1UserAccountIDFn = dbLookupV1UserAccountID

// dbLookupV1UserAccountID returns the account SFID (merged_user.accountid) of
// the live v1 user sfid, as stored (not normalized). Returns ("", nil) when the
// user has no account or there is no live row.
func dbLookupV1UserAccountID(ctx context.Context, sfid string) (string, error) {
	if sfid == "" {
		return "", nil
	}
	var accountID string
	qCtx, cancel := withQueryTimeout(ctx)
	defer cancel()
	err := v1DB.NewRaw(`
SELECT COALESCE(mu.accountid, '')
FROM salesforce.merged_user AS mu
WHERE mu.sfid = ? AND mu.isdeleted IS NOT TRUE
LIMIT 1`, sfid).Scan(qCtx, &accountID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return "", nil
		}
		return "", fmt.Errorf("failed to query merged_user accountid by sfid: %w", err)
	}
	return accountID, nil
}

// dbResolveUserSFIDByEmail resolves a v1 user SFID by email. It is the only
// email resolver: the v2→v1 committee member create, the v2→v1 project staff
// sync, the lfx.lookup_v1_user_sfid.by_email responder and the project staff
// reconcile one-shot all use it. Only live alternate email rows that are
// verified or flagged primary count (resolvableEmailFilter). The address must
// belong to exactly one contact: zero contacts return ("", nil), and two or
// more return errAmbiguousV1Contact rather than picking one by row
// order (lfx-self-serve-ops#1937). DISTINCT keeps several rows of one contact
// from counting as ambiguous.
func dbResolveUserSFIDByEmail(ctx context.Context, email string) (string, error) {
	normalized := normalizeUserIdentifier(email)
	if normalized == "" {
		return "", nil
	}
	q := resolvableEmailFilter(v1DB.NewSelect().Model((*alternateEmailRow)(nil))).
		ColumnExpr("DISTINCT ae.leadorcontactid").
		Where("LOWER(ae.alternate_email_address__c) = ?", normalized).
		Where("ae.leadorcontactid IS NOT NULL")
	return resolveUniqueV1Contact(ctx, q)
}

// errAmbiguousV1Contact means an identifier belongs to more than one live
// contact. Callers must not choose one of them: project staff reconciliation
// leaves the role for manual review, the meeting email lookup replies
// "error: ambiguous_user", the v2→v1 committee member create leaves the member
// for manual linking, and the other callers of dbResolveUserSFIDByEmail treat
// the address as unresolved.
var errAmbiguousV1Contact = errors.New("ambiguous v1 contact")

// dbResolveUniqueStaffSFIDByUsername is deliberately stricter than the general
// username resolver, which picks one row: a reviewed repair must not choose
// one owner of a shared username. Together with dbResolveUserSFIDByEmail it
// shares resolveUniqueV1Contact, which reads at most two DISTINCT contacts,
// enough to reject a shared identifier without enumerating users.
func dbResolveUniqueStaffSFIDByUsername(ctx context.Context, username string) (string, error) {
	normalized := normalizeUserIdentifier(username)
	if normalized == "" {
		return "", nil
	}
	q := v1DB.NewSelect().Model((*mergedUserRow)(nil)).
		ColumnExpr("DISTINCT mu.sfid").
		Where("LOWER(mu.username__c) = ?", normalized).
		Where("mu.isdeleted IS NOT TRUE").
		Where("mu.sfid IS NOT NULL")
	return resolveUniqueV1Contact(ctx, q)
}

// dbEmailHeldByAnyRow reports whether any alternate email row holds the
// address and points at a merged_user contact, whatever the row's active,
// verified, primary or deleted state and whether or not the contact is
// deleted. It mirrors how v1 resolves the email of a committee member POSTed
// without MemberID: project-management lists users through user-service
// ListUsers, which matches alternate_email__c rows with none of those filters,
// links the member to a single match and rejects several. When this returns
// true, a POST without MemberID would let v1 pick a contact that
// dbResolveUserSFIDByEmail refused to resolve (lfx-self-serve-ops#1937). The
// address is compared case-insensitively, a superset of v1's match, so the
// check errs toward reporting a row.
//
// A miss authorizes that POST, so the read runs on a verified primary in one
// read-only transaction, as dbGetPrimaryAlternateEmailsForUser does: a
// standby that has not replayed a new row would miss it while v1 links it. A
// standby or a failed check returns an error, which redelivers the event.
func dbEmailHeldByAnyRow(ctx context.Context, email string) (bool, error) {
	normalized := normalizeUserIdentifier(email)
	if normalized == "" {
		return false, nil
	}
	if v1DB == nil {
		return false, errors.New("v1 database unavailable for alternate email row check")
	}
	qCtx, cancel := withQueryTimeout(ctx)
	defer cancel()
	var contacts []string
	err := v1DB.RunInTx(qCtx, &sql.TxOptions{ReadOnly: true}, func(ctx context.Context, tx bun.Tx) error {
		var standby bool
		if err := tx.NewRaw("SELECT pg_is_in_recovery()").Scan(ctx, &standby); err != nil {
			return fmt.Errorf("checking primary alternate email source: %w", err)
		}
		if standby {
			return errors.New("alternate email row check requires a primary v1 database source")
		}
		return tx.NewSelect().Model((*alternateEmailRow)(nil)).
			ColumnExpr("ae.leadorcontactid").
			Join("JOIN salesforce.merged_user AS mu ON mu.sfid = ae.leadorcontactid").
			Where("LOWER(ae.alternate_email_address__c) = ?", normalized).
			Limit(1).
			Scan(ctx, &contacts)
	})
	if err != nil {
		return false, fmt.Errorf("query alternate email rows by address: %w", err)
	}
	return len(contacts) > 0, nil
}

func resolveUniqueV1Contact(ctx context.Context, q *bun.SelectQuery) (string, error) {
	qCtx, cancel := withQueryTimeout(ctx)
	defer cancel()
	var contacts []string
	if err := q.Limit(2).Scan(qCtx, &contacts); err != nil {
		return "", fmt.Errorf("query unique v1 contact: %w", err)
	}
	switch len(contacts) {
	case 0:
		return "", nil
	case 1:
		return contacts[0], nil
	default:
		return "", errAmbiguousV1Contact
	}
}

// dbGetAlternateEmailsForUser returns all live (not soft-deleted) alternate
// email rows for a user, primary-flagged rows first. Inactive rows are
// included so callers can apply their own active/verified policies.
func dbGetAlternateEmailsForUser(ctx context.Context, userSfid string) ([]alternateEmailRow, error) {
	if userSfid == "" {
		return nil, nil
	}
	var rows []alternateEmailRow
	qCtx, cancel := withQueryTimeout(ctx)
	defer cancel()
	err := v1DB.NewSelect().Model(&rows).
		Where("ae.leadorcontactid = ?", userSfid).
		Where("ae.isdeleted IS NOT TRUE").
		OrderExpr("ae.primary_email__c DESC NULLS LAST, ae.sfid ASC").
		Scan(qCtx)
	if err != nil {
		return nil, fmt.Errorf("failed to query alternate_email__c by user: %w", err)
	}
	return rows, nil
}

// dbGetPrimaryAlternateEmailsForUser rechecks continued ownership on one
// primary connection. A replica cannot prove a withdrawn address is still held.
func dbGetPrimaryAlternateEmailsForUser(ctx context.Context, userSfid string) ([]alternateEmailRow, error) {
	if v1DB == nil {
		return nil, errors.New("v1 database unavailable for primary ownership check")
	}
	qCtx, cancel := withQueryTimeout(ctx)
	defer cancel()
	var rows []alternateEmailRow
	err := v1DB.RunInTx(qCtx, &sql.TxOptions{ReadOnly: true}, func(ctx context.Context, tx bun.Tx) error {
		var standby bool
		if err := tx.NewRaw("SELECT pg_is_in_recovery()").Scan(ctx, &standby); err != nil {
			return fmt.Errorf("checking primary alternate email source: %w", err)
		}
		if standby {
			return errors.New("alternate email ownership requires a primary v1 database source")
		}
		return tx.NewSelect().Model(&rows).
			Where("ae.leadorcontactid = ?", userSfid).
			Where("ae.isdeleted IS NOT TRUE").
			OrderExpr("ae.primary_email__c DESC NULLS LAST, ae.sfid ASC").
			Scan(ctx)
	})
	if err != nil {
		return nil, fmt.Errorf("reading primary alternate email ownership: %w", err)
	}
	return rows, nil
}

// dbGetAlternateEmailsForUserIncludingDeleted returns every alternate email
// row for a user, soft-deleted rows included, primary-flagged rows first.
// Re-sync uses it to find withdrawn addresses whose Auth0 identities must be
// unlinked (lfx-self-serve-ops#1935); live paths use dbGetAlternateEmailsForUser.
func dbGetAlternateEmailsForUserIncludingDeleted(ctx context.Context, userSfid string) ([]alternateEmailRow, error) {
	if userSfid == "" {
		return nil, nil
	}
	var rows []alternateEmailRow
	qCtx, cancel := withQueryTimeout(ctx)
	defer cancel()
	err := v1DB.NewSelect().Model(&rows).
		Where("ae.leadorcontactid = ?", userSfid).
		OrderExpr("ae.primary_email__c DESC NULLS LAST, ae.sfid ASC").
		Scan(qCtx)
	if err != nil {
		return nil, fmt.Errorf("failed to query alternate_email__c (including deleted) by user: %w", err)
	}
	return rows, nil
}

// dbGetMeetingEmailForUser returns the e-mail address a v1 user chose for
// meeting invitations: the address of the user's newest e-mail preference of
// type meeting. Returns ("", nil) when the user has no such preference or the
// stored address is NULL or blank.
//
// The statement copies the query behind the v1 user service's
// GET /users/{id}/preferences/emails (preference/repository.go,
// GetUserEmailPreferences, in linuxfoundation/user-service), which the
// Individual Dashboard and the v2 meeting service read. So it deliberately has
// no liveness filter on the e-mail row (activeEmailFilter is not applied): the
// reply is what that endpoint returns, and the address may be inactive. A user
// can hold several rows of type meeting; the newest wins, as there, with
// uep.id as the tie-break. projectid and is_default are ignored.
func dbGetMeetingEmailForUser(ctx context.Context, userSfid string) (string, error) {
	var address sql.NullString
	qCtx, cancel := withQueryTimeout(ctx)
	defer cancel()
	err := v1DB.NewRaw(`
SELECT ae.alternate_email_address__c
FROM platform.user_email_preference AS uep
JOIN salesforce.alternate_email__c AS ae ON ae.sfid = uep.emailid
WHERE uep.userid = ? AND LOWER(uep.type) = 'meeting'
ORDER BY uep.createddate DESC, uep.id DESC
LIMIT 1`, userSfid).Scan(qCtx, &address)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return "", nil
		}
		return "", fmt.Errorf("failed to query user_email_preference: %w", err)
	}
	return meetingEmailFromColumn(address), nil
}

// meetingEmailFromColumn is the pure shaping behind dbGetMeetingEmailForUser,
// extracted so it can be unit tested without a database: a NULL or blank
// address is "", anything else is returned with surrounding white space
// removed and nothing else changed (no lower-casing).
func meetingEmailFromColumn(address sql.NullString) string {
	if !address.Valid {
		return ""
	}
	return strings.TrimSpace(address.String)
}

// dbGetSkillsForUser returns the names of every skill a v1 user has, ordered
// alphabetically by name. v1's own query (GetUserSkills, user-service) has no
// ORDER BY, which would otherwise make the resulting Auth0 write nondeterministic
// and cause churn on every sync.
func dbGetSkillsForUser(ctx context.Context, lfid string) ([]string, error) {
	normalized := normalizeUserIdentifier(lfid)
	if normalized == "" {
		return nil, nil
	}
	var rows []userSkillRow
	qCtx, cancel := withQueryTimeout(ctx)
	defer cancel()
	err := v1DB.NewSelect().Model(&rows).
		ColumnExpr("usk.id AS id").
		ColumnExpr(`sk."name" AS sk_name`).
		Join(`JOIN salesforce.skills AS sk ON sk.id = usk.skill_id`).
		Where("LOWER(usk.lfid) = ?", normalized).
		OrderExpr(`sk."name" ASC`).
		Scan(qCtx)
	if err != nil {
		return nil, fmt.Errorf("failed to query user_skills by lfid: %w", err)
	}
	names := make([]string, 0, len(rows))
	for _, row := range rows {
		names = append(names, row.Name)
	}
	return names, nil
}

// accountRow maps the organization columns we need from either
// salesforce_b2b."Account" (B2B, Stitch-replicated from Salesforce) or
// salesforce.account (B2C). Queries alias the source columns onto these
// names, since the two tables use different identifier casing.
type accountRow struct {
	ID           string         `bun:"id"`
	Name         sql.NullString `bun:"name"`
	Website      sql.NullString `bun:"website"`
	Domain       sql.NullString `bun:"account_domain"`
	DomainAlias  sql.NullString `bun:"domain_alias"`
	CreatedDate  sql.NullTime   `bun:"createddate"`
	IsDeleted    sql.NullBool   `bun:"isdeleted"`
	RecordTypeID sql.NullString `bun:"recordtypeid"`
	// SFIDB2B is salesforce.account.sfid_b2b, the salesforce_b2b."Account"
	// Id the B2B sync trigger writes onto the row it creates or updates
	// (where it equals sfid). Organization Service creates (POST /v1/orgs,
	// "lf..." ids) never set it. See accountIsB2BBacked.
	SFIDB2B sql.NullString `bun:"sfid_b2b"`
}

// accountIsB2BBacked reports whether row is backed by a Salesforce B2B
// account (sfid_b2b set). The Organization Service exposes the same column as
// SalesforceB2BAccountID. Sparse Prospect duplicates created through the
// Organization Service ("lf..." ids) have none. accountB2BBackedSQL is the
// SQL twin.
func accountIsB2BBacked(row *accountRow) bool {
	return row != nil && row.SFIDB2B.Valid && strings.TrimSpace(row.SFIDB2B.String) != ""
}

// accountB2BBackedSQL is accountIsB2BBacked as a boolean SQL expression over
// salesforce.account AS a. It trims the same whitespace set as
// strings.TrimSpace (whitespaceTrimSetSQL), so SQL and Go agree on a blank
// value.
var accountB2BBackedSQL = `(a.sfid_b2b IS NOT NULL AND btrim(a.sfid_b2b, ` + whitespaceTrimSetSQL + `) <> '')`

// b2cAccountSelect returns a select over salesforce.account rows, including
// soft-deleted rows (callers filter on isdeleted as needed).
func b2cAccountSelect(rows any) *bun.SelectQuery {
	return v1DB.NewSelect().Model(rows).
		ModelTableExpr(`salesforce.account AS a`).
		ColumnExpr(`a.sfid AS id`).
		ColumnExpr(`a.name AS name`).
		ColumnExpr(`a.website AS website`).
		ColumnExpr(`a.account_domain__c AS account_domain`).
		ColumnExpr(`a.domain_alias__c AS domain_alias`).
		ColumnExpr(`a.createddate AS createddate`).
		ColumnExpr(`a.isdeleted AS isdeleted`).
		ColumnExpr(`a.recordtypeid AS recordtypeid`).
		ColumnExpr(`a.sfid_b2b AS sfid_b2b`)
}

// dbLookupB2CAccountBySFID fetches a salesforce.account row by sfid,
// including soft-deleted rows. Returns (nil, nil) on miss.
func dbLookupB2CAccountBySFID(ctx context.Context, sfid string) (*accountRow, error) {
	if sfid == "" {
		return nil, nil
	}
	row := &accountRow{}
	qCtx, cancel := withQueryTimeout(ctx)
	defer cancel()
	err := b2cAccountSelect(row).
		Where("a.sfid = ?", sfid).
		Limit(1).
		Scan(qCtx)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to query b2c account by sfid: %w", err)
	}
	return row, nil
}

// accountDomainCandidateLimit caps domain candidate queries. B2B-backed
// accounts, then website and primary-domain matches, are ordered first (see
// domainCandidateQuery), so the cap can only drop lower-ranked candidates.
const accountDomainCandidateLimit = 100

// whitespaceTrimSet is every rune strings.TrimSpace strips (unicode.IsSpace,
// which is the Unicode White_Space property), in code point order. It is
// built from unicode.White_Space so SQL trimming cannot drift from Go's.
var whitespaceTrimSet = func() string {
	var b strings.Builder
	for _, r := range unicode.White_Space.R16 {
		for c := rune(r.Lo); c <= rune(r.Hi); c += rune(r.Stride) {
			b.WriteRune(c)
		}
	}
	for _, r := range unicode.White_Space.R32 {
		for c := rune(r.Lo); c <= rune(r.Hi); c += rune(r.Stride) {
			b.WriteRune(c)
		}
	}
	return b.String()
}()

// whitespaceTrimSetSQL is whitespaceTrimSet as a Postgres escape string
// literal (E'...') for btrim's character set. ASCII whitespace keeps its
// short escape; Postgres escape strings have no \v escape (it is a literal
// "v"), so the vertical tab is written \x0b. Other runes are written \uXXXX,
// which Postgres accepts in a UTF8 database. The literal contains no "?" or
// "'", so bun leaves it alone and it needs no quoting.
var whitespaceTrimSetSQL = func() string {
	var b strings.Builder
	b.WriteString("E'")
	for _, c := range whitespaceTrimSet {
		switch c {
		case ' ':
			b.WriteByte(' ')
		case '\t':
			b.WriteString(`\t`)
		case '\n':
			b.WriteString(`\n`)
		case '\v':
			b.WriteString(`\x0b`)
		case '\f':
			b.WriteString(`\f`)
		case '\r':
			b.WriteString(`\r`)
		default:
			if c > 0xFFFF {
				fmt.Fprintf(&b, `\U%08X`, c)
			} else {
				fmt.Fprintf(&b, `\u%04X`, c)
			}
		}
	}
	b.WriteByte('\'')
	return b.String()
}()

// normalizedWebsiteSQL returns a SQL expression that normalizes a website
// column the same way normalizeDomain does in Go: trim whitespace (the same
// set strings.TrimSpace strips, whitespaceTrimSetSQL), lowercase, strip an
// https:// then an http:// prefix and a www. prefix, and drop any path
// component. It must match at least every value normalizeDomain matches: a
// row the SQL filter misses is never confirmed in Go, and the caller then
// creates a duplicate org. The expression must not contain "?": bun binds
// every "?" in a query fragment as a placeholder, so the regex uses {0,1}
// instead.
func normalizedWebsiteSQL(column string) string {
	return fmt.Sprintf(`split_part(regexp_replace(lower(btrim(%s, %s)), '^(https://){0,1}(http://){0,1}(www\.){0,1}', ''), '/', 1)`, column, whitespaceTrimSetSQL)
}

// domainAliasTokenPattern returns a case-insensitive Postgres regex that
// matches a domain_alias__c value containing a token that parseDomainAliases
// normalizes to domain: separated by whitespace or commas, with optional
// https://, http:// and www. prefixes and an optional path. It is bound as a
// query argument because it contains "?".
func domainAliasTokenPattern(domain string) string {
	return `(^|[[:space:],])(https://)?(http://)?(www\.)?` + regexp.QuoteMeta(domain) + `(/[^[:space:],]*)?($|[[:space:],])`
}

// dbFindB2CAccountCandidatesByDomain returns live salesforce.account rows,
// excluding excludeSFIDs, whose normalized website or primary domain
// matches domain (which must already be normalized with normalizeDomain)
// case-insensitively, or whose domain aliases contain domain as a whole
// alias token (see domainAliasTokenPattern). Callers still confirm each
// candidate in Go.
func dbFindB2CAccountCandidatesByDomain(ctx context.Context, domain string, excludeSFIDs []string) ([]accountRow, error) {
	if domain == "" {
		return nil, nil
	}
	var rows []accountRow
	qCtx, cancel := withQueryTimeout(ctx)
	defer cancel()
	err := domainCandidateQuery(b2cAccountSelect(&rows), domain, excludeSFIDs).Scan(qCtx)
	if err != nil {
		return nil, fmt.Errorf("failed to query b2c account candidates by domain: %w", err)
	}
	return rows, nil
}

// domainCandidateQuery adds dbFindB2CAccountCandidatesByDomain's filter,
// order and limit to q, a select over salesforce.account AS a. The order
// follows compareAccountsForDomainMatch's leading keys, B2B-backed accounts
// first and then website or primary-domain matches, so the limit can only
// drop rows that rank below every row it keeps.
func domainCandidateQuery(q *bun.SelectQuery, domain string, excludeSFIDs []string) *bun.SelectQuery {
	q = q.
		Where("a.isdeleted IS NOT TRUE").
		WhereGroup(" AND ", func(q *bun.SelectQuery) *bun.SelectQuery {
			return q.
				Where(normalizedWebsiteSQL("a.website")+" = ?", domain).
				WhereOr(normalizedWebsiteSQL("a.account_domain__c")+" = ?", domain).
				WhereOr("(strpos(lower(a.domain_alias__c), ?) > 0 AND a.domain_alias__c ~* ?)", domain, domainAliasTokenPattern(domain))
		})
	if len(excludeSFIDs) > 0 {
		q = q.Where("a.sfid NOT IN (?)", bun.List(excludeSFIDs))
	}
	return q.
		OrderExpr(accountB2BBackedSQL+" DESC").
		OrderExpr("("+normalizedWebsiteSQL("a.website")+" = ? OR "+normalizedWebsiteSQL("a.account_domain__c")+" = ?) DESC NULLS LAST", domain, domain).
		OrderExpr("a.createddate ASC NULLS LAST").
		OrderExpr("a.sfid ASC").
		Limit(accountDomainCandidateLimit)
}

// v1OrgServiceTrimmedWebsiteSQL is the Organization Service's
// trimmedWebsiteField expression applied to column: the website its create
// compares against TrimWebsiteValue of the new org's website. Unlike
// normalizedWebsiteSQL it deliberately trims no whitespace: the service
// compares the stored value with no whitespace trimming at all, so a stored
// website padded with whitespace never conflicts there, and trimming it here
// would let the conflict re-search pick a row the service did not match.
// normalizedWebsiteSQL, the domain search run before the create, is what
// matches padded websites.
func v1OrgServiceTrimmedWebsiteSQL(column string) string {
	return fmt.Sprintf(`RTRIM(REPLACE(REPLACE(REPLACE(%s, 'https://', ''), 'http://', ''), 'www.', ''), '/')`, column)
}

// accountOrgCreateConflictLimit caps the create conflict account query.
const accountOrgCreateConflictLimit = 100

// dbFindAccountsForOrgCreateConflict returns the salesforce.account rows an
// Organization Service org create conflicts with, using its uniqueness
// checks, slightly widened: isdeleted false, any record type, and website
// (the service's check) or account_domain__c (not checked by the service;
// the primary domain the domain search also matches) equal (as
// v1OrgServiceTrimmedWebsiteSQL) to trimmedWebsite, or name equal
// case-insensitively to one of names (the service compares the Clearbit
// legal name exactly). excludeSFIDs are left out. Website
// matches come first, then B2B-backed accounts, then oldest first; see
// orgCreateConflictQuery.
func dbFindAccountsForOrgCreateConflict(ctx context.Context, trimmedWebsite string, names, excludeSFIDs []string) ([]accountRow, error) {
	lowerNames := make([]string, 0, len(names))
	for _, name := range names {
		if name = strings.TrimSpace(name); name != "" {
			lowerNames = append(lowerNames, strings.ToLower(name))
		}
	}
	if trimmedWebsite == "" && len(lowerNames) == 0 {
		return nil, nil
	}
	var rows []accountRow
	qCtx, cancel := withQueryTimeout(ctx)
	defer cancel()
	err := orgCreateConflictQuery(b2cAccountSelect(&rows), trimmedWebsite, lowerNames, excludeSFIDs).Scan(qCtx)
	if err != nil {
		return nil, fmt.Errorf("failed to query b2c accounts for org create conflict: %w", err)
	}
	return rows, nil
}

// orgCreateConflictQuery adds dbFindAccountsForOrgCreateConflict's filter,
// order and limit to q, a select over salesforce.account AS a. lowerNames
// must already be trimmed and lowercased. Website matches are ordered first,
// before the limit, so name-only matches cannot crowd out the website match
// findV1OrgAfterCreateConflict ranks first; within each group B2B-backed
// accounts come first, then the oldest, then by sfid. Only the order differs
// from the Organization Service's uniqueness checks: the filter must keep
// matching exactly the rows those checks consider.
func orgCreateConflictQuery(q *bun.SelectQuery, trimmedWebsite string, lowerNames, excludeSFIDs []string) *bun.SelectQuery {
	q = q.
		Where("a.isdeleted = false").
		WhereGroup(" AND ", func(q *bun.SelectQuery) *bun.SelectQuery {
			if trimmedWebsite != "" {
				q = q.
					WhereOr(v1OrgServiceTrimmedWebsiteSQL("a.website")+" = ?", trimmedWebsite).
					WhereOr(v1OrgServiceTrimmedWebsiteSQL("a.account_domain__c")+" = ?", trimmedWebsite)
			}
			if len(lowerNames) > 0 {
				q = q.WhereOr("lower(a.name) IN (?)", bun.List(lowerNames))
			}
			return q
		})
	if len(excludeSFIDs) > 0 {
		q = q.Where("a.sfid NOT IN (?)", bun.List(excludeSFIDs))
	}
	if trimmedWebsite != "" {
		q = q.OrderExpr("("+v1OrgServiceTrimmedWebsiteSQL("a.website")+" = ? OR "+
			v1OrgServiceTrimmedWebsiteSQL("a.account_domain__c")+" = ?) DESC NULLS LAST", trimmedWebsite, trimmedWebsite)
	}
	return q.
		OrderExpr(accountB2BBackedSQL + " DESC").
		OrderExpr("a.createddate ASC NULLS LAST").
		OrderExpr("a.sfid ASC").
		Limit(accountOrgCreateConflictLimit)
}

// emailRowIsActive reports whether an alternate email row is usable: active
// and not carrying a ".old" deactivation suffix. Mirrors activeEmailFilter
// for callers that fetch all rows and filter in Go.
func emailRowIsActive(row *alternateEmailRow) bool {
	if !row.IsActive.Valid || !row.IsActive.Bool {
		return false
	}
	return !hasOldDomainSuffix(row.EmailAddress.String)
}

// hasOldDomainSuffix reports whether an email carries the v1 ".old" domain
// deactivation convention (e.g. "user@example.com.old").
func hasOldDomainSuffix(email string) bool {
	return strings.HasSuffix(strings.ToLower(email), ".old")
}

// stripOldDomainSuffix returns the address an alternate email row held before
// v1 withdrew it with the ".old" domain suffix convention
// ("user@example.com.old" → "user@example.com"). Surrounding whitespace is
// trimmed and at most one trailing ".old" (any case) is removed; an address
// without the suffix is returned trimmed.
func stripOldDomainSuffix(email string) string {
	trimmed := strings.TrimSpace(email)
	if !hasOldDomainSuffix(trimmed) {
		return trimmed
	}
	return trimmed[:len(trimmed)-len(".old")]
}

// dbGetPrimaryEmailForUser returns the user's primary email address: the
// active row flagged primary_email__c, falling back to the first active row
// when none is flagged. Returns ("", nil) when the user has no active emails.
func dbGetPrimaryEmailForUser(ctx context.Context, userSfid string) (string, error) {
	rows, err := dbGetAlternateEmailsForUser(ctx, userSfid)
	if err != nil {
		return "", err
	}
	return selectPrimaryEmailFromRows(rows), nil
}

// selectPrimaryEmailFromRows is the pure selection logic behind
// dbGetPrimaryEmailForUser, extracted so it can be unit tested without a
// database. Rows must already be filtered to a single user.
func selectPrimaryEmailFromRows(rows []alternateEmailRow) string {
	var fallback string
	for i := range rows {
		row := &rows[i]
		if !emailRowIsActive(row) || row.EmailAddress.String == "" {
			continue
		}
		if row.IsPrimary.Valid && row.IsPrimary.Bool {
			return row.EmailAddress.String
		}
		if fallback == "" {
			fallback = row.EmailAddress.String
		}
	}
	return fallback
}

// dbGetLastKnownPrimaryEmailForUser returns the user's most plausible primary
// email including soft-deleted and inactive rows. Used on the user-deletion
// path, where the alternate email rows are typically deleted before or
// alongside the merged_user row (this replaces the KV primary-email cache
// that previously worked around that ordering). Preference order: primary
// flag, then not-deleted, then active, then most recently modified
// (lastmodifieddate — the replication key configured for this table in
// meltano/meltano.yml, so it reflects the latest replicated state).
func dbGetLastKnownPrimaryEmailForUser(ctx context.Context, userSfid string) (string, error) {
	if userSfid == "" {
		return "", nil
	}
	row := &alternateEmailRow{}
	qCtx, cancel := withQueryTimeout(ctx)
	defer cancel()
	err := v1DB.NewSelect().Model(row).
		Where("ae.leadorcontactid = ?", userSfid).
		Where("ae.alternate_email_address__c != ''").
		OrderExpr("ae.primary_email__c DESC NULLS LAST, ae.isdeleted ASC NULLS FIRST, ae.active__c DESC NULLS LAST, ae.lastmodifieddate DESC NULLS LAST").
		Limit(1).
		Scan(qCtx)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return "", nil
		}
		return "", fmt.Errorf("failed to query last-known primary email: %w", err)
	}
	return row.EmailAddress.String, nil
}

// dbIsSoleQualifyingAlternateEmail reports whether userSfid has at most one
// "qualifying" alternate email — active (post .old-domain override) and
// either verified or flagged primary. See handleAlternateEmailUpdate
// call sites for the LFXV2-2662 rationale. Returns
// errAmbiguousDefactoPrimaryEmail (wrapped) when multiple rows qualify and
// none is flagged primary.
func dbIsSoleQualifyingAlternateEmail(ctx context.Context, userSfid string) (bool, error) {
	rows, err := dbGetAlternateEmailsForUser(ctx, userSfid)
	if err != nil {
		return false, err
	}
	qualifying, sawPrimary := countQualifyingAlternateEmails(rows)
	if qualifying <= 1 {
		return true, nil
	}
	if !sawPrimary {
		return false, fmt.Errorf("user %s has %d qualifying alternate emails and none is flagged primary: %w", userSfid, qualifying, errAmbiguousDefactoPrimaryEmail)
	}
	return false, nil
}

// countQualifyingAlternateEmails is the pure counting logic behind
// dbIsSoleQualifyingAlternateEmail, extracted so it can be unit tested
// without a database. Rows must already be filtered to a single user.
func countQualifyingAlternateEmails(rows []alternateEmailRow) (qualifying int, sawPrimary bool) {
	for i := range rows {
		row := &rows[i]
		isPrimary := row.IsPrimary.Valid && row.IsPrimary.Bool
		isVerified := row.IsVerified.Valid && row.IsVerified.Bool
		if emailRowIsActive(row) && (isVerified || isPrimary) {
			qualifying++
			if isPrimary {
				sawPrimary = true
			}
		}
	}
	return qualifying, sawPrimary
}

// dbReadCommitteeMemberRecord reads the sfid, collaboration_name__c,
// contact_name__c and account__c columns of a live platform.community__c
// row, as a record map like a v1-objects value. Returns (nil, nil) when the
// row is missing or deleted. A row read from a standby is an error: it may
// lag a recent PATCH just as the v1-objects replica does.
func dbReadCommitteeMemberRecord(ctx context.Context, recordSFID string) (map[string]any, error) {
	if v1DB == nil {
		return nil, errors.New("v1 platform database is not initialized")
	}
	if recordSFID == "" {
		return nil, nil
	}
	qCtx, cancel := withQueryTimeout(ctx)
	defer cancel()
	var row struct {
		IsPrimary bool           `bun:"is_primary"`
		SFID      sql.NullString `bun:"sfid"`
		Committee sql.NullString `bun:"collaboration_name__c"`
		Contact   sql.NullString `bun:"contact_name__c"`
		AccountID sql.NullString `bun:"account__c"`
	}
	err := v1DB.NewRaw(`SELECT NOT pg_is_in_recovery() AS is_primary,
  sfid, collaboration_name__c, contact_name__c, account__c
FROM platform.community__c
WHERE sfid = ? AND NOT COALESCE(isdeleted, false)
LIMIT 1`, recordSFID).Scan(qCtx, &row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to query committee member record: %w", err)
	}
	if !row.IsPrimary {
		return nil, errors.New("committee member record read from a standby v1 database")
	}
	return map[string]any{
		"sfid":                  row.SFID.String,
		"collaboration_name__c": row.Committee.String,
		"contact_name__c":       row.Contact.String,
		"account__c":            row.AccountID.String,
	}, nil
}

// dbListCommitteeMemberRecordSFIDs returns the record SFIDs of every
// platform.community__c row on the given committees that is not deleted in
// v1, for --backfill-committee-members --committee (scoped reads).
func dbListCommitteeMemberRecordSFIDs(ctx context.Context, committeeSFIDs []string) ([]string, error) {
	if v1DB == nil {
		return nil, errors.New("v1 platform database is not initialized")
	}
	if len(committeeSFIDs) == 0 {
		return nil, nil
	}
	qCtx, cancel := withQueryTimeout(ctx)
	defer cancel()
	var sfids []string
	err := v1DB.NewRaw(`SELECT sfid FROM platform.community__c
WHERE collaboration_name__c = ANY(?) AND sfid IS NOT NULL AND NOT COALESCE(isdeleted, false)
ORDER BY sfid`, pgdialect.Array(committeeSFIDs)).Scan(qCtx, &sfids)
	if err != nil {
		return nil, fmt.Errorf("failed to query committee member records: %w", err)
	}
	return sfids, nil
}
