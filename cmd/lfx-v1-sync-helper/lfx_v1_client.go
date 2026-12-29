// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

// Auth0 authentication and HTTP client for LFX v1 API Gateway calls
//
// This client handles:
// 1. Auth0 private key JWT authentication for LFX v1 API access
// 2. User lookup via v1-objects KV bucket (replicated by Meltano from salesforce-merged_user)
// 3. Machine user detection (platform IDs ending with "@clients")
// 4. Organization lookup and v2→v1 organization search via the v1 platform
//    database (v1db.go); only organization creation uses the v1 Organization
//    Service API
//
// User Types:
// - Machine users: platform IDs with "@clients" suffix (no lookup required)
// - Platform users: regular platform IDs looked up from v1-objects KV bucket

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/auth0/go-auth0/authentication"
	"github.com/auth0/go-auth0/authentication/oauth"
	sfidvalidator "github.com/linuxfoundation/lfx-v1-sync-helper/internal/sfid"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/vmihailenco/msgpack/v5"
	"golang.org/x/oauth2"
)

var (
	v1HTTPClient *http.Client

	// errV1OrgCreateFailed marks a failed org create after a search miss in
	// the v1 platform database. The Organization Service rejects a website or
	// name it already holds, so the retry must wait long enough for an org
	// created by an earlier delivery to become visible in that database.
	// The committee-events consumer retries it with a delayed NAK.
	errV1OrgCreateFailed = errors.New("org create failed")

	// errV1OrgCreateConflict marks an org create the Organization Service
	// rejected with 409 Conflict (other than a concurrent create of the same
	// org) when the re-search (findV1OrgAfterCreateConflict) then found no
	// account. It is always wrapped together with errV1OrgCreateFailed. A v1
	// platform database that does not yet show an org created by an earlier
	// delivery looks the same as a name or website held by an account the
	// re-search cannot see, so it is retried like any failed create; on the
	// final delivery the member is synced without an organization instead
	// (see resolveOrgIDFromEventData).
	errV1OrgCreateConflict = errors.New("org already exists")

	// errV1OrgSearchFailed marks a v1 platform database error while
	// resolving an org: the live account lookup of an SFID-shaped id, the
	// domain search before a create, or the re-search after a create
	// conflict. The committee-events consumer retries it with the same
	// delayed NAK as errV1OrgCreateFailed, so a short database outage does
	// not use up every delivery in seconds; on the final delivery the member
	// is synced without an organization (see resolveOrgIDFromEventData).
	errV1OrgSearchFailed = errors.New("org search failed")
)

// V1User represents a user from the v1-objects KV bucket. Used for both salesforce-merged_user (b2c)
// and salesforce_b2b-User (b2b) records — FirstName, LastName, and Email are present in both schemas.
// For b2b users, Avatar is mapped from FullPhotoUrl; Username is not set since b2b Salesforce usernames
// are not LFID Auth0 identities.
type V1User struct {
	ID        string `json:"ID"`
	Username  string `json:"Username"`
	Email     string `json:"Email"`
	FirstName string `json:"FirstName"`
	LastName  string `json:"LastName"`
	Avatar    string `json:"Avatar"`
}

// V1Organization represents an organization from the LFX v1 Organization Service.
type V1Organization struct {
	ID     string `json:"ID"`
	Name   string `json:"Name"`
	Domain string `json:"Domains"`
}

// V1OrganizationResponse represents the API response from v1 Organization Service
type V1OrganizationResponse struct {
	ID     string `json:"ID"`
	Name   string `json:"Name"`
	Domain string `json:"Domains"`
}

// V1OrganizationCreateRequest is the request body for POST /v1/orgs
type V1OrganizationCreateRequest struct {
	Name    string `json:"Name"`
	Website string `json:"Website"`
}

// ClientCredentialsTokenSource implements oauth2.TokenSource for Auth0 private key JWT
type ClientCredentialsTokenSource struct {
	ctx        context.Context
	authConfig *authentication.Authentication
	audience   string
}

// v1TokenFetchTimeout bounds a single Auth0 client-credentials token fetch.
// Matches auth0CallTimeout (the other live Auth0 bound) in duration.
const v1TokenFetchTimeout = 20 * time.Second

// Token implements the oauth2.TokenSource interface to return a new access token
func (c *ClientCredentialsTokenSource) Token() (*oauth2.Token, error) {
	ctx := c.ctx
	if ctx == nil {
		ctx = context.TODO()
	}
	// Bound the fetch: oauth2.Transport calls Token() synchronously before the
	// base RoundTripper sees the request, so the caller's request context can
	// never interrupt a stalled Auth0 call. c.ctx is context.Background() in
	// production, making this the only bound on token acquisition.
	ctx, cancel := context.WithTimeout(ctx, v1TokenFetchTimeout)
	defer cancel()

	// Build and issue a request using Auth0 client credentials flow
	body := oauth.LoginWithClientCredentialsRequest{
		Audience: c.audience,
	}

	tokenSet, err := c.authConfig.OAuth.LoginWithClientCredentials(ctx, body, oauth.IDTokenValidationOptions{})
	if err != nil {
		return nil, fmt.Errorf("failed to get Auth0 token: %w", err)
	}

	// Convert the Auth0 response to an oauth2.Token with leeway for clock skew
	const leeway = 60 * time.Second
	token := &oauth2.Token{
		AccessToken: tokenSet.AccessToken,
		TokenType:   tokenSet.TokenType,
		Expiry:      time.Now().Add(time.Duration(tokenSet.ExpiresIn)*time.Second - leeway),
	}

	return token, nil
}

// initV1Client initializes the Auth0 authentication and HTTP client for v1 API calls
func initV1Client(cfg *Config) error {
	// Create Auth0 client configuration with private key JWT
	authConfig, err := authentication.New(
		context.Background(),
		fmt.Sprintf("%s.auth0.com", cfg.Auth0Tenant),
		authentication.WithClientID(cfg.Auth0ClientID),
		authentication.WithClientAssertion(cfg.Auth0PrivateKey, "RS256"),
	)
	if err != nil {
		return fmt.Errorf("failed to create Auth0 client configuration: %w", err)
	}

	// Create HTTP client with Auth0 token source
	tokenSource := &ClientCredentialsTokenSource{
		ctx:        context.Background(),
		authConfig: authConfig,
		audience:   cfg.LFXAPIGateway.String(),
	}

	v1HTTPClient = oauth2.NewClient(context.Background(), tokenSource)

	return nil
}

// lookupMergedUser fetches user information live from the v1 platform
// database (salesforce.merged_user), including the primary email from
// salesforce.alternate_email__c.
func lookupMergedUser(ctx context.Context, platformID string) (*V1User, error) {
	row, err := dbLookupMergedUserRowBySFID(ctx, platformID)
	if err != nil {
		return nil, fmt.Errorf("failed to get user data: %w", err)
	}
	if row == nil {
		return nil, fmt.Errorf("user %s not found or is deleted in v1 platform database", platformID)
	}
	return mergedUserRowToV1User(ctx, row)
}

// mergedUserRowToV1User converts a merged_user row to a V1User, enforcing the
// username validity rules and enriching with the user's primary email.
func mergedUserRowToV1User(ctx context.Context, row *mergedUserRow) (*V1User, error) {
	user := &V1User{
		ID: row.SFID,
	}

	// A username is required for Auth0 mapping, so bail out early if it's
	// missing. Values containing a space or "@" are bogus (e.g. an email
	// address stored where a username belongs by problematic SCORM user
	// syncing) and are rejected rather than synced verbatim into v2 as a
	// literal identifier (committee members, project/org FGA writer and
	// auditor lists, etc.).
	username := row.Username.String
	if username == "" {
		return nil, fmt.Errorf("user %s has no username in merged_user record", row.SFID)
	}
	if strings.ContainsAny(username, " @") {
		return nil, fmt.Errorf("user %s has an invalid username in merged_user record", row.SFID)
	}
	user.Username = username
	user.FirstName = row.FirstName.String
	user.LastName = row.LastName.String

	// Map avatar from photo_url__c (LF platform profile picture).
	user.Avatar = row.PhotoURL.String

	// Look up user's primary email from the alternate email table.
	if email, emailErr := getPrimaryEmailForUser(ctx, row.SFID); emailErr == nil && email != "" {
		user.Email = email
	} else if emailErr != nil {
		logger.With("platform_id", row.SFID, "error", emailErr).DebugContext(ctx, "failed to lookup primary email for user")
	}

	return user, nil
}

// lookupB2BUser fetches user information from the salesforce_b2b-User table via v1-objects KV bucket.
// B2B users (e.g. opportunity owners) live in the Salesforce B2B org. V1User is reused here because
// the fields we care about (FirstName, LastName, Email, Username, FullPhotoUrl→Avatar) exist in both schemas.
func lookupB2BUser(ctx context.Context, b2bUserID string) (*V1User, error) {
	userKey := fmt.Sprintf("salesforce_b2b-User.%s", b2bUserID)

	userData, exists, err := getV1ObjectData(ctx, userKey)
	if err != nil {
		return nil, fmt.Errorf("failed to get b2b user data: %w", err)
	}
	if !exists {
		return nil, fmt.Errorf("b2b user %s not found or is deleted in v1-objects KV bucket", b2bUserID)
	}

	user := &V1User{ID: b2bUserID}

	if firstName, ok := userData["FirstName"].(string); ok {
		user.FirstName = firstName
	}
	if lastName, ok := userData["LastName"].(string); ok {
		user.LastName = lastName
	}
	if email, ok := userData["Email"].(string); ok {
		user.Email = email
	}
	if username, ok := userData["Username"].(string); ok {
		user.Username = username
	}
	if photoURL, ok := userData["FullPhotoUrl"].(string); ok {
		user.Avatar = photoURL
	}

	return user, nil
}

// getPrimaryEmailForUser retrieves the primary email address for a user from
// the v1 platform database: the active row flagged primary_email__c, falling
// back to the first active row when none is flagged.
func getPrimaryEmailForUser(ctx context.Context, userSfid string) (string, error) {
	email, err := dbGetPrimaryEmailForUser(ctx, userSfid)
	if err != nil {
		return "", err
	}
	if email == "" {
		return "", fmt.Errorf("no valid emails found for user %s", userSfid)
	}
	return email, nil
}

// errAmbiguousDefactoPrimaryEmail indicates that more than one of a user's
// alternate email rows qualifies (active and verified) and none is flagged
// primary, so which row (if any) should be treated as the de-facto primary
// is genuinely ambiguous. This is a deterministic v1 data condition, not a
// transient failure: retrying the same read will reach the same result
// until the underlying data is fixed, so callers should not request
// redelivery/retry for it, unlike other errors from
// unlike other errors from dbIsSoleQualifyingAlternateEmail.
var errAmbiguousDefactoPrimaryEmail = errors.New("ambiguous de-facto primary alternate email")

// ResolveV1UserSFIDByUsername looks up a v1 user SFID by username live in the
// v1 platform database.
// Returns (sfid, nil) on success, ("", nil) on miss, or ("", error) on failure.
func ResolveV1UserSFIDByUsername(ctx context.Context, username string) (string, error) {
	return dbResolveUserSFIDByUsername(ctx, username)
}

// resolveV1UserSFIDByUsernameFn is injectable for tests: it lets
// handleUserProfileUpdated be driven end-to-end (including its per-sfid
// skills-reconcile ordering guarantee) without a live v1 platform DB.
var resolveV1UserSFIDByUsernameFn = ResolveV1UserSFIDByUsername

// lookupUserByUsername looks up a username live in the v1 platform database
// and returns the resolved V1User and SFID in a single operation.
// Returns (nil, "") on any miss or error.
func lookupUserByUsername(ctx context.Context, username string) (*V1User, string) {
	row, err := dbLookupMergedUserRowByUsername(ctx, username)
	if err != nil {
		logger.With(errKey, err, "username", username).
			WarnContext(ctx, "failed to query v1 user by username for enrichment")
		return nil, ""
	}
	if row == nil {
		return nil, ""
	}
	user, err := mergedUserRowToV1User(ctx, row)
	if err != nil {
		logger.With(errKey, err, "username", username, "sfid", row.SFID).
			WarnContext(ctx, "failed to build v1 user for enrichment")
		return nil, ""
	}
	return user, row.SFID
}

// lookupUserByUsernameForACS is the v1 username resolver used during ACS project
// settings merge. Tests may replace it to stub v1 lookups.
var lookupUserByUsernameForACS = lookupUserByUsername

// ResolveV1UserSFIDByEmail looks up a v1 user SFID by email live in the v1
// platform database. Only live alternate email rows that are verified or
// flagged primary match, and the address must belong to exactly one contact.
// Returns (sfid, nil) on success, ("", nil) on miss, an error wrapping
// errAmbiguousV1Contact when more than one live contact holds the
// address, or ("", error) on failure (lfx-self-serve-ops#1937).
func ResolveV1UserSFIDByEmail(ctx context.Context, email string) (string, error) {
	return dbResolveUserSFIDByEmail(ctx, email)
}

// normalizeDomain strips protocol, www prefix, and any path component from a website
// string and lowercases it, producing a bare hostname suitable for exact domain comparison.
func normalizeDomain(website string) string {
	s := strings.ToLower(strings.TrimSpace(website))
	for _, prefix := range []string{"https://", "http://"} {
		s = strings.TrimPrefix(s, prefix)
	}
	s = strings.TrimPrefix(s, "www.")
	if i := strings.Index(s, "/"); i != -1 {
		s = s[:i]
	}
	return s
}

// createV1OrgInOrgSvc creates a new organization in the v1 Organization Service.
func createV1OrgInOrgSvc(ctx context.Context, name, website string) (*V1Organization, error) {
	apiURL := fmt.Sprintf("%sorganization-service/v1/orgs", cfg.LFXAPIGateway.String())

	reqBody, err := json.Marshal(V1OrganizationCreateRequest{Name: name, Website: website})
	if err != nil {
		return nil, fmt.Errorf("failed to marshal org create request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, apiURL, bytes.NewReader(reqBody))
	if err != nil {
		return nil, fmt.Errorf("failed to create org create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := v1HTTPClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to send org create request: %w", err)
	}
	defer resp.Body.Close() //nolint:errcheck

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read org create response: %w", err)
	}

	if resp.StatusCode != http.StatusCreated {
		return nil, &v1OrgCreateStatusError{StatusCode: resp.StatusCode, Name: name, Website: website, Body: string(body)}
	}

	var orgResp V1OrganizationResponse
	if err := json.Unmarshal(body, &orgResp); err != nil {
		return nil, fmt.Errorf("failed to unmarshal org create response: %w", err)
	}

	return &V1Organization{
		ID:     orgResp.ID,
		Name:   orgResp.Name,
		Domain: orgResp.Domain,
	}, nil
}

// v1OrgCreateStatusError is a non-201 response to an Organization Service
// org create.
type v1OrgCreateStatusError struct {
	StatusCode int
	Name       string
	Website    string
	Body       string
}

func (e *v1OrgCreateStatusError) Error() string {
	return fmt.Sprintf("org service returned status %d creating org name=%q website=%q: %s", e.StatusCode, e.Name, e.Website, e.Body)
}

// message returns the Message of the Organization Service error body
// ({"Code":"409","Message":"...","XRequestID":"..."}), or the raw body when
// it is not that JSON.
func (e *v1OrgCreateStatusError) message() string {
	var body struct {
		Message string `json:"Message"`
	}
	if err := json.Unmarshal([]byte(e.Body), &body); err == nil && body.Message != "" {
		return body.Message
	}
	return e.Body
}

// Organization Service POST /v1/orgs 409 messages that need more than the
// re-search. The service returns 409 for every create conflict: "website
// already exists" and "name already exists" (its website and name uniqueness
// checks), "organization exists" and "This organisation already exists and
// waiting for its approval" (an existing org with that name), the Clearbit
// conflict below, and the concurrent create below. Other create failures
// are mostly 400 "Something went wrong".
const (
	// v1OrgCreateConcurrentMessage: another request is creating an org with
	// the same name and website (a 60 s lock). The re-search could not see
	// that org yet; the retry finds it.
	v1OrgCreateConcurrentMessage = "the same organization is being created at the same time"
	// v1OrgCreateClearbitNamePrefix: Clearbit maps the website to an org
	// legal name other than the one sent, and an account with that legal
	// name exists. The legal name follows the prefix.
	v1OrgCreateClearbitNamePrefix = "the website provided is linked to another existing organization: "
)

// v1OrgCreateConflict returns the status error for an Organization Service
// create rejected with 409 Conflict, or nil for any other error.
func v1OrgCreateConflict(err error) *v1OrgCreateStatusError {
	var statusErr *v1OrgCreateStatusError
	if errors.As(err, &statusErr) && statusErr.StatusCode == http.StatusConflict {
		return statusErr
	}
	return nil
}

// clearbitConflictName returns the org legal name in a Clearbit name
// conflict message, or "" for any other message. The service wraps its
// errors, so the message may carry a prefix and a ": conflict" suffix.
func clearbitConflictName(message string) string {
	i := strings.Index(message, v1OrgCreateClearbitNamePrefix)
	if i < 0 {
		return ""
	}
	name := message[i+len(v1OrgCreateClearbitNamePrefix):]
	return strings.TrimSpace(strings.TrimSuffix(name, ": conflict"))
}

// resolveV1OrgID resolves a v1 B2C account SFID for a v2 organization by
// searching salesforce.account by website domain (see
// searchV1B2CAccountByDomain). If no account matches and both name and
// website are provided, it creates a new org via the v1 Organization
// Service. Returns empty string (no error) if the org cannot be found and
// there is insufficient data to create one.
//
// When the create is rejected with 409 Conflict, the account it conflicts
// with is searched for the way the Organization Service checks uniqueness
// (findV1OrgAfterCreateConflict). If it is still not found the error wraps
// errV1OrgCreateConflict as well as errV1OrgCreateFailed. A concurrent create
// of the same org and any other create failure wrap errV1OrgCreateFailed. A
// database error in either search wraps errV1OrgSearchFailed.
func resolveV1OrgID(ctx context.Context, name, website string) (string, error) {
	if website != "" {
		accountSFID, err := searchV1B2CAccountByDomainFn(ctx, normalizeDomain(website))
		if err != nil {
			return "", fmt.Errorf("%w: %w", errV1OrgSearchFailed, err)
		}
		if accountSFID != "" {
			return accountSFID, nil
		}
	}

	if name == "" || website == "" {
		logger.With("name", name, "website", website).
			DebugContext(ctx, "insufficient data to create v1 organization, skipping org resolution")
		return "", nil
	}

	created, err := createV1OrgInOrgSvcFn(ctx, name, website)
	if err == nil {
		return created.ID, nil
	}
	conflict := v1OrgCreateConflict(err)
	if conflict == nil || strings.Contains(conflict.message(), v1OrgCreateConcurrentMessage) {
		return "", fmt.Errorf("%w: %w", errV1OrgCreateFailed, err)
	}
	accountSFID, findErr := findV1OrgAfterCreateConflict(ctx, name, website, clearbitConflictName(conflict.message()))
	if findErr != nil {
		return "", fmt.Errorf("%w after create conflict: %w", errV1OrgSearchFailed, findErr)
	}
	if accountSFID != "" {
		return accountSFID, nil
	}
	return "", fmt.Errorf("%w: %w: %w", errV1OrgCreateFailed, errV1OrgCreateConflict, err)
}

// createV1OrgInOrgSvcFn is the Organization Service org create. Tests may
// replace it to stub the API call.
var createV1OrgInOrgSvcFn = createV1OrgInOrgSvc

// findAccountsForOrgCreateConflictFn is the query behind
// findV1OrgAfterCreateConflict. Tests may replace it to stub the database.
var findAccountsForOrgCreateConflictFn = dbFindAccountsForOrgCreateConflict

// trimV1OrgServiceWebsite mirrors the Organization Service's
// TrimWebsiteValue, the value its website uniqueness check compares: the
// lowercased URL host without a leading "www.". A website that does not
// parse falls back to stripping the https://, http:// and www. prefixes and
// a trailing "/" from the original value.
func trimV1OrgServiceWebsite(website string) string {
	input := strings.ToLower(website)
	if !strings.HasPrefix(input, "http://") && !strings.HasPrefix(input, "https://") {
		input = "https://" + input
	}
	parsed, err := url.Parse(input)
	if err != nil {
		trimmed := strings.TrimPrefix(strings.TrimPrefix(strings.TrimPrefix(website, "https://"), "http://"), "www.")
		return strings.TrimSuffix(trimmed, "/")
	}
	return strings.TrimPrefix(parsed.Host, "www.")
}

// v1OrgServiceTrimmedWebsite mirrors the Organization Service's
// trimmedWebsiteField SQL expression (v1OrgServiceTrimmedWebsiteSQL) for a
// column value: every "https://", "http://" and "www." removed, then
// trailing "/" trimmed.
func v1OrgServiceTrimmedWebsite(value string) string {
	for _, s := range []string{"https://", "http://", "www."} {
		value = strings.ReplaceAll(value, s, "")
	}
	return strings.TrimRight(value, "/")
}

// findV1OrgAfterCreateConflict looks for the salesforce.account row an
// Organization Service create conflicted with, using the service's own
// uniqueness rules, slightly widened, rather than the domain search that
// missed it: website (the service's check) or account_domain__c (which the
// service does not check, but which the domain search treats as the primary
// domain) equal to the website as the service trims it
// (trimV1OrgServiceWebsite), or a name equal case-insensitively to name or
// to clearbitName (the legal name in a Clearbit conflict, which the service
// compares exactly); not soft-deleted,
// of any record type, excluding the individual placeholder accounts. A
// website match ranks above a name-only match, then
// compareAccountsForDomainMatch (B2B-backed accounts first) against the v2
// website's domain, so a B2B-backed account matching only by name never
// beats a website match; several
// matches are logged at WARN. Returns "" when none match.
func findV1OrgAfterCreateConflict(ctx context.Context, name, website, clearbitName string) (string, error) {
	trimmedWebsite := trimV1OrgServiceWebsite(website)
	var names []string
	for _, n := range []string{name, clearbitName} {
		if n = strings.TrimSpace(n); n != "" {
			names = append(names, n)
		}
	}
	log := logger.With("organization_name", name, "organization_website", website, "clearbit_name", clearbitName)
	matches, err := findAccountsForOrgCreateConflictFn(ctx, trimmedWebsite, names, v1IndividualPlaceholderAccountSFIDs)
	if err != nil {
		return "", err
	}
	if len(matches) == 0 {
		log.InfoContext(ctx, "v1 org create conflicted; no account matches the website or name")
		return "", nil
	}
	websiteMatch := func(row *accountRow) bool {
		return trimmedWebsite != "" &&
			(v1OrgServiceTrimmedWebsite(row.Website.String) == trimmedWebsite ||
				v1OrgServiceTrimmedWebsite(row.Domain.String) == trimmedWebsite)
	}
	domain := normalizeDomain(website)
	slices.SortStableFunc(matches, func(a, b accountRow) int {
		if aw, bw := websiteMatch(&a), websiteMatch(&b); aw != bw {
			if aw {
				return -1
			}
			return 1
		}
		return compareAccountsForDomainMatch(a, b, domain)
	})
	log = log.With("account_sfid", matches[0].ID, "website_match", websiteMatch(&matches[0]))
	if len(matches) > 1 {
		log.With("candidate_ids", accountRowIDs(matches)).
			WarnContext(ctx, "v1 org create conflicted; several accounts match the website or name, selecting by website match, B2B account, match rank, alias count, and age")
	} else {
		log.InfoContext(ctx, "v1 org create conflicted; found the existing account")
	}
	return matches[0].ID, nil
}

// lookupB2CAccountBySFIDFn is the salesforce.account lookup by sfid. Tests
// may replace it to stub database lookups.
var lookupB2CAccountBySFIDFn = dbLookupB2CAccountBySFID

// v1OrgServiceRecordTypeIDs are the salesforce.account record types the v1
// Organization Service returns (Company Account, Project Account). They are
// its ORG_SERVICE_RECORD_TYPE_ID setting, the same in dev, staging, and prod.
var v1OrgServiceRecordTypeIDs = []string{"01241000000bkf1AAA", "01241000001E1xlAAC"}

// errV1OrgUnresolved marks an account the v1 Organization Service would not
// return (missing, soft-deleted, or another record type) or that has an empty
// name, as opposed to a database failure.
var errV1OrgUnresolved = errors.New("v1 organization unresolved")

// lookupV1Org resolves an account SFID to the organization the v1
// Organization Service returned from GET /v1/orgs/{sfid}, reading the same
// salesforce.account row from the v1 platform database. That endpoint
// matched the sfid exactly, only rows whose isdeleted is false and whose
// record type is in v1OrgServiceRecordTypeIDs, and returned
// account_domain__c as Domains. A missing account and an account with an
// empty name are errors wrapping errV1OrgUnresolved.
func lookupV1Org(ctx context.Context, sfid string) (*V1Organization, error) {
	if sfid == "" {
		return nil, fmt.Errorf("organization SFID cannot be empty")
	}

	row, err := lookupB2CAccountBySFIDFn(ctx, sfid)
	if err != nil {
		return nil, err
	}
	return v1OrgFromAccountRow(ctx, sfid, row)
}

// v1OrgFromAccountRow applies lookupV1Org's rules to row, the
// salesforce.account row read for sfid (nil when there is none).
func v1OrgFromAccountRow(ctx context.Context, sfid string, row *accountRow) (*V1Organization, error) {
	if row == nil || !row.IsDeleted.Valid || row.IsDeleted.Bool ||
		!slices.Contains(v1OrgServiceRecordTypeIDs, row.RecordTypeID.String) {
		return nil, fmt.Errorf("%w: %s not found", errV1OrgUnresolved, sfid)
	}

	if row.Name.String == "" {
		logger.With("org_sfid", sfid).WarnContext(ctx, "v1 organization has empty name")
		return nil, fmt.Errorf("%w: %s has invalid data (empty name)", errV1OrgUnresolved, sfid)
	}

	return &V1Organization{
		ID:     row.ID,
		Name:   row.Name.String,
		Domain: row.Domain.String,
	}, nil
}

// lookupV1MemberOrg resolves a v1 committee member's account__c to the
// organization the v2 member carries. A B2B-backed account (or a missing,
// soft-deleted or unnamed one) resolves exactly as lookupV1Org.
//
// A sparse account (no sfid_b2b, typically an Organization Service "lf..."
// Prospect duplicate) never resolves to a v2 b2b_org, and committee-service
// clears its id, so it would leave a member of a committee that requires an
// organization with none. Such an account is replaced by the B2B-backed
// account whose website or primary domain matches its domain
// (account_domain__c, else website; see findB2BBackedAccountsByDomain), that
// lookupV1Org resolves, and whose name equals the sparse account's (trimmed,
// case-insensitive): anyone can create a sparse account with another
// company's domain through POST /v1/orgs, so the domain alone does not show
// they are the same organization. With none, it resolves to its own id, name
// and that domain (normalized, like V1Organization.Domain a bare domain)
// whatever its record type, so the name and website still satisfy the
// committee's requirement. Database
// errors, including those of the domain search, are returned unwrapped so
// callers retry them.
func lookupV1MemberOrg(ctx context.Context, sfid string) (*V1Organization, error) {
	if sfid == "" {
		return nil, fmt.Errorf("organization SFID cannot be empty")
	}
	row, err := lookupB2CAccountBySFIDFn(ctx, sfid)
	if err != nil {
		return nil, err
	}
	if row == nil || !row.IsDeleted.Valid || row.IsDeleted.Bool || accountIsB2BBacked(row) {
		return v1OrgFromAccountRow(ctx, sfid, row)
	}

	domain := domainForAccountRow(row)
	log := logger.With("account_sfid", sfid, "domain", domain)
	if domain != "" {
		b2bSFIDs, err := findB2BBackedAccountsByDomainFn(ctx, domain)
		if err != nil {
			return nil, fmt.Errorf("failed to search v1 B2B account for domain %s: %w", domain, err)
		}
		// Take the first that lookupV1Org resolves: a B2B-backed account
		// of another record type, for one, does not.
		for _, b2bSFID := range b2bSFIDs {
			org, err := lookupV1Org(ctx, b2bSFID)
			switch {
			case err == nil && !strings.EqualFold(strings.TrimSpace(org.Name), strings.TrimSpace(row.Name.String)):
				// Anyone can create a sparse account with another
				// company's domain (POST /v1/orgs), so the domain alone
				// does not prove they are the same organization.
				log.With("replacement_account_sfid", b2bSFID).
					InfoContext(ctx, "B2B-backed account with the same domain has another name; trying the next")
				continue
			case err == nil:
				// The replacement may match through its website with no
				// account_domain__c. Keep the matched domain as its website,
				// so the member still has one if committee-service clears an
				// id that is not a b2b_org.
				if strings.TrimSpace(org.Domain) == "" {
					org.Domain = domain
				}
				log.With("replacement_account_sfid", b2bSFID).
					InfoContext(ctx, "v1 account has no B2B account; using the B2B-backed account with the same domain")
				return org, nil
			case !errors.Is(err, errV1OrgUnresolved):
				return nil, err
			}
			log.With(errKey, err, "replacement_account_sfid", b2bSFID).
				InfoContext(ctx, "B2B-backed account with the same domain is unresolved; trying the next")
		}
	}

	if row.Name.String == "" {
		log.WarnContext(ctx, "v1 organization has empty name")
		return nil, fmt.Errorf("%w: %s has invalid data (empty name)", errV1OrgUnresolved, sfid)
	}
	log.InfoContext(ctx, "v1 account has no B2B account and none matches its domain; using its name and domain")
	return &V1Organization{ID: row.ID, Name: row.Name.String, Domain: domain}, nil
}

// v1IndividualPlaceholderAccountSFIDs are v1 placeholder accounts used for
// individuals with no organization affiliation. A v2 organization never
// resolves to one of them.
var v1IndividualPlaceholderAccountSFIDs = []string{
	"0014100001NrJWnAAN", // Individual - No Account.
	"001QP00000d1O8QYAU", // Individual - No Account 20.
	"001Kc000002THcsIAG", // individual with no account.
}

// isIndividualPlaceholderAccount reports whether sfid (normalized to 18
// chars) is one of v1IndividualPlaceholderAccountSFIDs.
func isIndividualPlaceholderAccount(sfid string) bool {
	return slices.Contains(v1IndividualPlaceholderAccountSFIDs, sfid)
}

// normalizeAccountSFID trims an account SFID and expands a 15-char
// Salesforce ID to its 18-char form. Any other value, including every
// 18-char ID, is returned trimmed but otherwise unchanged:
// sfidvalidator.Normalize18 recomputes the last three characters of an
// 18-char ID, which rewrites an Organization Service account id ("lf" + 16
// random alphanumerics, no Salesforce checksum) into an id no
// salesforce.account row has.
func normalizeAccountSFID(accountSFID string) string {
	id := strings.TrimSpace(accountSFID)
	if len(id) != 15 {
		return id
	}
	if normalized, err := sfidvalidator.Normalize18(id); err == nil {
		return normalized
	}
	return id
}

// lookupLiveV1B2CAccountSFIDFn is the live salesforce.account SFID check.
// Tests may replace it to stub database lookups.
var lookupLiveV1B2CAccountSFIDFn = lookupLiveV1B2CAccountSFID

// liveV1Account is a live, non-placeholder salesforce.account row found by
// lookupLiveV1B2CAccountSFID.
type liveV1Account struct {
	// SFID is the row's 18-char sfid.
	SFID string
	// B2BBacked reports accountIsB2BBacked for the row.
	B2BBacked bool
	// Domain is domainForAccountRow of the row.
	Domain string
}

// lookupLiveV1B2CAccountSFID returns the live, non-placeholder
// salesforce.account row for accountSFID, or nil when there is none. Errors
// are returned only for database failures.
func lookupLiveV1B2CAccountSFID(ctx context.Context, accountSFID string) (*liveV1Account, error) {
	id := normalizeAccountSFID(accountSFID)
	if id == "" || isIndividualPlaceholderAccount(id) {
		return nil, nil
	}
	row, err := lookupB2CAccountBySFIDFn(ctx, id)
	if err != nil {
		return nil, err
	}
	if row == nil || row.IsDeleted.Bool {
		return nil, nil
	}
	return &liveV1Account{SFID: row.ID, B2BBacked: accountIsB2BBacked(row), Domain: domainForAccountRow(row)}, nil
}

// domainForAccountRow returns the normalized domain of row: its primary
// domain (account_domain__c), or its website when that is empty.
func domainForAccountRow(row *accountRow) string {
	if domain := normalizeDomain(row.Domain.String); domain != "" {
		return domain
	}
	return normalizeDomain(row.Website.String)
}

// domainAliasSeparator splits salesforce.account domain_alias__c values,
// which are comma- and/or newline-separated lists.
var domainAliasSeparator = regexp.MustCompile(`[\s,]+`)

// parseDomainAliases returns the distinct normalized domains in a
// domain_alias__c value. Tokens without a dot (such as the "--- Merged
// Data:" markers left by account merges) are skipped.
func parseDomainAliases(aliases string) []string {
	var domains []string
	for _, token := range domainAliasSeparator.Split(aliases, -1) {
		domain := normalizeDomain(token)
		if !strings.Contains(domain, ".") || slices.Contains(domains, domain) {
			continue
		}
		domains = append(domains, domain)
	}
	return domains
}

// accountMatchesPrimaryDomain reports whether row's normalized website or
// primary domain exactly matches domain.
func accountMatchesPrimaryDomain(row *accountRow, domain string) bool {
	return normalizeDomain(row.Website.String) == domain ||
		normalizeDomain(row.Domain.String) == domain
}

// accountMatchesDomain reports whether row's normalized website, primary
// domain, or any domain alias exactly matches domain.
func accountMatchesDomain(row *accountRow, domain string) bool {
	return accountMatchesPrimaryDomain(row, domain) ||
		slices.Contains(parseDomainAliases(row.DomainAlias.String), domain)
}

// searchV1B2CAccountByDomainFn is the salesforce.account domain search.
// Tests may replace it to stub database lookups.
var searchV1B2CAccountByDomainFn = searchV1B2CAccountByDomain

// searchV1B2CAccountByDomain returns the sfid of the live salesforce.account
// whose website, primary domain, or domain aliases match domain (which must
// already be normalized with normalizeDomain), case-insensitively. When
// several accounts match, see compareAccountsForDomainMatch for which one
// wins. Returns "" when none match.
func searchV1B2CAccountByDomain(ctx context.Context, domain string) (string, error) {
	matches, err := rankV1B2CAccountsByDomain(ctx, domain)
	if err != nil || len(matches) == 0 {
		return "", err
	}
	if len(matches) > 1 {
		logger.With(
			"domain", domain,
			"candidate_ids", accountRowIDs(matches),
			"selected_account_sfid", matches[0].ID,
			"selected_b2b_backed", accountIsB2BBacked(&matches[0]),
		).WarnContext(ctx, "multiple v1 accounts match domain, selecting by B2B account, match rank, alias count, and age")
	}
	return matches[0].ID, nil
}

// findB2BBackedAccountsByDomainFn is findB2BBackedAccountsByDomain. Tests
// may replace it to stub database lookups.
var findB2BBackedAccountsByDomainFn = findB2BBackedAccountsByDomain

// findB2BBackedAccountsByDomain returns the sfids of the B2B-backed
// (accountIsB2BBacked) live salesforce.account rows whose website or
// primary domain matches domain (already normalized with normalizeDomain),
// in compareAccountsForDomainMatch order. It is used to replace an account
// that was named explicitly, so alias-only matches are left out: an alias
// list rolls a subsidiary's domain up onto its parent, which is a different
// organization from the one named.
func findB2BBackedAccountsByDomain(ctx context.Context, domain string) ([]string, error) {
	matches, err := rankV1B2CAccountsByDomain(ctx, domain)
	if err != nil {
		return nil, err
	}
	var ids []string
	for i := range matches {
		if accountIsB2BBacked(&matches[i]) && accountMatchesPrimaryDomain(&matches[i], domain) {
			ids = append(ids, matches[i].ID)
		}
	}
	return ids, nil
}

// findB2CAccountCandidatesByDomainFn is the domain candidate query behind
// rankV1B2CAccountsByDomain. Tests may replace it to stub the database.
var findB2CAccountCandidatesByDomainFn = dbFindB2CAccountCandidatesByDomain

// rankV1B2CAccountsByDomain returns the live, non-placeholder
// salesforce.account rows whose website, primary domain, or domain aliases
// match domain (already normalized with normalizeDomain), sorted by
// compareAccountsForDomainMatch.
func rankV1B2CAccountsByDomain(ctx context.Context, domain string) ([]accountRow, error) {
	if domain == "" {
		return nil, nil
	}
	candidates, err := findB2CAccountCandidatesByDomainFn(ctx, domain, v1IndividualPlaceholderAccountSFIDs)
	if err != nil {
		return nil, err
	}
	if len(candidates) == accountDomainCandidateLimit {
		logger.With("domain", domain, "limit", accountDomainCandidateLimit).
			WarnContext(ctx, "v1 account domain candidates hit the query limit; alias-only matches may have been dropped")
	}
	var matches []accountRow
	for i := range candidates {
		if accountMatchesDomain(&candidates[i], domain) {
			matches = append(matches, candidates[i])
		}
	}
	slices.SortStableFunc(matches, func(a, b accountRow) int {
		return compareAccountsForDomainMatch(a, b, domain)
	})
	return matches, nil
}

// accountRowIDs returns the IDs of rows, in order.
func accountRowIDs(rows []accountRow) []string {
	ids := make([]string, 0, len(rows))
	for _, row := range rows {
		ids = append(ids, row.ID)
	}
	return ids
}

// compareAccountsForDomainMatch orders accounts matching domain so that
// B2B-backed accounts (accountIsB2BBacked) come first: the Organization
// Service creates sparse Prospect duplicates ("lf..." ids, no B2B account)
// that often share the website of a company's real account, and are often
// older. Then website or primary domain matches come before alias-only
// matches (alias lists roll up subsidiary domains onto parent accounts), then
// by descending domain alias count, then ascending createddate (missing dates
// last), then ascending sfid.
func compareAccountsForDomainMatch(a, b accountRow, domain string) int {
	if aB2B, bB2B := accountIsB2BBacked(&a), accountIsB2BBacked(&b); aB2B != bB2B {
		if aB2B {
			return -1
		}
		return 1
	}
	aPrimary, bPrimary := accountMatchesPrimaryDomain(&a, domain), accountMatchesPrimaryDomain(&b, domain)
	if aPrimary != bPrimary {
		if aPrimary {
			return -1
		}
		return 1
	}
	if c := cmp.Compare(len(parseDomainAliases(b.DomainAlias.String)), len(parseDomainAliases(a.DomainAlias.String))); c != 0 {
		return c
	}
	switch {
	case a.CreatedDate.Valid && !b.CreatedDate.Valid:
		return -1
	case !a.CreatedDate.Valid && b.CreatedDate.Valid:
		return 1
	case a.CreatedDate.Valid && b.CreatedDate.Valid:
		if c := a.CreatedDate.Time.Compare(b.CreatedDate.Time); c != 0 {
			return c
		}
	}
	return cmp.Compare(a.ID, b.ID)
}

// projectServiceCommitteeCreate is the request body for POST /v2/projects/{projectId}/committees.
type projectServiceCommitteeCreate struct {
	Name                  string `json:"Name"`
	Category              string `json:"Category"`
	Description           string `json:"Description,omitempty"`
	Website               string `json:"CommitteeWebsite,omitempty"`
	CommitteeID           string `json:"CommitteeID,omitempty"` // parent committee ID if creating a subcommittee
	SSOGroupEnabled       *bool  `json:"SSOGroupEnabled,omitempty"`
	BusinessEmailRequired *bool  `json:"BusinessEmailRequired,omitempty"`
	EnableVoting          *bool  `json:"EnableVoting,omitempty"`
	PublicEnabled         *bool  `json:"PublicEnabled,omitempty"`
	PublicName            string `json:"PublicName,omitempty"`
	JoinMode              string `json:"JoinMode,omitempty"`
	MailingList           string `json:"MailingList,omitempty"`
	ChatChannel           string `json:"ChatChannel,omitempty"`
	// MembersCanViewSocialListening is a v2 committee setting.
	MembersCanViewSocialListening *bool `json:"MembersCanViewSocialListening,omitempty"`
}

// projectServiceCommitteeUpdate is the request body for PATCH /v2/projects/{projectId}/committees/{committeeID}.
//
// Neither this body nor projectServiceCommitteeCreate carries SSOGroupName:
// project-management ignores it on create and PATCH. v1 generates and owns
// sso_group_name (a slug of the project slug and committee name, set when SSO
// is enabled and the name is empty).
type projectServiceCommitteeUpdate struct {
	Name                  *string `json:"Name,omitempty"`
	Category              *string `json:"Category,omitempty"`
	Description           *string `json:"Description,omitempty"`
	Website               *string `json:"CommitteeWebsite,omitempty"`
	CommitteeID           *string `json:"CommitteeID,omitempty"` // parent committee ID if creating a subcommittee
	SSOGroupEnabled       *bool   `json:"SSOGroupEnabled,omitempty"`
	BusinessEmailRequired *bool   `json:"BusinessEmailRequired,omitempty"`
	EnableVoting          *bool   `json:"EnableVoting,omitempty"`
	PublicEnabled         *bool   `json:"PublicEnabled,omitempty"`
	PublicName            *string `json:"PublicName,omitempty"`
	JoinMode              *string `json:"JoinMode,omitempty"`
	MailingList           *string `json:"MailingList,omitempty"`
	ChatChannel           *string `json:"ChatChannel,omitempty"`
	// MembersCanViewSocialListening is a v2 committee setting.
	MembersCanViewSocialListening *bool `json:"MembersCanViewSocialListening,omitempty"`
}

// projectServiceCommitteeResponse is the response from the project service for creating and updating committees.
type projectServiceCommitteeResponse struct {
	ID              string `json:"ID"`
	Name            string `json:"Name"`
	Category        string `json:"Category"`
	Description     string `json:"Description"`
	Website         string `json:"CommitteeWebsite"`
	CommitteeID     string `json:"CommitteeID"`
	SSOGroupEnabled bool   `json:"SSOGroupEnabled"`
	PublicEnabled   bool   `json:"PublicEnabled"`
	PublicName      string `json:"PublicName"`
}

// v1CommitteeCreateStatusError supports classification without parsing response
// text or retaining/logging a response body that may contain user-supplied data.
type v1CommitteeCreateStatusError struct{ StatusCode int }

func (e *v1CommitteeCreateStatusError) Error() string {
	return fmt.Sprintf("v1 committee create returned HTTP %d", e.StatusCode)
}

// createCommittee creates a committee in Postgres via the Project Service v2 API.
// projectSFID is the v1 Salesforce ID of the parent project.
func createV1Committee(ctx context.Context, projectSFID string, payload projectServiceCommitteeCreate) (*projectServiceCommitteeResponse, error) {
	apiURL := fmt.Sprintf("%sproject-service/v2/projects/%s/committees", cfg.LFXAPIGateway.String(), projectSFID)

	body, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal create committee payload: %w", err)
	}

	logger.DebugContext(ctx, "createV1Committee request", "url", apiURL, "payload", string(body))

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, apiURL, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := v1HTTPClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to send create committee request: %w", err)
	}
	defer resp.Body.Close() //nolint:errcheck

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read create committee response: %w", err)
	}

	logger.DebugContext(ctx, "createV1Committee response", "status", resp.StatusCode, "url", resp.Request.URL.String(), "body", string(respBody))

	if resp.StatusCode != http.StatusCreated {
		return nil, &v1CommitteeCreateStatusError{StatusCode: resp.StatusCode}
	}

	var result projectServiceCommitteeResponse
	if err := json.Unmarshal(respBody, &result); err != nil {
		return nil, fmt.Errorf("failed to unmarshal create committee response: %w", err)
	}

	return &result, nil
}

// updateV1Committee updates a committee in Postgres via the Project Service v2 API.
// projectSFID is the v1 Salesforce ID of the parent project.
// committeeSFID is the v1 Salesforce ID of the committee.
func updateV1Committee(ctx context.Context, projectSFID, committeeSFID string, payload projectServiceCommitteeUpdate) error {
	apiURL := fmt.Sprintf("%sproject-service/v2/projects/%s/committees/%s", cfg.LFXAPIGateway.String(), projectSFID, committeeSFID)

	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("failed to marshal update committee payload: %w", err)
	}

	logger.DebugContext(ctx, "updateV1Committee request", "url", apiURL, "payload", string(body))

	req, err := http.NewRequestWithContext(ctx, http.MethodPatch, apiURL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := v1HTTPClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to send update committee request: %w", err)
	}
	defer resp.Body.Close() //nolint:errcheck

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("failed to read update committee response: %w", err)
	}

	logger.DebugContext(ctx, "updateV1Committee response", "status", resp.StatusCode, "body", string(respBody))

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("project service returned status %d updating committee %s for project %s: %s", resp.StatusCode, committeeSFID, projectSFID, string(respBody))
	}

	return nil
}

// deleteV1Committee deletes a committee in Postgres via the Project Service v2 API.
// projectSFID is the v1 Salesforce ID of the parent project.
// committeeSFID is the v1 Salesforce ID of the committee.
func deleteV1Committee(ctx context.Context, projectSFID, committeeSFID string) error {
	apiURL := fmt.Sprintf("%sproject-service/v2/projects/%s/committees/%s", cfg.LFXAPIGateway.String(), projectSFID, committeeSFID)

	logger.DebugContext(ctx, "deleteV1Committee request", "url", apiURL)

	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, apiURL, nil)
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}

	resp, err := v1HTTPClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to send delete committee request: %w", err)
	}
	defer resp.Body.Close() //nolint:errcheck

	respBody, _ := io.ReadAll(resp.Body)
	logger.DebugContext(ctx, "deleteV1Committee response", "status", resp.StatusCode, "body", string(respBody))

	// Treat 404 as already-deleted (idempotent — safe for JetStream redelivery when V1
	// completed the delete but its response was lost).
	if resp.StatusCode == http.StatusNotFound {
		logger.With("project_sfid", projectSFID, "committee_sfid", committeeSFID).
			InfoContext(ctx, "v1 committee already absent on delete, treating as success")
		return nil
	}
	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("project service returned status %d deleting committee %s for project %s: %s", resp.StatusCode, committeeSFID, projectSFID, string(respBody))
	}

	return nil
}

// projectServiceProjectCreate is the request body for POST /project-service/v1/projects.
// Field names mirror the v1 project-service HTTP API contract (verified against the
// TypeScript consumers in linuxfoundation/lfx-pcc — packages/lfx-pcc/interfaces/project.d.ts
// and apps/v1-backend/src/helpers/environment-reset/data/data-type.d.ts).
//
// omitempty is used everywhere except Name and ProjectType so unset v2 fields don't
// overwrite v1 defaults or existing values. Only fields the v2 project model actually
// exposes are represented here; the richer v1-only legal metadata (MSA URLs, industry
// sector, etc.) is intentionally left unset per LFXV2 self-serve #2003.
type projectServiceProjectCreate struct {
	Name                           string   `json:"Name"`
	ProjectType                    string   `json:"ProjectType"`
	Slug                           string   `json:"Slug,omitempty"`
	Description                    string   `json:"Description,omitempty"`
	Parent                         string   `json:"Parent,omitempty"` // parent project SFID
	Status                         string   `json:"Status,omitempty"` // v2 stage
	Category                       string   `json:"Category,omitempty"`
	EntityName                     string   `json:"EntityName,omitempty"`
	EntityType                     string   `json:"EntityType,omitempty"` // v2 legal_entity_type
	Funding                        string   `json:"Funding,omitempty"`
	Model                          []string `json:"Model,omitempty"` // v2 funding_model
	Industry                       []string `json:"Industry,omitempty"`
	Technology                     []string `json:"Technology,omitempty"`
	TechActivityType               []string `json:"TechActivityType,omitempty"`
	CharterURL                     string   `json:"CharterURL,omitempty"`
	AutoJoinEnabled                *bool    `json:"AutoJoinEnabled,omitempty"`
	StartDate                      string   `json:"StartDate,omitempty"` // v2 formation_date, date-only
	ProjectLogo                    string   `json:"ProjectLogo,omitempty"`
	RepositoryURL                  string   `json:"RepositoryURL,omitempty"`
	Website                        string   `json:"Website,omitempty"`
	ProjectEntityDissolutionDate   string   `json:"ProjectEntityDissolutionDate,omitempty"`   // date-only
	ProjectEntityFormationDocument string   `json:"ProjectEntityFormationDocument,omitempty"` // URL
	LegalParentID                  string   `json:"LegalParentID,omitempty"`                  // legal parent SFID
}

// projectServiceProjectUpdate is the request body for PATCH /project-service/v1/projects/{sfid}.
// Nil fields are omitted (leave v1 untouched); non-nil empty values are sent
// explicitly so the v1 PATCH can clear a field.
type projectServiceProjectUpdate struct {
	Name                           *string   `json:"Name,omitempty"`
	Slug                           *string   `json:"Slug,omitempty"`
	Description                    *string   `json:"Description,omitempty"`
	Parent                         *string   `json:"Parent,omitempty"`
	ProjectType                    *string   `json:"ProjectType,omitempty"` // v2 is_foundation: true→"Project Group", false→"Project"
	Status                         *string   `json:"Status,omitempty"`
	Category                       *string   `json:"Category,omitempty"`
	EntityName                     *string   `json:"EntityName,omitempty"`
	EntityType                     *string   `json:"EntityType,omitempty"`
	Funding                        *string   `json:"Funding,omitempty"`
	Model                          *[]string `json:"Model,omitempty"`
	Industry                       *[]string `json:"Industry,omitempty"`
	Technology                     *[]string `json:"Technology,omitempty"`
	TechActivityType               *[]string `json:"TechActivityType,omitempty"`
	CharterURL                     *string   `json:"CharterURL,omitempty"`
	AutoJoinEnabled                *bool     `json:"AutoJoinEnabled,omitempty"`
	StartDate                      *string   `json:"StartDate,omitempty"`
	ProjectLogo                    *string   `json:"ProjectLogo,omitempty"`
	RepositoryURL                  *string   `json:"RepositoryURL,omitempty"`
	Website                        *string   `json:"Website,omitempty"`
	ProjectEntityDissolutionDate   *string   `json:"ProjectEntityDissolutionDate,omitempty"`
	ProjectEntityFormationDocument *string   `json:"ProjectEntityFormationDocument,omitempty"`
	LegalParentID                  *string   `json:"LegalParentID,omitempty"`
}

// projectServiceProjectResponse is the relevant subset of the response returned by
// POST /project-service/v1/projects. The v1 API returns the full project record but we
// only need the SFID (ID) to persist the v1↔v2 mapping.
type projectServiceProjectResponse struct {
	ID   string `json:"ID"`
	Name string `json:"Name"`
	Slug string `json:"Slug"`
}

// createV1Project creates a project in v1 via POST /project-service/v1/projects.
// Called on receipt of an lfx.project.created indexer event whose reverse mapping
// is absent (i.e. the v2 project did not originate in v1).
func createV1Project(ctx context.Context, payload projectServiceProjectCreate) (*projectServiceProjectResponse, error) {
	apiURL := fmt.Sprintf("%sproject-service/v1/projects", cfg.LFXAPIGateway.String())

	body, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal create project payload: %w", err)
	}

	logger.DebugContext(ctx, "createV1Project request", "url", apiURL, "payload", string(body))

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, apiURL, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := v1HTTPClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to send create project request: %w", err)
	}
	defer resp.Body.Close() //nolint:errcheck

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read create project response: %w", err)
	}

	logger.DebugContext(ctx, "createV1Project response", "status", resp.StatusCode, "url", resp.Request.URL.String(), "body", string(respBody))

	// The v1 project-service returns 201 Created on success (verified via the
	// lfx-pcc data-generator consumer). Accept 200 too in case the shape ever
	// changes; anything else is an error.
	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("project service returned status %d creating project: %s", resp.StatusCode, string(respBody))
	}

	var result projectServiceProjectResponse
	if err := json.Unmarshal(respBody, &result); err != nil {
		return nil, fmt.Errorf("failed to unmarshal create project response: %w", err)
	}

	return &result, nil
}

// updateV1Project patches a project in v1 via PATCH /project-service/v1/projects/{sfid}.
func updateV1Project(ctx context.Context, projectSFID string, payload projectServiceProjectUpdate) error {
	apiURL := fmt.Sprintf("%sproject-service/v1/projects/%s", cfg.LFXAPIGateway.String(), projectSFID)

	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("failed to marshal update project payload: %w", err)
	}

	logger.DebugContext(ctx, "updateV1Project request", "url", apiURL, "payload", string(body))

	req, err := http.NewRequestWithContext(ctx, http.MethodPatch, apiURL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := v1HTTPClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to send update project request: %w", err)
	}
	defer resp.Body.Close() //nolint:errcheck

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("failed to read update project response: %w", err)
	}

	logger.DebugContext(ctx, "updateV1Project response", "status", resp.StatusCode, "body", string(respBody))

	// Accept 200 (typical PATCH) and 204 (No Content).
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("project service returned status %d updating project %s: %s", resp.StatusCode, projectSFID, string(respBody))
	}

	return nil
}

// deleteV1Project deletes a project in v1 via DELETE /project-service/v1/projects/{sfid}.
func deleteV1Project(ctx context.Context, projectSFID string) error {
	apiURL := fmt.Sprintf("%sproject-service/v1/projects/%s", cfg.LFXAPIGateway.String(), projectSFID)

	logger.DebugContext(ctx, "deleteV1Project request", "url", apiURL)

	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, apiURL, nil)
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}

	resp, err := v1HTTPClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to send delete project request: %w", err)
	}
	defer resp.Body.Close() //nolint:errcheck

	respBody, _ := io.ReadAll(resp.Body)
	logger.DebugContext(ctx, "deleteV1Project response", "status", resp.StatusCode, "body", string(respBody))

	// Accept 204 (No Content — standard for DELETE) and 200. Treat 404 as
	// already-deleted (idempotent — safe for delete retries and for the case
	// where the v1 record was removed out of band).
	if resp.StatusCode == http.StatusNotFound {
		logger.With("project_sfid", projectSFID).InfoContext(ctx, "v1 project already absent on delete, treating as success")
		return nil
	}
	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK {
		return fmt.Errorf("project service returned status %d deleting project %s: %s", resp.StatusCode, projectSFID, string(respBody))
	}

	return nil
}

// projectServiceCommitteeMemberCreate is the request body for POST /v2/projects/{projectId}/committees/{committeeID}/members.
type projectServiceCommitteeMemberCreate struct {
	Email           string `json:"Email"`
	MemberID        string `json:"MemberID,omitempty"`
	OrganizationID  string `json:"OrganizationID,omitempty"`
	FirstName       string `json:"FirstName,omitempty"`
	LastName        string `json:"LastName,omitempty"`
	Title           string `json:"Title,omitempty"`
	Role            string `json:"Role,omitempty"`
	RoleStartDate   string `json:"RoleStartDate,omitempty"`
	RoleEndDate     string `json:"RoleEndDate,omitempty"`
	Status          string `json:"Status,omitempty"`
	AppointedBy     string `json:"AppointedBy,omitempty"`
	VotingStatus    string `json:"VotingStatus,omitempty"`
	VotingStartDate string `json:"VotingStartDate,omitempty"`
	VotingEndDate   string `json:"VotingEndDate,omitempty"`
	Agency          string `json:"Agency,omitempty"`
	Country         string `json:"Country,omitempty"`
}

// projectServiceCommitteeMemberUpdate is the request body for PATCH /v2/projects/{projectId}/committees/{committeeID}/members/{memberID}.
//
// The date fields are pointers so an omitted date (nil) is distinguishable
// from an explicit clear (pointer to ""). Under preserveOmittedDatesHeader v1
// keeps an omitted date; without it, v1 clears every omitted date.
type projectServiceCommitteeMemberUpdate struct {
	Email           string  `json:"Email,omitempty"`
	OrganizationID  string  `json:"OrganizationID,omitempty"`
	Title           string  `json:"Title,omitempty"`
	Role            string  `json:"Role,omitempty"`
	RoleStartDate   *string `json:"RoleStartDate,omitempty"`
	RoleEndDate     *string `json:"RoleEndDate,omitempty"`
	Status          string  `json:"Status,omitempty"`
	AppointedBy     string  `json:"AppointedBy,omitempty"`
	VotingStatus    string  `json:"VotingStatus,omitempty"`
	VotingStartDate *string `json:"VotingStartDate,omitempty"`
	VotingEndDate   *string `json:"VotingEndDate,omitempty"`
	Agency          string  `json:"Agency,omitempty"`
	Country         string  `json:"Country,omitempty"`
}

// preserveOmittedDatesHeader opts the member PATCH into keeping omitted or
// null date fields instead of clearing them (project-management#1540).
const preserveOmittedDatesHeader = "X-Preserve-Omitted-Dates"

// projectServiceCommitteeMemberResponse is the relevant subset of the response returned
// by the create committee member operation.
type projectServiceCommitteeMemberResponse struct {
	ID             string `json:"ID"`
	MemberID       string `json:"MemberID"`
	OrganizationID string `json:"OrganizationID"`
	Email          string `json:"Email"`
	FirstName      string `json:"FirstName"`
	LastName       string `json:"LastName"`
	Role           string `json:"Role"`
	Status         string `json:"Status"`
	VotingStatus   string `json:"VotingStatus"`
}

// createV1CommitteeMember adds a member to a committee via the Project Service v2 API.
func createV1CommitteeMember(ctx context.Context, projectSFID, committeeSFID string, payload projectServiceCommitteeMemberCreate) (*projectServiceCommitteeMemberResponse, error) {
	apiURL := fmt.Sprintf("%sproject-service/v2/projects/%s/committees/%s/members", cfg.LFXAPIGateway.String(), projectSFID, committeeSFID)

	body, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal create committee member payload: %w", err)
	}

	logger.DebugContext(ctx, "createV1CommitteeMember request", "url", apiURL, "payload", string(body))

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, apiURL, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := v1HTTPClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to send create committee member request: %w", err)
	}
	defer resp.Body.Close() //nolint:errcheck

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read create committee member response: %w", err)
	}

	logger.DebugContext(ctx, "createV1CommitteeMember response", "status", resp.StatusCode, "body", string(respBody))

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("project service returned status %d creating member for committee %s: %s", resp.StatusCode, committeeSFID, string(respBody))
	}

	var result projectServiceCommitteeMemberResponse
	if err := json.Unmarshal(respBody, &result); err != nil {
		return nil, fmt.Errorf("failed to unmarshal create committee member response: %w", err)
	}

	return &result, nil
}

// updateV1CommitteeMember updates a committee member via the Project Service v2 API.
func updateV1CommitteeMember(ctx context.Context, projectSFID, committeeSFID, memberSFID string, payload projectServiceCommitteeMemberUpdate) error {
	apiURL := fmt.Sprintf("%sproject-service/v2/projects/%s/committees/%s/members/%s", cfg.LFXAPIGateway.String(), projectSFID, committeeSFID, memberSFID)

	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("failed to marshal update committee member payload: %w", err)
	}

	logger.DebugContext(ctx, "updateV1CommitteeMember request", "url", apiURL, "payload", string(body))

	req, err := http.NewRequestWithContext(ctx, http.MethodPatch, apiURL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(preserveOmittedDatesHeader, "true")

	resp, err := v1HTTPClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to send update committee member request: %w", err)
	}
	defer resp.Body.Close() //nolint:errcheck

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("failed to read update committee member response: %w", err)
	}

	logger.DebugContext(ctx, "updateV1CommitteeMember response", "status", resp.StatusCode, "body", string(respBody))

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("project service returned status %d updating member %s in committee %s: %s", resp.StatusCode, memberSFID, committeeSFID, string(respBody))
	}

	return nil
}

// errV1CommitteeMemberNotFound is returned by deleteV1CommitteeMember when v1
// answers 404: no platform-community__c row matches the project, committee and
// contact SFID in the path (project-management matches all three exactly).
// The caller decides whether that proves the member is gone: it does only when
// the path id is a contact SFID that addressed this member's row
// (lfx-self-serve-ops#2153).
var errV1CommitteeMemberNotFound = errors.New("v1 committee member not found")

// deleteV1CommitteeMember removes a member from a committee via the Project
// Service v2 API. memberSFID must be the member's contact SFID (contact_name__c,
// the v1 API MemberID), never the platform-community__c record SFID. A 404 is
// returned as errV1CommitteeMemberNotFound.
func deleteV1CommitteeMember(ctx context.Context, projectSFID, committeeSFID, memberSFID string) error {
	apiURL := fmt.Sprintf("%sproject-service/v2/projects/%s/committees/%s/members/%s", cfg.LFXAPIGateway.String(), projectSFID, committeeSFID, memberSFID)

	logger.DebugContext(ctx, "deleteV1CommitteeMember request", "url", apiURL)

	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, apiURL, nil)
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}

	resp, err := v1HTTPClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to send delete committee member request: %w", err)
	}
	defer resp.Body.Close() //nolint:errcheck

	respBody, _ := io.ReadAll(resp.Body)
	logger.DebugContext(ctx, "deleteV1CommitteeMember response", "status", resp.StatusCode, "body", string(respBody))

	if resp.StatusCode == http.StatusNotFound {
		return fmt.Errorf("%w: project %s committee %s member %s", errV1CommitteeMemberNotFound, projectSFID, committeeSFID, memberSFID)
	}
	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("project service returned status %d deleting member %s from committee %s: %s", resp.StatusCode, memberSFID, committeeSFID, string(respBody))
	}

	return nil
}

// parseWebsiteURL attempts to parse and normalize a website URL from organization website data.
// Returns empty string if no valid URL can be constructed.
func parseWebsiteURL(website string) string {
	websiteTrimmed := strings.TrimSpace(website)
	if websiteTrimmed != "" {
		// The website attribute typically contains just a domain name
		websiteURL := "http://" + websiteTrimmed
		if parsedURL, err := url.Parse(websiteURL); err == nil {
			return parsedURL.String()
		}
	}

	return ""
}

// getV1ObjectData retrieves and unmarshals data from the v1-objects KV bucket with dual-format support.
// It attempts JSON decoding first, then falls back to msgpack if JSON fails.
// Returns (data, exists, error) where exists indicates if the record exists and is not deleted/tombstoned.
// This abstraction should be used for all v1-objects bucket reads to ensure consistent
// dual-format handling across the codebase.
func getV1ObjectData(ctx context.Context, key string) (map[string]any, bool, error) {
	data, state, err := readV1ObjectState(ctx, key)
	if err != nil {
		return nil, false, err
	}
	if state != v1ObjectLive {
		return nil, false, nil
	}
	return data, true, nil
}

// v1ObjectState distinguishes why a v1-objects read found no live record.
type v1ObjectState int

const (
	// v1ObjectLive is a decoded record that is not deleted.
	v1ObjectLive v1ObjectState = iota
	// v1ObjectDeleted is a record the replica explicitly marks deleted: the
	// tombstone sentinel, a WAL _sdc_deleted_at or isdeleted. Every v1-objects
	// writer (WAL, DynamoDB consumer, Meltano) marks deletes this way.
	v1ObjectDeleted
	// v1ObjectMissing is a key the bucket has never held (or no longer
	// holds): no evidence either way about the source row. This includes a
	// native KV DELETE/PURGE: jetstream KeyValue.Get reports it as
	// ErrKeyNotFound, and no writer issues one, so it can only come from
	// bucket housekeeping and says nothing about the v1 row.
	v1ObjectMissing
)

// readV1ObjectState is getV1ObjectData with the "not live" cases kept apart,
// for callers that must only act on explicit evidence that a row was deleted.
func readV1ObjectState(ctx context.Context, key string) (map[string]any, v1ObjectState, error) {
	entry, err := v1KV.Get(ctx, key)
	if err != nil {
		switch {
		case errors.Is(err, jetstream.ErrKeyNotFound), errors.Is(err, jetstream.ErrKeyDeleted):
			return nil, v1ObjectMissing, nil
		}
		return nil, v1ObjectMissing, fmt.Errorf("failed to get data from v1-objects KV bucket: %w", err)
	}

	// Check if this is a tombstone marker.
	if isTombstonedMapping(entry.Value()) {
		return nil, v1ObjectDeleted, nil
	}

	var data map[string]any
	if err := json.Unmarshal(entry.Value(), &data); err != nil {
		// Try msgpack if JSON fails.
		if msgpackErr := msgpack.Unmarshal(entry.Value(), &data); msgpackErr != nil {
			return nil, v1ObjectMissing, fmt.Errorf("failed to unmarshal data (json: %w, msgpack: %w)", err, msgpackErr)
		}
	}

	// Check for WAL-based soft deletes first: a non-empty _sdc_deleted_at means
	// the source DB row was physically deleted and the WAL handler preserved the
	// last-known image with this marker. If this is set there is no need to also
	// check the SFDC-semantic isdeleted flag.
	if deletedAt, ok := data["_sdc_deleted_at"]; ok {
		if s, okStr := deletedAt.(string); (okStr && strings.TrimSpace(s) != "") || (!okStr && deletedAt != nil) {
			return nil, v1ObjectDeleted, nil
		}
	}

	// Check for the Salesforce-semantic soft deletion flag. isdeleted is rarely
	// set in LFX (SFDC soft-deletes shouldn't be seen outside the
	// salesforce_b2b schema, and perhaps not even there), but we check for
	// exhaustiveness so the caller never sees a logically deleted record.
	if isDeleted, ok := data["isdeleted"].(bool); ok && isDeleted {
		return nil, v1ObjectDeleted, nil
	}

	return data, v1ObjectLive, nil
}
