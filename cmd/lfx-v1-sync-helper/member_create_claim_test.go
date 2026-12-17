// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	committeeservice "github.com/linuxfoundation/lfx-v2-committee-service/gen/committee_service"
	"github.com/patrickmn/go-cache"
	goahttp "goa.design/goa/v3/http"
)

// Tests for the pre-create member claim (lfx-self-serve-ops#2152).

const (
	claimTestCommitteeUID  = "00000000-0000-4000-8000-0000000000c1"
	claimTestCommitteeSFID = "committee-sfid"
	claimTestProjectSFID   = "project-sfid"
	claimTestRecordSFID    = "a0B000000000001AAA"
	claimTestOtherRecord   = "a0B000000000002AAA"
	claimTestContactSFID   = "lfContactSFID00001"
	claimTestMemberUID     = "00000000-0000-4000-8000-0000000000a1"
	claimTestEmail         = "Member@Example.com"
)

// claimTest wires the v1→v2 member handler and the v2→v1 create sync to a
// shared fake mapping store, a recording v1 server and a stubbed
// committee-service create endpoint.
type claimTest struct {
	*syncTestHarness
	createCalls int
	// create is called by the stubbed committee-service create endpoint.
	create func(ctx context.Context) (*committeeservice.CommitteeMemberFullWithReadonlyAttributes, error)
}

func setupClaimTest(t *testing.T) *claimTest {
	t.Helper()
	h := setupSyncTest(t, http.StatusOK, `{"ID":"`+claimTestOtherRecord+`","MemberID":"lfContactSFID00002"}`)
	ct := &claimTest{syncTestHarness: h}
	h.seed(t, "committee.sfid."+claimTestCommitteeSFID, claimTestCommitteeUID)
	h.seed(t, "committee.uid."+claimTestCommitteeUID, claimTestProjectSFID+":"+claimTestCommitteeSFID)

	origClient, origCache, origBuild, origResolve := committeeClient, jwtTokenCache, buildCommitteeMemberCreatePayload, resolveV1UserSFIDByEmailFn
	t.Cleanup(func() {
		committeeClient, jwtTokenCache, buildCommitteeMemberCreatePayload, resolveV1UserSFIDByEmailFn = origClient, origCache, origBuild, origResolve
	})
	jwtTokenCache = cache.New(time.Minute, time.Minute)
	jwtTokenCache.Set("jwt-"+committeeServiceAudience+"-", "test-token", cache.DefaultExpiration)
	committeeClient = &committeeservice.Client{
		CreateCommitteeMemberEndpoint: func(ctx context.Context, _ any) (any, error) {
			ct.createCalls++
			res, err := ct.create(ctx)
			if err != nil {
				return nil, err
			}
			return res, nil
		},
	}
	buildCommitteeMemberCreatePayload = func(_ context.Context, committeeUID string, v1Data map[string]any) (*committeeservice.CreateCommitteeMemberPayload, error) {
		email, _ := v1Data["contactemail__c"].(string)
		return &committeeservice.CreateCommitteeMemberPayload{UID: committeeUID, Email: email, Version: "1"}, nil
	}
	resolveV1UserSFIDByEmailFn = func(context.Context, string) (string, error) { return "", nil }
	readMemberCreateData = func(context.Context, string, string) (map[string]any, error) {
		// The v2 member carries the email as committee-service stored it,
		// which may differ in case and padding from the v1 record.
		return map[string]any{"email": " member@EXAMPLE.com "}, nil
	}
	ct.create = func(context.Context) (*committeeservice.CommitteeMemberFullWithReadonlyAttributes, error) {
		uid := claimTestMemberUID
		return &committeeservice.CommitteeMemberFullWithReadonlyAttributes{UID: &uid}, nil
	}
	return ct
}

func claimTestV1Data(recordSFID string) map[string]any {
	return map[string]any{
		"sfid":                  recordSFID,
		"contact_name__c":       claimTestContactSFID,
		"contactemail__c":       claimTestEmail,
		"collaboration_name__c": claimTestCommitteeSFID,
		"project_name__c":       claimTestProjectSFID,
	}
}

func (ct *claimTest) handle(t *testing.T, recordSFID string) bool {
	t.Helper()
	return handleCommitteeMemberUpdate(t.Context(), "platform-community__c."+recordSFID, claimTestV1Data(recordSFID))
}

func (ct *claimTest) echo(t *testing.T) error {
	t.Helper()
	return syncCommitteeMemberCreateToV1(t.Context(), claimTestMemberUID, claimTestCommitteeUID, claimTestProjectSFID, claimTestCommitteeSFID, nil)
}

func (ct *claimTest) claimKey() string {
	return memberCreateClaimKey(claimTestCommitteeUID, claimTestEmail)
}

func (ct *claimTest) hasKey(t *testing.T, key string) bool {
	t.Helper()
	_, err := ct.store.Get(t.Context(), key)
	if err != nil && !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("Get %s: %v", key, err)
	}
	return err == nil
}

func (ct *claimTest) seedClaim(t *testing.T, recordSFID string, claimedAt time.Time) {
	t.Helper()
	ct.seedHolders(t, memberCreateClaimHolder{RecordSFID: recordSFID, Token: seedToken(recordSFID), ClaimedAt: claimedAt.Unix()})
}

// seedToken is the holder token seedClaim gives recordSFID.
func seedToken(recordSFID string) string { return "seed-" + recordSFID }

// holdsRecord reports whether any holder of claim is for recordSFID.
func holdsRecord(claim memberCreateClaim, recordSFID string) bool {
	for _, h := range claim.Holders {
		if h.RecordSFID == recordSFID {
			return true
		}
	}
	return false
}

// claimCreate claims for recordSFID and returns the holder token.
func claimCreate(t *testing.T, recordSFID string) string {
	t.Helper()
	token, err := claimMemberCreate(t.Context(), claimTestCommitteeUID, claimTestEmail, recordSFID)
	if err != nil {
		t.Fatal(err)
	}
	if token == "" {
		t.Fatal("claimMemberCreate returned an empty token")
	}
	return token
}

func (ct *claimTest) seedHolders(t *testing.T, holders ...memberCreateClaimHolder) {
	t.Helper()
	value, err := json.Marshal(memberCreateClaim{Holders: holders})
	if err != nil {
		t.Fatal(err)
	}
	ct.seed(t, ct.claimKey(), string(value))
}

func (ct *claimTest) assertNoV1Write(t *testing.T) {
	t.Helper()
	if requests := ct.recordedRequests(); len(requests) != 0 {
		t.Errorf("v1 requests = %+v; want none", requests)
	}
	if ct.hasKey(t, memberCreateResultKey(claimTestMemberUID)) {
		t.Errorf("create_attempt fence %s written; want none", memberCreateResultKey(claimTestMemberUID))
	}
}

func (ct *claimTest) assertV1Post(t *testing.T) {
	t.Helper()
	requests := ct.recordedRequests()
	if len(requests) != 1 || requests[0].Method != http.MethodPost {
		t.Fatalf("v1 requests = %+v; want one POST", requests)
	}
	if !ct.hasKey(t, memberCreateResultKey(claimTestMemberUID)) {
		t.Errorf("create_attempt fence missing after v2→v1 POST")
	}
}

func TestMemberCreateClaimKey(t *testing.T) {
	a := memberCreateClaimKey("c1", "  Foo@Example.COM ")
	if b := memberCreateClaimKey("c1", "foo@example.com"); a != b {
		t.Errorf("keys differ for the same normalized email: %q vs %q", a, b)
	}
	if b := memberCreateClaimKey("c2", "foo@example.com"); a == b {
		t.Errorf("keys equal across committees: %q", a)
	}
	const prefix = "pending.v1_to_v2.create.committee_member.c1."
	if len(a) != len(prefix)+64 || a[:len(prefix)] != prefix {
		t.Errorf("key = %q; want %s<sha256 hex>", a, prefix)
	}
	for _, r := range a {
		if r == ':' || r == '@' {
			t.Fatalf("key %q contains %q", a, r)
		}
	}
}

// The created echo is processed while committee-service is still creating
// the member (before the mappings exist). It must not POST or fence.
func TestMemberCreateClaimEchoBeforeCreateReturns(t *testing.T) {
	ct := setupClaimTest(t)
	var echoErr error
	ct.create = func(_ context.Context) (*committeeservice.CommitteeMemberFullWithReadonlyAttributes, error) {
		echoErr = ct.echo(t)
		uid := claimTestMemberUID
		return &committeeservice.CommitteeMemberFullWithReadonlyAttributes{UID: &uid}, nil
	}
	if retry := ct.handle(t, claimTestRecordSFID); retry {
		t.Fatal("handleCommitteeMemberUpdate requested redelivery")
	}
	if echoErr != nil {
		t.Fatalf("echo: %v", echoErr)
	}
	ct.assertNoV1Write(t)
	ct.assertMapping(t, "committee_member.sfid."+claimTestRecordSFID, claimTestCommitteeUID+":"+claimTestMemberUID)
	ct.assertMapping(t, "committee_member.uid."+claimTestMemberUID, claimTestProjectSFID+":"+claimTestCommitteeSFID+":"+claimTestContactSFID)
	if _, fresh := ct.claim(t); fresh {
		t.Error("claim still held after the mappings were written")
	}
	// A late echo is skipped by the reverse mapping.
	if err := ct.echo(t); err != nil {
		t.Fatalf("late echo: %v", err)
	}
	ct.assertNoV1Write(t)
}

func TestMemberCreateClaimAmbiguousOutcomeKeepsClaim(t *testing.T) {
	for name, createErr := range map[string]error{
		"internal error":      &committeeservice.InternalServerError{Message: "boom"},
		"service unavailable": &committeeservice.ServiceUnavailableError{Message: "down"},
		"conflict":            &committeeservice.ConflictError{Message: "member exists"},
		"deadline":            context.DeadlineExceeded,
		// createCommitteeMember wraps every client error, so this is the shape
		// of a real timed-out create.
		"wrapped deadline": wrapCommitteeServiceError("failed to create committee member", context.DeadlineExceeded),
		"client timeout":   wrapCommitteeServiceError("failed to create committee member", &goahttp.ClientError{Name: "timeout", Timeout: true}),
	} {
		t.Run(name, func(t *testing.T) {
			ct := setupClaimTest(t)
			ct.create = func(context.Context) (*committeeservice.CommitteeMemberFullWithReadonlyAttributes, error) {
				return nil, createErr
			}
			ct.handle(t, claimTestRecordSFID)
			if _, fresh := ct.claim(t); !fresh {
				t.Fatal("claim released after an ambiguous create outcome")
			}
			// The member may exist in v2; its echo must not be POSTed.
			if err := ct.echo(t); err != nil {
				t.Fatalf("echo: %v", err)
			}
			ct.assertNoV1Write(t)
		})
	}
}

func TestMemberCreateClaimDefinitiveFailureReleasesClaim(t *testing.T) {
	for name, createErr := range map[string]error{
		"bad request": &committeeservice.BadRequestError{Message: "organization required"},
		"forbidden":   &committeeservice.ForbiddenError{Message: "no"},
		"not found":   &committeeservice.NotFoundError{Message: "committee gone"},
	} {
		t.Run(name, func(t *testing.T) {
			ct := setupClaimTest(t)
			ct.create = func(context.Context) (*committeeservice.CommitteeMemberFullWithReadonlyAttributes, error) {
				return nil, createErr
			}
			if retry := ct.handle(t, claimTestRecordSFID); retry {
				t.Fatal("definitive failure requested redelivery")
			}
			if _, fresh := ct.claim(t); fresh {
				t.Fatal("claim left behind after a definitive create failure")
			}
			// A genuine v2 member with the same committee + email still syncs.
			if err := ct.echo(t); err != nil {
				t.Fatalf("v2 member create sync: %v", err)
			}
			ct.assertV1Post(t)
		})
	}
}

func TestMemberCreateClaimStaleClaimDoesNotSuppress(t *testing.T) {
	ct := setupClaimTest(t)
	ct.seedClaim(t, claimTestRecordSFID, time.Now().Add(-memberCreateClaimFreshness-time.Minute))
	if err := ct.echo(t); err != nil {
		t.Fatalf("v2 member create sync: %v", err)
	}
	ct.assertV1Post(t)
}

func TestMemberCreateClaimWriteFailureRedelivers(t *testing.T) {
	ct := setupClaimTest(t)
	ct.store.nextCreateErr = errors.New("store down")
	if retry := ct.handle(t, claimTestRecordSFID); !retry {
		t.Fatal("claim write failure did not request redelivery")
	}
	if ct.createCalls != 0 {
		t.Errorf("committee-service create called %d times without a claim", ct.createCalls)
	}
}

func TestMemberCreateClaimReadFailureRedeliversEcho(t *testing.T) {
	ct := setupClaimTest(t)
	readErr := errors.New("store down")
	readMemberCreateData = func(context.Context, string, string) (map[string]any, error) {
		// Fail the claim read that follows the member read.
		ct.store.mu.Lock()
		ct.store.nextGetErr = readErr
		ct.store.mu.Unlock()
		return map[string]any{"email": claimTestEmail}, nil
	}
	if err := ct.echo(t); !errors.Is(err, readErr) {
		t.Fatalf("echo error = %v; want %v", err, readErr)
	}
	ct.assertNoV1Write(t)
}

func (ct *claimTest) claim(t *testing.T) (memberCreateClaim, bool) {
	t.Helper()
	entry, err := ct.store.Get(t.Context(), ct.claimKey())
	if errors.Is(err, ErrKeyNotFound) {
		return memberCreateClaim{}, false
	}
	if err != nil {
		t.Fatal(err)
	}
	return decodeMemberCreateClaim(entry.Value, time.Now())
}

// Two v1 records share an email. The first is rejected while the second's
// create is still in flight: the first must not uncover the second's echo.
func TestMemberCreateClaimOtherHolderKeepsProtection(t *testing.T) {
	ct := setupClaimTest(t)
	ct.seedClaim(t, claimTestOtherRecord, time.Now()) // the other record's create is in flight
	ct.create = func(context.Context) (*committeeservice.CommitteeMemberFullWithReadonlyAttributes, error) {
		return nil, &committeeservice.BadRequestError{Message: "organization required"}
	}
	ct.handle(t, claimTestRecordSFID)
	claim, fresh := ct.claim(t)
	if !fresh || !holdsRecord(claim, claimTestOtherRecord) || holdsRecord(claim, claimTestRecordSFID) {
		t.Fatalf("claim = %+v (fresh=%v); want only %s holding it", claim, fresh, claimTestOtherRecord)
	}
	if err := ct.echo(t); err != nil {
		t.Fatalf("echo: %v", err)
	}
	ct.assertNoV1Write(t)

	// The other record finishes; as the last holder it releases the claim.
	releaseMemberCreateClaim(t.Context(), claimTestCommitteeUID, claimTestEmail, claimTestOtherRecord, seedToken(claimTestOtherRecord))
	if _, fresh := ct.claim(t); fresh {
		t.Error("claim still fresh after its last holder released it")
	}
}

// Joining a fresh claim adds the record; a later release by a record that is
// not a holder changes nothing.
func TestClaimMemberCreateJoinAndForeignRelease(t *testing.T) {
	ct := setupClaimTest(t)
	ct.seedClaim(t, claimTestOtherRecord, time.Now())
	claimCreate(t, claimTestRecordSFID)
	claim, fresh := ct.claim(t)
	if !fresh || !holdsRecord(claim, claimTestOtherRecord) || !holdsRecord(claim, claimTestRecordSFID) {
		t.Fatalf("claim = %+v (fresh=%v); want both records", claim, fresh)
	}
	before, _ := ct.store.Get(t.Context(), ct.claimKey())
	releaseMemberCreateClaim(t.Context(), claimTestCommitteeUID, claimTestEmail, "a0B000000000003AAA", "not-a-holder")
	after, _ := ct.store.Get(t.Context(), ct.claimKey())
	if after.Revision != before.Revision {
		t.Errorf("release by a non-holder changed the claim (rev %d → %d)", before.Revision, after.Revision)
	}
}

// A stale or future-dated holder is dropped, leaving only the new one.
func TestClaimMemberCreateTakeover(t *testing.T) {
	for name, seed := range map[string]memberCreateClaimHolder{
		"stale other": {RecordSFID: claimTestOtherRecord, Token: "old", ClaimedAt: time.Now().Add(-time.Hour).Unix()},
		"future time": {RecordSFID: claimTestOtherRecord, Token: "old", ClaimedAt: time.Now().Add(time.Hour).Unix()},
	} {
		t.Run(name, func(t *testing.T) {
			ct := setupClaimTest(t)
			ct.seedHolders(t, seed)
			token := claimCreate(t, claimTestRecordSFID)
			claim, fresh := ct.claim(t)
			if !fresh || len(claim.Holders) != 1 || claim.Holders[0].Token != token {
				t.Errorf("claim = %+v (fresh=%v); want only holder %s", claim, fresh, token)
			}
		})
	}
}

// Two invocations for the same record (e.g. two updates handled on different
// pods) hold separately: one's definitive failure must not release the other's
// in-flight create.
func TestClaimMemberCreateSameRecordInvocationsHoldSeparately(t *testing.T) {
	ct := setupClaimTest(t)
	first := claimCreate(t, claimTestRecordSFID)
	second := claimCreate(t, claimTestRecordSFID)
	if first == second {
		t.Fatalf("both invocations got token %q", first)
	}
	if claim, _ := ct.claim(t); len(claim.Holders) != 2 {
		t.Fatalf("claim = %+v; want two holders", claim)
	}

	releaseMemberCreateClaim(t.Context(), claimTestCommitteeUID, claimTestEmail, claimTestRecordSFID, second)
	claim, fresh := ct.claim(t)
	if !fresh || !claim.holds(first) || claim.holds(second) {
		t.Fatalf("claim = %+v (fresh=%v); want only the first invocation holding it", claim, fresh)
	}
	if err := ct.echo(t); err != nil {
		t.Fatalf("echo: %v", err)
	}
	ct.assertNoV1Write(t)

	releaseMemberCreateClaim(t.Context(), claimTestCommitteeUID, claimTestEmail, claimTestRecordSFID, first)
	if _, fresh := ct.claim(t); fresh {
		t.Error("claim still fresh after both invocations released it")
	}
}

// A released (tombstoned) claim is replaced by the next create.
func TestClaimMemberCreateAfterRelease(t *testing.T) {
	ct := setupClaimTest(t)
	token := claimCreate(t, claimTestRecordSFID)
	releaseMemberCreateClaim(t.Context(), claimTestCommitteeUID, claimTestEmail, claimTestRecordSFID, token)
	ct.assertMapping(t, ct.claimKey(), tombstoneMarker)
	claimCreate(t, claimTestOtherRecord)
	if claim, fresh := ct.claim(t); !fresh || !holdsRecord(claim, claimTestOtherRecord) {
		t.Errorf("claim = %+v (fresh=%v); want %s", claim, fresh, claimTestOtherRecord)
	}
}

// The claim is kept when the reverse mapping, which takes over echo
// suppression, is not written.
func TestMemberCreateClaimKeptWhenMappingsIncomplete(t *testing.T) {
	t.Run("missing contact", func(t *testing.T) {
		ct := setupClaimTest(t)
		v1Data := claimTestV1Data(claimTestRecordSFID)
		delete(v1Data, "contact_name__c")
		handleCommitteeMemberUpdate(t.Context(), "platform-community__c."+claimTestRecordSFID, v1Data)
		if _, fresh := ct.claim(t); !fresh {
			t.Fatal("claim released without a reverse mapping")
		}
		if err := ct.echo(t); err != nil {
			t.Fatalf("echo: %v", err)
		}
		ct.assertNoV1Write(t)
	})
	t.Run("reverse mapping write fails", func(t *testing.T) {
		ct := setupClaimTest(t)
		mappingStore = &failingStore{fakeMappingStore: ct.store, putKey: "committee_member.uid." + claimTestMemberUID}
		handleCommitteeMemberUpdate(t.Context(), "platform-community__c."+claimTestRecordSFID, claimTestV1Data(claimTestRecordSFID))
		if _, fresh := ct.claim(t); !fresh {
			t.Fatal("claim released after a failed mapping write")
		}
	})
}

func TestIsDefinitiveMemberCreateFailure(t *testing.T) {
	wrap := func(err error) error { return wrapCommitteeServiceError("failed to create committee member", err) }
	tests := []struct {
		err  error
		want bool
	}{
		{errors.New("jwt signing failed"), true},
		{wrap(&committeeservice.BadRequestError{Message: "x"}), true},
		{wrap(&committeeservice.ForbiddenError{Message: "x"}), true},
		{wrap(&committeeservice.NotFoundError{Message: "x"}), true},
		{wrap(&committeeservice.ConflictError{Message: "x"}), false},
		{wrap(&committeeservice.InternalServerError{Message: "x"}), false},
		{wrap(&committeeservice.ServiceUnavailableError{Message: "x"}), false},
		{wrap(errors.New("connection reset")), false},
		{wrap(context.DeadlineExceeded), false},
		{context.Canceled, false},
	}
	for _, tt := range tests {
		if got := isDefinitiveMemberCreateFailure(tt.err); got != tt.want {
			t.Errorf("isDefinitiveMemberCreateFailure(%v) = %v; want %v", tt.err, got, tt.want)
		}
	}
}

func TestMemberCreateRedeliveryAfterRejectedOrUnknownOutcome(t *testing.T) {
	for _, tt := range []struct {
		name        string
		createError error
		wantPosts   int
	}{
		{"definitive rejection", &committeeservice.BadRequestError{}, 2},
		{"unknown outcome", context.DeadlineExceeded, 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ct := setupClaimTest(t)
			success := ct.create
			ct.create = func(ctx context.Context) (*committeeservice.CommitteeMemberFullWithReadonlyAttributes, error) {
				if ct.createCalls == 1 {
					return nil, tt.createError
				}
				return success(ctx)
			}
			ct.handle(t, claimTestRecordSFID)
			if retry := ct.handle(t, claimTestRecordSFID); retry != (tt.wantPosts == 1) || ct.createCalls != tt.wantPosts {
				t.Fatalf("redelivery: retry=%v POSTs=%d; want %d POSTs", retry, ct.createCalls, tt.wantPosts)
			}
		})
	}
}

// The v1→v2 create completes (reverse mapping written, claim released) after
// the echo's reverse lookup missed but before it read the claim. The echo must
// still not POST.
func TestMemberCreateClaimEchoAfterReleaseBeforeClaimRead(t *testing.T) {
	ct := setupClaimTest(t)
	token := claimCreate(t, claimTestRecordSFID)
	// readMemberCreateData runs between the echo's reverse lookup and its
	// claim read; finish the v1→v2 create there.
	readMemberCreateData = func(context.Context, string, string) (map[string]any, error) {
		ct.seed(t, "committee_member.uid."+claimTestMemberUID, claimTestProjectSFID+":"+claimTestCommitteeSFID+":"+claimTestContactSFID)
		releaseMemberCreateClaim(t.Context(), claimTestCommitteeUID, claimTestEmail, claimTestRecordSFID, token)
		return map[string]any{"email": claimTestEmail}, nil
	}
	if err := ct.echo(t); err != nil {
		t.Fatalf("echo: %v", err)
	}
	ct.assertNoV1Write(t)
}

// A holder kept after an ambiguous outcome expires on its own even while other
// records keep joining the claim.
func TestMemberCreateClaimHolderExpiresDespiteJoins(t *testing.T) {
	ct := setupClaimTest(t)
	ct.seedHolders(t,
		memberCreateClaimHolder{RecordSFID: claimTestOtherRecord, Token: "old", ClaimedAt: time.Now().Add(-memberCreateClaimFreshness - time.Minute).Unix()})
	token := claimCreate(t, claimTestRecordSFID)
	claim, fresh := ct.claim(t)
	if !fresh || holdsRecord(claim, claimTestOtherRecord) {
		t.Fatalf("claim = %+v (fresh=%v); want the expired holder dropped", claim, fresh)
	}
	releaseMemberCreateClaim(t.Context(), claimTestCommitteeUID, claimTestEmail, claimTestRecordSFID, token)
	if _, fresh := ct.claim(t); fresh {
		t.Error("claim still fresh after its only fresh holder left")
	}
	if err := ct.echo(t); err != nil {
		t.Fatalf("v2 member create sync: %v", err)
	}
	ct.assertV1Post(t)
}

func TestRedactMappingKey(t *testing.T) {
	claimKey := memberCreateClaimKey(claimTestCommitteeUID, claimTestEmail)
	hash := claimKey[strings.LastIndex(claimKey, ".")+1:]
	if got := redactMappingKey(claimKey); strings.Contains(got, hash) || !strings.Contains(got, claimTestCommitteeUID) {
		t.Errorf("redactMappingKey(claim key) = %q; want the committee UID kept and the hash removed", got)
	}
	for _, key := range []string{
		"committee_member.sfid." + claimTestRecordSFID,
		pendingMarkerKey(markerV2ToV1, markerOpUpdate, markerResourceCommitteeMember, claimTestMemberUID),
	} {
		if got := redactMappingKey(key); got != key {
			t.Errorf("redactMappingKey(%q) = %q; want it unchanged", key, got)
		}
	}
}

// Postgres store errors and dual-store mirror logs for a claim key must not
// carry the email hash, and must keep their error classification.
func TestMemberCreateClaimKeyRedactedInStoreErrorsAndLogs(t *testing.T) {
	claimKey := memberCreateClaimKey(claimTestCommitteeUID, claimTestEmail)
	hash := claimKey[strings.LastIndex(claimKey, ".")+1:]

	pool, err := pgxpool.New(t.Context(), "postgres://user:pw@127.0.0.1:1/db?connect_timeout=1")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	pg := newPGMappingStore(pool)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, getErr := pg.Get(ctx, claimKey)
	_, createErr := pg.Create(ctx, claimKey, []byte("{}"))
	_, updateErr := pg.Update(ctx, claimKey, []byte("{}"), 1)
	for name, err := range map[string]error{"Get": getErr, "Create": createErr, "Update": updateErr} {
		if err == nil {
			t.Fatalf("pg %s against an unreachable database succeeded", name)
		}
		if strings.Contains(err.Error(), hash) {
			t.Errorf("pg %s error %q contains the email hash", name, err)
		}
		if errors.Is(err, ErrKeyNotFound) || errors.Is(err, ErrKeyExists) || errors.Is(err, ErrRevisionMismatch) {
			t.Errorf("pg %s connection error %q classified as a store sentinel", name, err)
		}
	}

	var logs strings.Builder
	shadow := newFakeMappingStore()
	shadow.nextPutErr = errors.New("pg boom")
	dual := newDualMappingStore(shadow, newFakeMappingStore(), slog.New(slog.NewTextHandler(&logs, nil)))
	defer func() { _ = dual.Close() }()
	if _, err := dual.Put(t.Context(), claimKey, []byte("{}")); err != nil {
		t.Fatal(err)
	}
	dual.flushMirror()
	if !strings.Contains(logs.String(), "dual-store PG shadow failed") {
		t.Fatalf("mirror failure not logged: %s", logs.String())
	}
	if strings.Contains(logs.String(), hash) {
		t.Errorf("dual-store log contains the email hash: %s", logs.String())
	}
}
