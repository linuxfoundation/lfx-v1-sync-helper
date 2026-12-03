// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	committeeservice "github.com/linuxfoundation/lfx-v2-committee-service/gen/committee_service"
	"github.com/patrickmn/go-cache"
)

// Tests for the pre-create member claim (lfx-self-serve-ops#2152).

const (
	claimTestCommitteeUID  = "committee-uid"
	claimTestCommitteeSFID = "committee-sfid"
	claimTestProjectSFID   = "project-sfid"
	claimTestRecordSFID    = "a0B000000000001AAA"
	claimTestOtherRecord   = "a0B000000000002AAA"
	claimTestContactSFID   = "lfContactSFID00001"
	claimTestMemberUID     = "member-uid"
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
	value, err := json.Marshal(memberCreateClaim{RecordSFID: recordSFID, ClaimedAt: claimedAt.Unix()})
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
	ct.create = func(ctx context.Context) (*committeeservice.CommitteeMemberFullWithReadonlyAttributes, error) {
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
	if ct.hasKey(t, ct.claimKey()) {
		t.Error("claim still present after the mappings were written")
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
	} {
		t.Run(name, func(t *testing.T) {
			ct := setupClaimTest(t)
			ct.create = func(context.Context) (*committeeservice.CommitteeMemberFullWithReadonlyAttributes, error) {
				return nil, createErr
			}
			ct.handle(t, claimTestRecordSFID)
			if !ct.hasKey(t, ct.claimKey()) {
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
			if ct.hasKey(t, ct.claimKey()) {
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

// A second v1 record with the same email does not take over or release a
// fresh claim held by the first.
func TestMemberCreateClaimHeldByAnotherRecord(t *testing.T) {
	ct := setupClaimTest(t)
	ct.seedClaim(t, claimTestOtherRecord, time.Now())
	before, err := ct.store.Get(t.Context(), ct.claimKey())
	if err != nil {
		t.Fatal(err)
	}
	ct.create = func(context.Context) (*committeeservice.CommitteeMemberFullWithReadonlyAttributes, error) {
		return nil, &committeeservice.BadRequestError{Message: "duplicate email"}
	}
	ct.handle(t, claimTestRecordSFID)
	after, err := ct.store.Get(t.Context(), ct.claimKey())
	if err != nil {
		t.Fatalf("claim held by another record was removed: %v", err)
	}
	if string(after.Value) != string(before.Value) || after.Revision != before.Revision {
		t.Errorf("claim = %s (rev %d); want unchanged %s (rev %d)", after.Value, after.Revision, before.Value, before.Revision)
	}
}

// A redelivery of the same record, or a stale claim, is taken over.
func TestClaimMemberCreateTakeover(t *testing.T) {
	for name, seed := range map[string]memberCreateClaim{
		"same record": {RecordSFID: claimTestRecordSFID, ClaimedAt: time.Now().Unix()},
		"stale other": {RecordSFID: claimTestOtherRecord, ClaimedAt: time.Now().Add(-time.Hour).Unix()},
	} {
		t.Run(name, func(t *testing.T) {
			ct := setupClaimTest(t)
			ct.seedClaim(t, seed.RecordSFID, time.Unix(seed.ClaimedAt, 0))
			owned, err := claimMemberCreate(t.Context(), claimTestCommitteeUID, claimTestEmail, claimTestRecordSFID)
			if err != nil || !owned {
				t.Fatalf("claimMemberCreate = %v, %v; want owned", owned, err)
			}
			entry, err := ct.store.Get(t.Context(), ct.claimKey())
			if err != nil {
				t.Fatal(err)
			}
			claim, fresh := decodeMemberCreateClaim(entry.Value, time.Now())
			if !fresh || claim.RecordSFID != claimTestRecordSFID {
				t.Errorf("claim = %+v (fresh=%v); want a fresh claim for %s", claim, fresh, claimTestRecordSFID)
			}
		})
	}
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
