// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	committeeservice "github.com/linuxfoundation/lfx-v2-committee-service/gen/committee_service"
)

type v1TestRequest struct {
	Method               string
	Path                 string
	ContentType          string
	PreserveOmittedDates string
	Body                 map[string]any
}

// syncTestHarness shares the existing CAS-capable fakeMappingStore with a real
// HTTP client/server pair. Tests using it must not run in parallel: production
// dependencies are package globals, restored by Cleanup after each test.
type syncTestHarness struct {
	store    *fakeMappingStore
	v1       *fakeKV
	mu       sync.Mutex
	requests []v1TestRequest
}

func setupSyncTest(t *testing.T, status int, response string) *syncTestHarness {
	t.Helper()
	h := &syncTestHarness{store: newFakeMappingStore(), v1: newFakeKV()}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		request := v1TestRequest{
			Method:               r.Method,
			Path:                 r.URL.Path,
			ContentType:          r.Header.Get("Content-Type"),
			PreserveOmittedDates: r.Header.Get(preserveOmittedDatesHeader),
		}
		if r.Method != http.MethodDelete {
			if err := json.NewDecoder(r.Body).Decode(&request.Body); err != nil {
				t.Errorf("decode v1 request: %v", err)
			}
		} else if body, err := io.ReadAll(r.Body); err != nil || len(body) != 0 {
			t.Errorf("DELETE body = %q, error = %v; want empty body", body, err)
		}
		h.mu.Lock()
		h.requests = append(h.requests, request)
		h.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		if response != "" {
			_, _ = io.WriteString(w, response)
		}
	}))
	t.Cleanup(srv.Close)
	gateway, err := url.Parse(srv.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	origCfg, origClient, origStore, origV1KV := cfg, v1HTTPClient, mappingStore, v1KV
	origFetchSettings := fetchCommitteeSettings
	origFetchV1 := fetchV1CommitteeData
	origCreateState, origCreateV2 := readCommitteeCreateState, checkCommitteeCreateV2
	origCreatePayload := checkCommitteeCreatePayload
	origFetchMember, origMemberData := fetchMemberForCreate, readMemberCreateData
	origMemberCleanup := readMemberCleanupState
	origLookupAccount, origMemberOrg := lookupLiveV1B2CAccountSFIDFn, lookupV1MemberOrgFn
	origReadMemberRecord := readV1CommitteeMemberRecordFn
	origAccountRow := lookupB2CAccountBySFIDFn
	// No v1 platform database: accounts are missing unless a test stubs them.
	lookupB2CAccountBySFIDFn = func(context.Context, string) (*accountRow, error) { return nil, nil }
	// No v1 platform database: the record is missing unless a test stubs it.
	readV1CommitteeMemberRecordFn = func(context.Context, string) (map[string]any, error) { return nil, nil }
	// Every account resolves to itself unless a test stubs a replacement.
	lookupV1MemberOrgFn = func(_ context.Context, sfid string) (*V1Organization, error) {
		return &V1Organization{ID: sfid, Name: "Example Org"}, nil
	}
	lookupLiveV1B2CAccountSFIDFn = func(_ context.Context, accountSFID string) (*liveV1Account, error) {
		return &liveV1Account{SFID: accountSFID, B2BBacked: true}, nil
	}
	readCommitteeCreateState = func(_ context.Context, _, name string) (committeeCreateState, error) {
		return committeeCreateState{Now: time.Now(), Primary: true, NormalizedName: strings.ToLower(name)}, nil
	}
	checkCommitteeCreateV2 = func(context.Context, string, string, string, string) error { return nil }
	checkCommitteeCreatePayload = func(context.Context, string, string, string) error { return nil }
	fetchCommitteeSettings = func(_ context.Context, uid string) (*committeeservice.CommitteeSettingsWithReadonlyAttributes, string, error) {
		return &committeeservice.CommitteeSettingsWithReadonlyAttributes{UID: &uid}, "1", nil
	}
	origGetBackoff, origPutBackoff := mappingGetInitialBackoff, mappingPutInitialBackoff
	cfg = &Config{LFXAPIGateway: gateway, Auth0ClientID: "synthetic-sync-client", CommitteeScopedAdoptionEnabled: true}
	v1HTTPClient = srv.Client()
	v1HTTPClient.Timeout = 5 * time.Second
	mappingStore = h.store
	v1KV = h.v1
	mappingGetInitialBackoff, mappingPutInitialBackoff = time.Microsecond, time.Microsecond
	t.Cleanup(func() {
		cfg, v1HTTPClient, mappingStore, v1KV = origCfg, origClient, origStore, origV1KV
		fetchCommitteeSettings = origFetchSettings
		fetchV1CommitteeData = origFetchV1
		readCommitteeCreateState, checkCommitteeCreateV2 = origCreateState, origCreateV2
		checkCommitteeCreatePayload = origCreatePayload
		fetchMemberForCreate, readMemberCreateData = origFetchMember, origMemberData
		readMemberCleanupState = origMemberCleanup
		lookupLiveV1B2CAccountSFIDFn, lookupV1MemberOrgFn = origLookupAccount, origMemberOrg
		readV1CommitteeMemberRecordFn = origReadMemberRecord
		lookupB2CAccountBySFIDFn = origAccountRow
		mappingGetInitialBackoff, mappingPutInitialBackoff = origGetBackoff, origPutBackoff
	})
	return h
}

func (h *syncTestHarness) recordedRequests() []v1TestRequest {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]v1TestRequest(nil), h.requests...)
}

func (h *syncTestHarness) seed(t *testing.T, key, value string) {
	t.Helper()
	if _, err := h.store.Put(t.Context(), key, []byte(value)); err != nil {
		t.Fatal(err)
	}
}

func (h *syncTestHarness) assertMapping(t *testing.T, key, want string) {
	t.Helper()
	entry, err := h.store.Get(t.Context(), key)
	if err != nil || string(entry.Value) != want {
		t.Errorf("mapping %s = %q, error = %v; want %q", key, entry.Value, err, want)
	}
}
