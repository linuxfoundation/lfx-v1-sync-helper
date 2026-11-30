// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	committeeservice "github.com/linuxfoundation/lfx-v2-committee-service/gen/committee_service"
)

func TestV1ReviewIsNewer(t *testing.T) {
	old := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	newer := old.Add(time.Hour)
	for _, tc := range []struct {
		name      string
		review    *v1CommitteeReview
		currentAt *string
		currentBy *string
		wantNewer bool
		wantError bool
	}{
		{name: "first attestation", review: &v1CommitteeReview{Username: "first-last", ReviewedAt: old}, wantNewer: true},
		{name: "historical LF username with spaces", review: &v1CommitteeReview{Username: "first last", ReviewedAt: old}, wantNewer: true},
		{name: "newer attestation", review: &v1CommitteeReview{Username: "first-last", ReviewedAt: newer}, currentAt: sptr(old.Format(time.RFC3339)), currentBy: sptr("other-user"), wantNewer: true},
		{name: "same attestation", review: &v1CommitteeReview{Username: "first-last", ReviewedAt: old}, currentAt: sptr(old.Format(time.RFC3339)), currentBy: sptr("first-last")},
		{name: "out-of-order old attestation", review: &v1CommitteeReview{Username: "first-last", ReviewedAt: old}, currentAt: sptr(newer.Format(time.RFC3339)), currentBy: sptr("other-user")},
		{name: "same instant different reviewer", review: &v1CommitteeReview{Username: "first-last", ReviewedAt: old}, currentAt: sptr(old.Format(time.RFC3339)), currentBy: sptr("other-user"), wantError: true},
		{name: "missing reviewer", review: &v1CommitteeReview{ReviewedAt: old}, wantError: true},
		{name: "email is not a username", review: &v1CommitteeReview{Username: "first.last@example.com", ReviewedAt: old}, wantError: true},
		{name: "missing review time", review: &v1CommitteeReview{Username: "first-last"}, wantError: true},
		{name: "invalid current time", review: &v1CommitteeReview{Username: "first-last", ReviewedAt: old}, currentAt: sptr("invalid"), wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			current := &committeeservice.CommitteeSettingsWithReadonlyAttributes{LastReviewedAt: tc.currentAt, LastReviewedBy: tc.currentBy}
			got, err := v1ReviewIsNewer(tc.review, current)
			if (err != nil) != tc.wantError || got != tc.wantNewer {
				t.Errorf("v1ReviewIsNewer() = %v, %v; want %v, error=%v", got, err, tc.wantNewer, tc.wantError)
			}
		})
	}
}

func TestSyncCommitteeReviewFromV1(t *testing.T) {
	h := setupSyncTest(t, 200, `{}`)
	cfg.CommitteeReviewSyncEnabled = true
	origLive := fetchV1AttestationLive
	fetchV1AttestationLive = func(context.Context, string) (bool, error) { return true, nil }
	t.Cleanup(func() { fetchV1AttestationLive = origLive })
	h.seed(t, "committee.sfid.committee-sfid", "committee-uid")
	origFetch := fetchLatestV1CommitteeReview
	fetchLatestV1CommitteeReview = func(context.Context, string) (*v1CommitteeReview, error) {
		return &v1CommitteeReview{
			ID: "review-db", Username: "first-last", ReviewedAt: time.Date(2026, 2, 1, 13, 30, 0, 0, time.FixedZone("offset", 3600)),
		}, nil
	}
	t.Cleanup(func() { fetchLatestV1CommitteeReview = origFetch })

	var reviewedAt, reviewedBy string
	var puts int
	setupSettingsClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		response := settingsResponseWith(true, true)
		if reviewedAt != "" {
			response["last_reviewed_at"] = reviewedAt
			response["last_reviewed_by"] = reviewedBy
		} else {
			delete(response, "last_reviewed_at")
			delete(response, "last_reviewed_by")
		}
		if r.Method == http.MethodGet {
			w.Header().Set("ETag", "42")
		} else {
			puts++
			if r.Method != http.MethodPut || r.Header.Get("If-Match") != "42" {
				t.Errorf("unexpected settings write: %s If-Match=%q", r.Method, r.Header.Get("If-Match"))
			}
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
			}
			if body["last_reviewed_at"] != "2026-02-01T12:30:00Z" || body["last_reviewed_by"] != "first-last" ||
				body["business_email_required"] != true || body["members_can_view_social_listening"] != true {
				t.Errorf("unexpected review/settings payload: %v", body)
			}
			if _, present := body["writers"]; present {
				t.Error("settings sync must leave writer list untouched")
			}
			reviewedAt, reviewedBy = "2026-02-01T12:30:00Z", "first-last"
		}
		_ = json.NewEncoder(w).Encode(response)
	})
	entry := &fakeKVEntry{key: "platform-committee_audit.review-1", value: []byte(`{"id":"review-1","committee_id":"committee-sfid","username":"older-user","created_date":"2026-01-01T00:00:00Z"}`)}
	for i := 0; i < 2; i++ {
		if retry := handleKVPut(t.Context(), entry); retry {
			t.Fatal("review event should be handled without redelivery")
		}
	}
	if puts != 1 {
		t.Fatalf("settings PUTs = %d, want one (idempotent redelivery)", puts)
	}
}

func TestLatestV1ReviewWithDelivered(t *testing.T) {
	stamp := time.Date(2026, 2, 1, 12, 0, 0, 0, time.UTC)
	delivered := &v1CommitteeReview{ID: "review-2", Username: "first-last", ReviewedAt: stamp}
	for _, tc := range []struct {
		name     string
		database *v1CommitteeReview
		wantID   string
		wantErr  bool
	}{
		{name: "replica has no row", wantID: "review-2"},
		{name: "replica is behind", database: &v1CommitteeReview{ID: "review-1", Username: "other-user", ReviewedAt: stamp.Add(-time.Hour)}, wantID: "review-2"},
		{name: "replica has a newer row", database: &v1CommitteeReview{ID: "review-3", Username: "other-user", ReviewedAt: stamp.Add(time.Hour)}, wantID: "review-3"},
		{name: "same instant later id", database: &v1CommitteeReview{ID: "review-3", Username: "other-user", ReviewedAt: stamp}, wantID: "review-3"},
		{name: "same instant earlier id", database: &v1CommitteeReview{ID: "review-1", Username: "other-user", ReviewedAt: stamp}, wantID: "review-2"},
		{name: "same row conflicting reviewer", database: &v1CommitteeReview{ID: "review-2", Username: "other-user", ReviewedAt: stamp}, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := latestV1ReviewWithDelivered(delivered, tc.database)
			if (err != nil) != tc.wantErr {
				t.Fatalf("error = %v, wantErr %v", err, tc.wantErr)
			}
			if !tc.wantErr && got.ID != tc.wantID {
				t.Errorf("chosen row = %q, want %q", got.ID, tc.wantID)
			}
		})
	}
}

func TestSyncCommitteeReviewFromV1_ReplicaLag(t *testing.T) {
	h := setupSyncTest(t, 200, `{}`)
	cfg.CommitteeReviewSyncEnabled = true
	origLive := fetchV1AttestationLive
	fetchV1AttestationLive = func(context.Context, string) (bool, error) { return true, nil }
	t.Cleanup(func() { fetchV1AttestationLive = origLive })
	h.seed(t, "committee.sfid.committee-sfid", "committee-uid")
	origFetch := fetchLatestV1CommitteeReview
	fetchLatestV1CommitteeReview = func(context.Context, string) (*v1CommitteeReview, error) { return nil, nil }
	t.Cleanup(func() { fetchLatestV1CommitteeReview = origFetch })
	var puts int
	setupSettingsClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet {
			w.Header().Set("ETag", "42")
		} else {
			puts++
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
			}
			if body["last_reviewed_at"] != "2026-02-01T00:00:00Z" || body["last_reviewed_by"] != "first-last" {
				t.Errorf("delivered review not used: %v", body)
			}
		}
		_ = json.NewEncoder(w).Encode(settingsResponse(true))
	})
	entry := &fakeKVEntry{key: "platform-committee_audit.review-2", value: []byte(`{"id":"review-2","committee_id":"committee-sfid","username":"first-last","created_date":"2026-02-01T00:00:00Z"}`)}
	if handleKVPut(t.Context(), entry) || puts != 1 {
		t.Fatalf("replica lag event: PUTs=%d, want one from delivered attestation", puts)
	}
}

func TestSyncCommitteeReviewFromV1_ConcurrentDelete(t *testing.T) {
	for _, tc := range []struct {
		name          string
		firstWrite503 bool
	}{
		{name: "acknowledged PUT"},
		{name: "ambiguous PUT committed before 503", firstWrite503: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := setupSyncTest(t, 200, `{}`)
			h.seed(t, "committee.sfid.committee-sfid", "committee-uid")
			origLive, origLatest, origExcept := fetchV1AttestationLive, fetchLatestV1CommitteeReview, fetchLatestV1CommitteeReviewExcept
			var liveChecks int
			fetchV1AttestationLive = func(context.Context, string) (bool, error) {
				liveChecks++
				return liveChecks == 1, nil // DELETE commits after the initial live check.
			}
			fetchLatestV1CommitteeReview = func(context.Context, string) (*v1CommitteeReview, error) { return nil, nil }
			fetchLatestV1CommitteeReviewExcept = func(context.Context, string, string) (*v1CommitteeReview, error) {
				return &v1CommitteeReview{ID: "review-older", Username: "other-user", ReviewedAt: time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)}, nil
			}
			t.Cleanup(func() {
				fetchV1AttestationLive, fetchLatestV1CommitteeReview, fetchLatestV1CommitteeReviewExcept = origLive, origLatest, origExcept
			})
			reviewedAt, reviewedBy := "2025-01-01T00:00:00Z", "other-user"
			var puts int
			setupSettingsClient(t, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.Method == http.MethodGet {
					w.Header().Set("ETag", "42")
				} else {
					puts++
					var body map[string]any
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
						t.Error(err)
					}
					reviewedAt, _ = body["last_reviewed_at"].(string)
					reviewedBy, _ = body["last_reviewed_by"].(string)
					if tc.firstWrite503 && puts == 1 {
						w.WriteHeader(http.StatusServiceUnavailable)
						return // Simulates a write that committed but was reported as failed.
					}
				}
				response := settingsResponse(true)
				response["last_reviewed_at"] = reviewedAt
				response["last_reviewed_by"] = reviewedBy
				_ = json.NewEncoder(w).Encode(response)
			})
			data := map[string]any{"id": "review-2", "committee_id": "committee-sfid", "username": "first-last", "created_date": "2026-02-01T00:00:00Z"}
			if err := syncCommitteeReviewFromV1(t.Context(), data); err != nil {
				t.Fatal(err)
			}
			if puts != 2 || reviewedAt != "2025-01-01T00:00:00Z" || reviewedBy != "other-user" {
				t.Fatalf("concurrent delete must restore predecessor: PUTs=%d review=%q by=%q", puts, reviewedAt, reviewedBy)
			}
		})
	}
}

func TestSyncCommitteeReviewFromV1_DeletedBeforeRead(t *testing.T) {
	h := setupSyncTest(t, 200, `{}`)
	h.seed(t, "committee.sfid.committee-sfid", "committee-uid")
	orig := fetchV1AttestationLive
	fetchV1AttestationLive = func(context.Context, string) (bool, error) { return false, nil }
	t.Cleanup(func() { fetchV1AttestationLive = orig })
	if err := syncCommitteeReviewFromV1(t.Context(), map[string]any{
		"id": "review-2", "committee_id": "committee-sfid", "username": "first-last", "created_date": "2026-02-01T00:00:00Z",
	}); err != nil {
		t.Fatal(err)
	}
}

func TestSyncCommitteeReviewToV1(t *testing.T) {
	newAt := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name      string
		latest    *v1CommitteeReview
		currentAt *string
		currentBy *string
		wantPosts int
		wantError bool
	}{
		{name: "first review", currentAt: sptr(newAt.Format(time.RFC3339)), currentBy: sptr("first-last"), wantPosts: 1},
		{name: "username with spaces", currentAt: sptr(newAt.Format(time.RFC3339)), currentBy: sptr("first last"), wantPosts: 1},
		{name: "newer v2 review", latest: &v1CommitteeReview{Username: "other-user", ReviewedAt: newAt.Add(-time.Hour)}, currentAt: sptr(newAt.Format(time.RFC3339)), currentBy: sptr("first-last"), wantPosts: 1},
		{name: "v1 already caught up", latest: &v1CommitteeReview{Username: "first-last", ReviewedAt: newAt}, currentAt: sptr(newAt.Format(time.RFC3339)), currentBy: sptr("first-last")},
		{name: "v1 server stamped later on retry", latest: &v1CommitteeReview{Username: "first-last", ReviewedAt: newAt.Add(time.Second)}, currentAt: sptr(newAt.Format(time.RFC3339)), currentBy: sptr("first-last")},
		{name: "older v2 review", latest: &v1CommitteeReview{Username: "other-user", ReviewedAt: newAt.Add(time.Second)}, currentAt: sptr(newAt.Format(time.RFC3339)), currentBy: sptr("first-last")},
		{name: "same instant different reviewer", latest: &v1CommitteeReview{Username: "other-user", ReviewedAt: newAt}, currentAt: sptr(newAt.Format(time.RFC3339)), currentBy: sptr("first-last"), wantError: true},
		{name: "no review time", currentBy: sptr("first-last")},
		{name: "no reviewer", currentAt: sptr(newAt.Format(time.RFC3339))},
		{name: "invalid review time", currentAt: sptr("bad"), currentBy: sptr("first-last"), wantError: true},
		{name: "future review time", currentAt: sptr(time.Now().Add(time.Hour).Format(time.RFC3339)), currentBy: sptr("first-last"), wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			origFetch, origResolve, origCreate := fetchLatestV1CommitteeReview, resolveV1ReviewerEmail, createV1CommitteeReview
			fetchLatestV1CommitteeReview = func(context.Context, string) (*v1CommitteeReview, error) { return tc.latest, nil }
			resolveV1ReviewerEmail = func(context.Context, string) (string, error) { return "first.last@example.com", nil }
			var posts int
			createV1CommitteeReview = func(_ context.Context, project, committee, username, email string) error {
				posts++
				if project != "project-sfid" || committee != "committee-sfid" || username != *tc.currentBy || email != "first.last@example.com" {
					t.Errorf("unexpected attestation arguments")
				}
				return nil
			}
			t.Cleanup(func() {
				fetchLatestV1CommitteeReview, resolveV1ReviewerEmail, createV1CommitteeReview = origFetch, origResolve, origCreate
			})
			current := &committeeservice.CommitteeSettingsWithReadonlyAttributes{LastReviewedAt: tc.currentAt, LastReviewedBy: tc.currentBy}
			err := syncCommitteeReviewToV1(t.Context(), "project-sfid", "committee-sfid", current)
			if (err != nil) != tc.wantError || posts != tc.wantPosts {
				t.Errorf("syncCommitteeReviewToV1() posts=%d err=%v; want posts=%d error=%v", posts, err, tc.wantPosts, tc.wantError)
			}
		})
	}
}

func TestSyncCommitteeReviewDeletedFromV1(t *testing.T) {
	for _, tc := range []struct {
		name        string
		predecessor *v1CommitteeReview
		currentAt   string
		wantPut     bool
		wantAt      string
		wantBy      string
	}{
		{name: "restore predecessor", predecessor: &v1CommitteeReview{Username: "first-last", ReviewedAt: time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)}, currentAt: "2026-01-01T00:00:00Z", wantPut: true, wantAt: "2025-01-01T00:00:00Z", wantBy: "first-last"},
		{name: "clear without predecessor", currentAt: "2026-01-01T00:00:00Z", wantPut: true, wantBy: ""},
		{name: "preserve newer V2 review", currentAt: "2026-02-01T00:00:00Z"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := setupSyncTest(t, 200, `{}`)
			h.seed(t, "committee.sfid.committee-sfid", "committee-uid")
			origFetch := fetchLatestV1CommitteeReviewExcept
			fetchLatestV1CommitteeReviewExcept = func(context.Context, string, string) (*v1CommitteeReview, error) { return tc.predecessor, nil }
			t.Cleanup(func() { fetchLatestV1CommitteeReviewExcept = origFetch })
			var puts int
			setupSettingsClient(t, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				response := settingsResponse(true)
				response["last_reviewed_at"] = tc.currentAt
				response["last_reviewed_by"] = "test-reviewer"
				if r.Method == http.MethodGet {
					w.Header().Set("ETag", "42")
				} else {
					puts++
					var body map[string]any
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
						t.Fatal(err)
					}
					if body["last_reviewed_at"] != tc.wantAt && tc.wantAt != "" ||
						tc.wantAt == "" && body["last_reviewed_at"] != nil || body["last_reviewed_by"] != tc.wantBy || r.Header.Get("X-Sync") != "true" {
						t.Errorf("unexpected review import: body=%v X-Sync=%q", body, r.Header.Get("X-Sync"))
					}
				}
				_ = json.NewEncoder(w).Encode(response)
			})
			err := syncCommitteeReviewDeletedFromV1(t.Context(), map[string]any{
				"id": "deleted-review", "committee_id": "committee-sfid", "username": "test-reviewer", "created_date": "2026-01-01T00:00:00Z",
			})
			if err != nil || (puts == 1) != tc.wantPut {
				t.Errorf("deleted review sync: PUTs=%d err=%v, want PUT=%v", puts, err, tc.wantPut)
			}
		})
	}
}

func TestCreateV1CommitteeReview(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/project-service/v1/projects/project-sfid/committees/committee-sfid/committee-audit" ||
			r.Header.Get("X-EMAIL") != "first.last@example.com" || r.Header.Get("X-USERNAME") != "first-last" {
			t.Errorf("unexpected attestation request: %s %s", r.Method, r.URL.Path)
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		if body["Email"] != "first.last@example.com" {
			t.Errorf("unexpected body: %v", body)
		}
		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()
	base, err := url.Parse(srv.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	origCfg, origClient := cfg, v1HTTPClient
	cfg = &Config{LFXAPIGateway: base}
	v1HTTPClient = srv.Client()
	t.Cleanup(func() { cfg, v1HTTPClient = origCfg, origClient })
	if err := createV1CommitteeReview(t.Context(), "project-sfid", "committee-sfid", "first-last", "first.last@example.com"); err != nil {
		t.Fatal(err)
	}
}

func TestCommitteeSettingsReviewEvent(t *testing.T) {
	h := setupSyncTest(t, http.StatusOK, `{}`)
	cfg.CommitteeReviewSyncEnabled = true
	cfg.HeimdallClientID = "v1_sync_helper"
	h.seed(t, "committee.uid.committee-uid", "project-sfid:committee-sfid")
	setupSettingsClient(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(settingsResponse(true))
	})
	origFetch, origResolve, origCreate := fetchLatestV1CommitteeReview, resolveV1ReviewerEmail, createV1CommitteeReview
	fetchLatestV1CommitteeReview = func(context.Context, string) (*v1CommitteeReview, error) { return nil, nil }
	resolveV1ReviewerEmail = func(context.Context, string) (string, error) { return "first.last@example.com", nil }
	var posts int
	createV1CommitteeReview = func(_ context.Context, _, _, _, _ string) error {
		posts++
		return nil
	}
	t.Cleanup(func() {
		fetchLatestV1CommitteeReview, resolveV1ReviewerEmail, createV1CommitteeReview = origFetch, origResolve, origCreate
	})
	msg := &fakeMsg{
		subject: "lfx.committee-api.committee_settings.updated",
		data:    []byte(`{"event_type":"committee_settings.updated","data":{"committee_uid":"committee-uid","old_settings":{},"settings":{"last_reviewed_at":"2026-01-01T00:00:00Z","last_reviewed_by":"test-reviewer"},"updated_by":"test-reviewer"}}`),
	}
	newCommitteeEventsIngestHandler(processCommitteeIndexingEvent, processCommitteeMemberIndexingEvent, processCommitteeSettingsIndexingEvent)(msg)
	if !msg.acked || posts != 1 || len(h.recordedRequests()) != 0 {
		t.Fatalf("review-only settings event: ACK=%v, POSTs=%d, base PATCHs=%d", msg.acked, posts, len(h.recordedRequests()))
	}
}

func TestCommitteeSettingsReviewEventSkipsUnchangedOrImported(t *testing.T) {
	setupSyncTest(t, http.StatusOK, `{}`)
	cfg.CommitteeReviewSyncEnabled = true
	cfg.HeimdallClientID = "v1_sync_helper"
	for _, tc := range []struct {
		name, updatedBy, oldAt string
	}{
		{"unchanged", "first-last", "2026-01-01T00:00:00Z"},
		{"trusted import", "v1_sync_helper@clients", ""},
		{"reviewer differs from event actor", "other-user", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, err := json.Marshal(map[string]any{
				"event_type": "committee_settings.updated",
				"data": map[string]any{
					"committee_uid": "committee-uid", "updated_by": tc.updatedBy,
					"old_settings": map[string]any{"last_reviewed_at": tc.oldAt, "last_reviewed_by": "first-last"},
					"settings":     map[string]any{"last_reviewed_at": "2026-01-01T00:00:00Z", "last_reviewed_by": "first-last"},
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := processCommitteeReviewEvent(t.Context(), data); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestCommitteeSettingsReviewEventMappingRace(t *testing.T) {
	h := setupSyncTest(t, 200, `{}`)
	cfg.CommitteeReviewSyncEnabled = true
	h.seed(t, "project.uid.project-uid", "project-sfid")
	stubSettingsBase(t, "project-uid", nil)
	msg := &fakeMsg{
		subject: "lfx.committee-api.committee_settings.updated",
		data:    []byte(`{"event_type":"committee_settings.updated","data":{"committee_uid":"committee-uid","old_settings":{},"settings":{"last_reviewed_at":"2026-01-01T00:00:00Z","last_reviewed_by":"first-last"},"updated_by":"first-last"}}`),
	}
	newCommitteeEventsIngestHandler(processCommitteeIndexingEvent, processCommitteeMemberIndexingEvent, processCommitteeSettingsIndexingEvent)(msg)
	if msg.ackCalls != 0 || msg.nakCalls != 1 || msg.nakDelay != committeeEventsMappingRetryDelay {
		t.Errorf("eligible committee create race must delay review event: ACK=%d NAK=%d delay=%s", msg.ackCalls, msg.nakCalls, msg.nakDelay)
	}
}
