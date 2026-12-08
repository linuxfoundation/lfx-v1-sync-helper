// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	committeeservice "github.com/linuxfoundation/lfx-v2-committee-service/gen/committee_service"
	"github.com/uptrace/bun"
	"github.com/uptrace/bun/dialect/pgdialect"
)

type primaryReviewRows struct{ values [][]driver.Value }

func (*primaryReviewRows) Columns() []string {
	return []string{"is_primary", "id", "username", "created_date"}
}
func (*primaryReviewRows) Close() error { return nil }
func (r *primaryReviewRows) Next(values []driver.Value) error {
	if len(r.values) == 0 {
		return io.EOF
	}
	copy(values, r.values[0])
	r.values = r.values[1:]
	return nil
}

func TestQueryLatestV1CommitteeReviewRequiresPrimary(t *testing.T) {
	for _, tc := range []struct {
		name       string
		primary    bool
		id         driver.Value
		wantError  bool
		wantReview bool
	}{
		{name: "primary live row", primary: true, id: "review-1", wantReview: true},
		{name: "primary empty", primary: true},
		{name: "standby live row", id: "review-1", wantError: true},
		{name: "standby empty", wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stamp := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
			connector := &staffContactTestConnector{query: func(ctx context.Context, query string) (driver.Rows, error) {
				if _, ok := ctx.Deadline(); !ok || !strings.Contains(query, "NOT pg_is_in_recovery()") ||
					!strings.Contains(query, "committee_id = 'committee-sfid'") ||
					!strings.Contains(query, "ORDER BY created_date DESC, id DESC LIMIT 1") {
					t.Errorf("primary review query missing deadline, primary guard or ordering: %s", query)
				}
				if tc.id == nil {
					return &primaryReviewRows{values: [][]driver.Value{{tc.primary, nil, nil, nil}}}, nil
				}
				return &primaryReviewRows{values: [][]driver.Value{{tc.primary, tc.id, "first-last", stamp}}}, nil
			}}
			original := v1DB
			v1DB = bun.NewDB(sql.OpenDB(connector), pgdialect.New())
			t.Cleanup(func() { _ = v1DB.Close(); v1DB = original })
			review, err := queryLatestV1CommitteeReview(t.Context(), "committee-sfid")
			if (err != nil) != tc.wantError || (review != nil) != tc.wantReview {
				t.Errorf("review=%v err=%v; wantReview=%v wantError=%v", review, err, tc.wantReview, tc.wantError)
			}
		})
	}
}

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

func TestSyncCommitteeReviewFromV1_PrimaryRowDeleted(t *testing.T) {
	h := setupSyncTest(t, 200, `{}`)
	cfg.CommitteeReviewSyncEnabled = true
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
			t.Errorf("deleted delivered review must not be written: %v", body)
		}
		_ = json.NewEncoder(w).Encode(settingsResponse(true))
	})
	entry := &fakeKVEntry{key: "platform-committee_audit.review-2", value: []byte(`{"id":"review-2","committee_id":"committee-sfid","username":"first-last","created_date":"2026-02-01T00:00:00Z"}`)}
	if handleKVPut(t.Context(), entry) || puts != 0 {
		t.Fatalf("deleted primary row: PUTs=%d, want none", puts)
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
			origLatest := fetchLatestV1CommitteeReview
			var reads int
			fetchLatestV1CommitteeReview = func(context.Context, string) (*v1CommitteeReview, error) {
				reads++
				if reads == 1 {
					return &v1CommitteeReview{ID: "review-2", Username: "first-last", ReviewedAt: time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)}, nil
				}
				return &v1CommitteeReview{ID: "review-older", Username: "other-user", ReviewedAt: time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)}, nil
			}
			t.Cleanup(func() {
				fetchLatestV1CommitteeReview = origLatest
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
	orig := fetchLatestV1CommitteeReview
	fetchLatestV1CommitteeReview = func(context.Context, string) (*v1CommitteeReview, error) { return nil, nil }
	t.Cleanup(func() { fetchLatestV1CommitteeReview = orig })
	if err := syncCommitteeReviewFromV1(t.Context(), map[string]any{
		"id": "review-2", "committee_id": "committee-sfid", "username": "first-last", "created_date": "2026-02-01T00:00:00Z",
	}); err != nil {
		t.Fatal(err)
	}
}

func TestSyncCommitteeReviewFromV1_SameInstantInsertConflicts(t *testing.T) {
	h := setupSyncTest(t, 200, `{}`)
	h.seed(t, "committee.sfid.committee-sfid", "committee-uid")
	at := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	origFetch := fetchLatestV1CommitteeReview
	var reads int
	fetchLatestV1CommitteeReview = func(context.Context, string) (*v1CommitteeReview, error) {
		reads++
		if reads == 1 {
			return &v1CommitteeReview{ID: "review-a", Username: "first-last", ReviewedAt: at}, nil
		}
		// B is inserted during A's PUT at the same instant; A remains live.
		return &v1CommitteeReview{ID: "review-b", Username: "other-user", ReviewedAt: at}, nil
	}
	t.Cleanup(func() { fetchLatestV1CommitteeReview = origFetch })
	reviewedAt, reviewedBy := "", ""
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
		}
		response := settingsResponse(true)
		response["last_reviewed_at"] = reviewedAt
		response["last_reviewed_by"] = reviewedBy
		if reviewedAt == "" {
			delete(response, "last_reviewed_at")
			delete(response, "last_reviewed_by")
		}
		_ = json.NewEncoder(w).Encode(response)
	})
	err := syncCommitteeReviewFromV1(t.Context(), map[string]any{
		"id": "review-a", "committee_id": "committee-sfid", "username": "first-last", "created_date": "2026-02-01T00:00:00Z",
	})
	if err == nil || puts != 1 || reviewedBy != "first-last" {
		t.Fatalf("same-instant insert must surface a conflict, not overwrite A: err=%v PUTs=%d by=%q", err, puts, reviewedBy)
	}
}

func TestSyncCommitteeReviewToV1(t *testing.T) {
	newAt := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name      string
		latest    *v1CommitteeReview
		currentAt *string
		currentBy *string
		freshBy   string
		wantPosts int
		wantError bool
	}{
		{name: "superseded before dispatch", currentAt: sptr(newAt.Format(time.RFC3339)), currentBy: sptr("first-last"), freshBy: "other-user"},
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
			origFetch, origCreate, origSettings := fetchLatestV1CommitteeReview, createV1CommitteeReview, fetchCommitteeSettings
			fetchLatestV1CommitteeReview = func(context.Context, string) (*v1CommitteeReview, error) { return tc.latest, nil }
			fetchCommitteeSettings = func(_ context.Context, uid string) (*committeeservice.CommitteeSettingsWithReadonlyAttributes, string, error) {
				if uid != "committee-uid" {
					t.Errorf("revalidated settings for %q", uid)
				}
				fresh := &committeeservice.CommitteeSettingsWithReadonlyAttributes{LastReviewedAt: tc.currentAt, LastReviewedBy: tc.currentBy}
				if tc.freshBy != "" {
					fresh.LastReviewedAt, fresh.LastReviewedBy = sptr(newAt.Add(time.Minute).Format(time.RFC3339)), sptr(tc.freshBy)
				}
				return fresh, "42", nil
			}
			var posts int
			createV1CommitteeReview = func(_ context.Context, project, committee, username string) error {
				posts++
				if project != "project-sfid" || committee != "committee-sfid" || username != *tc.currentBy {
					t.Errorf("unexpected attestation arguments")
				}
				return nil
			}
			t.Cleanup(func() {
				fetchLatestV1CommitteeReview, createV1CommitteeReview, fetchCommitteeSettings = origFetch, origCreate, origSettings
			})
			current := &committeeservice.CommitteeSettingsWithReadonlyAttributes{LastReviewedAt: tc.currentAt, LastReviewedBy: tc.currentBy}
			err := syncCommitteeReviewToV1(t.Context(), "committee-uid", "project-sfid", "committee-sfid", current)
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
			origFetch := fetchLatestV1CommitteeReview
			fetchLatestV1CommitteeReview = func(context.Context, string) (*v1CommitteeReview, error) { return tc.predecessor, nil }
			t.Cleanup(func() { fetchLatestV1CommitteeReview = origFetch })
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

func TestSyncCommitteeReviewDeletedFromV1_PredecessorDeletedDuringRestore(t *testing.T) {
	for _, tc := range []struct {
		name          string
		firstWrite503 bool
	}{
		{name: "acknowledged restore"},
		{name: "ambiguous restore committed before 503", firstWrite503: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := setupSyncTest(t, 200, `{}`)
			h.seed(t, "committee.sfid.committee-sfid", "committee-uid")
			origFetch := fetchLatestV1CommitteeReview
			var reads int
			fetchLatestV1CommitteeReview = func(context.Context, string) (*v1CommitteeReview, error) {
				reads++
				if reads == 1 {
					return &v1CommitteeReview{ID: "review-a", Username: "other-user", ReviewedAt: time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)}, nil
				}
				return nil, nil // A was deleted while its restoration PUT was in flight.
			}
			t.Cleanup(func() { fetchLatestV1CommitteeReview = origFetch })
			reviewedAt, reviewedBy := "2026-01-01T00:00:00Z", "first-last"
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
						return
					}
				}
				response := settingsResponse(true)
				response["last_reviewed_at"] = reviewedAt
				response["last_reviewed_by"] = reviewedBy
				if reviewedAt == "" {
					delete(response, "last_reviewed_at")
				}
				_ = json.NewEncoder(w).Encode(response)
			})
			err := syncCommitteeReviewDeletedFromV1(t.Context(), map[string]any{
				"id": "review-b", "committee_id": "committee-sfid", "username": "first-last", "created_date": "2026-01-01T00:00:00Z",
			})
			if err != nil {
				t.Fatal(err)
			}
			if puts != 2 || reviewedAt != "" || reviewedBy != "" {
				t.Fatalf("deleted predecessor must not stay installed: PUTs=%d review=%q by=%q", puts, reviewedAt, reviewedBy)
			}
		})
	}
}

func TestSyncCommitteeReviewDeletedFromV1_ResumesInterruptedRepair(t *testing.T) {
	h := setupSyncTest(t, 200, `{}`)
	h.seed(t, "committee.sfid.committee-sfid", "committee-uid")
	origFetch := fetchLatestV1CommitteeReview
	var reads int
	fetchLatestV1CommitteeReview = func(context.Context, string) (*v1CommitteeReview, error) {
		reads++
		switch reads {
		case 1:
			return &v1CommitteeReview{ID: "review-a", Username: "other-user", ReviewedAt: time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)}, nil
		case 2:
			return nil, errors.New("synthetic primary read failure")
		}
		return nil, nil // A's own delete was already acknowledged.
	}
	t.Cleanup(func() { fetchLatestV1CommitteeReview = origFetch })
	reviewedAt, reviewedBy := "2026-01-01T00:00:00Z", "first-last"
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
		}
		response := settingsResponse(true)
		response["last_reviewed_at"] = reviewedAt
		response["last_reviewed_by"] = reviewedBy
		if reviewedAt == "" {
			delete(response, "last_reviewed_at")
		}
		_ = json.NewEncoder(w).Encode(response)
	})
	data := map[string]any{"id": "review-b", "committee_id": "committee-sfid", "username": "first-last", "created_date": "2026-01-01T00:00:00Z"}
	if err := syncCommitteeReviewDeletedFromV1(t.Context(), data); err == nil {
		t.Fatal("failed post-PUT verification should redeliver")
	}
	if reviewedBy != "other-user" {
		t.Fatalf("first delivery should have restored A, got %q", reviewedBy)
	}
	// V2 no longer names B, so only the recorded pending write can finish the repair.
	if err := syncCommitteeReviewDeletedFromV1(t.Context(), data); err != nil {
		t.Fatal(err)
	}
	if puts != 2 || reviewedAt != "" || reviewedBy != "" {
		t.Fatalf("redelivery must resume repair: PUTs=%d review=%q by=%q", puts, reviewedAt, reviewedBy)
	}
	if pending, err := readPendingCommitteeReviewWrite(t.Context(), "committee-sfid"); err != nil || pending != nil {
		t.Errorf("pending review write not cleared: %v, %v", pending, err)
	}
}

// replacingPendingWriteStore replaces the pending record right after it is
// read, simulating a concurrent handler between the read and the clear.
type replacingPendingWriteStore struct {
	MappingStore
	replacement []byte
}

func (s *replacingPendingWriteStore) Get(ctx context.Context, key string) (MappingEntry, error) {
	entry, err := s.MappingStore.Get(ctx, key)
	if err == nil && key == committeeReviewWriteKey("committee-sfid") && s.replacement != nil {
		if _, putErr := s.Put(ctx, key, s.replacement); putErr != nil {
			return entry, putErr
		}
		s.replacement = nil
	}
	return entry, err
}

func TestClearPendingCommitteeReviewWriteKeepsReplacement(t *testing.T) {
	setupSyncTest(t, 200, `{}`)
	a := &v1CommitteeReview{ID: "review-a", Username: "first-last", ReviewedAt: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	b := &v1CommitteeReview{ID: "review-b", Username: "first-last", ReviewedAt: time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)}
	if err := recordPendingCommitteeReviewWrite(t.Context(), "committee-sfid", a); err != nil {
		t.Fatal(err)
	}
	replacement, err := json.Marshal(b)
	if err != nil {
		t.Fatal(err)
	}
	mappingStore = &replacingPendingWriteStore{MappingStore: mappingStore, replacement: replacement}
	clearPendingCommitteeReviewWrite(t.Context(), "committee-sfid", a)
	pending, err := readPendingCommitteeReviewWrite(t.Context(), "committee-sfid")
	if err != nil || pending == nil || pending.ID != "review-b" {
		t.Fatalf("clearing A removed concurrent record B: %v, %v", pending, err)
	}
}

func TestResumePendingCommitteeReviewWriteKeepsNonmatchingRecord(t *testing.T) {
	setupSyncTest(t, 200, `{}`)
	a := &v1CommitteeReview{ID: "review-a", Username: "other-user", ReviewedAt: time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)}
	if err := recordPendingCommitteeReviewWrite(t.Context(), "committee-sfid", a); err != nil {
		t.Fatal(err)
	}
	origFetch := fetchLatestV1CommitteeReview
	fetchLatestV1CommitteeReview = func(context.Context, string) (*v1CommitteeReview, error) {
		t.Error("nonmatching V2 review must not trigger a v1 read")
		return nil, nil
	}
	t.Cleanup(func() { fetchLatestV1CommitteeReview = origFetch })
	setupSettingsClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodGet {
			t.Error("nonmatching V2 review must not be written")
		}
		w.Header().Set("ETag", "42")
		_ = json.NewEncoder(w).Encode(settingsResponse(true)) // Still names an older, independent review.
	})
	if err := resumePendingCommitteeReviewWrite(t.Context(), "committee-sfid", "committee-uid"); err != nil {
		t.Fatal(err)
	}
	if pending, err := readPendingCommitteeReviewWrite(t.Context(), "committee-sfid"); err != nil || pending == nil || pending.ID != "review-a" {
		t.Fatalf("record for a possibly in-flight PUT was discarded: %v, %v", pending, err)
	}
}

func TestRunCommitteeReviewReconcileResumesWhenSourceEmpty(t *testing.T) {
	h := setupSyncTest(t, 200, `{}`)
	cfg.CommitteeReviewSyncEnabled = true
	h.seed(t, "committee.sfid.committee-sfid", "committee-uid")
	if err := markCommitteeReviewReconcile(t.Context(), "committee-sfid", "committee-uid"); err != nil {
		t.Fatal(err)
	}
	// The create-time import installed A, A was deleted, and verification failed.
	a := &v1CommitteeReview{ID: "review-a", Username: "first-last", ReviewedAt: time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)}
	if err := recordPendingCommitteeReviewWrite(t.Context(), "committee-sfid", a); err != nil {
		t.Fatal(err)
	}
	origFetch := fetchLatestV1CommitteeReview
	fetchLatestV1CommitteeReview = func(context.Context, string) (*v1CommitteeReview, error) { return nil, nil }
	t.Cleanup(func() { fetchLatestV1CommitteeReview = origFetch })
	reviewedAt, reviewedBy := "2026-02-01T00:00:00Z", "first-last"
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
		}
		response := settingsResponse(true)
		response["last_reviewed_at"] = reviewedAt
		response["last_reviewed_by"] = reviewedBy
		if reviewedAt == "" {
			delete(response, "last_reviewed_at")
		}
		_ = json.NewEncoder(w).Encode(response)
	})
	if err := runCommitteeReviewReconcile(t.Context(), "committee-sfid", false); err != nil {
		t.Fatal(err)
	}
	if puts != 1 || reviewedAt != "" || reviewedBy != "" {
		t.Fatalf("interrupted import must be repaired: PUTs=%d review=%q by=%q", puts, reviewedAt, reviewedBy)
	}
	if pending, err := readPendingCommitteeReviewWrite(t.Context(), "committee-sfid"); err != nil || pending != nil {
		t.Errorf("pending review write not cleared: %v, %v", pending, err)
	}
	if _, err := h.store.Get(t.Context(), committeeReviewReconcileKey("committee-sfid")); !errors.Is(err, ErrKeyNotFound) {
		t.Errorf("reconcile obligation not cleared: %v", err)
	}
}

func TestRunCommitteeReviewReconcile(t *testing.T) {
	for _, tc := range []struct {
		name       string
		obligation bool
		created    bool
		putStatus  int
		wantPuts   int
		wantError  bool
		wantKept   bool
	}{
		{name: "imports latest review for newly mapped committee", obligation: true, putStatus: http.StatusOK, wantPuts: 1},
		{name: "no obligation skips v1 read", wantPuts: 0},
		{name: "new committee imports without recorded obligation", created: true, putStatus: http.StatusOK, wantPuts: 1},
		{name: "failed import keeps obligation", obligation: true, putStatus: http.StatusServiceUnavailable, wantPuts: 1, wantError: true, wantKept: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := setupSyncTest(t, 200, `{}`)
			cfg.CommitteeReviewSyncEnabled = true
			h.seed(t, "committee.sfid.committee-sfid", "committee-uid")
			if tc.obligation {
				if err := markCommitteeReviewReconcile(t.Context(), "committee-sfid", "committee-uid"); err != nil {
					t.Fatal(err)
				}
			}
			origFetch := fetchLatestV1CommitteeReview
			var reads int
			fetchLatestV1CommitteeReview = func(context.Context, string) (*v1CommitteeReview, error) {
				reads++
				return &v1CommitteeReview{ID: "review-1", Username: "first-last", ReviewedAt: time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)}, nil
			}
			t.Cleanup(func() { fetchLatestV1CommitteeReview = origFetch })
			var puts int
			setupSettingsClient(t, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				response := settingsResponse(true)
				delete(response, "last_reviewed_at")
				delete(response, "last_reviewed_by")
				if r.Method == http.MethodGet {
					w.Header().Set("ETag", "42")
				} else {
					puts++
					if r.Header.Get("X-Sync") != "true" {
						t.Error("review import must be marked X-Sync")
					}
					if tc.putStatus != http.StatusOK {
						w.WriteHeader(tc.putStatus)
						return
					}
				}
				_ = json.NewEncoder(w).Encode(response)
			})
			err := runCommitteeReviewReconcile(t.Context(), "committee-sfid", tc.created)
			if (err != nil) != tc.wantError || puts != tc.wantPuts {
				t.Fatalf("reconcile: PUTs=%d err=%v; want PUTs=%d error=%v", puts, err, tc.wantPuts, tc.wantError)
			}
			if !tc.obligation && !tc.created && reads != 0 {
				t.Errorf("v1 reads = %d without an obligation, want none", reads)
			}
			_, getErr := mappingStore.Get(t.Context(), committeeReviewReconcileKey("committee-sfid"))
			if kept := getErr == nil; kept != tc.wantKept {
				t.Errorf("obligation kept = %v, want %v (err=%v)", kept, tc.wantKept, getErr)
			}
		})
	}
}

func TestCreateV1CommitteeReview(t *testing.T) {
	for _, tc := range []struct {
		name      string
		status    int
		response  string
		wantError string
	}{
		{name: "created", status: http.StatusCreated},
		{name: "rejected", status: http.StatusForbidden, response: `{"Message":"client not allowed"}`, wantError: `status 403: {"Message":"client not allowed"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != "/project-service/v1/projects/project-sfid/committees/committee-sfid/committee-audit" {
					t.Errorf("unexpected attestation request: %s %s", r.Method, r.URL.Path)
				}
				// The gateway strips these for M2M tokens; the reviewer travels in the body.
				if r.Header.Get("X-EMAIL") != "" || r.Header.Get("X-USERNAME") != "" {
					t.Errorf("unexpected identity headers: %v", r.Header)
				}
				var body map[string]any
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Error(err)
				}
				if len(body) != 1 || body["Username"] != "first-last" {
					t.Errorf("unexpected body: %v", body)
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.response))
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
			err = createV1CommitteeReview(t.Context(), "project-sfid", "committee-sfid", "first-last")
			if tc.wantError == "" && err != nil {
				t.Fatal(err)
			}
			if tc.wantError != "" && (err == nil || !strings.Contains(err.Error(), tc.wantError)) {
				t.Fatalf("createV1CommitteeReview() error = %v, want %q", err, tc.wantError)
			}
		})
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
	origFetch, origCreate := fetchLatestV1CommitteeReview, createV1CommitteeReview
	fetchLatestV1CommitteeReview = func(context.Context, string) (*v1CommitteeReview, error) { return nil, nil }
	var posts int
	createV1CommitteeReview = func(_ context.Context, _, _, _ string) error {
		posts++
		return nil
	}
	t.Cleanup(func() {
		fetchLatestV1CommitteeReview, createV1CommitteeReview = origFetch, origCreate
	})
	msg := &fakeMsg{
		subject: "lfx.committee-api.committee_review.recorded",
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
		subject: "lfx.committee-api.committee_review.recorded",
		data:    []byte(`{"event_type":"committee_settings.updated","data":{"committee_uid":"committee-uid","old_settings":{},"settings":{"last_reviewed_at":"2026-01-01T00:00:00Z","last_reviewed_by":"first-last"},"updated_by":"first-last"}}`),
	}
	newCommitteeEventsIngestHandler(processCommitteeIndexingEvent, processCommitteeMemberIndexingEvent, processCommitteeSettingsIndexingEvent)(msg)
	if msg.ackCalls != 0 || msg.nakCalls != 1 || msg.nakDelay != committeeEventsMappingRetryDelay {
		t.Errorf("eligible committee create race must delay review event: ACK=%d NAK=%d delay=%s", msg.ackCalls, msg.nakCalls, msg.nakDelay)
	}
}
