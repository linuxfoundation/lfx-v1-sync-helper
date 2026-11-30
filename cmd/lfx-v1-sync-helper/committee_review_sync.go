// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/mail"
	"strings"
	"time"

	committeeservice "github.com/linuxfoundation/lfx-v2-committee-service/gen/committee_service"
)

type v1CommitteeReview struct {
	ID         string
	Username   string
	ReviewedAt time.Time
}

type reviewNotYetDue struct{ at time.Time }

func (e *reviewNotYetDue) Error() string { return "review timestamp is ahead of the server clock" }

// Read the current newest attestation, not the possibly stale WAL/KV delivery.
// The v1 committee's AuditedBy projection is a display name; the attestation
// row's username is the stable LF identity used by v2.
var fetchLatestV1CommitteeReview = func(ctx context.Context, committeeSFID string) (*v1CommitteeReview, error) {
	return queryLatestV1CommitteeReview(ctx, committeeSFID, "")
}

// Excluding a committed DELETE by row ID prevents a lagging read replica from
// returning the just-deleted row as its own predecessor.
var fetchLatestV1CommitteeReviewExcept = func(ctx context.Context, committeeSFID, deletedID string) (*v1CommitteeReview, error) {
	return queryLatestV1CommitteeReview(ctx, committeeSFID, deletedID)
}

func queryLatestV1CommitteeReview(ctx context.Context, committeeSFID, excludedID string) (*v1CommitteeReview, error) {
	if v1DB == nil {
		return nil, errors.New("v1 database is not initialized")
	}
	queryCtx, cancel := withQueryTimeout(ctx)
	defer cancel()
	var row struct {
		ID         string         `bun:"id"`
		Username   sql.NullString `bun:"username"`
		ReviewedAt sql.NullTime   `bun:"created_date"`
	}
	query := v1DB.NewSelect().
		TableExpr("platform.committee_audit AS ca").
		ColumnExpr("ca.id::text AS id, ca.username, ca.created_date").
		Where("ca.committee_id = ?", committeeSFID)
	if excludedID != "" {
		query = query.Where("ca.id <> ?", excludedID)
	}
	err := query.
		OrderExpr("ca.created_date DESC, ca.id DESC").
		Limit(1).
		Scan(queryCtx, &row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("reading latest v1 committee attestation: %w", err)
	}
	if !row.Username.Valid || !row.ReviewedAt.Valid {
		return nil, fmt.Errorf("latest v1 committee attestation is missing reviewer or time")
	}
	return &v1CommitteeReview{ID: row.ID, Username: row.Username.String, ReviewedAt: row.ReviewedAt.Time}, nil
}

// KV represents the last replicated state of this specific attestation ID.
// Unlike the read-only v1 database it cannot lag behind a deletion that has
// already been dispatched from this same bucket.
var fetchV1AttestationLive = func(ctx context.Context, id string) (bool, error) {
	_, live, err := getV1ObjectData(ctx, "platform-committee_audit."+id)
	return live, err
}

// The WAL/KV record is already committed source data. Use it as the minimum
// observation when the read-only v1 database is behind; a newer database row
// still wins when older deliveries arrive late. The same (time, id) key is
// used by the v1 latest-row query for deterministic ties.
func latestV1ReviewWithDelivered(delivered, database *v1CommitteeReview) (*v1CommitteeReview, error) {
	if database == nil || delivered.ReviewedAt.After(database.ReviewedAt) ||
		(delivered.ReviewedAt.Equal(database.ReviewedAt) && delivered.ID > database.ID) {
		return delivered, nil
	}
	if delivered.ReviewedAt.Equal(database.ReviewedAt) && delivered.ID == database.ID && delivered.Username != database.Username {
		return nil, fmt.Errorf("v1 committee attestation conflicts with database snapshot")
	}
	return database, nil
}

func reviewFromV1Event(data map[string]any) (*v1CommitteeReview, error) {
	id, _ := data["id"].(string)
	username, _ := data["username"].(string)
	created, _ := data["created_date"].(string)
	if id == "" || strings.TrimSpace(username) == "" || strings.Contains(username, "@") || created == "" {
		return nil, fmt.Errorf("v1 committee attestation lacks a valid id, username, or time")
	}
	reviewedAt, err := parseTimestamp(created)
	if err != nil {
		return nil, fmt.Errorf("invalid v1 committee attestation time: %w", err)
	}
	return &v1CommitteeReview{ID: id, Username: username, ReviewedAt: reviewedAt}, nil
}

// Compare the review instants rather than the resource updated_at timestamps:
// writes by the sync helper change those timestamps without a new review.
func v1ReviewIsNewer(review *v1CommitteeReview, current *committeeservice.CommitteeSettingsWithReadonlyAttributes) (bool, error) {
	if review == nil || review.ReviewedAt.IsZero() || strings.TrimSpace(review.Username) == "" ||
		strings.Contains(review.Username, "@") {
		return false, fmt.Errorf("v1 committee attestation has invalid reviewer or time")
	}
	if current.LastReviewedAt == nil || *current.LastReviewedAt == "" {
		return true, nil
	}
	currentTime, err := time.Parse(time.RFC3339Nano, *current.LastReviewedAt)
	if err != nil {
		return false, fmt.Errorf("invalid v2 committee review timestamp: %w", err)
	}
	if review.ReviewedAt.After(currentTime) {
		return true, nil
	}
	if review.ReviewedAt.Equal(currentTime) && stringPtrToString(current.LastReviewedBy) != review.Username {
		return false, fmt.Errorf("conflicting committee review identities at the same instant")
	}
	return false, nil
}

// The event only identifies the committee; the latest attestation is re-read
// from v1 so older deliveries cannot roll a newer review backwards.
func syncCommitteeReviewFromV1(ctx context.Context, data map[string]any) error {
	committeeSFID, _ := data["committee_id"].(string)
	if committeeSFID == "" {
		return fmt.Errorf("v1 committee attestation has no committee_id")
	}
	delivered, err := reviewFromV1Event(data)
	if err != nil {
		return err
	}
	live, err := fetchV1AttestationLive(ctx, delivered.ID)
	if err != nil {
		return err
	}
	if !live {
		// A prior ambiguous PUT may have committed even if this delivery now
		// sees the deletion. Reconcile rather than only skipping the stale PUT.
		return syncCommitteeReviewDeletedFromV1(ctx, data)
	}
	entry, err := mappingStore.Get(ctx, "committee.sfid."+committeeSFID)
	if err != nil {
		return fmt.Errorf("resolving v1 committee attestation mapping: %w", err)
	}
	if isTombstonedMapping(entry.Value) {
		return nil
	}
	uid := string(entry.Value)
	database, err := fetchLatestV1CommitteeReview(ctx, committeeSFID)
	if err != nil {
		return err
	}
	review, err := latestV1ReviewWithDelivered(delivered, database)
	if err != nil {
		return err
	}
	current, etag, err := fetchCommitteeSettings(ctx, uid)
	if err != nil {
		return err
	}
	newer, err := v1ReviewIsNewer(review, current)
	if err != nil || !newer {
		return err
	}
	writeErr := writeV2CommitteeReview(ctx, uid, current, etag, review)
	live, err = fetchV1AttestationLive(ctx, delivered.ID)
	if err != nil {
		return errors.Join(writeErr, err)
	}
	if !live {
		// A delete may have ACKed while this PUT was still in flight and V2
		// did not yet name the row. Reconcile from its committed tombstone now.
		return syncCommitteeReviewDeletedFromV1(ctx, data)
	}
	return writeErr
}

// On deletion, only roll back the V2 pair if it still names the deleted row.
// This must not replace a later independent V2 review. A nil predecessor is
// an explicit trusted clear, not an omitted-field preservation request.
func syncCommitteeReviewDeletedFromV1(ctx context.Context, data map[string]any) error {
	committeeSFID, _ := data["committee_id"].(string)
	deletedID, _ := data["id"].(string)
	username, _ := data["username"].(string)
	created, _ := data["created_date"].(string)
	if committeeSFID == "" || deletedID == "" || username == "" || created == "" {
		return fmt.Errorf("deleted v1 attestation lacks committee, reviewer, or time")
	}
	deletedAt, err := parseTimestamp(created)
	if err != nil {
		return fmt.Errorf("invalid deleted v1 attestation timestamp: %w", err)
	}
	entry, err := mappingStore.Get(ctx, "committee.sfid."+committeeSFID)
	if err != nil {
		return err
	}
	if isTombstonedMapping(entry.Value) {
		return nil
	}
	uid := string(entry.Value)
	current, etag, err := fetchCommitteeSettings(ctx, uid)
	if err != nil {
		return err
	}
	if current.LastReviewedAt == nil || stringPtrToString(current.LastReviewedBy) != username {
		return nil
	}
	currentAt, err := time.Parse(time.RFC3339Nano, *current.LastReviewedAt)
	if err != nil {
		return err
	}
	if !currentAt.Equal(deletedAt) {
		return nil
	}
	predecessor, err := fetchLatestV1CommitteeReviewExcept(ctx, committeeSFID, deletedID)
	if err != nil {
		return err
	}
	if predecessor != nil {
		if _, err := v1ReviewIsNewer(predecessor, &committeeservice.CommitteeSettingsWithReadonlyAttributes{}); err != nil {
			return err
		}
	}
	return writeV2CommitteeReview(ctx, uid, current, etag, predecessor)
}

func writeV2CommitteeReview(ctx context.Context, uid string, current *committeeservice.CommitteeSettingsWithReadonlyAttributes, etag string, review *v1CommitteeReview) error {
	if etag == "" {
		return fmt.Errorf("missing ETag for committee settings %s", uid)
	}
	token, err := generateCachedJWTToken(ctx, committeeServiceAudience, "")
	if err != nil {
		return err
	}
	var reviewedAt, reviewer *string
	if review != nil {
		stamp := review.ReviewedAt.UTC().Format(time.RFC3339Nano)
		reviewedAt, reviewer = &stamp, &review.Username
	} else {
		empty := ""
		reviewer = &empty // Trusted clear marker, intentionally not omitted.
	}
	payload := &committeeservice.UpdateCommitteeSettingsPayload{
		BearerToken: &token, UID: &uid, IfMatch: &etag, XSync: true,
		BusinessEmailRequired:         current.BusinessEmailRequired,
		MembersCanViewSocialListening: current.MembersCanViewSocialListening,
		ShowMeetingAttendees:          current.ShowMeetingAttendees,
		MemberVisibility:              current.MemberVisibility,
		LastReviewedAt:                reviewedAt,
		LastReviewedBy:                reviewer,
	}
	writePendingMarker(ctx, markerV1ToV2, markerOpUpdate, markerResourceCommitteeSettings, uid)
	if _, err := committeeClient.UpdateCommitteeSettings(ctx, payload); err != nil {
		deletePendingMarker(ctx, markerV1ToV2, markerOpUpdate, markerResourceCommitteeSettings, uid)
		return wrapCommitteeServiceError("failed to update committee review", err)
	}
	return nil
}

// Resolve a verified, active v1 email for the LF username. The legacy POST
// validates X-EMAIL against a verified email on the v1 user; a name or an
// unverified primary email is not enough to attest on their behalf.
var resolveV1ReviewerEmail = func(ctx context.Context, username string) (string, error) {
	row, err := dbLookupMergedUserRowByUsername(ctx, username)
	if err != nil {
		return "", err
	}
	if row == nil {
		return "", fmt.Errorf("reviewer username has no v1 user")
	}
	emails, err := dbGetAlternateEmailsForUser(ctx, row.SFID)
	if err != nil {
		return "", err
	}
	var fallback string
	for i := range emails {
		email := &emails[i]
		if !emailRowIsActive(email) || email.EmailAddress.String == "" || !email.IsVerified.Valid || !email.IsVerified.Bool {
			continue
		}
		if email.IsPrimary.Valid && email.IsPrimary.Bool {
			return email.EmailAddress.String, nil
		}
		if fallback == "" {
			fallback = email.EmailAddress.String
		}
	}
	if fallback == "" {
		return "", fmt.Errorf("reviewer has no active verified v1 email")
	}
	return fallback, nil
}

// The v1 endpoint is a user attestation, not a committee PATCH. It resolves
// the reviewer from X-EMAIL and stamps created_date on the server. The v1
// review event then brings that authoritative timestamp back into v2.
var createV1CommitteeReview = func(ctx context.Context, projectSFID, committeeSFID, username, email string) error {
	address, err := mail.ParseAddress(email)
	if err != nil || address.Address != email {
		return fmt.Errorf("reviewer email is invalid")
	}
	apiURL := fmt.Sprintf("%sproject-service/v1/projects/%s/committees/%s/committee-audit", cfg.LFXAPIGateway.String(), projectSFID, committeeSFID)
	body, err := json.Marshal(map[string]string{"Email": email})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, apiURL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-EMAIL", email)
	req.Header.Set("X-USERNAME", username)
	resp, err := v1HTTPClient.Do(req)
	if err != nil {
		return fmt.Errorf("posting v1 committee attestation: %w", err)
	}
	defer resp.Body.Close() //nolint:errcheck
	if resp.StatusCode != http.StatusCreated {
		return fmt.Errorf("v1 committee attestation returned status %d", resp.StatusCode)
	}
	_, err = io.Copy(io.Discard, resp.Body)
	return err
}

// The existing v1 POST is not idempotent. A fresh read before each attempt
// avoids a duplicate after a successful-but-unacknowledged POST in the normal
// case; ambiguous in-flight concurrent requests still require reconciliation.
func syncCommitteeReviewToV1(ctx context.Context, projectSFID, committeeSFID string, current *committeeservice.CommitteeSettingsWithReadonlyAttributes) error {
	if current.LastReviewedAt == nil || current.LastReviewedBy == nil || *current.LastReviewedBy == "" {
		return nil
	}
	reviewedAt, err := time.Parse(time.RFC3339Nano, *current.LastReviewedAt)
	if err != nil {
		return fmt.Errorf("invalid v2 committee review timestamp: %w", err)
	}
	if reviewedAt.After(time.Now()) {
		return &reviewNotYetDue{at: reviewedAt}
	}
	username := *current.LastReviewedBy
	if strings.TrimSpace(username) == "" || strings.Contains(username, "@") {
		return fmt.Errorf("invalid v2 reviewer username")
	}
	latest, err := fetchLatestV1CommitteeReview(ctx, committeeSFID)
	if err != nil {
		return err
	}
	if latest != nil {
		if latest.ReviewedAt.After(reviewedAt) || latest.ReviewedAt.Equal(reviewedAt) && latest.Username == username {
			return nil
		}
		if latest.ReviewedAt.Equal(reviewedAt) {
			return fmt.Errorf("conflicting committee review identities at the same instant")
		}
	}
	email, err := resolveV1ReviewerEmail(ctx, username)
	if err != nil {
		return err
	}
	return createV1CommitteeReview(ctx, projectSFID, committeeSFID, username, email)
}

// Only the committee service's old/new settings event can prove that a
// server-verified review actually changed. Indexer snapshots also appear for
// unrelated settings updates and may contain older, unverified review values.
func processCommitteeReviewEvent(ctx context.Context, data []byte) error {
	if !cfg.CommitteeReviewSyncEnabled {
		return nil
	}
	var event struct {
		EventType string `json:"event_type"`
		Data      struct {
			CommitteeUID string `json:"committee_uid"`
			OldSettings  struct {
				LastReviewedAt *string `json:"last_reviewed_at"`
				LastReviewedBy *string `json:"last_reviewed_by"`
			} `json:"old_settings"`
			Settings struct {
				LastReviewedAt *string `json:"last_reviewed_at"`
				LastReviewedBy *string `json:"last_reviewed_by"`
			} `json:"settings"`
			UpdatedBy string `json:"updated_by"`
		} `json:"data"`
	}
	if err := json.Unmarshal(data, &event); err != nil {
		return fmt.Errorf("decoding committee review event: %w", err)
	}
	if event.EventType != "committee_settings.updated" || event.Data.CommitteeUID == "" ||
		event.Data.UpdatedBy == "" || strings.HasSuffix(event.Data.UpdatedBy, "@clients") ||
		stringPtrToString(event.Data.OldSettings.LastReviewedAt) == stringPtrToString(event.Data.Settings.LastReviewedAt) &&
			stringPtrToString(event.Data.OldSettings.LastReviewedBy) == stringPtrToString(event.Data.Settings.LastReviewedBy) ||
		event.Data.Settings.LastReviewedAt == nil || event.Data.Settings.LastReviewedBy == nil ||
		event.Data.UpdatedBy != stringPtrToString(event.Data.Settings.LastReviewedBy) {
		return nil
	}
	uid := event.Data.CommitteeUID
	entry, err := getMappingEntryWithRetry(ctx, "committee.uid."+uid)
	if err != nil {
		if errors.Is(err, ErrKeyNotFound) {
			eligible, eligibilityErr := committeeCanSyncToV1(ctx, uid)
			if eligibilityErr != nil {
				return eligibilityErr
			}
			if !eligible {
				return nil
			}
		}
		return err
	}
	if isTombstonedMapping(entry.Value) {
		return nil
	}
	projectSFID, committeeSFID, ok := splitTwoParts(string(entry.Value))
	if !ok || projectSFID == "" || committeeSFID == "" {
		return fmt.Errorf("invalid committee review reverse mapping")
	}
	current, _, err := fetchCommitteeSettings(ctx, uid)
	if err != nil {
		var notFound *committeeservice.NotFoundError
		if errors.As(err, &notFound) {
			return nil
		}
		return err
	}
	if stringPtrToString(current.LastReviewedAt) != stringPtrToString(event.Data.Settings.LastReviewedAt) ||
		stringPtrToString(current.LastReviewedBy) != stringPtrToString(event.Data.Settings.LastReviewedBy) {
		return nil // Superseded while this event was in flight.
	}
	return syncCommitteeReviewToV1(ctx, projectSFID, committeeSFID, current)
}
