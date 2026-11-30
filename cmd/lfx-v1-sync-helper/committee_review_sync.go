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
	"hash/fnv"
	"io"
	"net/http"
	"net/mail"
	"strings"
	"sync"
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
	return queryLatestV1CommitteeReview(ctx, committeeSFID)
}

func queryLatestV1CommitteeReview(ctx context.Context, committeeSFID string) (*v1CommitteeReview, error) {
	if v1DB == nil {
		return nil, errors.New("v1 database is not initialized")
	}
	queryCtx, cancel := withQueryTimeout(ctx)
	defer cancel()
	var row struct {
		Primary    bool           `bun:"is_primary"`
		ID         sql.NullString `bun:"id"`
		Username   sql.NullString `bun:"username"`
		ReviewedAt sql.NullTime   `bun:"created_date"`
	}
	// The anchor returns a row even when the committee has no attestations,
	// so a standby can never masquerade as an authoritative empty result.
	query := `SELECT NOT pg_is_in_recovery() AS is_primary,
		ca.id::text AS id, ca.username, ca.created_date
		FROM (SELECT 1) anchor LEFT JOIN LATERAL (
			SELECT id, username, created_date FROM platform.committee_audit
			WHERE committee_id = ? ORDER BY created_date DESC, id DESC LIMIT 1
		) ca ON TRUE`
	err := v1DB.NewRaw(query, committeeSFID).Scan(queryCtx, &row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, errors.New("primary v1 committee review query returned no anchor row")
	}
	if err != nil {
		return nil, fmt.Errorf("reading latest v1 committee attestation: %w", err)
	}
	if !row.Primary {
		return nil, errors.New("committee review requires a primary v1 database snapshot")
	}
	if !row.ID.Valid {
		return nil, nil
	}
	if !row.Username.Valid || !row.ReviewedAt.Valid {
		return nil, fmt.Errorf("latest v1 committee attestation is missing reviewer or time")
	}
	return &v1CommitteeReview{ID: row.ID.String, Username: row.Username.String, ReviewedAt: row.ReviewedAt.Time}, nil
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
	defer lockCommitteeReview(committeeSFID)()
	return syncCommitteeReviewFromV1Locked(ctx, committeeSFID, data)
}

func syncCommitteeReviewFromV1Locked(ctx context.Context, committeeSFID string, data map[string]any) error {
	delivered, err := reviewFromV1Event(data)
	if err != nil {
		return err
	}
	entry, err := mappingStore.Get(ctx, "committee.sfid."+committeeSFID)
	if err != nil {
		return fmt.Errorf("resolving v1 committee attestation mapping: %w", err)
	}
	if isTombstonedMapping(entry.Value) {
		return nil
	}
	uid := string(entry.Value)
	if err := resumePendingCommitteeReviewWrite(ctx, committeeSFID, uid); err != nil {
		return err
	}
	review, err := fetchLatestV1CommitteeReview(ctx, committeeSFID)
	if err != nil {
		return err
	}
	current, etag, err := fetchCommitteeSettings(ctx, uid)
	if err != nil {
		return err
	}
	if review == nil || review.ID != delivered.ID && review.ReviewedAt.Before(delivered.ReviewedAt) {
		// The delivered row is gone. Repair a prior ambiguous PUT only when
		// V2 still names it; never replace an independent later V2 review.
		return reconcileDeletedV1Review(ctx, committeeSFID, uid, current, etag, delivered, review)
	}
	newer, err := v1ReviewIsNewer(review, current)
	if err != nil || !newer {
		return err
	}
	writeErr := writeV2CommitteeReview(ctx, committeeSFID, uid, current, etag, review)
	// An attestation may be removed while the V2 PUT is in flight. A fresh
	// primary read, not a KV tombstone, captures all surviving predecessors.
	latest, err := fetchLatestV1CommitteeReview(ctx, committeeSFID)
	if err != nil {
		return errors.Join(writeErr, err)
	}
	if latest == nil || latest.ID != review.ID {
		fresh, freshETag, err := fetchCommitteeSettings(ctx, uid)
		if err != nil {
			return errors.Join(writeErr, err)
		}
		if writeErr != nil && (fresh.LastReviewedAt == nil || stringPtrToString(fresh.LastReviewedBy) != review.Username) {
			return writeErr
		}
		if writeErr != nil {
			freshAt, err := time.Parse(time.RFC3339Nano, *fresh.LastReviewedAt)
			if err != nil || !freshAt.Equal(review.ReviewedAt) {
				return errors.Join(writeErr, err)
			}
		}
		return reconcileDeletedV1Review(ctx, committeeSFID, uid, fresh, freshETag, review, latest)
	}
	if writeErr == nil {
		clearPendingCommitteeReviewWrite(ctx, committeeSFID, review)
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
	defer lockCommitteeReview(committeeSFID)()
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
	if err := resumePendingCommitteeReviewWrite(ctx, committeeSFID, uid); err != nil {
		return err
	}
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
	predecessor, err := fetchLatestV1CommitteeReview(ctx, committeeSFID)
	if err != nil {
		return err
	}
	if predecessor != nil && predecessor.ID == deletedID {
		return fmt.Errorf("deleted v1 attestation remains in primary snapshot")
	}
	return reconcileDeletedV1Review(ctx, committeeSFID, uid, current, etag, &v1CommitteeReview{ID: deletedID, Username: username, ReviewedAt: deletedAt}, predecessor)
}

func reconcileDeletedV1Review(ctx context.Context, committeeSFID, uid string, current *committeeservice.CommitteeSettingsWithReadonlyAttributes, etag string, deleted, predecessor *v1CommitteeReview) error {
	for attempt := 1; ; attempt++ {
		named, err := v2NamesReview(current, deleted)
		if err != nil || !named {
			return err
		}
		if predecessor != nil && !predecessor.ReviewedAt.Before(deleted.ReviewedAt) {
			// A same-or-later row is an intervening insert, not proof that the
			// repaired row is gone; apply the normal newer/conflict comparison.
			newer, err := v1ReviewIsNewer(predecessor, current)
			if err != nil || !newer {
				return err
			}
		} else if predecessor != nil {
			if _, err := v1ReviewIsNewer(predecessor, &committeeservice.CommitteeSettingsWithReadonlyAttributes{}); err != nil {
				return err
			}
		}
		writeErr := writeV2CommitteeReview(ctx, committeeSFID, uid, current, etag, predecessor)
		// The predecessor can itself be deleted while this PUT is in flight.
		// Its delete event still sees V2 naming the newer row and does nothing,
		// so re-read the primary and repair again while V2 names what we wrote.
		if predecessor == nil {
			// A later attestation is an insert with its own event.
			if writeErr == nil {
				clearPendingCommitteeReviewWrite(ctx, committeeSFID, deleted)
			}
			return writeErr
		}
		latest, err := fetchLatestV1CommitteeReview(ctx, committeeSFID)
		if err != nil {
			return errors.Join(writeErr, err)
		}
		if latest != nil && latest.ID == predecessor.ID {
			if writeErr == nil {
				clearPendingCommitteeReviewWrite(ctx, committeeSFID, predecessor)
			}
			return writeErr
		}
		if attempt >= maxReviewReconcileAttempts {
			return errors.Join(writeErr, fmt.Errorf("v1 committee attestations kept changing during reconciliation"))
		}
		fresh, freshETag, err := fetchCommitteeSettings(ctx, uid)
		if err != nil {
			return errors.Join(writeErr, err)
		}
		if writeErr != nil {
			// Continue only if the ambiguous write committed; otherwise redeliver.
			if named, err := v2NamesReview(fresh, predecessor); err != nil || !named {
				return errors.Join(writeErr, err)
			}
		}
		current, etag, deleted, predecessor = fresh, freshETag, predecessor, latest
	}
}

// Review handlers for one committee run on concurrent consumer goroutines.
// Stripe locks by committee SFID so their pending-write lifecycles cannot
// interleave in this process. This does not coordinate multiple replicas.
var committeeReviewLocks [256]sync.Mutex

func lockCommitteeReview(committeeSFID string) func() {
	h := fnv.New32a()
	_, _ = h.Write([]byte(committeeSFID))
	lock := &committeeReviewLocks[h.Sum32()%uint32(len(committeeReviewLocks))]
	lock.Lock()
	return lock.Unlock
}

// maxReviewReconcileAttempts bounds repeated predecessor repairs when v1
// attestations are deleted faster than they can be restored.
const maxReviewReconcileAttempts = 3

func v2NamesReview(current *committeeservice.CommitteeSettingsWithReadonlyAttributes, review *v1CommitteeReview) (bool, error) {
	if current.LastReviewedAt == nil || stringPtrToString(current.LastReviewedBy) != review.Username {
		return false, nil
	}
	currentAt, err := time.Parse(time.RFC3339Nano, *current.LastReviewedAt)
	if err != nil {
		return false, err
	}
	return currentAt.Equal(review.ReviewedAt), nil
}

// An attestation event that exhausts its deliveries before its committee is
// mapped is never replayed. This durable obligation is recorded before the
// mapping is exposed and survives redelivery of the committee event, whose
// next run takes the update path.
func committeeReviewReconcileKey(committeeSFID string) string {
	return "committee_review_reconcile." + committeeSFID
}

func markCommitteeReviewReconcile(ctx context.Context, committeeSFID, uid string) error {
	if !cfg.CommitteeReviewSyncEnabled {
		return nil
	}
	_, err := mappingStore.Put(ctx, committeeReviewReconcileKey(committeeSFID), []byte(uid))
	return err
}

// Import the newest v1 attestation for a newly mapped committee through the
// regular event path, which already handles deletion races.
// A newly created committee imports even if recording its obligation failed.
func runCommitteeReviewReconcile(ctx context.Context, committeeSFID string, created bool) error {
	if !cfg.CommitteeReviewSyncEnabled {
		return nil
	}
	key := committeeReviewReconcileKey(committeeSFID)
	if _, err := mappingStore.Get(ctx, key); errors.Is(err, ErrKeyNotFound) && !created {
		return nil
	} else if err != nil && !errors.Is(err, ErrKeyNotFound) {
		return err
	}
	defer lockCommitteeReview(committeeSFID)()
	entry, err := mappingStore.Get(ctx, "committee.sfid."+committeeSFID)
	if err != nil {
		return fmt.Errorf("resolving committee mapping for review reconcile: %w", err)
	}
	if isTombstonedMapping(entry.Value) {
		return mappingStore.Delete(ctx, key)
	}
	// An interrupted import may have installed a since-deleted attestation;
	// finish that repair even when v1 now has no attestation at all.
	if err := resumePendingCommitteeReviewWrite(ctx, committeeSFID, string(entry.Value)); err != nil {
		return err
	}
	latest, err := fetchLatestV1CommitteeReview(ctx, committeeSFID)
	if err != nil {
		return err
	}
	if latest != nil {
		if err := syncCommitteeReviewFromV1Locked(ctx, committeeSFID, map[string]any{
			"committee_id": committeeSFID, "id": latest.ID, "username": latest.Username,
			"created_date": latest.ReviewedAt.UTC().Format(time.RFC3339Nano),
		}); err != nil {
			return err
		}
	}
	return mappingStore.Delete(ctx, key)
}

// A pending write names the v1 row a corrective or import PUT installs in V2.
// It is recorded before the PUT and cleared once a primary read confirms the
// row still exists, so a failed verification resumes on the next review event
// for the committee instead of leaving a deleted attestation installed.
func committeeReviewWriteKey(committeeSFID string) string {
	return "committee_review_write." + committeeSFID
}

func recordPendingCommitteeReviewWrite(ctx context.Context, committeeSFID string, review *v1CommitteeReview) error {
	data, err := json.Marshal(review)
	if err != nil {
		return err
	}
	_, err = mappingStore.Put(ctx, committeeReviewWriteKey(committeeSFID), data)
	return err
}

func readPendingCommitteeReviewWrite(ctx context.Context, committeeSFID string) (*v1CommitteeReview, error) {
	pending, _, err := readPendingCommitteeReviewWriteEntry(ctx, committeeSFID)
	return pending, err
}

// An empty value is a cleared record. Clearing uses a revision-checked
// update because the store has no conditional delete.
func readPendingCommitteeReviewWriteEntry(ctx context.Context, committeeSFID string) (*v1CommitteeReview, uint64, error) {
	entry, err := mappingStore.Get(ctx, committeeReviewWriteKey(committeeSFID))
	if errors.Is(err, ErrKeyNotFound) {
		return nil, 0, nil
	}
	if err != nil {
		return nil, 0, err
	}
	if len(entry.Value) == 0 {
		return nil, entry.Revision, nil
	}
	var pending v1CommitteeReview
	if err := json.Unmarshal(entry.Value, &pending); err != nil {
		return nil, 0, fmt.Errorf("decoding pending committee review write: %w", err)
	}
	return &pending, entry.Revision, nil
}

// Clear only our own record; a concurrent handler may have replaced it.
func clearPendingCommitteeReviewWrite(ctx context.Context, committeeSFID string, review *v1CommitteeReview) {
	pending, revision, err := readPendingCommitteeReviewWriteEntry(ctx, committeeSFID)
	if err == nil && pending != nil && pending.ID == review.ID {
		_, err = mappingStore.Update(ctx, committeeReviewWriteKey(committeeSFID), []byte{}, revision)
		if errors.Is(err, ErrRevisionMismatch) {
			err = nil // Replaced by a newer write, which owns its own cleanup.
		}
	}
	if err != nil {
		logger.With(errKey, err, "committee_sfid", committeeSFID).WarnContext(ctx, "failed to clear pending committee review write")
	}
}

// Resume verification only while V2 still names the recorded row, so an
// independent later V2 review is never replaced.
func resumePendingCommitteeReviewWrite(ctx context.Context, committeeSFID, uid string) error {
	pending, err := readPendingCommitteeReviewWrite(ctx, committeeSFID)
	if err != nil || pending == nil {
		return err
	}
	current, etag, err := fetchCommitteeSettings(ctx, uid)
	if err != nil {
		return err
	}
	named, err := v2NamesReview(current, pending)
	if err != nil {
		return err
	}
	if !named {
		// Keep the record: its PUT may still be in flight on another replica.
		// It is cleared only once a primary read verifies the row.
		return nil
	}
	latest, err := fetchLatestV1CommitteeReview(ctx, committeeSFID)
	if err != nil {
		return err
	}
	if latest != nil && latest.ID == pending.ID {
		clearPendingCommitteeReviewWrite(ctx, committeeSFID, pending)
		return nil
	}
	return reconcileDeletedV1Review(ctx, committeeSFID, uid, current, etag, pending, latest)
}

func writeV2CommitteeReview(ctx context.Context, committeeSFID, uid string, current *committeeservice.CommitteeSettingsWithReadonlyAttributes, etag string, review *v1CommitteeReview) error {
	if etag == "" {
		return fmt.Errorf("missing ETag for committee settings %s", uid)
	}
	if review != nil {
		if err := recordPendingCommitteeReviewWrite(ctx, committeeSFID, review); err != nil {
			return fmt.Errorf("recording pending committee review write: %w", err)
		}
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
func syncCommitteeReviewToV1(ctx context.Context, uid, projectSFID, committeeSFID string, current *committeeservice.CommitteeSettingsWithReadonlyAttributes) error {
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
	// v1 stamps its own later time, so a POST for a superseded V2 review would
	// echo back as newer than the human review that replaced it. Revalidate
	// immediately before dispatch; the POST round trip remains a known window.
	fresh, _, err := fetchCommitteeSettings(ctx, uid)
	if err != nil {
		return err
	}
	if stringPtrToString(fresh.LastReviewedAt) != *current.LastReviewedAt || stringPtrToString(fresh.LastReviewedBy) != username {
		return nil
	}
	return createV1CommitteeReview(ctx, projectSFID, committeeSFID, username, email)
}

// Only the committee service's durable, review-action-marked handoff can
// initiate a v1 attestation. Indexer snapshots also appear for unrelated
// settings updates and cannot prove a server-verified review occurred.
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
	return syncCommitteeReviewToV1(ctx, uid, projectSFID, committeeSFID, current)
}
