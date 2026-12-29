// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/linuxfoundation/lfx-v1-sync-helper/internal/sfid"
	committeeservice "github.com/linuxfoundation/lfx-v2-committee-service/gen/committee_service"
	nats "github.com/nats-io/nats.go"
)

// indexingEvent mirrors the IndexingEvent published by the indexer service after a
// successful OpenSearch write. Subject format: lfx.{object_type}.{action}
// (e.g., lfx.committee.created, lfx.committee_member.deleted).
type indexingEvent struct {
	DocumentID string          `json:"document_id"` // "object_type:object_id"
	ObjectID   string          `json:"object_id"`
	ObjectType string          `json:"object_type"`
	Action     string          `json:"action"` // past-tense: "created", "updated", "deleted"
	Body       json.RawMessage `json:"body"`   // TransactionBody written to OpenSearch
	Timestamp  time.Time       `json:"timestamp"`
}

// indexingEventBody contains the fields from TransactionBody we care about.
type indexingEventBody struct {
	Data map[string]any `json:"data"`
}

// processCommitteeIndexingEvent handles lfx.committee.{created,updated,deleted} events
// published by the indexer service after successful OpenSearch writes.
// Returns nil for success/permanent skips, errCommitteeCreateManual for surfaced
// permanent recovery rejections, and other errors when redelivery is appropriate.
func processCommitteeIndexingEvent(ctx context.Context, subject string, data []byte) error {
	var event indexingEvent
	if err := json.Unmarshal(data, &event); err != nil {
		logger.With(errKey, err, "subject", subject).ErrorContext(ctx, "failed to unmarshal committee indexing event")
		return nil // permanent: bad payload, retrying won't help
	}
	// ids become KV keys; reject malformed ones before any lookup (lfx-self-serve-ops#1933).
	if rejectIndexingEventIDs(ctx, subject, event, nil) {
		return nil // permanent
	}

	logger.With(
		"subject", subject,
		"object_id", event.ObjectID,
		"action", event.Action,
	).InfoContext(ctx, "received committee indexing event")

	var body indexingEventBody
	if len(event.Body) > 0 {
		if err := json.Unmarshal(event.Body, &body); err != nil {
			logger.With(errKey, err, "committee_uid", event.ObjectID).
				ErrorContext(ctx, "failed to unmarshal committee event body, skipping")
			return nil // permanent
		}
	}
	if rejectIndexingEventIDs(ctx, subject, event, body.Data, "project_uid", "parent_uid") {
		return nil // permanent
	}

	switch event.Action {
	case "created":
		// Resolve project SFID from project_uid in the committee data.
		projectUID, _ := body.Data["project_uid"].(string)
		if projectUID == "" {
			logger.With("committee_uid", event.ObjectID).
				WarnContext(ctx, "no project_uid in committee event body, skipping")
			return nil // permanent: required field absent
		}
		projectEntry, err := getMappingEntryWithRetry(ctx, "project.uid."+projectUID)
		if err != nil {
			if errors.Is(err, ErrKeyNotFound) {
				logger.With("project_uid", projectUID, "committee_uid", event.ObjectID).
					WarnContext(ctx, "no project mapping for project UID after bounded retry, skipping")
				return nil // permanent: project not tracked in v1
			}
			return err // transient: KV unavailable, redeliver
		}
		if isTombstonedMapping(projectEntry.Value) {
			logger.With("project_uid", projectUID, "committee_uid", event.ObjectID).
				WarnContext(ctx, "project mapping is tombstoned, skipping")
			return nil
		}
		projectSFID := string(projectEntry.Value)
		if projectSFID == "" {
			logger.With("committee_uid", event.ObjectID).
				WarnContext(ctx, "no project SFID found, skipping")
			return nil
		}
		logger.With("committee_uid", event.ObjectID, "project_sfid", projectSFID).
			InfoContext(ctx, "committee created in v2 — ensuring v1 is in sync")
		return syncCommitteeCreateToV1(ctx, event.ObjectID, projectSFID, body.Data)

	case "updated":
		entry, err := getMappingEntryWithRetry(ctx, "committee.uid."+event.ObjectID)
		if err != nil {
			if errors.Is(err, ErrKeyNotFound) {
				logger.With("committee_uid", event.ObjectID).
					WarnContext(ctx, "no reverse mapping for committee UID after bounded retry, skipping update")
				return nil // permanent: committee has no v1 counterpart
			}
			return err // transient: KV unavailable
		}
		projectSFID, committeeSFID, _ := splitTwoParts(string(entry.Value))
		if projectSFID == "" || committeeSFID == "" {
			logger.With("committee_uid", event.ObjectID).
				WarnContext(ctx, "no project SFID or committee SFID found, skipping")
			return nil
		}
		logger.With("committee_uid", event.ObjectID, "committee_sfid", committeeSFID, "project_sfid", projectSFID).
			InfoContext(ctx, "committee updated in v2 — syncing to v1")
		return syncCommitteeUpdateToV1(ctx, event.ObjectID, projectSFID, committeeSFID, body.Data)

	case "deleted":
		// Suppress the indexer echo of our own v1→v2 DELETE at the
		// EARLIEST point in the dispatch — before the reverse-mapping
		// lookup. handleCommitteeDelete tombstones committee.uid.<uid>
		// AFTER the v2 API call succeeds; if that tombstone lands
		// before the indexer event arrives here, splitTwoParts("!del")
		// below returns empty SFIDs and the branch returns nil without
		// ever calling syncCommitteeDeleteToV1 — leaking the marker
		// forever (PR #170 review). Consuming at the dispatch top
		// converges every tombstone-vs-echo race outcome to a consumed
		// marker.
		if consumePendingMarker(ctx, markerV1ToV2, markerOpDelete, markerResourceCommittee, event.ObjectID) {
			logger.With("committee_uid", event.ObjectID).
				InfoContext(ctx, "skipping indexer echo of v1-originated committee delete (fresh v1_to_v2 pending marker); mappings already tombstoned by v1→v2 handler")
			return nil
		}
		if err := recordCreateDeletion(ctx, "committee", event.ObjectID); err != nil {
			return err
		}
		if _, _, err := readCommitteeCreateAttempt(ctx, event.ObjectID); err == nil {
			return cleanupRecordedCommitteeCreate(ctx, event.ObjectID)
		} else if !errors.Is(err, ErrKeyNotFound) {
			return err
		}

		entry, err := getMappingEntryWithRetry(ctx, "committee.uid."+event.ObjectID)
		if err != nil {
			if errors.Is(err, ErrKeyNotFound) {
				logger.With("committee_uid", event.ObjectID).
					WarnContext(ctx, "no reverse mapping for committee UID after bounded retry, skipping delete")
				return nil // permanent: committee has no v1 counterpart
			}
			return err // transient: KV unavailable
		}
		projectSFID, committeeSFID, _ := splitTwoParts(string(entry.Value))
		if projectSFID == "" || committeeSFID == "" {
			logger.With("committee_uid", event.ObjectID).
				WarnContext(ctx, "no project SFID or committee SFID found, skipping")
			return nil
		}
		logger.With("committee_uid", event.ObjectID, "committee_sfid", committeeSFID, "project_sfid", projectSFID).
			InfoContext(ctx, "committee deleted in v2 — syncing deletion to v1")
		return syncCommitteeDeleteToV1(ctx, event.ObjectID, projectSFID, committeeSFID)

	default:
		logger.With("action", event.Action, "subject", subject).
			WarnContext(ctx, "unknown action in committee indexing event, skipping")
		return nil
	}
}

// processCommitteeMemberIndexingEvent handles lfx.committee_member.{created,updated,deleted} events
// published by the indexer service after successful OpenSearch writes.
// Uses the same skip/manual-reconciliation/retry result contract as committee
// events. A member can wait for its parent's recorded create to recover.
func processCommitteeMemberIndexingEvent(ctx context.Context, subject string, data []byte) error {
	var event indexingEvent
	if err := json.Unmarshal(data, &event); err != nil {
		logger.With(errKey, err, "subject", subject).ErrorContext(ctx, "failed to unmarshal committee member indexing event")
		return nil // permanent: bad payload, retrying won't help
	}
	// ids become KV keys; reject malformed ones before any lookup (lfx-self-serve-ops#1933).
	if rejectIndexingEventIDs(ctx, subject, event, nil) {
		return nil // permanent
	}

	logger.With(
		"subject", subject,
		"object_id", event.ObjectID,
		"action", event.Action,
	).InfoContext(ctx, "received committee member indexing event")

	var body indexingEventBody
	if len(event.Body) > 0 {
		if err := json.Unmarshal(event.Body, &body); err != nil {
			logger.With(errKey, err, "member_uid", event.ObjectID).
				WarnContext(ctx, "failed to unmarshal committee member event body, proceeding without body data")
		}
	}
	if rejectIndexingEventIDs(ctx, subject, event, body.Data, "committee_uid") {
		return nil // permanent
	}

	switch event.Action {
	case "created":
		committeeUID, _ := body.Data["committee_uid"].(string)
		if committeeUID == "" {
			logger.With("member_uid", event.ObjectID).
				WarnContext(ctx, "no committee_uid in committee member event body, skipping")
			return nil // permanent: required field absent
		}
		committeeEntry, err := getMappingEntryWithRetry(ctx, "committee.uid."+committeeUID)
		if err != nil {
			if errors.Is(err, ErrKeyNotFound) {
				_, _, attemptErr := readCommitteeCreateAttempt(ctx, committeeUID)
				if attemptErr == nil {
					return errCommitteeCreatePending
				}
				if !errors.Is(attemptErr, ErrKeyNotFound) {
					return attemptErr
				}
				logger.With("committee_uid", committeeUID, "member_uid", event.ObjectID).
					WarnContext(ctx, "no committee mapping for committee UID after bounded retry, skipping")
				return nil // permanent: committee has no v1 counterpart
			}
			return err // transient: KV unavailable, redeliver
		}
		if isTombstonedMapping(committeeEntry.Value) {
			logger.With("committee_uid", committeeUID, "member_uid", event.ObjectID).
				WarnContext(ctx, "committee mapping is tombstoned, skipping")
			return nil
		}
		projectSFID, committeeSFID, ok := splitTwoParts(string(committeeEntry.Value))
		if !ok || projectSFID == "" || committeeSFID == "" {
			logger.With("committee_uid", committeeUID, "member_uid", event.ObjectID).
				WarnContext(ctx, "committee reverse mapping has unexpected format, skipping")
			return nil
		}
		logger.With("member_uid", event.ObjectID, "committee_uid", committeeUID, "project_sfid", projectSFID).
			InfoContext(ctx, "committee member created in v2 — ensuring v1 is in sync")
		return syncCommitteeMemberCreateToV1(ctx, event.ObjectID, committeeUID, projectSFID, committeeSFID, body.Data)

	case "updated":
		reverseMappingKey := "committee_member.uid." + event.ObjectID
		entry, err := getMappingEntryWithRetry(ctx, reverseMappingKey)
		if err != nil {
			if errors.Is(err, ErrKeyNotFound) {
				logger.With("member_uid", event.ObjectID, "subject", subject).
					WarnContext(ctx, "no reverse mapping for committee member UID after bounded retry, cannot sync to v1")
				return nil // permanent: member has no v1 counterpart
			}
			return err // transient: KV unavailable
		}
		if isTombstonedMapping(entry.Value) {
			logger.With("member_uid", event.ObjectID).
				InfoContext(ctx, "committee member reverse mapping is tombstoned, skipping update sync (member previously deleted)")
			return nil // permanent: member was deleted; nothing to sync
		}
		projectSFID, committeeSFID, recordSFID, contactSFID, ok := parseCommitteeMemberReverseMapping(string(entry.Value))
		if !ok {
			logger.With("mapping_value", string(entry.Value), "member_uid", event.ObjectID).
				WarnContext(ctx, "committee member reverse mapping has unexpected format, skipping")
			return nil
		}
		// The PATCH path id must be the contact SFID: v1 looks the member up by
		// contact_name__c and answers 404 for a record SFID. For a legacy
		// reverse mapping that holds the record SFID, resolve the contact from
		// the v1 record (lfx-self-serve-ops#2153).
		memberSFID := contactSFID
		if memberSFID == "" {
			target, err := resolveCommitteeMemberV1Target(ctx, event.ObjectID, projectSFID, committeeSFID, recordSFID, "")
			if err != nil {
				return err
			}
			if target.AlreadyAbsent {
				logger.With("member_uid", event.ObjectID, "record_sfid", recordSFID, "committee_sfid", committeeSFID).
					InfoContext(ctx, "v1 committee member record is deleted, skipping update sync")
				return nil
			}
			memberSFID = target.ContactSFID
		}
		data := body.Data
		if isCommitteeEventRedelivery(ctx) {
			current, err := refreshCommitteeMemberUpdateData(ctx, event.ObjectID, body.Data)
			if err != nil {
				return err
			}
			if current == nil {
				logger.With("member_uid", event.ObjectID, "committee_sfid", committeeSFID).
					InfoContext(ctx, "committee member no longer exists in v2, skipping redelivered update sync")
				return nil // permanent: the member's delete event syncs v1
			}
			data = current
		}
		logger.With("member_uid", event.ObjectID, "member_sfid", memberSFID, "committee_sfid", committeeSFID, "project_sfid", projectSFID).
			InfoContext(ctx, "committee member updated in v2 — syncing to v1")
		return syncCommitteeMemberUpdateToV1(ctx, event.ObjectID, projectSFID, committeeSFID, memberSFID, recordSFID, data)

	case "deleted":
		// Suppress the indexer echo of our own v1→v2 DELETE at the
		// EARLIEST point in the dispatch — before the reverse-mapping
		// lookup. handleCommitteeMemberDelete tombstones
		// committee_member.uid.<uid> AFTER the v2 API call succeeds.
		// For v1-originated deletes, consuming the pending marker here
		// converges every tombstone-vs-echo race outcome to a consumed
		// marker (PR #170 review). For v2-originated deletes there is
		// no pending marker; the tombstone race is instead handled by
		// the explicit isTombstonedMapping guard below.
		if consumePendingMarker(ctx, markerV1ToV2, markerOpDelete, markerResourceCommitteeMember, event.ObjectID) {
			logger.With("member_uid", event.ObjectID).
				InfoContext(ctx, "skipping indexer echo of v1-originated committee member delete (fresh v1_to_v2 pending marker); mappings already tombstoned by v1→v2 handler")
			return nil
		}
		if err := recordCreateDeletion(ctx, "committee_member", event.ObjectID); err != nil {
			return err
		}
		if result, _, err := readMemberCreateResult(ctx, event.ObjectID); err == nil {
			return cleanupRecordedMemberCreate(ctx, event.ObjectID, result)
		} else if !errors.Is(err, ErrKeyNotFound) {
			return err
		}

		reverseMappingKey := "committee_member.uid." + event.ObjectID
		entry, err := getMappingEntryWithRetry(ctx, reverseMappingKey)
		if err != nil {
			if errors.Is(err, ErrKeyNotFound) {
				logger.With("member_uid", event.ObjectID, "subject", subject).
					WarnContext(ctx, "no reverse mapping for committee member UID after bounded retry, cannot sync to v1")
				return nil // permanent: member has no v1 counterpart
			}
			return err // transient: KV unavailable
		}
		// A tombstoned reverse mapping means the member was already cleaned up before
		// this delivery arrived. Two paths lead here:
		//   - Re-delivered v2-originated delete: a prior delivery of this same event
		//     already called syncCommitteeMemberDeleteToV1, which tombstones the
		//     reverse mapping on success; the pending-marker check above doesn't apply
		//     (v2-originated deletes never write a marker).
		//   - Re-delivered v1-originated delete: handleCommitteeMemberDelete tombstoned
		//     the mapping and wrote the pending marker; the first delivery of this event
		//     consumed that marker (returned early above), so this re-delivery finds no
		//     marker and reaches this guard instead.
		// In both cases nothing remains to sync to v1.
		if isTombstonedMapping(entry.Value) {
			logger.With("member_uid", event.ObjectID).
				InfoContext(ctx, "committee member reverse mapping already tombstoned, skipping re-delivered delete (mappings cleaned up by a prior delivery)")
			return nil // permanent: already cleaned up
		}
		projectSFID, committeeSFID, recordSFID, contactSFID, ok := parseCommitteeMemberReverseMapping(string(entry.Value))
		if !ok {
			logger.With("mapping_value", string(entry.Value), "member_uid", event.ObjectID).
				WarnContext(ctx, "committee member reverse mapping has unexpected format, skipping")
			return nil
		}
		// The DELETE path id must be the contact SFID: v1 matches it against
		// contact_name__c, so a legacy record-SFID reverse mapping would 404
		// and leave the row in place (lfx-self-serve-ops#2153). Resolve it from
		// the v1 record when the record SFID is known.
		target, err := resolveCommitteeMemberV1Target(ctx, event.ObjectID, projectSFID, committeeSFID, recordSFID, contactSFID)
		if err != nil {
			return err
		}
		logger.With("member_uid", event.ObjectID, "member_sfid", target.ContactSFID, "record_sfid", target.RecordSFID,
			"contact_source", target.ContactSource, "committee_sfid", committeeSFID, "project_sfid", projectSFID).
			InfoContext(ctx, "committee member deleted in v2 — syncing deletion to v1")
		return syncCommitteeMemberDeleteToV1(ctx, event.ObjectID, projectSFID, committeeSFID, target)

	default:
		logger.With("action", event.Action, "subject", subject).
			WarnContext(ctx, "unknown action in committee member indexing event, skipping")
		return nil
	}
}

// syncCommitteeCreateToV1 ensures a v2-created committee exists in v1.
// A live reverse mapping skips ordinary echoes, but recorded creates also finish
// their forward mapping. Tombstones always prevent resurrection.
// Ambiguous creates are fenced by a durable attempt and recovered on a fresh
// delivery. Mapping failures remain retryable rather than being silently ACKed.
func syncCommitteeCreateToV1(ctx context.Context, committeeUID, projectSFID string, data map[string]any) error {
	log := logger.With("committee_uid", committeeUID, "project_sfid", projectSFID)
	if deleted, err := hasCreateDeletion(ctx, "committee", committeeUID); err != nil {
		return err
	} else if deleted {
		return cleanupRecordedCommitteeCreate(ctx, committeeUID)
	}

	// A non-tombstoned reverse mapping means this was created from v1; skip.
	// A transient KV error is returned so JetStream redelivers rather than
	// proceeding to a create that may duplicate a record whose mapping just
	// couldn't be fetched.
	reverseKey := "committee.uid." + committeeUID
	reverseEntry, reverseErr := getMappingEntryWithRetry(ctx, reverseKey)
	if reverseErr != nil && !errors.Is(reverseErr, ErrKeyNotFound) {
		return reverseErr // transient: KV unavailable, redeliver
	}
	if reverseErr == nil && isTombstonedMapping(reverseEntry.Value) {
		log.InfoContext(ctx, "committee create skipped: reverse mapping is tombstoned")
		return nil
	}
	if reverseErr == nil && !isTombstonedMapping(reverseEntry.Value) {
		name, _ := data["name"].(string)
		return finishRecordedCommitteeCreate(ctx, committeeUID, projectSFID, string(reverseEntry.Value), name)
	}

	name, _ := data["name"].(string)
	if name == "" || projectSFID == "" {
		log.WarnContext(ctx, "missing name or project SFID for committee create sync, skipping")
		return nil
	}

	payload := projectServiceCommitteeCreate{Name: name}
	parentSFID, err := resolveV2CommitteeParentSFID(ctx, projectSFID, data, false)
	if err != nil {
		if errors.Is(err, ErrKeyNotFound) {
			parentUID, _ := data["parent_uid"].(string)
			if deleted, readErr := hasCreateDeletion(ctx, "committee", parentUID); readErr != nil {
				return readErr
			} else if deleted {
				return fmt.Errorf("%w: parent committee was deleted", errCommitteeCreateManual)
			}
			if attempt, _, attemptErr := readCommitteeCreateAttempt(ctx, parentUID); attemptErr == nil {
				if attempt.ProjectSFID != projectSFID {
					return fmt.Errorf("%w: parent create belongs to another project", errCommitteeCreateManual)
				}
				return errCommitteeCreatePending
			} else if !errors.Is(attemptErr, ErrKeyNotFound) {
				return attemptErr
			}
		}
		return err // Parent must exist in v1 before its child can be created.
	}
	if parentSFID != nil {
		// NONE clears a parent on PATCH, but is not a parent ID on POST.
		if *parentSFID != "NONE" {
			payload.CommitteeID = *parentSFID
		}
	}
	category, _ := data["category"].(string)
	mapped := mapV2CategoryToV1(category)
	log.With("v2_category", category, "v1_category", mapped).InfoContext(ctx, "mapping v2 committee category to v1")
	payload.Category = mapped
	if desc, ok := data["description"].(string); ok {
		payload.Description = desc
	}
	if website, ok := data["website"].(string); ok {
		payload.Website = website
	}
	if joinMode, ok := data["join_mode"].(string); ok {
		payload.JoinMode = joinMode
	}
	if mailingListEmail, ok := data["mailing_list"].(string); ok {
		payload.MailingList = mailingListEmail
	} else if mailingListEmail, ok := data["mailing_list_email"].(string); ok {
		payload.MailingList = mailingListEmail
	}
	if chatChannel, ok := data["chat_channel"].(string); ok {
		payload.ChatChannel = chatChannel
	}
	// v1 defaults SSOGroupEnabled to false when omitted, so send explicit v2 values.
	if ssoEnabled, ok := data["sso_group_enabled"].(bool); ok {
		payload.SSOGroupEnabled = &ssoEnabled
	}
	// v1 defaults PublicEnabled to false when omitted, so v2 visibility must be sent explicitly.
	if public, ok := data["public"].(bool); ok {
		payload.PublicEnabled = &public
	}
	if displayName, ok := data["display_name"].(string); ok {
		payload.PublicName = displayName
	}
	// v1 defaults EnableVoting to false when omitted, so v2 voting must be sent explicitly.
	if enableVoting, ok := data["enable_voting"].(bool); ok {
		payload.EnableVoting = &enableVoting
	}

	// The committee base event excludes settings. Fetch them before creation
	// rather than creating with v1's false default and waiting for another event.
	settings, _, err := fetchCommitteeSettings(ctx, committeeUID)
	if err == nil {
		payload.BusinessEmailRequired = &settings.BusinessEmailRequired
		payload.MembersCanViewSocialListening = &settings.MembersCanViewSocialListening
	} else {
		var notFound *committeeservice.NotFoundError
		if !errors.As(err, &notFound) {
			return err
		}
		// A legacy live committee may lack settings, but a delayed create can
		// also arrive after deletion. Confirm the base is still live before
		// falling back to v1's default, so we never recreate a deleted committee.
		base, _, baseErr := fetchCommitteeBase(ctx, committeeUID)
		if errors.As(baseErr, &notFound) {
			return nil
		}
		if baseErr != nil {
			return baseErr
		}
		if base == nil {
			return fmt.Errorf("empty committee base response for %s", committeeUID)
		}
		log.InfoContext(ctx, "committee has no settings; using v1 defaults for business email requirement and social listening access")
	}

	log.With("payload_category", payload.Category).InfoContext(ctx, "creating committee in v1")

	return createOrRecoverCommittee(ctx, committeeUID, projectSFID, payload)
}

// syncCommitteeUpdateToV1 patches a v1 committee to match the v2 state.
func syncCommitteeUpdateToV1(ctx context.Context, committeeUID, projectSFID, committeeSFID string, data map[string]any) error {
	log := logger.With("committee_uid", committeeUID, "project_sfid", projectSFID, "committee_sfid", committeeSFID)

	// Suppress the indexer echo of our own v1→v2 UPDATE. See
	// syncProjectUpdateToV1 for the full rationale — same shape,
	// same failure mode without the check
	// (linuxfoundation/lfx-self-serve#2007).
	if consumePendingMarker(ctx, markerV1ToV2, markerOpUpdate, markerResourceCommittee, committeeUID) {
		log.InfoContext(ctx, "skipping indexer echo of v1-originated committee update (fresh v1_to_v2 pending marker)")
		return nil
	}

	payload := mapV2DataToV1CommitteeUpdatePayload(data)
	if payload.EnableVoting != nil {
		enableVoting, err := v1EnableVotingForCommittee(ctx, committeeUID, *payload.EnableVoting)
		if err != nil {
			return err
		}
		if enableVoting == nil {
			log.InfoContext(ctx, "committee settings held by member backfill; omitting enable_voting from v1 update")
		}
		payload.EnableVoting = enableVoting
	}
	parentSFID, err := resolveV2CommitteeParentSFID(ctx, projectSFID, data, isFullCommitteeIndexerSnapshot(data))
	if err != nil {
		return err
	}
	payload.CommitteeID = parentSFID
	// Member creates/deletes re-index the committee (total_members), so most
	// of these events change nothing v1 stores (lfx-self-serve-ops#2154).
	payloadHash := committeePayloadHash(payload)
	if v1CommitteePatchIsNoop(ctx, log, committeeUID, projectSFID, committeeSFID, payload, payloadHash) {
		log.DebugContext(ctx, "v1 committee already matches the update, skipping no-op PATCH")
		return nil
	}
	writeRecord, err := recordV1CommitteeWrite(ctx, committeeUID)
	if err != nil {
		log.With(errKey, err).ErrorContext(ctx, "failed to record v1 committee write, retrying instead of sending an untracked PATCH")
		return err // transient: trigger redeliver
	}
	if err := updateV1Committee(ctx, projectSFID, committeeSFID, payload); err != nil {
		log.With(errKey, err).ErrorContext(ctx, "failed to update committee in v1")
		return err // transient: trigger redeliver
	}
	confirmV1CommitteeWrite(ctx, log, committeeUID, writeRecord, payloadHash)

	log.InfoContext(ctx, "successfully updated committee in v1 from indexer event")
	return nil
}

// v1EnableVotingForCommittee returns the enable_voting value to send to v1 for
// a committee update event, or nil to leave v1's value alone.
//
// A committee the member backfill has never held sends the snapshot as is. For
// one it has held (in any state), the snapshot may be the backfill's temporary
// false from an event delivered long after the restore, past both the hold's
// grace window and the pending marker (the stream retains events for weeks),
// so the current v2 value is read instead. The hold is checked after that
// read: the backfill writes its hold before relaxing, so a read that saw a
// relaxed value also sees the hold.
func v1EnableVotingForCommittee(ctx context.Context, committeeUID string, snapshot bool) (*bool, error) {
	everHeld, err := committeeHasSettingsHold(ctx, committeeUID)
	if err != nil {
		return nil, err
	}
	if !everHeld {
		return &snapshot, nil
	}
	base, _, err := fetchCommitteeBase(ctx, committeeUID)
	if err != nil {
		var notFound *committeeservice.NotFoundError
		if errors.As(err, &notFound) {
			return nil, nil // Deleted since the event; nothing current to send.
		}
		return nil, err
	}
	if base == nil {
		return nil, fmt.Errorf("empty committee base response for %s", committeeUID)
	}
	held, err := committeeSettingHeld(ctx, committeeUID, holdFieldEnableVoting)
	if err != nil || held {
		return nil, err
	}
	current := base.EnableVoting
	return &current, nil
}

// resolveV2CommitteeParentSFID maps a parent UID to the v1 project-service
// CommitteeID. In a full snapshot, omission of parent_uid means v2 currently
// has no parent (the model uses omitempty), so v1 is cleared; partial legacy
// events must not clear it. Historical disagreements require reconciliation
// before deploying this writer: the snapshot alone cannot tell whether an
// absent v2 parent was an intentional edit or an old sync omission.
func resolveV2CommitteeParentSFID(ctx context.Context, projectSFID string, data map[string]any, fullSnapshot bool) (*string, error) {
	value, present := data["parent_uid"]
	if !present && !fullSnapshot {
		return nil, nil
	}
	parentUID, ok := value.(string)
	if present && value != nil && !ok {
		return nil, fmt.Errorf("invalid v2 parent committee UID type %T", value)
	}
	if strings.TrimSpace(parentUID) == "" {
		clearParent := "NONE" // v1 PATCH addIfNotEmptyNA maps NONE to an empty committee_id.
		return &clearParent, nil
	}
	entry, err := getMappingEntryWithRetry(ctx, "committee.uid."+parentUID)
	if err != nil {
		return nil, fmt.Errorf("resolving v1 parent committee for UID %s: %w", parentUID, err)
	}
	if isTombstonedMapping(entry.Value) {
		return nil, fmt.Errorf("v1 parent committee mapping is tombstoned for UID %s", parentUID)
	}
	parentProjectSFID, parentCommitteeSFID, ok := splitTwoParts(string(entry.Value))
	if !ok || parentCommitteeSFID == "" || parentProjectSFID != projectSFID {
		return nil, fmt.Errorf("v1 parent committee mapping for UID %s is invalid or belongs to a different project", parentUID)
	}
	return &parentCommitteeSFID, nil
}

// mapV2DataToV1CommitteeUpdatePayload preserves the distinction between an
// absent field and an explicitly empty value in the indexer event.
func mapV2DataToV1CommitteeUpdatePayload(data map[string]any) projectServiceCommitteeUpdate {
	payload := projectServiceCommitteeUpdate{}
	fullSnapshot := isFullCommitteeIndexerSnapshot(data)
	name, _ := data["name"].(string)
	if name != "" {
		payload.Name = &name
	}
	if category, ok := data["category"].(string); ok {
		mapped := mapV2CategoryToV1(category)
		payload.Category = &mapped
	}
	if desc, ok := data["description"].(string); ok {
		payload.Description = &desc
	} else if fullSnapshot {
		payload.Description = new(string)
	}
	if website, ok := data["website"].(string); ok {
		payload.Website = &website
	} else if fullSnapshot {
		payload.Website = new(string)
	}
	// The v1 API validates JoinMode as an enum (open, invite_only, application,
	// closed), so an empty value is rejected with a 422 and fails the whole PATCH.
	// A committee with no join_mode (older records) cannot be cleared; omit it.
	if joinMode, ok := data["join_mode"].(string); ok && joinMode != "" {
		payload.JoinMode = &joinMode
	}
	// The v1 API validates MailingList as an email address even when it is empty,
	// so an empty value is rejected with a 422 and fails the whole PATCH. A
	// cleared mailing list cannot be written to v1; leave the v1 value alone.
	if mailingListEmail, ok := data["mailing_list"].(string); ok && mailingListEmail != "" {
		payload.MailingList = &mailingListEmail
	} else if mailingListEmail, ok := data["mailing_list_email"].(string); ok && mailingListEmail != "" {
		// Accept older events using the v1-facing key as well.
		payload.MailingList = &mailingListEmail
	}
	if chatChannel, ok := data["chat_channel"].(string); ok {
		if chatChannel == "" {
			// The v1 PATCH ignores empty strings; NONE explicitly clears this field.
			chatChannel = "NONE"
		}
		payload.ChatChannel = &chatChannel
	} else if fullSnapshot {
		// Optional fields disappear from full indexer snapshots when cleared.
		clearChatChannel := "NONE"
		payload.ChatChannel = &clearChatChannel
	}
	// Preserve explicit false, but leave the v1 setting alone on partial/legacy events without the flag.
	if ssoEnabled, ok := data["sso_group_enabled"].(bool); ok {
		payload.SSOGroupEnabled = &ssoEnabled
	}
	// v1 only changes PublicEnabled when it is present and clears public_name when it is false,
	// so send it only when the event carries it; a legacy partial body must not flip visibility.
	if public, ok := data["public"].(bool); ok {
		payload.PublicEnabled = &public
	}
	if displayName, ok := data["display_name"].(string); ok && displayName != "" {
		// v1 cannot clear public_name through PATCH (empty means unchanged), so never send an empty name.
		payload.PublicName = &displayName
	}
	// Like PublicEnabled, v1 only changes EnableVoting when it is present, so send it only when
	// the event carries it; a legacy partial body must not flip voting.
	if enableVoting, ok := data["enable_voting"].(bool); ok {
		payload.EnableVoting = &enableVoting
	}
	return payload
}

func isFullCommitteeIndexerSnapshot(data map[string]any) bool {
	// Committee-service v0.4.26 publishes the entire CommitteeBase on updates,
	// but omitempty drops cleared optional fields before they reach the indexer.
	// Require both identity and non-optional metadata from that contract before
	// inferring a clear from absence; do not clear fields on partial/legacy bodies.
	uid, _ := data["uid"].(string)
	projectUID, _ := data["project_uid"].(string)
	_, hasName := data["name"].(string)
	_, hasCategory := data["category"].(string)
	createdAt, _ := data["created_at"].(string)
	updatedAt, _ := data["updated_at"].(string)
	_, hasEnableVoting := data["enable_voting"].(bool)
	_, hasSSOGroupEnabled := data["sso_group_enabled"].(bool)
	_, hasRequiresReview := data["requires_review"].(bool)
	_, hasPublic := data["public"].(bool)
	_, hasTotalMembers := data["total_members"].(float64)
	_, hasTotalVotingRepos := data["total_voting_repos"].(float64)
	_, hasMailingList := data["has_mailing_list"].(bool)
	return uid != "" && projectUID != "" && hasName && hasCategory &&
		createdAt != "" && updatedAt != "" && hasEnableVoting &&
		hasSSOGroupEnabled && hasRequiresReview && hasPublic &&
		hasTotalMembers && hasTotalVotingRepos && hasMailingList
}

// syncCommitteeDeleteToV1 deletes a v1 committee that was deleted in v2.
//
// The v1_to_v2.delete marker is consumed by the dispatcher
// (processCommitteeIndexingEvent case "deleted") BEFORE reaching this
// function, so any v1-originated echo is short-circuited there. See
// the dispatcher for why the consume cannot live here.
func syncCommitteeDeleteToV1(ctx context.Context, committeeUID, projectSFID, committeeSFID string) error {
	log := logger.With("committee_uid", committeeUID, "project_sfid", projectSFID, "committee_sfid", committeeSFID)

	// Record that we're about to delete the v1 committee so the
	// resulting WAL soft-delete event can identify itself as our own
	// round-trip echo. See syncProjectDeleteToV1 for the equivalent
	// block. Keyed by v1 SFID so handleCommitteeDelete can consume
	// BEFORE mapping lookup — the tombstones written below can
	// complete before the WAL echo arrives.
	writePendingMarker(ctx, markerV2ToV1, markerOpDelete, markerResourceCommittee, committeeSFID)

	if err := deleteV1Committee(ctx, projectSFID, committeeSFID); err != nil {
		// v1 DELETE failed. Roll back the marker so an unrelated
		// v1-originated WAL soft-delete for the same committee SFID
		// within the freshness window is not silenced by
		// handleCommitteeDelete. See syncProjectDeleteToV1 for the
		// equivalent block.
		deletePendingMarker(ctx, markerV2ToV1, markerOpDelete, markerResourceCommittee, committeeSFID)
		log.With(errKey, err).ErrorContext(ctx, "failed to delete committee in v1")
		return err // transient: trigger redeliver
	}

	// Tombstones use putMappingWithRetry via tombstoneMapping (handlers.go). A
	// terminal failure leaves the mapping live: the next create-path loop guard
	// read for this UID would incorrectly skip a legitimate re-sync, and a
	// replayed delete would look up a stale SFID against a v1 record that no
	// longer exists. Escalated to ERROR so ops can reconcile.
	if err := tombstoneMapping(ctx, "committee.sfid."+committeeSFID); err != nil {
		log.With(errKey, err).ErrorContext(ctx, "failed to tombstone committee forward mapping after v1 delete — mapping still points at a deleted v1 committee; manual reconciliation required")
	}
	if err := tombstoneMapping(ctx, "committee.uid."+committeeUID); err != nil {
		log.With(errKey, err).ErrorContext(ctx, "failed to tombstone committee reverse mapping after v1 delete — create-path loop guard will skip legitimate re-sync until reconciled")
	}

	log.InfoContext(ctx, "successfully deleted committee in v1 from indexer event")
	return nil
}

// resolveV1UserSFIDByEmailFn is injectable for tests.
var resolveV1UserSFIDByEmailFn = ResolveV1UserSFIDByEmail

// v1EmailHeldByAnyRowFn is injectable for tests.
var v1EmailHeldByAnyRowFn = dbEmailHeldByAnyRow

// resolveCommitteeMemberCreateContact returns an existing contact ID or an
// empty ID when v1 can create a new contact without relinking the email.
// Without MemberID, v1 looks at all alternate email rows, including those
// that cannot resolve a contact here. Fail closed if any such row holds
// the address or more than one live contact qualifies.
func resolveCommitteeMemberCreateContact(ctx context.Context, email string) (string, error) {
	userSFID, err := resolveV1UserSFIDByEmailFn(ctx, email)
	if errors.Is(err, errAmbiguousV1Contact) {
		return "", fmt.Errorf("%w: committee member email matches more than one v1 contact; not created in v1", errCommitteeCreateManual)
	}
	if err != nil || userSFID != "" {
		return userSFID, err
	}
	held, err := v1EmailHeldByAnyRowFn(ctx, email)
	if err != nil {
		return "", err
	}
	if held {
		return "", fmt.Errorf("%w: committee member email is held only by v1 alternate email rows that cannot resolve it; not created in v1", errCommitteeCreateManual)
	}
	return "", nil
}

// v1NoRole is the v1 role sent for a structured v2 role with an empty name.
// It is the "no role" value v1 project-service accepts on write.
const v1NoRole = "None"

// v1RoleFromV2EventData extracts the v1 role fields from a v2 committee member
// indexer event (lfx-self-serve-ops#1417). present is false when the event
// carries no usable "role" (absent, null or malformed), in which case v1 must
// be left untouched.
//
// A structured role object is a complete snapshot: committee-service always
// emits "name" and omits empty dates, so an absent or null date key is an empty
// date. Both date pointers are then non-nil, and a pointer to "" asks v1 to
// clear that date. An empty name is sent as v1NoRole. A legacy string role
// carries only a name, so its date pointers are nil and v1 keeps its dates.
func v1RoleFromV2EventData(data map[string]any) (name string, startDate, endDate *string, present bool) {
	switch role := data["role"].(type) {
	case string:
		return role, nil, nil, true
	case map[string]any:
		rawName, ok := role["name"].(string)
		if !ok {
			return "", nil, nil, false
		}
		start, ok := roleDateField(role, "start_date")
		if !ok {
			return "", nil, nil, false
		}
		end, ok := roleDateField(role, "end_date")
		if !ok {
			return "", nil, nil, false
		}
		name = strings.TrimSpace(rawName)
		if name == "" {
			name = v1NoRole
		}
		return name, &start, &end, true
	default:
		return "", nil, nil, false
	}
}

// roleDateField returns a structured role's date. An absent or null key is the
// empty date; ok is false for any non-string value, so a malformed role object
// is never treated as a snapshot that clears dates.
func roleDateField(role map[string]any, key string) (date string, ok bool) {
	switch v := role[key].(type) {
	case nil:
		return "", true
	case string:
		return v, true
	default:
		return "", false
	}
}

// syncCommitteeMemberCreateToV1 ensures a v2-created committee member exists in v1.
// Current V2 fields replace stale events. Durable attempts and deletion fences
// prevent concurrent/replayed POSTs and retain known IDs for retryable cleanup.
func syncCommitteeMemberCreateToV1(ctx context.Context, memberUID, committeeUID, projectSFID, committeeSFID string, _ map[string]any) error {
	ctx = withOrgResolutionMemo(ctx)
	log := logger.With("member_uid", memberUID, "committee_uid", committeeUID, "project_sfid", projectSFID, "committee_sfid", committeeSFID)
	if result, _, err := readMemberCreateResult(ctx, memberUID); err == nil {
		if result.ProjectSFID != projectSFID || result.CommitteeSFID != committeeSFID || result.CommitteeUID != committeeUID {
			return fmt.Errorf("%w: member create scope changed", errCommitteeCreateManual)
		}
		if result.MemberID == "" {
			return errCommitteeCreatePending
		}
		return completeMemberCreate(ctx, memberUID, result, true)
	} else if !errors.Is(err, ErrKeyNotFound) {
		return err
	}
	if deleted, err := hasCreateDeletion(ctx, "committee_member", memberUID); err != nil {
		return err
	} else if deleted {
		return nil
	}

	// A non-tombstoned reverse mapping means this was created from v1; skip.
	// A transient KV error is returned so JetStream redelivers rather than
	// proceeding to a create that may duplicate a record whose mapping just
	// couldn't be fetched.
	reverseKey := "committee_member.uid." + memberUID
	_, reverseErr := getMappingEntryWithRetry(ctx, reverseKey)
	if reverseErr != nil && !errors.Is(reverseErr, ErrKeyNotFound) {
		return reverseErr // transient: KV unavailable, redeliver
	}
	if reverseErr == nil {
		log.DebugContext(ctx, "committee member already mapped or tombstoned — skipping reverse sync")
		return nil
	}
	data, err := readMemberCreateData(ctx, committeeUID, memberUID)
	if err != nil || data == nil {
		return err
	}

	email, _ := data["email"].(string)
	if email == "" {
		log.WarnContext(ctx, "missing email for committee member create sync, skipping")
		return nil
	}
	// The echo of a v1-originated create can arrive before its mappings are
	// written. A fresh pre-create claim for this committee + email marks it as
	// such; skip it before any create_attempt fence is written
	// (lfx-self-serve-ops#2152).
	if claimed, err := hasFreshMemberCreateClaim(ctx, committeeUID, email); err != nil {
		return err // transient: mapping store unavailable, redeliver
	} else if claimed {
		log.InfoContext(ctx, "skipping echo of v1-originated committee member create (fresh pre-create claim)")
		return nil
	}
	// The v1→v2 path writes the reverse mapping before releasing its claim, so
	// a create that completed between the reverse lookup above and the claim
	// read is visible here. Without this re-check that interleaving would POST.
	if _, err := mappingStore.Get(ctx, reverseKey); err == nil {
		log.DebugContext(ctx, "committee member mapped while checking its create claim — skipping reverse sync")
		return nil
	} else if !errors.Is(err, ErrKeyNotFound) {
		return err // transient: mapping store unavailable, redeliver
	}

	payload := projectServiceCommitteeMemberCreate{Email: email}
	if firstName, ok := data["first_name"].(string); ok {
		payload.FirstName = firstName
	}
	if lastName, ok := data["last_name"].(string); ok {
		payload.LastName = lastName
	}
	if jobTitle, ok := data["job_title"].(string); ok {
		payload.Title = jobTitle
	}
	// POST dates are date-formatted, so an empty role date is omitted.
	if role, start, end, present := v1RoleFromV2EventData(data); present {
		payload.Role = role
		if start != nil {
			payload.RoleStartDate = *start
		}
		if end != nil {
			payload.RoleEndDate = *end
		}
	}
	if status, ok := data["status"].(string); ok {
		payload.Status = status
	}
	if appointedBy, ok := data["appointed_by"].(string); ok {
		payload.AppointedBy = appointedBy
	}
	if agency, ok := data["agency"].(string); ok {
		payload.Agency = agency
	}
	if country, ok := data["country"].(string); ok {
		payload.Country = country
	}
	// An empty v2 voting status is sent explicitly (v1NoVotingStatus) so v1
	// does not apply its own default; an absent "voting" key leaves it unset.
	if vs, vsd, ved, present := v1VotingFromV2EventData(data); present {
		payload.VotingStatus = vs
		payload.VotingStartDate = vsd
		payload.VotingEndDate = ved
	}

	userSFID, err := resolveCommitteeMemberCreateContact(ctx, email)
	if err != nil {
		return err
	}
	if userSFID != "" {
		payload.MemberID = userSFID
		log.With("member_id", userSFID, "email", email).DebugContext(ctx, "resolved user SFID for committee member")
	}
	// Organization resolution can create a v1 organization, so it runs after
	// the email checks: a member left for manual linking creates none.
	orgID, err := resolveOrgIDFromEventData(ctx, data)
	if err != nil {
		return err // transient: org-service unavailable, redeliver
	}
	if orgID != "" {
		payload.OrganizationID = orgID
	}

	for kind, uid := range map[string]string{"committee": committeeUID, "committee_member": memberUID} {
		if deleted, err := hasCreateDeletion(ctx, kind, uid); err != nil {
			return err
		} else if deleted {
			return nil
		}
	}
	patchPayload, err := mapV2MemberUpdatePayload(ctx, data)
	if err != nil {
		return err
	}
	recorded := &memberCreateResult{Version: 1, ProjectSFID: projectSFID, CommitteeSFID: committeeSFID, CommitteeUID: committeeUID,
		Fingerprint: memberUpdateFingerprint(patchPayload)}
	encoded, err := json.Marshal(recorded)
	if err != nil {
		return err
	}
	revision, err := mappingStore.Create(ctx, memberCreateResultKey(memberUID), encoded)
	if errors.Is(err, ErrKeyExists) {
		return errCommitteeCreatePending
	}
	if err != nil {
		return err
	}
	result, err := createV1CommitteeMember(ctx, projectSFID, committeeSFID, payload)
	if err != nil {
		log.With(errKey, err).ErrorContext(ctx, "committee member create outcome unresolved; retained attempt prevents another POST; manual reconciliation may be required")
		return errCommitteeCreatePending
	}
	if result == nil || result.MemberID == "" {
		return errCommitteeCreatePending
	}
	recorded.MemberID, recorded.RecordID = result.MemberID, result.ID
	encoded, err = json.Marshal(recorded)
	if err != nil {
		return err
	}
	if _, err := mappingStore.Update(ctx, memberCreateResultKey(memberUID), encoded, revision); err != nil {
		log.With(errKey, err, "member_sfid", result.MemberID, "record_sfid", result.ID).
			ErrorContext(ctx, "failed to record member create result; manual reconciliation required; attempt prevents another POST")
		return err
	}
	return completeMemberCreate(ctx, memberUID, recorded, false)
}

func completeMemberCreate(ctx context.Context, memberUID string, recorded *memberCreateResult, replay bool) error {
	committeeUID, projectSFID, committeeSFID := recorded.CommitteeUID, recorded.ProjectSFID, recorded.CommitteeSFID
	for kind, uid := range map[string]string{"committee": committeeUID, "committee_member": memberUID} {
		if deleted, err := hasCreateDeletion(ctx, kind, uid); err != nil {
			return err
		} else if deleted {
			return cleanupRecordedMemberCreate(ctx, memberUID, recorded)
		}
	}
	current, err := readMemberCreateData(ctx, committeeUID, memberUID)
	if err != nil {
		return err
	}
	if current == nil {
		return cleanupRecordedMemberCreate(ctx, memberUID, recorded)
	}
	currentPayload, err := mapV2MemberUpdatePayload(ctx, current)
	if err != nil {
		return err
	}
	if replay || recorded.Fingerprint != memberUpdateFingerprint(currentPayload) {
		if err := verifyMemberRecoveryTarget(ctx, recorded); err != nil {
			return err
		}
	}
	// Retain the record-keyed forward mapping contract (#4079), but use
	// create-only claims. Partial failures retry from the durable result, never
	// another POST or a fallback key that could disagree with the companion.
	forwardID := recorded.RecordID
	if forwardID == "" {
		forwardID = recorded.MemberID
	}
	pairs := []createMappingPair{
		{"committee_member.sfid." + forwardID, committeeUID + ":" + memberUID},
		{"committee_member.uid." + memberUID, projectSFID + ":" + committeeSFID + ":" + recorded.MemberID},
	}
	if recorded.RecordID != "" {
		pairs = append(pairs, createMappingPair{committeeMemberRecordSFIDKey(memberUID), recorded.RecordID})
	}
	var mappingErr error
	for _, pair := range pairs {
		_, mappingErr = mappingStore.Create(ctx, pair.key, []byte(pair.value))
		if errors.Is(mappingErr, ErrKeyExists) {
			var entry MappingEntry
			entry, mappingErr = mappingStore.Get(ctx, pair.key)
			if mappingErr == nil && string(entry.Value) != pair.value {
				mappingErr = fmt.Errorf("%w: member mapping conflicts or is tombstoned", errCommitteeCreateManual)
			}
		}
		if mappingErr != nil {
			break
		}
	}
	for kind, uid := range map[string]string{"committee": committeeUID, "committee_member": memberUID} {
		if deleted, err := hasCreateDeletion(ctx, kind, uid); err != nil {
			return err
		} else if deleted {
			return cleanupRecordedMemberCreate(ctx, memberUID, recorded)
		}
	}
	if mappingErr != nil {
		return mappingErr
	}
	return reconcileRecordedMemberCreate(ctx, memberUID, recorded, pairs, replay)
}

// syncCommitteeMemberUpdateToV1 patches a v1 committee member to match the v2 state.
// memberSFID is the PATCH path id, always the contact SFID: for a legacy
// record-SFID reverse mapping the dispatcher resolves it from the v1 record
// (resolveCommitteeMemberV1Target, lfx-self-serve-ops#2153). recordSFID is the
// platform-community__c record SFID
// when the reverse mapping carries it; otherwise it is resolved from the
// committee_member.record_sfid.<uid> companion for the no-op check.
//
// The PATCH is skipped when the member's current v1 record already holds every
// field it would send (see v1CommitteeMemberPatchIsNoop). If the record cannot
// be read, or an earlier PATCH may not be replicated yet, the PATCH is sent.
// Each PATCH is recorded first (recordV1CommitteeMemberWrite).
func syncCommitteeMemberUpdateToV1(ctx context.Context, memberUID, projectSFID, committeeSFID, memberSFID, recordSFID string, data map[string]any) error {
	log := logger.With("member_uid", memberUID, "project_sfid", projectSFID, "committee_sfid", committeeSFID, "member_sfid", memberSFID)

	// Suppress the indexer echo of our own v1→v2 UPDATE. See
	// syncProjectUpdateToV1 for the full rationale
	// (linuxfoundation/lfx-self-serve#2007).
	if consumePendingMarker(ctx, markerV1ToV2, markerOpUpdate, markerResourceCommitteeMember, memberUID) {
		log.InfoContext(ctx, "skipping indexer echo of v1-originated committee member update (fresh v1_to_v2 pending marker)")
		return nil
	}

	payload, err := mapV2MemberUpdatePayload(ctx, data)
	if err != nil {
		return err
	}
	if v1CommitteeMemberPatchIsNoop(ctx, log, memberUID, committeeSFID, memberSFID, recordSFID, &payload, v2MemberOrgFromEventData(data), v2MemberVotingUnset(data)) {
		log.DebugContext(ctx, "v1 committee member already matches the v2 update, skipping PATCH")
		return nil
	}
	if err := recordV1CommitteeMemberWrite(ctx, memberUID); err != nil {
		log.With(errKey, err).ErrorContext(ctx, "failed to record v1 committee member write, not sending PATCH")
		return err
	}
	if err := updateV1CommitteeMember(ctx, projectSFID, committeeSFID, memberSFID, payload); err != nil {
		log.With(errKey, err).ErrorContext(ctx, "failed to update committee member in v1")
		return err
	}
	log.InfoContext(ctx, "successfully updated committee member in v1 from indexer event")
	return nil
}

// refreshCommitteeMemberUpdateData returns the member's current v2 state, in
// the indexer event body shape, for a redelivered update event
// (withCommitteeEventRedelivery). A NAK lets newer events for the same member
// run first (the org resolution retry waits committeeEventsMappingRetryDelay
// twice), so PATCHing v1 from the redelivered body could overwrite a newer
// edit's title, role and voting fields with older values; the no-op check
// cannot catch it, because it is bypassed while the newer PATCH is fresh.
// The current state is read like the create path's (currentMemberCreateData),
// which yields the same PATCH fields as the event body. It returns nil, nil
// when the member no longer exists in v2. An event without a committee_uid
// cannot be re-read and keeps its body. A failed read is wrapped in
// errCommitteeMemberRefreshFailed.
func refreshCommitteeMemberUpdateData(ctx context.Context, memberUID string, eventData map[string]any) (map[string]any, error) {
	committeeUID, _ := eventData["committee_uid"].(string)
	if committeeUID == "" {
		logger.With("member_uid", memberUID).
			WarnContext(ctx, "no committee_uid in redelivered committee member update, syncing from the event body")
		return eventData, nil
	}
	data, err := readMemberCreateData(ctx, committeeUID, memberUID)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errCommitteeMemberRefreshFailed, err)
	}
	return data, nil
}

// errCommitteeMemberRefreshFailed marks a failed re-read of the current v2
// member for a redelivered update (refreshCommitteeMemberUpdateData). The
// committee-events consumer retries it with the delayed NAK
// (committeeEventsMappingRetryDelay), so a short committee-service outage
// does not use up the remaining deliveries in seconds. The stale event body
// is never PATCHed instead.
var errCommitteeMemberRefreshFailed = errors.New("committee member re-read failed")

func mapV2MemberUpdatePayload(ctx context.Context, data map[string]any) (projectServiceCommitteeMemberUpdate, error) {
	payload := projectServiceCommitteeMemberUpdate{}
	if email, ok := data["email"].(string); ok {
		payload.Email = email
	}
	if jobTitle, ok := data["job_title"].(string); ok {
		payload.Title = jobTitle
	}
	// A nil date pointer is omitted, which v1 preserves under the
	// X-Preserve-Omitted-Dates contract; a pointer to "" clears the date.
	// Only a complete structured role snapshot supplies role date pointers.
	if role, start, end, present := v1RoleFromV2EventData(data); present {
		payload.Role = role
		payload.RoleStartDate = start
		payload.RoleEndDate = end
	}
	if status, ok := data["status"].(string); ok {
		payload.Status = status
	}
	if appointedBy, ok := data["appointed_by"].(string); ok {
		payload.AppointedBy = appointedBy
	}
	if agency, ok := data["agency"].(string); ok {
		payload.Agency = agency
	}
	if country, ok := data["country"].(string); ok {
		payload.Country = country
	}
	// A cleared v2 voting status is sent as v1NoVotingStatus because v1 cannot
	// clear the field; an absent "voting" key leaves v1 untouched. A present
	// voting object always sends both dates, so its empty dates still clear.
	if vs, vsd, ved, present := v1VotingFromV2EventData(data); present {
		payload.VotingStatus = vs
		payload.VotingStartDate = &vsd
		payload.VotingEndDate = &ved
	}
	orgID, err := resolveOrgIDFromEventData(ctx, data)
	if err != nil {
		return payload, err
	}
	if orgID != "" {
		payload.OrganizationID = orgID
	}

	return payload, nil
}

// syncCommitteeMemberDeleteToV1 deletes a v1 committee member that was deleted in v2.
// target.ContactSFID (memberSFID below) is the contact SFID (v1 API "MemberID") used
// for the delete call itself; it is never the record SFID (lfx-self-serve-ops#2153).
// target.RecordSFID (recordSFID below) is the platform-community__c record sfid that the forward mapping
// "committee_member.sfid.<sfid>" (handlers_committees.go) is keyed on for
// v1-originated members. It is tombstoned separately so a later v1-originated delete
// for the same record does not find a stale mapping and retry deleting the
// already-removed v2 member.
//
// recordSFID is empty for members created via the v2->v1 create path before
// lfx-self-serve#4079 (or whose create could not write the companion — both key
// their forward mapping on the contact SFID itself) and for v1-originated members
// whose record-sfid companion key is missing or unreadable. Since those two cases
// are indistinguishable from recordSFID alone, memberSFID is only used as the
// forward-tombstone key when the "committee_member.sfid.<memberSFID>" mapping
// actually exists and its value points back at this same memberUID — otherwise the
// forward tombstone is skipped rather than risk tombstoning an unrelated mapping
// (or a no-op) while the real v1-originated forward mapping stays live.
//
// The v1_to_v2.delete marker is consumed by the dispatcher
// (processCommitteeMemberIndexingEvent case "deleted") BEFORE reaching
// this function, so any v1-originated echo is short-circuited there.
// See the dispatcher for why the consume cannot live here.
func syncCommitteeMemberDeleteToV1(ctx context.Context, memberUID, projectSFID, committeeSFID string, target memberV1Target) error {
	memberSFID, recordSFID := target.ContactSFID, target.RecordSFID
	log := logger.With("member_uid", memberUID, "project_sfid", projectSFID, "committee_sfid", committeeSFID, "member_sfid", memberSFID)
	// A companion record proven not to address this membership may be another
	// member's: key neither the echo marker nor the forward tombstone on it.
	// The forward tombstone then uses the contact key with its owner check.
	// The companion key itself is keyed by member UID, so it is tombstoned
	// whenever a record SFID was known (a no-op if it was never written).
	tombstoneCompanion := recordSFID != ""
	if target.RecordMismatch {
		log = log.With("rejected_record_sfid", recordSFID)
		recordSFID = ""
	}
	log = log.With("record_sfid", recordSFID)
	if target.AlreadyAbsent {
		log.InfoContext(ctx, "v1 committee member record is already deleted, tombstoning mappings without a v1 DELETE")
		tombstoneCommitteeMemberDeleteMappings(ctx, log, memberUID, "", recordSFID, tombstoneCompanion)
		return nil
	}
	if memberSFID == "" {
		return fmt.Errorf("%w: no contact SFID to delete committee member %s in v1", errCommitteeCreateManual, memberUID)
	}

	// Record that we're about to delete the v1 committee member so the
	// resulting WAL soft-delete event can identify itself as our own
	// round-trip echo. See syncProjectDeleteToV1 for the equivalent
	// block.
	//
	// Keyed by the platform-community__c record SFID — the key the WAL
	// emits its soft-delete under and the sfid parameter that
	// handleCommitteeMemberDelete receives before it consumes the
	// marker BEFORE mapping lookup.
	//
	// Skipped when recordSFID is empty (v2-originated member with no
	// record-sfid companion). In that narrow case the WAL echo falls
	// back to the pre-fix retry-until-tombstone-lands cycle in
	// handleCommitteeMemberDelete — an accepted degradation for an
	// already-corrupted mapping state, not the common path.
	switch {
	case recordSFID != "":
		writePendingMarker(ctx, markerV2ToV1, markerOpDelete, markerResourceCommitteeMember, recordSFID)
	case target.RecordMismatch:
		log.WarnContext(ctx, "companion record does not address this membership; skipping v2_to_v1 delete marker so another member's record is not silenced — the WAL echo of this delete is not suppressed")
	default:
		log.WarnContext(ctx, "no record SFID available; skipping v2_to_v1 delete marker write — WAL echo may trigger the pre-fix retry-until-tombstone cycle")
	}

	err := deleteV1CommitteeMember(ctx, projectSFID, committeeSFID, memberSFID)
	if errors.Is(err, errV1CommitteeMemberNotFound) {
		err = confirmV1CommitteeMemberAbsent(ctx, log, target)
	}
	if err != nil {
		// v1 DELETE failed, or its 404 is contradicted by a live v1 record.
		// Roll back the marker (if written) so an unrelated v1-originated
		// WAL soft-delete for the same record SFID within the freshness
		// window is not silenced by
		// handleCommitteeMemberDelete. deletePendingMarker is a no-op
		// on empty identifier, so the guard above is preserved.
		if recordSFID != "" {
			deletePendingMarker(ctx, markerV2ToV1, markerOpDelete, markerResourceCommitteeMember, recordSFID)
		}
		log.With(errKey, err).ErrorContext(ctx, "failed to delete committee member in v1")
		return err // transient: trigger redeliver
	}

	tombstoneCommitteeMemberDeleteMappings(ctx, log, memberUID, memberSFID, recordSFID, tombstoneCompanion)
	log.InfoContext(ctx, "successfully deleted committee member in v1 from indexer event")
	return nil
}

// confirmV1CommitteeMemberAbsent decides whether a v1 404 for the target's
// contact SFID proves the member's row is gone. For a target resolved from a
// live v1-objects record the record is re-read: still live means the row may
// remain (a contact that changed since, or replica lag on someone else's
// delete), so an error wrapping errCommitteeCreatePending is returned and the
// event is retried after a delay, re-resolving from the fresh record. Only an
// explicitly deleted record confirms the 404; a key now missing from
// v1-objects proves nothing and fails closed (errCommitteeCreateManual). A
// target whose contact SFID came from a contact-form reverse mapping keeps
// the earlier behavior: the 404 means already deleted.
func confirmV1CommitteeMemberAbsent(ctx context.Context, log *slog.Logger, target memberV1Target) error {
	if !target.RecordLive {
		log.InfoContext(ctx, "v1 committee member already absent on delete (404 for contact SFID), treating as deleted")
		return nil
	}
	state, err := v1MemberRecordStateAfter404(ctx, target.RecordSFID)
	if err != nil {
		return err
	}
	switch state {
	case v1ObjectLive:
		log.ErrorContext(ctx, "v1 returned 404 for the committee member's contact SFID but its v1 record is still live; not tombstoning mappings, will retry")
		return fmt.Errorf("%w: v1 404 for contact %s but record %s is still live", errCommitteeCreatePending, target.ContactSFID, target.RecordSFID)
	case v1ObjectMissing:
		// The record was live when resolved; a key now missing (not
		// deleted) proves nothing about the v1 row.
		return fmt.Errorf("%w: v1 404 for contact %s and record %s is now missing from v1-objects without a delete", errCommitteeCreateManual, target.ContactSFID, target.RecordSFID)
	}
	log.InfoContext(ctx, "v1 committee member already absent on delete (404, record deleted in v1-objects), treating as deleted")
	return nil
}

// tombstoneCommitteeMemberDeleteMappings tombstones the forward, companion and
// reverse mappings of a member whose v1 row is gone. memberSFID is the contact
// SFID, used for the forward-key fallback when recordSFID is unknown; it may
// be empty. tombstoneCompanion tombstones the committee_member.record_sfid
// companion, which is keyed by member UID and so is this member's even when
// recordSFID was withheld. Failures are ERROR-logged for manual reconciliation.
func tombstoneCommitteeMemberDeleteMappings(ctx context.Context, log *slog.Logger, memberUID, memberSFID, recordSFID string, tombstoneCompanion bool) {
	// Tombstones use putMappingWithRetry via tombstoneMapping. Terminal failure
	// leaves the mapping live: the create-path loop guard would incorrectly skip
	// a legitimate re-sync, and a replayed delete would look up a stale SFID
	// triple against a v1 record that no longer exists. Escalated to ERROR so
	// ops can reconcile.
	forwardSFID := recordSFID
	if forwardSFID == "" && memberSFID != "" {
		entry, err := getMappingEntryWithRetry(ctx, "committee_member.sfid."+memberSFID)
		if err != nil && !errors.Is(err, ErrKeyNotFound) {
			log.With(errKey, err).ErrorContext(ctx, "failed to read committee member forward mapping after bounded retry — manual reconciliation may be required")
		}
		if err == nil && !isTombstonedMapping(entry.Value) {
			if _, ownerUID, ok := splitTwoParts(string(entry.Value)); ok && ownerUID == memberUID {
				forwardSFID = memberSFID
			}
		}
	}
	if forwardSFID == "" {
		log.WarnContext(ctx, "cannot determine committee member forward mapping key, skipping forward tombstone")
	} else if err := tombstoneMapping(ctx, "committee_member.sfid."+forwardSFID); err != nil {
		log.With(errKey, err).ErrorContext(ctx, "failed to tombstone committee member forward mapping after v1 delete — mapping still points at a deleted v1 member; manual reconciliation required")
	}
	if tombstoneCompanion {
		if err := tombstoneMapping(ctx, committeeMemberRecordSFIDKey(memberUID)); err != nil {
			log.With(errKey, err).ErrorContext(ctx, "failed to tombstone committee member record sfid mapping after v1 delete — manual reconciliation required")
		}
	}
	if err := tombstoneMapping(ctx, "committee_member.uid."+memberUID); err != nil {
		log.With(errKey, err).ErrorContext(ctx, "failed to tombstone committee member reverse mapping after v1 delete — create-path loop guard will skip legitimate re-sync until reconciled")
	}
}

// resolveOrgIDFromEventData extracts and resolves a v1 B2C account SFID from
// committee member event data. Returns empty string (no error) if no
// organization data is present or fields are all empty. A 15- or 18-char
// Salesforce ID-shaped organization.id is sent to v1 as OrganizationID only
// when it is a live salesforce.account row; any other organization.id value
// is ignored so sync can resolve from name/website or proceed without org.
// Within a context from withOrgResolutionMemo, the first successful result
// for the same organization fields is reused.
//
// A member is never dropped because of its organization. An org resolution
// error is returned (so the committee-events consumer retries it with a
// delayed NAK: failed org creates, including unresolved create conflicts,
// and database errors in the org searches) unless the context is the event's
// final delivery (withFinalCommitteeEventDelivery).
// On the final delivery the error is logged at WARN and "" is returned, so the
// member syncs to v1 without an OrganizationID. The OrganizationID field is
// omitempty on both the create and the update payload, so an update without
// one leaves the v1 member's existing account in place.
func resolveOrgIDFromEventData(ctx context.Context, data map[string]any) (string, error) {
	org, ok := data["organization"].(map[string]any)
	if !ok {
		return "", nil
	}
	orgID, _ := org["id"].(string)
	orgName, _ := org["name"].(string)
	orgWebsite, _ := org["website"].(string)
	memo, _ := ctx.Value(orgResolutionMemoKey{}).(*orgResolutionMemo)
	if memo == nil {
		return resolveOrgIDOrFallback(ctx, data, orgID, orgName, orgWebsite)
	}
	key := orgResolutionKey{id: orgID, name: orgName, website: orgWebsite}
	memo.mu.Lock()
	defer memo.mu.Unlock()
	if accountSFID, ok := memo.ids[key]; ok {
		return accountSFID, nil
	}
	accountSFID, err := resolveOrgIDOrFallback(ctx, data, orgID, orgName, orgWebsite)
	if err == nil {
		memo.ids[key] = accountSFID
	}
	return accountSFID, err
}

// Org resolution runs under its own deadline (orgResolutionContext), so a
// hung Organization Service POST (v1HTTPClient has no client timeout) or a
// slow v1 platform database cannot use up the handler's
// committeeEventsProcessingTimeout and leave no time for the member write
// that follows, which the final-delivery fallback still needs.
var (
	// orgResolutionTimeout caps one org resolution.
	orgResolutionTimeout = 25 * time.Second
	// orgResolutionReserve is the part of the caller's deadline org
	// resolution leaves for the member write after it.
	orgResolutionReserve = 30 * time.Second
)

// orgResolutionContext returns a child of ctx whose deadline is
// orgResolutionTimeout from now, or orgResolutionReserve before ctx's own
// deadline when that is sooner.
func orgResolutionContext(ctx context.Context) (context.Context, context.CancelFunc) {
	timeout := orgResolutionTimeout
	if deadline, ok := ctx.Deadline(); ok {
		timeout = min(timeout, max(time.Until(deadline)-orgResolutionReserve, 0))
	}
	return context.WithTimeout(ctx, timeout)
}

// resolveOrgIDOrFallback is resolveOrgID, under orgResolutionContext, with
// the final-delivery fallback described on resolveOrgIDFromEventData.
func resolveOrgIDOrFallback(ctx context.Context, data map[string]any, orgID, orgName, orgWebsite string) (string, error) {
	resolveCtx, cancel := orgResolutionContext(ctx)
	accountSFID, err := resolveOrgID(resolveCtx, orgID, orgName, orgWebsite)
	cancel()
	if err == nil || !isFinalCommitteeEventDelivery(ctx) {
		return accountSFID, err
	}
	policy, _ := ctx.Value(conflictOnlyOrgFallbackKey{}).(*conflictOnlyOrgFallback)
	if policy != nil && !errors.Is(err, errV1OrgCreateConflict) {
		return "", fmt.Errorf("%w: %w", errOrgResolutionFailed, err)
	}
	memberUID, _ := data["uid"].(string)
	committeeUID, _ := data["committee_uid"].(string)
	msg := "v1 organization could not be resolved on the final delivery; syncing committee member to v1 without an organization (set its account in v1 by hand)"
	switch {
	case errors.Is(err, errV1OrgCreateConflict):
		msg = "v1 organization create conflicts with an existing org that the website and name search did not find; syncing committee member to v1 without an organization (set its account in v1 by hand)"
	case errors.Is(err, errV1OrgSearchFailed):
		msg = "v1 organization search failed with a database error on the final delivery; syncing committee member to v1 without an organization (set its account in v1 by hand)"
	}
	logger.With(errKey, err,
		"member_uid", memberUID,
		"committee_uid", committeeUID,
		"organization_id", orgID,
		"organization_name", orgName,
		"organization_website", orgWebsite,
	).WarnContext(ctx, msg)
	if policy != nil {
		policy.used.Store(true)
	}
	return "", nil
}

// errOrgResolutionFailed wraps an org resolution error that
// withConflictOnlyOrgFallback kept from taking the final-delivery fallback.
var errOrgResolutionFailed = errors.New("v1 organization resolution failed")

type conflictOnlyOrgFallbackKey struct{}

// conflictOnlyOrgFallback records whether resolveOrgIDOrFallback took the
// final-delivery fallback under withConflictOnlyOrgFallback.
type conflictOnlyOrgFallback struct{ used atomic.Bool }

// Used reports whether a member was synced without its organization.
func (p *conflictOnlyOrgFallback) Used() bool { return p.used.Load() }

// withConflictOnlyOrgFallback narrows the final-delivery fallback for a
// caller that can be re-run (--sync-committee-members): only an unresolved
// create conflict (errV1OrgCreateConflict), which a retry would not resolve,
// syncs the member without an organization. Any other org error (a failed
// create, a search error, the org-resolution deadline) is returned wrapped in
// errOrgResolutionFailed so the member fails instead. The committee-events
// consumer never sets it, so its final delivery is unchanged.
func withConflictOnlyOrgFallback(ctx context.Context) (context.Context, *conflictOnlyOrgFallback) {
	policy := &conflictOnlyOrgFallback{}
	return context.WithValue(ctx, conflictOnlyOrgFallbackKey{}, policy), policy
}

type orgResolutionMemoKey struct{}

type orgResolutionKey struct{ id, name, website string }

type orgResolutionMemo struct {
	mu  sync.Mutex
	ids map[orgResolutionKey]string
}

// withOrgResolutionMemo returns a context in which resolveOrgIDFromEventData
// resolves each organization once. A sync operation resolves the same member
// organization several times (create payload, fingerprints, recovery PATCH),
// and a lookup that misses an org this operation just created through the
// Organization Service, because the org is not yet visible in the v1
// platform database, would create another one.
func withOrgResolutionMemo(ctx context.Context) context.Context {
	return context.WithValue(ctx, orgResolutionMemoKey{}, &orgResolutionMemo{ids: map[orgResolutionKey]string{}})
}

// preferB2BBackedAccount returns account's sfid, unless account is not
// B2B-backed (typically a sparse Organization Service "lf..." Prospect
// duplicate) and a B2B-backed account's website or primary domain matches
// account's own domain, or with none, the v2 website's domain
// (findB2BBackedAccountsByDomain): the first such account's sfid is returned
// instead. The account's own domain comes first so that a v2 website naming
// another company (a parent or a subsidiary) cannot move the member there
// while the named account has a B2B-backed twin. A database error in the
// search wraps errV1OrgSearchFailed.
func preferB2BBackedAccount(ctx context.Context, account *liveV1Account, orgName, orgWebsite string) (string, error) {
	if account.B2BBacked {
		return account.SFID, nil
	}
	log := logger.With("organization_id", account.SFID, "organization_name", orgName, "organization_website", orgWebsite)
	domains := []string{account.Domain}
	if v2Domain := normalizeDomain(orgWebsite); v2Domain != account.Domain {
		domains = append(domains, v2Domain)
	}
	for _, domain := range domains {
		if domain == "" {
			continue
		}
		b2bSFIDs, err := findB2BBackedAccountsByDomainFn(ctx, domain)
		if err != nil {
			return "", fmt.Errorf("%w: failed to search B2B-backed v1 account for domain %s: %w", errV1OrgSearchFailed, domain, err)
		}
		if len(b2bSFIDs) > 0 {
			log.With("domain", domain, "replacement_account_sfid", b2bSFIDs[0]).
				InfoContext(ctx, "v1 account has no B2B account; using the B2B-backed account with the same domain")
			return b2bSFIDs[0], nil
		}
	}
	log.DebugContext(ctx, "v1 account has no B2B account and none matches its domain; keeping it")
	return account.SFID, nil
}

func resolveOrgID(ctx context.Context, orgID, orgName, orgWebsite string) (string, error) {
	orgID = strings.TrimSpace(orgID)
	if orgID != "" && !sfid.IsValid(orgID) {
		logger.With("organization_id", orgID, "organization_name", orgName, "organization_website", orgWebsite).
			InfoContext(ctx, "ignoring non-SFID organization id on committee member, resolving from name/website")
		orgID = ""
	}
	if orgID != "" {
		account, err := lookupLiveV1B2CAccountSFIDFn(ctx, orgID)
		if err != nil {
			return "", fmt.Errorf("%w: failed to look up v1 account %s: %w", errV1OrgSearchFailed, orgID, err)
		}
		if account != nil {
			return preferB2BBackedAccount(ctx, account, orgName, orgWebsite)
		}
		logger.With("organization_id", orgID, "organization_name", orgName, "organization_website", orgWebsite).
			InfoContext(ctx, "organization id is not a live v1 account, resolving from name/website")
	}
	return resolveV1OrgID(ctx, orgName, orgWebsite)
}

// projectIndexerEventHandler handles lfx.project.{created,updated,deleted} events
// published by the indexer service after successful OpenSearch writes.
//
// Mirrors committeeIndexerEventHandler for the project object type:
//   - created: if no reverse mapping exists yet, create the corresponding v1 project
//     record and persist project.sfid.<sfid> ↔ project.uid.<v2uid> mappings.
//   - updated: patch the mapped v1 project.
//   - deleted: delete the mapped v1 project and tombstone both mappings.
//
// The v1↔v2 write loop is closed on two axes:
//
//   - v2-originated UPDATE WAL echo: shouldSkipSync (handlers.go)
//     catches the v1 PATCH we just issued when the WAL re-emits it —
//     lastmodifiedbyid matches our service's Auth0 client ID and
//     handleProjectUpdate returns early.
//
//   - v1-originated UPDATE indexer echo, v1-originated DELETE indexer
//     echo, and v2-originated DELETE WAL echo (which bypasses
//     shouldSkipSync on the handleKVPut soft-delete branch): pending
//     operation markers under the "pending.*" namespace in v1-mappings
//     (see pending_markers.go). The v1→v2 handler writes a marker
//     before its v2 API call; syncProjectUpdateToV1 /
//     syncProjectDeleteToV1 consume it before the v1 API call. In the
//     opposite direction, syncProjectDeleteToV1 writes a marker keyed
//     by v1 SFID before its v1 DELETE; handleProjectDelete consumes it
//     BEFORE mapping lookup so a tombstone that races the WAL echo
//     does not leak the marker.
//
// The create path additionally uses the presence of a non-tombstoned
// reverse mapping as a v1-origination signal to skip the write
// entirely.
//
// This handler covers the ProjectBase fields only. Settings-only fields
// (mission_statement, announcement_date, executive_director, program_manager,
// opportunity_owner) live on a separate lfx.project_settings.{created,updated}
// indexer subject and are intentionally out of scope for this change — the v1 side
// will show empty settings fields until a follow-up subscribes to that subject.
func projectIndexerEventHandler(msg *nats.Msg) {
	ctx := context.Background()

	var event indexingEvent
	if err := json.Unmarshal(msg.Data, &event); err != nil {
		logger.With(errKey, err, "subject", msg.Subject).ErrorContext(ctx, "failed to unmarshal project indexing event")
		return
	}
	// ids become KV keys; reject malformed ones before any lookup (lfx-self-serve-ops#1933).
	if rejectIndexingEventIDs(ctx, msg.Subject, event, nil) {
		return
	}

	logger.With(
		"subject", msg.Subject,
		"object_id", event.ObjectID,
		"action", event.Action,
	).InfoContext(ctx, "received project indexing event")

	var body indexingEventBody
	if len(event.Body) > 0 {
		if err := json.Unmarshal(event.Body, &body); err != nil {
			logger.With(errKey, err, "project_uid", event.ObjectID).
				ErrorContext(ctx, "failed to unmarshal project event body, skipping")
			return
		}
	}
	if rejectIndexingEventIDs(ctx, msg.Subject, event, body.Data, "parent_uid", "legal_parent_uid") {
		return
	}

	switch event.Action {
	case "created":
		syncProjectCreateToV1(ctx, event.ObjectID, body.Data)

	case "updated":
		projectSFID, err := lookupV1ProjectSFIDForEvent(ctx, event.ObjectID)
		if err != nil {
			// lookupV1ProjectSFIDForEvent already logged at the appropriate
			// severity (WARN for genuine miss / tombstoned, ERROR for transient
			// KV failures — those need ops attention because core NATS cannot
			// redeliver this event).
			return
		}
		logger.With("project_uid", event.ObjectID, "project_sfid", projectSFID).
			InfoContext(ctx, "project updated in v2 — syncing to v1")
		syncProjectUpdateToV1(ctx, event.ObjectID, projectSFID, body.Data)

	case "deleted":
		// Suppress the indexer echo of our own v1→v2 DELETE at the
		// EARLIEST point in the dispatch — before the reverse-mapping
		// lookup. handleProjectDelete tombstones project.uid.<uid>
		// AFTER the v2 API call succeeds; if that tombstone lands
		// before the indexer event arrives here,
		// lookupV1ProjectSFIDForEvent returns a "mapping tombstoned"
		// error and the branch returns without ever calling
		// syncProjectDeleteToV1 — leaking the marker forever
		// (PR #170 review). Consuming at the dispatch top converges
		// every tombstone-vs-echo race outcome to a consumed marker.
		if consumePendingMarker(ctx, markerV1ToV2, markerOpDelete, markerResourceProject, event.ObjectID) {
			logger.With("project_uid", event.ObjectID).
				InfoContext(ctx, "skipping indexer echo of v1-originated project delete (fresh v1_to_v2 pending marker); mappings already tombstoned by v1→v2 handler")
			return
		}

		projectSFID, err := lookupV1ProjectSFIDForEvent(ctx, event.ObjectID)
		if err != nil {
			return
		}
		logger.With("project_uid", event.ObjectID, "project_sfid", projectSFID).
			InfoContext(ctx, "project deleted in v2 — syncing deletion to v1")
		syncProjectDeleteToV1(ctx, event.ObjectID, projectSFID)

	default:
		logger.With("action", event.Action, "subject", msg.Subject).
			WarnContext(ctx, "unknown action in project indexing event, skipping")
	}
}

// syncProjectCreateToV1 ensures a v2-created project exists in v1.
// If a non-tombstoned reverse mapping already exists the project originated in v1
// (or was already synced) — skip to avoid a duplicate v1 write / loop.
//
// The loop-guard read uses getMappingEntryWithRetry (handlers.go) so a
// concurrent v1→v2 handler that is about to write the mapping — see
// handlers_projects.go, which writes project.uid.<v2uid> only after the v2
// create returns — has a short window to complete before we treat the miss as
// final. Without the retry, races between the v2 project-service's synchronous
// indexer publish and the v1→v2 handler's mapping write can produce duplicate
// v1 records on the v1→v2→v1 round-trip.
//
// The read distinguishes four outcomes:
//   - mapping present and non-tombstoned → skip (v1-originated or already synced)
//   - mapping tombstoned → proceed with create (previously deleted)
//   - mapping absent (ErrKeyNotFound after retries) → proceed with create
//   - transient KV failure → skip and log at ERROR level rather than risk
//     creating a duplicate v1 record when the mapping actually exists but is
//     temporarily unreadable. Core NATS has no NAK for this indexer subject,
//     so ops must replay the event manually if this happens.
func syncProjectCreateToV1(ctx context.Context, projectUID string, data map[string]any) {
	log := logger.With("project_uid", projectUID)

	reverseKey := "project.uid." + projectUID
	entry, err := getMappingEntryWithRetry(ctx, reverseKey)
	switch {
	case err == nil:
		if !isTombstonedMapping(entry.Value) {
			log.DebugContext(ctx, "project originated from v1 or already synced — skipping reverse sync")
			return
		}
		// Tombstoned — proceed with create.
	case errors.Is(err, ErrKeyNotFound):
		// Genuine miss even after bounded retry — proceed with create.
	default:
		log.With(errKey, err).
			ErrorContext(ctx, "transient KV failure reading project reverse mapping — skipping create to avoid duplicate v1 write; manual replay may be required")
		return
	}

	payload, err := mapV2DataToV1ProjectCreatePayload(ctx, data)
	if err != nil {
		log.With(errKey, err).ErrorContext(ctx, "failed to map v2 project data to v1 create payload, skipping")
		return
	}

	log.With("payload_name", payload.Name, "payload_slug", payload.Slug, "payload_parent", payload.Parent).
		InfoContext(ctx, "creating project in v1")

	result, err := createV1Project(ctx, *payload)
	if err != nil {
		log.With(errKey, err).ErrorContext(ctx, "failed to create project in v1")
		return
	}

	projectSFID := result.ID
	if projectSFID == "" {
		log.WarnContext(ctx, "v1 project create returned empty ID, not persisting mapping")
		return
	}

	// Store forward mapping (v1 SFID → v2 UID) and reverse mapping (v2 UID → v1 SFID).
	// Same key format as the v1→v2 direction (handlers_projects.go) so lookups
	// (including the lfx.lookup_v1_mapping NATS request/reply) resolve either
	// direction regardless of origin.
	//
	// Both writes use putMappingWithRetry (handlers.go): the v1 record already
	// exists, and losing either mapping is a durable inconsistency because core
	// NATS will not redeliver this create event.
	//
	// The reverse mapping is the more critical of the two: it doubles as the
	// create-path loop guard and drives the SFID lookup for subsequent
	// update/delete events. Losing it means a replay would create a duplicate v1
	// record and any future v2 update / delete would be silently dropped. Its
	// failure is escalated to ERROR with the SFID + UID so ops can reconcile
	// manually (write the mapping directly or delete the stray v1 record).
	if err := putMappingWithRetry(ctx, "project.sfid."+projectSFID, []byte(projectUID)); err != nil {
		if errors.Is(err, errPutRaceAbortedByTombstone) {
			log.With(errKey, err, "project_sfid", projectSFID).
				InfoContext(ctx, "project forward mapping write aborted — delete raced with create; v1 record already deleted, mapping tombstoned, final state consistent")
		} else {
			log.With(errKey, err, "project_sfid", projectSFID).
				ErrorContext(ctx, "failed to store project forward mapping after v1 create — lookup_v1_mapping may return stale results until reconciled")
		}
	}
	if err := putMappingWithRetry(ctx, reverseKey, []byte(projectSFID)); err != nil {
		if errors.Is(err, errPutRaceAbortedByTombstone) {
			log.With(errKey, err, "project_sfid", projectSFID).
				InfoContext(ctx, "project reverse mapping write aborted — delete raced with create; v1 record already deleted, mapping tombstoned, final state consistent")
		} else {
			log.With(errKey, err, "project_sfid", projectSFID).
				ErrorContext(ctx, "failed to store project reverse mapping after v1 create — v1 record is orphaned; future update/delete events will be dropped and a replay will duplicate; manual reconciliation required (write mapping or delete v1 record)")
		}
	}
	// The project-service publishes its settings event concurrently with the
	// base create event. That settings event may arrive before the reverse
	// mapping or the v1 project exists and get dropped by the core-NATS
	// subscriber. Fetch current settings here, after the v1 create/mappings,
	// so an initial Formation Lead is not lost to this ordering race.
	if cfg.V2ToV1ProjectStaffSyncEnabled {
		if err := syncInitialFormationLeadToV1(ctx, projectUID, projectSFID); err != nil {
			log.With(errKey, err, "project_sfid", projectSFID).
				ErrorContext(ctx, "initial Formation Lead sync failed after project create; manual reconciliation required")
		}
	}

	log.With("project_sfid", projectSFID).InfoContext(ctx, "successfully created project in v1 from indexer event")
}

var (
	fetchInitialFormationSettings = fetchProjectSettings
	patchInitialFormationLead     = patchV1ProjectFields
)

func syncInitialFormationLeadToV1(ctx context.Context, projectUID, sfid string) error {
	ctx, cancel := context.WithTimeout(ctx, v1ProjectStaffSyncTimeout)
	defer cancel()
	unlock := lockFormationLeadProject(projectUID)
	defer unlock()
	settings, _, err := fetchInitialFormationSettings(ctx, projectUID)
	if err != nil {
		if markErr := retainUncertainFormationLeadWrite(ctx, projectUID, sfid, 0); markErr != nil {
			return fmt.Errorf("reading initial v2 Formation Lead failed (%v), and retaining repair obligation: %w", err, markErr)
		}
		return fmt.Errorf("reading v2 settings after v1 project create: %w", err)
	}
	if settings == nil || formationLeadsEqual(settings.FormationLead, nil) {
		return nil
	}
	lead := settings.FormationLead
	fields := map[string]string{
		"formation_lead_name":   stringPtrToString(lead.Name),
		"formation_lead_email":  stringPtrToString(lead.Email),
		"formation_lead_avatar": stringPtrToString(lead.Avatar),
	}
	if markErr := retainUncertainFormationLeadWrite(ctx, projectUID, sfid, 0); markErr != nil {
		return fmt.Errorf("retaining initial Formation Lead obligation before PATCH: %w", markErr)
	}
	writeID := recentV1StaffWrites.record(sfid, fields, 0, staffWriteNow())
	payload := map[string]any{"FormationLead": struct {
		Name   string `json:"Name"`
		Email  string `json:"Email"`
		Avatar string `json:"Avatar"`
	}{fields["formation_lead_name"], fields["formation_lead_email"], fields["formation_lead_avatar"]}}
	if err := patchInitialFormationLead(ctx, sfid, payload); err != nil {
		var statusErr *v1ProjectStaffStatusError
		if errors.Is(err, errV1ProjectNotFound) || errors.As(err, &statusErr) && statusErr.status < 500 {
			recentV1StaffWrites.discard(writeID)
		} else if markErr := retainUncertainFormationLeadWrite(ctx, projectUID, sfid, 0); markErr != nil {
			return fmt.Errorf("initial Formation Lead PATCH failed (%v), and retaining repair obligation: %w", err, markErr)
		}
		return fmt.Errorf("patching initial Formation Lead in v1: %w", err)
	}
	recentV1StaffWrites.confirm(writeID)
	return nil
}

// syncProjectUpdateToV1 patches a v1 project to match the v2 state.
func syncProjectUpdateToV1(ctx context.Context, projectUID, projectSFID string, data map[string]any) {
	log := logger.With("project_uid", projectUID, "project_sfid", projectSFID)

	// Suppress the indexer echo of our own v1→v2 UPDATE. handleProjectUpdate
	// writes this marker before it calls the v2 project-service PATCH; the
	// v2 side then publishes an indexer event that routes here.
	// Without this check we PATCH v1 back with the same values we just
	// received from it, overwriting v1 lastmodifiedbyid with the sync-helper's
	// own client id and destroying the provenance of the human who made the
	// original v1 change. See linuxfoundation/lfx-self-serve#2007.
	if consumePendingMarker(ctx, markerV1ToV2, markerOpUpdate, markerResourceProject, projectUID) {
		log.InfoContext(ctx, "skipping indexer echo of v1-originated project update (fresh v1_to_v2 pending marker)")
		return
	}

	payload, err := mapV2DataToV1ProjectUpdatePayload(ctx, data)
	if err != nil {
		log.With(errKey, err).ErrorContext(ctx, "failed to map v2 project data to v1 update payload, skipping")
		return
	}

	// NB: no v2_to_v1 update marker is written here. The WAL echo of
	// this PATCH is caught by shouldSkipSync (handlers.go) via
	// lastmodifiedbyid — the v1 project-service records
	// <our-client>@clients on the row, which handleKVPut skips at the
	// update-branch shouldSkipSync check before dispatching to
	// handleProjectUpdate. Only the delete path needs a symmetric marker
	// because handleKVPut's soft-delete branch bypasses shouldSkipSync.

	if err := updateV1Project(ctx, projectSFID, *payload); err != nil {
		log.With(errKey, err).ErrorContext(ctx, "failed to update project in v1")
		return
	}

	log.InfoContext(ctx, "successfully updated project in v1 from indexer event")
}

// syncProjectDeleteToV1 deletes a v1 project that was deleted in v2.
//
// The v1_to_v2.delete marker is consumed by the dispatcher
// (projectIndexerEventHandler case "deleted") BEFORE reaching this
// function, so any v1-originated echo is short-circuited there. See
// the dispatcher for why the consume cannot live here.
func syncProjectDeleteToV1(ctx context.Context, projectUID, projectSFID string) {
	log := logger.With("project_uid", projectUID, "project_sfid", projectSFID)

	// Record that we're about to delete the v1 project so the resulting
	// WAL soft-delete event (which will fan out to handleProjectDelete
	// via handleResourceDelete) can identify itself as our own
	// round-trip echo. handleKVPut's shouldSkipSync check is bypassed
	// on the soft-delete branch, so this marker is the only mechanism
	// that closes the loop for v2-originated deletes.
	//
	// Keyed by v1 SFID (not v2 UID) so handleProjectDelete can consume
	// the marker BEFORE mapping lookup. The mapping tombstones written
	// below can complete before the WAL echo arrives, in which case
	// handleProjectDelete would otherwise bail at the tombstoned-mapping
	// check without ever reaching the marker consume — and the marker
	// would leak forever with no consumer to clean it up.
	writePendingMarker(ctx, markerV2ToV1, markerOpDelete, markerResourceProject, projectSFID)

	if err := deleteV1Project(ctx, projectSFID); err != nil {
		// v1 DELETE failed. Roll back the marker so an unrelated
		// v1-originated WAL soft-delete for the same SFID within the
		// freshness window is not silenced by handleProjectDelete. The
		// tombstones below are skipped by the early return, so the
		// mapping stays live and a legitimate v1-originated delete
		// must still be able to drive the v2 DELETE.
		deletePendingMarker(ctx, markerV2ToV1, markerOpDelete, markerResourceProject, projectSFID)
		log.With(errKey, err).ErrorContext(ctx, "failed to delete project in v1")
		return
	}

	// Tombstones use putMappingWithRetry via tombstoneMapping. Terminal failure
	// leaves the mapping live and is escalated to ERROR so ops can reconcile —
	// see the equivalent block in syncCommitteeDeleteToV1 for the failure mode.
	if err := tombstoneMapping(ctx, "project.sfid."+projectSFID); err != nil {
		log.With(errKey, err).ErrorContext(ctx, "failed to tombstone project forward mapping after v1 delete — mapping still points at a deleted v1 project; manual reconciliation required")
	}
	if err := tombstoneMapping(ctx, "project.uid."+projectUID); err != nil {
		log.With(errKey, err).ErrorContext(ctx, "failed to tombstone project reverse mapping after v1 delete — create-path loop guard will skip legitimate re-sync until reconciled")
	}
	if err := tombstoneFormationLeadReconcile(ctx, projectUID); err != nil {
		log.With(errKey, err).ErrorContext(ctx, "failed to tombstone Formation Lead repair marker after project deletion")
	}

	log.InfoContext(ctx, "successfully deleted project in v1 from indexer event")
}

// mapV2DataToV1ProjectCreatePayload converts a v2 project.created event body's
// data map into a v1 project-service create payload.
//
// The data map holds the JSON encoding of a lfx-v2-project-service ProjectBase
// (see internal/domain/models/project.go). Field names here match that JSON
// contract (snake_case). The mapping is deliberately the inverse of
// mapV1DataToProjectCreatePayload in handlers_projects.go.
//
// Parent resolution: v2 parent_uid → v1 Parent SFID via project.uid.<v2uid>
// mapping. If the parent UID is present but has no mapping, we return an error
// so the caller logs and skips (matches the committee sync behavior; there is
// no NAK on core NATS to retry).
func mapV2DataToV1ProjectCreatePayload(ctx context.Context, data map[string]any) (*projectServiceProjectCreate, error) {
	name, _ := data["name"].(string)
	if strings.TrimSpace(name) == "" {
		return nil, fmt.Errorf("missing required v2 field: name")
	}

	payload := &projectServiceProjectCreate{
		Name: name,
		// ProjectType is required by v1; default to "Project". v2's is_foundation
		// flag can override for foundation-level records ("Project Group" is the
		// v1 value observed in SFDC for foundations).
		ProjectType: "Project",
	}
	if isFoundation, ok := data["is_foundation"].(bool); ok && isFoundation {
		payload.ProjectType = "Project Group"
	}

	if slug, ok := data["slug"].(string); ok && slug != "" {
		payload.Slug = slug
	}
	if desc, ok := data["description"].(string); ok && desc != "" {
		payload.Description = desc
	}
	if stage, ok := data["stage"].(string); ok && stage != "" {
		payload.Status = stage
	}
	if category, ok := data["category"].(string); ok && category != "" {
		payload.Category = category
	}
	if legalEntityType, ok := data["legal_entity_type"].(string); ok && legalEntityType != "" {
		payload.EntityType = legalEntityType
	}
	if legalEntityName, ok := data["legal_entity_name"].(string); ok && legalEntityName != "" {
		payload.EntityName = legalEntityName
	}
	if funding, ok := data["funding"].(string); ok && funding != "" {
		payload.Funding = funding
	}
	if fundingModels, ok := extractStringSlice(data["funding_model"]); ok {
		payload.Model = fundingModels
	}
	if industry := v2ProjectClassifications(data, "industry"); industry != nil {
		payload.Industry = *industry
	}
	if technology := v2ProjectClassifications(data, "technology"); technology != nil {
		payload.Technology = *technology
	}
	if activity := v2ProjectClassifications(data, "technical_activity_type"); activity != nil {
		payload.TechActivityType = *activity
	}
	if charterURL, ok := data["charter_url"].(string); ok && charterURL != "" {
		payload.CharterURL = charterURL
	}
	if autojoin, ok := data["autojoin_enabled"].(bool); ok {
		val := autojoin
		payload.AutoJoinEnabled = &val
	}
	if formationDate, ok := data["formation_date"].(string); ok && formationDate != "" {
		payload.StartDate = extractDateOnly(formationDate)
	}
	if logoURL, ok := data["logo_url"].(string); ok && logoURL != "" {
		payload.ProjectLogo = logoURL
	}
	if repoURL, ok := data["repository_url"].(string); ok && repoURL != "" {
		payload.RepositoryURL = repoURL
	}
	if websiteURL, ok := data["website_url"].(string); ok && websiteURL != "" {
		payload.Website = websiteURL
	}
	if dissolutionDate, ok := data["entity_dissolution_date"].(string); ok && dissolutionDate != "" {
		payload.ProjectEntityDissolutionDate = extractDateOnly(dissolutionDate)
	}
	if formationDocURL, ok := data["entity_formation_document_url"].(string); ok && formationDocURL != "" {
		payload.ProjectEntityFormationDocument = formationDocURL
	}

	// Parent SFID resolution: v2 parent_uid → v1 Parent (project SFID).
	if parentUID, ok := data["parent_uid"].(string); ok && strings.TrimSpace(parentUID) != "" {
		parentUID = strings.TrimSpace(parentUID)
		parentSFID, err := resolveV1ProjectSFIDFromUID(ctx, parentUID)
		if err != nil {
			return nil, fmt.Errorf("could not resolve v1 project SFID for parent_uid %s: %w", parentUID, err)
		}
		payload.Parent = parentSFID
	}

	// Legal parent SFID resolution: v2 legal_parent_uid → v1 LegalParentID.
	if legalParentUID, ok := data["legal_parent_uid"].(string); ok && strings.TrimSpace(legalParentUID) != "" {
		legalParentUID = strings.TrimSpace(legalParentUID)
		legalParentSFID, err := resolveV1ProjectSFIDFromUID(ctx, legalParentUID)
		if err != nil {
			return nil, fmt.Errorf("could not resolve v1 project SFID for legal_parent_uid %s: %w", legalParentUID, err)
		}
		payload.LegalParentID = legalParentSFID
	}

	return payload, nil
}

// mapV2DataToV1ProjectUpdatePayload converts a v2 project.updated event body's
// data map into a v1 project-service update payload. Absent fields are omitted;
// explicitly empty strings and arrays are sent so v1 can clear them.
func mapV2DataToV1ProjectUpdatePayload(ctx context.Context, data map[string]any) (*projectServiceProjectUpdate, error) {
	payload := &projectServiceProjectUpdate{}

	if name, ok := data["name"].(string); ok && name != "" {
		payload.Name = &name
	}
	// is_foundation may switch on/off across updates (rare but possible when a
	// project graduates or is reclassified); mirror the create-path mapping so
	// v1 ProjectType tracks the v2 flag rather than silently drifting.
	if isFoundation, ok := data["is_foundation"].(bool); ok {
		if isFoundation {
			projectType := "Project Group"
			payload.ProjectType = &projectType
		} else {
			projectType := "Project"
			payload.ProjectType = &projectType
		}
	}
	if slug, ok := data["slug"].(string); ok && slug != "" {
		payload.Slug = &slug
	}
	if desc, ok := data["description"].(string); ok {
		payload.Description = &desc
	}
	if stage, ok := data["stage"].(string); ok {
		payload.Status = &stage
	}
	if category, ok := data["category"].(string); ok {
		payload.Category = &category
	}
	if legalEntityType, ok := data["legal_entity_type"].(string); ok {
		payload.EntityType = &legalEntityType
	}
	if legalEntityName, ok := data["legal_entity_name"].(string); ok {
		payload.EntityName = &legalEntityName
	}
	if funding, ok := data["funding"].(string); ok {
		payload.Funding = &funding
	}
	if fundingModels, ok := extractStringSlice(data["funding_model"]); ok {
		payload.Model = &fundingModels
	} else if models, present := data["funding_model"]; present {
		// A nil model (from the v2 ProjectBase) or an empty array clears
		// the list. Do not clear on a malformed, non-empty array.
		switch values := models.(type) {
		case nil:
			empty := []string{}
			payload.Model = &empty
		case []any:
			if len(values) == 0 {
				empty := []string{}
				payload.Model = &empty
			}
		case []string:
			if len(values) == 0 {
				empty := []string{}
				payload.Model = &empty
			}
		}
	}
	payload.Industry = v1ProjectPatchClassifications(data, "industry")
	payload.Technology = v1ProjectPatchClassifications(data, "technology")
	payload.TechActivityType = v1ProjectPatchClassifications(data, "technical_activity_type")
	if charterURL, ok := data["charter_url"].(string); ok {
		payload.CharterURL = &charterURL
	}
	if autojoin, ok := data["autojoin_enabled"].(bool); ok {
		val := autojoin
		payload.AutoJoinEnabled = &val
	}
	if formationDate, ok := data["formation_date"].(string); ok {
		date := extractDateOnly(formationDate)
		payload.StartDate = &date
	} else if date, present := data["formation_date"]; present && date == nil {
		payload.StartDate = new(string)
	}
	if logoURL, ok := data["logo_url"].(string); ok {
		payload.ProjectLogo = &logoURL
	}
	if repoURL, ok := data["repository_url"].(string); ok {
		payload.RepositoryURL = &repoURL
	}
	if websiteURL, ok := data["website_url"].(string); ok {
		payload.Website = &websiteURL
	}
	if dissolutionDate, ok := data["entity_dissolution_date"].(string); ok {
		date := extractDateOnly(dissolutionDate)
		payload.ProjectEntityDissolutionDate = &date
	} else if date, present := data["entity_dissolution_date"]; present && date == nil {
		payload.ProjectEntityDissolutionDate = new(string)
	}
	if formationDocURL, ok := data["entity_formation_document_url"].(string); ok {
		payload.ProjectEntityFormationDocument = &formationDocURL
	}

	if parentUID, ok := data["parent_uid"].(string); ok && strings.TrimSpace(parentUID) != "" {
		parentUID = strings.TrimSpace(parentUID)
		parentSFID, err := resolveV1ProjectSFIDFromUID(ctx, parentUID)
		if err != nil {
			return nil, fmt.Errorf("could not resolve v1 project SFID for parent_uid %s: %w", parentUID, err)
		}
		payload.Parent = &parentSFID
	} else if _, ok := data["parent_uid"].(string); ok {
		payload.Parent = new(string)
	}

	if legalParentUID, ok := data["legal_parent_uid"].(string); ok && strings.TrimSpace(legalParentUID) != "" {
		legalParentUID = strings.TrimSpace(legalParentUID)
		legalParentSFID, err := resolveV1ProjectSFIDFromUID(ctx, legalParentUID)
		if err != nil {
			return nil, fmt.Errorf("could not resolve v1 project SFID for legal_parent_uid %s: %w", legalParentUID, err)
		}
		payload.LegalParentID = &legalParentSFID
	} else if _, ok := data["legal_parent_uid"].(string); ok {
		payload.LegalParentID = new(string)
	}

	return payload, nil
}

// resolveV1ProjectSFIDFromUID looks up a v2 project UID in mappingsKV and returns
// its v1 SFID. Returns an error when the key is missing or tombstoned. The
// underlying KV error is wrapped with %w so callers can use errors.Is against
// ErrKeyNotFound to distinguish genuine misses from transient failures.
//
// The Get is done through getMappingEntryWithRetry (handlers.go) so the same
// bounded backoff protects parent / legal-parent SFID lookups here as
// lookupV1ProjectSFIDForEvent uses for the event's own SFID — a parent project
// whose mapping was written by handlers_projects.go moments before the child's
// indexer event arrives has a short window to become visible before the child
// sync is treated as un-lookable.
func resolveV1ProjectSFIDFromUID(ctx context.Context, projectUID string) (string, error) {
	entry, err := getMappingEntryWithRetry(ctx, "project.uid."+projectUID)
	if err != nil {
		return "", fmt.Errorf("mapping lookup failed: %w", err)
	}
	if isTombstonedMapping(entry.Value) {
		return "", fmt.Errorf("mapping is tombstoned")
	}
	sfid := strings.TrimSpace(string(entry.Value))
	if sfid == "" {
		return "", fmt.Errorf("mapping value is empty")
	}
	return sfid, nil
}

// lookupV1ProjectSFIDForEvent resolves the v1 project SFID for a v2 project UID
// carried by an indexer update or delete event. Returns a non-nil error whenever
// the caller must skip the event; the function itself logs at the appropriate
// severity so the caller does not have to interpret the outcome:
//
//   - genuine miss (mapping never existed or has been tombstoned) → WARN log,
//     nil sfid, non-nil err. Expected when the v2 project was never round-tripped
//     to v1 (e.g., a v2-native creation whose earlier create event was itself
//     dropped) or when the project has been deleted end-to-end.
//   - transient KV failure → ERROR log, nil sfid, non-nil err. Ops must notice
//     because core NATS carries these indexer subjects and cannot NAK/redeliver.
//   - happy path → nil err, the resolved SFID.
//
// The Get is done through getMappingEntryWithRetry (handlers.go) so that
// dispatch-order races across the lfx.project.{created,updated,deleted}
// subscriptions are absorbed: a fast update or delete goroutine can land here
// before the create goroutine's mapping write completes, and the bounded retry
// gives that write a short window to appear before the event is treated as
// un-lookable.
func lookupV1ProjectSFIDForEvent(ctx context.Context, projectUID string) (string, error) {
	entry, err := getMappingEntryWithRetry(ctx, "project.uid."+projectUID)
	switch {
	case err == nil:
		if isTombstonedMapping(entry.Value) {
			logger.With("project_uid", projectUID).
				WarnContext(ctx, "v1 project SFID mapping is tombstoned, skipping event")
			return "", fmt.Errorf("mapping tombstoned for %s", projectUID)
		}
		sfid := strings.TrimSpace(string(entry.Value))
		if sfid == "" {
			logger.With("project_uid", projectUID).
				WarnContext(ctx, "v1 project SFID mapping is empty, skipping event")
			return "", fmt.Errorf("mapping empty for %s", projectUID)
		}
		return sfid, nil
	case errors.Is(err, ErrKeyNotFound):
		logger.With("project_uid", projectUID).
			WarnContext(ctx, "no v1 project SFID mapping found for event even after bounded retry, skipping")
		return "", err
	default:
		logger.With(errKey, err, "project_uid", projectUID).
			ErrorContext(ctx, "transient KV failure reading project SFID mapping — event dropped; manual replay may be required")
		return "", err
	}
}

// extractStringSlice normalizes a JSON-decoded value that may be represented as
// either []any (from encoding/json) or []string (from a strongly typed source)
// into []string. Returns ok=false when v is nil or of an unsupported shape.
func extractStringSlice(v any) ([]string, bool) {
	switch typed := v.(type) {
	case nil:
		return nil, false
	case []string:
		if len(typed) == 0 {
			return nil, false
		}
		return typed, true
	case []any:
		if len(typed) == 0 {
			return nil, false
		}
		out := make([]string, 0, len(typed))
		for _, item := range typed {
			if s, ok := item.(string); ok {
				out = append(out, s)
			}
		}
		if len(out) == 0 {
			return nil, false
		}
		return out, true
	default:
		return nil, false
	}
}

// splitTwoParts splits an "a:b" string into its two parts.
func splitTwoParts(s string) (string, string, bool) {
	for i := 0; i < len(s); i++ {
		if s[i] == ':' {
			return s[:i], s[i+1:], true
		}
	}
	return "", "", false
}

// splitThreeParts splits an "a:b:c" string into its three parts.
func splitThreeParts(s string) (string, string, string, bool) {
	first := -1
	for i := 0; i < len(s); i++ {
		if s[i] == ':' {
			if first == -1 {
				first = i
			} else {
				return s[:first], s[first+1 : i], s[i+1:], true
			}
		}
	}
	return "", "", "", false
}

// parseCommitteeMemberReverseMapping parses a "committee_member.uid.<v2-member-uid>"
// reverse-mapping value into its constituent SFIDs.
//
// The value is always three colon-separated fields — projectSFID:committeeSFID:X —
// deliberately kept at the same field count as before LFXV2-2673 so a rolling deploy
// never has an old pod (still running this exact splitThreeParts-based parser) misparse
// a value written by a new pod, or vice versa. Only the meaning of X has changed over
// time:
//   - projectSFID:committeeSFID:recordSFID  (pre-fix; X is the platform-community__c
//     record sfid, a UUID; this is the poisoned form that made v1 deletes 404. The
//     delete path now resolves the contact SFID from the v1 record instead, see
//     resolveCommitteeMemberV1Target; lfx-self-serve-ops#2153)
//   - projectSFID:committeeSFID:contactSFID (post-fix; X is contact_name__c, the v1 API
//     "MemberID" that DELETE/PATCH .../committees/{c}/members/{MemberID} matches on)
//
// The two forms are disambiguated by isUUID(X): a UUID third field is treated as
// recordSFID (contactSFID unknown); anything else must be a valid contact SFID (checked
// with sfid.IsValid) or the value is rejected as malformed. recordSFID needed for the
// forward-mapping tombstone on delete is instead looked up from the separate
// "committee_member.record_sfid.<uid>" key (see resolveCommitteeMemberRecordSFID) — kept
// out of this value entirely for the same rollout-compatibility reason.
//
// recordSFID and/or contactSFID may come back empty when unknown; ok is false when the
// value cannot be parsed into exactly three colon-separated fields, or when the third
// field is neither a UUID nor a valid SFID — e.g. a legacy 4-field
// "recordSFID:contactSFID" value whose extra colon splitThreeParts folds into the third
// field, which must not be misclassified as a usable contact SFID.
func parseCommitteeMemberReverseMapping(s string) (projectSFID, committeeSFID, recordSFID, contactSFID string, ok bool) {
	projectSFID, committeeSFID, third, ok := splitThreeParts(s)
	if !ok {
		return "", "", "", "", false
	}
	if isUUID(third) {
		return projectSFID, committeeSFID, third, "", true
	}
	if !sfid.IsValid(third) {
		return "", "", "", "", false
	}
	return projectSFID, committeeSFID, "", third, true
}

// committeeMemberRecordSFIDKey returns the mapping key that stores the
// platform-community__c record sfid for a v2 committee member UID. Kept as a
// separate key (rather than a fourth field on the reverse mapping) so the reverse
// mapping's wire format never changes field count — see parseCommitteeMemberReverseMapping.
func committeeMemberRecordSFIDKey(memberUID string) string {
	return "committee_member.record_sfid." + memberUID
}

// resolveCommitteeMemberRecordSFID looks up the platform-community__c record sfid for
// a v2 committee member UID from its auxiliary mapping key. Returns "" if the key is
// absent after bounded retries, tombstoned, or unreadable — all treated as
// "unknown", since this value is only used to tombstone the forward mapping as a
// best effort on delete. Retry absorbs a concurrent companion-key write; a
// terminal store failure is logged at ERROR so skipped cleanup is visible.
func resolveCommitteeMemberRecordSFID(ctx context.Context, memberUID string) string {
	entry, err := getMappingEntryWithRetry(ctx, committeeMemberRecordSFIDKey(memberUID))
	if err != nil && !errors.Is(err, ErrKeyNotFound) {
		logger.With(errKey, err, "member_uid", memberUID).
			ErrorContext(ctx, "failed to resolve committee member record SFID after bounded retry — forward mapping cleanup may be skipped")
	}
	if err != nil || isTombstonedMapping(entry.Value) {
		return ""
	}
	return string(entry.Value)
}

// mapV2CategoryToV1 converts a v2 committee category to the equivalent v1 API value.
// v1 uses a combined "Technical Oversight Committee/Technical Advisory Committee" for both
// separate v2 values. All other v2 values match v1 directly.
// Returns "Other" as a fallback for unrecognized values.
func mapV2CategoryToV1(category string) string {
	switch category {
	case "Technical Oversight Committee", "Technical Advisory Committee":
		return "Technical Oversight Committee/Technical Advisory Committee"
	case "Ambassador", "Board", "Code of Conduct", "Committers", "Expert Group",
		"Finance Committee", "Government Advisory Council", "Legal Committee", "Maintainers",
		"Marketing Committee/Sub Committee", "Marketing Mailing List",
		"Marketing Oversight Committee/Marketing Advisory Committee", "Newsletter", "Other",
		"Product Security", "Special Interest Group", "Technical Mailing List",
		"Technical Steering Committee", "Working Group":
		return category
	default:
		return "Other"
	}
}
