// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
)

// v1CommitteeObjectKeyPrefix is the v1-objects key prefix of a
// platform.collaboration__c (committee) record, keyed on its SFID.
const v1CommitteeObjectKeyPrefix = "platform-collaboration__c."

// v1CommitteeNoneValue is the sentinel the v2→v1 committee PATCH sends for
// ChatChannel and CommitteeID to clear them. project-management's
// addIfNotEmptyNA stores it as "".
const v1CommitteeNoneValue = "NONE"

// v1CommitteeWriteFreshness bounds how long a v2→v1 committee PATCH this
// service sent is assumed not yet reflected in the v1-objects replica. While
// it is fresh the no-op check is bypassed (A→B→A), as for members.
const v1CommitteeWriteFreshness = v1StaffWriteFreshness

// v1CommitteePatchIsNoop reports whether a v2→v1 committee base PATCH would
// change nothing, by comparing every field the payload sets against the
// committee's current record in the v1-objects KV replica
// (lfx-self-serve-ops#2154).
//
// committee-service re-indexes the committee on every member create and
// delete (total_members), and indexer-service republishes it as
// lfx.committee.updated. Without this check each became a full v1 PATCH that
// changed only timestamps.
//
// It returns false (PATCH) whenever the record cannot be read or verified: a
// KV error, a missing/deleted/undecodable record, a record whose sfid or
// project does not match the mapping, or a compared column that is absent or
// has an unexpected type. A read failure must never drop an update. It also
// returns false while an earlier PATCH for this committee may not have
// reached the replica yet (recentV1CommitteeWrite), unless that PATCH
// succeeded with exactly this payload (payloadHash): resending an identical
// body changes nothing, and without that exception every event of a bulk
// member import would renew the window and PATCH again.
func v1CommitteePatchIsNoop(ctx context.Context, log *slog.Logger, committeeUID, projectSFID, committeeSFID string, payload projectServiceCommitteeUpdate, payloadHash string) bool {
	if recent, sentHash := readV1CommitteeWrite(ctx, log, committeeUID); recent {
		if sentHash != "" && sentHash == payloadHash {
			log.DebugContext(ctx, "identical committee PATCH already sent within the freshness window")
			return true
		}
		log.DebugContext(ctx, "recent v1 committee write may not be replicated yet, sending PATCH without no-op check")
		return false
	}
	if v1KV == nil {
		log.DebugContext(ctx, "v1-objects KV unavailable, sending committee PATCH without no-op check")
		return false
	}
	record, found, err := getV1ObjectData(ctx, v1CommitteeObjectKeyPrefix+committeeSFID)
	if err != nil {
		log.With(errKey, err).WarnContext(ctx, "failed to read v1 committee record, sending PATCH without no-op check")
		return false
	}
	if !found {
		log.DebugContext(ctx, "v1 committee record not found, sending PATCH without no-op check")
		return false
	}
	if !v1CommitteeRecordMatches(record, projectSFID, committeeSFID) {
		log.WarnContext(ctx, "v1 committee record does not match the mapped project/committee, sending PATCH without no-op check")
		return false
	}
	if diffs := committeePatchDiffs(payload, record); len(diffs) > 0 {
		log.With("differing_fields", diffs).DebugContext(ctx, "v1 committee differs from the PATCH payload")
		return false
	}
	return true
}

// v1CommitteeRecordMatches confirms the record is the committee the PATCH
// path addresses: its sfid and its project (project_name__c) match.
func v1CommitteeRecordMatches(record map[string]any, projectSFID, committeeSFID string) bool {
	id, _ := record["sfid"].(string)
	project, _ := record["project_name__c"].(string)
	return id != "" && project != "" && sfidsEqual(id, committeeSFID) && sfidsEqual(project, projectSFID)
}

// v1CommitteeWriteKey is the v1-mappings key recording when this service last
// sent a v1 base PATCH for a v2 committee. It is the v2_to_v1.update
// pending-marker key for the committee, which nothing else writes or
// consumes; it is overwritten by the next PATCH, stripped of its hash by
// invalidateV1CommitteeWriteConfirmation, and only read by the no-op check.
// Stored in the shared mapping store so every replica sees it.
func v1CommitteeWriteKey(committeeUID string) string {
	return pendingMarkerKey(markerV2ToV1, markerOpUpdate, markerResourceCommittee, committeeUID)
}

// recordV1CommitteeWrite records a v1 committee PATCH attempt. It runs before
// the request, so an attempt whose outcome is unknown still bypasses the
// no-op check until v1CommitteeWriteFreshness passes. An error must stop the
// PATCH: an unrecorded write would let a later revert be compared against the
// stale replica and dropped.
func recordV1CommitteeWrite(ctx context.Context, committeeUID string) (v1WriteRecord, error) {
	rec, err := recordV1Write(ctx, v1CommitteeWriteKey(committeeUID))
	if err != nil {
		return rec, fmt.Errorf("record v1 committee write for %s: %w", committeeUID, err)
	}
	return rec, nil
}

// confirmV1CommitteeWrite marks the recorded attempt as sent successfully
// with payloadHash (see confirmV1Write).
func confirmV1CommitteeWrite(ctx context.Context, log *slog.Logger, committeeUID string, rec v1WriteRecord, payloadHash string) {
	confirmV1Write(ctx, log, v1CommitteeWriteKey(committeeUID), rec, payloadHash)
}

// invalidateV1CommitteeWriteConfirmation drops the confirmed payload hash of a
// recent committee write (see invalidateV1WriteConfirmation). The v1→v2
// committee handler calls it for every v1-originated change, so after
// v2→v1 B, v1→v2 C, a v2 rename back to B is not skipped as "already sent".
func invalidateV1CommitteeWriteConfirmation(ctx context.Context, committeeUID string) error {
	if err := invalidateV1WriteConfirmation(ctx, v1CommitteeWriteKey(committeeUID), v1CommitteeWriteFreshness); err != nil {
		return fmt.Errorf("invalidate v1 committee write confirmation for %s: %w", committeeUID, err)
	}
	return nil
}

// recentV1CommitteeWrite reports whether a v1 PATCH for the committee was sent
// within v1CommitteeWriteFreshness. An unreadable or unparseable record counts
// as recent, so the PATCH is sent.
func recentV1CommitteeWrite(ctx context.Context, log *slog.Logger, committeeUID string) bool {
	recent, _ := readV1CommitteeWrite(ctx, log, committeeUID)
	return recent
}

// readV1CommitteeWrite is recentV1CommitteeWrite plus the payload hash of a
// recent attempt that succeeded ("" when unconfirmed).
func readV1CommitteeWrite(ctx context.Context, log *slog.Logger, committeeUID string) (bool, string) {
	return readV1Write(ctx, log, v1CommitteeWriteKey(committeeUID), v1CommitteeWriteFreshness)
}

// committeePayloadHash identifies a PATCH body. projectServiceCommitteeUpdate
// marshals deterministically (struct field order), so equal bodies hash equal.
func committeePayloadHash(payload projectServiceCommitteeUpdate) string {
	body, err := json.Marshal(payload)
	if err != nil {
		return "" // Never matches a recorded hash, so the PATCH is sent.
	}
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

// committeePatchDiffs returns the PATCH fields that would change the v1
// record. Only fields the payload sets are compared, each with its own
// empty/NULL/sentinel rule derived from what v2→v1 sends
// (mapV2DataToV1CommitteeUpdatePayload) and how project-management's
// committee PATCH (buildUpdateOneCommitteePlatformMap) writes it. A v1 NULL
// is treated as the empty value it means ("" for text, false for booleans);
// a NULL against a non-empty value is always a difference. Strings are
// compared trimmed. A compared column that is absent or mistyped counts as a
// difference.
func committeePatchDiffs(p projectServiceCommitteeUpdate, record map[string]any) []string {
	var diffs []string
	diff := func(field string) { diffs = append(diffs, field) }
	str := func(column string) (string, bool) { return v1RecordString(record, column) }

	// textEqual compares a payload string with a column exactly (trimmed).
	textEqual := func(column, want string) bool {
		got, ok := str(column)
		return ok && strings.TrimSpace(want) == got
	}

	// Name ↔ mailing_list__c (the v1 committee name column). Sent only when
	// non-empty. Case-sensitive: a case-only rename is a real change.
	if p.Name != nil && !textEqual("mailing_list__c", *p.Name) {
		diff("Name")
	}
	// Category ↔ type__c. The payload is already the v1 value
	// (mapV2CategoryToV1). A null type__c differs.
	if p.Category != nil && !textEqual("type__c", *p.Category) {
		diff("Category")
	}
	// Description ↔ description__c and CommitteeWebsite ↔ committee_website__c.
	// A full snapshot sends "" for an absent value, but the v1 PATCH skips
	// empty strings (addIfNotEmpty), so "" can never change v1 and is not
	// compared. A non-empty value is compared exactly; a null column differs.
	if p.Description != nil && strings.TrimSpace(*p.Description) != "" && !textEqual("description__c", *p.Description) {
		diff("Description")
	}
	if p.Website != nil && strings.TrimSpace(*p.Website) != "" && !textEqual("committee_website__c", *p.Website) {
		diff("CommitteeWebsite")
	}
	// CommitteeID ↔ committee_id (parent committee SFID). "NONE" means no
	// parent and is stored as "" (addIfNotEmptyNA), so it equals a null or
	// empty column; a set parent differs. Any other value is an SFID compared
	// with 15/18-char normalization. nil (partial event) is not compared.
	if p.CommitteeID != nil {
		got, ok := str("committee_id")
		want := strings.TrimSpace(*p.CommitteeID)
		switch {
		case !ok:
			diff("CommitteeID")
		case strings.EqualFold(want, v1CommitteeNoneValue):
			if got != "" {
				diff("CommitteeID")
			}
		case got == "" || !sfidsEqual(want, got):
			diff("CommitteeID")
		}
	}
	// ChatChannel ↔ chat_channel. "NONE" (sent for an empty or absent v2
	// value) is stored as "", so it equals a null or empty column. Any other
	// value is compared exactly.
	if p.ChatChannel != nil {
		want := strings.TrimSpace(*p.ChatChannel)
		if strings.EqualFold(want, v1CommitteeNoneValue) {
			if got, ok := str("chat_channel"); !ok || got != "" {
				diff("ChatChannel")
			}
		} else if !textEqual("chat_channel", want) {
			diff("ChatChannel")
		}
	}
	// SSOGroupEnabled ↔ sso_group_enabled (null = false). When it is true and
	// v1 has no sso_group_name, v1 generates one, so the PATCH is not a no-op.
	if p.SSOGroupEnabled != nil {
		if !boolColumnEqual(record, "sso_group_enabled", *p.SSOGroupEnabled) {
			diff("SSOGroupEnabled")
		} else if *p.SSOGroupEnabled {
			if got, ok := str("sso_group_name"); !ok || got == "" {
				diff("SSOGroupEnabled")
			}
		}
	}
	// SSOGroupName ↔ sso_group_name. Sent only when non-empty; compared
	// exactly. A null column differs.
	if p.SSOGroupName != nil && !textEqual("sso_group_name", *p.SSOGroupName) {
		diff("SSOGroupName")
	}
	// EnableVoting ↔ enable_voting__c (null = false). nil when the member
	// backfill holds the setting (v1EnableVotingForCommittee) or the event is
	// partial; then it is neither sent nor compared.
	if p.EnableVoting != nil && !boolColumnEqual(record, "enable_voting__c", *p.EnableVoting) {
		diff("EnableVoting")
	}
	// PublicEnabled ↔ public_enabled (null = false).
	if p.PublicEnabled != nil && !boolColumnEqual(record, "public_enabled", *p.PublicEnabled) {
		diff("PublicEnabled")
	}
	if !publicNameUnchanged(p, record) {
		diff("PublicName")
	}
	// JoinMode ↔ join_mode and MailingList ↔ mailing_list_email are sent only
	// when non-empty (v1 rejects an empty value), so a null column against a
	// value is a real difference (e.g. join_mode NULL → "invite_only").
	// MailingList is an email address and compares case-insensitively.
	if p.JoinMode != nil && !textEqual("join_mode", *p.JoinMode) {
		diff("JoinMode")
	}
	if p.MailingList != nil {
		if got, ok := str("mailing_list_email"); !ok || !strings.EqualFold(strings.TrimSpace(*p.MailingList), got) {
			diff("MailingList")
		}
	}
	// Committee settings fields are never set by the base update path, which
	// is the only caller. Report them so a future caller cannot skip a
	// settings write that this function does not know how to compare.
	if p.BusinessEmailRequired != nil {
		diff("BusinessEmailRequired")
	}
	if p.MembersCanViewSocialListening != nil {
		diff("MembersCanViewSocialListening")
	}
	return diffs
}

// publicNameUnchanged reports whether the PATCH would leave public_name as
// is, following project-management's rules for it:
//   - PublicEnabled false: v1 clears public_name (any PublicName is ignored),
//     so a null or empty column is unchanged.
//   - PublicEnabled true: v1 writes PublicName when set, otherwise keeps a
//     non-empty public_name and fills an empty one with the committee name.
//   - PublicEnabled omitted: v1 only touches public_name when the committee is
//     already public (same rule as true). A set PublicName is compared
//     exactly regardless, which may PATCH unnecessarily but never skips a
//     change.
func publicNameUnchanged(p projectServiceCommitteeUpdate, record map[string]any) bool {
	if p.PublicEnabled == nil && p.PublicName == nil {
		v1Public, ok := v1RecordBool(record, "public_enabled")
		if !ok || !v1Public {
			return ok // Private (or unverifiable) committee: v1 leaves public_name alone.
		}
	}
	got, ok := v1RecordString(record, "public_name")
	if !ok {
		return false
	}
	if p.PublicEnabled != nil && !*p.PublicEnabled {
		return got == ""
	}
	if p.PublicName != nil {
		return strings.TrimSpace(*p.PublicName) == got
	}
	return got != ""
}

// boolColumnEqual compares a PATCH boolean with a v1 boolean column, where
// null means false. An absent or non-boolean column is unequal.
func boolColumnEqual(record map[string]any, column string, want bool) bool {
	got, ok := v1RecordBool(record, column)
	return ok && got == want
}

// v1RecordBool returns a boolean column; null is false. ok is false when the
// column is absent or not a boolean, so it cannot be verified.
func v1RecordBool(record map[string]any, column string) (bool, bool) {
	v, present := record[column]
	if !present {
		return false, false
	}
	switch b := v.(type) {
	case nil:
		return false, true
	case bool:
		return b, true
	default:
		return false, false
	}
}
