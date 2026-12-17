// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// The legacy adapter keeps the state machines and their CAS contract intact.
// Each family has its own natural identity and typed SQL columns. JSON is only
// the adapter's input/output encoding (and the encoding of nested collections).
type bookkeepingFamily struct {
	prefix string
	table  string
	keys   string
	fields string
	kind   bookkeepingEncoding
	shape  func() any
}

type bookkeepingEncoding int

const (
	bookkeepingObject bookkeepingEncoding = iota
	bookkeepingObjectWithTombstone
	bookkeepingDeletion
	bookkeepingTimestamp
	bookkeepingReviewReconcile
	bookkeepingReviewWrite
	bookkeepingWorkspace
)

const memberCreateClaimPrefix = "pending.v1_to_v2.create.committee_member."

var bookkeepingFamilies = []bookkeepingFamily{
	{"create_attempt.committee.", "sync_committee_create_attempts", "committee_uid", "version,phase,scope_key,operation_id,project_sfid,parent_sfid,fingerprint,creator_hash,started_at,v1_id", bookkeepingObject, func() any { return new(committeeCreateAttempt) }},
	{"create_attempt.committee_member.", "sync_member_create_attempts", "member_uid", "version,project_sfid,committee_sfid,committee_uid,member_id,record_id,fingerprint", bookkeepingObject, func() any { return new(memberCreateResult) }},
	{committeeScopePrefix, "sync_committee_create_scopes", "scope_hash", "version,uid,operation_id", bookkeepingObject, func() any { return new(committeeCreateScope) }},
	{"create_deleted.", "sync_create_deletions", "resource,uid", "", bookkeepingDeletion, nil},
	{"cleanup_attempt.committee_member.", "sync_member_cleanup_attempts", "member_uid", "version,fingerprint,phase", bookkeepingObject, func() any { return new(memberCleanupAttempt) }},
	{memberCreateClaimPrefix, "sync_member_create_claims", "committee_uid,email_hash", "holders,tombstoned", bookkeepingObjectWithTombstone, func() any { return new(memberCreateClaim) }},
	{pendingMarkerKeyPrefix, "sync_pending_operations", "direction,operation,resource,source_id", "written_at,confirmed_hash", bookkeepingTimestamp, nil},
	{memberBackfillLockKey, "sync_backfill_leases", "job", "owner,heartbeat_at", bookkeepingObject, func() any { return new(memberBackfillLock) }},
	{committeeSettingsHoldKeyPrefix, "sync_member_settings_holds", "uid", "committee_uid,committee_sfid,project_sfid,owner,original_enable_voting,original_business_email_required,original_v1_enable_voting,original_v1_business_email_required,relaxed_fields,state,created_at,restored_at,restore_note", bookkeepingObject, func() any { return new(committeeSettingsHold) }},
	{formationReconcilePrefix, "sync_formation_lead_reconciles", "uid", "project_uid,sfid,source_revision,processed_human_revision,field_versions,processed_field_versions,due,completed,tombstoned", bookkeepingObjectWithTombstone, func() any { return new(formationReconcileObligation) }},
	{"committee_review_reconcile.", "sync_committee_review_reconciles", "committee_sfid", "committee_uid,tombstoned", bookkeepingReviewReconcile, nil},
	{"committee_review_write.", "sync_committee_review_writes", "committee_sfid", "review_id,username,reviewed_at", bookkeepingReviewWrite, nil},
	{"workspace.uid.", "sync_workspace_cache", "org_uid,name_hash", "workspace_uid,projects,tombstoned", bookkeepingWorkspace, nil},
}

type bookkeepingRecord struct {
	family   bookkeepingFamily
	identity []string
}

func bookkeepingRecordForKey(key string) (bookkeepingRecord, bool, error) {
	for _, family := range bookkeepingFamilies {
		if family.prefix == memberBackfillLockKey {
			if key == family.prefix {
				return bookkeepingRecord{family, []string{"member_settings"}}, true, nil
			}
			continue
		}
		suffix, found := strings.CutPrefix(key, family.prefix)
		if !found {
			continue
		}
		identity := strings.Split(suffix, ".")
		if validateMappingKey(key) != nil || len(identity) != len(strings.Split(family.keys, ",")) || !validBookkeepingIdentity(family, identity) {
			return bookkeepingRecord{}, true, fmt.Errorf("invalid %s bookkeeping key", family.table)
		}
		return bookkeepingRecord{family, identity}, true, nil
	}
	return bookkeepingRecord{}, false, nil
}

func validBookkeepingIdentity(family bookkeepingFamily, parts []string) bool {
	for _, part := range parts {
		if part == "" {
			return false
		}
	}
	switch family.prefix {
	case committeeScopePrefix, memberCreateClaimPrefix:
		return validBookkeepingHash(parts[len(parts)-1], 32)
	case "workspace.uid.":
		_, err := strconv.ParseUint(parts[1], 16, 32)
		return len(parts[1]) <= 8 && err == nil
	case "create_deleted.":
		return parts[0] == "committee" || parts[0] == "committee_member"
	case pendingMarkerKeyPrefix:
		return (parts[0] == "v1_to_v2" || parts[0] == "v2_to_v1") &&
			(parts[1] == "create" || parts[1] == "update" || parts[1] == "delete") &&
			(parts[2] == "project" || parts[2] == "committee" || parts[2] == "committee_member" || parts[2] == "committee_settings")
	default:
		return true
	}
}

func validBookkeepingHash(value string, length int) bool {
	decoded, err := hex.DecodeString(value)
	return err == nil && len(decoded) == length
}

func decodeBookkeepingJSON(value []byte, target any) error {
	if len(bytes.TrimSpace(value)) == 0 || bytes.TrimSpace(value)[0] != '{' {
		return errors.New("expected JSON object")
	}
	decoder := json.NewDecoder(bytes.NewReader(value))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	if decoder.Decode(new(any)) != io.EOF {
		return errors.New("unexpected trailing JSON")
	}
	return nil
}

func (r bookkeepingRecord) row(value []byte) ([]byte, error) {
	fields, err := r.payload(value)
	if err != nil {
		return nil, fmt.Errorf("invalid %s bookkeeping value", r.family.table)
	}
	for index, column := range strings.Split(r.family.keys, ",") {
		fields[column] = r.identity[index]
	}
	return json.Marshal(fields)
}

func (r bookkeepingRecord) payload(value []byte) (map[string]any, error) {
	fields := map[string]any{}
	tombstoned := isTombstonedMapping(value)
	switch r.family.kind {
	case bookkeepingObject, bookkeepingObjectWithTombstone:
		if r.family.kind == bookkeepingObjectWithTombstone {
			fields["tombstoned"] = tombstoned
			if tombstoned {
				return fields, nil
			}
		}
		state := r.family.shape()
		if err := decodeBookkeepingJSON(value, state); err != nil {
			return nil, err
		}
		if !r.validState(state) {
			return nil, errors.New("incomplete bookkeeping state")
		}
		var payload map[string]any
		decoder := json.NewDecoder(bytes.NewReader(value))
		decoder.UseNumber()
		if err := decoder.Decode(&payload); err != nil {
			return nil, err
		}
		for key, field := range payload {
			if key == "tombstoned" || !strings.Contains(","+r.family.fields+",", ","+key+",") {
				return nil, errors.New("unrecognized bookkeeping field")
			}
			if field != nil {
				fields[key] = field
			}
		}
	case bookkeepingDeletion:
		if string(value) != "1" {
			return nil, errors.New("invalid deletion fence")
		}
	case bookkeepingTimestamp:
		stamp, hash, hasHash := strings.Cut(strings.TrimSpace(string(value)), ":")
		seconds, err := strconv.ParseInt(stamp, 10, 64)
		if err != nil || (hasHash && !validBookkeepingHash(hash, 32)) {
			return nil, errors.New("invalid timestamp or confirmation")
		}
		fields["written_at"] = seconds
		if hasHash {
			fields["confirmed_hash"] = hash
		}
	case bookkeepingReviewReconcile:
		fields["tombstoned"] = tombstoned
		if !tombstoned {
			if len(value) == 0 {
				return nil, errors.New("missing committee UID")
			}
			fields["committee_uid"] = string(value)
		}
	case bookkeepingReviewWrite:
		if len(value) == 0 {
			return fields, nil // explicit CAS-cleared record
		}
		var review v1CommitteeReview
		if err := decodeBookkeepingJSON(value, &review); err != nil {
			return nil, err
		}
		if review.ID == "" || review.Username == "" || review.ReviewedAt.IsZero() {
			return nil, errors.New("incomplete review write")
		}
		fields["review_id"], fields["username"], fields["reviewed_at"] = review.ID, review.Username, review.ReviewedAt
	case bookkeepingWorkspace:
		fields["tombstoned"] = tombstoned
		if tombstoned || len(value) == 0 {
			return fields, nil
		}
		var workspace workspaceCacheEntry
		if bytes.HasPrefix(bytes.TrimSpace(value), []byte("{")) {
			if err := decodeBookkeepingJSON(value, &workspace); err != nil || workspace.UID == "" {
				return nil, errors.New("invalid workspace cache entry")
			}
			fields["workspace_uid"] = workspace.UID
			if workspace.Projects != nil {
				fields["projects"] = workspace.Projects
			}
		} else {
			fields["workspace_uid"] = string(value)
		}
	}
	return fields, nil
}

func (r bookkeepingRecord) validState(state any) bool {
	switch value := state.(type) {
	case *committeeCreateAttempt:
		return value.Version > 0 && value.ProjectSFID != "" && value.OperationID != "" &&
			validBookkeepingHash(value.Fingerprint, 32) && validBookkeepingHash(value.CreatorHash, 32) && !value.StartedAt.IsZero()
	case *memberCreateResult:
		return value.Version > 0 && value.ProjectSFID != "" && value.CommitteeSFID != "" && value.CommitteeUID != ""
	case *committeeCreateScope:
		return value.Version > 0 && value.UID != "" && value.OperationID != ""
	case *memberCleanupAttempt:
		return value.Version > 0 && value.Phase != "" && validBookkeepingHash(value.Fingerprint, 32)
	case *memberCreateClaim:
		if len(value.Holders) == 0 {
			return false
		}
		for _, holder := range value.Holders {
			if holder.RecordSFID == "" || holder.Token == "" {
				return false
			}
		}
		return true
	case *memberBackfillLock:
		return value.Owner != ""
	case *committeeSettingsHold:
		return value.CommitteeUID == r.identity[0]
	case *formationReconcileObligation:
		return value.ProjectUID == r.identity[0] && value.SFID != ""
	default:
		return false
	}
}

func (family bookkeepingFamily) legacyValue(row []byte) ([]byte, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(row, &fields); err != nil {
		return nil, err
	}
	if bytes.Equal(fields["tombstoned"], []byte("true")) {
		return []byte(tombstoneMarker), nil
	}
	delete(fields, "tombstoned")
	text := func(key string) string {
		var value string
		_ = json.Unmarshal(fields[key], &value)
		return value
	}
	switch family.kind {
	case bookkeepingDeletion:
		return []byte("1"), nil
	case bookkeepingTimestamp:
		stamp := string(fields["written_at"])
		if hash := text("confirmed_hash"); hash != "" {
			stamp += ":" + hash
		}
		return []byte(stamp), nil
	case bookkeepingReviewReconcile:
		return []byte(text("committee_uid")), nil
	case bookkeepingReviewWrite:
		if text("review_id") == "" {
			return []byte{}, nil
		}
		return json.Marshal(map[string]string{"ID": text("review_id"), "Username": text("username"), "ReviewedAt": text("reviewed_at")})
	case bookkeepingWorkspace:
		uid := text("workspace_uid")
		if uid == "" || fields["projects"] == nil {
			return []byte(uid), nil
		}
		return json.Marshal(map[string]json.RawMessage{"uid": fields["workspace_uid"], "projects": fields["projects"]})
	default:
		return json.Marshal(fields)
	}
}
