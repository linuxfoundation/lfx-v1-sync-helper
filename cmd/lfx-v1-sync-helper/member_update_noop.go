// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/linuxfoundation/lfx-v1-sync-helper/internal/sfid"
)

// v1CommitteeMemberObjectKeyPrefix is the v1-objects key prefix of a
// platform.community__c (committee member) record, keyed on its record SFID.
const v1CommitteeMemberObjectKeyPrefix = "platform-community__c."

// v1CommitteeMemberPatchIsNoop reports whether a v2→v1 committee member PATCH
// would change nothing, by comparing every field the payload sets against the
// member's current record in the v1-objects KV replica.
//
// committee-service re-indexes members after a committee settings toggle
// (lfx-v2-committee-service#300); indexer-service republishes each one as
// lfx.committee_member.updated with no origin marker, so without this check
// each became a v1 PATCH that rewrote a None/empty voting status to
// "Observer" under the service identity.
//
// It returns false (PATCH) whenever the record cannot be located or read: an
// unresolvable record SFID, a missing/deleted/undecodable record, a record that
// does not belong to this committee and member, or a column that is absent or
// has an unexpected type. A read failure must never drop an update.
func v1CommitteeMemberPatchIsNoop(ctx context.Context, log *slog.Logger, memberUID, committeeSFID, memberSFID, recordSFID string, payload projectServiceCommitteeMemberUpdate) bool {
	if recordSFID == "" {
		recordSFID = lookupCommitteeMemberRecordSFID(ctx, log, memberUID)
	}
	if recordSFID == "" {
		log.DebugContext(ctx, "no v1 record SFID for committee member, sending PATCH without no-op check")
		return false
	}
	log = log.With("record_sfid", recordSFID)

	if v1KV == nil {
		log.DebugContext(ctx, "v1-objects KV unavailable, sending PATCH without no-op check")
		return false
	}
	record, found, err := getV1ObjectData(ctx, v1CommitteeMemberObjectKeyPrefix+recordSFID)
	if err != nil {
		log.With(errKey, err).WarnContext(ctx, "failed to read v1 committee member record, sending PATCH without no-op check")
		return false
	}
	if !found {
		log.DebugContext(ctx, "v1 committee member record not found, sending PATCH without no-op check")
		return false
	}
	if !v1MemberRecordMatches(record, committeeSFID, memberSFID) {
		log.WarnContext(ctx, "v1 committee member record does not match the mapped committee/member, sending PATCH without no-op check")
		return false
	}

	diffs := committeeMemberPatchDiffs(payload, record)
	if len(diffs) > 0 {
		log.With("differing_fields", diffs).DebugContext(ctx, "v1 committee member differs from the PATCH payload")
		return false
	}
	return true
}

// lookupCommitteeMemberRecordSFID reads the committee_member.record_sfid.<uid>
// companion once. Unlike resolveCommitteeMemberRecordSFID it does not retry: a
// missing companion is common for legacy members, and the fallback is simply
// to PATCH as before.
func lookupCommitteeMemberRecordSFID(ctx context.Context, log *slog.Logger, memberUID string) string {
	entry, err := mappingStore.Get(ctx, committeeMemberRecordSFIDKey(memberUID))
	if err != nil {
		if !errors.Is(err, ErrKeyNotFound) {
			log.With(errKey, err).WarnContext(ctx, "failed to read committee member record SFID mapping")
		}
		return ""
	}
	if isTombstonedMapping(entry.Value) {
		return ""
	}
	return strings.TrimSpace(string(entry.Value))
}

// v1MemberRecordMatches confirms the record is the one the PATCH targets: it
// belongs to the mapped committee and to the PATCH path's member, which is the
// contact SFID (or, for legacy reverse mappings, the record SFID itself).
func v1MemberRecordMatches(record map[string]any, committeeSFID, memberSFID string) bool {
	committee, _ := record["collaboration_name__c"].(string)
	if !sfidsEqual(committee, committeeSFID) {
		return false
	}
	contact, _ := record["contact_name__c"].(string)
	recordID, _ := record["sfid"].(string)
	return sfidsEqual(contact, memberSFID) || sfidsEqual(recordID, memberSFID)
}

// committeeMemberPatchDiffs returns the PATCH fields whose value differs from
// the v1 record. Only fields the payload sets are compared; the v1 columns are
// the ones project-management's member PATCH writes. Empty strings and nil
// date pointers are omitted from the PATCH body, so they never differ.
func committeeMemberPatchDiffs(p projectServiceCommitteeMemberUpdate, record map[string]any) []string {
	var diffs []string
	check := func(field string, set bool, equal func() bool) {
		if set && !equal() {
			diffs = append(diffs, field)
		}
	}
	str := func(column, want string, eq func(a, b string) bool) func() bool {
		return func() bool {
			got, ok := v1RecordString(record, column)
			return ok && eq(strings.TrimSpace(want), got)
		}
	}
	date := func(want *string, columns ...string) func() bool {
		return func() bool { return v1RecordDateEqual(record, *want, columns...) }
	}
	exact := func(a, b string) bool { return a == b }

	check("Email", p.Email != "", str("contactemail__c", p.Email, strings.EqualFold))
	check("OrganizationID", p.OrganizationID != "", str("account__c", p.OrganizationID, sfidsEqual))
	check("Title", p.Title != "", str("title", p.Title, exact))
	check("Role", p.Role != "", str("role__c", p.Role, rolesEqual))
	check("RoleStartDate", p.RoleStartDate != nil, date(p.RoleStartDate, "start_date__c"))
	check("RoleEndDate", p.RoleEndDate != nil, date(p.RoleEndDate, "end_date__c"))
	check("Status", p.Status != "", str("status__c", p.Status, exact))
	check("AppointedBy", p.AppointedBy != "", str("appointed_by__c", p.AppointedBy, exact))
	check("VotingStatus", p.VotingStatus != "", str("voting_status__c", p.VotingStatus, votingStatusesEqual))
	// project-management stores the voting start date in the misspelled
	// "votind_start_date__c" column; "voting_start_date__c" is a fallback.
	check("VotingStartDate", p.VotingStartDate != nil, date(p.VotingStartDate, "votind_start_date__c", "voting_start_date__c"))
	check("VotingEndDate", p.VotingEndDate != nil, date(p.VotingEndDate, "voting_end_date__c"))
	check("Agency", p.Agency != "", str("agency", p.Agency, exact))
	check("Country", p.Country != "", str("country", p.Country, exact))
	return diffs
}

// v1RecordString returns a trimmed string column. A null column is "". ok is
// false when the column is absent or not a string, so it cannot be verified.
func v1RecordString(record map[string]any, column string) (string, bool) {
	v, present := record[column]
	if !present {
		return "", false
	}
	switch s := v.(type) {
	case nil:
		return "", true
	case string:
		return strings.TrimSpace(s), true
	default:
		return "", false
	}
}

// v1RecordDateEqual compares a PATCH date with the first present column of
// columns by calendar date, ignoring format (e.g. "2026-01-02" equals
// "2026-01-02T00:00:00Z"). Empty and the null-like values v1 clears the date
// for ("None", "null", "nil") equal a null or empty column.
func v1RecordDateEqual(record map[string]any, want string, columns ...string) bool {
	wantDate, ok := normalizeMemberDate(want)
	if !ok {
		return false
	}
	for _, column := range columns {
		if _, present := record[column]; !present {
			continue
		}
		got, ok := v1RecordString(record, column)
		if !ok {
			return false
		}
		gotDate, ok := normalizeMemberDate(got)
		return ok && gotDate == wantDate
	}
	return false
}

// normalizeMemberDate returns s as YYYY-MM-DD, or "" for an empty or null-like
// value. ok is false when s is not a recognizable date.
func normalizeMemberDate(s string) (string, bool) {
	s = strings.TrimSpace(s)
	if s == "" || strings.EqualFold(s, "None") || strings.EqualFold(s, "null") || strings.EqualFold(s, "nil") {
		return "", true
	}
	datePart := s
	if i := strings.IndexAny(s, "T "); i >= 0 {
		datePart = s[:i]
	}
	d, err := time.Parse(time.DateOnly, datePart)
	if err != nil {
		return "", false
	}
	return d.Format(time.DateOnly), true
}

// votingStatusesEqual compares voting statuses the way both sync directions
// normalize them: case-insensitive, with "None" and empty meaning no voting
// status. The PATCH sends v1NoVotingStatus for a v2 member with no voting
// status, which equals a v1 "", "None" or "Observer".
func votingStatusesEqual(want, got string) bool {
	want, got = normalizeVotingStatus(want), normalizeVotingStatus(got)
	if strings.EqualFold(want, v1NoVotingStatus) && got == "" {
		return true
	}
	return strings.EqualFold(want, got)
}

// rolesEqual treats v1NoRole ("None") and an empty role as the same "no role".
func rolesEqual(want, got string) bool {
	norm := func(s string) string {
		if strings.EqualFold(s, v1NoRole) {
			return ""
		}
		return s
	}
	return norm(want) == norm(got)
}

// sfidsEqual compares Salesforce IDs with 15/18-char normalization, falling
// back to exact comparison of the trimmed values when either is not a valid
// SFID.
func sfidsEqual(a, b string) bool {
	a, b = strings.TrimSpace(a), strings.TrimSpace(b)
	if a == "" || b == "" {
		return a == b
	}
	na, errA := sfid.Normalize18(a)
	nb, errB := sfid.Normalize18(b)
	if errA != nil || errB != nil {
		return a == b
	}
	return na == nb
}
