// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/linuxfoundation/lfx-v1-sync-helper/internal/sfid"
)

// v1CommitteeMemberObjectKeyPrefix is the v1-objects key prefix of a
// platform.community__c (committee member) record, keyed on its record SFID.
const v1CommitteeMemberObjectKeyPrefix = "platform-community__c."

// v1MemberWriteFreshness bounds how long a v2→v1 member PATCH this service
// sent is assumed not yet reflected in the v1-objects replica. While it is
// fresh the no-op check is bypassed, so a replica still holding the pre-PATCH
// value cannot make a later revert look like a no-op (A→B→A). It covers WAL
// replication lag with margin, like v1StaffWriteFreshness.
const v1MemberWriteFreshness = v1StaffWriteFreshness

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
// has an unexpected type. A read failure must never drop an update. It also
// returns false while an earlier PATCH for this member may not have reached
// the replica yet (recentV1CommitteeMemberWrite).
//
// votingUnset reports that the v2 member has no voting status, so the
// v1NoVotingStatus the payload carries may equal a v1 "" or "None". An
// explicit v2 "Observer" must still be written over a v1 "" or "None".
//
// When the record is read, an OrganizationID that only stands for the
// record's sparse account__c is dropped from payload first
// (dropSparseTwinOrganizationID), so it neither makes the PATCH differ nor
// rewrites the v1 account when another field does. So is one resolved for a
// v2 organization with no id that only mirrors the v1 account
// (dropMirroredOrganizationID); v2Org is the event's organization. While an
// earlier PATCH is recent, the replica may not show its account__c, so the
// record is read from the v1 platform database instead, for those drops
// only.
func v1CommitteeMemberPatchIsNoop(ctx context.Context, log *slog.Logger, memberUID, committeeSFID, memberSFID, recordSFID string, payload *projectServiceCommitteeMemberUpdate, v2Org v2MemberOrg, votingUnset bool) bool {
	noop, _ := v1CommitteeMemberPatchCheck(ctx, log, memberUID, committeeSFID, memberSFID, recordSFID, payload, v2Org, votingUnset)
	return noop
}

// v1CommitteeMemberPatchCheck is v1CommitteeMemberPatchIsNoop that also
// returns the names (never the values) of the fields that differ from the v1
// record. diffs is empty when noop is true or when the record could not be
// compared. Like v1CommitteeMemberPatchIsNoop, it may clear
// payload.OrganizationID.
func v1CommitteeMemberPatchCheck(ctx context.Context, log *slog.Logger, memberUID, committeeSFID, memberSFID, recordSFID string, payload *projectServiceCommitteeMemberUpdate, v2Org v2MemberOrg, votingUnset bool) (noop bool, diffs []string) {
	recent := recentV1CommitteeMemberWrite(ctx, log, memberUID)
	if recent && payload.OrganizationID == "" {
		return false, nil
	}
	if recordSFID == "" {
		recordSFID = lookupCommitteeMemberRecordSFID(ctx, log, memberUID)
	}
	if recordSFID == "" {
		log.DebugContext(ctx, "no v1 record SFID for committee member, sending PATCH without no-op check")
		return false, nil
	}
	log = log.With("record_sfid", recordSFID)

	if recent {
		dropUnchangedV1OrganizationFromDB(ctx, log, recordSFID, committeeSFID, memberSFID, payload, v2Org)
		return false, nil
	}

	if v1KV == nil {
		log.DebugContext(ctx, "v1-objects KV unavailable, sending PATCH without no-op check")
		return false, nil
	}
	record, found, err := getV1ObjectData(ctx, v1CommitteeMemberObjectKeyPrefix+recordSFID)
	if err != nil {
		log.With(errKey, err).WarnContext(ctx, "failed to read v1 committee member record, sending PATCH without no-op check")
		return false, nil
	}
	if !found {
		log.DebugContext(ctx, "v1 committee member record not found, sending PATCH without no-op check")
		return false, nil
	}
	if !v1MemberRecordMatches(record, committeeSFID, memberSFID) {
		log.WarnContext(ctx, "v1 committee member record does not match the mapped committee/member, sending PATCH without no-op check")
		return false, nil
	}

	dropUnchangedV1Organization(ctx, log, record, payload, v2Org)
	diffs = committeeMemberPatchDiffs(*payload, record, votingUnset)
	if len(diffs) > 0 {
		log.With("differing_fields", diffs).DebugContext(ctx, "v1 committee member differs from the PATCH payload")
		return false, diffs
	}
	return true, nil
}

// v2MemberOrg is the organization of a v2 committee member event.
type v2MemberOrg struct {
	ID, Name, Website string
}

// v2MemberOrgFromEventData returns the organization of a v2 committee member
// event (zero when it has none).
func v2MemberOrgFromEventData(data map[string]any) v2MemberOrg {
	org, _ := data["organization"].(map[string]any)
	id, _ := org["id"].(string)
	name, _ := org["name"].(string)
	website, _ := org["website"].(string)
	return v2MemberOrg{ID: id, Name: name, Website: website}
}

// dropUnchangedV1Organization clears payload.OrganizationID when it would
// only replace the v1 record's account__c with an account v2 does not
// actually hold apart from it: dropSparseTwinOrganizationID, then
// dropMirroredOrganizationID.
func dropUnchangedV1Organization(ctx context.Context, log *slog.Logger, record map[string]any, payload *projectServiceCommitteeMemberUpdate, v2Org v2MemberOrg) {
	dropSparseTwinOrganizationID(ctx, log, record, payload)
	dropMirroredOrganizationID(ctx, log, record, payload, v2Org)
}

// dropMirroredOrganizationID clears payload.OrganizationID when the v2
// organization has no id and its name (trimmed, case-insensitive) and
// normalized website equal the name and domain (domainForAccountRow) of the
// v1 record's live, non-placeholder account__c. committee-service clears an
// id that is not a b2b_org, so a member whose v1 account is a sparse account
// with no same-name B2B twin holds only that account's name and website in
// v2. Resolving them again (the domain search ranks B2B-backed accounts
// first, alias-only matches included) can pick another company, and the
// PATCH would move the person's account in every row of the project. In
// that case v2 only mirrors the v1 account, so the v1 account is left as it
// is. A lookup error, or a name or domain that differs, leaves the payload
// unchanged.
func dropMirroredOrganizationID(ctx context.Context, log *slog.Logger, record map[string]any, payload *projectServiceCommitteeMemberUpdate, v2Org v2MemberOrg) {
	if payload.OrganizationID == "" || strings.TrimSpace(v2Org.ID) != "" {
		return
	}
	name, domain := strings.TrimSpace(v2Org.Name), normalizeDomain(v2Org.Website)
	if name == "" || domain == "" {
		return
	}
	v1Account, ok := v1RecordString(record, "account__c")
	if !ok || v1Account == "" || sfidsEqual(v1Account, payload.OrganizationID) {
		return
	}
	v1Account = normalizeAccountSFID(v1Account)
	if isIndividualPlaceholderAccount(v1Account) {
		return
	}
	lookupCtx, cancel := orgResolutionContext(ctx)
	row, err := lookupB2CAccountBySFIDFn(lookupCtx, v1Account)
	cancel()
	if err != nil {
		log.With(errKey, err, "account_sfid", v1Account).
			DebugContext(ctx, "could not read v1 member account, keeping organization in PATCH")
		return
	}
	if row == nil || !row.IsDeleted.Valid || row.IsDeleted.Bool ||
		!strings.EqualFold(strings.TrimSpace(row.Name.String), name) || domainForAccountRow(row) != domain {
		return
	}
	log.With("account_sfid", v1Account, "organization_id", payload.OrganizationID).
		InfoContext(ctx, "v2 organization has no id and mirrors the v1 member's account, leaving the v1 account unchanged")
	payload.OrganizationID = ""
}

// lookupV1MemberOrgFn is lookupV1MemberOrg. Tests may replace it.
var lookupV1MemberOrgFn = lookupV1MemberOrg

// dropSparseTwinOrganizationID clears payload.OrganizationID when the v1
// record's account__c is a sparse account (no B2B account) that
// lookupV1MemberOrg replaces with exactly that organization. v1→v2 stores the
// replacement in v2, so every later v2 update of the member, re-index events
// included, would otherwise PATCH v1 from the sparse account to the B2B one,
// and project-management copies a member's account to all of that person's
// rows in the project. OrganizationID is omitempty, so the v1 account is left
// as it is; sparse v1 accounts are fixed by data repair, not by this sync. A
// lookup error leaves the payload unchanged (the PATCH is sent as before).
func dropSparseTwinOrganizationID(ctx context.Context, log *slog.Logger, record map[string]any, payload *projectServiceCommitteeMemberUpdate) {
	if payload.OrganizationID == "" {
		return
	}
	v1Account, ok := v1RecordString(record, "account__c")
	if !ok || v1Account == "" || sfidsEqual(v1Account, payload.OrganizationID) {
		return
	}
	// Bounded like the org resolution that built the payload, so a slow
	// domain search leaves time for the member write.
	lookupCtx, cancel := orgResolutionContext(ctx)
	org, err := lookupV1MemberOrgFn(lookupCtx, v1Account)
	cancel()
	if err != nil {
		log.With(errKey, err, "account_sfid", v1Account).
			DebugContext(ctx, "could not resolve v1 member account, keeping organization in PATCH")
		return
	}
	if org.ID == v1Account || !sfidsEqual(org.ID, payload.OrganizationID) {
		return
	}
	log.With("account_sfid", v1Account, "organization_id", payload.OrganizationID).
		InfoContext(ctx, "v2 organization is the B2B-backed account for the v1 member's sparse account, leaving the v1 account unchanged")
	payload.OrganizationID = ""
}

// readV1CommitteeMemberRecordFn is dbReadCommitteeMemberRecord. Tests may
// replace it.
var readV1CommitteeMemberRecordFn = dbReadCommitteeMemberRecord

// dropUnchangedV1OrganizationFromDB is dropUnchangedV1Organization on the
// member record read from the v1 platform database rather than the
// v1-objects replica, which may not yet show a recent PATCH. A read error
// (including a read from a standby, which may lag the same way), a missing or
// deleted record, or a record of another committee or member leaves the
// payload unchanged.
func dropUnchangedV1OrganizationFromDB(ctx context.Context, log *slog.Logger, recordSFID, committeeSFID, memberSFID string, payload *projectServiceCommitteeMemberUpdate, v2Org v2MemberOrg) {
	if payload.OrganizationID == "" {
		return
	}
	record, err := readV1CommitteeMemberRecordFn(ctx, recordSFID)
	if err != nil {
		log.With(errKey, err).WarnContext(ctx, "failed to read v1 committee member record from the database, keeping organization in PATCH")
		return
	}
	if record == nil || !v1MemberRecordMatches(record, committeeSFID, memberSFID) {
		log.DebugContext(ctx, "v1 committee member record missing or not this member in the database, keeping organization in PATCH")
		return
	}
	dropUnchangedV1Organization(ctx, log, record, payload, v2Org)
}

// v1CommitteeMemberWriteKey is the v1-mappings key recording when this
// service last sent a v1 PATCH for a v2 committee member. It is the
// v2_to_v1.update pending-marker key for the member, but it is never
// consumed: it is overwritten by the next PATCH and only read by the no-op
// check. Stored in the shared mapping store so every replica sees it.
func v1CommitteeMemberWriteKey(memberUID string) string {
	return pendingMarkerKey(markerV2ToV1, markerOpUpdate, markerResourceCommitteeMember, memberUID)
}

// recordV1CommitteeMemberWrite records a v1 member PATCH attempt. It runs
// before the request, so an attempt whose outcome is unknown (timeout, 5xx)
// still bypasses the no-op check until v1MemberWriteFreshness passes. An
// error must stop the PATCH: an unrecorded write would let a later revert
// be compared against the stale replica and dropped.
func recordV1CommitteeMemberWrite(ctx context.Context, memberUID string) error {
	if memberUID == "" {
		return nil
	}
	if _, err := recordV1Write(ctx, v1CommitteeMemberWriteKey(memberUID)); err != nil {
		return fmt.Errorf("record v1 committee member write for %s: %w", memberUID, err)
	}
	return nil
}

// recentV1CommitteeMemberWrite reports whether a v1 PATCH for the member was
// sent within v1MemberWriteFreshness, so the v1-objects replica may not yet
// reflect it. An unreadable or unparseable record counts as recent, so the
// PATCH is sent.
func recentV1CommitteeMemberWrite(ctx context.Context, log *slog.Logger, memberUID string) bool {
	if memberUID == "" {
		return false
	}
	return recentV1Write(ctx, log, v1CommitteeMemberWriteKey(memberUID), v1MemberWriteFreshness)
}

// v1WriteRecord is a recorded v2→v1 PATCH attempt, stored at a
// pending.v2_to_v1.update.<resource>.<uid> key as "<unix ts>" before the
// request, and as "<unix ts>:<payload hash>" once the PATCH succeeded
// (confirmV1Write). The timestamp is always the pre-request one.
type v1WriteRecord struct {
	ts       int64
	revision uint64
}

// recordV1Write stores the current unix time at key in the shared mapping
// store. It records a v2→v1 PATCH attempt for a no-op check's replica-lag
// guard, so it must run before the request.
func recordV1Write(ctx context.Context, key string) (v1WriteRecord, error) {
	ts := time.Now().Unix()
	rev, err := mappingStore.Put(ctx, key, []byte(strconv.FormatInt(ts, 10)))
	return v1WriteRecord{ts: ts, revision: rev}, err
}

// confirmV1Write adds the hash of a successfully sent payload to the record
// written by recordV1Write, keeping its timestamp. It is a revision-checked
// Update, so a slower request never overwrites a newer attempt's record; a
// failure just leaves the unconfirmed record, which only bypasses the no-op
// check (fail closed).
func confirmV1Write(ctx context.Context, log *slog.Logger, key string, rec v1WriteRecord, payloadHash string) {
	value := strconv.FormatInt(rec.ts, 10) + ":" + payloadHash
	if _, err := mappingStore.Update(ctx, key, []byte(value), rec.revision); err != nil {
		log.With(errKey, err).DebugContext(ctx, "did not confirm recorded v1 write (newer attempt or store error)")
	}
}

// invalidateV1WriteConfirmationAttempts bounds the revision-mismatch retries
// of invalidateV1WriteConfirmation.
const invalidateV1WriteConfirmationAttempts = 3

// invalidateV1WriteConfirmation drops the confirmed payload hash from a recent
// record at key, keeping its timestamp so the replica-lag guard still applies.
// It runs when a v1-originated change is processed: v1 may no longer hold the
// confirmed body, so an identical later PATCH must not be skipped on the hash
// alone. The revision-checked Update also bumps the revision, so a confirmation
// still in flight for that record (confirmV1Write) fails instead of restoring
// a hash v1 may have since overwritten. Absent, stale and unparseable records
// carry no usable hash and are left alone.
func invalidateV1WriteConfirmation(ctx context.Context, key string, freshness time.Duration) error {
	for range invalidateV1WriteConfirmationAttempts {
		entry, err := mappingStore.Get(ctx, key)
		if errors.Is(err, ErrKeyNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		tsPart, _, _ := strings.Cut(strings.TrimSpace(string(entry.Value)), ":")
		ts, err := strconv.ParseInt(tsPart, 10, 64)
		if err != nil || time.Since(time.Unix(ts, 0)) > freshness {
			return nil
		}
		_, err = mappingStore.Update(ctx, key, []byte(tsPart), entry.Revision)
		if !errors.Is(err, ErrRevisionMismatch) {
			return err
		}
	}
	return fmt.Errorf("invalidate v1 write confirmation at %s: %w", key, ErrRevisionMismatch)
}

// recentV1Write reports whether the timestamp at key is within freshness. An
// unreadable or unparseable record counts as recent (fail closed: PATCH).
func recentV1Write(ctx context.Context, log *slog.Logger, key string, freshness time.Duration) bool {
	recent, _ := readV1Write(ctx, log, key, freshness)
	return recent
}

// readV1Write is recentV1Write that also returns the confirmed payload hash
// of a recent record ("" when the record is unconfirmed, stale or absent).
func readV1Write(ctx context.Context, log *slog.Logger, key string, freshness time.Duration) (bool, string) {
	entry, err := mappingStore.Get(ctx, key)
	if errors.Is(err, ErrKeyNotFound) {
		return false, ""
	}
	if err != nil {
		log.With(errKey, err).WarnContext(ctx, "failed to read last v1 write, sending PATCH without no-op check")
		return true, ""
	}
	tsPart, hash, _ := strings.Cut(strings.TrimSpace(string(entry.Value)), ":")
	ts, err := strconv.ParseInt(tsPart, 10, 64)
	if err != nil {
		log.With(errKey, err).WarnContext(ctx, "unparseable last v1 write, sending PATCH without no-op check")
		return true, ""
	}
	if age := time.Since(time.Unix(ts, 0)); age <= freshness {
		log.With("last_write_age", age.String()).DebugContext(ctx, "recent v1 write may not be replicated yet")
		return true, hash
	}
	return false, ""
}

// v2MemberVotingUnset reports whether a v2 member event carries a voting
// object with no status (absent, empty, "None" or a null voting object). It
// is false when the event has no "voting" key, since no status is sent then.
func v2MemberVotingUnset(data map[string]any) bool {
	raw, ok := data["voting"]
	if !ok {
		return false
	}
	voting, isMap := raw.(map[string]any)
	if raw != nil && !isMap {
		return false
	}
	status, _ := voting["status"].(string)
	return normalizeVotingStatus(status) == ""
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
// contact SFID. A record SFID as memberSFID still matches, but the update
// dispatcher no longer passes one (lfx-self-serve-ops#2153).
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
// votingUnset is passed to votingStatusesEqual.
func committeeMemberPatchDiffs(p projectServiceCommitteeMemberUpdate, record map[string]any, votingUnset bool) []string {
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
	// v1→v2 maps an empty appointed_by__c to "None" (mapAppointedByToValidValue)
	// and v2→v1 sends it back, so "None" equals a v1 null or "" like Role. A
	// non-empty v1 value against "None" is a real change and still PATCHes.
	check("AppointedBy", p.AppointedBy != "", str("appointed_by__c", p.AppointedBy, noneEqual))
	check("VotingStatus", p.VotingStatus != "", str("voting_status__c", p.VotingStatus, func(want, got string) bool {
		return votingStatusesEqual(want, got, votingUnset)
	}))
	// project-management stores the voting start date in the misspelled
	// "votind_start_date__c" column; "voting_start_date__c" is a fallback.
	check("VotingStartDate", p.VotingStartDate != nil, date(p.VotingStartDate, v1VotingStartDateColumns...))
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
// status (votingUnset), which equals a v1 "", "None" or "Observer". An
// explicit v2 "Observer" equals only a v1 "Observer", as in
// classifyVotingReconcile.
func votingStatusesEqual(want, got string, votingUnset bool) bool {
	want, got = normalizeVotingStatus(want), normalizeVotingStatus(got)
	if votingUnset && strings.EqualFold(want, v1NoVotingStatus) && got == "" {
		return true
	}
	return strings.EqualFold(want, got)
}

// rolesEqual treats v1NoRole ("None") and an empty role as the same "no role".
func rolesEqual(want, got string) bool { return noneEqual(want, got) }

// noneEqual compares two values exactly, except that "None" (v1NoRole,
// case-insensitive) and "" both mean "no value". Used for Role and
// AppointedBy, whose v1→v2 mappers turn an empty v1 value into "None".
func noneEqual(want, got string) bool {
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
