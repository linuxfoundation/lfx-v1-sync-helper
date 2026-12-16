// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	committeeservice "github.com/linuxfoundation/lfx-v2-committee-service/gen/committee_service"
)

// --sync-committee-members re-runs the v2 → v1 sync for listed committee
// members (lfx-self-serve-ops#386). It is a one-shot repair for members whose
// indexer event was dropped, e.g. when an org-create 409 used up MaxDeliver
// before the org-resolution fix. An unmapped member goes through the live
// "created" path (syncCommitteeMemberCreateToV1), a mapped member through the
// checks of the live "updated" path followed by its PATCH, both with current
// v2 data. Only an unresolved org create conflict takes the final-delivery
// org fallback (withConflictOnlyOrgFallback); any other org error fails the
// member so it can be re-run.

// maxSyncCommitteeMembersFileSize bounds the input file read into memory.
const maxSyncCommitteeMembersFileSize = 4 << 20

// committeeMemberTarget is one member to sync, identified by its v2 UIDs.
type committeeMemberTarget struct {
	CommitteeUID string `json:"committee_uid"`
	MemberUID    string `json:"member_uid"`
}

// committeeMemberTargets is the parsed, de-duplicated input.
type committeeMemberTargets struct {
	Targets    []committeeMemberTarget
	Duplicates int
}

// parseCommitteeMemberTargets reads the --sync-committee-members flag value
// (comma-separated committee_uid:member_uid pairs) and the
// --sync-committee-members-file contents (one pair or one JSON object with
// committee_uid and member_uid per line; blank and # lines ignored), and
// returns the de-duplicated targets in input order. Any malformed entry or
// non-canonical UID rejects the whole input.
func parseCommitteeMemberTargets(flagValue string, file io.Reader) (committeeMemberTargets, error) {
	var out committeeMemberTargets
	seen := map[committeeMemberTarget]bool{}
	add := func(target committeeMemberTarget, where string) error {
		if target.CommitteeUID == "" || target.MemberUID == "" {
			return fmt.Errorf("%s: committee_uid and member_uid must both be set", where)
		}
		if !isLowerUUID(target.CommitteeUID) || !isLowerUUID(target.MemberUID) {
			return fmt.Errorf("%s: committee_uid and member_uid must be canonical lowercase UUIDs", where)
		}
		if seen[target] {
			out.Duplicates++
			return nil
		}
		seen[target] = true
		out.Targets = append(out.Targets, target)
		return nil
	}

	for i, pair := range strings.Split(flagValue, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		target, err := parseCommitteeMemberPair(pair)
		if err != nil {
			return committeeMemberTargets{}, fmt.Errorf("--sync-committee-members entry %d: %w", i+1, err)
		}
		if err := add(target, fmt.Sprintf("--sync-committee-members entry %d", i+1)); err != nil {
			return committeeMemberTargets{}, err
		}
	}

	if file != nil {
		data, err := io.ReadAll(io.LimitReader(file, maxSyncCommitteeMembersFileSize+1))
		if err != nil {
			return committeeMemberTargets{}, fmt.Errorf("reading --sync-committee-members-file: %w", err)
		}
		if len(data) > maxSyncCommitteeMembersFileSize {
			return committeeMemberTargets{}, fmt.Errorf("--sync-committee-members-file exceeds %d bytes", maxSyncCommitteeMembersFileSize)
		}
		// A file saved by a Windows editor can start with a UTF-8 BOM.
		data = bytes.TrimPrefix(data, []byte("\xef\xbb\xbf"))
		scanner := bufio.NewScanner(bytes.NewReader(data))
		scanner.Buffer(make([]byte, 0, 64*1024), maxSyncCommitteeMembersFileSize)
		for line := 1; scanner.Scan(); line++ {
			text := strings.TrimSpace(scanner.Text())
			if text == "" || strings.HasPrefix(text, "#") {
				continue
			}
			where := fmt.Sprintf("--sync-committee-members-file line %d", line)
			var target committeeMemberTarget
			if strings.HasPrefix(text, "{") {
				target, err = parseCommitteeMemberJSONLine(text)
			} else {
				target, err = parseCommitteeMemberPair(text)
			}
			if err != nil {
				return committeeMemberTargets{}, fmt.Errorf("%s: %w", where, err)
			}
			if err := add(target, where); err != nil {
				return committeeMemberTargets{}, err
			}
		}
		if err := scanner.Err(); err != nil {
			return committeeMemberTargets{}, fmt.Errorf("reading --sync-committee-members-file: %w", err)
		}
	}

	if len(out.Targets) == 0 {
		return committeeMemberTargets{}, errors.New("no committee members to sync")
	}
	return out, nil
}

// isLowerUUID reports a canonical UUID in lowercase, the form v2 UIDs and
// their mapping keys use.
func isLowerUUID(s string) bool { return isUUID(s) && s == strings.ToLower(s) }

// parseCommitteeMemberPair parses "committee_uid:member_uid".
func parseCommitteeMemberPair(pair string) (committeeMemberTarget, error) {
	committeeUID, memberUID, ok := strings.Cut(pair, ":")
	if !ok || strings.Contains(memberUID, ":") {
		return committeeMemberTarget{}, errors.New("want committee_uid:member_uid")
	}
	return committeeMemberTarget{CommitteeUID: strings.TrimSpace(committeeUID), MemberUID: strings.TrimSpace(memberUID)}, nil
}

// parseCommitteeMemberJSONLine parses a JSONL line. Other keys (such as the
// action, name or email a research file carries) are ignored and never
// logged; the operator filters the file before the run.
func parseCommitteeMemberJSONLine(text string) (committeeMemberTarget, error) {
	var raw map[string]any
	if err := json.Unmarshal([]byte(text), &raw); err != nil {
		return committeeMemberTarget{}, errors.New("invalid JSON object")
	}
	committeeUID, ok1 := raw["committee_uid"].(string)
	memberUID, ok2 := raw["member_uid"].(string)
	if !ok1 || !ok2 {
		return committeeMemberTarget{}, errors.New("JSON line needs string committee_uid and member_uid")
	}
	return committeeMemberTarget{CommitteeUID: committeeUID, MemberUID: memberUID}, nil
}

// readCommitteeMemberTargets parses the flag value and, when path is set, the
// file at path.
func readCommitteeMemberTargets(flagValue, path string) (committeeMemberTargets, error) {
	if path == "" {
		return parseCommitteeMemberTargets(flagValue, nil)
	}
	f, err := os.Open(path) //nolint:gosec // operator-supplied input file for a one-shot job
	if err != nil {
		return committeeMemberTargets{}, fmt.Errorf("opening --sync-committee-members-file: %w", err)
	}
	defer f.Close() //nolint:errcheck
	return parseCommitteeMemberTargets(flagValue, f)
}

// Per-member outcomes.
const (
	memberSyncCreated     = "created"
	memberSyncReplayed    = "replayed"
	memberSyncUpdated     = "updated"
	memberSyncNoop        = "noop"
	memberSyncWouldCreate = "would_create"
	memberSyncWouldReplay = "would_replay"
	memberSyncWouldUpdate = "would_update"
	memberSyncSkipped     = "skipped"
	memberSyncFailed      = "failed"
)

// Skip reasons. A skip is an outcome the live indexer path also ACKs without
// a v1 write, so a re-run reports it again without failing.
const (
	skipCommitteeNotMapped        = "committee_not_mapped"
	skipCommitteeMappingTombstone = "committee_mapping_tombstoned"
	skipCommitteeMappingInvalid   = "committee_mapping_invalid"
	skipMemberMappingTombstoned   = "member_mapping_tombstoned"
	skipMemberMappingInvalid      = "member_mapping_invalid"
	skipV2MemberNotFound          = "v2_member_not_found"
	skipMemberDeleteFenced        = "member_delete_fenced"
	skipCommitteeDeleteFenced     = "committee_delete_fenced"
	skipMissingEmail              = "missing_email"
	skipFreshV1CreateClaim        = "fresh_v1_create_claim"
	skipPendingV1ToV2Update       = "pending_v1_to_v2_update"
	skipV1RecordDeleted           = "v1_record_deleted"
	skipCreatePathSkipped         = "create_path_skipped"
)

// committeeMemberSyncResult is the run summary.
type committeeMemberSyncResult struct {
	DryRun      bool
	Requested   int
	Duplicates  int
	Processed   int
	Created     int
	Replayed    int
	Updated     int
	Noop        int
	WouldCreate int
	WouldReplay int
	WouldUpdate int
	Skipped     map[string]int
	Failed      int
	// WithoutOrg counts members created or updated without their
	// organization after an unresolved org create conflict.
	WithoutOrg  int
	Interrupted bool
}

// logFields returns the summary as slog key/value pairs, one count per skip
// reason.
func (r committeeMemberSyncResult) logFields() []any {
	skipped := 0
	for _, n := range r.Skipped {
		skipped += n
	}
	fields := []any{
		"dry_run", r.DryRun, "requested", r.Requested, "duplicates", r.Duplicates, "processed", r.Processed,
		"created", r.Created, "replayed", r.Replayed, "updated", r.Updated, "noop", r.Noop,
		"would_create", r.WouldCreate, "would_replay", r.WouldReplay, "would_update", r.WouldUpdate,
		"skipped", skipped, "failed", r.Failed, "without_org", r.WithoutOrg, "interrupted", r.Interrupted,
	}
	for _, reason := range slices.Sorted(maps.Keys(r.Skipped)) {
		fields = append(fields, "skipped_"+reason, r.Skipped[reason])
	}
	return fields
}

// exitCode is 1 when any member failed or the run was interrupted.
func (r committeeMemberSyncResult) exitCode() int {
	if r.Failed > 0 || r.Interrupted {
		return 1
	}
	return 0
}

// memberSyncOutcome is the result of one member.
type memberSyncOutcome struct {
	Outcome string
	Reason  string
	Err     error
	// WithoutOrg is set when the member was synced (or found already in
	// sync) without its organization after an unresolved org create
	// conflict; set the account in v1 by hand.
	WithoutOrg bool
	// DifferingFields names (never values) the fields a dry run's
	// would_update found different from the v1 record, when it could
	// compare them.
	DifferingFields []string
}

func memberSkip(reason string) memberSyncOutcome {
	return memberSyncOutcome{Outcome: memberSyncSkipped, Reason: reason}
}

func memberFail(reason string, err error) memberSyncOutcome {
	return memberSyncOutcome{Outcome: memberSyncFailed, Reason: reason, Err: err}
}

// errDryRunWrite is returned by readOnlyMappingStore for any write.
var errDryRunWrite = errors.New("mapping store write refused during --dry-run")

// readOnlyMappingStore wraps the mapping store for a dry run so no code path
// it reaches can write, even one that would only record intent.
type readOnlyMappingStore struct{ MappingStore }

func (readOnlyMappingStore) Put(context.Context, string, []byte) (uint64, error) {
	return 0, errDryRunWrite
}

func (readOnlyMappingStore) Update(context.Context, string, []byte, uint64) (uint64, error) {
	return 0, errDryRunWrite
}

func (readOnlyMappingStore) Create(context.Context, string, []byte) (uint64, error) {
	return 0, errDryRunWrite
}

func (readOnlyMappingStore) Delete(context.Context, string) error { return errDryRunWrite }

// syncCommitteeMembers processes targets sequentially and returns the
// summary. Each member runs as the final delivery of its indexer event
// (withFinalCommitteeEventDelivery) narrowed by withConflictOnlyOrgFallback:
// an unresolved org create conflict syncs the member without an organization
// and logs the existing fallback WARN (counted as without_org), and any other
// org error fails the member. Each member runs to completion on a context
// that a signal does not cancel, so a SIGTERM never leaves a create attempt
// between its record and its POST; ctx is checked only between members. A
// dry run swaps in readOnlyMappingStore, never calls the v1 API and never
// resolves organizations (resolution can create an org in v1).
func syncCommitteeMembers(ctx context.Context, input committeeMemberTargets, dryRun bool) committeeMemberSyncResult {
	result := committeeMemberSyncResult{
		DryRun:     dryRun,
		Requested:  len(input.Targets) + input.Duplicates,
		Duplicates: input.Duplicates,
		Skipped:    map[string]int{},
	}
	if dryRun {
		orig := mappingStore
		mappingStore = readOnlyMappingStore{orig}
		defer func() { mappingStore = orig }()
	}
	for _, target := range input.Targets {
		if ctx.Err() != nil {
			result.Interrupted = true
			break
		}
		memberCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), committeeEventsProcessingTimeout)
		memberCtx, orgFallback := withConflictOnlyOrgFallback(withFinalCommitteeEventDelivery(memberCtx))
		outcome := syncOneCommitteeMember(memberCtx, target, dryRun)
		cancel()
		if orgFallback.Used() && outcome.Outcome != memberSyncFailed && outcome.Outcome != memberSyncSkipped {
			outcome.WithoutOrg = true
		}
		if outcome.WithoutOrg {
			result.WithoutOrg++
		}
		result.Processed++
		switch outcome.Outcome {
		case memberSyncCreated:
			result.Created++
		case memberSyncReplayed:
			result.Replayed++
		case memberSyncUpdated:
			result.Updated++
		case memberSyncNoop:
			result.Noop++
		case memberSyncWouldCreate:
			result.WouldCreate++
		case memberSyncWouldReplay:
			result.WouldReplay++
		case memberSyncWouldUpdate:
			result.WouldUpdate++
		case memberSyncSkipped:
			result.Skipped[outcome.Reason]++
		default:
			result.Failed++
		}
		log := logger.With("committee_uid", target.CommitteeUID, "member_uid", target.MemberUID,
			"dry_run", dryRun, "result", outcome.Outcome)
		if outcome.Reason != "" {
			log = log.With("reason", outcome.Reason)
		}
		if outcome.WithoutOrg {
			log = log.With("without_org", true)
		}
		if len(outcome.DifferingFields) > 0 {
			log = log.With("differing_fields", outcome.DifferingFields)
		}
		switch {
		case outcome.Err != nil:
			log.With(errKey, outcome.Err).ErrorContext(ctx, "committee member sync failed")
		case outcome.Outcome == memberSyncSkipped:
			log.WarnContext(ctx, "committee member sync skipped")
		default:
			log.InfoContext(ctx, "committee member sync done")
		}
	}
	// A signal during the last member still marks the run interrupted.
	if ctx.Err() != nil {
		result.Interrupted = true
	}
	return result
}

// syncOneCommitteeMember resolves and syncs one member. The member's reverse
// mapping is read first and picks the path, as the live event branches do:
// an unmapped member resolves its committee mapping as the "created" branch
// does; a mapped member uses the reverse mapping, as the "updated" branch
// does, and the committee mapping only for a scope check when it exists. A
// mapped member whose recorded create is missing its record-SFID companion
// takes the create path, which completes the recorded create.
func syncOneCommitteeMember(ctx context.Context, target committeeMemberTarget, dryRun bool) memberSyncOutcome {
	committeeUID, memberUID := target.CommitteeUID, target.MemberUID

	reverse, reverseErr := getMappingEntryWithRetry(ctx, "committee_member.uid."+memberUID)
	if reverseErr != nil && !errors.Is(reverseErr, ErrKeyNotFound) {
		return memberFail("member_mapping_read", reverseErr)
	}
	if reverseErr == nil {
		if isTombstonedMapping(reverse.Value) {
			return memberSkip(skipMemberMappingTombstoned)
		}
		resume, err := recordedCreateMissingCompanion(ctx, memberUID, string(reverse.Value))
		if err != nil {
			return memberFail("create_attempt_read", err)
		}
		if !resume {
			return syncMappedCommitteeMember(ctx, committeeUID, memberUID, string(reverse.Value), dryRun)
		}
		// The create wrote its reverse mapping but not the record-SFID
		// companion. Resume it on the create path, which replays the
		// recorded IDs without another POST, as an unmapped member does.
	}

	committeeEntry, err := getMappingEntryWithRetry(ctx, "committee.uid."+committeeUID)
	if err != nil {
		if !errors.Is(err, ErrKeyNotFound) {
			return memberFail("committee_mapping_read", err)
		}
		_, _, attemptErr := readCommitteeCreateAttempt(ctx, committeeUID)
		if attemptErr == nil {
			// The live path delays the event until the committee create
			// recovers; a one-shot run cannot wait for it.
			return memberFail("committee_create_pending", errCommitteeCreatePending)
		}
		if !errors.Is(attemptErr, ErrKeyNotFound) {
			return memberFail("committee_mapping_read", attemptErr)
		}
		return memberSkip(skipCommitteeNotMapped)
	}
	if isTombstonedMapping(committeeEntry.Value) {
		return memberSkip(skipCommitteeMappingTombstone)
	}
	projectSFID, committeeSFID, ok := parseCommitteeMapping(string(committeeEntry.Value))
	if !ok {
		return memberSkip(skipCommitteeMappingInvalid)
	}

	member, outcome := fetchTargetMember(ctx, committeeUID, memberUID)
	if member == nil {
		return outcome
	}
	return syncUnmappedCommitteeMember(ctx, member, committeeUID, memberUID, projectSFID, committeeSFID, dryRun)
}

// parseCommitteeMapping splits a committee.uid.<uid> mapping value into its
// project and committee SFIDs. It rejects an empty part and any extra
// colon-separated field: splitTwoParts splits only at the first colon, so
// "project:committee:extra" would otherwise reach the create path, which
// records a create attempt before it POSTs to a committee v1 does not have,
// and that attempt keeps blocking the member after the mapping is corrected.
func parseCommitteeMapping(value string) (projectSFID, committeeSFID string, ok bool) {
	projectSFID, committeeSFID, ok = splitTwoParts(value)
	if !ok || projectSFID == "" || committeeSFID == "" || strings.Contains(committeeSFID, ":") {
		return "", "", false
	}
	return projectSFID, committeeSFID, true
}

// recordedCreateMissingCompanion reports whether a mapped member's reverse
// mapping was written by a recorded create that stopped before its
// record-SFID companion. completeMemberCreate writes the forward mapping, the
// reverse mapping and then the companion, so a failed companion write leaves a
// live reverse mapping that sends every rerun down the update path, which
// never writes the companion. A reverse mapping that differs from the recorded
// one did not come from this create and keeps the update path.
func recordedCreateMissingCompanion(ctx context.Context, memberUID, reverseValue string) (bool, error) {
	recorded, _, err := readMemberCreateResult(ctx, memberUID)
	if errors.Is(err, ErrKeyNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if recorded.MemberID == "" || recorded.RecordID == "" ||
		reverseValue != recorded.ProjectSFID+":"+recorded.CommitteeSFID+":"+recorded.MemberID {
		return false, nil
	}
	_, err = mappingStore.Get(ctx, committeeMemberRecordSFIDKey(memberUID))
	if errors.Is(err, ErrKeyNotFound) {
		return true, nil
	}
	return false, err
}

// fetchTargetMember reads the current v2 member before any path that would
// write. The create path records a permanent create_deleted fence when its
// member read 404s; an operator-supplied pair must not be able to do that, so
// a missing member or a member of another committee stops here. It returns a
// nil member with the outcome to report.
func fetchTargetMember(ctx context.Context, committeeUID, memberUID string) (*committeeservice.CommitteeMemberFullWithReadonlyAttributes, memberSyncOutcome) {
	member, _, err := fetchMemberForCreate(ctx, committeeUID, memberUID)
	if err != nil {
		var missing *committeeservice.NotFoundError
		if errors.As(err, &missing) {
			return nil, memberSkip(skipV2MemberNotFound)
		}
		return nil, memberFail("v2_member_read", err)
	}
	if member == nil || member.UID == nil || *member.UID != memberUID || member.CommitteeUID == nil || *member.CommitteeUID != committeeUID {
		return nil, memberFail("committee_mismatch", errors.New("v2 member does not belong to the listed committee"))
	}
	return member, memberSyncOutcome{}
}

// memberOrgFailure reports an org resolution error as org_resolution_failed,
// so the operator re-runs the member, and any other error under reason.
func memberOrgFailure(reason string, err error) memberSyncOutcome {
	if errors.Is(err, errOrgResolutionFailed) {
		return memberFail("org_resolution_failed", err)
	}
	return memberFail(reason, err)
}

// syncUnmappedCommitteeMember runs the read-only guards of
// syncCommitteeMemberCreateToV1, in its order, to report a skip reason, then
// calls it. The function re-checks every guard itself, so a change between
// the checks and the call is still caught.
func syncUnmappedCommitteeMember(ctx context.Context, member *committeeservice.CommitteeMemberFullWithReadonlyAttributes, committeeUID, memberUID, projectSFID, committeeSFID string, dryRun bool) memberSyncOutcome {
	recorded, _, err := readMemberCreateResult(ctx, memberUID)
	switch {
	case err == nil:
		if recorded.ProjectSFID != projectSFID || recorded.CommitteeSFID != committeeSFID || recorded.CommitteeUID != committeeUID {
			return memberFail("create_attempt_scope_changed", errCommitteeCreateManual)
		}
		if recorded.MemberID == "" {
			// An unresolved POST outcome; the create path never POSTs again.
			return memberFail("create_attempt_unresolved", errCommitteeCreatePending)
		}
	case !errors.Is(err, ErrKeyNotFound):
		return memberFail("create_attempt_read", err)
	}
	for _, fence := range []struct{ kind, uid, reason string }{
		{"committee_member", memberUID, skipMemberDeleteFenced},
		{"committee", committeeUID, skipCommitteeDeleteFenced},
	} {
		deleted, err := hasCreateDeletion(ctx, fence.kind, fence.uid)
		if err != nil {
			return memberFail("delete_fence_read", err)
		}
		if deleted {
			return memberSkip(fence.reason)
		}
	}

	if recorded != nil {
		// A recorded v1 ID with incomplete mappings: the create path
		// completes the mappings from it without another POST.
		if dryRun {
			return memberSyncOutcome{Outcome: memberSyncWouldReplay}
		}
		if err := syncCommitteeMemberCreateToV1(ctx, memberUID, committeeUID, projectSFID, committeeSFID, nil); err != nil {
			return memberOrgFailure("create", err)
		}
		return memberCreateOutcome(ctx, memberUID, memberSyncReplayed)
	}

	// Untrimmed, as the create path reads it.
	email := stringPtrToString(member.Email)
	if email == "" {
		return memberSkip(skipMissingEmail)
	}
	claimed, err := hasFreshMemberCreateClaim(ctx, committeeUID, email)
	if err != nil {
		return memberFail("create_claim_read", err)
	}
	if claimed {
		return memberSkip(skipFreshV1CreateClaim)
	}

	if dryRun {
		return memberSyncOutcome{Outcome: memberSyncWouldCreate}
	}
	if err := syncCommitteeMemberCreateToV1(ctx, memberUID, committeeUID, projectSFID, committeeSFID, nil); err != nil {
		return memberOrgFailure("create", err)
	}
	return memberCreateOutcome(ctx, memberUID, memberSyncCreated)
}

// memberCreateOutcome reports success only when the create path left a live
// reverse mapping. syncCommitteeMemberCreateToV1 returns nil for its own
// skips too (a guard that fired after the read-only checks).
func memberCreateOutcome(ctx context.Context, memberUID, success string) memberSyncOutcome {
	entry, err := mappingStore.Get(ctx, "committee_member.uid."+memberUID)
	switch {
	case err == nil && !isTombstonedMapping(entry.Value):
		return memberSyncOutcome{Outcome: success}
	case err == nil, errors.Is(err, ErrKeyNotFound):
		return memberSkip(skipCreatePathSkipped)
	default:
		return memberFail("member_mapping_read", err)
	}
}

// errMemberProjectSFIDMissing fails a mapped member that needs a PATCH when
// neither its reverse mapping nor its committee mapping names a v1 project:
// the PATCH URL would be /projects//committees/....
var errMemberProjectSFIDMissing = errors.New("member reverse mapping has no project SFID and no committee mapping supplies one")

// syncMappedCommitteeMember runs the "updated" event branch's checks with the
// current v2 member as the event data, then sends the PATCH itself. It does
// not call syncCommitteeMemberUpdateToV1, which consumes a fresh v1→v2 marker
// and returns nil for a no-op, so its caller cannot tell "updated" from
// "nothing sent". The organization is resolved (which can create an org in
// v1) only when every other field already matches v1, so the PATCH depends on
// it, or when a PATCH is certain.
func syncMappedCommitteeMember(ctx context.Context, committeeUID, memberUID, reverseValue string, dryRun bool) memberSyncOutcome {
	projectSFID, committeeSFID, recordSFID, contactSFID, ok := parseCommitteeMemberReverseMapping(reverseValue)
	if !ok {
		return memberSkip(skipMemberMappingInvalid)
	}
	// The live "updated" branch does not read the committee mapping. Use it,
	// only when it exists, to check that the listed committee is the
	// member's v1 committee. An empty project SFID in the reverse mapping is
	// not checked; the committee SFID always is.
	committeeEntry, err := mappingStore.Get(ctx, "committee.uid."+committeeUID)
	switch {
	case err == nil && !isTombstonedMapping(committeeEntry.Value):
		mappedProject, mappedCommittee, ok := splitTwoParts(string(committeeEntry.Value))
		if ok && mappedCommittee != "" &&
			(!sfidsEqual(committeeSFID, mappedCommittee) || (projectSFID != "" && mappedProject != "" && !sfidsEqual(projectSFID, mappedProject))) {
			return memberFail("committee_mismatch", errors.New("member reverse mapping names another v1 committee"))
		}
		// A reverse mapping written from a v1 record without
		// project_name__c has an empty project SFID, and the PATCH URL
		// needs one: take it from the committee mapping the committee SFID
		// was just checked against.
		if ok && mappedCommittee != "" && projectSFID == "" {
			projectSFID = mappedProject
		}
	case err != nil && !errors.Is(err, ErrKeyNotFound):
		return memberFail("committee_mapping_read", err)
	}

	member, outcome := fetchTargetMember(ctx, committeeUID, memberUID)
	if member == nil {
		return outcome
	}

	// The live path consumes a fresh v1→v2 marker as the echo of a v1 edit.
	// Only read it here: consuming it would hide that echo from the
	// deployment.
	pending, err := hasFreshPendingMarker(ctx, markerV1ToV2, markerOpUpdate, markerResourceCommitteeMember, memberUID)
	if err != nil {
		return memberFail("pending_marker_read", err)
	}
	if pending {
		return memberSkip(skipPendingV1ToV2Update)
	}

	memberSFID := contactSFID
	if memberSFID == "" {
		target, err := resolveCommitteeMemberV1Target(ctx, memberUID, projectSFID, committeeSFID, recordSFID, "")
		if err != nil {
			return memberFail("v1_target", err)
		}
		if target.AlreadyAbsent {
			return memberSkip(skipV1RecordDeleted)
		}
		memberSFID = target.ContactSFID
	}

	data := memberCreateDataFromMember(committeeUID, memberUID, member)
	votingUnset := v2MemberVotingUnset(data)
	_, hasOrg := data["organization"]
	withoutOrg := maps.Clone(data)
	delete(withoutOrg, "organization")
	payload, err := mapV2MemberUpdatePayload(ctx, withoutOrg)
	if err != nil {
		return memberFail("update_payload", err)
	}
	log := logger.With("member_uid", memberUID, "project_sfid", projectSFID, "committee_sfid", committeeSFID, "member_sfid", memberSFID)
	noop, diffs := v1CommitteeMemberPatchCheck(ctx, log, memberUID, committeeSFID, memberSFID, recordSFID, &payload, v2MemberOrgFromEventData(data), votingUnset)

	if dryRun {
		// A dry run never resolves the organization, so it compares every
		// other field and reports that the org was not.
		reason := ""
		if hasOrg {
			reason = "organization_not_compared"
		}
		if noop {
			return memberSyncOutcome{Outcome: memberSyncNoop, Reason: reason}
		}
		if projectSFID == "" {
			return memberFail("project_sfid_missing", errMemberProjectSFIDMissing)
		}
		return memberSyncOutcome{Outcome: memberSyncWouldUpdate, Reason: reason, DifferingFields: diffs}
	}
	if noop && !hasOrg {
		return memberSyncOutcome{Outcome: memberSyncNoop}
	}
	// A field other than the org differs, so a PATCH is certain: fail a
	// missing project before org resolution, which can create an org in v1.
	// When only the org is left to compare, the check before the PATCH
	// fails it once the org shows a PATCH is needed.
	if !noop && projectSFID == "" {
		return memberFail("project_sfid_missing", errMemberProjectSFIDMissing)
	}

	orgID, err := resolveOrgIDFromEventData(ctx, data)
	if err != nil {
		return memberOrgFailure("update_payload", err)
	}
	payload.OrganizationID = orgID
	// An unresolved org ("", including the conflict fallback) is omitted
	// from the PATCH and leaves the v1 account untouched. A resolved one is
	// checked again even when another field differs, because the check also
	// leaves out an org that would only replace the v1 account with one v2
	// does not hold apart from it (dropUnchangedV1Organization). With every
	// other field equal, the PATCH then depends on the org alone.
	orgNoop := orgID == "" || v1CommitteeMemberPatchIsNoop(ctx, log, memberUID, committeeSFID, memberSFID, recordSFID, &payload, v2MemberOrgFromEventData(data), votingUnset)
	if noop && orgNoop {
		return memberSyncOutcome{Outcome: memberSyncNoop}
	}
	// Org resolution can take most of orgResolutionTimeout; a v1 edit that
	// arrived meanwhile wins, as on the live path.
	if pending, err := hasFreshPendingMarker(ctx, markerV1ToV2, markerOpUpdate, markerResourceCommitteeMember, memberUID); err != nil {
		return memberFail("pending_marker_read", err)
	} else if pending {
		return memberSkip(skipPendingV1ToV2Update)
	}
	if projectSFID == "" {
		return memberFail("project_sfid_missing", errMemberProjectSFIDMissing)
	}
	// The PATCH half of syncCommitteeMemberUpdateToV1: the write is recorded
	// first so the no-op check of the next event cannot compare against a
	// replica that has not seen it.
	if err := recordV1CommitteeMemberWrite(ctx, memberUID); err != nil {
		return memberFail("record_write", err)
	}
	if err := updateV1CommitteeMember(ctx, projectSFID, committeeSFID, memberSFID, payload); err != nil {
		return memberFail("update", err)
	}
	return memberSyncOutcome{Outcome: memberSyncUpdated}
}

// hasFreshPendingMarker is the read half of consumePendingMarker: it reports
// a marker younger than pendingMarkerFreshness and never deletes it. An
// unparseable marker is stale, as there.
func hasFreshPendingMarker(ctx context.Context, dir markerDirection, op markerOp, res markerResource, identifier string) (bool, error) {
	entry, err := mappingStore.Get(ctx, pendingMarkerKey(dir, op, res, identifier))
	if errors.Is(err, ErrKeyNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	ts, err := strconv.ParseInt(string(entry.Value), 10, 64)
	if err != nil {
		return false, nil
	}
	return time.Since(time.Unix(ts, 0)) <= pendingMarkerFreshness, nil
}

// runSyncCommitteeMembers runs the job and logs the summary; it returns the
// process exit code.
func runSyncCommitteeMembers(ctx context.Context, input committeeMemberTargets, dryRun bool) int {
	logger.With("members", len(input.Targets), "duplicates", input.Duplicates, "dry_run", dryRun).
		InfoContext(ctx, "starting committee member sync")
	result := syncCommitteeMembers(ctx, input, dryRun)
	level := slog.LevelInfo
	if result.exitCode() != 0 {
		level = slog.LevelError
	}
	logger.Log(ctx, level, "committee member sync summary", result.logFields()...)
	return result.exitCode()
}
