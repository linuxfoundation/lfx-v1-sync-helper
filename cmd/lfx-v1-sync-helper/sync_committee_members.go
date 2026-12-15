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
// live "updated" path (syncCommitteeMemberUpdateToV1), both with current v2
// data and the final-delivery org fallback.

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
		"skipped", skipped, "failed", r.Failed, "interrupted", r.Interrupted,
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
// (withFinalCommitteeEventDelivery): a one-shot run has no redelivery, so an
// org that cannot be resolved syncs the member without an organization and
// logs the existing fallback WARN, exactly as the last JetStream delivery
// does. A dry run swaps in readOnlyMappingStore, never calls the v1 API and
// never resolves organizations (resolution can create an org in v1).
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
		memberCtx, cancel := context.WithTimeout(ctx, committeeEventsProcessingTimeout)
		outcome := syncOneCommitteeMember(withFinalCommitteeEventDelivery(memberCtx), target, dryRun)
		cancel()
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
		switch {
		case outcome.Err != nil:
			log.With(errKey, outcome.Err).ErrorContext(ctx, "committee member sync failed")
		case outcome.Outcome == memberSyncSkipped:
			log.WarnContext(ctx, "committee member sync skipped")
		default:
			log.InfoContext(ctx, "committee member sync done")
		}
	}
	return result
}

// syncOneCommitteeMember resolves and syncs one member. The committee
// mapping is resolved as the "created" event branch does; the member's
// reverse mapping picks the create or the update path.
func syncOneCommitteeMember(ctx context.Context, target committeeMemberTarget, dryRun bool) memberSyncOutcome {
	committeeUID, memberUID := target.CommitteeUID, target.MemberUID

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
	projectSFID, committeeSFID, ok := splitTwoParts(string(committeeEntry.Value))
	if !ok || projectSFID == "" || committeeSFID == "" {
		return memberSkip(skipCommitteeMappingInvalid)
	}

	reverseKey := "committee_member.uid." + memberUID
	reverse, reverseErr := getMappingEntryWithRetry(ctx, reverseKey)
	if reverseErr != nil && !errors.Is(reverseErr, ErrKeyNotFound) {
		return memberFail("member_mapping_read", reverseErr)
	}
	if reverseErr == nil && isTombstonedMapping(reverse.Value) {
		return memberSkip(skipMemberMappingTombstoned)
	}

	// Read the current v2 member before any path that would write. The
	// create path records a permanent create_deleted fence when the member
	// read 404s; an operator-supplied pair must not be able to do that, so a
	// missing member or a member of another committee stops here.
	member, _, err := fetchMemberForCreate(ctx, committeeUID, memberUID)
	if err != nil {
		var missing *committeeservice.NotFoundError
		if errors.As(err, &missing) {
			return memberSkip(skipV2MemberNotFound)
		}
		return memberFail("v2_member_read", err)
	}
	if member == nil || member.UID == nil || *member.UID != memberUID || member.CommitteeUID == nil || *member.CommitteeUID != committeeUID {
		return memberFail("committee_mismatch", errors.New("v2 member does not belong to the listed committee"))
	}

	if reverseErr == nil {
		return syncMappedCommitteeMember(ctx, committeeUID, memberUID, projectSFID, committeeSFID, string(reverse.Value), dryRun)
	}
	return syncUnmappedCommitteeMember(ctx, member, committeeUID, memberUID, projectSFID, committeeSFID, dryRun)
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
			return memberFail("create", err)
		}
		return memberCreateOutcome(ctx, memberUID, memberSyncReplayed)
	}

	email := strings.TrimSpace(stringPtrToString(member.Email))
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
		return memberFail("create", err)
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

// syncMappedCommitteeMember mirrors the "updated" event branch with the
// current v2 member as the event data.
func syncMappedCommitteeMember(ctx context.Context, committeeUID, memberUID, projectSFID, committeeSFID, reverseValue string, dryRun bool) memberSyncOutcome {
	mappedProject, mappedCommittee, recordSFID, contactSFID, ok := parseCommitteeMemberReverseMapping(reverseValue)
	if !ok {
		return memberSkip(skipMemberMappingInvalid)
	}
	if mappedProject != projectSFID || mappedCommittee != committeeSFID {
		return memberFail("committee_mismatch", errors.New("member reverse mapping names another v1 committee"))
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

	data, err := readMemberCreateData(ctx, committeeUID, memberUID)
	if err != nil {
		return memberFail("v2_member_read", err)
	}
	if data == nil {
		return memberSkip(skipV2MemberNotFound)
	}

	log := logger.With("member_uid", memberUID, "project_sfid", projectSFID, "committee_sfid", committeeSFID, "member_sfid", memberSFID)
	if dryRun {
		// Organization resolution can create an org in v1, so a dry run
		// compares every other field and reports that the org was not.
		_, hasOrg := data["organization"]
		withoutOrg := maps.Clone(data)
		delete(withoutOrg, "organization")
		payload, err := mapV2MemberUpdatePayload(ctx, withoutOrg)
		if err != nil {
			return memberFail("update_payload", err)
		}
		reason := ""
		if hasOrg {
			reason = "organization_not_compared"
		}
		if v1CommitteeMemberPatchIsNoop(ctx, log, memberUID, committeeSFID, memberSFID, recordSFID, payload, v2MemberVotingUnset(data)) {
			return memberSyncOutcome{Outcome: memberSyncNoop, Reason: reason}
		}
		return memberSyncOutcome{Outcome: memberSyncWouldUpdate, Reason: reason}
	}

	// Resolve the org once for the no-op check and the update itself, so an
	// org created by the first resolution is not looked up again on a
	// lagging replica and created twice.
	ctx = withOrgResolutionMemo(ctx)
	payload, err := mapV2MemberUpdatePayload(ctx, data)
	if err != nil {
		return memberFail("update_payload", err)
	}
	if v1CommitteeMemberPatchIsNoop(ctx, log, memberUID, committeeSFID, memberSFID, recordSFID, payload, v2MemberVotingUnset(data)) {
		return memberSyncOutcome{Outcome: memberSyncNoop}
	}
	if err := syncCommitteeMemberUpdateToV1(ctx, memberUID, projectSFID, committeeSFID, memberSFID, recordSFID, data); err != nil {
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
