// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

// --backfill-committee-members (lfx-self-serve-ops#2100) re-emits v1
// platform-community__c rows that have no committee_member.sfid.* mapping but
// whose committee is mapped. Like --backfill-committees it re-PUTs the existing
// v1-objects value, so the running deployment's KV consumer
// (handleCommitteeMemberUpdate) does the create.
//
// Most of these members were rejected by committee-service because their
// committee requires an organization (enable_voting or business_email_required)
// and the member has none, has a non-B2B org without a domain, or its v1 org
// lookup failed. The handler ACKs that 400, so the member is never retried.
// With --relax-committee-settings, each such committee is processed alone:
// record the current v2 settings in a durable hold (committee_settings_hold.go),
// turn off the blocking settings, re-emit the members, wait for their mappings,
// then restore the recorded values even if an earlier step failed. A later run
// first restores every hold an interrupted run left behind.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	sfutil "github.com/linuxfoundation/lfx-v1-sync-helper/internal/sfid"
	committeeservice "github.com/linuxfoundation/lfx-v2-committee-service/gen/committee_service"
	"github.com/nats-io/nats.go/jetstream"
	"golang.org/x/time/rate"
)

const (
	committeeMemberObjectSubject       = "$KV.v1-objects.platform-community__c.*"
	committeeMemberObjectSubjectPrefix = "$KV.v1-objects.platform-community__c."
	committeeMemberObjectKeyPrefix     = "platform-community__c."
	committeeMemberSFIDMappingPrefix   = "committee_member.sfid."

	defaultMemberSettleTimeout  = 3 * time.Minute
	memberSettlePollInterval    = 2 * time.Second
	committeeSettingMaxAttempts = 3
)

// Member causes. The first three, committee_not_in_v2 and
// settings_read_error are reported only and never emitted.
const (
	memberCauseDeletedCommittee  = "deleted_committee"
	memberCauseCommitteeUnmapped = "committee_unmapped"
	memberCauseDuplicateContact  = "duplicate_contact"
	memberCauseCommitteeNotInV2  = "committee_not_in_v2"
	memberCauseSettingsReadError = "settings_read_error"
	memberCauseOrgMissing        = "org_missing"
	memberCauseOrgNotB2BNoDomain = "org_not_b2b_no_domain"
	memberCauseOrgLookupFailed   = "org_lookup_failed"
	memberCauseOrgLookupError    = "org_lookup_error"
	memberCauseNotBlocked        = "not_blocked"
)

// memberCauseOrder fixes the order of the per-cause summary fields.
var memberCauseOrder = []string{
	memberCauseOrgMissing, memberCauseOrgNotB2BNoDomain, memberCauseOrgLookupFailed, memberCauseNotBlocked, memberCauseOrgLookupError,
	memberCauseDeletedCommittee, memberCauseCommitteeUnmapped, memberCauseDuplicateContact, memberCauseCommitteeNotInV2,
	memberCauseSettingsReadError,
}

// memberCauseBlocked reports whether a cause needs the committee's settings relaxed.
func memberCauseBlocked(cause string) bool {
	return cause == memberCauseOrgMissing || cause == memberCauseOrgNotB2BNoDomain || cause == memberCauseOrgLookupFailed
}

type backfillCommitteeMembersOptions struct {
	dryRun          bool
	relaxSettings   bool
	committees      []string // committee SFIDs (15 or 18 chars) or v2 UIDs; empty means all
	excludeProjects []string // project SFIDs (15 or 18 chars)
	limit           int      // committees; 0 = unlimited
	emitRate        float64
	settleTimeout   time.Duration
	// runOwner is the lease owner of a live run, recorded in every hold it
	// writes so its own restore never touches a hold another run replaced.
	runOwner string
}

// memberRow is a platform-community__c row that passed the live handler's pre-filters.
type memberRow struct {
	key           string
	sfid          string
	committeeSFID string
	contactSFID   string
	// email is the trimmed, lowercased contactemail__c.
	email       string
	accountSFID string
	projectSFID string
	cause       string
}

// memberCommittee groups the unmapped members of one mapped committee.
type memberCommittee struct {
	sfid        string
	uid         string
	projectSFID string
	// projectKnown is set when projectSFID comes from the committee's own v1
	// row; otherwise it is a member row's value, kept only for logging.
	projectKnown          bool
	enableVoting          bool
	businessEmailRequired bool
	members               []memberRow
}

func (c *memberCommittee) causeCounts() map[string]int {
	counts := map[string]int{}
	for _, m := range c.members {
		counts[m.cause]++
	}
	return counts
}

type backfillCommitteeMembersResult struct {
	dryRun bool
	// memberSource is how member rows were read: memberSourceScan (the full
	// v1-objects scan) or memberSourceV1DB (--committee, scoped reads).
	memberSource string

	// skippedNotInKV and skippedInvalidKey count scoped reads only: a v1
	// database row with no v1-objects entry, or whose SFID is not a valid key.
	skippedNotInKV    int
	skippedInvalidKey int

	scanned            int
	skippedEmptyValue  int
	skippedUndecodable int
	skippedSoftDeleted int
	skippedV2Authored  int
	skippedNoSFID      int
	skippedBlankEmail  int
	skippedNoCommittee int
	skippedMapped      int
	skippedTombstoned  int
	candidates         int
	causes             map[string]int
	committees         int
	committeesFiltered int

	committeesProcessed      int
	committeesRelaxed        int
	committeesSkippedBlocked int
	skippedBlockedMembers    int
	skippedLimit             int
	emitted                  int
	settled                  int
	unsettled                int
	emitSkipped              int
	holdsPending             int
	holdsResumed             int
	restoreFailures          int
	verified                 int
	verifyMismatches         int
	errors                   int
}

func (r *backfillCommitteeMembersResult) logFields() []any {
	fields := []any{
		"dry_run", r.dryRun,
		"member_source", r.memberSource,
		"scanned", r.scanned,
		"candidates", r.candidates,
		"committees", r.committees,
		"committees_filtered", r.committeesFiltered,
		"committees_processed", r.committeesProcessed,
		"committees_relaxed", r.committeesRelaxed,
		"committees_skipped_blocked", r.committeesSkippedBlocked,
		"skipped_blocked_members", r.skippedBlockedMembers,
		"skipped_limit", r.skippedLimit,
		"emitted", r.emitted,
		"settled", r.settled,
		"unsettled", r.unsettled,
		"emit_skipped", r.emitSkipped,
		"holds_pending", r.holdsPending,
		"holds_resumed", r.holdsResumed,
		"restore_failures", r.restoreFailures,
		"verified", r.verified,
		"verify_mismatches", r.verifyMismatches,
		"errors", r.errors,
		"skipped_empty_value", r.skippedEmptyValue,
		"skipped_undecodable", r.skippedUndecodable,
		"skipped_soft_deleted", r.skippedSoftDeleted,
		"skipped_v2_authored", r.skippedV2Authored,
		"skipped_no_sfid", r.skippedNoSFID,
		"skipped_blank_email", r.skippedBlankEmail,
		"skipped_no_committee", r.skippedNoCommittee,
		"skipped_mapped", r.skippedMapped,
		"skipped_tombstoned", r.skippedTombstoned,
		"skipped_not_in_kv", r.skippedNotInKV,
		"skipped_invalid_key", r.skippedInvalidKey,
	}
	for _, cause := range memberCauseOrder {
		fields = append(fields, "cause_"+cause, r.causes[cause])
	}
	return fields
}

func (r *backfillCommitteeMembersResult) recordSkip(reason string) {
	switch reason {
	case "empty_value":
		r.skippedEmptyValue++
	case "undecodable":
		r.skippedUndecodable++
	case "soft_deleted":
		r.skippedSoftDeleted++
	case "v2_authored":
		r.skippedV2Authored++
	case "no_sfid":
		r.skippedNoSFID++
	case "blank_email":
		r.skippedBlankEmail++
	case "no_committee":
		r.skippedNoCommittee++
	}
}

// Seams for tests: every network-dependent step goes through one of these.
var (
	memberBackfillLookupOrgFn       = lookupV1MemberOrg
	memberBackfillIsB2BOrgFn        = isB2BOrgAccount
	reEmitCommitteeMemberV1ObjectFn = reEmitCommitteeMemberV1Object
	lookupCommitteeMemberMappingFn  = lookupCommitteeMemberMapping
	listMappingsWithPrefixFn        = listMappingsWithPrefix
	updateCommitteeBaseFn           = updateCommitteeBaseAPI
	updateCommitteeSettingsFn       = updateCommitteeSettingsAPI
)

// backfillCommitteeMembers runs the dry run or the live pass.
func backfillCommitteeMembers(ctx context.Context, opts backfillCommitteeMembersOptions) (res backfillCommitteeMembersResult, err error) {
	res = backfillCommitteeMembersResult{dryRun: opts.dryRun, causes: map[string]int{}}

	if opts.emitRate <= 0 {
		return res, fmt.Errorf("--emit-rate must be greater than 0, got %v", opts.emitRate)
	}
	if opts.limit < 0 {
		return res, fmt.Errorf("--limit must be 0 (unlimited) or greater, got %d", opts.limit)
	}
	if opts.settleTimeout <= 0 {
		return res, fmt.Errorf("--settle-timeout must be greater than 0, got %v", opts.settleTimeout)
	}
	if opts.dryRun {
		warnIfMemberBackfillRunning(ctx)
	}
	if cfg.Auth0ClientID == "" {
		return res, fmt.Errorf("AUTH0_CLIENT_ID is not set — shouldSkipSync cannot recognize v2-authored rows without it")
	}

	opTimeout := cfg.NATSFetchMaxWait
	if opTimeout <= 0 {
		opTimeout = defaultNATSFetchMaxWait
	}

	// Only one live run at a time: resume below assumes every unrestored hold
	// was abandoned. The lease is taken before the holds are listed, so no
	// other run can add a hold this run does not see. Losing the lease cancels
	// the run; the committee in progress is still restored on a detached
	// context. Dry runs only read, so they take no lease.
	if !opts.dryRun {
		lease, err := acquireMemberBackfillLock(ctx)
		if err != nil {
			return res, err
		}
		defer lease.Release(context.WithoutCancel(ctx))
		opts.runOwner = lease.owner
		runCtx, cancelRun := context.WithCancel(ctx)
		defer cancelRun()
		go func() {
			select {
			case <-lease.Lost:
				cancelRun()
			case <-runCtx.Done():
			}
		}()
		ctx = runCtx
	}

	// A run that stops early (SIGTERM, a lost lease, a restore or scan
	// failure) still logs its summary, marked interrupted, so the log shows
	// what it did before the abort. verify_skipped counts the restored or
	// relaxed committees whose verification did not run.
	summaryMsg := "committee member backfill summary"
	if opts.dryRun {
		summaryMsg = "committee member backfill dry run"
	}
	summaryLogged := false
	unverified := 0
	defer func() {
		if summaryLogged || err == nil {
			return
		}
		logger.With(res.logFields()...).With("interrupted", true, "interrupted_reason", err.Error(), "verify_skipped", unverified).
			InfoContext(context.WithoutCancel(ctx), summaryMsg)
	}()

	holds, err := listCommitteeSettingsHolds(ctx)
	if err != nil {
		return res, err
	}
	var pending []*committeeSettingsHold
	for _, h := range holds {
		if h.hold.State != holdStateRestored {
			pending = append(pending, h.hold)
			res.holdsPending++
			logger.With("committee_uid", h.hold.CommitteeUID, "committee_sfid", h.hold.CommitteeSFID, "state", h.hold.State,
				"created_at", h.hold.CreatedAt, "hold_age", time.Since(h.hold.CreatedAt).Round(time.Second).String()).
				WarnContext(ctx, "committee settings hold from an earlier run is not restored")
		}
	}

	if !opts.dryRun {
		// Resume: restore every hold an interrupted run left behind before
		// starting anything new, and before members are classified: a
		// committee still relaxed by an interrupted run would otherwise read
		// as not requiring an org, and its members would be re-emitted without
		// relaxing. Each restore runs on a detached, bounded context like the
		// per-committee restore, so a SIGTERM or lost lease cannot cut it
		// short. One failure does not stop the others from being restored, but
		// the run does not start new committees while any hold is unrestored.
		var resumeFailures []string
		for _, h := range holds {
			if h.hold.State == holdStateRestored {
				continue
			}
			// Finish the restore in progress, but start no more once the run
			// is cancelled (SIGTERM or a lost lease): the remaining holds are
			// durable and the next run restores them.
			if ctx.Err() != nil {
				break
			}
			restoreCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), committeeRestoreTimeout)
			// The lease owner recovers holds from any earlier run.
			err := restoreCommitteeSettings(restoreCtx, h.hold.CommitteeUID, "")
			cancel()
			if err != nil {
				res.restoreFailures++
				resumeFailures = append(resumeFailures, h.hold.CommitteeUID)
				logger.With(errKey, err, "committee_uid", h.hold.CommitteeUID, "committee_sfid", h.hold.CommitteeSFID).
					ErrorContext(ctx, "failed to restore committee settings from an earlier run")
				continue
			}
			res.holdsResumed++
			unverified++
		}
		if len(resumeFailures) > 0 {
			return res, fmt.Errorf("%w for %d committee(s) from an earlier run: %s; re-run to retry, or fix the committee's v2 settings by hand and release its hold with --abandon-hold",
				errCommitteeRestoreFailed, len(resumeFailures), strings.Join(resumeFailures, ", "))
		}
		if ctx.Err() != nil {
			return res, ctx.Err()
		}
		// Verify the resumed holds now, before any committee is processed: a
		// committee relaxed again below replaces its hold with one that
		// records the current v1 values, so a v1 edit made while the earlier
		// hold was held would no longer show as a mismatch at the end of the
		// run.
		var resumed []string
		for _, h := range pending {
			resumed = append(resumed, h.CommitteeUID)
		}
		if unverified, err = verifyCommitteeSettingsHolds(ctx, resumed, &res); err != nil {
			return res, err
		}
	}

	// Mappings first: a scoped read resolves --committee UIDs through them.
	memberMappings, err := listMappingsWithPrefixFn(ctx, committeeMemberSFIDMappingPrefix)
	if err != nil {
		return res, fmt.Errorf("failed to list committee member mappings: %w", err)
	}
	committeeMappings, err := listMappingsWithPrefixFn(ctx, committeeSFIDMappingKeyPrefix)
	if err != nil {
		return res, fmt.Errorf("failed to list committee mappings: %w", err)
	}
	committeeLive, committeeTombstoned := splitCommitteeMappings(committeeMappings)
	objects, err := loadMemberObjects(ctx, opts, committeeLive, opTimeout, &res)
	if err != nil {
		return res, fmt.Errorf("failed to read v1 committee member objects: %w", err)
	}

	rows := selectMemberCandidates(ctx, objects, memberMappings, &res)
	committees := groupMemberCandidates(rows, committeeLive, committeeTombstoned, &res)
	committees = filterMemberCommittees(ctx, committees, opts, &res)
	classifyMemberCommittees(ctx, committees, &res)
	// Classification stops at a cancellation without counting the cut-short
	// read in errors; end the run as interrupted.
	if ctx.Err() != nil {
		return res, ctx.Err()
	}
	for _, c := range committees {
		counts := c.causeCounts()
		fields := []any{
			"committee_sfid", c.sfid, "committee_uid", c.uid, "project_sfid", c.projectSFID,
			"enable_voting", c.enableVoting, "business_email_required", c.businessEmailRequired,
			"members", len(c.members),
		}
		for _, cause := range memberCauseOrder {
			if counts[cause] > 0 {
				fields = append(fields, "cause_"+cause, counts[cause])
			}
		}
		logger.With(fields...).InfoContext(ctx, "committee with unmapped v1 members")
	}

	if opts.dryRun {
		// Predict --limit the way the live loop applies it.
		wouldProcess := 0
		for _, c := range committees {
			if memberCommitteeEmits(c, opts.relaxSettings) {
				wouldProcess++
				if opts.limit > 0 && wouldProcess > opts.limit {
					res.skippedLimit++
				}
			}
		}
		summaryLogged = true
		logger.With(res.logFields()...).InfoContext(ctx, summaryMsg)
		if res.errors > 0 {
			return res, fmt.Errorf("dry run found %d errors", res.errors)
		}
		return res, nil
	}

	limiter := rate.NewLimiter(rate.Limit(opts.emitRate), 1)
	var touched []string
	for _, c := range committees {
		// --limit counts committees with members to re-emit; a committee
		// skipped anyway (only blocked members, no --relax-committee-settings)
		// is still counted in committees_skipped_blocked.
		if opts.limit > 0 && res.committeesProcessed >= opts.limit && memberCommitteeEmits(c, opts.relaxSettings) {
			res.skippedLimit++
			continue
		}
		relaxed, err := processMemberCommittee(ctx, c, opts, limiter, &res)
		if relaxed {
			touched = append(touched, c.uid)
			unverified++
		}
		if errors.Is(err, errCommitteeRestoreFailed) {
			res.restoreFailures++
			logger.With(errKey, err, "committee_uid", c.uid, "committee_sfid", c.sfid).
				ErrorContext(ctx, "committee settings restore failed; stopping the run, re-run to restore")
			return res, err
		}
		if err != nil {
			res.errors++
			logger.With(errKey, err, "committee_uid", c.uid, "committee_sfid", c.sfid).
				ErrorContext(ctx, "committee member backfill failed for committee")
		}
		if ctx.Err() != nil {
			return res, ctx.Err()
		}
	}

	// Verification reads v2 and v1; a cancelled run skips it (the summary
	// reports verify_skipped).
	if ctx.Err() != nil {
		return res, ctx.Err()
	}
	// Resumed holds were verified before the loop; only this run's holds
	// are verified here.
	if unverified, err = verifyCommitteeSettingsHolds(ctx, touched, &res); err != nil {
		return res, err
	}

	summaryLogged = true
	logger.With(res.logFields()...).InfoContext(ctx, summaryMsg)
	switch {
	case res.errors > 0:
		return res, fmt.Errorf("committee member backfill finished with %d errors", res.errors)
	case res.unsettled > 0:
		return res, fmt.Errorf("%d re-emitted members did not get a mapping; check the deployment logs for \"failed to sync committee member\"", res.unsettled)
	case res.verifyMismatches > 0:
		return res, fmt.Errorf("%d committees do not match their recorded settings", res.verifyMismatches)
	}
	return res, nil
}

// evaluateMemberRow applies handleKVPut's and handleCommitteeMemberUpdate's
// pre-filters, in their order, so the pass never counts or emits a row the
// live consumer would drop.
func evaluateMemberRow(ctx context.Context, key string, raw []byte) (memberRow, string) {
	if len(raw) == 0 {
		return memberRow{}, "empty_value"
	}
	data, err := decodeV1CommitteeRow(raw)
	if err != nil {
		return memberRow{}, "undecodable"
	}
	if v1RowIsSoftDeleted(data) {
		return memberRow{}, "soft_deleted"
	}
	if shouldSkipSync(ctx, data) {
		return memberRow{}, "v2_authored"
	}
	sfid, _ := data["sfid"].(string)
	if sfid == "" {
		return memberRow{}, "no_sfid"
	}
	email, _ := data["contactemail__c"].(string)
	if email == "" {
		return memberRow{}, "blank_email"
	}
	committeeSFID, _ := data["collaboration_name__c"].(string)
	if committeeSFID == "" {
		return memberRow{}, "no_committee"
	}
	contactSFID, _ := data["contact_name__c"].(string)
	accountSFID, _ := data["account__c"].(string)
	projectSFID, _ := data["project_name__c"].(string)
	return memberRow{
		key:           key,
		sfid:          sfid,
		committeeSFID: committeeSFID,
		contactSFID:   strings.TrimSpace(contactSFID),
		email:         normalizeMemberEmail(email),
		accountSFID:   strings.TrimSpace(accountSFID),
		projectSFID:   strings.TrimSpace(projectSFID),
	}, ""
}

// normalizeMemberEmail trims and lowercases a member email for duplicate
// detection.
func normalizeMemberEmail(email string) string {
	return strings.ToLower(strings.TrimSpace(email))
}

// memberContactKey and memberEmailKey identify a membership by committee and
// contact, or by committee and normalized email. Either is empty when its
// part is blank, and an empty key never matches.
func memberContactKey(committeeSFID, contactSFID string) string {
	if committeeSFID == "" || contactSFID == "" {
		return ""
	}
	return committeeSFID + ":" + contactSFID
}

func memberEmailKey(committeeSFID, email string) string {
	if committeeSFID == "" || email == "" {
		return ""
	}
	return committeeSFID + ":" + email
}

// memberRowKeys returns the sfid and the committee+contact and
// committee+email keys of a v1 member row that is not soft-deleted, or empty
// values.
func memberRowKeys(raw []byte) (sfid, contactKey, emailKey string) {
	data, err := decodeV1CommitteeRow(raw)
	if err != nil || v1RowIsSoftDeleted(data) {
		return "", "", ""
	}
	sfid, _ = data["sfid"].(string)
	if sfid == "" {
		return "", "", ""
	}
	committeeSFID, _ := data["collaboration_name__c"].(string)
	contactSFID, _ := data["contact_name__c"].(string)
	email, _ := data["contactemail__c"].(string)
	return sfid, memberContactKey(committeeSFID, strings.TrimSpace(contactSFID)), memberEmailKey(committeeSFID, normalizeMemberEmail(email))
}

// splitCommitteeMappings turns committee.sfid.* mappings into live
// (sfid -> uid) and tombstoned sets.
func splitCommitteeMappings(mappings map[string][]byte) (map[string]string, map[string]struct{}) {
	live := map[string]string{}
	tombstoned := map[string]struct{}{}
	for key, value := range mappings {
		sfid := strings.TrimPrefix(key, committeeSFIDMappingKeyPrefix)
		switch {
		case len(value) == 0:
		case isTombstonedMapping(value):
			tombstoned[sfid] = struct{}{}
		default:
			live[sfid] = string(value)
		}
	}
	return live, tombstoned
}

// selectMemberCandidates returns the rows with no live or tombstoned member
// mapping. Rows that already have a live mapping are kept as committee+contact
// and committee+email keys so a second v1 row for the same person can be
// reported as a duplicate. committee-service allows one member per email per
// committee (a second create is rejected with a 409), and one person can have
// two v1 contacts with the same email on a committee.
func selectMemberCandidates(ctx context.Context, objects, memberMappings map[string][]byte, res *backfillCommitteeMembersResult) []memberRow {
	res.scanned = len(objects)
	mapped := map[string]bool{}
	markMapped := func(keys ...string) {
		for _, key := range keys {
			if key != "" {
				mapped[key] = true
			}
		}
	}
	var unmapped []memberRow
	for subject, raw := range objects {
		if !strings.HasPrefix(subject, committeeMemberObjectSubjectPrefix) {
			continue
		}
		key := committeeMemberObjectKeyPrefix + strings.TrimPrefix(subject, committeeMemberObjectSubjectPrefix)
		row, reason := evaluateMemberRow(ctx, key, raw)
		if reason != "" {
			res.recordSkip(reason)
			// A row that is not re-emitted (for example one written by this
			// service) can still be a live membership that a second row for
			// the same contact would duplicate.
			if sfid, contactKey, emailKey := memberRowKeys(raw); sfid != "" {
				if mapping := memberMappings[committeeMemberSFIDMappingPrefix+sfid]; len(mapping) > 0 && !isTombstonedMapping(mapping) {
					markMapped(contactKey, emailKey)
				}
			}
			continue
		}
		mapping, ok := memberMappings[committeeMemberSFIDMappingPrefix+row.sfid]
		switch {
		case ok && isTombstonedMapping(mapping):
			res.skippedTombstoned++
		case ok && len(mapping) > 0:
			res.skippedMapped++
			markMapped(memberContactKey(row.committeeSFID, row.contactSFID), memberEmailKey(row.committeeSFID, row.email))
		default:
			unmapped = append(unmapped, row)
		}
	}
	sort.Slice(unmapped, func(i, j int) bool { return unmapped[i].sfid < unmapped[j].sfid })

	// A second unmapped row for the same committee and contact, or the same
	// committee and email, would be rejected as a duplicate member, so only the
	// first one (by sfid) is a candidate.
	var rows []memberRow
	for _, row := range unmapped {
		contactKey := memberContactKey(row.committeeSFID, row.contactSFID)
		emailKey := memberEmailKey(row.committeeSFID, row.email)
		if (contactKey != "" && mapped[contactKey]) || (emailKey != "" && mapped[emailKey]) {
			row.cause = memberCauseDuplicateContact
		} else {
			markMapped(contactKey, emailKey)
		}
		rows = append(rows, row)
	}
	res.candidates = len(rows)
	return rows
}

// groupMemberCandidates groups candidates by mapped committee. Members of
// deleted or unmapped committees and duplicates are counted, not grouped.
func groupMemberCandidates(rows []memberRow, committeeLive map[string]string, committeeTombstoned map[string]struct{}, res *backfillCommitteeMembersResult) []*memberCommittee {
	bySFID := map[string]*memberCommittee{}
	for _, row := range rows {
		switch {
		case row.cause == memberCauseDuplicateContact:
		case hasKey(committeeTombstoned, row.committeeSFID):
			row.cause = memberCauseDeletedCommittee
		case committeeLive[row.committeeSFID] == "":
			row.cause = memberCauseCommitteeUnmapped
		}
		if row.cause != "" {
			res.causes[row.cause]++
			continue
		}
		c := bySFID[row.committeeSFID]
		if c == nil {
			// The member row's project is only a placeholder for logging;
			// resolveMemberCommitteeProjects reads the committee's own.
			c = &memberCommittee{sfid: row.committeeSFID, uid: committeeLive[row.committeeSFID], projectSFID: row.projectSFID}
			bySFID[row.committeeSFID] = c
		}
		c.members = append(c.members, row)
	}
	committees := make([]*memberCommittee, 0, len(bySFID))
	for _, c := range bySFID {
		committees = append(committees, c)
	}
	sort.Slice(committees, func(i, j int) bool { return committees[i].sfid < committees[j].sfid })
	res.committees = len(committees)
	return committees
}

func hasKey(set map[string]struct{}, key string) bool {
	_, ok := set[key]
	return ok
}

// resolveMemberCommitteeProjects sets each committee's project from its own
// v1 row (platform-collaboration__c project_name__c). A member row's
// project_name__c can be blank or stale, and --exclude-project must not let a
// committee through on it. The project is also recorded in the committee's
// settings hold, so it is read on every run. A read error is counted in
// errors only when excluding is set, since only --exclude-project depends on
// it; otherwise it is logged and the member row's project stays as the
// hold's project_sfid.
func resolveMemberCommitteeProjects(ctx context.Context, committees []*memberCommittee, excluding bool, res *backfillCommitteeMembersResult) {
	for _, c := range committees {
		data, exists, err := fetchV1CommitteeData(ctx, c.sfid)
		if err != nil {
			log := logger.With(errKey, err, "committee_uid", c.uid, "committee_sfid", c.sfid)
			if excluding {
				res.errors++
				log.ErrorContext(ctx, "failed to read the v1 committee; its project is unknown")
			} else {
				log.With("project_sfid", c.projectSFID).
					WarnContext(ctx, "failed to read the v1 committee; keeping the member row's project, no --exclude-project depends on it")
			}
			continue
		}
		project, _ := data["project_name__c"].(string)
		if project = strings.TrimSpace(project); exists && project != "" {
			c.projectSFID, c.projectKnown = project, true
		}
	}
}

// normalizeSFIDFilter turns a 15- or 18-char Salesforce ID into its canonical
// 18-char form; anything else (a v2 UID) is returned as is.
func normalizeSFIDFilter(id string) string {
	if normalized, err := sfutil.Normalize18(id); err == nil {
		return normalized
	}
	return id
}

// filterMemberCommittees applies --committee, then reads the project of each
// committee left from its own v1 row (resolveMemberCommitteeProjects) and
// applies --exclude-project. SFIDs are compared in their 18-char form. While
// --exclude-project is set, a committee whose project could not be read is
// left out. A filter value that matches no committee with unmapped members is
// logged.
func filterMemberCommittees(ctx context.Context, committees []*memberCommittee, opts backfillCommitteeMembersOptions, res *backfillCommitteeMembersResult) []*memberCommittee {
	include := map[string]bool{}
	for _, id := range opts.committees {
		include[normalizeSFIDFilter(id)] = false
	}
	exclude := map[string]bool{}
	for _, id := range opts.excludeProjects {
		exclude[normalizeSFIDFilter(id)] = false
	}
	var included []*memberCommittee
	for _, c := range committees {
		matched := len(include) == 0
		for _, id := range []string{normalizeSFIDFilter(c.sfid), c.uid} {
			if _, ok := include[id]; ok {
				include[id], matched = true, true
			}
		}
		if !matched {
			res.committeesFiltered++
			continue
		}
		included = append(included, c)
	}
	resolveMemberCommitteeProjects(ctx, included, len(exclude) > 0, res)
	var kept []*memberCommittee
	for _, c := range included {
		if len(exclude) > 0 {
			if !c.projectKnown {
				res.committeesFiltered++
				logger.With("committee_uid", c.uid, "committee_sfid", c.sfid).
					WarnContext(ctx, "committee project is unknown; leaving the committee out because --exclude-project is set")
				continue
			}
			if project := normalizeSFIDFilter(c.projectSFID); hasKeyBool(exclude, project) {
				exclude[project] = true
				res.committeesFiltered++
				continue
			}
		}
		kept = append(kept, c)
	}
	for flag, values := range map[string]map[string]bool{"--committee": include, "--exclude-project": exclude} {
		for id, matched := range values {
			if !matched {
				logger.With("flag", flag, "value", id).
					WarnContext(ctx, "filter value matched no committee with unmapped members")
			}
		}
	}
	return kept
}

func hasKeyBool(set map[string]bool, key string) bool {
	_, ok := set[key]
	return ok
}

// memberCommitteeEmits reports whether a live run would re-emit any of the
// committee's members.
func memberCommitteeEmits(c *memberCommittee, relaxSettings bool) bool {
	for _, m := range c.members {
		if m.cause == memberCauseNotBlocked || (relaxSettings && memberCauseBlocked(m.cause)) {
			return true
		}
	}
	return false
}

// classifyMemberCommittees reads each committee's current v2 settings and
// gives every member its cause. It stops once ctx is cancelled, leaving the
// rest unclassified, and does not count a read the cancellation cut short in
// errors: the caller ends the run as interrupted.
func classifyMemberCommittees(ctx context.Context, committees []*memberCommittee, res *backfillCommitteeMembersResult) {
	for _, c := range committees {
		if ctx.Err() != nil {
			return
		}
		enableVoting, businessEmailRequired, err := readCommitteeOrgSettings(ctx, c.uid)
		var notFound *committeeservice.NotFoundError
		if errors.As(err, &notFound) {
			for i := range c.members {
				c.members[i].cause = memberCauseCommitteeNotInV2
			}
		} else if err != nil {
			if ctx.Err() != nil {
				return
			}
			// Counted in errors as well as in its own cause, so the per-committee
			// report does not read as a committee missing from v2.
			res.errors++
			logger.With(errKey, err, "committee_uid", c.uid, "committee_sfid", c.sfid).
				ErrorContext(ctx, "failed to read committee settings; leaving its members unclassified")
			for i := range c.members {
				c.members[i].cause = memberCauseSettingsReadError
				res.causes[memberCauseSettingsReadError]++
			}
			continue
		}
		c.enableVoting, c.businessEmailRequired = enableVoting, businessEmailRequired
		requiresOrg := enableVoting || businessEmailRequired
		for i := range c.members {
			if c.members[i].cause == "" {
				c.members[i].cause = classifyMemberOrg(ctx, c.members[i], requiresOrg, res)
			}
			if ctx.Err() != nil {
				return
			}
			res.causes[c.members[i].cause]++
		}
	}
}

// readCommitteeOrgSettings returns the two settings that make committee-service
// require a member organization. A committee with no settings record has
// business_email_required off.
func readCommitteeOrgSettings(ctx context.Context, uid string) (bool, bool, error) {
	base, _, err := fetchCommitteeBase(ctx, uid)
	if err != nil {
		return false, false, err
	}
	if base == nil {
		return false, false, fmt.Errorf("empty committee base response for %s", uid)
	}
	settings, _, err := fetchCommitteeSettings(ctx, uid)
	var notFound *committeeservice.NotFoundError
	if errors.As(err, &notFound) {
		return base.EnableVoting, false, nil
	}
	if err != nil {
		return false, false, err
	}
	return base.EnableVoting, settings.BusinessEmailRequired, nil
}

// classifyMemberOrg mirrors the org mapping in
// mapV1DataToCommitteeMemberCreatePayload and committee-service's
// org-required check: an org passes when it is a B2B org or has a domain.
func classifyMemberOrg(ctx context.Context, row memberRow, requiresOrg bool, res *backfillCommitteeMembersResult) string {
	if !requiresOrg {
		return memberCauseNotBlocked
	}
	if row.accountSFID == "" {
		return memberCauseOrgMissing
	}
	org, err := memberBackfillLookupOrgFn(ctx, row.accountSFID)
	if err != nil {
		if ctx.Err() != nil {
			// Cut short by cancellation; the run ends as interrupted.
			return memberCauseOrgLookupError
		}
		if !errors.Is(err, errV1OrgUnresolved) {
			// A database error is not evidence that the org is missing: with
			// the settings relaxed the live handler would create the member
			// without an org it may have. Leave it for a later run.
			res.errors++
			logger.With(errKey, err, "member_sfid", row.sfid, "account_sfid", row.accountSFID).
				ErrorContext(ctx, "v1 organization lookup failed; skipping member")
			return memberCauseOrgLookupError
		}
		return memberCauseOrgLookupFailed
	}
	// Same conversion as the live mapper: a domain it cannot turn into a
	// website is sent as no website.
	if parseWebsiteURL(org.Domain) != "" {
		return memberCauseNotBlocked
	}
	// The live mapper sends org.ID, which lookupV1MemberOrg may have
	// replaced with a B2B-backed account.
	orgID := org.ID
	if orgID == "" {
		orgID = row.accountSFID
	}
	isB2B, err := memberBackfillIsB2BOrgFn(ctx, orgID)
	if err != nil {
		if ctx.Err() != nil {
			return memberCauseOrgLookupError
		}
		res.errors++
		logger.With(errKey, err, "member_sfid", row.sfid, "account_sfid", row.accountSFID).
			ErrorContext(ctx, "failed to check B2B org account; skipping member")
		return memberCauseOrgLookupError
	}
	if isB2B {
		return memberCauseNotBlocked
	}
	return memberCauseOrgNotB2BNoDomain
}

// isB2BOrgAccount reports whether the account is a live member org in the
// salesforce_b2b-Account replica, which is what a v2 b2b_org is built from.
func isB2BOrgAccount(ctx context.Context, accountSFID string) (bool, error) {
	candidates := []string{accountSFID}
	if normalized, err := sfutil.Normalize18(accountSFID); err == nil && normalized != accountSFID {
		candidates = append(candidates, normalized)
	}
	for _, sfid := range candidates {
		entry, err := v1KV.Get(ctx, "salesforce_b2b-Account."+sfid)
		if errors.Is(err, jetstream.ErrKeyNotFound) || errors.Is(err, jetstream.ErrKeyDeleted) {
			continue
		}
		if err != nil {
			return false, err
		}
		return isLiveMemberOrgAccount(entry.Value())
	}
	return false, nil
}

var errCommitteeRestoreFailed = errors.New("committee settings restore failed")

// committeeRestoreTimeout bounds the deferred restore. The Job's
// terminationGracePeriodSeconds must exceed it. A var so tests can shorten it.
var committeeRestoreTimeout = time.Minute

// processMemberCommittee re-emits one committee's members, relaxing and then
// restoring its settings when any member is blocked. relaxed reports whether
// a hold was written, so the caller verifies it.
func processMemberCommittee(ctx context.Context, c *memberCommittee, opts backfillCommitteeMembersOptions, limiter *rate.Limiter, res *backfillCommitteeMembersResult) (relaxed bool, err error) {
	var emit []memberRow
	blocked := 0
	for _, m := range c.members {
		switch {
		case m.cause == memberCauseNotBlocked:
			emit = append(emit, m)
		case memberCauseBlocked(m.cause):
			blocked++
			if opts.relaxSettings {
				emit = append(emit, m)
			}
		}
	}
	if blocked > 0 && !opts.relaxSettings {
		res.committeesSkippedBlocked++
		res.skippedBlockedMembers += blocked
	}
	if len(emit) == 0 {
		return false, nil
	}
	res.committeesProcessed++

	if blocked > 0 && opts.relaxSettings {
		log := logger.With("committee_uid", c.uid, "committee_sfid", c.sfid)
		hold, relaxErr := relaxCommitteeSettings(ctx, c, opts.runOwner)
		if hold != nil {
			relaxed = true
			res.committeesRelaxed++
			// Restore even if relaxing, emitting or settling failed, and even
			// if ctx was cancelled. A restore failure replaces the returned
			// error so the caller stops the run.
			defer func() {
				restoreCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), committeeRestoreTimeout)
				defer cancel()
				// Only this run's own hold: if this run stalled long enough for
				// its lease to go stale, the new owner has already restored it
				// and may have replaced it with a hold of its own.
				restoreErr := restoreCommitteeSettings(restoreCtx, c.uid, opts.runOwner)
				if errors.Is(restoreErr, errHoldOwnedByAnotherRun) {
					log.With(errKey, restoreErr).WarnContext(ctx, "committee settings hold now belongs to another run; leaving it to that run")
					return
				}
				if restoreErr != nil {
					if err != nil {
						err = fmt.Errorf("%w: %w (after: %v)", errCommitteeRestoreFailed, restoreErr, err)
					} else {
						err = fmt.Errorf("%w: %w", errCommitteeRestoreFailed, restoreErr)
					}
					return
				}
				log.InfoContext(ctx, "restored committee settings")
			}()
		}
		if relaxErr != nil {
			return relaxed, fmt.Errorf("failed to relax committee settings: %w", relaxErr)
		}
		log.With("relaxed_fields", hold.RelaxedFields).InfoContext(ctx, "relaxed committee settings for member backfill")
	}

	var settle []string
	for _, m := range emit {
		if err := limiter.Wait(ctx); err != nil {
			return relaxed, err
		}
		reason, err := reEmitCommitteeMemberV1ObjectFn(ctx, m.key, c.uid)
		switch {
		case err != nil:
			res.errors++
			logger.With(errKey, err, "member_sfid", m.sfid).ErrorContext(ctx, "failed to re-emit committee member")
		case reason == "" || reason == "revision_race":
			// A concurrent writer re-emitted the row first; still wait for it.
			res.emitted++
			settle = append(settle, m.sfid)
		case reason == "already_mapped":
			res.settled++
		default:
			res.emitSkipped++
			logger.With("member_sfid", m.sfid, "reason", reason).InfoContext(ctx, "skipped committee member re-emit")
		}
	}

	settled := settleCommitteeMemberPoll(ctx, settle, opts.settleTimeout)
	for _, sfid := range settle {
		if settled[sfid] {
			res.settled++
			continue
		}
		res.unsettled++
		logger.With("member_sfid", sfid, "committee_uid", c.uid).
			WarnContext(ctx, "re-emitted committee member has no mapping after the settle timeout")
	}
	return relaxed, nil
}

// reEmitCommitteeMemberV1Object re-reads the row, re-applies the filters,
// checks that its committee is still mapped to committeeUID and that the member
// is still unmapped, then writes the same value back with a revision check.
func reEmitCommitteeMemberV1Object(ctx context.Context, key, committeeUID string) (string, error) {
	entry, err := v1KV.Get(ctx, key)
	if err != nil {
		if errors.Is(err, jetstream.ErrKeyNotFound) || errors.Is(err, jetstream.ErrKeyDeleted) {
			return "missing", nil
		}
		return "", fmt.Errorf("failed to re-read %s: %w", key, err)
	}
	row, reason := evaluateMemberRow(ctx, key, entry.Value())
	if reason != "" {
		return reason, nil
	}
	committee, err := mappingStore.Get(ctx, committeeSFIDMappingKeyPrefix+row.committeeSFID)
	switch {
	case errors.Is(err, ErrKeyNotFound):
		return "committee_unmapped", nil
	case err != nil:
		return "", fmt.Errorf("failed to look up committee mapping for %s: %w", row.sfid, err)
	case string(committee.Value) != committeeUID:
		return "committee_changed", nil
	}
	mapping, err := mappingStore.Get(ctx, committeeMemberSFIDMappingPrefix+row.sfid)
	switch {
	case err == nil && isTombstonedMapping(mapping.Value):
		return "tombstoned_mapping", nil
	case err == nil && len(mapping.Value) > 0:
		return "already_mapped", nil
	case err != nil && !errors.Is(err, ErrKeyNotFound):
		return "", fmt.Errorf("failed to look up member mapping for %s: %w", row.sfid, err)
	}
	if _, err := v1KV.Update(ctx, key, entry.Value(), entry.Revision()); err != nil {
		if isRevisionMismatchError(err) {
			return "revision_race", nil
		}
		return "", fmt.Errorf("failed to re-emit %s: %w", key, err)
	}
	return "", nil
}

// lookupCommitteeMemberMapping reports whether a live member mapping exists.
func lookupCommitteeMemberMapping(ctx context.Context, sfid string) bool {
	entry, err := mappingStore.Get(ctx, committeeMemberSFIDMappingPrefix+sfid)
	return err == nil && len(entry.Value) > 0 && !isTombstonedMapping(entry.Value)
}

// settleCommitteeMemberPoll follows settleCommitteePoll: every round's lookups
// share the overall deadline so a NATS outage cannot stretch the wait.
func settleCommitteeMemberPoll(ctx context.Context, sfids []string, timeout time.Duration) map[string]bool {
	settled := make(map[string]bool, len(sfids))
	deadline := time.Now().Add(timeout)
	pending := append([]string{}, sfids...)
	for len(pending) > 0 {
		lookupCtx, cancel := context.WithDeadline(ctx, deadline)
		var stillPending []string
		for _, sfid := range pending {
			if lookupCommitteeMemberMappingFn(lookupCtx, sfid) {
				settled[sfid] = true
			} else {
				stillPending = append(stillPending, sfid)
			}
		}
		cancel()
		pending = stillPending
		if len(pending) == 0 || time.Now().After(deadline) {
			break
		}
		select {
		case <-ctx.Done():
			return settled
		case <-time.After(memberSettlePollInterval):
		}
	}
	return settled
}

// relaxCommitteeSettings records the committee's current settings in a hold,
// then turns off each one that is on. It returns the hold once it is stored,
// even with an error, so the caller restores it.
func relaxCommitteeSettings(ctx context.Context, c *memberCommittee, owner string) (*committeeSettingsHold, error) {
	// The writes below take their own fresh ETags, so none is recorded here.
	base, _, err := fetchCommitteeBase(ctx, c.uid)
	if err != nil {
		return nil, err
	}
	if base == nil {
		return nil, fmt.Errorf("empty committee base response for %s", c.uid)
	}
	var businessEmailRequired bool
	settings, _, err := fetchCommitteeSettings(ctx, c.uid)
	var notFound *committeeservice.NotFoundError
	switch {
	case errors.As(err, &notFound):
	case err != nil:
		return nil, err
	default:
		businessEmailRequired = settings.BusinessEmailRequired
	}

	hold := &committeeSettingsHold{
		CommitteeUID:                  c.uid,
		CommitteeSFID:                 c.sfid,
		ProjectSFID:                   c.projectSFID,
		OriginalEnableVoting:          base.EnableVoting,
		OriginalBusinessEmailRequired: businessEmailRequired,
		State:                         holdStateCaptured,
		Owner:                         owner,
		CreatedAt:                     time.Now().UTC(),
	}
	if v1Data, exists, err := fetchV1CommitteeData(ctx, c.sfid); err != nil {
		return nil, err
	} else if exists {
		hold.OriginalV1EnableVoting = boolField(v1Data, "enable_voting__c")
		hold.OriginalV1BusinessEmailRequired = boolField(v1Data, v1BusinessEmailRequiredField)
	}
	if base.EnableVoting {
		hold.RelaxedFields = append(hold.RelaxedFields, holdFieldEnableVoting)
	}
	if businessEmailRequired {
		hold.RelaxedFields = append(hold.RelaxedFields, holdFieldBusinessEmailRequired)
	}
	if len(hold.RelaxedFields) == 0 {
		return nil, fmt.Errorf("committee %s no longer requires an organization; re-run to classify its members again", c.uid)
	}

	revision, err := createCommitteeSettingsHold(ctx, hold)
	if err != nil {
		return nil, err
	}
	originals := map[string]bool{
		holdFieldEnableVoting:          hold.OriginalEnableVoting,
		holdFieldBusinessEmailRequired: hold.OriginalBusinessEmailRequired,
	}
	for _, field := range hold.RelaxedFields {
		if err := relaxCommitteeSetting(ctx, c.uid, field, originals[field], owner); err != nil {
			return hold, err
		}
	}
	hold.State = holdStateRelaxed
	if _, err := putCommitteeSettingsHold(ctx, hold, revision); err != nil {
		// The settings are relaxed either way; captured restores the same way.
		logger.With(errKey, err, "committee_uid", c.uid).WarnContext(ctx, "failed to mark committee settings hold as relaxed")
	}
	return hold, nil
}

func boolField(data map[string]any, field string) *bool {
	if v, ok := data[field].(bool); ok {
		return &v
	}
	return nil
}

// createCommitteeSettingsHold stores a new hold. A restored hold from an
// earlier run is replaced; an unrestored one is never overwritten, because it
// holds the only record of the committee's original settings.
func createCommitteeSettingsHold(ctx context.Context, hold *committeeSettingsHold) (uint64, error) {
	value, err := json.Marshal(hold)
	if err != nil {
		return 0, err
	}
	key := committeeSettingsHoldKey(hold.CommitteeUID)
	revision, err := mappingStore.Create(ctx, key, value)
	if !errors.Is(err, ErrKeyExists) {
		return revision, err
	}
	existing, existingRevision, err := getCommitteeSettingsHold(ctx, hold.CommitteeUID)
	if err != nil {
		return 0, err
	}
	if existing.State != holdStateRestored {
		return 0, fmt.Errorf("committee %s already has an unrestored settings hold (state %s)", hold.CommitteeUID, existing.State)
	}
	return mappingStore.Update(ctx, key, value, existingRevision)
}

func putCommitteeSettingsHold(ctx context.Context, hold *committeeSettingsHold, revision uint64) (uint64, error) {
	value, err := json.Marshal(hold)
	if err != nil {
		return 0, err
	}
	return mappingStore.Update(ctx, committeeSettingsHoldKey(hold.CommitteeUID), value, revision)
}

// restoreCommitteeSettings writes the hold's original values back, confirms
// them with a fresh read, and marks the hold restored. It is safe to repeat.
// errHoldOwnedByAnotherRun is returned when a run's own restore finds that
// the committee's hold was written by a different run.
var errHoldOwnedByAnotherRun = errors.New("committee settings hold belongs to another run")

// restoreCommitteeSettings restores the committee's hold. A non-empty
// expectedOwner restricts it to a hold that run wrote (errHoldOwnedByAnotherRun
// otherwise); resume passes "" because the lease owner recovers any run's hold.
func restoreCommitteeSettings(ctx context.Context, committeeUID, expectedOwner string) error {
	hold, revision, err := getCommitteeSettingsHold(ctx, committeeUID)
	if err != nil {
		return err
	}
	if expectedOwner != "" && hold.Owner != expectedOwner {
		return fmt.Errorf("%w (hold owner %q, this run %q)", errHoldOwnedByAnotherRun, hold.Owner, expectedOwner)
	}
	if hold.State == holdStateRestored {
		return nil
	}
	markRestored := func(note string) error {
		now := time.Now().UTC()
		hold.State = holdStateRestored
		hold.RestoredAt = &now
		hold.RestoreNote = note
		if _, err := putCommitteeSettingsHold(ctx, hold, revision); err != nil {
			return fmt.Errorf("marking hold restored: %w", err)
		}
		return nil
	}
	// A committee deleted from v2 has nothing left to restore. Without this,
	// its hold could never be restored and would block every later live run.
	var notFound *committeeservice.NotFoundError
	originals := map[string]bool{
		holdFieldEnableVoting:          hold.OriginalEnableVoting,
		holdFieldBusinessEmailRequired: hold.OriginalBusinessEmailRequired,
	}
	// Another run may take over the lease, restore this hold and relax the
	// committee again while this restore is in flight. Each write checks,
	// after its settings read, that the hold has not changed since it was
	// read here, so it cannot turn a newer run's relaxed setting back on.
	guard := holdRevisionGuard(committeeUID, revision)
	for _, field := range hold.RelaxedFields {
		if err := restoreCommitteeSetting(ctx, committeeUID, field, originals[field], guard); err != nil {
			if errors.As(err, &notFound) {
				break // Confirmed by the read below.
			}
			return fmt.Errorf("restoring %s: %w", field, err)
		}
	}
	enableVoting, businessEmailRequired, err := readCommitteeOrgSettings(ctx, committeeUID)
	if errors.As(err, &notFound) {
		if _, _, baseErr := fetchCommitteeBase(ctx, committeeUID); errors.As(baseErr, &notFound) {
			logger.With("committee_uid", committeeUID, "committee_sfid", hold.CommitteeSFID).
				WarnContext(ctx, "committee no longer exists in v2; marking its settings hold restored without a restore")
			return markRestored(holdNoteCommitteeDeleted)
		}
	}
	if err != nil {
		return fmt.Errorf("confirming restore: %w", err)
	}
	if (hold.relaxes(holdFieldEnableVoting) && enableVoting != hold.OriginalEnableVoting) ||
		(hold.relaxes(holdFieldBusinessEmailRequired) && businessEmailRequired != hold.OriginalBusinessEmailRequired) {
		return fmt.Errorf("committee %s still differs from its recorded settings after restore (enable_voting=%v, business_email_required=%v)",
			committeeUID, enableVoting, businessEmailRequired)
	}
	return markRestored("")
}

// restoreCommitteeSetting writes value even when v2 already has it. A relax
// request that was cancelled or timed out may still commit later; it carries
// the ETag it read, so this write, which advances the revision, makes it fail
// instead of turning the setting off again after the hold is restored.
func restoreCommitteeSetting(ctx context.Context, uid, field string, value bool, guard func(context.Context) error) error {
	return writeCommitteeSetting(ctx, uid, field, value, true, guard)
}

// holdRevisionGuard returns a write guard that fails with
// errHoldOwnedByAnotherRun once the committee's hold has changed from
// revision, meaning another run has restored or replaced it.
func holdRevisionGuard(uid string, revision uint64) func(context.Context) error {
	return func(ctx context.Context) error {
		hold, current, err := getCommitteeSettingsHold(ctx, uid)
		if err != nil {
			return err
		}
		if current != revision {
			return fmt.Errorf("%w (hold changed since it was read: owner %q, state %s)", errHoldOwnedByAnotherRun, hold.Owner, hold.State)
		}
		return nil
	}
}

// errHoldNoLongerActive stops a relax write once the committee's hold has been
// restored, or taken over by another run, since this run wrote it.
var errHoldNoLongerActive = errors.New("committee settings hold is no longer this run's active hold")

// relaxCommitteeSetting turns one setting off for this run's hold. A run that
// stalls past the lease timeout can wake after the new lease owner has already
// restored its hold; a plain retrying write would then turn the setting off
// again with nothing left to restore it. So every attempt checks, after its
// settings read, that the hold is still this run's and not restored, and after
// a successful write the hold is checked again: if it was restored meanwhile,
// the original value is written back at once.
func relaxCommitteeSetting(ctx context.Context, uid, field string, original bool, owner string) error {
	active := func(ctx context.Context) error {
		hold, _, err := getCommitteeSettingsHold(ctx, uid)
		if err != nil {
			return err
		}
		if hold.State == holdStateRestored || (owner != "" && hold.Owner != owner) {
			return fmt.Errorf("%w (state %s, owner %q)", errHoldNoLongerActive, hold.State, hold.Owner)
		}
		return nil
	}
	if err := writeCommitteeSetting(ctx, uid, field, false, false, active); err != nil {
		return err
	}
	hold, revision, err := getCommitteeSettingsHold(ctx, uid)
	if err != nil {
		return err
	}
	if hold.State == holdStateRestored {
		// Restored while this write was in flight. Another run's active hold
		// (a new owner, not restored) wants the setting off, so it is left,
		// including one that replaces the restored hold during the undo.
		if undoErr := restoreCommitteeSetting(ctx, uid, field, original, holdRevisionGuard(uid, revision)); undoErr != nil {
			return fmt.Errorf("%w; undoing the relax of %s: %w", errHoldNoLongerActive, field, undoErr)
		}
		return fmt.Errorf("%w (restored during the relax of %s; undone)", errHoldNoLongerActive, field)
	}
	return nil
}

// writeCommitteeSetting sets one org-requiring setting with a fresh read and
// its ETag, as the service principal, retrying a lost ETag race. A non-nil
// guard runs after every settings read, before anything is written, and its
// error stops the write. Without force it skips a write that would not change
// the value. Each write records the v1→v2 pending marker first so the indexer
// echo is not sent to v1 (the hold also blocks it) and removes the marker when
// the write fails.
func writeCommitteeSetting(ctx context.Context, uid, field string, value, force bool, guard func(context.Context) error) error {
	var err error
	for attempt := 0; attempt < committeeSettingMaxAttempts; attempt++ {
		switch field {
		case holdFieldEnableVoting:
			err = setCommitteeEnableVoting(ctx, uid, value, force, guard)
		case holdFieldBusinessEmailRequired:
			err = setCommitteeBusinessEmailRequired(ctx, uid, value, force, guard)
		default:
			return fmt.Errorf("unknown committee setting %q", field)
		}
		var conflict *committeeservice.ConflictError
		if !errors.As(err, &conflict) {
			return err
		}
	}
	return err
}

func setCommitteeEnableVoting(ctx context.Context, uid string, value, force bool, guard func(context.Context) error) error {
	base, etag, err := fetchCommitteeBase(ctx, uid)
	if err != nil {
		return err
	}
	if guard != nil {
		if err := guard(ctx); err != nil {
			return err
		}
	}
	if base == nil {
		return fmt.Errorf("empty committee base response for %s", uid)
	}
	if base.EnableVoting == value && !force {
		return nil
	}
	if etag == "" {
		return fmt.Errorf("missing ETag for committee base %s", uid)
	}
	payload := committeeBaseUpdateFromCurrent(uid, base)
	payload.EnableVoting = value
	payload.IfMatch = &etag
	writePendingMarker(ctx, markerV1ToV2, markerOpUpdate, markerResourceCommittee, uid)
	if err := updateCommitteeBaseFn(ctx, payload); err != nil {
		deletePendingMarker(ctx, markerV1ToV2, markerOpUpdate, markerResourceCommittee, uid)
		return err
	}
	return nil
}

func setCommitteeBusinessEmailRequired(ctx context.Context, uid string, value, force bool, guard func(context.Context) error) error {
	current, etag, err := fetchCommitteeSettings(ctx, uid)
	if err != nil {
		return err
	}
	if guard != nil {
		if err := guard(ctx); err != nil {
			return err
		}
	}
	if current.BusinessEmailRequired == value && !force {
		return nil
	}
	if etag == "" {
		return fmt.Errorf("missing ETag for committee settings %s", uid)
	}
	// Omit writers/auditors and the chat webhook: the service keeps absent
	// values, and sending writers/auditors could send access emails.
	payload := &committeeservice.UpdateCommitteeSettingsPayload{
		UID: &uid, IfMatch: &etag,
		BusinessEmailRequired:         value,
		MembersCanViewSocialListening: current.MembersCanViewSocialListening,
		ShowMeetingAttendees:          current.ShowMeetingAttendees,
		MemberVisibility:              current.MemberVisibility,
		LastReviewedAt:                current.LastReviewedAt,
		LastReviewedBy:                current.LastReviewedBy,
	}
	writePendingMarker(ctx, markerV1ToV2, markerOpUpdate, markerResourceCommitteeSettings, uid)
	if err := updateCommitteeSettingsFn(ctx, payload); err != nil {
		deletePendingMarker(ctx, markerV1ToV2, markerOpUpdate, markerResourceCommitteeSettings, uid)
		return err
	}
	return nil
}

// committeeBaseUpdateFromCurrent copies every writable field of the current
// base: the base update replaces the whole record, so an omitted field would
// be cleared. An absent charter is the one field the service preserves.
func committeeBaseUpdateFromCurrent(uid string, base *committeeservice.CommitteeBaseWithReadonlyAttributes) *committeeservice.UpdateCommitteeBasePayload {
	payload := &committeeservice.UpdateCommitteeBasePayload{
		UID:            &uid,
		ProjectUID:     stringPtrToString(base.ProjectUID),
		Name:           stringPtrToString(base.Name),
		RequiresReview: base.RequiresReview,
		Calendar:       base.Calendar,
		JoinMode:       base.JoinMode,
		Repository:     base.Repository,
		Scope:          base.Scope,
		Deliverables:   base.Deliverables,
		KeyDates:       base.KeyDates,
	}
	seedCommitteeUpdateFromCurrentBase(payload, base)
	return payload
}

func updateCommitteeBaseAPI(ctx context.Context, payload *committeeservice.UpdateCommitteeBasePayload) error {
	token, err := generateCachedJWTToken(ctx, committeeServiceAudience, "")
	if err != nil {
		return err
	}
	payload.BearerToken = &token
	_, err = committeeClient.UpdateCommitteeBase(ctx, payload)
	return wrapCommitteeServiceError("failed to update committee base", err)
}

func updateCommitteeSettingsAPI(ctx context.Context, payload *committeeservice.UpdateCommitteeSettingsPayload) error {
	token, err := generateCachedJWTToken(ctx, committeeServiceAudience, "")
	if err != nil {
		return err
	}
	payload.BearerToken = &token
	_, err = committeeClient.UpdateCommitteeSettings(ctx, payload)
	return wrapCommitteeServiceError("failed to update committee settings", err)
}

type storedCommitteeSettingsHold struct {
	hold *committeeSettingsHold
}

// listCommitteeSettingsHolds lists every hold in the mapping store.
func listCommitteeSettingsHolds(ctx context.Context) ([]storedCommitteeSettingsHold, error) {
	data, err := listMappingsWithPrefixFn(ctx, committeeSettingsHoldKeyPrefix)
	if err != nil {
		return nil, fmt.Errorf("failed to list committee settings holds: %w", err)
	}
	keys := make([]string, 0, len(data))
	for key, value := range data {
		if !isTombstonedMapping(value) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	holds := make([]storedCommitteeSettingsHold, 0, len(keys))
	for _, key := range keys {
		var hold committeeSettingsHold
		if err := json.Unmarshal(data[key], &hold); err != nil {
			return nil, fmt.Errorf("decoding committee settings hold %s: %w", key, err)
		}
		holds = append(holds, storedCommitteeSettingsHold{hold: &hold})
	}
	return holds, nil
}

// verifyCommitteeSettingsHolds compares v2 and v1 with each touched
// committee's hold. v1 is compared with its own recorded values, so drift that
// predates the run is not reported as a change made by it.
//
// Verification stops once ctx is cancelled: a read cut short by the
// cancellation is not a mismatch. It then returns ctx.Err() and the number of
// committees left unverified, including the one in progress.
func verifyCommitteeSettingsHolds(ctx context.Context, committeeUIDs []string, res *backfillCommitteeMembersResult) (int, error) {
	seen := map[string]bool{}
	var uids []string
	for _, uid := range committeeUIDs {
		if !seen[uid] {
			seen[uid] = true
			uids = append(uids, uid)
		}
	}
	for i, uid := range uids {
		if ctx.Err() != nil {
			return len(uids) - i, ctx.Err()
		}
		hold, _, err := getCommitteeSettingsHold(ctx, uid)
		if ctx.Err() != nil {
			return len(uids) - i, ctx.Err()
		}
		if err != nil {
			res.verifyMismatches++
			logger.With(errKey, err, "committee_uid", uid).ErrorContext(ctx, "failed to read committee settings hold for verification")
			continue
		}
		log := logger.With("committee_uid", uid, "committee_sfid", hold.CommitteeSFID, "state", hold.State)
		if hold.RestoreNote == holdNoteCommitteeDeleted {
			res.verified++
			log.WarnContext(ctx, "committee was deleted from v2 while held; nothing to verify")
			continue
		}
		var mismatches []string
		if hold.State != holdStateRestored {
			mismatches = append(mismatches, "hold not restored")
		}
		enableVoting, businessEmailRequired, err := readCommitteeOrgSettings(ctx, uid)
		if err != nil {
			mismatches = append(mismatches, "v2 read failed: "+err.Error())
		} else {
			if enableVoting != hold.OriginalEnableVoting {
				mismatches = append(mismatches, fmt.Sprintf("v2 enable_voting=%v, recorded %v", enableVoting, hold.OriginalEnableVoting))
			}
			if businessEmailRequired != hold.OriginalBusinessEmailRequired {
				mismatches = append(mismatches, fmt.Sprintf("v2 business_email_required=%v, recorded %v", businessEmailRequired, hold.OriginalBusinessEmailRequired))
			}
		}
		v1Data, exists, err := fetchV1CommitteeData(ctx, hold.CommitteeSFID)
		switch {
		case err != nil:
			mismatches = append(mismatches, "v1 read failed: "+err.Error())
		case !exists:
			mismatches = append(mismatches, "v1 committee missing")
		default:
			if diff := compareRecordedBool(v1Data, "enable_voting__c", hold.OriginalV1EnableVoting); diff != "" {
				mismatches = append(mismatches, diff)
			}
			if diff := compareRecordedBool(v1Data, v1BusinessEmailRequiredField, hold.OriginalV1BusinessEmailRequired); diff != "" {
				mismatches = append(mismatches, diff)
			}
		}
		if ctx.Err() != nil {
			return len(uids) - i, ctx.Err()
		}
		res.verified++
		if len(mismatches) > 0 {
			res.verifyMismatches++
			log.With("mismatches", mismatches).ErrorContext(ctx, "committee settings do not match the recorded values")
			continue
		}
		log.InfoContext(ctx, "committee settings match the recorded values in v1 and v2")
	}
	return 0, nil
}

func compareRecordedBool(data map[string]any, field string, recorded *bool) string {
	current := boolField(data, field)
	switch {
	case recorded == nil && current == nil:
		return ""
	case recorded == nil || current == nil || *recorded != *current:
		return fmt.Sprintf("v1 %s=%s, recorded %s", field, formatOptionalBool(current), formatOptionalBool(recorded))
	}
	return ""
}

func formatOptionalBool(v *bool) string {
	if v == nil {
		return "unset"
	}
	return fmt.Sprint(*v)
}
