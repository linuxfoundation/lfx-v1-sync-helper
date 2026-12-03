// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/linuxfoundation/lfx-v1-sync-helper/internal/sfid"
	"golang.org/x/time/rate"
)

// --repair-committee-member-deletes repairs v1 committee members whose v2
// delete was lost (lfx-self-serve-ops#2153): before the fix, a v2 delete of a
// member whose reverse mapping held the record SFID sent that record SFID as
// the v1 DELETE path id, v1 answered 404, and the sync tombstoned the
// forward, companion and reverse mappings while the v1 row stayed live.
//
// Such a row is a live platform-community__c record whose forward mapping
// committee_member.sfid.<record sfid> is tombstoned. The tombstones erase the
// v2 member UID, so the job cannot prove the v2 delete was intended: every
// run lists the candidates, and a live run DELETEs only the record SFIDs an
// operator passes in --records after confirming each in v2.

// repairMemberDeletesOpts configures one run.
type repairMemberDeletesOpts struct {
	dryRun   bool
	emitRate float64
	records  []string
}

// repairMemberDeletesResult carries the run counters.
type repairMemberDeletesResult struct {
	dryRun               bool
	scanned              int
	softDeleted          int
	undecodable          int
	candidates           int
	listed               int
	deleted              int
	alreadyAbsent        int
	skippedNotCandidate  int
	skippedSharedContact int
	skippedInvalid       int
	errors               int
}

func (r repairMemberDeletesResult) logFields() []any {
	return []any{
		"dry_run", r.dryRun,
		"scanned", r.scanned,
		"soft_deleted", r.softDeleted,
		"undecodable", r.undecodable,
		"candidates", r.candidates,
		"listed", r.listed,
		"deleted", r.deleted,
		"already_absent", r.alreadyAbsent,
		"skipped_not_candidate", r.skippedNotCandidate,
		"skipped_shared_contact", r.skippedSharedContact,
		"skipped_invalid", r.skippedInvalid,
		"errors", r.errors,
	}
}

// failed reports whether the run must exit non-zero: an error, or a listed
// record that was not deleted for a reason the operator must look at.
func (r repairMemberDeletesResult) failed() bool {
	return r.errors > 0 || r.skippedNotCandidate > 0 || r.skippedSharedContact > 0 || r.skippedInvalid > 0
}

// memberDeleteCandidate is a live v1 member row whose forward mapping is
// tombstoned.
type memberDeleteCandidate struct {
	recordSFID    string
	projectSFID   string
	committeeSFID string
	contactSFID   string
	lastModified  string
	// sharedContact reports that another live row has the same project,
	// committee and contact, mapped or not (including another candidate). v1
	// DELETE matches on exactly those three columns, so it would remove that
	// row too; such rows need a manual decision.
	sharedContact bool
}

const (
	repairMemberObjectsStream    = "KV_v1-objects"
	repairMemberObjectsSubject   = "$KV.v1-objects.platform-community__c.*"
	repairMemberObjectsSubjectPx = "$KV.v1-objects.platform-community__c."
	repairMemberForwardPrefix    = "committee_member.sfid."
)

// parseRepairRecordList splits a comma-separated --records value.
func parseRepairRecordList(value string) []string {
	var out []string
	seen := map[string]bool{}
	for _, part := range strings.Split(value, ",") {
		part = strings.TrimSpace(part)
		if part != "" && !seen[part] {
			seen[part] = true
			out = append(out, part)
		}
	}
	return out
}

// repairCommitteeMemberDeletes runs the repair. See the file comment.
func repairCommitteeMemberDeletes(ctx context.Context, opts repairMemberDeletesOpts) (repairMemberDeletesResult, error) {
	res := repairMemberDeletesResult{dryRun: opts.dryRun, listed: len(opts.records)}
	if !opts.dryRun && len(opts.records) == 0 {
		return res, errors.New("a live run requires --records with the record SFIDs to delete; run with --dry-run to list candidates")
	}
	if opts.emitRate <= 0 {
		return res, fmt.Errorf("--emit-rate must be greater than 0, got %v", opts.emitRate)
	}

	candidates, err := findMemberDeleteCandidates(ctx, &res)
	if err != nil {
		return res, err
	}
	listed := map[string]bool{}
	for _, r := range opts.records {
		listed[r] = true
	}
	for _, c := range candidates {
		logger.With("record_sfid", c.recordSFID, "project_sfid", c.projectSFID, "committee_sfid", c.committeeSFID,
			"contact_sfid", c.contactSFID, "lastmodifieddate", c.lastModified,
			"shared_contact", c.sharedContact, "listed", listed[c.recordSFID]).
			InfoContext(ctx, "repair: live v1 committee member with a tombstoned forward mapping")
	}
	if opts.dryRun {
		return res, nil
	}

	byRecord := make(map[string]memberDeleteCandidate, len(candidates))
	for _, c := range candidates {
		byRecord[c.recordSFID] = c
	}
	limiter := rate.NewLimiter(rate.Limit(opts.emitRate), 1)
	for _, recordSFID := range opts.records {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		c, ok := byRecord[recordSFID]
		if !ok {
			logger.With("record_sfid", recordSFID).
				ErrorContext(ctx, "repair: listed record is not a candidate (not a live row with a tombstoned forward mapping), not deleting")
			res.skippedNotCandidate++
			continue
		}
		if c.sharedContact {
			logger.With("record_sfid", recordSFID, "contact_sfid", c.contactSFID, "committee_sfid", c.committeeSFID).
				ErrorContext(ctx, "repair: another live row on this committee has the same contact; v1 DELETE by contact would remove it too, not deleting")
			res.skippedSharedContact++
			continue
		}
		if err := limiter.Wait(ctx); err != nil {
			return res, err
		}
		itemCtx, cancel := context.WithTimeout(ctx, repairMemberTimeout)
		repairMemberDelete(itemCtx, c, &res)
		cancel()
	}
	return res, nil
}

// repairMemberTimeout bounds one record's re-reads, marker writes and DELETE,
// so a hung upstream call (v1HTTPClient has no client timeout) cannot stall
// the remaining records or the run's exit status. A var so tests can shorten
// it.
var repairMemberTimeout = 2 * time.Minute

// repairMarkerCleanupTimeout bounds the marker removal after a failed record.
const repairMarkerCleanupTimeout = 10 * time.Second

// findMemberDeleteCandidates scans v1-objects and the forward mappings.
func findMemberDeleteCandidates(ctx context.Context, res *repairMemberDeletesResult) ([]memberDeleteCandidate, error) {
	opTimeout := cfg.NATSFetchMaxWait
	if opTimeout <= 0 {
		opTimeout = defaultNATSFetchMaxWait
	}
	objects, err := scanSubjectDataFn(ctx, jsContext, repairMemberObjectsStream, repairMemberObjectsSubject, opTimeout)
	if err != nil {
		return nil, fmt.Errorf("failed to enumerate %s (%s): %w", repairMemberObjectsStream, repairMemberObjectsSubject, err)
	}
	forward, err := listMappingsWithPrefix(ctx, repairMemberForwardPrefix)
	if err != nil {
		return nil, fmt.Errorf("failed to enumerate %s* mappings: %w", repairMemberForwardPrefix, err)
	}

	type row struct {
		memberDeleteCandidate
		forwardTombstoned bool
	}
	var rows []row
	for subject, raw := range objects {
		res.scanned++
		recordSFID := strings.TrimPrefix(subject, repairMemberObjectsSubjectPx)
		data, err := decodeV1CommitteeRow(raw)
		if err != nil {
			// Not an error by itself: a listed record that is undecodable is
			// not a candidate, which fails the run as skipped_not_candidate.
			logger.With(errKey, err, "record_sfid", recordSFID).WarnContext(ctx, "repair: v1 committee member record undecodable, skipping")
			res.undecodable++
			continue
		}
		if v1RowIsSoftDeleted(data) {
			res.softDeleted++
			continue
		}
		str := func(k string) string { s, _ := data[k].(string); return strings.TrimSpace(s) }
		r := row{memberDeleteCandidate: memberDeleteCandidate{
			recordSFID:    recordSFID,
			projectSFID:   str("project_name__c"),
			committeeSFID: str("collaboration_name__c"),
			contactSFID:   str("contact_name__c"),
			lastModified:  str("lastmodifieddate"),
		}}
		if value, ok := forward[repairMemberForwardPrefix+recordSFID]; ok {
			r.forwardTombstoned = isTombstonedMapping(value)
		}
		rows = append(rows, r)
	}

	norm := func(id string) string {
		if n, err := sfid.Normalize18(id); err == nil {
			return n
		}
		return id
	}
	contactKey := func(c memberDeleteCandidate) string {
		return norm(c.projectSFID) + ":" + norm(c.committeeSFID) + ":" + norm(c.contactSFID)
	}
	rowsPerContact := map[string]int{}
	for _, r := range rows {
		if r.contactSFID != "" {
			rowsPerContact[contactKey(r.memberDeleteCandidate)]++
		}
	}
	var candidates []memberDeleteCandidate
	for _, r := range rows {
		if !r.forwardTombstoned {
			continue
		}
		c := r.memberDeleteCandidate
		c.sharedContact = c.contactSFID != "" && rowsPerContact[contactKey(c)] > 1
		candidates = append(candidates, c)
	}
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].recordSFID < candidates[j].recordSFID })
	res.candidates = len(candidates)
	return candidates, nil
}

// repairMemberDelete re-reads one listed candidate and DELETEs it in v1 by its
// contact SFID, with the same v2_to_v1 delete marker as the live delete path so
// the WAL echo is skipped. A 404 counts as already absent only when the record
// is no longer live in v1-objects.
func repairMemberDelete(ctx context.Context, c memberDeleteCandidate, res *repairMemberDeletesResult) {
	log := logger.With("record_sfid", c.recordSFID)
	record, state, err := readV1ObjectState(ctx, v1CommitteeMemberObjectKeyPrefix+c.recordSFID)
	if err != nil {
		log.With(errKey, err).ErrorContext(ctx, "repair: failed to re-read v1 committee member record")
		res.errors++
		return
	}
	switch state {
	case v1ObjectDeleted:
		log.InfoContext(ctx, "repair: v1 committee member record is already deleted")
		res.alreadyAbsent++
		return
	case v1ObjectMissing:
		log.ErrorContext(ctx, "repair: v1 committee member record disappeared from v1-objects since the scan, not deleting")
		res.skippedNotCandidate++
		return
	}
	forwardKey := repairMemberForwardPrefix + c.recordSFID
	entry, err := mappingStore.Get(ctx, forwardKey)
	if err != nil || !isTombstonedMapping(entry.Value) {
		if err != nil && !errors.Is(err, ErrKeyNotFound) {
			log.With(errKey, err).ErrorContext(ctx, "repair: failed to re-read forward mapping")
			res.errors++
			return
		}
		log.ErrorContext(ctx, "repair: forward mapping is no longer tombstoned, not deleting")
		res.skippedNotCandidate++
		return
	}
	projectSFID, _ := record["project_name__c"].(string)
	committeeSFID, _ := record["collaboration_name__c"].(string)
	contactSFID, err := v1MemberRecordDeleteContact(record, projectSFID, committeeSFID)
	if err != nil || strings.TrimSpace(projectSFID) == "" || strings.TrimSpace(committeeSFID) == "" {
		log.With(errKey, err).ErrorContext(ctx, "repair: v1 committee member record has no usable project, committee or contact SFID, not deleting")
		res.skippedInvalid++
		return
	}
	// The shared-contact classification was computed for the scanned
	// project, committee and contact; a change to any of them invalidates it.
	if !sfidsEqual(contactSFID, c.contactSFID) || !sfidsEqual(committeeSFID, c.committeeSFID) || !sfidsEqual(projectSFID, c.projectSFID) {
		log.With("project_sfid", projectSFID, "scanned_project_sfid", c.projectSFID,
			"committee_sfid", committeeSFID, "scanned_committee_sfid", c.committeeSFID,
			"contact_sfid", contactSFID, "scanned_contact_sfid", c.contactSFID).
			ErrorContext(ctx, "repair: v1 committee member record changed since the scan, not deleting")
		res.skippedNotCandidate++
		return
	}
	log = log.With("project_sfid", projectSFID, "committee_sfid", committeeSFID, "contact_sfid", contactSFID)

	writePendingMarker(ctx, markerV2ToV1, markerOpDelete, markerResourceCommitteeMember, c.recordSFID)
	err = deleteV1CommitteeMember(ctx, strings.TrimSpace(projectSFID), strings.TrimSpace(committeeSFID), contactSFID)
	// A DELETE cut short by the per-record timeout (or cancellation) may have
	// been applied in v1. A 404 is a known outcome: nothing was deleted.
	outcomeUnknown := err != nil && !errors.Is(err, errV1CommitteeMemberNotFound) && ctx.Err() != nil
	if errors.Is(err, errV1CommitteeMemberNotFound) {
		state, readErr := v1MemberRecordStateAfter404(ctx, c.recordSFID)
		switch {
		case readErr != nil:
			err = readErr
		case state == v1ObjectLive:
			err = fmt.Errorf("v1 returned 404 for contact %s but record %s is still live", contactSFID, c.recordSFID)
		case state == v1ObjectMissing:
			err = fmt.Errorf("v1 returned 404 for contact %s and record %s is now missing from v1-objects without a delete", contactSFID, c.recordSFID)
		default:
			log.InfoContext(ctx, "repair: v1 committee member already absent (404, record deleted)")
			res.alreadyAbsent++
			return
		}
	}
	if outcomeUnknown {
		// Keep the marker so the WAL echo of a DELETE that was applied is
		// still suppressed.
		log.With(errKey, err).ErrorContext(ctx, "repair: v1 committee member delete timed out, outcome unknown; check the record in v1")
		res.errors++
		return
	}
	if err != nil {
		// Detached and bounded: the per-record timeout may already have
		// expired (e.g. during the post-404 re-read).
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), repairMarkerCleanupTimeout)
		deletePendingMarker(cleanupCtx, markerV2ToV1, markerOpDelete, markerResourceCommitteeMember, c.recordSFID)
		cancel()
		log.With(errKey, err).ErrorContext(ctx, "repair: failed to delete v1 committee member")
		res.errors++
		return
	}
	log.InfoContext(ctx, "repair: deleted v1 committee member")
	res.deleted++
}
