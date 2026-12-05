// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

// Scoped member reads for --backfill-committee-members --committee
// (lfx-self-serve-ops#2100 follow-up). A full ScanSubjectData over
// platform-community__c loaded NATS enough in prod (2026-12-04) that the
// running deployment missed heartbeats and its WAL and DynamoDB handlers
// dropped events whose v1KV.Get timed out. When --committee is set, the member
// record SFIDs come from the v1 platform database instead, and only those
// v1-objects keys are read, one paced Get at a time.
//
// Every decision downstream is per committee (duplicate_contact keys on
// committee + contact and committee + email), so reading every non-deleted
// row of the selected committees gives the same classification as the full
// scan. Rows deleted in v1 (including the ones hard-deleted before WAL delete
// tombstoning, still live in KV) are not read at all.

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	sfutil "github.com/linuxfoundation/lfx-v1-sync-helper/internal/sfid"
	"github.com/nats-io/nats.go/jetstream"
	"golang.org/x/time/rate"
)

const (
	memberSourceScan = "scan"
	memberSourceV1DB = "v1_db"
)

// memberScopedReadRate paces the scoped v1-objects Gets so they never add a
// burst of load to NATS. A committee has tens to a few hundred rows.
var memberScopedReadRate rate.Limit = 50

// Seams for tests.
var (
	memberBackfillListMemberSFIDsFn = dbListCommitteeMemberRecordSFIDs
	memberBackfillGetV1ObjectFn     = getV1ObjectValue
)

// getV1ObjectValue reads one v1-objects key. found is false when the key is
// absent or deleted.
func getV1ObjectValue(ctx context.Context, key string) (value []byte, found bool, err error) {
	if v1KV == nil {
		return nil, false, errors.New("v1-objects KV bucket is not initialized")
	}
	entry, err := v1KV.Get(ctx, key)
	if errors.Is(err, jetstream.ErrKeyNotFound) || errors.Is(err, jetstream.ErrKeyDeleted) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return entry.Value(), true, nil
}

// loadMemberObjects returns platform-community__c subjects and values in the
// shape ScanSubjectData returns them. Without --committee it is the full
// scan; with it, only the selected committees' rows are read.
func loadMemberObjects(ctx context.Context, opts backfillCommitteeMembersOptions, committeeLive map[string]string, opTimeout time.Duration, res *backfillCommitteeMembersResult) (map[string][]byte, error) {
	if len(opts.committees) == 0 {
		res.memberSource = memberSourceScan
		return scanSubjectDataFn(ctx, jsContext, kvObjectsStream, committeeMemberObjectSubject, opTimeout)
	}
	res.memberSource = memberSourceV1DB
	committeeSFIDs := resolveScopedCommitteeSFIDs(opts.committees, committeeLive)
	objects := map[string][]byte{}
	if len(committeeSFIDs) == 0 {
		return objects, nil
	}
	sfids, err := memberBackfillListMemberSFIDsFn(ctx, committeeSFIDs)
	if err != nil {
		return nil, fmt.Errorf("failed to list committee member records in the v1 database: %w", err)
	}
	limiter := rate.NewLimiter(memberScopedReadRate, 1)
	seen := map[string]bool{}
	for _, sfid := range sfids {
		if seen[sfid] {
			continue
		}
		seen[sfid] = true
		key := committeeMemberObjectKeyPrefix + sfid
		if err := validateObjectKey(key); err != nil {
			res.skippedInvalidKey++
			logger.With("member_sfid_length", len(sfid)).WarnContext(ctx, "v1 database member record SFID is not a valid v1-objects key, skipping")
			continue
		}
		if err := limiter.Wait(ctx); err != nil {
			return nil, err
		}
		getCtx, cancel := context.WithTimeout(ctx, opTimeout)
		value, found, err := memberBackfillGetV1ObjectFn(getCtx, key)
		cancel()
		if err != nil {
			// Fail closed, like a scan failure: a mapped row that was not read
			// could leave a duplicate looking like a candidate.
			return nil, fmt.Errorf("failed to read %s: %w", key, err)
		}
		if !found {
			res.skippedNotInKV++
			logger.With("member_sfid", sfid).WarnContext(ctx, "v1 database member record is not in v1-objects, skipping")
			continue
		}
		objects[committeeMemberObjectSubjectPrefix+sfid] = value
	}
	return objects, nil
}

// resolveScopedCommitteeSFIDs turns --committee values into the committee
// SFIDs to query, matching filterMemberCommittees, which accepts a committee
// SFID or v2 UID: each value is queried as given (v1 committee sfids can be
// UUIDs, so a UUID may be either) plus, for a v2 UID, the SFIDs its live
// committee.sfid mapping names. A Salesforce ID is also queried in its 15- and
// 18-char forms, so the query matches whichever form the database holds. A
// value that matches no row is logged by filterMemberCommittees.
func resolveScopedCommitteeSFIDs(values []string, committeeLive map[string]string) []string {
	sfidByUID := map[string][]string{}
	for sfid, uid := range committeeLive {
		sfidByUID[uid] = append(sfidByUID[uid], sfid)
	}
	set := map[string]bool{}
	add := func(sfid string) {
		set[sfid] = true
		if normalized, err := sfutil.Normalize18(sfid); err == nil {
			set[normalized] = true
			set[normalized[:15]] = true
		}
	}
	for _, v := range values {
		add(v)
		for _, sfid := range sfidByUID[v] {
			add(sfid)
		}
	}
	out := make([]string, 0, len(set))
	for sfid := range set {
		out = append(out, sfid)
	}
	sort.Strings(out)
	return out
}
