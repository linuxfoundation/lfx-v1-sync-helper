// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

const (
	// formationReconcileParkAfter bounds how long a failing marker is retried
	// every pass, measured from its first failure.
	formationReconcileParkAfter = 24 * time.Hour
	// formationReconcileParkedCheck spaces the live reads of a parked marker.
	formationReconcileParkedCheck = time.Hour
)

// formationReconcileFailure is the retry state kept on a marker. It holds
// timing and modification stamps only, never contact data.
type formationReconcileFailure struct {
	FirstFailedAt   time.Time  `json:"first_failed_at"`
	Attempts        int        `json:"attempts"`
	ParkedAt        *time.Time `json:"parked_at,omitempty"`
	ParkedLiveStamp string     `json:"parked_live_stamp,omitempty"`
	ParkedCheckedAt *time.Time `json:"parked_checked_at,omitempty"`
}

type formationStampMismatchError struct{ replica, live string }

func (e *formationStampMismatchError) Error() string {
	return "v1 replica has not caught up to live project modification stamp"
}

func stampText(value any) string {
	text, _ := value.(string)
	return text
}

// attemptFormationLeadReconcile runs one pass over one marker: it reconciles
// it, and bounds the retries of a marker that keeps failing.
func attemptFormationLeadReconcile(ctx context.Context, key string) {
	// An unreadable marker falls through: reconcileFormationLead reports it.
	marker, revision, readErr := readFormationLeadMarker(ctx, key)
	if readErr == nil && !marker.Completed && marker.Failure != nil && marker.Failure.ParkedAt != nil {
		// A deleted project skips the gate so that reconcileFormationLead
		// can tombstone its marker: its live GET never changes again.
		deleted, err := formationProjectDeleted(ctx, marker)
		if err != nil {
			logger.With(errKey, err, "key", key).DebugContext(ctx, "could not check the project of a parked Formation Lead reconciliation")
		}
		if !deleted && !unparkFormationLeadReconcile(ctx, key, revision, marker) {
			return
		}
	}
	err := reconcileFormationLead(ctx, key)
	if err == nil || ctx.Err() != nil {
		return
	}
	if readErr != nil {
		logger.With(errKey, err, "key", key).ErrorContext(ctx, "deferred Formation Lead reconciliation failed; retaining marker")
		return
	}
	recordFormationLeadFailure(ctx, key, marker.SourceRev, err)
}

func readFormationLeadMarker(ctx context.Context, key string) (formationReconcileObligation, uint64, error) {
	var marker formationReconcileObligation
	entry, err := mappingStore.Get(ctx, key)
	if err != nil {
		return marker, 0, err
	}
	if isTombstonedMapping(entry.Value) {
		return marker, 0, ErrKeyNotFound
	}
	if err := json.Unmarshal(entry.Value, &marker); err != nil {
		return marker, 0, fmt.Errorf("invalid Formation Lead reconcile marker: %w", err)
	}
	return marker, entry.Revision, nil
}

func writeFormationLeadMarker(ctx context.Context, key string, revision uint64, marker formationReconcileObligation) error {
	data, err := json.Marshal(marker)
	if err != nil {
		return err
	}
	_, err = mappingStore.Update(ctx, key, data, revision)
	return err
}

// recordFormationLeadFailure counts a failed pass on the marker and parks it
// once the retry window has passed. Only the first failure is an error, and
// parking is the only warning.
func recordFormationLeadFailure(ctx context.Context, key string, attemptedSourceRev uint64, cause error) {
	log := logger.With(errKey, cause, "key", key)
	var mismatch *formationStampMismatchError
	isMismatch := errors.As(cause, &mismatch)
	if isMismatch {
		log = log.With("replica_stamp", mismatch.replica, "live_stamp", mismatch.live)
	}
	marker, revision, err := readFormationLeadMarker(ctx, key)
	if err != nil || marker.Completed || marker.SourceRev != attemptedSourceRev {
		// Deleted, completed or re-armed during the pass: not this marker's failure.
		log.With("marker_error", err).DebugContext(ctx, "deferred Formation Lead reconciliation failed for a replaced marker")
		return
	}
	if marker.Failure != nil && marker.Failure.ParkedAt != nil {
		// Only the cleanup of a deleted project runs on a parked marker. It
		// was already warned about, so do not park it again.
		log.DebugContext(ctx, "cleanup of a parked Formation Lead reconciliation failed; retrying")
		return
	}
	now := formationReconcileNow()
	first := marker.Failure == nil
	if first {
		marker.Failure = &formationReconcileFailure{FirstFailedAt: now}
	}
	marker.Failure.Attempts++
	park := now.Sub(marker.Failure.FirstFailedAt) >= formationReconcileParkAfter
	var replicaStamp, liveStamp string
	if park {
		// The parking baseline must be the live stamp this attempt saw: a
		// later read could absorb a change that was never reconciled.
		if isMismatch {
			replicaStamp, liveStamp = mismatch.replica, mismatch.live
		} else {
			replicaStamp, liveStamp = readFormationLeadStamps(ctx, marker.SFID)
		}
		marker.Failure.ParkedAt, marker.Failure.ParkedCheckedAt = &now, &now
		marker.Failure.ParkedLiveStamp = liveStamp
	}
	if err := writeFormationLeadMarker(ctx, key, revision, marker); err != nil {
		log.With("marker_error", err).ErrorContext(ctx, "deferred Formation Lead reconciliation failed; could not record the attempt")
		return
	}
	switch {
	case park:
		logger.With(errKey, cause, "key", key, "project_uid", marker.ProjectUID,
			"replica_stamp", replicaStamp, "live_stamp", liveStamp,
			"attempts", marker.Failure.Attempts, "first_failed_at", marker.Failure.FirstFailedAt,
		).WarnContext(ctx, "parked deferred Formation Lead reconciliation; retried only when the live stamp changes")
	case first:
		log.ErrorContext(ctx, "deferred Formation Lead reconciliation failed; retaining marker")
	default:
		log.DebugContext(ctx, "deferred Formation Lead reconciliation failed; retaining marker")
	}
}

// readFormationLeadStamps reads both stamps for parking a marker whose last
// failure carried none. A failed read leaves that stamp empty.
func readFormationLeadStamps(ctx context.Context, sfid string) (replica, live string) {
	ctx, cancel := context.WithTimeout(ctx, v1ProjectStaffSyncTimeout)
	defer cancel()
	if row, _, err := readLatestV1ProjectRow(ctx, "salesforce-project__c."+sfid); err == nil && row != nil {
		replica = stampText(row["systemmodstamp"])
	}
	if state, err := fetchLiveFormationLeadState(ctx, sfid); err == nil {
		live = state.SystemModStamp
	}
	return replica, live
}

// unparkFormationLeadReconcile reads the live stamp of a parked marker at most
// once per check interval and clears the retry state if it has changed, or if
// v1 was unreadable at parking and can be read now. A replica that catches up
// without a live change does not un-park the marker.
func unparkFormationLeadReconcile(ctx context.Context, key string, revision uint64, marker formationReconcileObligation) bool {
	now := formationReconcileNow()
	failure := marker.Failure
	if failure.ParkedCheckedAt != nil && now.Sub(*failure.ParkedCheckedAt) < formationReconcileParkedCheck {
		return false
	}
	fetchCtx, cancel := context.WithTimeout(ctx, v1ProjectStaffSyncTimeout)
	defer cancel()
	state, err := fetchLiveFormationLeadState(fetchCtx, marker.SFID)
	changed := false
	if err != nil {
		logger.With(errKey, err, "key", key).DebugContext(ctx, "could not read the live stamp of a parked Formation Lead reconciliation")
	} else {
		// An empty baseline (parked while v1 was unreadable) differs from
		// any stamp: the marker has not been tried against this one.
		changed = state.SystemModStamp != "" && state.SystemModStamp != failure.ParkedLiveStamp &&
			!formationStampsMatch(failure.ParkedLiveStamp, state.SystemModStamp)
	}
	failure.ParkedCheckedAt = &now
	if changed {
		marker.Failure = nil
	}
	if err := writeFormationLeadMarker(ctx, key, revision, marker); err != nil {
		logger.With(errKey, err, "key", key).DebugContext(ctx, "could not update a parked Formation Lead reconciliation")
		return false
	}
	return changed
}
