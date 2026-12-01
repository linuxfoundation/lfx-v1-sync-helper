// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"context"
	"flag"
	"fmt"
	"strings"
	"time"
)

// abandonCommitteeSettingsHolds is the way out for a settings hold that
// --backfill-committee-members cannot restore (for example a v2 4xx on the
// base write, or v2 still differing after the restore). Such a hold keeps the
// live sync of its fields off and makes every later live run refuse to start.
// An operator first sets the committee's v2 settings by hand, then runs this:
// each listed committee's unrestored hold is marked restored with
// restore_note=abandoned, without writing v2. The hold then stops guarding the
// committee once settingsHoldGrace has passed. It takes the run lease, so no
// live run restores a hold at the same time; losing the lease stops it before
// its next write, since a run that took over may have replaced a hold with
// one of its own. A dry run only reports each hold and the committee's
// current v2 settings.
//
// Unless force is set, a hold is not abandoned while v2 cannot be read or a
// relaxed field's v2 value differs from the recorded original
// (checkAbandonedHoldV2): once the hold's grace ends, the next v2 settings
// event would send that "off" value to v1, dropping the requirement on both
// sides. A dry run reports the same refusal, so it fails when the live run
// would.
func abandonCommitteeSettingsHolds(ctx context.Context, committeeUIDs []string, dryRun, force bool) error {
	if len(committeeUIDs) == 0 {
		return fmt.Errorf("--abandon-hold needs at least one committee UID")
	}
	if !dryRun {
		lease, err := acquireMemberBackfillLock(ctx)
		if err != nil {
			return err
		}
		defer lease.Release(context.WithoutCancel(ctx))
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
	var failed []string
	for i, uid := range committeeUIDs {
		if ctx.Err() != nil {
			failed = append(failed, committeeUIDs[i:]...)
			logger.With(errKey, ctx.Err(), "committee_uids", committeeUIDs[i:]).
				ErrorContext(ctx, "stopped abandoning committee settings holds; the run lease was lost or the run was cancelled")
			break
		}
		if err := abandonCommitteeSettingsHold(ctx, uid, dryRun, force); err != nil {
			failed = append(failed, uid)
			logger.With(errKey, err, "committee_uid", uid).ErrorContext(ctx, "failed to abandon committee settings hold")
		}
	}
	if len(failed) > 0 {
		return fmt.Errorf("failed to abandon %d committee settings hold(s): %s", len(failed), strings.Join(failed, ", "))
	}
	return nil
}

// memberBackfillRunFlags are the --backfill-committee-members flags that
// --abandon-hold would ignore; main rejects them with it.
var memberBackfillRunFlags = []string{"relax-committee-settings", "committee", "exclude-project", "settle-timeout", "limit", "emit-rate"}

// setFlagsAmong returns the names in names that were set on the command line.
func setFlagsAmong(names []string) []string {
	want := map[string]bool{}
	for _, n := range names {
		want[n] = true
	}
	var set []string
	flag.Visit(func(f *flag.Flag) {
		if want[f.Name] {
			set = append(set, "--"+f.Name)
		}
	})
	return set
}

func abandonCommitteeSettingsHold(ctx context.Context, committeeUID string, dryRun, force bool) error {
	hold, revision, err := getCommitteeSettingsHold(ctx, committeeUID)
	if err != nil {
		return fmt.Errorf("reading committee settings hold: %w", err)
	}
	log := logger.With("committee_uid", committeeUID, "committee_sfid", hold.CommitteeSFID, "state", hold.State,
		"relaxed_fields", hold.RelaxedFields, "original_enable_voting", hold.OriginalEnableVoting,
		"original_business_email_required", hold.OriginalBusinessEmailRequired)
	if hold.State == holdStateRestored {
		log.With("restore_note", hold.RestoreNote).InfoContext(ctx, "committee settings hold is already restored; nothing to abandon")
		return nil
	}
	// Show the current v2 values next to the recorded ones, so the operator
	// can confirm the manual fix.
	enableVoting, businessEmailRequired, readErr := readCommitteeOrgSettings(ctx, committeeUID)
	if readErr != nil {
		log = log.With("v2_read_error", readErr.Error())
	} else {
		log = log.With("v2_enable_voting", enableVoting, "v2_business_email_required", businessEmailRequired)
	}
	if checkErr := checkAbandonedHoldV2(hold, enableVoting, businessEmailRequired, readErr); checkErr != nil {
		if !force {
			log.With(errKey, checkErr).ErrorContext(ctx, "not abandoning committee settings hold: fix the committee's v2 settings first, or pass --force")
			return fmt.Errorf("not abandoning: %w", checkErr)
		}
		log = log.With("forced_over", checkErr.Error())
		log.WarnContext(ctx, "--force: abandoning committee settings hold although v2 was not confirmed fixed")
	}
	if dryRun {
		log.InfoContext(ctx, "dry run: would abandon committee settings hold")
		return nil
	}
	// The lease heartbeat gives up well before another run may take over, so
	// a write made while ctx is live cannot touch a successor run's hold.
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("not abandoning: %w", err)
	}
	now := time.Now().UTC()
	hold.State, hold.RestoredAt, hold.RestoreNote = holdStateRestored, &now, holdNoteAbandoned
	if _, err := putCommitteeSettingsHold(ctx, hold, revision); err != nil {
		return fmt.Errorf("marking hold abandoned: %w", err)
	}
	log.WarnContext(ctx, "abandoned committee settings hold without writing v2; its settings are what the operator set")
	return nil
}

// checkAbandonedHoldV2 reports why v2 is not confirmed fixed for a hold: the
// v2 read failed, or a relaxed field's v2 value differs from its recorded
// original. A hold without recorded fields relaxes both, as in the guards.
func checkAbandonedHoldV2(hold *committeeSettingsHold, enableVoting, businessEmailRequired bool, readErr error) error {
	if readErr != nil {
		return fmt.Errorf("cannot read the committee's v2 settings: %w", readErr)
	}
	relaxes := func(field string) bool { return len(hold.RelaxedFields) == 0 || hold.relaxes(field) }
	var differing []string
	if relaxes(holdFieldEnableVoting) && enableVoting != hold.OriginalEnableVoting {
		differing = append(differing, fmt.Sprintf("%s (v2 %t, original %t)", holdFieldEnableVoting, enableVoting, hold.OriginalEnableVoting))
	}
	if relaxes(holdFieldBusinessEmailRequired) && businessEmailRequired != hold.OriginalBusinessEmailRequired {
		differing = append(differing, fmt.Sprintf("%s (v2 %t, original %t)", holdFieldBusinessEmailRequired, businessEmailRequired, hold.OriginalBusinessEmailRequired))
	}
	if len(differing) > 0 {
		return fmt.Errorf("v2 differs from the hold's original values: %s", strings.Join(differing, ", "))
	}
	return nil
}
