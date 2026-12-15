// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
)

// processMeetingEmailChanged applies lfx-events.identity.meeting_email_changed
// to the user's v1 Meeting email preference.
//
// Unlike the email handlers it does not re-read v2: no internal read of the v2
// meeting address exists yet. Events are applied in
// stream order (the consumer has MaxAckPending 1), and nothing is written when
// v1 already matches, so a replay emits no preference event to ITX.
//
//   - new_email empty (reset to the default): every Meeting row is deleted.
//   - otherwise the v1 email row for new_email supplies the EmailID. If v1 has
//     no active, verified row for it yet, the event is retried later, after the
//     address's email_added lands. The newest Meeting row is pointed at it (or
//     one is created), and any other Meeting row is deleted.
func processMeetingEmailChanged(ctx context.Context, evt identityEvent) error {
	log := identityHandlerLog(evt, "meeting_email_changed")
	// new_email is required: an empty value means "reset to the default",
	// so a missing key must not be read as a reset.
	var data struct {
		NewEmail *string `json:"new_email"`
	}
	if err := json.Unmarshal(evt.Data, &data); err != nil {
		return fmt.Errorf("%w: %v", errIdentityMalformed, err)
	}
	if data.NewEmail == nil {
		return fmt.Errorf("%w: data.new_email is required", errIdentityMalformed)
	}
	newEmail := strings.TrimSpace(*data.NewEmail)

	sfid, ok, err := resolveIdentityV1User(ctx, evt, log)
	if err != nil || !ok {
		return err
	}
	log = log.With("sfid", sfid)

	prefs, err := listV1EmailPreferences(ctx, sfid)
	if errors.Is(err, errV1UserServiceNotFound) {
		log.WarnContext(ctx, "v1 user not found in user-service, skipping")
		return nil
	}
	if err != nil {
		return fmt.Errorf("list v1 email preferences: %w", err)
	}
	var meeting []v1EmailPreference
	for _, p := range prefs {
		if strings.EqualFold(p.Type, v1MeetingPreferenceType) {
			meeting = append(meeting, p)
		}
	}

	if newEmail == "" {
		if len(meeting) == 0 {
			log.DebugContext(ctx, "v1 has no meeting preference, nothing to reset")
			return nil
		}
		if err := deleteV1MeetingPreferences(ctx, sfid, meeting); err != nil {
			return err
		}
		log.With("deleted", len(meeting)).InfoContext(ctx, "meeting preference reset in v1")
		return nil
	}

	emails, ok, err := readIdentityV1Emails(ctx, sfid, log)
	if err != nil || !ok {
		return err
	}
	row := findV1Email(emails, newEmail)
	if row == nil || !row.Active || !row.IsVerified || row.ID == "" {
		// The v1 preference routes reject an unverified address (400).
		return fmt.Errorf("%w: v1 has no active, verified row for the meeting address yet", errIdentityRetryLater)
	}

	// Select locally: API ordering (including across pages) is not required.
	// Valid RFC3339 creation dates sort newest first; ties and unavailable dates
	// use ascending ID so retries retain the same row regardless of list order.
	sort.Slice(meeting, func(i, j int) bool {
		iDate, iErr := time.Parse(time.RFC3339, meeting[i].CreatedDate)
		jDate, jErr := time.Parse(time.RFC3339, meeting[j].CreatedDate)
		if (iErr == nil) != (jErr == nil) {
			return iErr == nil
		}
		if iErr == nil && !iDate.Equal(jDate) {
			return iDate.After(jDate)
		}
		return meeting[i].ID < meeting[j].ID
	})
	if len(meeting) == 1 && meeting[0].EmailID == row.ID && !boolPtrToBool(meeting[0].IsDefault) {
		log.DebugContext(ctx, "v1 meeting preference already matches, nothing to write")
		return nil
	}

	switch {
	case len(meeting) == 0:
		if err := createV1EmailPreference(ctx, sfid, v1EmailPreferenceCreate{EmailID: row.ID, Type: v1MeetingPreferenceType, IsDefault: false}); err != nil {
			return fmt.Errorf("create v1 meeting preference: %w", err)
		}
	case meeting[0].EmailID != row.ID || boolPtrToBool(meeting[0].IsDefault):
		if err := patchV1EmailPreference(ctx, sfid, meeting[0].ID, v1EmailPreferenceUpdate{EmailID: row.ID, IsDefault: boolPtr(false)}); err != nil {
			return fmt.Errorf("update v1 meeting preference: %w", err)
		}
	}
	if len(meeting) > 1 {
		if err := deleteV1MeetingPreferences(ctx, sfid, meeting[1:]); err != nil {
			return err
		}
	}
	log.With("email_sfid", row.ID, "extra_deleted", max(len(meeting)-1, 0)).InfoContext(ctx, "meeting preference written to v1")
	return nil
}

// deleteV1MeetingPreferences deletes the given rows. A row that is already
// gone (404) counts as deleted.
func deleteV1MeetingPreferences(ctx context.Context, sfid string, rows []v1EmailPreference) error {
	for _, p := range rows {
		if err := deleteV1EmailPreference(ctx, sfid, p.ID); err != nil && !errors.Is(err, errV1UserServiceNotFound) {
			return fmt.Errorf("delete v1 meeting preference: %w", err)
		}
	}
	return nil
}
