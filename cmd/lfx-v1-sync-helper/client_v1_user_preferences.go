// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
)

// v1 user-service email-preference routes used by the meeting-invitation
// handler (lfx-self-serve-ops#2073).

// v1MeetingPreferenceType is the preference type that holds a user's
// meeting-invitation address.
const v1MeetingPreferenceType = "Meeting"

// v1EmailPreferencePageSize is the page size for listing preferences.
const v1EmailPreferencePageSize = 100

// v1EmailPreferenceMaxPages bounds the listing loop.
const v1EmailPreferenceMaxPages = 10

// v1EmailPreference is one user_email_preference row.
type v1EmailPreference struct {
	ID               string `json:"ID"`
	EmailID          string `json:"EmailID"`
	ProjectID        string `json:"ProjectID"`
	Type             string `json:"Type"`
	IsDefault        *bool  `json:"IsDefault"`
	CreatedDate      string `json:"CreatedDate"`
	LastModifiedDate string `json:"LastModifiedDate"`
}

// v1EmailPreferenceCreate is the POST body.
type v1EmailPreferenceCreate struct {
	EmailID   string `json:"EmailID"`
	Type      string `json:"Type"`
	IsDefault bool   `json:"IsDefault"`
}

// v1EmailPreferenceUpdate is the PATCH body. IsDefault false makes the row use
// EmailID instead of the user's primary address.
type v1EmailPreferenceUpdate struct {
	EmailID   string `json:"EmailID"`
	IsDefault *bool  `json:"IsDefault,omitempty"`
}

// fetchV1EmailPreferences lists every email preference of a v1 user, newest
// first (the user-service orders by creation date, descending).
func fetchV1EmailPreferences(ctx context.Context, sfid string) ([]v1EmailPreference, error) {
	var all []v1EmailPreference
	for page := 0; page < v1EmailPreferenceMaxPages; page++ {
		apiURL := v1UserServiceURL("v1", "users", sfid, "preferences", "emails") +
			"?pageSize=" + strconv.Itoa(v1EmailPreferencePageSize) + "&offset=" + strconv.Itoa(len(all))
		status, body, err := doV1UserServiceRequest(ctx, http.MethodGet, apiURL, nil, v1UserReadBodyLimit, nil)
		if err != nil {
			return nil, err
		}
		if status != http.StatusOK {
			return nil, classifyV1UserServiceStatus("list v1 email preferences", status)
		}
		var list struct {
			Data     []v1EmailPreference `json:"Data"`
			Metadata struct {
				TotalSize int `json:"TotalSize"`
			} `json:"Metadata"`
		}
		if err := json.Unmarshal(body, &list); err != nil {
			return nil, fmt.Errorf("decode v1 email preferences: %w", err)
		}
		all = append(all, list.Data...)
		if len(list.Data) == 0 || len(all) >= list.Metadata.TotalSize {
			return all, nil
		}
	}
	return nil, fmt.Errorf("list v1 email preferences: more than %d pages", v1EmailPreferenceMaxPages)
}

// sendV1EmailPreferenceCreate creates one email preference.
func sendV1EmailPreferenceCreate(ctx context.Context, sfid string, pref v1EmailPreferenceCreate) error {
	status, _, err := doV1UserServiceRequest(ctx, http.MethodPost, v1UserServiceURL("v1", "users", sfid, "preferences", "emails"),
		pref, v1UserServiceBodyLimit, nil)
	if err != nil {
		return err
	}
	if status != http.StatusCreated {
		return classifyV1UserServiceStatus("create v1 email preference", status)
	}
	return nil
}

// sendV1EmailPreferencePatch updates one email preference.
func sendV1EmailPreferencePatch(ctx context.Context, sfid, preferenceID string, update v1EmailPreferenceUpdate) error {
	status, _, err := doV1UserServiceRequest(ctx, http.MethodPatch, v1UserServiceURL("v1", "users", sfid, "preferences", "emails", preferenceID),
		update, v1UserServiceBodyLimit, nil)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return classifyV1UserServiceStatus("update v1 email preference", status)
	}
	return nil
}

// sendV1EmailPreferenceDelete deletes one email preference.
func sendV1EmailPreferenceDelete(ctx context.Context, sfid, preferenceID string) error {
	status, _, err := doV1UserServiceRequest(ctx, http.MethodDelete, v1UserServiceURL("v1", "users", sfid, "preferences", "emails", preferenceID),
		nil, v1UserServiceBodyLimit, nil)
	if err != nil {
		return err
	}
	if status != http.StatusNoContent && status != http.StatusOK {
		return classifyV1UserServiceStatus("delete v1 email preference", status)
	}
	return nil
}

// Injectable for tests.
var (
	listV1EmailPreferences  = fetchV1EmailPreferences
	createV1EmailPreference = sendV1EmailPreferenceCreate
	patchV1EmailPreference  = sendV1EmailPreferencePatch
	deleteV1EmailPreference = sendV1EmailPreferenceDelete
)
