// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

var errV2CreateMappingConflict = errors.New("conflicting recorded v2 create mapping")

const (
	v2CreatePending  = "pending"
	v2CreateRejected = "rejected"
)

type v2CreateResult struct {
	UID                   string            `json:"uid"`
	ProjectSFID           string            `json:"project_sfid,omitempty"`
	CommitteeUID          string            `json:"committee_uid,omitempty"`
	CommitteeSFID         string            `json:"committee_sfid,omitempty"`
	ContactSFID           string            `json:"contact_sfid,omitempty"`
	FormationLeadRevision uint64            `json:"formation_lead_revision,omitempty"`
	FormationLeadVersions map[string]uint64 `json:"formation_lead_versions,omitempty"`
}

func v2CreateMappingKey(resource, sfid string) string {
	return "v2_create_result." + resource + "." + sfid
}

// Reserve before POST so concurrent deliveries and unknown outcomes cannot
// repeat the create. Only a definitive rejection can release the reservation.
func reserveV2CreateMapping(ctx context.Context, resource, sfid string) (uint64, error) {
	key := v2CreateMappingKey(resource, sfid)
	revision, err := mappingStore.Create(ctx, key, []byte(v2CreatePending))
	if !errors.Is(err, ErrKeyExists) {
		return revision, err
	}
	entry, err := mappingStore.Get(ctx, key)
	if err != nil {
		return 0, err
	}
	if string(entry.Value) != v2CreateRejected {
		return 0, ErrKeyExists
	}
	return mappingStore.Update(ctx, key, []byte(v2CreatePending), entry.Revision)
}

func v2CreateDefinitivelyRejected(err error) bool {
	var projectErr *projectServiceError
	var committeeErr *committeeServiceError
	if !errors.As(err, &projectErr) && !errors.As(err, &committeeErr) {
		// Create clients wrap every API error; token errors happen before the request.
		return !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled)
	}
	var apiErr interface{ GoaErrorName() string }
	if !errors.As(err, &apiErr) {
		return false
	}
	switch apiErr.GoaErrorName() {
	case "BadRequest", "Forbidden", "NotFound", "Conflict":
		return true
	default:
		return false
	}
}

// Record the outcome before either mapping write. A retry can finish an
// interrupted publication from this result, never from a forward entry alone.
func recordV2CreateMapping(ctx context.Context, resource, sfid string, result v2CreateResult, revision uint64, createErr error) error {
	value := []byte(v2CreateRejected)
	if createErr != nil {
		definitive := v2CreateDefinitivelyRejected(createErr)
		if resource == "committee_member" {
			definitive = isDefinitiveMemberCreateFailure(createErr)
		}
		if !definitive {
			return nil // Retain the reservation for manual reconciliation.
		}
	} else {
		if !isUUID(result.UID) {
			return fmt.Errorf("%w: create response has no valid UID", errV2CreateMappingConflict)
		}
		var err error
		value, err = json.Marshal(result)
		if err != nil {
			return err
		}
	}
	_, err := mappingStore.Update(ctx, v2CreateMappingKey(resource, sfid), value, revision)
	return err
}

// Publish the reverse mapping first: a published forward mapping then lets the
// verifier proceed immediately. Claims never replace an owner or a tombstone.
func publishV2CreateMapping(ctx context.Context, resource, sourceSFID string, result v2CreateResult) error {
	if !isUUID(result.UID) {
		return fmt.Errorf("%w: invalid create result", errV2CreateMappingConflict)
	}
	forwardValue, reverseValue := result.UID, sourceSFID
	switch resource {
	case "project":
		if result.ProjectSFID != "" {
			return errV2CreateMappingConflict
		}
	case "committee":
		if result.ProjectSFID == "" || strings.Contains(result.ProjectSFID, ":") {
			return errV2CreateMappingConflict
		}
		reverseValue = result.ProjectSFID + ":" + sourceSFID
	case "committee_member":
		if !isUUID(result.CommitteeUID) || result.CommitteeSFID == "" || strings.Contains(result.CommitteeSFID, ":") ||
			strings.ContainsAny(result.ProjectSFID+result.ContactSFID, ":\t\r\n") {
			return errV2CreateMappingConflict
		}
		forwardValue = result.CommitteeUID + ":" + result.UID
		reverseValue = result.ProjectSFID + ":" + result.CommitteeSFID + ":" + result.ContactSFID
	default:
		return errV2CreateMappingConflict
	}
	forwardKey := resource + ".sfid." + sourceSFID
	forward, err := mappingStore.Get(ctx, forwardKey)
	if err == nil {
		if string(forward.Value) != forwardValue {
			return errV2CreateMappingConflict
		}
		if resource != "committee_member" {
			return nil // Another delivery has already published every prerequisite.
		}
	} else if !errors.Is(err, ErrKeyNotFound) {
		return err
	}
	if resource == "project" && result.FormationLeadVersions != nil {
		if err := markFormationLeadReconcile(ctx, result.UID, sourceSFID, result.FormationLeadRevision, result.FormationLeadVersions); err != nil {
			return fmt.Errorf("seeding initial Formation Lead processing history: %w", err)
		}
	}
	if resource == "committee_member" {
		if err := claimV2CreateMapping(ctx, committeeMemberRecordSFIDKey(result.UID), sourceSFID); err != nil {
			return err
		}
	}
	// An absent contact cannot drive v2→v1 writes. Keep the companion and
	// recorded result as ownership evidence without creating a reverse entry.
	if resource != "committee_member" || result.ContactSFID != "" {
		if err := claimV2CreateMapping(ctx, resource+".uid."+result.UID, reverseValue); err != nil {
			return err
		}
	}
	return claimV2CreateMapping(ctx, forwardKey, forwardValue)
}

func claimV2CreateMapping(ctx context.Context, key, value string) error {
	_, err := mappingStore.Create(ctx, key, []byte(value))
	if !errors.Is(err, ErrKeyExists) {
		return err
	}
	entry, err := mappingStore.Get(ctx, key)
	if err != nil {
		return err
	}
	if string(entry.Value) != value {
		return errV2CreateMappingConflict
	}
	return nil
}

func readV1ForwardMapping(ctx context.Context, resource, sfid string) (entry MappingEntry, recovered bool, err error) {
	key := resource + ".sfid." + sfid
	entry, err = mappingStore.Get(ctx, key)
	if !errors.Is(err, ErrKeyNotFound) {
		return entry, false, err
	}
	result, err := readV2CreateResult(ctx, resource, sfid)
	if err != nil {
		return MappingEntry{}, false, err
	}
	if err := publishV2CreateMapping(ctx, resource, sfid, result); err != nil {
		if errors.Is(err, ErrKeyNotFound) {
			return MappingEntry{}, false, errors.New("recorded v2 mapping changed during publication")
		}
		return MappingEntry{}, false, err
	}
	entry, err = mappingStore.Get(ctx, key)
	if errors.Is(err, ErrKeyNotFound) {
		// A disappearing forward claim must not be interpreted as permission
		// to POST again. Keep using the recorded result on later deliveries.
		return MappingEntry{}, false, errors.New("could not read published v2 mapping")
	}
	return entry, true, err
}

func readV2CreateResult(ctx context.Context, resource, sfid string) (v2CreateResult, error) {
	entry, err := mappingStore.Get(ctx, v2CreateMappingKey(resource, sfid))
	if err != nil {
		return v2CreateResult{}, err
	}
	switch string(entry.Value) {
	case v2CreateRejected:
		return v2CreateResult{}, ErrKeyNotFound
	case v2CreatePending:
		return v2CreateResult{}, errors.New("v2 create result pending or unknown; no new create allowed")
	}
	var result v2CreateResult
	if err := json.Unmarshal(entry.Value, &result); err != nil || !isUUID(result.UID) {
		return v2CreateResult{}, errV2CreateMappingConflict
	}
	return result, nil
}
