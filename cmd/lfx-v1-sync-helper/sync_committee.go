// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"context"
	"errors"
	"fmt"
)

// syncSingleCommittee performs a targeted v2->v1 sync for one committee identified
// by its v2 UID, reusing the same durable create path (syncCommitteeCreateToV1 ->
// createOrRecoverCommittee) the live "lfx.committee.created" indexer event uses.
// Intended for repairing a committee that was created in v2 before this durable
// create/retry path existed, or otherwise never received a successful indexer
// event — such a committee has no "committee.uid.<uid>" mapping at all and is
// never revisited by anything in the live pipeline.
//
// Idempotent and safe to re-run: syncCommitteeCreateToV1 itself no-ops when a
// non-tombstoned "committee.uid.<uid>" mapping already exists.
func syncSingleCommittee(ctx context.Context, committeeUID string, dryRun bool) error {
	log := logger.With("committee_uid", committeeUID, "dry_run", dryRun)
	log.InfoContext(ctx, "starting single-committee sync")

	entry, err := getMappingEntryWithRetry(ctx, "committee.uid."+committeeUID)
	switch {
	case err == nil && !isTombstonedMapping(entry.Value):
		log.With("mapping_value", string(entry.Value)).
			InfoContext(ctx, "committee already has a v1 mapping, nothing to do")
		return nil
	case err != nil && !errors.Is(err, ErrKeyNotFound):
		return fmt.Errorf("checking existing mapping for %s: %w", committeeUID, err)
	}

	base, _, err := fetchCommitteeBase(ctx, committeeUID)
	if err != nil {
		return fmt.Errorf("fetching committee base for %s: %w", committeeUID, err)
	}
	if base == nil {
		return fmt.Errorf("no committee found in v2 for UID %s", committeeUID)
	}

	projectUID := stringPtrToString(base.ProjectUID)
	if projectUID == "" {
		return fmt.Errorf("committee %s has no project UID, cannot resolve v1 project SFID", committeeUID)
	}

	projectEntry, err := getMappingEntryWithRetry(ctx, "project.uid."+projectUID)
	if err != nil {
		return fmt.Errorf("resolving v1 project SFID for project UID %s: %w", projectUID, err)
	}
	if isTombstonedMapping(projectEntry.Value) {
		return fmt.Errorf("project %s mapping is tombstoned, cannot sync committee %s", projectUID, committeeUID)
	}
	projectSFID := string(projectEntry.Value)
	if projectSFID == "" {
		return fmt.Errorf("empty v1 project SFID for project UID %s", projectUID)
	}

	name := stringPtrToString(base.Name)
	category := stringPtrToString(base.Category)
	data := map[string]any{
		"name":              name,
		"category":          category,
		"description":       stringPtrToString(base.Description),
		"website":           stringPtrToString(base.Website),
		"join_mode":         base.JoinMode,
		"mailing_list":      stringPtrToString(base.MailingList),
		"chat_channel":      stringPtrToString(base.ChatChannel),
		"sso_group_name":    stringPtrToString(base.SsoGroupName),
		"sso_group_enabled": base.SsoGroupEnabled,
		"public":            base.Public,
		"display_name":      stringPtrToString(base.DisplayName),
		"enable_voting":     base.EnableVoting,
		"parent_uid":        stringPtrToString(base.ParentUID),
	}

	log.With("project_uid", projectUID, "project_sfid", projectSFID, "name", name, "category", category).
		InfoContext(ctx, "resolved committee and parent project")

	if dryRun {
		log.With("project_sfid", projectSFID, "name", name, "category", category).
			InfoContext(ctx, "[dry-run] would create committee in v1 and store forward/reverse mappings")
		return nil
	}

	return syncCommitteeCreateToV1(ctx, committeeUID, projectSFID, data)
}
