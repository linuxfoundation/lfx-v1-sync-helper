<!-- Copyright The Linux Foundation and each contributor to LFX. -->
<!-- SPDX-License-Identifier: MIT -->

# Sync-helper Postgres bookkeeping cutover

The helper uses the existing `V1_MAPPINGS_DATABASE_URL` or `V1_MAPPINGS_PG*` credentials. The migration runs through the helper binary, needs no NATS or API clients, and only operates in `V1_MAPPINGS_STORE_MODE=postgres`. The deployed sync-helper and every Job that uses helper state must use the same database and mode. The service applies the embedded schema but uses legacy `v1_mappings` rows until the migration commits its activation receipt. It selects the backend at startup; restart after activation. If migrated rows or source receipts survive a partial restore without the activation receipt, startup refuses to fall back to legacy rows.

## Inventory and behavior

| Legacy family and value | Postgres destination | Principal readers/writers |
| --- | --- | --- |
| `create_attempt.committee.*`: versioned preparation, dispatch, recovery result and hashes; `create_scope.committee.*`: canonical scope owner | `sync_committee_create_attempts`, `sync_committee_create_scopes` | Committee create/recovery and parent-mapping checks; `--sync-committee` |
| `create_attempt.committee_member.*`: versioned IDs, optional result/fingerprint; `cleanup_attempt.committee_member.*`: fingerprint and cleanup phase | `sync_member_create_attempts`, `sync_member_cleanup_attempts` | Create/replay/delete; `--sync-committee-members` |
| `create_deleted.*`: permanent delete intent | `sync_create_deletions` | Committee/member deletes, recovery and replay |
| `pending.v1_to_v2.create.committee_member.<committee>.<hash>`: holder set or retained tombstone | `sync_member_create_claims` | Member create/delete and echo handlers; `--sync-committee-members` |
| Remaining `pending.*`: Unix seconds, optionally a PATCH body hash | `sync_pending_operations` | Echo handling and recent-write/no-op checks; settings updates, `--sync-committee-members`, `--backfill-committee-member-data`, `--backfill-project-classifications`, `--backfill-committee-members`, voting reconciliation, and member-delete repair |
| `backfill.member_settings.lock`: owner and heartbeat; `backfill.member_settings.committee.*`: original values and restore status | `sync_backfill_leases`, `sync_member_settings_holds` | `--backfill-committee-members` including resume and abandon, live settings guards, `--tombstone-v1-objects` (read-only lease check) |
| `formation-lead-reconcile.*`: obligation, due time, and per-field/source revision watermarks | `sync_formation_lead_reconciles` | Project event handlers and reconcile worker, including prefix enumeration |
| `committee_review_reconcile.*`: committee UID; `committee_review_write.*`: attestation or explicit cleared value | `sync_committee_review_reconciles`, `sync_committee_review_writes` | Committee base/review event handlers and pending-write recovery |
| `workspace.uid.*`: workspace UID plus project associations, or legacy bare UID | `sync_workspace_cache` | `--backfill-workspaces` reads the cached association list to compute deletes |
| `v1_org.*`, `v1_org_lock.*`, and the three retired Auth0 backfill cursors | Cleanup receipt only | No active readers/writers. Org lookups use the v1 database; cursor jobs were removed in LFXV2-1507. |

Create-only ownership, CAS, and delete/recreate revision ordering use Postgres uniqueness and the existing monotonic revision sequence. Migrated rows receive new store revisions, so no worker can carry a pre-cutover CAS token forward. Timestamps, holder tokens, phases, tombstones, and empty-state distinctions survive the copy. Existing echo/claim freshness windows, write confirmation behavior, lease takeover, and hold grace periods still use the stored times. The migration does not renew them, expire permanent fences, or retry an uncertain create. Nested claim holders, workspace associations, and formation field watermarks are stored in JSONB columns on their own keyed rows.

`v1_mappings` retains `project.{sfid,uid}.*`, `committee.{sfid,uid}.*`, and `committee_member.{sfid,uid,record_sfid}.*`. The lookup RPC exposes only these families. Confirm deployed callers still use them before rollout; the mapping HTTP API, the Self Serve helpers, and the known meeting, mailing-list, voting, and survey adapters use project, committee, or member translations. Historical meeting records and old user indexes are outside this migration; audit them with their owners before separately removing any copies. An unclassified key in a helper namespace fails the migration and requires an ownership decision.

## Rehearse in dev, then repeat in prod

Use the same pinned image for all steps. Run it in the target environment with the deployment's database settings or against a securely forwarded connection to the same primary. The commands take only the migration flag; `dry-run` is an explicit mode, not a modifier of `apply`.

```sh
lfx-v1-sync-helper --migrate-bookkeeping=dry-run
# Pause writers and verify database/consumer state before proceeding.
lfx-v1-sync-helper --migrate-bookkeeping=apply
lfx-v1-sync-helper --migrate-bookkeeping=verify
# Restart on the pinned version, verify live behavior, and observe before cleanup.
lfx-v1-sync-helper --migrate-bookkeeping=cleanup
```

1. Verify the database and `postgres` mode for the service and Jobs. Confirm a recoverable database backup, inspect NATS retention and durable consumer positions, and confirm the maintenance window can hold the backlog. Run `dry-run` without a write pause for a first inventory; it reports row counts by family and validates the input encoding without writing or bootstrapping schema. A row-specific failure reports the source revision (`v1_mappings.version`) so an operator can locate it without exposing its key or value in logs. Check the duration and count before scheduling the cutover. If the source scan cannot finish within the command's bounds, adjust the migration before pausing service.
2. Suspend rollouts that could restart an older binary. Stop and drain every sync-helper instance and every one-shot/cron writer, including any old KV-to-Postgres backfill. Wait for in-flight API calls to finish; investigate unknown outcomes without clearing attempts. End or restore active member-settings backfills before stopping them, and confirm any remaining leases/holds are expected. Leave upstream replication and durable streams intact, and pause callers that would otherwise run incompatible Jobs during the window.
3. Run `apply`, then `verify` while workers remain stopped. `apply` copies each row without overwriting conflicting state, checks the decoded destination and source revisions, then commits the receipt with the copy in the same transaction. An interrupted or failed apply leaves the old source authoritative. `verify` checks both values and exact counts; rerunning apply before resume performs the same comparisons. Capture summaries without exporting values. Any mismatch blocks resume. The migration shares the old backfill's advisory lock and takes a bounded table lock; neither lock can prevent an already dispatched API call from completing.
4. Restart only the upgraded instances in Postgres mode and release upgraded Jobs. Verify durable consumers resume and converge, translation lookups return live/missing/tombstoned replies as expected, and a helper-state key is rejected. Check representative committee/member replay, write echo suppression, formation/review reconciliation, and one-shot lease/hold and workspace reads. Review retry, duplicate-create, and backlog metrics before considering cleanup. After workers resume, the new state naturally diverges; the source-vs-destination `verify` mode is meant for the paused cutover.
5. After observation and separate approval, run `cleanup` in a brief quiet window. It deletes only the exact old revisions recorded by `apply`, including the explicitly retired org/cache and cursor rows. If any legacy source revision changed, or a new legacy helper row appeared, cleanup refuses the whole deletion. The job does not delete canonical translations, historical meeting rows, or unrelated indexes. Repeat the live checks afterward.

## Rollback

- Before `apply` commits, restart the old Postgres release against the unchanged source. After activation but before any upgraded worker writes, the old Postgres release can still use the unchanged source if no cleanup ran; stop all upgraded workers first. A reattempt with the new release then needs a fresh verified copy/activation: the existing receipt intentionally rejects silent divergence. Do not mix the two releases after activation.
- After upgraded writes or cleanup, use a forward fix. A rollback to a legacy reader requires an explicit reverse reconciliation from the new tables, including deletes, tombstones, leases, and fences, with all writers paused. Neither a stale KV bucket nor a backup of the old rows provides that reconciliation. `dual` rejects an activated database, and `kv` has no database connection with which to detect activation; keep both modes out of cutover environments. The old live KV import refuses an activated database on the new binary; old images must be retired operationally.
- Retiring the KV bucket remains a separate rollout with its existing reader/writer, denial, and workflow checks. Keep the legacy KV-to-Postgres audit from before cleanup, and attach post-apply verification and cleanup results. A legacy audit run after cleanup reports moved state as missing from `v1_mappings` because it compares only the flat tables. Reconcile those findings with the migration evidence; never waive unrelated gaps or restore legacy values to make the audit green.
