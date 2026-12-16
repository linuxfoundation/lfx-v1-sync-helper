# AGENTS.md

This file provides essential information for AI agents working on the LFX v1 Sync Helper codebase. It focuses on development workflows, architecture understanding, and build processes needed for making code changes.

> **Important: invoke `/lfx-skills:lfx` for any cross-repo task or "where does X live" question.** Routes to owning repos and pulls in their CLAUDE.md, skills, and rules. If `/lfx-skills:lfx` is not found, install with `/plugin marketplace add linuxfoundation/lfx-skills` then `/plugin install lfx-skills@lfx-skills`.

## Repository Overview

The LFX v1 Sync Helper enables data synchronization between LFX v1 and LFX One (v2) platforms with three main components:

1. **Meltano ETL Pipeline**: Python-based data extraction and loading (DynamoDB → NATS KV)
2. **v1-sync-helper Service**: Go microservice for data synchronization (NATS KV → LFX One APIs)
3. **Helm Charts**: Kubernetes deployment manifests

## Architecture Overview

### Data Flows
```text
LFX v1 Sources → Meltano → NATS KV → v1-sync-helper → LFX One APIs
```

### Key Components
- **DynamoDB** + **PostgreSQL (Projects/Committees)** → **Meltano** → **NATS KV Bucket (`v1-objects`)**
- **NATS KV Watcher** → **v1-sync-helper** → **LFX One Project/Committee Services**
- **JWT Authentication** via Heimdall impersonation for secure API calls
- **ID Mappings** stored in NATS KV bucket (`v1-mappings`)
- **Data Encoding** supports both JSON and MessagePack formats with automatic detection

## Repository Structure

```text
lfx-v1-sync-helper/
├── meltano/                   # Python ETL pipeline
│   ├── meltano.yml            # Main Meltano configuration
│   └── load/target-nats-kv/   # Custom NATS KV target plugin
├── cmd/lfx-v1-sync-helper/    # Go microservice source
├── charts/lfx-v1-sync-helper/ # Helm deployment charts (Chart.yaml version is dynamic on release)
├── docker/                    # Docker build configurations
│   ├── Dockerfile.v1-sync-helper  # Go service container
│   └── Dockerfile.meltano         # Python ETL container
├── .github/workflows/         # CI/CD pipelines
├── Makefile                   # Build automation
└── pyproject.toml             # Python dependency management (uv)
```

## Development Workflow

### Local Setup

1. **Initialize Python environment:**
   ```bash
   uv sync
   ```

2. **Verify Meltano installation:**
   ```bash
   cd meltano
   uv run meltano dragon
   ```

3. **Build Go service:**
   ```bash
   make build
   ```

4. **Run all checks:**
   ```bash
   make check  # Runs fmt, vet, lint
   ```

## Build System (Makefile)

### Container Build Targets

| Target                        | Description                                             |
|-------------------------------|---------------------------------------------------------|
| `all`                         | Complete build pipeline (clean, deps, fmt, lint, build) |
| `build`                       | Compile optimized Go binary                             |
| `debug`                       | Build with debug symbols and race detection             |
| `clean`                       | Clean build artifacts                                   |
| `check`                       | Run formatting, vetting, and linting                    |
| `docker-build-v1-sync-helper` | Build Go service container                              |
| `docker-build-meltano`        | Build Python ETL container                              |
| `docker-build-all`            | Build both containers                                   |
| `docker-run-v1-sync-helper`   | Run Go service container (requires .env)                |
| `docker-run-meltano`          | Run Meltano container (shows dragon)                    |

### Container Configuration

- **v1-sync-helper Image:** `ghcr.io/linuxfoundation/lfx-v1-sync-helper/v1-sync-helper:latest`
- **Meltano Image:** `ghcr.io/linuxfoundation/lfx-v1-sync-helper/meltano:latest`

## Container Builds

### v1-sync-helper (Go Service)
- **Multi-stage build** with Chainguard base images
- **Multi-architecture:** linux/amd64, linux/arm64
- **Security:** Non-root execution, minimal attack surface
- **Build:** `make docker-build-v1-sync-helper`

### Meltano (Python ETL)
- **uv-based dependency management** with locked dependencies
- **Multi-stage build** for optimal image size
- **ADR-0001 compliant** Python containerization
- **Build:** `make docker-build-meltano`
- **Entry:** `ENTRYPOINT ["meltano"]` with flexible command support

## Code Architecture

### Go Service (v1-sync-helper)

#### Key Implementation Patterns
1. **KV Bucket Watcher**: Watches NATS KV bucket instead of direct message consumption
2. **Direct API Calls**: Routes data via LFX One API services
3. **JWT Authentication**: Reuses Heimdall's signing key for secure API calls
4. **Mapping Storage**: Maintains v1-to-v2 ID mappings in NATS KV

#### User Impersonation Logic
- **Machine Users** (`@clients` suffix): Principal `{client_id}@clients`, Subject `{client_id}`
- **Regular Users**: Lookup via LFX v1 User Service API, 6-hour cache with 10-minute refresh
- **Fallback**: `v1_sync_helper@clients` when lookup fails

#### Scaling Architecture
- **JetStream Pull Consumer** with delivery groups for horizontal scaling
- **Non-ephemeral consumer** for reliability
- **Load-balanced message processing** across instances

#### Data Format Handling
- **Automatic Detection**: Tries MessagePack first, falls back to JSON
- **Backward Compatible**: Can read both JSON and MessagePack encoded data
- **Format Agnostic**: Processing logic unchanged regardless of encoding format

#### v1-mappings Store (`mapping_store*.go`) — LFXV2-2985

The v1-mappings backing store is behind a `MappingStore` port so callers stay identical across the KV → Postgres migration. The store surface mirrors `jetstream.KeyValue` (Get / Put / Update / Create / Delete with revision-based optimistic concurrency), and every online call site that previously used `mappingsKV.<op>` will be routed through the package-global `mappingStore` variable.

Backends:

- **`kvMappingStore`** (`mapping_store_kv.go`) — thin adapter over the existing `jetstream.KeyValue` bucket. Translates jetstream sentinel errors (`ErrKeyNotFound`, `ErrKeyExists`, JS API code 10071 "wrong last sequence") to the port-level sentinels (`ErrKeyNotFound`, `ErrKeyExists`, `ErrRevisionMismatch`). Uses the existing `isRevisionMismatchError` helper for CAS mismatch detection.
- **`pgMappingStore`** (`mapping_store_pg.go`) — pgx over the `v1_mappings` table. Translates the KV tombstone sentinel (`[]byte("!del")`) to the `tombstoned` boolean column on write and re-materialises it on read, so `isTombstonedMapping(entry.Value)` fires identically across backends. Update uses `UPDATE ... WHERE version=$expected RETURNING version` (zero rows → `ErrRevisionMismatch`); Create uses `INSERT ... ON CONFLICT DO NOTHING RETURNING version` (zero rows → `ErrKeyExists`); Put unconditionally upserts. Every successful write draws its new `version` from a shared sequence (`v1_mappings_version_seq`, defined in `internal/schema/schema.sql`) so revisions advance monotonically across delete/recreate cycles — matching NATS KV semantics, and defending against a stale-revision CAS that would otherwise succeed after a delete-and-recreate.
- **`dualMappingStore`** (`mapping_store_dual.go`) — the safe steady state during rollout. **KV is authoritative** for reads and CAS; Postgres is a best-effort shadow written by a background worker so a diff scan can validate PG before flipping to `V1MappingsStoreModePostgres`. Every mutation acquires a per-key mutex, writes KV synchronously, and then enqueues a shadow task on a bounded FIFO queue and returns. A single mirror worker drains the queue and executes each PG op inside its own bounded child context (`defaultDualMirrorTimeout`, 5s). Callers are **never blocked by Postgres latency**, so an N-mutation event completes in O(N × KV latency) rather than O(N × mirror timeout) — degraded PG cannot push a handler past the NATS AckWait and trigger redelivery. Per-key ordering is preserved by (a) holding the per-key mutex across both KV write and enqueue, and (b) using a single worker + FIFO queue on the drain side. Backpressure: when the queue is full new tasks are dropped with an ERROR log; drift is accepted per the cutover contract. If KV fails the whole op fails and PG is untouched (so a rollback to `V1MappingsStoreModeKV` sees a consistent state). Reads never consult PG — this deliberately avoids the CAS-revision-mismatch, stale-PG-serves-old-row, and PG-delete-failure-resurrection problems inherent in a PG-primary-with-KV-fallback design. `main.go` type-asserts and calls `Close()` during graceful shutdown so pending shadow work is drained before the pod exits (bounded by `defaultDualMirrorDrainTimeout`, 5s).

Mode selection (`V1_MAPPINGS_STORE_MODE`, default `kv` while LFXV2-2985 is WIP):

- **`kv`**: adapter only, no pgxpool opened. Pre-migration behaviour bit-for-bit. **Default** until the online writer migration and cutover diff scan land.
- **`dual`**: opens the pgxpool, applies `internal/schema/schema.sql`, wraps both backends in `dualMappingStore`. KV-authoritative reads + best-effort PG shadow writes; safe to opt into once Postgres wiring is in place.
- **`postgres`**: opens the pgxpool and returns `pgMappingStore` directly. Only flip after a diff scan confirms PG matches KV row-for-row (silent stale reads are exactly what the `dual`-mode design defers to that diff).

Boot ordering (`main.go`): NATS + KV bucket handles → when a one-shot flag is set, `openOneShotMappingStore` wires the mode-configured `mappingStore` (see **One-shot jobs** below; a KV adapter is wired first so `--backfill-v1-mappings-to-postgres` and `--reconcile-project-staff-file` never see a nil store) → one-shot flags dispatch (each exits via `exitOneShot`, which drains the dual mirror queue and closes the pool, before the long-running service path) → the mode-configured `mappingStore` is wired via `initMappingStore(ctx, cfg, mappingsKV)` (which may open pgxpool + `schema.Apply`) → subscriptions. `pgPool` is a package-global closed in graceful shutdown; nil in `kv` mode.

**One-shot jobs** (`mapping_store_list.go`). dev and prod run `V1_MAPPINGS_STORE_MODE=postgres`, where the KV bucket is no longer written, so every one-shot reads and writes the same backend as the deployment. `openOneShotMappingStore` returns the KV adapter in `kv` mode, `pgMappingStore` in `postgres` mode and the KV-authoritative `dualMappingStore` in `dual` mode. Unlike `initMappingStore` it never applies schema: it fails when `v1_mappings` is missing (`checkV1MappingsTableExists`), so a Job pointed at an empty database cannot treat every record as unmapped. Enumerate a key family with `listMappingsWithPrefix(ctx, prefix)`, never `ScanSubjectData` on `KV_v1-mappings`: it calls `ListPrefix` on stores that implement `mappingPrefixLister` (`pgMappingStore`) and scans the KV stream with `prefix+"*"` otherwise (kv and dual, where KV is authoritative). Both return mapping key → value with tombstones as `!del`, restricted to one token after the prefix (the KV `*` semantics). Point reads use `mappingStore.Get`, never `mappingsKV.Get`. Exclusions: `--backfill-v1-mappings-to-postgres` reads the KV bucket by design, `--reconcile-project-staff-file` and `--tombstone-v1-objects` open a Get-only reader (`openReadOnlyMappingReader`: KV in kv and dual, `pgMappingStore` in postgres; no schema, no mirror worker), and `v1-objects` stays on KV. Every Job manifest under `manifests/` that touches mappings sets `V1_MAPPINGS_STORE_MODE` and the `V1_MAPPINGS_PG*` fields from `v1-sync-helper-secrets`; keep the mode equal to the deployment's (lfx-v2-argocd `values/<env>/lfx-v1-sync-helper.yaml`).

**Adding a new caller.** Import the sentinel errors from mapping_store.go, use `mappingStore.<op>` in place of `mappingsKV.<op>`, and switch `err == jetstream.ErrKeyNotFound` checks to `errors.Is(err, ErrKeyNotFound)`. The `entry.Value()` method call becomes the `entry.Value` field access. Most online callers were migrated in LFXV2-2985; see `lookup_handler.go` for the reference example and `handlers.go` / `lfx_v1_client.go` / `ingest_indexer.go` for the retry / cache / indexer patterns.

**Chart wiring.** The Postgres cluster is provisioned by `charts/lfx-v1-sync-helper/templates/database.yaml`, selected via `.Values.database.mode` (`external` | `database` | `cluster+database`). The app deployment forwards CNPG operator-managed `<clusterName>-app` Secret keys (or external Secret keys, or a single-key `V1_MAPPINGS_DATABASE_URL`) as `V1_MAPPINGS_*` env vars (distinct from `V1_DB_*`, which addresses the read-only Salesforce replica) and the service composes the libpq DSN in-process via `Config.ResolveV1MappingsDatabaseURL` — never as a literal env-var value, to avoid leaking the password through `kubectl describe pod`. When `database.mode=external` with no `secretName`, the deployment injects `V1_MAPPINGS_STORE_MODE=kv` automatically so a chart install without Postgres wiring still boots. Setting `.Values.app.environment.V1_MAPPINGS_STORE_MODE.value` overrides that safety fallback.

#### KV key bounds (`kv_key_guard.go`) — lfx-self-serve-ops#1933

- **Why:** identifiers from NATS messages become KV keys. A key of a few KB makes the helper emit a subject longer than the server's `max_control_line`; the server closes the connection and `ClosedHandler` exits the process, and JetStream redelivery repeats it.
- **Backstop:** `main.go` wraps both bucket handles (`v1KV`, `mappingsKV`) in `boundedKeyValue`, which rejects a key-taking call (`Get`, `GetRevision`, `Put`, `PutString`, `Create`, `Update`, `Delete`, `Purge`, `History`) with `ErrInvalidKey` before any NATS operation. The key limit is `maxKVSubjectLen` (256) minus the bucket's direct-get prefix (`$JS.API.DIRECT.GET.KV_<bucket>.$KV.<bucket>.`), i.e. 208 for `v1-objects` and 206 for `v1-mappings`. Keys must also be legal NATS KV keys. `pgMappingStore` applies the same check (`validateMappingKey`), so `postgres` mode rejects the same keys and a rollback to `kv` never meets an unaddressable row.
  - **Subject bound:** the direct-get, publish and `STREAM.MSG.GET` subjects used by `Get`/`GetRevision`/`Put`/`PutString`/`Create`/`Update`/`Delete`/`Purge` never exceed 256 bytes. `History` and the watch/list methods create a consumer instead; that `CONSUMER.CREATE` subject is longer by a fixed amount (API prefix plus the generated consumer name), still far below the server's 4096-byte `max_control_line`.
  - **Pattern guard:** `Watch`, `WatchFiltered` and `ListKeysFiltered` validate every pattern (`validateKVPattern`): non-empty, at most the key limit, non-empty `.` tokens, each `*`, `>` (last token only) or `[-/_=a-zA-Z0-9]`. `Keys`, `ListKeys` and `WatchAll` take no key and pass through. Errors never echo the key or pattern.
- **`ErrInvalidKey` is permanent:** `getMappingEntryWithRetry` does not retry it, `wrapTransientStoreErr` does not mark it transient, and the committee-events handler ACKs it.
- **Boundary checks (permanent skip / ACK):** `lookupHandler` replies `error: invalid mapping key`; indexer events (project, committee, member, settings, `project_settings.updated`) require canonical UUIDs (`isUUID`) for `object_id` and body uids that become keys (blank parents keep meaning "no parent"); `handleKVPut` / `handleResourceDelete` check the reference fields in `v1ReferenceFields` (and the id in the record key) by their id kind: `refSFID` fields (project ids, `project_name__c`, `contact_name__c`) require a Salesforce ID (`sfid.IsValid`); a member's `account__c` is not checked, because it never becomes a key and account ids are Salesforce `001...` ids (15 or 18 chars) or organization-service ids minted since 2023-04 by lfx-kit `GenerateID` (`lf` + 16 random alphanumerics, no Salesforce checksum, so `sfid.Normalize18` changes them), and a value that is not an account id must only leave the organization empty, never drop the member; `refRecordID` fields (committee and member `sfid`, `committee_id`, `collaboration_name__c`) accept a UUID or a Salesforce ID, because v1 committees and members store UUIDs in their `sfid` columns (root `README.md`). In `invalidUIDField` / `invalidV1ReferenceField` a blank (empty or whitespace-only) value is skipped as absent, but a non-blank value with leading or trailing whitespace is invalid, because some handlers build keys from the untrimmed value; `kvMessageHandler`, WAL and DynamoDB ingest require `validateObjectKey` on the composed key.
- **Adding an identifier that becomes a key:** validate it where the message enters (`isUUID`, `sfid.IsValid`, `validateMappingKey`, `validateObjectKey`) and treat a failure as a permanent skip, not a retry. Test fixtures that feed handlers must use real UUIDs and Salesforce IDs, in the format the field really holds (UUIDs for v1 committee and member record ids).
- `ClosedHandler` stays fatal but logs `nc.LastError()`.

#### v1 Organization Lookup by Account SFID (`lfx_v1_client.go`, `v1db.go`) — lfx-self-serve-ops#1513

- `lookupV1Org` (committee member create/update mapping and Auth0 profile sync) reads `salesforce.account` from the v1 platform database (`V1_DB_*`) via `dbLookupB2CAccountBySFID`; there is no org cache. It keeps the results of the Organization Service `GET /v1/orgs/{sfid}` it replaced: an exact `sfid` match, found only when `isdeleted` is false and the record type is in `v1OrgServiceRecordTypeIDs`, returning `name` and `account_domain__c` as `Domain`.
- `v1OrgServiceRecordTypeIDs` (Company Account, Project Account) is the Organization Service's `ORG_SERVICE_RECORD_TYPE_ID` Lambda setting, identical in dev, staging, and prod. If that setting changes, change the constant with it.
- A missing, soft-deleted, or other-record-type account and an empty name return an error wrapping `errV1OrgUnresolved`. The committee member mappers leave `organization` unset on any error. Auth0 profile sync treats `errV1OrgUnresolved` as no organization (the existing Auth0 `organization` is left untouched and the other fields sync) and fails only on a database error.
- Committee member `organization` is the raw `account__c` as `id`, the account name, and a website from `account_domain__c` only. The individual placeholder accounts resolve like any other account; committee-service clears an `id` that does not resolve to a `b2b_org` (on create, and on update when the `id` changes) and keeps the name and website.
- **v2→v1** (`resolveOrgIDFromEventData` → `resolveV1OrgID`; lfx-self-serve-ops#386): only org **creation** (`createV1OrgInOrgSvc`, `POST /v1/orgs`) uses the Organization Service; the `GET /v1/orgs/search` call is gone. It searches only B2C `salesforce.account`, the table v1 committee member org IDs reference. An SFID-shaped v2 `organization.id` is forwarded only if it is a live, non-placeholder (`v1IndividualPlaceholderAccountSFIDs`) `salesforce.account` row, looked up by exact `sfid`; `normalizeAccountSFID` expands only a 15-char id to 18 chars and leaves every 18-char id unchanged, because `sfid.Normalize18` would rewrite the last three characters of an organization-service `lf…` id. Otherwise `searchV1B2CAccountByDomain` matches the normalized domain (`normalizeDomain`; the SQL `normalizedWebsiteSQL` trims the same whitespace set as `strings.TrimSpace`, `whitespaceTrimSet`, including Unicode spaces such as U+00A0) case-insensitively against `website`, `account_domain__c`, and parsed `domain_alias__c` entries (SQL whole-token alias match via `domainAliasTokenPattern`, confirmed in Go; at most 100 candidates, website/primary-domain matches first). Multiple matches are ordered by `compareAccountsForDomainMatch`: website/primary-domain matches before alias-only matches (alias lists roll subsidiary domains up onto parents), then most aliases, oldest `createddate`, lowest `sfid`. No match → create via the API. An `organization.id` that is not a live v1 B2C account (such as a `b2b_org` id with no `salesforce.account` row) is ignored, not forwarded: the org is then found by this domain search or, if the create returns 409, by the conflict lookup below (website or name), so an existing account is reused rather than duplicated; a new account is created only when the Organization Service accepts the create (no account holds that website or name). `syncCommitteeMemberCreateToV1` memoizes org resolution for the whole operation (`withOrgResolutionMemo`), so an org it creates is not looked up again in the v1 platform database and duplicated; redeliveries and later events still resolve fresh.
- **Create conflicts.** `POST /v1/orgs` (organization-service `organization/handlers.go`, `service.go`) returns 409 for every conflict, body `{"Code":"409","Message":...,"XRequestID":...}`: `website already exists` (`ensureWebsiteIsUnique`: `salesforce.account.website` trimmed by `trimmedWebsiteField` equals `TrimWebsiteValue` of the new website), `name already exists` (`ensureNameIsUnique`: exact `name`), `the website provided is linked to another existing organization: <legal name>` (Clearbit maps the website to that legal name, which an account already has), `organization exists` / `This organisation already exists and waiting for its approval` (case-insensitive name), all on accounts with `isdeleted` false and any record type, and `the same organization is being created at the same time` (a 60 s lock on name + website). Other create failures are mostly 400 `Something went wrong`. Only a 409 is a conflict (`v1OrgCreateConflict`). After one, `findV1OrgAfterCreateConflict` looks for the account with the service's own rules, slightly widened (`dbFindAccountsForOrgCreateConflict`): `website` (the service's check) or `account_domain__c` (not checked by the service; the primary domain the domain search also matches) trimmed like `trimmedWebsiteField` (`v1OrgServiceTrimmedWebsiteSQL`, which, like the service, trims no whitespace) equal to the website trimmed like `TrimWebsiteValue` (`trimV1OrgServiceWebsite`), or `name` equal case-insensitively to the v2 name or the Clearbit legal name (the service compares the Clearbit name exactly); `isdeleted` false, no record-type filter, individual placeholders excluded. The query orders website matches first, before its `LIMIT 100` (then oldest `createddate`, lowest `sfid`), so name-only matches cannot crowd them out. A website match ranks above a name-only match, then `compareAccountsForDomainMatch`; several matches are logged at WARN. A found account is used. The concurrent-create 409 is not searched: it is retried, and the domain search on a later delivery normally finds the org the other request created.
- **Retry and fallback.** Every failed create returns `errV1OrgCreateFailed`; a conflict the search did not resolve also wraps `errV1OrgCreateConflict`. A database error in the live account lookup, the domain search or the conflict re-search wraps `errV1OrgSearchFailed`. The committee-events consumer retries all of them with the delayed NAK (`committeeEventsMappingRetryDelay`), because a v1 platform database that does not yet show an org created by an earlier delivery looks exactly like a name or website held by an account the search cannot see, and a quick retry would exhaust `MaxDeliver` (as would an immediate NAK during a short database outage). Org resolution runs under its own deadline (`orgResolutionContext`: `orgResolutionTimeout`, 25 s, or `orgResolutionReserve`, 30 s, before the handler deadline when sooner), so a hung `POST /v1/orgs` (`v1HTTPClient` has no client timeout) leaves time for the member write. The consumer marks the last delivery (`NumDelivered >= MaxDeliver`) with `withFinalCommitteeEventDelivery`; on it `resolveOrgIDFromEventData` turns any org resolution error (unresolved conflict, other failed create, database error in a search, each with its own WARN message) into no organization, logs a WARN with `member_uid`, `committee_uid` (from the indexer event on update, set by `currentMemberCreateData` on create) and the org id/name/website, and the member create/update syncs to v1 without `OrganizationID`. Set the account in v1 by hand from that WARN; a later v2 update of the member also re-resolves it. `OrganizationID` is `omitempty` on both the POST and the PATCH payload, and the no-op PATCH check only compares it when set, so an update without it leaves the v1 member's existing account untouched. A NAK lets later events for the same member run first, so a redelivered member `updated` event (`NumDelivered > 1`, or the final delivery; `withCommitteeEventRedelivery`) does not PATCH from its body: `refreshCommitteeMemberUpdateData` re-reads the member from committee-service (`readMemberCreateData`, i.e. `currentMemberCreateData`) and maps that, so an older edit retried after a newer one cannot overwrite its title, role, voting or organization (the no-op check is bypassed while the newer PATCH is fresh, so it cannot catch this). A member no longer in v2 (committee-service 404) is skipped; its delete event syncs v1. A failed re-read wraps `errCommitteeMemberRefreshFailed` and gets the same delayed NAK, so a short committee-service outage does not use up the remaining deliveries; the stale body is never PATCHed instead. The first delivery still maps the event body. One-shot commands never set the final-delivery flag, so they still report the error, except `--sync-committee-members`, which runs every member as a final delivery (no redelivery) narrowed by `withConflictOnlyOrgFallback`: only an unresolved create conflict (`errV1OrgCreateConflict`) takes this fallback; any other org error is returned wrapped in `errOrgResolutionFailed`. The consumer never sets that option.
- The case-insensitive domain search cannot use any existing index and reads the whole `salesforce.account` table (~300 ms in prod).
- `v1_org.*` and `v1_org_lock.*` rows left in the mapping store are no longer read or written.

#### Committee create recovery — lfx-self-serve-ops#1482

- `committee_create_recovery.go` fences each new v1 POST with a versioned `create_attempt.committee.<uid>` record in the online `MappingStore`. Retain payload/creator hashes, not raw payloads or principals. Never expire/reset an unresolved attempt automatically or repeat POST after an ambiguous response.
- `committee_create_recovery_db.go` uses bounded, read-only primary-database snapshots. The v1 API's generic `System` creator and cached/replicated empty rosters cannot prove ownership. Recovery requires one same-project/name row created by this helper in the original database-clock processing window, no later edit/deletion/member history, and a normalization-aware match to the original create payload.
- A fresh delivery after the 70s delay recovers a known v1 ID, or fails closed to manual reconciliation; it never uses the expired POST context. Record the ID with CAS before create-only forward/reverse mapping claims, and verify both directions. Preserve conflicts and tombstones, including late create events for deleted committees. A recorded successful ID can complete partial mappings behind the reverse loop guard.
- Member-created events wait when their missing parent mapping has a recorded create attempt; untracked/V2-only parents keep their skip behavior. Permanent manual decisions are ERROR-logged and ACKed; exhausted retries are explicitly ERROR-logged. This does not replay historical exhausted events or automatically adopt old same-name groups.
- Empty/null/whitespace parents normalize to no parent on create only; `NONE` retains its PATCH-clearing meaning. Member POSTs use fresh V2 fields and skip NotFound. A versioned `create_attempt.committee_member.<uid>` insert-only fence retains only resolved IDs; a successful result can complete mappings or retry deletion, while ambiguous member outcomes require manual reconciliation rather than another POST.
- V2 deletes retain permanent `create_deleted.<resource>.<uid>` intent before looking up mappings. Create completion checks intent before/after mapping claims and cleans up known recorded results via the existing v1 DELETE; cleanup errors retry. Conflicts and tombstones are preserved, and unknown outcomes never authorize same-name adoption. Do not expire/reset deletion fences or either kind of create attempt to force a retry.
- Member DELETE uses a reusable contact ID (never the record SFID; see lfx-self-serve-ops#2153 below). Recorded cleanup skips completed/all-tombstoned results; before first dispatch, a bounded primary snapshot verifies the original record and unique active committee/contact membership. Absent/replaced originals only tombstone the old owner's keys. `cleanup_attempt.committee_member.<uid>` fences one DELETE, records confirmed deletion before CAS tombstones, and retains completion. Lost responses or uncertain result persistence never authorize a repeated DELETE; legacy partial cleanup, missing record IDs and ownership conflicts fail closed/manual. Pre-dispatch read/storage failures and confirmed-result tombstone writes can retry. No conditional-delete guarantee is possible against external v1 writers without a v1 API change.
- Child committee creates with a missing parent mapping and valid same-project parent attempt use the same 70s delayed NAK as members. Deleted/tombstoned/cross-project parents do not become eligible; untracked missing parents and transient store errors retain ordinary retries.
- New committee attempts are version 3: `prepared` can retry pre-POST validation/read failures; one CAS dispatcher transitions to `dispatched` with a fresh primary-database clock immediately before POST. An insert-only `create_scope.committee.<hash>` owns the database-canonical project/name for one UID/operation and is never expired or automatically handed off, including on deletion. Legacy v1/v2 unknown dispatched outcomes stay manual; a v2 preparation can acquire scope under CAS. `COMMITTEE_SCOPED_ADOPTION_ENABLED` defaults false: enable ambiguous adoption only after every writer is upgraded and all old unscoped in-flight/unknown outcomes are reconciled (an empty snapshot or elapsed timeout is not proof). Fresh scoped POSTs/known IDs do not require the gate. Current normalized committee base/settings payloads must match the original fingerprint before dispatch/adoption and around mapping claims; drift is surfaced for manual reconciliation, never silently accepted or automatically PATCHed over a candidate.
- Recorded committee cleanup uses owner-checked CAS tombstones after DELETE, preserving mappings reassigned during the request. Member create replay claims/verifies ownership and PATCHes fresh v1-writable fields without another POST or echo-marker suppression; failures retry current state. The original update-payload hash only avoids an unnecessary first-create PATCH, never certifies later v1 state. Recheck ownership/deletion around reconciliation and retry if fields changed during PATCH.
- Member recovery requires primary proof before claims and before/after PATCH that the original record ID is the unique active committee/contact membership. Missing/deleted/replaced/ambiguous records fail closed, while unavailable/replica snapshots retry without PATCH. KV/WAL mappings and old V2 state do not prove the reusable contact still addresses the original row. No atomic conditional-PATCH guarantee exists against external v1 writers.
- Rollout needs the existing database read connection routed to a primary and every helper writer upgraded. No new v1 feature or SQL migration. See `cmd/lfx-v1-sync-helper/README.md` for the acceptance checks and manual cleanup cautions.

#### Committee member delete path id — lfx-self-serve-ops#2153

- **v2 → v1 delete** (`processCommitteeMemberIndexingEvent` "deleted" → `resolveCommitteeMemberV1Target` in `member_v1_target.go` → `syncCommitteeMemberDeleteToV1`), for members without a recorded create result. project-management's member DELETE matches `project_name__c`, `collaboration_name__c` and `contact_name__c` exactly, so the path id must be the contact SFID. Before this fix, a legacy reverse mapping whose third field is the record UUID sent the record SFID, v1 answered 404, `deleteV1CommitteeMember` treated it as success, and the forward/companion/reverse mappings were tombstoned while the v1 row stayed.
- **Resolution:** the record SFID comes from the reverse mapping's UUID field or the `committee_member.record_sfid.<uid>` companion (read with retries; store errors redeliver). With a record SFID, the `v1-objects` `platform-community__c` record is read with `readV1ObjectState` (live / explicitly deleted / missing): a live record must match the mapped project and committee and carry a valid contact SFID, which is sent. When a contact-form reverse mapping holds a different contact (so the record came from the companion), the record-keyed forward mapping `committee_member.sfid.<record>` must name this member (`committeeUID:memberUID` or the legacy bare UID) before the record's contact is adopted (WARN-logged): another member's forward → `RecordMismatch` fallback to the reverse contact (below); missing/tombstoned → `errCommitteeCreateManual`; store errors redeliver. This keeps a stale companion that points at another member's row on the same committee from deleting that member. A record that belongs to another project or committee, or has no valid contact SFID, falls back to a contact-form reverse mapping's contact (e.g. a stale companion; `RecordMismatch`: its record SFID, which may key another member's forward mapping, is not used for the echo marker or the forward tombstone, which then goes through the contact-key owner check; the member's own companion is still tombstoned); without one it wraps `errCommitteeCreateManual` (ERROR + ACK, no DELETE, no tombstones). A read error redelivers. With no reverse-mapping contact, only an explicitly deleted record (tombstone value, `_sdc_deleted_at`, `isdeleted`) is `AlreadyAbsent` (mappings tombstoned without a DELETE or marker); a missing key fails closed as manual, since it proves nothing about the v1 row. A native KV DELETE/PURGE also reads as missing (jetstream `KeyValue.Get` returns `ErrKeyNotFound` for it); no v1-objects writer issues one, since WAL, DynamoDB and Meltano all soft-mark deletes. Without a record SFID, or with a non-live record, the contact-form reverse mapping is used as before. The record SFID is never a path id.
- **404:** `deleteV1CommitteeMember` returns `errV1CommitteeMemberNotFound`; callers decide. `syncCommitteeMemberDeleteToV1` re-reads the record when the contact came from a live record: still live → marker removed, mappings kept, `errCommitteeCreatePending` (delayed NAK; the redelivery re-resolves from the fresh record); explicitly deleted → tombstone; key now missing (not deleted) → `errCommitteeCreateManual` (marker removed, mappings kept; a missing key proves nothing about the v1 row). A 404 that persists past `MaxDeliver` is ERROR-logged as exhausted and leaves the member mapped (v2 deleted, v1 live) for manual reconciliation; the repair job does not find it. On a confirmed-absent 404 the `v2_to_v1` delete marker is kept, so the echo of an earlier lost-response DELETE is still suppressed. A contact from a contact-form reverse mapping keeps 404-as-deleted. Recorded-create cleanup (`finishRecordedMemberCleanup`) also keeps 404-as-deleted, since its contact SFID is primary-DB verified.
- The `create_deleted` fence, recorded-create cleanup, pending markers and the forward-key owner check run unchanged.
- **Traced dev case (`0cd79d2c…` / `0de47a1e…`):** a live companion does not prove the reverse held the contact SFID: `--reconcile-committee-member-voting` creates companions for legacy record-UUID reverse mappings without rewriting them, and both reverse forms leave the same key sequence. With a contact-form reverse mapping (rewritten from the row on every v1 edit), project-management's lookup and DELETE use the same WHERE, so a 404 or a 204 that leaves the row is not expected. The record SFID was most likely sent.
- **Repair:** `--repair-committee-member-deletes` (see One-shot commands).
- **v2 → v1 update:** project-management's member PATCH looks the member up the same way and 404s on a record SFID; that error retried until `MaxDeliver` and the update was lost. The `updated` dispatcher now keeps a contact-form reverse mapping's contact as before, and for a legacy record-SFID reverse mapping calls `resolveCommitteeMemberV1Target` with no contact: a live matching record gives the contact (the record SFID is still passed to the no-op check); an explicitly deleted record skips the update (INFO, ACK); a missing or mismatched record is manual (ERROR, ACK); read errors retry. `--backfill-committee-member-mappings` has not run in prod, so legacy reverse mappings are still common there.

#### v1 → v2 deletes when v2 is already gone — lfx-self-serve#6250 (gap 3), lfx-self-serve#5759

- **Why:** committee-service in `kv`/`dual` mode does not cascade member deletes, and its member GET checks the committee first, so a member delete for a deleted committee gets "committee not found". `handleCommitteeMemberDelete` and `handleCommitteeDelete` retried every v2 error until `MaxDeliver` and dropped the message with the forward, companion and reverse mappings still live.
- **Member** (`handleCommitteeMemberDelete`, `committee_delete_gone.go`): a committee-service NotFound (`isCommitteeServiceNotFound`, from the pre-DELETE GET or the DELETE) is treated as done. `tombstoneGoneCommitteeMemberMappings` first tombstones the `committee_member.record_sfid.<uid>` companion and then the reverse `committee_member.uid.<uid>`, which are keyed by this member's UID (a failure redelivers; the companion goes first because a legacy bare-UID forward mapping resolves its committee through the reverse mapping), and last the forward key, with a revision-checked `Update` against the entry that named this member (a mismatch or store error redelivers, so a mapping reassigned meanwhile is never overwritten). The forward key stays live until the member's own keys are done, so a redelivery can finish them. The `v1_to_v2` delete marker is removed on every error. Other errors (5xx, conflict, validation, transport) still retry.
- **Legacy bare-UID forward value:** the committee is resolved through the reverse mapping's committee SFID and `committee.sfid.*`. A live committee mapping runs the normal delete; a tombstoned one tombstones the three member mappings without a v2 call; no usable reverse or committee mapping keeps the old behaviour (forward tombstoned only, WARN), now with a revision-checked `Update` that redelivers on failure, since this is also the redelivery of a gone-in-v2 delete whose reverse mapping is already tombstoned. Before this, the branch always tombstoned the forward key only, leaving the reverse and companion live.
- **Committee** (`handleCommitteeDelete`): a NotFound tombstones `committee.uid.<uid>` first (a failure redelivers) and `committee.sfid.<sfid>` last (revision-checked, the retry anchor, as for members), and ACKs.
- **No DELETE retry on NotFound:** the v2 DELETE is not re-sent to make committee-service re-publish index/FGA deletes. That needs committee-service's idempotent delete (#5759) first; the orphaned v2 member records are committee-service's cascade fix.
- **No member cascade on committee delete (decision):** neither `handleCommitteeDelete` nor the v2 `committee.deleted` indexer path tombstones member mappings. In both directions PCC hard-deletes the member rows (its own committee delete, or ours from `syncCommitteeDeleteToV1`), and each row's WAL delete reaches `handleCommitteeMemberDelete`, which now tombstones on "committee not found" in either order. Member mappings are not indexed by committee (`committee_member.uid.*` values hold the committee SFID), so a cascade would need a full prefix scan of `v1_mappings` on the hot path, and committee-service has no list-members call that works after the committee is gone. Rows whose WAL delete never arrives (WAL gaps) need a one-shot repair, not a hot-path change.
- `create_deleted.*` and `create_attempt.*` keys are not touched; mappings are tombstoned (`!del`), never deleted.
- **Exhausted retries:** v1-objects KV handlers cannot see the delivery count, so `kvMessageHandler` ERROR-logs any event still asking for a retry on its last delivery (`kvConsumerMaxDeliver`, the consumer's `MaxDeliver`).

#### PCC member delete: UPDATE half must not create a v2 member — lfx-self-serve-ops#2453

- **The race:** PCC writes a member delete as an UPDATE (bumps `lastmodifieddate`) and, ~25 ms later, a DELETE. Both land as revisions of one `v1-objects` key, and the shared durable KV consumer can hand them to different pods. On a row with no forward mapping, the UPDATE half took the create path (`handleCommitteeMemberUpdate`) and POSTed a new v2 member (~1.3 s), writing the forward mapping only afterwards; the DELETE half found no forward mapping and ACKed ("nothing to delete"), so v2 kept a member v1 removed. A NAKed UPDATE redelivered after the DELETE did the same, since the handler uses the message payload.
- **Create side:** after `claimMemberCreate` and before the POST, `v1RowDeleted` re-reads the row's `v1-objects` key. An explicitly deleted row releases the claim, logs INFO and ACKs without a POST; a read error releases the claim and redelivers; a live or missing key creates as before.
- **Delete side:** on a forward-mapping miss, `awaitInFlightMemberCreate` resolves the committee UID from the deleted image's `collaboration_name__c` and reads the #2152 claim for (committee, `contactemail__c`). A fresh holder for this record SFID (`hasFreshMemberCreateClaimForRecord`) redelivers (2 s, 10 s; `MaxDeliver` 3), and the redelivery deletes the member the create made through the normal path. Without one, the forward key is read once more (the create writes it before releasing the claim). A store error redelivers.
- **Why both sides:** the create writes its claim before re-reading the row, and the WAL marks the row deleted before the delete handler reads the claim, so at least one side sees the other. The create-side read alone leaves the POST window open; the delete-side check alone misses a create that has not claimed yet.
- **Limits:** the delete waits about 12 s in all (NAK delays 2 s and 10 s, `MaxDeliver` 3). A create that keeps its claim longer (an ambiguous outcome keeps it for 10m) outlasts the wait: the last NAK drops the delete, `kvMessageHandler` ERROR-logs "v1-objects KV retries exhausted", and the member is left for manual reconciliation. If the `v1-objects` bucket served direct gets from a lagging replica the create-side read could miss a fresh delete marker; the delete-side check still covers that case while the claim is fresh.

#### Committee member voting status — lfx-self-serve#4079

- **"No voting status" is normalized at both sync boundaries** (`voting_status.go`). v2 represents it as an empty status. v1 may hold `""` or a legacy `"None"`, but v1 project-service POST/PATCH only accept `Alternate Voting Rep | Observer | Voting Rep | Emeritus` (`"None"` → 422) and cannot clear the field. An omitted status gets a v1-side default.
- **v2 → v1** (`syncCommitteeMemberCreateToV1` / `syncCommitteeMemberUpdateToV1` via `v1VotingFromV2EventData`): an empty, `null` or `"None"` v2 status is sent as an explicit `VotingStatus: "Observer"` (`v1NoVotingStatus`), the only non-eligible value v1 accepts. An indexer event without a `voting` key leaves `VotingStatus` unset.
- **v1 → v2** (`mapV1DataToCommitteeMember{Create,Update}Payload`): `"None"` (case-insensitive) or empty maps to a nil `Voting`. `"Observer"` stays `"Observer"`, because it is a real v2 status. `committeeMembersEqual` compares voting status through `normalizeVotingStatus`, so nil, `""` and `"None"` are equal.
  - The voting start date is read from v1's misspelled `votind_start_date__c` column, with `voting_start_date__c` as a fallback (`v1VotingStartDate`; the no-op PATCH check uses the same `v1VotingStartDateColumns`). Before this, the mappers read only `voting_start_date__c`, which v1 does not have, so v2 members never got a voting start date. Existing v2 members are not backfilled: the date reaches v2 on the next v1 edit of the row, or through a separate backfill.
  - Exception: `updateCommitteeMember` calls `preserveUnsetVotingStatus` first. An incoming `"Observer"` against a v2 member with no voting status is dropped (nil `Voting`), because it is the `v1NoVotingStatus` that the v2 → v1 path wrote. Otherwise any later v1 edit of the member would set v2 to `"Observer"`. A v1 admin explicitly setting `"Observer"` on such a member therefore does not reach v2, which matches the reconcile classifier.
- **Forward mapping for members created in Self Serve:** `syncCommitteeMemberCreateToV1` keys `committee_member.sfid.<sfid>` on the create response's `ID` (the `platform-community__c` record SFID, the sfid the WAL emits), not on `MemberID` (the contact SFID). It records the v1 result before create-only claims of the forward/reverse mappings and `committee_member.record_sfid.<uid>` companion. Later v1 edits and deletes of the member therefore resolve to the v2 member.
  - An empty `ID` falls back to the contact-SFID forward key. A failed mapping/companion write now retries from the recorded result rather than falling back to another key or repeating POST. The reverse mapping remains `projectSFID:committeeSFID:contactSFID`.
  - The v1 PATCH/DELETE member endpoints take the contact SFID (`MemberID`) as the path id, not `ID`.
  - Members created before this change are repaired by `--reconcile-committee-member-voting`.

#### Committee member create echo claim — lfx-self-serve-ops#2152

- **The race:** a v1→v2 member create (`handleCommitteeMemberUpdate`) can only write the `committee_member.*` mappings after committee-service returns the server-generated member UID (~1.3 s under load). The `lfx.committee_member.created` echo can reach `syncCommitteeMemberCreateToV1` first. After `getMappingEntryWithRetry` (~350 ms) misses the reverse mapping, it wrote a `create_attempt.committee_member.<uid>` fence and POSTed. v1 rejected that with 400 "some committee members already exist", giving false "manual reconciliation" errors and stale fences.
- **Claim** (`member_create_claim.go`): before calling committee-service, the create path writes `pending.v1_to_v2.create.committee_member.<committeeUID>.<sha256(lower(trim(email)))>` with value `{"holders":[{"record_sfid","token","claimed_at"}]}`.
  - The email is hashed so it is not in the key. The hash is unkeyed sha256, which hides the email but does not anonymise it (a known email can be checked against it), so the hash must not reach logs. The claim code never logs the key, and `redactMappingKey` replaces the hash with `<redacted>` wherever the stores format a key: `pgMappingStore` errors and the `dualMappingStore` mirror logs. Use it for any new log field or error that carries a mapping key.
  - `.` separates the hash from the committee UID because NATS KV keys do not allow `:`.
  - The value is a holder set with one holder per handler invocation, identified by a random `token` that `claimMemberCreate` returns and the invocation passes to `releaseMemberCreateClaim`. Two v1 contacts that share an email on one committee can both hold the claim, and so can two updates of one record handled on different app pods (dev runs 3), so one invocation's release never removes another's holder. A redelivery adds a new holder; the earlier one expires. Each create path joins the claim, or creates or replaces a tombstoned one, with revision-checked writes (`Create` or `Update`, retried on a revision mismatch).
  - Each holder carries its own `claimed_at` and expires on its own; expired holders are dropped on the next write, so later joins cannot keep a kept holder alive. A `claimed_at` more than the window in the future is not trusted.
  - A store error NAKs the event; a member is never created without a claim.
- **Echo check:** after the reverse-mapping miss and the current-member read, and before the `create_attempt` fence, `syncCommitteeMemberCreateToV1` checks the claim for (committee UID, email).
  - A fresh claim → INFO log, ACK, no fence, no POST.
  - No fresh claim → the reverse mapping is read once more before the fence. The v1→v2 path writes it before releasing the claim, so a create that finished between the first lookup and the claim read is caught there.
  - A read error → redelivery.
- **Release:** a holder leaves the claim after the forward, companion and reverse mappings are all written, because the reverse mapping takes over from then on. It also leaves on a definitive create failure (`isDefinitiveMemberCreateFailure`: a 400, 403 or 404, or an error from before the request such as JWT signing).
  - Leaving is a revision-checked `Update`. The last holder writes the `!del` tombstone; the store has no conditional delete, so this keeps a concurrent joiner from being released by another invocation. The next claim on the key replaces the tombstone.
  - A 409, a 5xx, or a transport/timeout error is ambiguous: the member may exist in v2, so the holder stays.
  - A holder also stays when any mapping write fails or is skipped (no `contact_name__c`).
  - A kept holder stops suppressing after `memberCreateClaimFreshness` (10m).
  - **Retention:** the tombstone row stays in the store (one per committee + email that ever had a v1 create) and is reused by the next claim on that key. It holds only the hash; include `pending.v1_to_v2.create.committee_member.*` in any retention or erasure process for `v1_mappings`.
- **Limitations:**
  - While a claim is fresh, a v2-created member with the same committee + email is not POSTed to v1. That covers a native v2 create that beats an in-flight v1 create on the same committee, and a v2 member re-added within 10m of a kept claim. v1 already has a member with that email on that committee in the first case.
  - An echo delayed past the window (indexer backlog), for a member whose claim was kept, is POSTed as before #2152.
  - Claim and echo both key on the trimmed, lowercased email (v1 `contactemail__c` and the current v2 member email). If committee-service stored an email in any other normalized form, the keys would not match and that member would hit the original race.
- Fences left by the race before this change are not cleared automatically.
- The member delete path also reads the claim, matching holders by `record_sfid`, to wait for a create racing the delete of the same row (see "PCC member delete: UPDATE half must not create a v2 member").

#### Committee member no-op PATCH skip — lfx-self-serve-ops#2100

- **v2 → v1** (`syncCommitteeMemberUpdateToV1`, `member_update_noop.go`): after the pending-marker consume and payload build, the member's current `platform-community__c` record is read from `v1-objects` (`getV1ObjectData`), located by the record SFID from a legacy reverse mapping or the `committee_member.record_sfid.<uid>` companion. When every field the PATCH sets already matches, the PATCH is skipped (debug log, ACK).
- **Why:** committee-service #300 re-indexes members after a committee settings toggle, changing only `data_issues`. indexer-service republishes each as `lfx.committee_member.updated` with no origin marker, so each used to become a v1 PATCH that rewrote a None/empty voting status to `"Observer"` under the service identity. The check does not depend on any marker, and also drops other no-op PATCHes.
- **Compared** (only fields the payload sets; v1 columns from project-management's member PATCH): `Email`↔`contactemail__c` (trimmed, case-insensitive), `OrganizationID`↔`account__c` (15/18-char `sfid.Normalize18`), `Title`↔`title`, `Role`↔`role__c` (`"None"` = empty), `RoleStartDate`/`RoleEndDate`↔`start_date__c`/`end_date__c`, `Status`↔`status__c`, `AppointedBy`↔`appointed_by__c` (`noneEqual`: `"None"` = empty like `Role`, because v1 → v2 maps an empty `appointed_by__c` to `"None"` and v2 → v1 sends it back; lfx-self-serve-ops#2154), `VotingStatus`↔`voting_status__c` (`normalizeVotingStatus`; the `v1NoVotingStatus` sent for an empty v2 status equals v1 `""`/`"None"`/`"Observer"`, but an explicit v2 `"Observer"` equals only v1 `"Observer"`, as in `classifyVotingReconcile`), `VotingStartDate`↔`votind_start_date__c` (v1's misspelled column; `voting_start_date__c` fallback), `VotingEndDate`↔`voting_end_date__c`, `Agency`↔`agency`, `Country`↔`country`. Strings are trimmed; dates compare by calendar date, and empty/`None`/`null` equals a null column.
- **Fallback:** an unresolvable record SFID, a missing/soft-deleted/undecodable record, a KV error, a record that does not belong to the mapped committee and contact, or an absent/mistyped column all PATCH as before. A read failure never drops an update.
- **Replica lag:** `v1-objects` lags this service's own PATCHes, so an A→B→A edit could otherwise compare the revert with a replica still at A and drop it. The write-record helpers are shared with the committee skip (`recordV1Write`/`recentV1Write`). Every member PATCH (`syncCommitteeMemberUpdateToV1`, the member create replay in `member_create_reconcile.go`, and `--reconcile-committee-member-voting`) first writes a unix timestamp to `pending.v2_to_v1.update.committee_member.<uid>` in the shared mapping store (`recordV1CommitteeMemberWrite`), before the request so unknown outcomes count. While it is within `v1MemberWriteFreshness` (5m, `v1StaffWriteFreshness`) the no-op check is bypassed and the PATCH is sent; an unreadable or unparseable record also PATCHes. A failed record write returns an error (retry) instead of PATCHing untracked. The key is never consumed or deleted, only overwritten by the next PATCH. WAL lag beyond the window reopens the race. The guard assumes one in-flight event per member: the check and the record write are not serialized across replicas, so two events for the same member handled at once on different pods (e.g. A→B and B→A) can still skip the revert. The same out-of-order risk exists for concurrent same-member events without the no-op check; closing it needs per-member coordination across pods.

#### Committee no-op PATCH skip — lfx-self-serve-ops#2154

- **v2 → v1** (`syncCommitteeUpdateToV1`, `committee_update_noop.go`): after the v1→v2 echo-marker consume and once the payload is final (`EnableVoting` resolved by `v1EnableVotingForCommittee`, `CommitteeID` by `resolveV2CommitteeParentSFID`), the committee's current `platform-collaboration__c.<committeeSFID>` record is read from `v1-objects` (`getV1ObjectData`). When the PATCH would change nothing, it is skipped (debug log, ACK).
- **Why:** committee-service re-indexes the committee on every member create and delete (`HandleCommitteeTotalMembersSync`, `total_members`; it re-publishes even when the count is unchanged), and indexer-service republishes it as `lfx.committee.updated`. A full snapshot (`isFullCommitteeIndexerSnapshot`) sets nearly every PATCH field, so each member change became a v1 committee PATCH that only bumped timestamps (dev T5 of #2100: ~2,168 COMMITTEE audit rows for 718 committees and 1,098 imported members).
  - **~2 rows per member:** committee-service publishes exactly one committee re-index per member create/delete and none per member update, and this service sends one PATCH per event. The second row is not a second committee PATCH from this service. Inference, not traced: 1,098 committee PATCHes + 1,067 member PATCHes ≈ 2,168, so the other row is most likely the per-member v1 member PATCH (the AppointedBy `"None"` rewrite) appearing in v1's committee audit, plus any committee-service redelivery. Both are removed by this skip and the member AppointedBy fix.
- **Genuine corrections still PATCH.** Only a PATCH that would leave every column as is is skipped. Real v2-authoritative drift (`join_mode` NULL→`"invite_only"`, `public_enabled` false→true, a rename) is sent.
- **Per-field rules** (`committeePatchDiffs`; v1 semantics from project-management `buildUpdateOneCommitteePlatformMap`). Only fields the payload sets are compared. Strings are trimmed. A v1 NULL means the empty value (`""` for text, `false` for booleans); NULL against a non-empty value always differs. An absent or mistyped compared column differs.

  | PATCH field | v1 column | Rule |
  |---|---|---|
  | `Name` | `mailing_list__c` | Exact, case-sensitive (a case-only rename is real). |
  | `Category` | `type__c` | Exact; the payload is already `mapV2CategoryToV1`'d. |
  | `Description` / `CommitteeWebsite` | `description__c` / `committee_website__c` | A payload `""` (absent in a full snapshot) is never compared, because v1 skips empty strings; a value is exact. |
  | `CommitteeID` | `committee_id` | `"NONE"` (no parent, stored as `""`) equals NULL/`""` and differs from a set parent; an SFID compares 15/18-char normalized. |
  | `ChatChannel` | `chat_channel` | `"NONE"` (empty/absent in v2, stored as `""`) equals NULL/`""`; a value is exact. |
  | `SSOGroupEnabled` | `sso_group_enabled` | Bool, NULL = false. `true` with an empty v1 `sso_group_name` differs (v1 would generate one). |
  | `SSOGroupName` | `sso_group_name` | Sent only when non-empty; exact. |
  | `EnableVoting` | `enable_voting__c` | Bool, NULL = false. Not compared when nil (held by the member backfill, or a partial event). |
  | `PublicEnabled` | `public_enabled` | Bool, NULL = false. |
  | `PublicName` | `public_name` | `PublicEnabled` false: v1 clears it, so it must be NULL/`""` (any `PublicName` is ignored). `PublicEnabled` true: `PublicName` exact when sent, otherwise v1 must be non-empty (v1 fills an empty one with the name). `PublicEnabled` omitted: same as true for a committee v1 holds as public; a sent `PublicName` is compared exactly. |
  | `JoinMode` | `join_mode` | Sent only when non-empty; exact; NULL differs. |
  | `MailingList` | `mailing_list_email` | Sent only when non-empty; trimmed, case-insensitive. |
  | `BusinessEmailRequired`, `MembersCanViewSocialListening` | — | Never set on this path; reported as a difference if a future caller sets them. |
- **Fallback:** a KV error, a missing/soft-deleted/undecodable record, an unavailable `v1KV`, a record whose `sfid` or `project_name__c` does not match the mapping, or an absent/mistyped column all PATCH as before. A read failure never drops an update.
- **Replica lag:** every committee base PATCH from `syncCommitteeUpdateToV1` first writes a unix timestamp to `pending.v2_to_v1.update.committee.<uid>` in the shared mapping store (`recordV1CommitteeWrite`), before the request so unknown outcomes count. Only this path writes it, apart from that invalidation. While it is within `v1CommitteeWriteFreshness` (5m, `v1StaffWriteFreshness`) the check is bypassed and the PATCH is sent; an unreadable or unparseable record also PATCHes. A failed record write returns an error (redelivery) instead of PATCHing untracked. After a successful PATCH the record becomes `<ts>:<sha256 of the PATCH body>` (`confirmV1Write`, a revision-checked `Update` that keeps the pre-request timestamp, so a slower request never overwrites a newer attempt's record). Within the window, an event whose PATCH body hashes the same as the confirmed one is skipped: v1 already accepted that exact body. Without this, each event of a bulk member import would bypass the check, PATCH and renew the window. A failed or unknown-outcome PATCH stays unconfirmed, so its redelivery PATCHes again. Every v1-originated committee change processed by `handleCommitteeUpdate` (not this service's own WAL echo, which `shouldSkipSync` drops) first calls `invalidateV1CommitteeWriteConfirmation`: a recent record is rewritten to its timestamp alone with a revision-checked `Update`, so the guard still applies, an in-flight confirmation fails, and after v2→v1 B and v1→v2 C a v2 rename back to B is not skipped on the hash. Absent, stale and unparseable records are left alone; a store error redelivers the v1 event. The invalidation is deliberately conservative: any v1 committee event processed within the window (a redelivery, a Meltano re-emit, or an unrelated v1 edit) drops the hash, which costs at most one extra, harmless PATCH, and v1 committee events interleaved with a bulk member import lose that import's hash skip until the next confirmed PATCH. The member guard records timestamps only (no hash), unchanged. The same cross-pod caveat as the member guard applies: two events for the same committee handled at once on different pods can still skip a revert.
- **Not covered:** the SSO-name writeback after a v1→v2 create (`handlers_committees.go`) and the settings PATCH (`committee_settings_sync.go`) still PATCH unconditionally and record no timestamp. Neither can make a base PATCH look like a false no-op: the settings fields are not compared, and the SSO name is a fixed v2 identifier that the base event also carries.
- **Settings hold:** unchanged. `v1EnableVotingForCommittee` and `committeeSettingHeld` still run before the check, so a held `EnableVoting` is neither sent nor compared.

#### Committee public visibility — lfx-self-serve-ops#945

- **v2 → v1** (`syncCommitteeCreateToV1` / `mapV2DataToV1CommitteeUpdatePayload`): v2 `public` is sent as `PublicEnabled` and v2 `display_name` as `PublicName`. v1 project-service defaults `public_enabled` to `false` when it is omitted, so a v2-created public committee was previously stored as private in v1.
  - On update, `PublicEnabled` is sent only when the event carries `public`, so a partial or legacy event cannot flip visibility. `PublicName` is sent only when non-empty, because v1 PATCH treats an empty name as unchanged and cannot clear it. v1 clears `public_name` itself when `PublicEnabled` is `false`, and fills it with the committee name when `PublicEnabled` is `true` and no name is sent.
  - This only affects future writes. Committees already out of sync need a separate, per-record repair that decides the source of truth from the last deliberate edit, not from timestamps (the sync client rewrites `lastmodifieddate` on both sides).

#### Committee update payload: empty `MailingList` and `JoinMode` — lfx-self-serve-ops#945

- **An empty `MailingList` or `JoinMode` is never sent to v1** (`mapV2DataToV1CommitteeUpdatePayload`). The v1 committee PATCH validates both before the handler runs, and one invalid field rejects the whole request. `MailingList` must be an email (422 code 601), and `JoinMode` must be one of `open | invite_only | application | closed` (422 code 606). v2 omits `mailing_list` for a committee that has none, and older committees have no `join_mode`, so each hit this. v1 reports one validation error at a time, so fixing one field can reveal the next.
  - The other empty committee text fields (`Description`, `CommitteeWebsite`, `ChatChannel`) pass v1 validation but are ignored (it only writes non-empty strings), so a v2 clear of those does not reach v1. A cleared mailing list or join mode also stays in v1.

#### Committee voting enabled — lfx-self-serve-ops#946

- **v2 → v1** (`syncCommitteeCreateToV1` / `mapV2DataToV1CommitteeUpdatePayload`): v2 `enable_voting` is sent as `EnableVoting`, on create and on update. Before this, v2 → v1 never sent it, so a committee created or edited in v2 kept v1's default `false`. v1 → v2 already maps `enable_voting__c` (`handlers_committees.go`).
  - On update, `EnableVoting` is sent only when the event carries `enable_voting`, like `PublicEnabled`, so a partial or legacy event cannot flip voting. v2 serializes it without `omitempty`, so every full committee snapshot carries it.
  - Because v2 is now authoritative on every update, a committee whose v1 value was changed in v1 and never reached v2 would be overwritten by the next v2 edit. Reconcile such committees first (`committee-cli sync committee-fields --from=v1 --field=enable_voting`) before deploying a change that sends the field.

#### Committee SSO group enabled — lfx-self-serve-ops#1251

- **v2 → v1** (`syncCommitteeCreateToV1` / `mapV2DataToV1CommitteeUpdatePayload`): v2 `sso_group_enabled` is sent as `SSOGroupEnabled` on create and update. Previously both paths omitted it, leaving v1 at its default `false` on create and unchanged on later updates. v1 → v2 already maps the flag (`handlers_committees.go`).
  - Explicit `true` and `false` are preserved. Absent, null, or malformed values are omitted so partial/legacy events cannot change the v1 setting. Full committee snapshots always carry the boolean.
  - This does not automatically repair existing drift. Confirm the last deliberate edit and intended setting before reconciliation; timestamps alone are not a source-of-truth signal because sync writes update them. Reconcile v1-authoritative mismatches before deploying, since subsequent v2 updates will now send the flag.

#### Committee business email required — lfx-self-serve-ops#1253

- **v1 → v2:** create maps `business_email_required__c` as before; existing committees also call
  `updateCommitteeSettingsFromV1`, even when the base is unchanged. The setting and editor are re-read from the
  current `v1-objects` record so an old WAL redelivery cannot reuse a superseded payload; deleted/missing records
  and absent/null/malformed flags do nothing. KV failures retry. The v2 settings update uses a fresh read and ETag,
  preserves other scalar settings, and omits writer/auditor lists (the service preserves absent lists).
  All updates to existing committees refresh base fields before any base API call too, including events with an
  absent/null flag, preventing base or settings retries from reverting a newer rename. Echo suppression uses the
  original WAL message's editor only: a refreshed service-authored row may retain a pending human rename after a
  settings-only PATCH. Normal base comparison determines completed work; a matching base is a no-op while pending
  settings work still completes (e.g. after SSO-name writeback).
  Transient base read/update failures NACK the WAL event instead of losing the pending settings change.
  Successful base mapping and SSO-name writeback complete before the independently retryable settings update.
  A v2 settings NotFound is logged at INFO and skipped rather than retried; creating a missing settings record is
  separate repair work. Other settings errors still retry.
- **v2 → v1:** create fetches current v2 settings before the v1 POST and sends explicit `BusinessEmailRequired`.
  A settings NotFound falls back to the v1 default only after confirming the committee base still exists; deleted
  bases are skipped and transient failures retry. Settings create/update events on `lfx.committee_settings.>` in
  `committee_events` PATCH only that field, using current settings rather than a stale event snapshot.
  Deleted/tombstoned committees are skipped. Missing reverse mappings retry only when the live base's parent
  project has a live v1 mapping; proven v2-only committees are ACKed without warning/retry churn.
  Eligible mapping races use a 70-second delayed NAK within the existing three-delivery limit, including updates
  that arrive while a base create is still in flight.
- **Echo suppression:** v1 settings writes use `pending.v1_to_v2.update.committee_settings.<uid>` and v1 creates
  use the separate `create` operation, so a settings update cannot consume a create or committee-base marker.
  Failed settings writes remove their marker. v2→v1 WAL echoes use the existing `shouldSkipSync` service-identity
  guard. Pending-marker concurrency/freshness caveats still apply.
- **Rollout:** update the chart-owned stream subjects to include `lfx.committee_settings.>` before the new
  consumer starts. If stream creation is disabled or subjects are overridden, update the externally managed stream
  as well. This does not replay old settings or repair existing drift automatically: reconcile intentional v1/v2
  differences before rollout, since subsequent events can now propagate either side's flag.

#### Committee social listening access — lfx-self-serve-ops#387

- **Dependency:** `lfx-v2-committee-service` is pinned to a pseudo-version of main (`cdda6938`, PR #227), which
  adds the `members_can_view_social_listening` setting; no release tag contained it yet. The older pinned
  v0.4.26 client lacked the field, so every v1 → v2 business-email settings sync (a full-replace
  `update-committee-settings`) silently reset it to `false`. Replace the pseudo-version with a release tag once
  one is cut. The bump also adds new committee-service endpoints to the `NewClient` call (`lfx_v2_client.go`).
  The bumped base update payload also gains `ExternalSources`, which the service replaces wholesale, so
  `seedCommitteeUpdateFromCurrentBase` copies the current list; otherwise an unrelated v1 base edit would clear a
  committee's external group/event links. (`Charter` is also new but an absent charter is preserved by the service.)
- **v1 → v2:** handled exactly like `business_email_required` and in the same settings write. Create maps
  `members_can_view_social_listening__c`. `updateCommitteeSettingsFromV1` runs when either v1 flag is a bool,
  re-reads both from the current `v1-objects` record, and PUTs once when either differs. Each flag that is
  absent/null/malformed in v1 keeps its current v2 value, so a business-email change never wipes social listening
  access and vice versa.
- **v2 → v1:** the project-service committee POST/PATCH bodies carry `MembersCanViewSocialListening`. Create
  sends it from the pre-POST settings read (like `BusinessEmailRequired`). Settings create/update events PATCH both
  fields from current settings. The event gate is still `business_email_required` only, so events from older
  committee-service versions without the new field still sync both values.
- **Create recovery:** the fingerprint includes the flag, but a `false`/absent value is normalized to omitted so
  attempts recorded before this change keep their hash. The v1 snapshot SQL reads
  `COALESCE(c.members_can_view_social_listening__c, false)`.
- **Rollout order:** (1) v1 DB migration adding `platform.collaboration__c.members_can_view_social_listening__c`,
  (2) project-management deploy accepting `MembersCanViewSocialListening`, (3) this service. The recovery
  snapshot SQL fails until (1) is applied. An older v1 API that ignores the unknown field is harmless: the PATCH
  still applies `BusinessEmailRequired`, and the v1 value stays NULL/false until (2) ships. The new column reaches
  `v1-objects` via WAL; the Meltano backfill only sees it after the per-environment `tap-postgres-catalog` is
  regenerated. Existing drift is not repaired automatically.

#### DynamoDB stream consumer: oversized records — lfx-self-serve-ops#1936

- `cmd/dynamodb-stream-consumer` never retries a record that cannot be published: an event over the NATS `max_payload` or stream `MaxMsgSize`, or one that cannot be encoded (`isPermanentPublishError`). Before publishing, `encodeForPublish` drops `old_image` from INSERT/MODIFY, and `new_image` then `old_image` from REMOVE, listing them in `images_omitted`. An event that still does not fit is ERROR-logged with its table, keys and sequence number, and the checkpoint advances. There is no dead-letter store. Transient publish errors retry in place with exponential backoff (capped at 60s).
- A checkpoint older than stream retention (`TrimmedDataAccessException`) resumes from `TRIM_HORIZON`, with an ERROR log naming the stale checkpoint.
- `handleDynamoDBRemove` (`ingest_dynamodb.go`): a REMOVE without `old_image` marks the stored `v1-objects` entry deleted (adds the `_sdc_*` markers to the stored value). It is a no-op if no entry is stored or the entry is already deleted. A failed read of the stored entry NAKs the message for redelivery rather than ACKing it.

#### Alternate email withdrawal — lfx-self-serve-ops#1935

- **v1 withdraws an alternate email three ways:** `active__c=false`, renaming the address with a `.old` suffix (`a@b.c` → `a@b.c.old`), or a soft/WAL delete. `handleAlternateEmailUpdate` routes the first two, and `handleResourceDelete` the third, to `handleAlternateEmailDelete` (`handlers_users.go`), the only live path that unlinks Auth0 email identities. `handleAlternateEmailUpdate` checks for a withdrawal before its own `leadorcontactid` and `sfid` checks, so a withdrawal missing either field reaches the delete handler; a missing `sfid` is taken from the key, as `handleResourceDelete` does.
- **Address:** the identity was linked under the address the row held before the rename, so `stripOldDomainSuffix` (`v1db.go`) trims the payload address and removes one trailing `.old` (any case) before the unlink. Before this, the `.old` address never matched the linked identity, the unlink logged "nothing to unlink" and the identity stayed (lfx-v2-auth-service kept crediting the former owner with the verified address).
- **Withdrawal logs:** use the email row SFID or opaque Auth0 identity/user IDs, never the withdrawn address or raw Auth0 response body. Retry classification is preserved through a safe error wrapper. Dry-run removals can be correlated by `auth0_user_id` and `email_identity_id`; inspect the identity in the authorized source system rather than exposing its address in logs.
- **Primary-read diagnostics:** v1 database failures retain their database diagnostic (including the explicit primary-source requirement). Auth0 response-body redaction applies only to Auth0 failures, not these SFID-only ownership queries.
- **Active-row guard:** every live withdrawal ownership decision reads primary-verified rows with `dbGetPrimaryAlternateEmailsForUser` in a bounded read-only transaction that verifies `pg_is_in_recovery()` on that same connection. Any active row holding the same address (including unverified or primary rows, and the event's own row reactivated before redelivery) suppresses the unlink (debug, ACK). Replica misses cannot authorize an unlink, and stale active replica rows cannot suppress one. A replica or failed check requests redelivery. Because the rows are primary-verified, the old own-row replica-lag exclusion no longer applies.
- **Primary-source rollout:** `DATABASE_URL` / `V1_DB_*` must address a primary for every live withdrawal ownership check and every targeted-cleanup candidate. No new connection is provisioned. Without primary proof, live withdrawals retry (bounded by MaxDeliver) and targeted cleanup, including dry runs, reports an error. Confirm routing before rollout; no live acceptance is implied by unit tests.
- **ACK:** identity unlinked, not linked (`unlinkEmailIdentity` stays idempotent and logs the miss at INFO), primary row, address active on another row, Auth0 account not found (404), or a hard KV delete with no payload.
- **Retry:** every other outcome is ERROR-logged (WARN for retryable Auth0 errors) and NAKed: missing `leadorcontactid` or address, v1 user lookup error or empty username, alternate email read error, and any Auth0 fetch or unlink error. Redelivery is bounded by the KV consumer's `MaxDeliver`; the ERROR line is the operator surface once it is exhausted. Deterministic defects (missing fields, a non-retryable Auth0 error) are NAKed too, unlike the link path, which drops them: a withdrawal is ACKed only for the outcomes listed above.
- **Limits:** an in-place address edit (`a@b.c` → `x@y.z`) that is not a withdrawal still unlinks nothing, since earlier addresses are not read from KV history. Withdrawals processed before this change, and rows physically removed before the helper saw them, are not replayed; `--sync-user` / `--sync-users-file` clean up the first case for v1-known addresses.

#### Auth0 alternate email link adoption (`auth0_mgmt.go`) — lfx-self-serve-ops#1934

- **Why:** `linkEmailIdentity` creates an `email`-connection user (`email_verified=true`) and links it to the primary account. When `Create` returned 409, it used to link whichever `email|` user `ListByEmail` returned, unchecked. Anyone can leave an unverified passwordless stub for someone else's address (by requesting a one-time code and abandoning it). The helper then linked it as an unverified identity, which auth-service ignores (`hasVerifiedEmail`), so the owner could not use the address (CWE-283). The idempotency checks matched on email only, so that identity was reported as success on every later run.
- **Adoption gate (`adoptExistingEmailUser`, `emailUserAdoptability`):** on a create 409, the single `email|` user is read afresh and linked only if it is an unclaimed stub. The checks run in this order, and the first failure names the refusal `reason`:
  1. the ID has the `email|` prefix (`not_email_connection_user`);
  2. its email matches, trimmed and case-insensitive (`email_mismatch`);
  3. it has exactly one identity (`identity_count`);
  4. that identity is on the `email` connection (`not_email_connection`);
  5. it is not blocked (`blocked`);
  6. it has never logged in: `logins_count` 0 or absent and no `last_login` (`has_logged_in`);
  7. `app_metadata.system_managed` is not true (`system_managed`).

  More than one `email|` user is refused as `multiple_email_users`. A refusal is ERROR-logged (`auth0_user_id`, `email`, `reason`, and `candidate_user_id`, or `candidate_count` for `multiple_email_users`), makes no Update or Link call, and returns `errEmailUserNotAdoptable`. Verified and unverified stubs are both adoptable. Unlike auth-service's `isOrphanedEmailStub`, there is no minimum age, because the stub is verified and linked rather than deleted.
- **Verify, then link:** an adoptable unverified stub gets `PATCH email_verified=true` (no `connection`, since it is a primary user) before the link. The Update is not rolled back if the link fails. The next run finds the same stub, now verified and still never logged in, and links it. A fresh-read or Update error is wrapped with `%w`, so `isRetryableAuth0Error` still retries 429, 5xx and network errors.
- **Unverified linked identities are reported, not repaired:** an email identity is verified only when `profileData.email_verified` is a JSON boolean true (`emailIdentityVerified`). `errLinkedEmailUnverified` is returned, with an ERROR log carrying `linked_identity_user_id` and `stage`, in three cases:
  - the primary already holds the address unverified (`stage=already_linked`);
  - the Lucene search finds it unverified on this primary (`stage=already_linked`);
  - the identities returned by `Link` show it unverified (`stage=after_link`).

  An empty Link response counts as success. A Lucene match on another user still returns `(true, nil)`. A 409 from `Link` is treated as already linked and returns `(true, nil)` without reading the identity; if that identity is unverified, the next run for the user reports it at `stage=already_linked`.
- **Callers:** neither sentinel is a `management.Error`, so both are non-retryable. The live handler (`linkAlternateEmailToAuth0`) logs and ACKs, and the backfill (`syncSingleUser`, `--sync-user`/`--sync-users-file`) counts the user as failed; its `--dry-run` preview (`previewEmailLink`) reports the same errors without writing. Users whose identities were linked unverified before this change will log `errLinkedEmailUnverified` on every event and backfill run until repaired.
- **Manual repair** for `errLinkedEmailUnverified`: unlink the identity, set `email_verified=true` on the detached `email|` user, then relink (or re-run the user's sync). There is no automatic repair: a failure between the steps would leave the address unlinked.
- **No stub deletion:** the helper's M2M grant has no `delete:users` (auth0-terraform), so it never deletes or recreates stubs the way auth-service does.


### Python ETL (Meltano)

#### Configuration Structure
- **`meltano.yml`**: Main project configuration
- **Environment-specific settings**: dev, staging, prod
- **Custom target plugin**: `load/target-nats-kv/` for NATS KV integration

#### Data Sources
- **DynamoDB**: Data extraction
- **PostgreSQL**: Projects and committees data
- **NATS KV**: Target for all extracted data

#### Data Format Support
- **JSON** (default): Standard JSON encoding for record storage
- **MessagePack**: Compact binary serialization with `msgpack: true` configuration (Meltano) or `USE_MSGPACK=true` (WAL handler)
- **Automatic Detection**: Both Go service and Python plugin automatically detect format when reading existing data

## CI/CD Integration

### GitHub Actions Workflows

1. **publish-main.yaml**: Builds on main branch push
   - Uses `ko` for efficient Go v1-sync-helper builds
   - Multi-architecture support (linux/amd64, linux/arm64)
   - SBOM generation
   - Tags: `{commit-sha}`, `development`

2. **publish-release.yaml**: Tagged release builds
   - **publish-v1-sync-helper**: Go service build using ko
   - **publish-meltano**: Python/Meltano Docker build (depends on v1-sync-helper)
   - **release-helm-chart**: Helm chart publishing (depends on both containers)
   - **create-ghcr-helm-provenance**: SLSA provenance for Helm chart
   - **create-meltano-provenance**: SLSA provenance for Meltano container
   - Multi-architecture support for v1-sync-helper (linux/amd64, linux/arm64)
   - Single architecture for Meltano (linux/amd64)
   - Artifact signing with Cosign
   - Complete SLSA provenance generation
   - Sequential execution: v1-sync-helper → meltano → helm-chart

3. **mega-linter.yml**: Code quality enforcement
   - Cupcake flavor (Go + Python)
   - Security scanning
   - License header validation

4. **license-header-check.yml**: Copyright validation

## Development Guidelines

### Go Code Standards
- Follow standard Go conventions
- Use structured JSON logging

### Python Code Standards
- Use `uv` for dependency management
- Follow Meltano best practices
- Maintain `pyproject.toml` and `uv.lock` consistency
- Environment-based configuration

### Data Serialization
- **target-nats-kv** supports both JSON and MessagePack encoding
- Set `msgpack: true` in Meltano configuration to enable MessagePack
- Set `USE_MSGPACK=true` environment variable for WAL handler to use MessagePack
- Boolean environment variables accept truthy values: "true", "yes", "t", "y", "1" (case-insensitive)
- Automatic format detection when reading existing data for compatibility
- Go service handles both formats transparently
- WAL handler respects the same encoding configuration as Meltano for consistency

### Container Standards
- Multi-stage builds for size optimization
- Non-root execution for security
- Chainguard base images when possible
- Selective file copying with .dockerignore

## Debugging and Monitoring

### Health Endpoints
- **`/livez`**: Liveness probe
- **`/readyz`**: Readiness probe with NATS connectivity check

### Logging Structure
JSON-formatted logs with consistent fields:
- `key`: KV bucket key being processed
- `operation`: KV operation type (PUT, DELETE)
- `slug`/`sfid`: Object identifiers
- `project_uid`/`committee_uid`: Generated v2 UUIDs
- `username`: Extracted from v1 `lastmodifiedbyid`

### Debug Mode
Enable with `DEBUG=true` environment variable for detailed operation logs.

## Adding New PostgreSQL Tables to Replication

When adding a new table from PostgreSQL to the `v1-objects` NATS KV replication pipeline, four places must be updated:

### 1. `meltano/meltano.yml` — Meltano backfill extractor

Add a `select` entry for the table under the `tap-postgres` extractor (use a wildcard, e.g. `myschema-mytable.*`), add the schema to `filter_schemas` if not already present, and add a `metadata` entry specifying `INCREMENTAL` replication with the appropriate replication key (`lastmodifieddate` or `systemmodstamp`).

After editing, or if the file was last written by the Meltano CLI (which uses non-standard sequence indentation), reformat it with prettier before committing:

```bash
npx prettier --write meltano/meltano.yml
```

### 2. `charts/lfx-v1-sync-helper/values.yaml` — WAL listener table filter

Add the table to `walListener.config.listener.filter.tables` with `insert`, `update`, and `delete` operations. Use only the bare table name (no schema prefix), since wal-listener filters on `item.Table` alone (e.g. `Account`, not `salesforce_b2b.Account`). Table names are case-sensitive.

### 3. PostgreSQL `wal-listener` publication — per-environment, ad hoc

The `wal-listener` publication on the PostgreSQL server is managed manually and must be updated in each environment (dev, staging, prod) by running:

```sql
ALTER PUBLICATION "wal-listener" ADD TABLE myschema."MyTable";
```

This is not managed by Helm or any IaC — it must be applied directly against the `sfdc` database in each environment. Verify the current publication contents with:

```sql
SELECT schemaname, tablename
FROM pg_publication_tables
WHERE pubname = 'wal-listener'
ORDER BY schemaname, tablename;
```

Note: The replication slot is named `lfx_v2` (not `wal-listener`). The publication and slot names differ.

### 4. `tap-postgres-catalog` ConfigMap — per-environment, ad hoc

The PostgreSQL Meltano CronJob runs with `--catalog /catalogs/tap-postgres/catalog.json`, so `meltano.yml` changes are not picked up at runtime until the manually managed `tap-postgres-catalog` ConfigMap is regenerated in each environment.

After updating `meltano/meltano.yml`, regenerate the per-environment ConfigMap, review the generated catalog for the new stream(s), and apply it manually to the target namespace.

Repeat for staging and prod with the matching Kubernetes context, AWS profile, and PostgreSQL credentials. This ConfigMap is intentionally not managed by Helm.

### `salesforce.user_skills`: WAL primary, Meltano safety net

`user_skills` is registered in all four places. The table has no `lastmodifieddate`/`systemmodstamp`, so Meltano uses `created_at` (`timestamptz NOT NULL DEFAULT NOW()`, added by lfx-core-platform-database-migrations#1129) as the replication key; `meltano.yml` overrides the `"*"` default for this stream.

- **`created_at` only sees inserts, which is enough for `user-service`.** An UPDATE to an existing row does not change it. `user-service` (`user/repository.go`: `CreateUserSkills`, `DeleteUserSkill`) only inserts and deletes these rows, so a skill change is a delete plus an insert with a new `id` and `created_at`. Other writers are not ruled out (e.g. Fivetran in prod); `pg_stat_user_tables.n_tup_upd` shows whether anything updates rows.
- **First run: set the bookmark before applying the catalog.** A stream with no bookmark reads the whole table and writes a KV entry (`salesforce-user_skills.<id>`, same key as WAL) for every row. Every new entry triggers `handleUserSkillsUpdate`, which reads the user from the Auth0 Management API (one read per entry, plus a write when the user is out of sync), and that handler has no pacing. Prod has ~132k rows and Auth0's limit is low, so do not let Meltano read the table from scratch. Instead:
  1. Look at the existing state (`meltano --environment <env> state get platform-db-incremental`) and copy the JSON shape of a stream already in it.
  2. Merge a partial state file for `salesforce-user_skills` with `replication_key: created_at` and the value `2026-12-04T20:29:45+00:00` (`meltano --environment <env> state merge platform-db-incremental --input-file <partial.json>`, against that environment's state bucket `s3://lfx-v2-meltano-state-<env>`). The migration stamped every existing row `2026-12-04 20:29:44.698174+00`, and extraction is inclusive, so use a whole second after it: a sub-second value could be truncated and re-emit every migration row.
  3. Only then apply the regenerated `tap-postgres-catalog`. A dry run should emit only the rows created after the bookmark (about 20 in prod when this was written).
  4. Do not reset the bookmark. It would re-emit every old row.
- **Rows created before the migration have no entry and are not replayed here.** `created_at` of those rows is the migration time, not their real creation time, and WAL only emits rows that change while it is capturing. Auth0 was mostly in sync already (the earlier username syncs wrote skills to Auth0 directly), and each such row's entry would trigger an unpaced Auth0 read. Replaying them into `v1-objects` is separate work, after the handler can read through auth-service instead of calling Auth0 directly.
- **Race window:** `NOW()` is the transaction start time, so a row that commits after a newer one is stamped before the bookmark and Meltano skips it (the tap has no lookback setting). WAL delivers rows in commit order from a durable slot, so it covers this. Meltano is the safety net for WAL gaps (slot dropped or invalidated, handler failure after ack), not the primary path.
- **Deletes:** Meltano never sees deletes. WAL does. The table has `REPLICA IDENTITY DEFAULT`, so a DELETE carries only `id` and `lfid` comes from the stored KV entry; a delete of a row with no entry (rows created before the migration) logs `user_skills missing lfid, skipping`. `REPLICA IDENTITY FULL` is still preferred.
- **Catalog:** regenerate `tap-postgres-catalog` per environment (step 4) before the stream runs.

## One-shot Backfill Commands

### `ScanSubjectData` — stream scan abstraction for all KV enumeration (`nats_scan.go`)

All one-shot backfill and reindex jobs that need to scan a KV-backed JetStream stream use `ScanSubjectData`. A full scan of a large key family loads the NATS server the deployment shares, so prefer point `Get`s on keys from another source when a job only needs a subset (see the scoped reads of `--backfill-committee-members --committee`). It uses sequential `stream.GetMsg` calls with `jetstream.WithGetMsgSubject` (`next_by_subj` API): each call is an independent NATS request-reply asking the server for the first message at seq ≥ N matching the subject filter.

**Why not an ephemeral consumer?** Both `KV_v1-objects` (54M sequences, 35.6M tombstones) and `KV_v1-mappings` (34M sequences) in prod are too large for consumer-based enumeration. A `DeliverAllPolicy` consumer streams all sequences through a single connection, saturating NATS server CPU (~357%), preventing heartbeat delivery, and causing `nats: no heartbeat received` failures.

**Signature**: `ScanSubjectData(ctx, js, streamName, subjectFilter, opTimeout) (map[string][]byte, error)`

Returns `map[string][]byte` (subject → latest payload) with LWW applied; tombstoned subjects are excluded. Callers get payloads directly — no second-pass point reads needed.

Key design decisions:
- **No consumer** — no heartbeat, no consumer lifecycle, no CPU spike from bulk streaming.
- **LWW via seq order** — messages are visited ascending; last write per subject overwrites earlier ones.
- **`ErrMsgNotFound` = end of stream** — the clean signal that no further messages match the filter.
- **Per-call deadline** — each `GetMsg` call uses `context.WithTimeout(ctx, opTimeout)`. Pass the appropriate per-call timeout: `cfg.NATSFetchMaxWait` (default 120s) for backfill scans, `cfg.ReindexNATSOpTimeout` (default 30s) for reindex scans. Avoid the SDK's 5s default — it is too short for in-cluster use.
- **Wildcard subjects** — the `next_by_subj` NATS server API accepts NATS subject wildcards.

**Streaming variant — `ScanSubjectDataStreamRange(ctx, js, streamName, subjectFilter, startSeq, endSeq, opTimeout, cb) (visits int, tombstoned int, err error)`**

Used only for jobs whose full result set is too large to fit in memory as a `map[string][]byte` (currently just `--backfill-v1-mappings-to-postgres`; the KV_v1-mappings bucket is ~5.8 GiB / ~38M subjects in prod). Key differences from `ScanSubjectData`:

- **Callback-based** — visits are delivered to `cb(subject, data, seq, deleted)` as they are read; nothing is retained in-scanner. Memory is O(1) per scanner.
- **No LWW resolved in-scanner** — the sink receives every visit including DEL/PURGE, tagged with the JetStream seq and a `deleted` flag. Callers implement LWW via `DISTINCT ON (subject) ORDER BY seq DESC` (or equivalent).
- **Half-open [startSeq, endSeq) range** — lets callers partition [1, `maxSeq`] across N concurrent workers for wall-clock parallelism. `endSeq=0` means unbounded (scan to end).
- Use `ScanSubjectData` when the result set fits comfortably in memory; use `ScanSubjectDataStreamRange` when it does not or when you want to parallelise across the sequence space.

### Auth0 Management API enumeration — pattern for user-centric backfills (`backfill_email_profile.go`)

Backfills whose outer loop is over **Auth0 users** (rather than NATS KV keys) use the Auth0 Management API `Search()` call with a Lucene query instead of `EnumerateLiveSubjects`. Use this pattern when the canonical source of iteration is the Auth0 user set, not a NATS KV bucket.

Key design decisions:
- **Connection filter**: `Username-Password-Authentication` only — social/enterprise connections are not v1 platform accounts.
- **Sort**: `updated_at:1` (ascending) so the cursor advances monotonically and recent changes are processed last.
- **Resumable cursor**: the `updated_at` value of the last processed user is stored as a plain string in the `v1-mappings` KV bucket (e.g. `backfill.alternate-emails.cursor`). On the next run an inclusive range query `[cursor TO *]` re-processes the last user from the previous run; all per-user operations are idempotent.
- **`--limit N`**: caps Auth0 users fetched per run (default 1000). Multiple runs advance the cursor through the full user population.
- **No `EnumerateLiveSubjects`**: NATS KV is used for side-lookups (e.g. fetching the v1 SFID mapping) and cursor storage, not as the enumeration source.

### `--backfill-acs-project [--dry-run]` (`ingest_acs_project.go`)

The `--backfill-acs-project` flag runs the project grants pass (`backfillACSProjectGrants`), which backfills ACS legacy user grants into v2 project settings:

- **SFID source**: `listMappingsWithPrefix(ctx, "project.sfid.")` on the configured store (Postgres in dev/prod, `KV_v1-mappings` otherwise). Returns key → payload map directly; no separate point reads.
- **ACS query**: `GET /acs/v1/api/grantusers?object_type=project&object_id={sfid}&rolename=admin,viewer,meetings-coordinator` (paginated). `admin` → `Writers`; `viewer` → `Auditors`; `meetings-coordinator` → `MeetingCoordinators`.
- **Settings API**: `GetProjectSettings` / `UpdateProjectSettings` via Goa project-service client.
- **Merge**: additive-only; existing v2-only entries are logged as "extra" but never removed.
- **Dry-run**: add `--dry-run` to preview without writing.
- **Summary log fields**: `processed`, `errors`.
- **Manifest**: `manifests/backfill-acs-job.yaml`.

### `--backfill-acs-org [--dry-run]` (`ingest_acs_org.go`)

Backfills ACS legacy org grants into v2 b2b_org settings:

- **SFID source**: `ScanSubjectData` on `KV_v1-objects` with filter `$KV.v1-objects.salesforce_b2b-Account.*`. Returns subject → payload map directly; each payload passed through `isLiveMemberOrgAccount` to filter deleted/non-member records.
- **UID resolution**: `sfutil.Normalize18(sfid)` — as of LFXV2-2049 the b2b_org UID is the 18-char normalized SFID. No network call.
- **ACS query**: `GET /acs/v1/api/grantusers?object_type=organization&object_id={sfid}&rolename=company-admin,viewer` (paginated). `company-admin` → `writer`; `viewer` → `auditor`.
- **Settings API**: raw HTTP `GET`/`PUT /b2b_orgs/{uid}/settings` via `client_members.go`. Requires `MEMBER_SERVICE_URL` env var.
- **Merge**: additive-only; existing v2-only entries are logged as "extra" but never removed.
- **Dry-run**: add `--dry-run` to preview without writing.
- **Summary log fields**: `orgs_total`, `orgs_changed`, `writers_added`, `auditors_added`, `orgs_skipped`, `errors`.

### `--backfill-projects [flags] [--dry-run]` (`backfill_projects.go`)

Re-emits v1 `salesforce-project__c` rows that have no live `project.sfid.*` v1-mappings entry (LFXV2-3220 removed the project allowlist, so projects created before 17 Aug 2026 and never modified since were never synced). Mechanism: re-**PUT** the existing `v1-objects` value; no create logic is duplicated here — the running deployment's durable KV consumer (`handleKVPut` → `handleProjectUpdate`) does the actual create.

**Why depth ordering is required and retries don't help**: `handleKVPut` unconditionally ACKs `salesforce-project__c` messages, so the NAK/redelivery path never fires for projects, and `mapV1DataToProjectCreatePayload` hard-errors (dropping the message) when either a project's `parent_project__c` mapping or its `parent_entity_relationship__c` (legal parent) mapping is missing. A flat re-emit of every unmapped project therefore silently fails for any candidate whose project or legal parent is itself unmapped. `orderCandidatesByDepth` re-emits level by level (depth 0 = no parents or both parents already mapped), rate-limited, then settle-polls `project.sfid.<sfid>` before emitting the next level — the emit loop itself re-checks both dependencies against the settled set before emitting each candidate, so a parent that never settles blocks its descendants (counted as `skipped_parent_blocked`) instead of hard-erroring downstream.

- **Candidate source**: `ScanSubjectData` on `KV_v1-objects` (`$KV.v1-objects.salesforce-project__c.*`) minus live and tombstoned `project.sfid.*` mappings (`listMappingsWithPrefix` on the configured store).
- **Pre-filters** mirror `handleKVPut`'s exact order (empty value, decode failure, soft-delete, `shouldSkipSync`, missing `sfid`/`name`/`slug__c`) so the pass never counts or emits a row the live consumer would drop. `slug__c` is lowercased into `projectCandidate.slug` to match `mapV1DataToProjectCreatePayload`'s own canonicalization, so `--check-slugs` conflict lookups and duplicate-slug detection compare against the slug a create would actually use.
- **Safety floor**: on a live run, aborts unless `--force` if live+tombstoned mappings fall below ~1000 (prod has ~12K) — guards against a truncated scan or a stale mappings bucket mass-re-emitting the entire v1 project population. Dry-run never aborts on this; it reports the condition via `low_mappings_count` so an operator can validate counts in a smaller environment.
- **Formation split**: `stage_histogram`/`formation_candidates` are computed before the stage-prefix filter in `selectProjectCandidates`, so a run that always excludes Formation (e.g. the shipped manifest) still reports how many Formation projects exist. A live run without `--allow-formation` refuses to start if the *filtered* candidate set contains any Formation-staged project, unless the run was explicitly scoped with `--exclude-stage-prefix`/`--include-stage-prefix` *and* the resulting set is not mixed — an unrelated filter (e.g. `--exclude-stage-prefix Draft`) does not count as scoping Formation out, and an entirely unscoped run whose candidates happen to be all Formation is rejected too, forcing two explicit passes (`--exclude-stage-prefix Formation`, then `--include-stage-prefix Formation`) rather than mixing populations or bulk-emitting Formation projects unintentionally. These two passes alone are not always sufficient: a non-Formation child of a Formation-staged parent is excluded from candidates in the parent's pass (`skipped_stage_filtered`) but keeps its parent as an unresolved dependency in the exclude-Formation pass, so it lands in `remaining_unmapped` there instead of silently succeeding. If `remaining_unmapped` is still nonzero after the exclude-Formation pass, re-run that same pass once more after the Formation-only pass completes — the parent will now be a live mapping and the child will resolve at level 0.
- **Emit**: fresh `v1KV.Get` → re-apply pre-filters → revision-checked `v1KV.Update`; a revision mismatch (`isRevisionMismatchError`) counts as `skipped_revision_race`, not an error — the live path already handled it. Every level's emitted SFIDs are settle-polled even if the per-run `--limit` was hit partway through that level (otherwise those successful creates would be double-counted as unmapped); an emission that never settles (downstream create failure or a genuine settle-poll timeout) increments `skipped_settle_timeout` and causes the run to return a non-nil error, distinct from the expected/non-failure `skipped_limit` and `skipped_revision_race` outcomes. A `reEmitV1Object` result of `already_mapped` marks the SFID settled immediately (its own mapping lookup just confirmed a live mapping), and `revision_race` is settle-polled like a normal emission rather than left permanently unresolved, since either case can otherwise strand a child in `skipped_parent_blocked` for a parent that is actually (or about to be) mapped.
- **`settlePoll`**: bounds every `mappingStore.Get` in a polling round to the overall settle deadline via a child context, so a store outage can't turn thousands of sequential unbounded lookup timeouts into a multi-hour stall of the nominal two-minute settle phase.
- **Flags**: `--exclude-stage-prefix`, `--include-stage-prefix` (comma-separated, case-insensitive `project_status__c` prefix match), `--emit-rate` (default 2.0/s), `--allow-formation`, `--check-slugs` (skip candidates whose slug already resolves to a v2 project — a lost-mapping case that needs repair, not a create; a transport error during the lookup fails the whole run rather than silently treating the slug as free), `--force`. Reuses `--dry-run` and `--limit`, defaulting `--limit` to unlimited (0) unless explicitly passed, since the acceptance criterion is that every unmapped v1 project is created in one run — this differs from the other one-shot flags, which default `--limit` to 1000.
- **Dry-run**: validates candidate selection and depth ordering only; it cannot observe the downstream create. Reports the full candidate/skip counters, the stage histogram, and duplicate/conflicting slugs.
- **Summary log fields**: `scanned`, `mappings_live`, `mappings_tombstoned`, `low_mappings_count`, `candidates`, `emitted`, `levels`, `formation_candidates`, `remaining_unmapped`, `errors`, plus the full `skipped_*` breakdown (`skipped_already_mapped`, `skipped_tombstoned`, `skipped_soft_deleted`, `skipped_empty_value`, `skipped_undecodable`, `skipped_no_sfid`, `skipped_missing_required`, `skipped_v2_authored`, `skipped_stage_filtered`, `skipped_parent_unmapped`, `skipped_parent_blocked`, `skipped_revision_race`, `skipped_limit`, `skipped_slug_conflict`, `skipped_missing`, `skipped_settle_timeout`), `slug_conflicts`, `duplicate_slugs`, and `stage_histogram` (the same fields are shared by the dry-run report and the final summary via `backfillProjectsResult.logFields()`). `remaining_unmapped` is recomputed from final settle state at the end of a live run, so it reflects candidates dropped by the limit, emit errors, revision races, or a blocked dependency — not just the structurally-unresolved count seeded before emission.
- **Manifest**: `manifests/backfill-projects-job.yaml`, shipped dry-run by default with `--exclude-stage-prefix Formation --check-slugs`. `--check-slugs` is always on in the shipped Job: without it, a project created successfully but whose mapping write then fails (`handleProjectUpdate` only logs a `mappingStore.Put` failure, it never retries) would look unmapped to a rerun and be re-emitted as a duplicate create.

### `--backfill-committees [flags] [--dry-run]` (`backfill_committees.go`)

Re-emits v1 `platform-collaboration__c` rows that have no live `committee.sfid.*` v1-mappings entry. Mechanism: re-**PUT** the existing `v1-objects` value; no create logic is duplicated here — the running deployment's durable KV consumer (`handleKVPut` → `handleCommitteeUpdate`) does the actual create.

**Hierarchy limitation:** This command only checks that the owning project (`project_name__c` → `project.sfid.*`) is mapped; it does **not** depth-order committees by their `committee_id` parent.
Live committee creation also requires a mapped parent committee, so a child emitted before its parent is skipped (ACK, no redelivery).
Do not use this command to repair parent links on mapped committees or assume it can create an unmapped hierarchy in one pass.
`scripts/detect_committee_parent_drift.py` compares exported v1/v2/mapping snapshots without writing either system; conflicts require an explicit source-of-truth decision before reconciliation.

- **Candidate source**: `ScanSubjectData` on `KV_v1-objects` (`$KV.v1-objects.platform-collaboration__c.*`) minus live and tombstoned `committee.sfid.*` mappings (`listMappingsWithPrefix` on the configured store), further filtered to candidates whose parent `project.sfid.<project_name__c>` mapping is already live.
- **Pre-filters** mirror `handleKVPut`'s exact order (empty value, decode failure, soft-delete, `shouldSkipSync`, missing `mailing_list__c`/`project_name__c`) so the pass never counts or emits a row the live consumer would drop.
- **Safety floor**: on a live run, aborts unless `--force` if live+tombstoned committee mappings fall below `minCommitteeMappingsSafetyFloor` (100) — guards against a truncated scan or a stale mappings bucket mass-re-emitting the entire v1 committee population. Dry-run never aborts on this; it reports the condition via `low_mappings_count`.
- **Emit**: fresh `v1KV.Get` → re-apply pre-filters → re-check parent-project-mapping liveness → re-check the forward mapping → re-check `--check-committee-names` (if enabled) → revision-checked `v1KV.Update`; a revision mismatch (`isRevisionMismatchError`) counts as `skipped_revision_race`, not an error, and is still settle-polled (rather than left permanently unresolved) since the concurrent writer that won may itself be creating the mapping. The forward-mapping check runs *before* the name-conflict check: a mapping that appears mid-run (e.g. a concurrent writer completing its own create-and-map sequence for this SFID) must be classified `"already_mapped"` — which the caller marks settled — rather than `"name_conflict"`, which does not, and would otherwise strand an already-resolved committee in `remaining_unmapped` and misreport it as needing a mapping repair.
- **`settleCommitteePoll`**: bounds every `mappingStore.Get` in a polling round to the overall settle deadline via a child context, the same guard `settlePoll` applies for projects.
- **`--check-committee-names`**: skips candidates whose project UID + name already resolves to a v2 committee UID via NATS `lfx.committee-api.name_to_uid` (implemented in `lfx-v2-committee-service` PR #209) — a lost-mapping case that needs repair, not a create. Filtered once in `filterCommitteeNameConflicts` right after candidate selection, and re-checked fresh inside `reEmitCommitteeV1Object` before emit, mirroring `--check-slugs`'s two-layer defense in `--backfill-projects` — a long rate-limited run can see a name resolve to a v2 committee between scan time and emit time, including one created by an earlier candidate in the same run. A transport/lookup error propagates as a hard error rather than silently falling through as "no conflict" (`errCommitteeNameNotFound`, from `nats_client.go`, is the only recognized confirmed-miss). The v1 project SFID is resolved to its v2 project UID via `projectUIDForSFID` (`mappingStore.Get` on `project.sfid.<sfid>`, same key prefix as `--backfill-projects`) before the name lookup. Conflicts are recorded in `res.nameConflicts` (`committeeNameConflict{sfid, name, projectSFID, committeeUID}`) and counted via `skipped_name_conflict`.
- **Duplicate-name guard**: after candidate selection (and `--check-committee-names` filtering, if enabled), candidates are grouped by `(projectSFID, name)` via `committeeNamesBySFID`; any group with more than one SFID is recorded in `res.duplicateNames`, and a live run refuses to proceed (`validateNoDuplicateCommitteeNames`) if any exist. This mirrors `--backfill-projects`'s `validateNoDuplicateSlugs`: the v2 committee service enforces project+name uniqueness, so two *unmapped* candidates sharing a pair within the same run would let one succeed while its sibling is rejected and never settles. Dry-run reports `duplicate_names` (count of colliding groups) without aborting.
- **Flags**: `--emit-rate` (default 2.0/s, shared flag with `--backfill-projects`), `--force` (shared flag), `--check-committee-names`. Reuses `--dry-run` and `--limit`, defaulting `--limit` to unlimited (0) unless explicitly passed, matching `--backfill-projects`'s rationale that the acceptance criterion is every unmapped v1 committee created in one run.
- **Dry-run**: validates candidate selection only; it cannot observe the downstream create. Reports the full candidate/skip counters, including `name_conflicts` when `--check-committee-names` is passed and `duplicate_names`.
- **Summary log fields**: `scanned`, `mappings_live`, `mappings_tombstoned`, `low_mappings_count`, `candidates`, `emitted`, `remaining_unmapped`, `errors`, plus the `skipped_*` breakdown (`skipped_already_mapped`, `skipped_tombstoned`, `skipped_soft_deleted`, `skipped_empty_value`, `skipped_undecodable`, `skipped_no_sfid`, `skipped_missing_required`, `skipped_v2_authored`, `skipped_parent_unmapped`, `skipped_revision_race`, `skipped_limit`, `skipped_missing`, `skipped_settle_timeout`, `skipped_name_conflict`), `name_conflicts` (count of `res.nameConflicts`), and `duplicate_names` (count of `res.duplicateNames`) (shared via `backfillCommitteesResult.logFields()`). `remaining_unmapped` is recomputed from final settle state at the end of a live run.
- **Manifest**: `manifests/backfill-committees-job.yaml`, shipped dry-run by default with `--check-committee-names`. `--check-committee-names` is always on in the shipped Job for the same reason `--check-slugs` is always on for projects: a committee created successfully but whose mapping write then silently fails would look unmapped to a rerun and be re-emitted as a duplicate create. **Deployment-order prerequisite**: since `--check-committee-names` is always on, this manifest must not be applied until `lfx-v2-committee-service` PR #209 (which adds the `lfx.committee-api.name_to_uid` subject the check depends on) is merged and deployed to the target environment — otherwise every lookup gets "no responders" and the job (including a dry run) hard-errors before reporting any counters. This is an operational ordering note, not a code gate.

### `--backfill-committee-members [--relax-committee-settings] [--committee ...] [--exclude-project ...] [--abandon-hold ...] [--dry-run]` (`backfill_committee_members.go`, `backfill_committee_members_abandon.go`, `committee_settings_hold.go`) — lfx-self-serve-ops#2100

Re-emits v1 `platform-community__c` rows that have no `committee_member.sfid.*` mapping but whose committee is mapped. Mechanism: revision-checked re-**PUT** of the existing `v1-objects` value; the running deployment's `handleCommitteeMemberUpdate` does the create (and sends `SkipNotification` from `COMMITTEE_SKIP_MEMBER_NOTIFICATIONS`). That handler ACKs every committee-service rejection and every member whose committee was unmapped, so these members are never retried on their own.

- **Candidates**: the `committee_member.sfid.*` and `committee.sfid.*` mappings from the configured store, then the member rows (`loadMemberObjects`, `backfill_committee_members_scoped.go`). Without `--committee`, the rows come from `ScanSubjectData` on `platform-community__c.*` (`member_source=scan`).
  - **Scoped reads** (`--committee`, `member_source=v1_db`). On 2026-12-04 in prod, each Job's full scan loaded NATS enough that the deployment missed heartbeats, and its WAL and DynamoDB handlers ACK-dropped events whose `v1KV.Get` timed out. A scoped run therefore lists the record SFIDs of the selected committees' non-deleted rows from the v1 platform database (`dbListCommitteeMemberRecordSFIDs`: `platform.community__c WHERE collaboration_name__c = ANY(...) AND NOT isdeleted`), then reads only those `platform-community__c.<sfid>` keys.
  - Each read is a direct `Get` with its own `NATSFetchMaxWait` deadline, paced at `memberScopedReadRate` (50/s).
  - `--committee` values are queried as given. A v2 UID also adds the SFIDs of its live `committee.sfid.*` mapping (`resolveScopedCommitteeSFIDs`), and every Salesforce ID is queried in both its 15- and 18-char forms.
  - A database row with no v1-objects entry counts as `skipped_not_in_kv`, and one whose SFID is not a valid key counts as `skipped_invalid_key`. Any other read or database error fails the run, as a scan failure does: a mapped row that was not read could leave a duplicate looking like a candidate.
  - The same classification results, because every decision is per committee (`duplicate_contact` keys on committee + contact or email) and the query returns every non-deleted row of each selected committee, mapped or not. Rows deleted in v1, including those hard-deleted before WAL delete tombstoning that are still live in KV, are never read.
  - In a scoped run, `scanned` counts the rows read, and `committees_filtered` does not count committees outside `--committee`, which are never read.
  - Prefer `--committee` in prod; an unscoped run still scans every member row.
- `evaluateMemberRow` mirrors the handler's pre-filters (soft delete, `shouldSkipSync`, sfid, blank email, `collaboration_name__c`). Rows with a live or tombstoned member mapping are skipped.
- **Causes** (`cause_*` summary fields): `deleted_committee` (tombstoned committee mapping), `committee_unmapped` and `duplicate_contact` (another row on the same committee with the same contact, or the same `contactemail__c` after trim + lowercase, is mapped, or comes first by sfid; a mapped row counts even when it is itself skipped, e.g. `v2_authored`; committee-service allows one member per email per committee and rejects a second create with a 409, and one person can have two v1 contacts with the same email) are reported only. For mapped committees the current v2 base/settings are read once (`committee_not_in_v2` on NotFound; `settings_read_error` on any other read failure, which also counts in `errors`; both are report-only); when `enable_voting || business_email_required`, `org_missing` (no `account__c`), `org_lookup_failed` (`lookupV1Org` returned `errV1OrgUnresolved`), `org_not_b2b_no_domain` (no domain that `parseWebsiteURL` accepts, matching the live mapper, and not a live `salesforce_b2b-Account` member org); everything else is `not_blocked`. A database error from `lookupV1Org` or the B2B check is `org_lookup_error`: counted in `errors` and never emitted, because with the settings relaxed the member could be created without an org it has.
- **Live run without `--relax-committee-settings`**: re-emits only `not_blocked` members; committees with blocked members are counted in `committees_skipped_blocked`.
- **With `--relax-committee-settings`**, per committee, one at a time:
  1. `relaxCommitteeSettings` records the current v2 values and the v1 values in a hold at `backfill.member_settings.committee.<uid>` (`Create`; a restored hold from an earlier run is replaced, an unrestored one is never overwritten), then turns off each setting that is on via `relaxCommitteeSetting` (see item 3 for its hold checks): fresh read, `IfMatch`, service principal, v1→v2 pending marker first (deleted on failure), retried on `ConflictError`. The base write copies every writable field (`committeeBaseUpdateFromCurrent`; the base update is a full replace and only an absent charter is preserved). The settings write omits writers/auditors/webhook.
  2. Members are re-emitted (`reEmitCommitteeMemberV1Object` re-checks the row, that the committee still maps to the same UID, and the member mapping) and settle-polled.
  3. A deferred `restoreCommitteeSettings` (detached context, 1m timeout) writes the originals back, re-reads to confirm, and marks the hold `restored`. The restore always writes (`restoreCommitteeSetting`), even when v2 already shows the original value: a relax request that was cancelled client-side may still commit later with its old ETag, and the forced write advances the revision so that late write fails. A restore failure keeps the hold active and stops the run (`restore_failures`). Each hold records the lease `owner` of the run that wrote it, and a run's own deferred restore only restores a hold it owns (`errHoldOwnedByAnotherRun` is logged and left alone): a run that stalled past the lease timeout may resume after a new owner restored its hold and relaxed the committee again. Resume, done by the current lease owner, restores any run's hold. Every restore write, including conflict retries, re-reads the hold after its settings read and stops with `errHoldOwnedByAnotherRun` if the hold's revision changed since the restore read it (`holdRevisionGuard`), so a stalled run whose hold was restored and replaced by a new owner cannot turn the setting back on during that owner's import. Relax writes (`relaxCommitteeSetting`) check after every settings read (`writeCommitteeSetting`'s guard) that the hold is still this run's and not restored (`errHoldNoLongerActive`), and check again after a successful write, writing the original value back if the hold was restored meanwhile (guarded by the restored hold's revision); so a run that wakes from a stall after the new owner restored its hold cannot leave a setting off with nothing to restore it. A newer run's active hold is left as it is.
- **Live guards** (`committeeSettingHeld(ctx, uid, field)`): per field, active while a hold is `captured`/`relaxed`, or `restored` less than `settingsHoldGrace` (10m) ago, and only for the hold's `relaxed_fields`; unknown states or a hold without recorded fields hold both, and read errors are transient (redelivered). While `business_email_required` is held, `updateCommitteeSettingsFromV1` treats the v1 flag as absent and `processCommitteeSettingsIndexingEvent` omits `BusinessEmailRequired` from the v1 PATCH; `members_can_view_social_listening` keeps syncing both ways. While `enable_voting` is held, `updateCommittee` keeps v2's `EnableVoting` and `syncCommitteeUpdateToV1` drops it from the PATCH; other base fields keep syncing. Both v2→v1 guards run after the marker consume so echoes still clear their markers. The settings guards check the hold after `fetchCommitteeSettings` (and `updateCommittee` after `fetchCommitteeBase`): the backfill writes its hold before relaxing, so a read that saw a relaxed value also sees the hold, and a read from before the relax carries an ETag the relax invalidated. For a committee that has ever had a hold (`committeeHasSettingsHold`; restored holds are kept), `syncCommitteeUpdateToV1` ignores the event snapshot's `enable_voting` and sends the current v2 value (`v1EnableVotingForCommittee`), so an "off" event delivered after the grace window and marker have expired cannot reach v1. While a committee is held, the member mappers (`memberOrgLookupRetry`) return a transient v1 org lookup failure (anything but `errV1OrgUnresolved`) as retryable instead of creating the member without an org, since the relaxed committee would accept it and the backfill would never revisit it. A v1 edit to a held field during the hold is not applied to v2; the post-run check reports it as a v1 mismatch for manual reconciliation. A guard that finds a `captured`/`relaxed` hold older than `settingsHoldStaleAfter` (1h) logs a warning naming the committee, since such a hold means a run was interrupted or its restore keeps failing.
- **Run lease** (`backfill_committee_members_lock.go`): a live run takes `backfill.member_settings.lock` (`Create`, JSON owner + heartbeat) before it lists or resumes any hold, refreshes it every 30s with a revision check, and on exit expires it (zero heartbeat, revision-checked `Update`; the store has no conditional delete) if it still owns it, so the next run takes it over at once. A second live run fails while the lock's heartbeat is under 3m old and takes over a staler one. If the heartbeat finds another owner, or cannot refresh for `memberBackfillLockGiveUp` (a third of the stale window, 1m, measured from the heartbeat time last written; each refresh is bounded by 15s), the run's context is cancelled; the committee in progress is still restored. Give-up + one heartbeat + one refresh + `committeeRestoreTimeout` stays under the 3m takeover threshold (`TestMemberBackfillLockTimingLeavesRoomForRestore`), so the lease, not only the hold owner/revision guards, keeps two runs apart. Dry runs take no lock; a dry run that finds a fresh lock logs a warning, because it reads v2 as it is and the committee a live run has relaxed right now classifies its blocked members as `not_blocked`.
- **Stuck hold** (`--abandon-hold <uid,...>`, `backfill_committee_members_abandon.go`): a hold whose restore keeps failing (for example a v2 4xx on the base write, or v2 still differing after the restore) keeps the live sync of its fields off and makes every live run stop after resume. The run's error names the committee UIDs. After an operator sets the committee's v2 settings by hand, `--backfill-committee-members --abandon-hold <uid>` takes the run lease (losing it stops the batch before its next write, since a run that took over may have replaced a hold) and marks each listed unrestored hold `restored` with `restore_note: abandoned`, without writing v2; with `--dry-run` it logs each hold's recorded values next to the current v2 values and writes nothing. Unless `--force` is passed, it refuses a hold (dry run included, so the dry run fails when the live run would) while the committee's v2 settings cannot be read or a relaxed field's v2 value differs from the hold's original (`checkAbandonedHoldV2`; a hold without recorded fields compares both): once the grace ends, the next v2 settings event would send the still-relaxed "off" value to v1. The other member-backfill flags (`--relax-committee-settings`, `--committee`, `--exclude-project`, `--settle-timeout`, `--limit`, `--emit-rate`) are rejected with `--abandon-hold`, since it would ignore them. An already restored hold is left alone. The hold keeps guarding for `settingsHoldGrace` after that, like any restore. It does nothing else in that run.
- **Termination**: SIGTERM cancels the run context and the deferred restore runs on a detached context bounded by `committeeRestoreTimeout` (1m), so the Job sets `terminationGracePeriodSeconds: 120`. A run that stops early (SIGTERM, lost lease, restore or scan failure) still logs its summary with `interrupted=true`, `interrupted_reason` and `verify_skipped` (restored or relaxed committees left unverified). Verification never starts on a cancelled context, and `verifyCommitteeSettingsHolds` stops at a cancellation instead of counting the cut-short read as a mismatch; classification also stops at a cancellation (`classifyMemberCommittees`) without counting the cut-short read in `errors`, so a dry run cancelled there returns the cancellation and logs `interrupted=true` instead of "dry run found N errors". Only a normal Job delete leaves time for the restore; a forced pod delete (`--grace-period=0 --force`) behaves like a kill.
- **Resume and verify**: every live run first restores any non-`restored` hold, before it scans and classifies members (a committee still relaxed by an interrupted run would otherwise classify its members as `not_blocked`), each on a detached context bounded by `committeeRestoreTimeout` so a SIGTERM or lost lease cannot cut it short; once the run is cancelled it starts no further restores and leaves the remaining holds for the next run. It tries every hold, then refuses to start new committees if any failed (`errCommitteeRestoreFailed`). A hold whose committee no longer exists in v2 (base NotFound) is marked `restored` with `restore_note: committee_deleted`, so it cannot block later runs, and is skipped by verification; the dry run only reports them (`holds_pending`). Resumed holds are verified right after the resume loop, before any committee is processed, because relaxing the same committee again replaces its hold with one that records the current v1 values and would hide a v1 edit made while the earlier hold was held. At the end, every committee this run relaxed is verified against its own hold; resumed holds are not verified twice. Verification compares v2 and v1 (`fetchV1CommitteeData`) with the hold; v1 is compared with its own recorded values, so pre-existing drift is not reported.
- **Mapping store**: like every one-shot it uses the mode-configured store opened by `openOneShotMappingStore` (no `schema.Apply`; it fails if `v1_mappings` is missing), because it waits for the deployment's member mappings and writes the holds the deployment's guards read. Mappings are enumerated with `listMappingsWithPrefix` (`mapping_store_list.go`): `pgMappingStore.ListPrefix` in postgres mode (dev and prod), the `KV_v1-mappings` stream otherwise. `ListPrefix` queries the key range `[prefix, prefixUpperBound(prefix))` compared with `COLLATE "C"`, which matches prefixes under any database collation but cannot use the primary-key index, so each listing scans the table; a run lists three key families, which is accepted for a one-shot. A dry run writes nothing to the store (`TestBackfillCommitteeMembersDryRunWritesNothing`); in dual mode reads come from the authoritative KV bucket. The Job's `V1_MAPPINGS_STORE_MODE` and `V1_MAPPINGS_PG*` env must match the deployment's.
- **Constraints**: the deployment must run the guard release before any live run. Run during a freeze on committee edits; see the manifest header for the full procedure.
- **Flags**: `--relax-committee-settings`, `--committee` (SFIDs or UIDs), `--exclude-project` (project SFIDs), `--abandon-hold` (committee UIDs; see Stuck hold; `--force` overrides its v2 check), `--settle-timeout` (default 3m), plus `--dry-run`, `--emit-rate`, `--limit` (unlimited unless passed). `--committee` and `--exclude-project` SFIDs may be 15 or 18 characters; both sides are compared in 18-char form (`sfutil.Normalize18`). A filter value that matches no committee with unmapped members is logged as a warning. A committee's project is read from its own v1 row (`platform-collaboration__c` `project_name__c`, `resolveMemberCommitteeProjects`, only for committees `--committee` keeps), not from a member row; while `--exclude-project` is set, a committee whose project cannot be read is left out, and a read error counts in `errors`. The project is also recorded in the hold's `project_sfid`, so it is read on every run; without `--exclude-project` a read error is only logged as a warning and the member row's project is recorded instead. `--limit` counts committees that have members to re-emit (`memberCommitteeEmits`); a committee with only blocked members and no `--relax-committee-settings` neither uses it up nor counts in `skipped_limit`, and the dry run reports the `skipped_limit` a live run with the same args would.
- **Exit status**: non-zero on `errors`, `unsettled` members, a restore failure, `verify_mismatches` or an interrupted run.
- **Manifest**: `manifests/backfill-committee-members-job.yaml`, shipped with `--dry-run`.

### `--reconcile-committee-member-voting [--dry-run]` (`reconcile_committee_member_voting.go`)

Reconciles committee member voting status between v2 (Self Serve) and v1 (lfx-self-serve#4079). Vote eligibility is decided from the v1 roster: itx-service-voting's default filter is "Voting Rep" only. So a member whose v1 status drifted from the Self Serve roster can be invited to, or left out of, votes. **v2 wins.**

- **Sources:** two `ScanSubjectData` KV scans and three mapping listings, each KV scan with `cfg.NATSFetchMaxWait`:
  - `KV_committee-members` (`$KV.committee-members.*`, skipping `lookup/` keys);
  - the configured mapping store (`listMappingsWithPrefix`) for `committee_member.uid.*` (reverse), `committee_member.record_sfid.*` (companion) and `committee_member.sfid.*` (forward);
  - `KV_v1-objects` (`$KV.v1-objects.platform-community__c.*`, soft-deleted rows excluded).
- **Join:** member UID → reverse mapping → `collaboration_name__c + ":" + contact_name__c`. Legacy reverse mappings that store the record SFID join on the record key instead. More than one live v1 record for the same committee + contact is counted as `ambiguous_v1_record` and skipped, on both join paths, because the PATCH takes the contact SFID and cannot target one of the duplicates. A member whose `committee_member.record_sfid.<uid>` companion names a different record than the one the join resolved (e.g. the v1 row was recreated) is counted as `companion_mismatch`, logged with both record SFIDs, and skipped: claiming the joined record's forward key would split it from the companion, so a later v2 delete would tombstone the wrong key. These members need a manual mapping repair.
- **Classifier** (`classifyVotingReconcile`): an empty v2 status matches a v1 `""`, `"None"` or `"Observer"`; any other v1 value is a mismatch with target `"Observer"`. A non-empty v2 status must equal v1 (case-insensitive), otherwise the target is the v2 status.
- **Live run:** each mismatch is paced by `--emit-rate` (default 2/s). Each member's mapping backfill, re-reads and PATCH share one `reconcileMemberTimeout` (2m) context, so a hung gateway call counts as `errored` and the run moves on.
  - Only the v2 member that owns the v1 record is PATCHed. Before the PATCH, the live record-keyed forward mapping `committee_member.sfid.<recordSFID>` must name this member: `committeeUID:memberUID`, or the legacy bare `memberUID` that `handleCommitteeMemberUpdate` still accepts (left as is, never upgraded here). A key owned by another member or tombstoned counts as `mapping_conflicts`, an absent key counts as `no_mapping`, and nothing is written. If the mapping backfill could not claim the forward key, the PATCH is skipped as well. Otherwise a member with no voting status that joins to another member's record would set that member's `"Voting Rep"` to `"Observer"`.
  - Before writing, the live v2 member (`fetchCommitteeMember`) and v1 record (`getV1ObjectData`) are re-read. If they now agree, the write is skipped and counted as `skipped_now_equal`.
  - Otherwise v1 gets `PATCH {VotingStatus: target}` on the contact-SFID path. The WAL echo is dropped by `shouldSkipSync`.
- **Mapping backfill (live run only):** a member is selected (`mappings_missing`) when its `committee_member.record_sfid.<uid>` companion is missing, or when the companion is present but the record-keyed forward mapping `committee_member.sfid.<recordSFID>` is absent (a partial write). A tombstoned forward key is left alone.
  - The live reverse mapping is re-read first. If it was removed or changed since the scan (e.g. the member was deleted in v2), nothing is written and the member counts as `no_mapping`.
  - The forward mapping (`committeeUID:memberUID`) is written first, then the companion if missing. Writes use `mappingStore.Create`, so an existing key is never overwritten. An existing forward key that already names this member (including the legacy bare `memberUID`) counts as claimed; any other value counts as `mapping_conflicts`. Create on the forward key is the ownership claim: if it conflicts or fails, no companion is written, so a later v2 delete cannot tombstone another member's forward mapping. A failed companion write is retried by the next run. A conflicting or failed forward write also skips that member's voting PATCH.
  - A pre-#4079 contact-SFID forward key is left in place.
- **Exit status:** the Job exits 1 when `errored > 0` (dry or live run), even though per-member failures do not stop the run. An undecodable `platform-community__c` value counts in both `v1_objects_undecodable` and `errored` and logs its record SFID, because the member it belongs to would otherwise be reported as `no_v1_record` without being checked.
- **Dry-run:** reports every mismatch and missing mapping, logging member UID, record SFID, both statuses and the target. It writes nothing.
- **Summary log fields** (`reconcileCommitteeMemberVotingResult.logFields()`): `dry_run`, `inspected`, `no_mapping`, `poisoned_mapping`, `no_v1_record`, `ambiguous_v1_record`, `companion_mismatch`, `v1_objects_undecodable`, `matched`, `mismatched`, `patched`, `skipped_now_equal`, `mappings_missing`, `mappings_backfilled` (mapping keys created), `mapping_conflicts`, `errored`.
- **Manifest:** `manifests/reconcile-committee-member-voting-job.yaml`, shipped with `--dry-run`. It sets `LFX_API_GW` explicitly, because the default is the dev gateway. The job loads the full config and the JWT, Goa and v1 API clients, but skips the v1 platform database and Auth0 Management clients (`main.go`), so the manifest carries no `V1_DB_*` credentials. Expected sequence: dry run, live run, then a second dry run that should report `mismatched=0`.

### `--repair-committee-member-deletes [--records ...] [--dry-run]` (`repair_committee_member_deletes.go`) — lfx-self-serve-ops#2153

Repairs v1 members left live by the pre-#2153 delete path (record SFID sent as the DELETE path id, 404 swallowed, mappings tombstoned).

- **Candidates:** `ScanSubjectData` on `$KV.v1-objects.platform-community__c.*` (soft-deleted rows skipped) plus `listMappingsWithPrefix("committee_member.sfid.")`; a candidate is a live row whose forward mapping is tombstoned. `shared_contact` marks a candidate whose project + committee + contact (18-char normalized) matches any other live row, mapped or not (including another candidate), because v1 DELETE removes all of them. Undecodable rows count only in `undecodable`.
- **Every run** logs each candidate (record, project, committee, contact SFIDs, `lastmodifieddate`, `shared_contact`, `listed`; no email, which is PII). The tombstones erased the v2 member UID, so intent cannot be proven automatically.
- **Live run** requires `--records <sfid,...>` (operator-confirmed in v2). Per listed record, paced by `--emit-rate`: refuse if not a scan-time candidate or `shared_contact`; re-read the record (absent → `already_absent`), re-check the forward mapping is still tombstoned and the project/committee/contact unchanged (the shared-contact check was computed for them), validate project/committee/contact (`v1MemberRecordDeleteContact`); write the `v2_to_v1` delete marker keyed by record SFID; `deleteV1CommitteeMember` by contact. A 404 is `already_absent` only when the re-read record is explicitly deleted; a still-live or missing record is an error and the marker is removed. Each record is bounded by `repairMemberTimeout` (2m; `v1HTTPClient` has no timeout); a timed-out record is an error and keeps its marker, since the DELETE outcome is unknown, and the run moves on.
- **Exit status:** 1 on `errors`, `skipped_not_candidate`, `skipped_shared_contact` or `skipped_invalid`. A record that disappeared from `v1-objects` (not explicitly deleted) since the scan is `skipped_not_candidate`; an explicitly deleted one is `already_absent`.
- **Concurrency:** single instance only. The re-checks are not atomic with the DELETE and there is no lease; safety rests on the operator confirming each record in v2.
- **Summary log fields:** `dry_run`, `scanned`, `soft_deleted`, `undecodable`, `candidates`, `listed`, `deleted`, `already_absent`, `skipped_not_candidate`, `skipped_shared_contact`, `skipped_invalid`, `errors`.
- **Clients:** full config, JWT, Goa and v1 API clients; skips the v1 platform database and Auth0 Management clients (`main.go`), like `--reconcile-committee-member-voting`.
- **Manifest:** `manifests/repair-committee-member-deletes-job.yaml`, shipped with `--dry-run`; sets `LFX_API_GW` explicitly.

### `--tombstone-v1-objects --tombstone-input <jsonl> [--tombstone-plan <log>] [--require-audit-delete] [--dry-run]` (`tombstone_v1_objects.go`) — lfx-self-serve-ops#2100

Marks stale `platform-community__c` keys in `v1-objects` as deleted. In prod, 777 `platform.community__c` rows were hard-deleted in v1 (774 before WAL delete handling reached the table, 3 from a WAL UPDATE/DELETE race) but their KV values are still live, so `--backfill-committee-members` counts them as candidates and would recreate removed members. The job writes the marker `handleWALDelete` writes, after which `evaluateMemberRow` and `handleKVPut` treat each key as soft-deleted.

- **Why the guards:** the deployment's KV consumer runs `handleCommitteeMemberDelete` for every value with `_sdc_deleted_at`. With no `committee_member.sfid.<sfid>` mapping that is a logged no-op ("mapping not found, nothing to delete"); with a live mapping it **deletes the v2 member** (no undo). A marker on a row that still exists in v1 hides it from WAL upserts and Meltano for good.
- **Input:** JSONL `{"sfid", "deleted_at"}` (optional `"key"`; a key or sfid naming another table is `wrong_prefix`). Duplicates, unknown fields, an unparseable time or an id that is neither a UUID nor a Salesforce ID reject the whole input before anything connects. `--tombstone-prefix` accepts only `platform-community__c`.
- **Marker:** `_sdc_deleted_at` and `_sdc_extracted_at` = the input `deleted_at` in UTC RFC 3339 with `Z` (fraction kept); `_sdc_received_at` = now (`time.RFC3339`). Every other field is kept. Encoding follows `USE_MSGPACK`, as in `handleWALDelete` (a MessagePack value becomes JSON when it is false). JSON is decoded with `UseNumber`, so JSON output keeps each number's text. For MessagePack, `json.Number` becomes `int64`, `uint64` or `float64` only when that keeps its value (integral decimal/exponent forms such as `9007199254740993.0` become integers); a number none of them holds exactly is an `encode_error`, which the dry run already reports, so the plan never lists it as `would_write`.
- **Per key, in order:** point `v1KV.Get` (no stream scan) → `missing` / `empty_value` / `undecodable` → `sfid_mismatch`, `already_deleted` (non-empty `_sdc_deleted_at`), `already_soft_deleted` (`isdeleted`); a null or empty `_sdc_deleted_at` is counted (`sdc_key_null`), not skipped → live only: `plan_changed` (revision or canonical hash differs from the plan) → `has_mapping` (any `committee_member.sfid.<sfid>` row, live or tombstoned; 15/18-char forms for Salesforce ids) → v1 check in one `READ ONLY` transaction: not primary or query error `v1_check_error`, row in `platform.community__c` `v1_row_exists`, and with `--require-audit-delete` (default true) no `platform.committee_audit_log` `COMMITTEEMEMBER` `DELETE` row for the record `audit_missing`, none within 1s `audit_mismatch` → dry run: `would_write` → live: `not_planned` unless the plan listed `would_write`, rate limit (`--emit-rate`), then, immediately before the write, member-backfill lease re-check and `has_mapping` re-check (narrows but cannot close the window against a member create already in flight, whose mapping write does not change the key's revision), revision-checked `v1KV.Update` (never `Put` or `Create`; a mismatch is `revision_race`, no retry). `--limit N` (unlimited unless passed) stops after N writes (`skipped_limit`).
- **Plan:** a dry run logs one `tombstone plan header` (`dry_run`, `prefix`, `input_sha256`, `entries`, `require_audit_delete`, `use_msgpack`) and one `tombstone plan entry` per key (`sfid`, `action`, `revision`, `raw_sha256`, `canonical_sha256` = sha256 of the decoded map as sorted JSON, encoding-independent, `encoding`, `mapping`, `v1_row`, `deleted_at`, `audit_delete_at`, `require_audit_delete`, the old `_sdc_extracted_at`/`_sdc_received_at`). Never the value or the email. The saved Job log is the live run's `--tombstone-plan`; other log lines and `kubectl logs --prefix` prefixes are ignored. A live run refuses to start (exit 2, nothing written) on `plan_audit_mismatch` (its `--require-audit-delete` differs from the header or any entry; operator decision, kept as a switch for dev synthetic keys only), a different input hash or prefix, a missing/duplicate/incomplete entry set or a non-dry-run header, and refuses after config load if `USE_MSGPACK` differs from the plan's.
- **Lease:** a live run refuses to start, and stops before the next write, while `backfill.member_settings.lock` has a heartbeat younger than `memberBackfillLockStale` (3m) or cannot be read; a dry run only warns.
- **v1 database:** `LoadTombstoneConfig` adds `DATABASE_URL`/`V1_DB_*` and `USE_MSGPACK` to the minimal config; no JWT, Goa, v1 API or Auth0 clients. The job checks `pg_is_in_recovery()` at start and fails on a replica. It writes nothing to the mapping store, v1 or v2.
- **Exit status:** 1 on `errors` (`get_error`, `mapping_check_error`, `v1_check_error`, `encode_error`, `write_error`), on `unexpected_skips` (a live outcome other than the plan's action, e.g. a `has_mapping`, `v1_row_exists`, `plan_changed`, `revision_race` or `not_planned` the plan did not show), or an interrupted run (SIGTERM stops between keys; one write per key).
- **Summary log fields** (`tombstoneV1ObjectsResult.logFields()`): `dry_run`, `input`, one count per action (`written`, `would_write`, and every skip reason above), `sdc_key_null`, `errors`, `unexpected_skips`, `interrupted`, `elapsed`.
- **Manifest:** `manifests/tombstone-v1-objects-job.yaml`, shipped with `--dry-run`; input and plan from the `tombstone-v1-objects-input` ConfigMap. Never set `--require-audit-delete=false` in prod.

### `--sync-user <username> [--dry-run]` (`backfill_email_profile.go`)

Performs a full sync (profile + alternate emails) for a single user identified by their Auth0 username. Useful for debugging or targeted re-sync without a full backfill run.

- **Alternate emails** (`reconcileAlternateEmailIdentities`, lfx-self-serve-ops#1935): the helper-managed Auth0 email identities are made equal to the user's active, verified, non-primary v1 addresses.
  - **Unlink first:** `collectWithdrawnEmailAddresses` reads every `alternate_email__c` row of the user, soft-deleted included (`dbGetAlternateEmailsForUserIncludingDeleted`). For every known withdrawn address (soft-deleted, inactive or `.old`-renamed with the suffix stripped), it checks primary-verified live ownership before selecting it for unlink. The primary rows are fetched once per collection with any withdrawal candidate, even if the initial read shows no active owner. Any active row, whatever its verified or primary state, protects the address. A replica/read failure fails that collection rather than reporting cleanup success. The same primary-source rollout requirement as the live handler applies, including dry runs. Each selected address with a linked `email`-connection identity is unlinked.
  - **Ownership rule:** only addresses v1 recorded for this user are ever unlinked. Identities from other providers, addresses v1 never recorded (for example ones linked in v2 before lfx-v1-sync-helper#254 writes them back to v1), and addresses held by active unverified or primary rows are left alone.
  - **Then link:** the candidate collection, sole/ambiguous de-facto primary gate (LFXV2-2662) and link loop are unchanged. The unlink phase runs before the gate, so an ambiguous-primary user still loses withdrawn identities and then fails on the gate.
  - **Fresh classification and identity state:** trim addresses in both the withdrawn-row and separately fetched link-candidate reads, including whitespace-padded `.OLD` suffixes. After a successful unlink, remove that identity from the cached snapshot before collecting live link candidates. A same-user Auth0 search hit is revalidated with a user-ID read before skipping a link, since search can retain a just-unlinked identity; read failures propagate. Failed unlinks and dry runs leave the snapshot unchanged.
  - **Errors:** an unlink, withdrawn-row read, candidate read or gate failure is logged and joined into the user's error; the other phases still run where they can.
  - **Dry run:** logs `[dry-run] would unlink withdrawn alternate email` per withdrawn linked identity, next to the existing link lines, and writes nothing.

- **Dry run** (also for `--sync-users-file`): alternate emails are previewed by `previewEmailLink`, which makes only Management API reads. It runs the live eligibility and idempotency checks, then, in place of `Create`, looks up an existing `email|` user with the same adoption gate (`findExistingEmailUser`). Each address logs its `action`: `skip`, `already_linked`, `create_and_link`, `adopt_and_link` or `verify_adopt_and_link`. A predicted `errLinkedEmailUnverified` or `errEmailUserNotAdoptable` is logged as the live run logs it and counts the user as failed, like a live run. The preview assumes `Create` returns 409 exactly when an `email|` user exists, and cannot predict the `Link` response (`stage=after_link`).


> **The username is not the part after `auth0|`.** An Auth0 `user_id` of the form `auth0|<suffix>` is minted by the LDAP REST Proxy (the custom component fronting LDAP and Drupal for Auth0), which sanitizes the LDAP uid so the resulting identifier is within Auth0's spec. For uids that need no sanitizing the suffix happens to equal the username, which makes the two look interchangeable — but any uid that did need sanitizing (for example one containing a space, or a UTF-8 symbol, which may be present from historical, less-conservative signup requirements) is replaced by an opaque hash. Deriving a username by stripping the `auth0|` prefix has never been safe.
>
> When a username must be recovered from Auth0 logs, read the `user_name` field, which carries the real uid.

### `--sync-users-file <path> [--dry-run]` (`backfill_email_profile.go`)

Runs `syncSingleUser` for each username listed in a newline-delimited file (blank lines and `#`-prefixed lines are ignored), reusing the same authenticated clients for the whole batch. Paced by the shared `auth0RateLimiter` (see `--auth0-rate`). A per-user failure is logged and counted but does not abort the batch.

- **Summary log fields**: `processed`, `succeeded`, `failed`.
- **Unlinks:** each user gets the same alternate email reconcile as `--sync-user`, including the unlink of withdrawn v1-known identities. After the lfx-self-serve-ops#1935 fix is deployed, a run over users with withdrawn rows removes identities left by earlier `.old` withdrawals; run it with `--dry-run` first and review the `would unlink` lines.
- **LFXV2-1507**: this is the targeted-cohort replacement for the retired Auth0-cursor-driven "all users" backfills (`--backfill-alternate-emails` / `--backfill-profiles`, removed). Those walked the *entire* Auth0 population via a persisted `updated_at` cursor in `v1-mappings`; `--sync-users-file` instead takes an explicit username list (e.g. a wave or chunk of affected users identified ad hoc), which is both faster (skips users with nothing to sync) and avoids depending on a v1-mappings cursor across the ongoing KV→Postgres migration (LFXV2-2985). There is intentionally no equivalent full-population walk anymore — operators are expected to build the username list themselves (e.g. from a query against the affected population) and drive it through this flag.

### `--migrate-meeting-email-file <path> [--dry-run]` (`migrate_meeting_email.go`) — lfx-self-serve-ops#2368

One-time copy of each listed user's v1 meeting-invitation e-mail preference into the Auth0 profile as `user_metadata.meeting_email` (a lower-cased bare address). The v2 store of the preference (#2128) lives on the Auth0 user. The auth-service user replica (#2278, lfx-v2-auth-service#132) publishes no events for a user its backfill loads for the first time (`--silent`, the backfill default), so values written before then are absorbed. Once the replica holds a user, a write by this migration is an Auth0 update that adds `meeting_email`: the replica emits `meeting_email_changed`, the #2073 consumer writes v1, and ITX re-registers that user's registrants on every future meeting.

- **Ordering:** in each environment, finish every live run, re-runs included, **before** the #2278 replica (its backfill or its stream consumer) is enabled there; each user written after that emits an event. Dry run first; operations stakeholders review the actionable skip logs; then the live run.
- **Input:** the operator builds the username list (no full-population walk, as for `--sync-users-file`). Parsed by `readUsernames`, paced by `auth0RateLimiter` (`--auth0-rate`), each user bounded by `syncUserTimeout`. Writes go straight to the Auth0 Management API.
- **Per user** (`migrateMeetingEmailForUser`):
  1. Resolve the v1 user with the strict `resolveUniqueUserSFIDByUsernameFn`: none → `v1_user_not_found`, two live users → `v1_user_ambiguous`.
  2. Read the newest `platform.user_email_preference` row of type meeting (`dbGetMeetingEmailPreference`, the selection of `dbGetMeetingEmailForUser` plus `ae.active__c`/`ae.isdeleted`). No row or a blank address → `no_meeting_preference`. Soft-deleted, `active__c` not true, or a `.old` address → `inactive_in_v1`. Neither reads Auth0.
  3. Read the Auth0 user (`mapUsernameToAuthSub` of the stored `merged_user.username__c`, read by SFID, since step 1 ignores case and the Auth0 ID does not; a blank stored username keeps the listed one, as in the skills sync). 404 → `auth0_user_not_found`; any other error, including a failed username read, fails the user.
  4. The address must be a verified address of the account (`verifiedAuth0Emails`, mirroring the replica's `snapshot.verifiedEmails`): the top-level `email` when `email_verified`, plus `profileData.email` of each `email`-connection identity whose `profileData.email_verified` is true, trimmed and compared case-insensitively. Otherwise `unverified_in_auth0`.
  5. An existing `meeting_email` equal to it (case-insensitive) → `already_set`. Absent or empty → written (`would_write` on a dry run). Any other value, or a non-string, → `differs_in_auth0`, left untouched. This check uses the read of step 3: the Management API has no conditional user update, so a `meeting_email` the user sets between that read and the write is replaced.
  6. The write is `auth0Users.Update` with `UserMetadata` holding only `meeting_email` (Auth0 merges it at the top level). Blocked accounts are written too and counted in `written_blocked`.
- **Reporting:** no report flag or pod-local file. Each actionable skip (`unverified_in_auth0`, `differs_in_auth0`, `v1_user_not_found`, `v1_user_ambiguous`, `auth0_user_not_found`) gets one structured log line with `username`, `auth0_user_id`, `outcome`, `v1_meeting_email` and `auth0_meeting_email` (empty when unavailable). Dry runs log the same skip fields; `reported` counts these lines. `would_write` and `written` lines carry `v1_meeting_email` (the lower-cased value written) so the dry-run review shows the planned value; they are not counted in `reported`.
- **Personal data:** actionable skip addresses intentionally enter centralized logs. Restrict log access and handle exports under the environment's personal-data policy. Auth0 update errors retain only their HTTP status, not uncontrolled API response text.
- **Failures:** a database or Auth0 error (including a 429) counts as `failed` and the batch continues; failures are logged separately from actionable skips. The run exits 1 when any user failed. Every outcome is idempotent, so re-run the same list; written users come back as `already_set`.
- **Summary log fields** (`meetingEmailMigrationResult.logFields()`): `processed`, one count per outcome (`written`, `would_write`, `already_set`, `no_meeting_preference`, `inactive_in_v1`, `unverified_in_auth0`, `differs_in_auth0`, `v1_user_not_found`, `v1_user_ambiguous`, `auth0_user_not_found`), `written_blocked`, `would_write_blocked`, `reported`, `failed`.
- **Clients:** full config (v1 platform database and Auth0 Management client), like `--sync-users-file`. The generic `manifests/migrate-meeting-email-job.yaml` uses a ConfigMap username list, existing Secret references, full startup configuration and `--dry-run` by default. Adapt per environment and pin the image before applying; verify the namespace's NetworkPolicy, ResourceQuota and LimitRange (not provisioned by this Job). A completed Job must be deleted before rerunning.
- Self-contained in one file; delete it once every environment has run it.

### `--sync-committee <committee_uid> [--dry-run]` (`sync_committee.go`)

Performs a targeted v2→v1 sync for a single committee identified by its v2 UID, reusing the same durable `syncCommitteeCreateToV1` → `createOrRecoverCommittee` path the live `lfx.committee.created` indexer event uses. No-ops if the committee already has a non-tombstoned `committee.uid.<uid>` mapping. Useful for repairing a committee that has no v1 mapping in either direction at all — most commonly one created before the durable create/retry path existed, whose one-shot sync attempt was missed with nothing ever revisiting it (`--backfill-committees` only covers the v1-originated half of that same class of gap, by re-emitting from `v1-objects`; a v2-originated orphan has no v1 record to re-emit from, so it needs this flag instead).

- **Dry-run**: fetches and logs the resolved project SFID, name and category without calling the v1 API or writing any mapping.
- Requires full config (committee-service, v1 project-service clients), same init path as `--sync-user`.

### `--sync-committee-members <committee_uid:member_uid,...> [--sync-committee-members-file <path>] [--dry-run]` (`sync_committee_members.go`) — lfx-self-serve-ops#386

One-shot repair that re-runs the v2 → v1 sync for listed committee members whose indexer event was lost, e.g. members whose `created` event was dropped after an org-create 409 used up `MaxDeliver` (no `create_attempt`, no mappings) and mapped members whose `updated` event was dropped the same way. Run it only after the org-resolution fix (#262) is deployed. There is no committee-service route for this: the indexer rejects legacy member messages while the audit is on, so the trigger lives here.

- **Input:** `--sync-committee-members` takes comma-separated `committee_uid:member_uid` pairs; `--sync-committee-members-file` takes one pair per line, or one JSON object per line with string `committee_uid` and `member_uid` keys (other keys are ignored and never logged, so a research JSONL works once it is filtered to the members to sync). `#` lines and blank lines are skipped. Both flags may be combined; pairs are de-duplicated in input order. Both UIDs must be canonical lowercase UUIDs. A pair with an empty side is rejected with its own error, and a leading UTF-8 BOM in the file is ignored. Any bad entry rejects the whole input with exit 2 before configuration or any connection is loaded. A flag that is passed is a request whatever its value (`setFlagsAmong`), so an empty `--sync-committee-members=` (no pairs) or an empty `--sync-committee-members-file=` path exits 2 instead of starting the normal service, with or without `--dry-run`. Mutually exclusive with every other one-shot mode.
- **Per member, sequentially** (each bounded by `committeeEventsProcessingTimeout`). The member's reverse mapping `committee_member.uid.<member_uid>` is read first and picks the path, as the live event branches do. One exception: a reverse mapping that equals the one its recorded `create_attempt` would write, with no `committee_member.record_sfid.<member_uid>` companion, means that create stopped after the reverse mapping (`completeMemberCreate` writes the companion last). That member takes the unmapped path, so a rerun completes the recorded create (`replayed`, `would_replay` in a dry run) instead of PATCHing on the update path, which never writes the companion:
  1. **Unmapped:** the committee mapping `committee.uid.<committee_uid>` is resolved as the `created` event branch does. Missing → skip `committee_not_mapped`; tombstoned → `committee_mapping_tombstoned`; malformed (an empty project or committee SFID, or a value with more than two colon-separated fields, `parseCommitteeMapping`) → `committee_mapping_invalid`, before any write; missing with a recorded committee create attempt → **failed** `committee_create_pending` (the live path would wait; a one-shot run cannot).
  2. The current v2 member is read once (`fetchMemberForCreate`) before any write, on both paths. A 404 → skip `v2_member_not_found`; a member of another committee → failed `committee_mismatch`. This read is the CLI's own guard: the create path records a permanent `create_deleted` fence when its member read 404s, and an operator-supplied pair must not be able to write one.
  3. **Unmapped** → `syncCommitteeMemberCreateToV1`, after read-only checks in its own order that name the skip: a recorded `create_attempt` with a v1 ID completes the mappings without a POST (`replayed`); one without a v1 ID (unresolved POST outcome) or with another scope is **failed**; `create_deleted` fences for the member or committee → skip `member_delete_fenced` / `committee_delete_fenced`; empty email (untrimmed, as the create path reads it) → `missing_email`; a fresh v1 → v2 create claim → `fresh_v1_create_claim`. The create path re-checks every guard itself. `created` is reported only when a live reverse mapping exists afterwards (otherwise skip `create_path_skipped`).
  4. **Mapped** → the `updated` event branch's checks with the current v2 member as event data (`memberCreateDataFromMember` builds, from the member already read, the same snake_case shape the indexer body carries; the PATCH payload and `votingUnset` are equal for both, see `TestCurrentMemberDataMatchesIndexerShape`). Like the live branch it does not need `committee.uid.*`: the committee mapping is used only, when it exists, to check that the reverse mapping names the same v1 committee (`sfidsEqual`; an empty project SFID in the reverse mapping is not checked, the committee SFID always is; a mismatch → failed `committee_mismatch`) and to supply the project SFID when the reverse mapping's is empty (the v1→v2 handler writes one from a v1 record without `project_name__c`), since the PATCH URL needs it. A member that needs a PATCH with no project SFID from either mapping → failed `project_sfid_missing`, before org resolution when a field other than the org differs, and in the dry run instead of `would_update`. A tombstoned reverse mapping → skip `member_mapping_tombstoned`, an unparseable one → `member_mapping_invalid`. A fresh `v1_to_v2` update marker → skip `pending_v1_to_v2_update`; it is only read, never consumed, so the deployment still suppresses that v1 edit's echo. A legacy record-SFID reverse mapping resolves its contact through `resolveCommitteeMemberV1Target` (deleted record → skip `v1_record_deleted`). The CLI does not call `syncCommitteeMemberUpdateToV1` (it consumes the marker and returns nil for a no-op): the `member_update_noop.go` check runs first on every field but the organization; when every other field matches and the member has no organization → `noop`. Otherwise the organization is resolved (only now, since resolution can create an org in v1), the PATCH is skipped (`noop`) if the org is unresolved or already set in v1, the marker is checked again, and the CLI records the write (`recordV1CommitteeMemberWrite`) and PATCHes (`updateV1CommitteeMember`) → `updated`.
- **Org fallback:** every member runs under `withFinalCommitteeEventDelivery` (a one-shot run has no redelivery) narrowed by `withConflictOnlyOrgFallback`. Only an unresolved org create conflict (`errV1OrgCreateConflict`), which a re-run would not resolve, syncs the member without `OrganizationID` and logs the existing final-delivery WARN from `resolveOrgIDOrFallback`; the member line carries `without_org=true` and the summary counts it in `without_org`. Set the account in v1 by hand from that WARN. An update without `OrganizationID` leaves the v1 member's account untouched. Any other org error (failed create, search error, the org-resolution deadline) fails the member with reason `org_resolution_failed` before any member write, so it can be re-run.
- **`--dry-run`:** the mapping store is wrapped read-only (`readOnlyMappingStore`, every write returns `errDryRunWrite`), no v1 API call is made and organizations are not resolved, since resolution can create an org in v1. It reports `would_create`, `would_replay`, `would_update` or `noop` and every skip reason. A mapped member's dry-run no-op check leaves the organization out (`reason=organization_not_compared`), so a live run can still PATCH it; a `would_update` line lists the names (never the values) of the differing fields in `differing_fields` when the v1 record could be compared. `would_create` runs only the CLI's read-only checks: the create path's later guards (the reverse-mapping re-check after the claim read, the delete fences re-checked after org and user resolution, the `create_attempt` create) are not simulated, so a live run can still skip or fail. A live run pushes the current v2 state, which can revert a v1 edit that has not synced to v2 yet; review the dry-run output before the live run.
- **Output:** one log line per member (`committee_uid`, `member_uid`, `dry_run`, `result`, `reason`, `without_org`, `differing_fields`, error). The CLI's own fields carry no email or name, but the error text can quote a v1 response body, and the shared paths it calls log their own fields (the org fallback WARN carries the org name and website; `--debug` adds the v1 request payloads, which include the email). Then a summary: `requested`, `duplicates`, `processed`, `created`, `replayed`, `updated`, `noop`, `would_create`, `would_replay`, `would_update`, `skipped` plus `skipped_<reason>` per reason, `failed`, `without_org`, `interrupted`.
- **Exit status:** 1 when any member failed or SIGTERM interrupted the run; skips and `without_org` members do not fail the run. A signal never cancels the member in flight (it runs on `context.WithoutCancel`, bounded by its own timeout, so a create is never left between its `create_attempt` and its POST); the run stops before the next member and reports `interrupted`, also when the signal arrived during the last member. Failures are what the live consumer would retry or send to manual reconciliation (store or v2 read errors, `errCommitteeCreatePending`, `errCommitteeCreateManual`, `org_resolution_failed`, a v1 API error).
- **Idempotent:** a member it created is mapped on the next run and goes through the update path; once `v1-objects` has replicated the write, a second run only reports `noop` and skips. Within `v1MemberWriteFreshness` of a PATCH, or before the WAL catches up, the no-op check cannot confirm and the member is PATCHed again (harmless).
- **Clients:** full config, like `--sync-committee` (the v1 platform database is needed for org resolution and the email → user SFID lookup), except the Auth0 Management client, which no path of this command uses.

### `--backfill-v1-mappings-to-postgres [--dry-run]` (`backfill_v1_mappings_pg.go`)

One-shot copy of the entire `v1-mappings` NATS KV bucket into the Postgres `v1_mappings` table. First step of the LFXV2-2985 migration off NATS KV; runs before the online dual-write / cutover paths land.

Designed for the prod scale (~5.8 GiB / ~38M subjects). Streaming scan + parallel scanners + `COPY` into a staging table + single DISTINCT ON upsert. Wall-clock is dominated by NATS `next_by_subj` round-trip time and scales roughly with `maxSeq / workers`; measure on a representative snapshot before sizing job timeouts. The `elapsed` field in the summary log records actuals.

- **Config**: uses `LoadMinimalConfig()` (NATS + timeouts only) plus Postgres env: `V1_MAPPINGS_DATABASE_URL` OR the composed set (`V1_MAPPINGS_PGHOST`, `V1_MAPPINGS_PGPORT`, `V1_MAPPINGS_PGUSER`, `V1_MAPPINGS_PGPASSWORD`, `V1_MAPPINGS_PGDATABASE`). Password composition uses `url.UserPassword` to percent-encode special characters and to avoid embedding the CNPG-generated password as a literal substring in the pod spec.
- **Tuning env**: `BACKFILL_V1_MAPPINGS_WORKERS` (default 8, clamped [1, 64]) sets scanner concurrency; `BACKFILL_V1_MAPPINGS_BATCH_SIZE` (default 50000) sets rows-per-COPY-flush. Higher worker counts trade wall-clock for NATS server CPU — the prod incident that motivated this ticket showed the server saturates around 350% CPU with consumer-based enumeration, so leave headroom.
- **Schema**: `internal/schema/schema.sql` is embedded and applied at pool-init time via `schema.Apply` — pods bootstrap the table idempotently under a `pg_advisory_xact_lock` + `SET LOCAL statement_timeout='60s'` guard, mirroring lfx-v2-newsletter-service.
- **KV scan**: `ScanSubjectDataStreamRange` on `KV_v1-mappings` with filter `$KV.v1-mappings.>` and per-op timeout `cfg.NATSFetchMaxWait` (default 120s). The stream's [1, `maxSeq`] sequence space is partitioned into N disjoint half-open ranges; each worker drives an independent `next_by_subj` scan and streams visits through a shared channel to the writer goroutine. LWW is resolved in Postgres, not in-scanner, so no `map[string][]byte` snapshot is ever built in memory.
- **Tombstones**: app-level `!del` sentinel PUTs → written as `tombstoned=true, mapping_value=''`; native NATS DEL/PURGE → carried through as `deleted=true` rows in staging and excluded from the final table via `WHERE NOT deleted` on the DISTINCT ON winner.
- **Postgres load**: staging table `v1_mappings_staging` is `UNLOGGED` (no WAL) and dropped-and-recreated per run. Writer streams batches through `pgx.CopyFrom` (a single wire round-trip per batch instead of per-row parse+plan; typically materially faster than batched INSERTs, but the exact ratio is workload-dependent). After scanners finish, one `INSERT ... SELECT DISTINCT ON (mapping_key) ... FROM staging WHERE NOT deleted ORDER BY mapping_key, seq DESC ON CONFLICT DO UPDATE` resolves LWW into `v1_mappings`.
- **Dry-run**: `--dry-run` skips staging creation, `CopyFrom`, and the final upsert but preserves all scan/classification counters so operators can validate row counts before writing.
- **Summary log fields**: `visits`, `live`, `tombstoned`, `empty`, `native_del`, `staged`, `inserted_rows`, `batches`, `workers`, `max_seq`, `elapsed`, `dry_run`.
- **Idempotency caveat**: on re-runs against an already-populated `v1_mappings`, subjects whose latest KV revision is a native NATS DEL/PURGE will NOT be removed from Postgres (the WHERE NOT deleted filter excludes them from the INSERT but does not issue a DELETE). This is safe for the initial cutover (empty target) and for the pending online mutation path (LFXV2-2985 follow-ups) where the online DELETE handler owns removals.
- **Manifest**: `manifests/backfill-v1-mappings-to-postgres-job.yaml`.

### 4. `cmd/lfx-v1-sync-helper/handlers.go` — suppress unknown-object warnings (optional)

If the new table's records should only be stored in KV for downstream consumption (no v2 API side-effects), add the key prefix (e.g. `"myschema-mytable"`) as an explicit `case` in both `handleKVPut` and `handleResourceDelete` with a debug-level log statement. This prevents spurious "unknown object type" warnings in the logs.

## Contributing Workflow

1. **Code Changes**: Follow language-specific standards
2. **Formatting**: Use `make check` for Go code formatting
3. **Container Builds**: Test with `make docker-build-all`
4. **CI Validation**: Ensure MegaLinter and license checks pass

This documentation focuses specifically on the technical aspects needed for codebase development and modification.
