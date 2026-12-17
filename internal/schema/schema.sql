-- Copyright The Linux Foundation and each contributor to LFX.
-- SPDX-License-Identifier: MIT
--
-- Consolidated DDL for the lfx-v1-sync-helper Postgres store.
--
-- This file is embedded into the Go binary and applied on startup by
-- internal/schema/schema.go. Every statement MUST be idempotent so a
-- re-run against a partially- or fully-provisioned database is a no-op.
--
-- Bootstrap constraints:
--   * Only CREATE ... IF NOT EXISTS / ALTER ... IF NOT EXISTS style
--     statements at the top level.
--   * ADD CONSTRAINT (which has no native IF NOT EXISTS) must be guarded
--     by a DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE
--     conname = '...') THEN ... END$$ block.
--   * Index/generated-column expressions must be IMMUTABLE.

-- v1_mappings is the Postgres replacement for the v1-mappings NATS KV
-- bucket owned by lfx-v1-sync-helper. See LFXV2-2985 for context on the
-- migration off NATS KV.
--
-- Keys keep their original flat string shape (e.g. 'project.sfid.<sfid>',
-- 'committee.uid.<uid>', 'v1-user.username.<b64>', 'backfill.*.cursor')
-- so no key rewrite is required in application code; the mapping table
-- is a drop-in KV replacement addressed by a single TEXT primary key.
--
-- Tombstones are represented by the boolean `tombstoned` column rather
-- than the KV sentinel value ("!del"). When a mapping is tombstoned the
-- application code must treat it as a lookup miss (see the existing
-- lookupHandler tombstone-vs-miss semantics in lookup_handler.go). The
-- value column is preserved on tombstone (may be empty) so the source
-- KV state is faithfully round-tripped.
--
-- `version` mirrors the NATS KV Revision counter and drives
-- optimistic-concurrency Update/Create semantics. Callers that used
-- KeyValue.Update(ctx, key, value, revision) or KeyValue.Create(...)
-- pass the same integer through MappingStore; the Postgres backend
-- runs `UPDATE ... WHERE version = $expected RETURNING version` (CAS)
-- and `INSERT ... ON CONFLICT DO NOTHING RETURNING version`
-- (insert-only) respectively.
--
-- Version comes from a shared SEQUENCE that spans the ENTIRE mapping
-- space (not a per-row counter that resets on Delete/Create). This
-- matches NATS KV semantics: JetStream revisions are stream sequence
-- numbers, so a delete-then-recreate produces a *new* revision higher
-- than every previous one, and a caller holding a stale pre-delete
-- revision cannot successfully CAS against the recreated key. A
-- per-row counter that restarts at 1 on Create would silently accept
-- that stale CAS attempt.
CREATE SEQUENCE IF NOT EXISTS v1_mappings_version_seq AS BIGINT;

CREATE TABLE IF NOT EXISTS v1_mappings (
    mapping_key   TEXT        PRIMARY KEY,
    mapping_value TEXT        NOT NULL DEFAULT '',
    tombstoned    BOOLEAN     NOT NULL DEFAULT false,
    version       BIGINT      NOT NULL DEFAULT nextval('v1_mappings_version_seq'),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Helper state uses natural identities and the same monotonic revision
-- sequence as v1_mappings. Retained claims are distinct from absent rows.
-- RFC3339 timestamps inside legacy JSON are carried at full Go precision;
-- Postgres timestamptz would round them to microseconds.
CREATE TABLE IF NOT EXISTS sync_committee_create_attempts (
    committee_uid text PRIMARY KEY, version integer NOT NULL,
    phase text, scope_key text, operation_id text NOT NULL,
    project_sfid text NOT NULL, parent_sfid text, fingerprint text NOT NULL,
    creator_hash text NOT NULL, started_at text NOT NULL, v1_id text,
    revision bigint NOT NULL DEFAULT nextval('v1_mappings_version_seq')
);
CREATE TABLE IF NOT EXISTS sync_committee_create_scopes (
    scope_hash text PRIMARY KEY, version integer NOT NULL,
    uid text NOT NULL, operation_id text NOT NULL,
    revision bigint NOT NULL DEFAULT nextval('v1_mappings_version_seq')
);
CREATE TABLE IF NOT EXISTS sync_member_create_attempts (
    member_uid text PRIMARY KEY, version integer NOT NULL,
    project_sfid text NOT NULL, committee_sfid text NOT NULL,
    committee_uid text NOT NULL, member_id text, record_id text, fingerprint text,
    revision bigint NOT NULL DEFAULT nextval('v1_mappings_version_seq')
);
CREATE TABLE IF NOT EXISTS sync_create_deletions (
    resource text, uid text,
    PRIMARY KEY (resource, uid),
    revision bigint NOT NULL DEFAULT nextval('v1_mappings_version_seq')
);
CREATE TABLE IF NOT EXISTS sync_member_cleanup_attempts (
    member_uid text PRIMARY KEY, version integer NOT NULL,
    fingerprint text NOT NULL, phase text NOT NULL,
    revision bigint NOT NULL DEFAULT nextval('v1_mappings_version_seq')
);
CREATE TABLE IF NOT EXISTS sync_pending_operations (
    direction text, operation text, resource text, source_id text,
    PRIMARY KEY (direction, operation, resource, source_id),
    written_at bigint NOT NULL, confirmed_hash text,
    revision bigint NOT NULL DEFAULT nextval('v1_mappings_version_seq')
);
CREATE TABLE IF NOT EXISTS sync_member_create_claims (
    committee_uid text, email_hash text,
    PRIMARY KEY (committee_uid, email_hash),
    tombstoned boolean NOT NULL, holders jsonb,
    CHECK (tombstoned = (holders IS NULL)),
    revision bigint NOT NULL DEFAULT nextval('v1_mappings_version_seq')
);
CREATE TABLE IF NOT EXISTS sync_backfill_leases (
    job text PRIMARY KEY, owner text NOT NULL, heartbeat_at text NOT NULL,
    revision bigint NOT NULL DEFAULT nextval('v1_mappings_version_seq')
);
CREATE TABLE IF NOT EXISTS sync_member_settings_holds (
    uid text PRIMARY KEY, committee_uid text NOT NULL, committee_sfid text NOT NULL,
    project_sfid text NOT NULL, owner text, original_enable_voting boolean NOT NULL,
    original_business_email_required boolean NOT NULL, original_v1_enable_voting boolean,
    original_v1_business_email_required boolean, relaxed_fields text[], state text NOT NULL,
    created_at text NOT NULL, restored_at text, restore_note text,
    revision bigint NOT NULL DEFAULT nextval('v1_mappings_version_seq')
);
CREATE TABLE IF NOT EXISTS sync_formation_lead_reconciles (
    uid text PRIMARY KEY, project_uid text, sfid text,
    source_revision numeric(20,0), processed_human_revision numeric(20,0),
    field_versions jsonb, processed_field_versions jsonb, due text, completed boolean,
    tombstoned boolean NOT NULL,
    revision bigint NOT NULL DEFAULT nextval('v1_mappings_version_seq')
);
CREATE TABLE IF NOT EXISTS sync_committee_review_reconciles (
    committee_sfid text PRIMARY KEY, committee_uid text, tombstoned boolean NOT NULL,
    revision bigint NOT NULL DEFAULT nextval('v1_mappings_version_seq')
);
CREATE TABLE IF NOT EXISTS sync_committee_review_writes (
    committee_sfid text PRIMARY KEY, review_id text, username text, reviewed_at text,
    revision bigint NOT NULL DEFAULT nextval('v1_mappings_version_seq')
);
CREATE TABLE IF NOT EXISTS sync_workspace_cache (
    org_uid text, name_hash text, PRIMARY KEY (org_uid, name_hash),
    workspace_uid text, projects jsonb, tombstoned boolean NOT NULL,
    revision bigint NOT NULL DEFAULT nextval('v1_mappings_version_seq')
);

-- The activation receipt is inserted only with a verified copy. The source
-- receipt pins exactly the old revisions eligible for deferred cleanup.
CREATE TABLE IF NOT EXISTS sync_bookkeeping_migrations (
    name text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now(),
    cleaned_at timestamptz
);
CREATE TABLE IF NOT EXISTS sync_bookkeeping_sources (
    mapping_key text PRIMARY KEY, source_revision bigint NOT NULL
);
