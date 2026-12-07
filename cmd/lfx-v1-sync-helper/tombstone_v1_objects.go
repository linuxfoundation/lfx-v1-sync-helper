// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

// --tombstone-v1-objects marks stale platform-community__c keys in the
// v1-objects bucket as deleted (lfx-self-serve-ops#2100, follow-up 2). Rows
// hard-deleted in v1 before WAL delete handling reached the table (and three
// lost to a WAL UPDATE/DELETE race) still have a live KV value, so the
// committee member backfill counts them as import candidates and would
// recreate removed members. The job writes the same marker handleWALDelete
// writes (_sdc_deleted_at, _sdc_extracted_at, _sdc_received_at), after which
// the backfill and the deployment treat each key as soft-deleted.
//
// The deployment reacts to every write: handleKVPut runs the member delete
// handler for a value with _sdc_deleted_at. For a key with no
// committee_member.sfid.<sfid> mapping that is a logged no-op; for a key with
// a live mapping it deletes the v2 member, with no undo. So every key with any
// mapping (live or tombstoned) is refused, and so is every key whose v1 row
// still exists (a marker hides a live row from WAL and Meltano for good).

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/linuxfoundation/lfx-v1-sync-helper/internal/sfid"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/vmihailenco/msgpack/v5"
	"golang.org/x/time/rate"
)

const (
	// tombstonePrefix is the only key prefix the job accepts. Other tables
	// (runbook §11.3b) need their own review.
	tombstonePrefix = "platform-community__c"
	// tombstoneMemberForwardPrefix is the forward mapping a member delete
	// reads (handleCommitteeMemberDelete).
	tombstoneMemberForwardPrefix = "committee_member.sfid."
	// Plan log messages: a dry run logs one header and one entry per key; a
	// live run reads them back from the saved Job log.
	tombstonePlanHeaderMsg = "tombstone plan header"
	tombstonePlanEntryMsg  = "tombstone plan entry"
	// tombstoneAuditTolerance is how far the v1 audit-log DELETE may be from
	// the input deleted_at.
	tombstoneAuditTolerance = time.Second
	// tombstoneAuditRowLimit bounds the audit rows read per key.
	tombstoneAuditRowLimit = 10
)

// Per-key actions. would_write and written are outcomes; the rest are skip
// reasons. Error actions also count in errors.
const (
	tombActionWouldWrite         = "would_write"
	tombActionWritten            = "written"
	tombActionMissing            = "missing"
	tombActionEmptyValue         = "empty_value"
	tombActionUndecodable        = "undecodable"
	tombActionWrongPrefix        = "wrong_prefix"
	tombActionSFIDMismatch       = "sfid_mismatch"
	tombActionAlreadyDeleted     = "already_deleted"
	tombActionAlreadySoftDeleted = "already_soft_deleted"
	tombActionPlanChanged        = "plan_changed"
	tombActionNotPlanned         = "not_planned"
	tombActionHasMapping         = "has_mapping"
	tombActionV1RowExists        = "v1_row_exists"
	tombActionAuditMissing       = "audit_missing"
	tombActionAuditMismatch      = "audit_mismatch"
	tombActionRevisionRace       = "revision_race"
	tombActionSkippedLimit       = "skipped_limit"
	tombActionGetError           = "get_error"
	tombActionMappingCheckError  = "mapping_check_error"
	tombActionV1CheckError       = "v1_check_error"
	tombActionEncodeError        = "encode_error"
	tombActionWriteError         = "write_error"
)

// tombstoneActions lists every action in summary order.
var tombstoneActions = []string{
	tombActionWritten, tombActionWouldWrite,
	tombActionMissing, tombActionEmptyValue, tombActionUndecodable, tombActionWrongPrefix,
	tombActionSFIDMismatch, tombActionAlreadyDeleted, tombActionAlreadySoftDeleted,
	tombActionPlanChanged, tombActionNotPlanned, tombActionHasMapping, tombActionV1RowExists,
	tombActionAuditMissing, tombActionAuditMismatch, tombActionRevisionRace, tombActionSkippedLimit,
	tombActionGetError, tombActionMappingCheckError, tombActionV1CheckError, tombActionEncodeError, tombActionWriteError,
}

var tombstoneErrorActions = map[string]bool{
	tombActionGetError:          true,
	tombActionMappingCheckError: true,
	tombActionV1CheckError:      true,
	tombActionEncodeError:       true,
	tombActionWriteError:        true,
}

// errTombstoneLockHeld means a committee member backfill holds a fresh lease.
var errTombstoneLockHeld = errors.New("a committee member backfill is running")

// Injectable for tests.
var (
	tombstoneV1SnapshotFn  = dbReadTombstoneV1State
	tombstoneV1IsPrimaryFn = dbV1IsPrimary
	tombstoneNow           = func() time.Time { return time.Now() }
	// tombstoneAfterPaceHook runs after the rate-limit wait, before the
	// final lease and mapping checks.
	tombstoneAfterPaceHook func(sfid string)
)

// tombstoneOptions are the parsed flags.
type tombstoneOptions struct {
	inputPath          string
	planPath           string
	prefix             string
	dryRun             bool
	requireAuditDelete bool
	emitRate           float64
	limit              int
	useMsgpack         bool
}

// tombstoneInputItem is one validated input line.
type tombstoneInputItem struct {
	sfid string
	// key is the v1-objects key built from the prefix and sfid.
	key string
	// deletedAt is the parsed input time; deletedAtValue is what is written.
	deletedAt      time.Time
	deletedAtValue string
	// wrongPrefix marks a line whose key or sfid names another table.
	wrongPrefix bool
}

// tombstonePlanEntry is one reviewed dry-run line.
type tombstonePlanEntry struct {
	action          string
	revision        uint64
	canonicalSHA256 string
}

// tombstoneRun is a validated run: input, and on a live run the plan.
type tombstoneRun struct {
	opts        tombstoneOptions
	items       []tombstoneInputItem
	inputSHA256 string
	plan        map[string]tombstonePlanEntry
	// planUseMsgpack is the USE_MSGPACK the plan was listed with; the live
	// run's USE_MSGPACK is only known after config load, so it is compared
	// when the run starts.
	planUseMsgpack bool
}

// prepareTombstoneV1Objects validates the options, input and (live) plan
// before any configuration, NATS or database is touched.
func prepareTombstoneV1Objects(opts tombstoneOptions) (*tombstoneRun, error) {
	if opts.prefix != tombstonePrefix {
		return nil, fmt.Errorf("--tombstone-prefix must be %q (other tables are not supported)", tombstonePrefix)
	}
	if opts.inputPath == "" {
		return nil, errors.New("--tombstone-input is required with --tombstone-v1-objects")
	}
	if opts.dryRun && opts.planPath != "" {
		return nil, errors.New("--tombstone-plan is only valid on a live run (without --dry-run)")
	}
	if !opts.dryRun && opts.planPath == "" {
		return nil, errors.New("a live --tombstone-v1-objects run requires --tombstone-plan (the saved dry-run log)")
	}
	if opts.limit < 0 {
		return nil, errors.New("--limit must not be negative")
	}
	if !opts.dryRun && opts.emitRate <= 0 {
		return nil, errors.New("--emit-rate must be greater than zero")
	}
	raw, err := os.ReadFile(opts.inputPath)
	if err != nil {
		return nil, fmt.Errorf("read --tombstone-input: %w", err)
	}
	items, err := parseTombstoneInput(raw, opts.prefix)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(raw)
	run := &tombstoneRun{opts: opts, items: items, inputSHA256: hex.EncodeToString(sum[:])}
	if opts.dryRun {
		return run, nil
	}
	planRaw, err := os.ReadFile(opts.planPath)
	if err != nil {
		return nil, fmt.Errorf("read --tombstone-plan: %w", err)
	}
	if run.plan, err = parseTombstonePlan(planRaw, run); err != nil {
		return nil, err
	}
	return run, nil
}

// parseTombstoneInput parses the JSONL input: {"sfid", "deleted_at"} and an
// optional "key". A malformed line fails the whole input; a key naming
// another table is kept and skipped per key as wrong_prefix, so the dry run
// lists it.
func parseTombstoneInput(raw []byte, prefix string) ([]tombstoneInputItem, error) {
	var items []tombstoneInputItem
	seen := map[string]bool{}
	scanner := bufio.NewScanner(bytes.NewReader(raw))
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	lineNo := 0
	for scanner.Scan() {
		lineNo++
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var in struct {
			SFID      string `json:"sfid"`
			DeletedAt string `json:"deleted_at"`
			Key       string `json:"key"`
		}
		dec := json.NewDecoder(strings.NewReader(line))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&in); err != nil {
			return nil, fmt.Errorf("--tombstone-input line %d: %w", lineNo, err)
		}
		// More reports another array/object element, not end-of-input, so a
		// stray `]` or `}` would pass it; require EOF instead.
		if _, err := dec.Token(); !errors.Is(err, io.EOF) {
			return nil, fmt.Errorf("--tombstone-input line %d: trailing data", lineNo)
		}
		id := in.SFID
		if id == "" || strings.TrimSpace(id) != id {
			return nil, fmt.Errorf("--tombstone-input line %d: sfid is empty or has surrounding whitespace", lineNo)
		}
		if seen[id] {
			return nil, fmt.Errorf("--tombstone-input line %d: duplicate sfid %s", lineNo, id)
		}
		seen[id] = true
		deletedAt, err := parseTimestamp(strings.TrimSpace(in.DeletedAt))
		if err != nil || in.DeletedAt == "" {
			return nil, fmt.Errorf("--tombstone-input line %d: deleted_at %q is not a timestamp", lineNo, in.DeletedAt)
		}
		item := tombstoneInputItem{
			sfid:           id,
			key:            prefix + "." + id,
			deletedAt:      deletedAt.UTC(),
			deletedAtValue: deletedAt.UTC().Format(time.RFC3339Nano),
		}
		switch {
		case strings.Contains(id, "."), in.Key != "" && in.Key != item.key:
			item.wrongPrefix = true
		case !isUUID(id) && !sfid.IsValid(id):
			return nil, fmt.Errorf("--tombstone-input line %d: sfid %s is neither a UUID nor a Salesforce ID", lineNo, id)
		default:
			if err := validateObjectKey(item.key); err != nil {
				return nil, fmt.Errorf("--tombstone-input line %d: %w", lineNo, err)
			}
		}
		items = append(items, item)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read --tombstone-input: %w", err)
	}
	if len(items) == 0 {
		return nil, errors.New("--tombstone-input has no entries")
	}
	return items, nil
}

// tombstonePlanLine is the subset of a JSON log line the plan parser reads.
type tombstonePlanLine struct {
	Msg                string  `json:"msg"`
	DryRun             *bool   `json:"dry_run"`
	Prefix             string  `json:"prefix"`
	InputSHA256        string  `json:"input_sha256"`
	Entries            *int    `json:"entries"`
	UseMsgpack         *bool   `json:"use_msgpack"`
	RequireAuditDelete *bool   `json:"require_audit_delete"`
	SFID               string  `json:"sfid"`
	Action             string  `json:"action"`
	Revision           *uint64 `json:"revision"`
	CanonicalSHA256    string  `json:"canonical_sha256"`
}

// parseTombstonePlan reads the saved dry-run Job log. Only the header and
// entry lines are used; any other log line is ignored. The run refuses to
// start when the plan was made with another --require-audit-delete
// (plan_audit_mismatch), another input or prefix, or does not cover every
// input key.
func parseTombstonePlan(raw []byte, run *tombstoneRun) (map[string]tombstonePlanEntry, error) {
	var header *tombstonePlanLine
	entries := map[string]tombstonePlanEntry{}
	scanner := bufio.NewScanner(bytes.NewReader(raw))
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := scanner.Text()
		// Tolerate a "kubectl logs --prefix" style prefix before the JSON.
		start := strings.IndexByte(line, '{')
		if start < 0 {
			continue
		}
		var pl tombstonePlanLine
		if err := json.Unmarshal([]byte(line[start:]), &pl); err != nil {
			continue
		}
		switch pl.Msg {
		case tombstonePlanHeaderMsg:
			if header != nil {
				return nil, errors.New("--tombstone-plan has more than one plan header; pass the log of exactly one dry run")
			}
			h := pl
			header = &h
		case tombstonePlanEntryMsg:
			if pl.RequireAuditDelete == nil || *pl.RequireAuditDelete != run.opts.requireAuditDelete {
				return nil, fmt.Errorf("plan_audit_mismatch: --tombstone-plan entry for %s was listed with a different --require-audit-delete than this run (%t)", pl.SFID, run.opts.requireAuditDelete)
			}
			if _, dup := entries[pl.SFID]; dup {
				return nil, fmt.Errorf("--tombstone-plan lists %s more than once", pl.SFID)
			}
			if pl.Action == "" || pl.Revision == nil {
				return nil, fmt.Errorf("--tombstone-plan entry for %s has no action or revision", pl.SFID)
			}
			entries[pl.SFID] = tombstonePlanEntry{action: pl.Action, revision: *pl.Revision, canonicalSHA256: pl.CanonicalSHA256}
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read --tombstone-plan: %w", err)
	}
	if header == nil {
		return nil, errors.New("--tombstone-plan has no plan header; pass the saved log of a --tombstone-v1-objects --dry-run")
	}
	if header.RequireAuditDelete == nil || *header.RequireAuditDelete != run.opts.requireAuditDelete {
		return nil, fmt.Errorf("plan_audit_mismatch: --tombstone-plan was listed with a different --require-audit-delete than this run (%t)", run.opts.requireAuditDelete)
	}
	if header.DryRun == nil || !*header.DryRun {
		return nil, errors.New("--tombstone-plan header is not from a dry run")
	}
	if header.UseMsgpack == nil {
		return nil, errors.New("--tombstone-plan header has no use_msgpack")
	}
	run.planUseMsgpack = *header.UseMsgpack
	if header.Prefix != run.opts.prefix {
		return nil, fmt.Errorf("--tombstone-plan was listed for prefix %q, this run uses %q", header.Prefix, run.opts.prefix)
	}
	if header.InputSHA256 != run.inputSHA256 {
		return nil, errors.New("--tombstone-plan was listed for a different --tombstone-input (input_sha256 differs)")
	}
	if header.Entries == nil || *header.Entries != len(entries) {
		return nil, fmt.Errorf("--tombstone-plan has %d entries, its header expects %v; the saved log is incomplete", len(entries), header.Entries)
	}
	for _, item := range run.items {
		if _, ok := entries[item.sfid]; !ok {
			return nil, fmt.Errorf("--tombstone-plan has no entry for input sfid %s", item.sfid)
		}
	}
	if len(entries) != len(run.items) {
		return nil, errors.New("--tombstone-plan lists keys that are not in --tombstone-input")
	}
	return entries, nil
}

// tombstoneV1State is the v1 primary's view of one record.
type tombstoneV1State struct {
	Primary      bool
	RowExists    bool
	AuditDeletes []time.Time
}

// dbV1IsPrimary reports whether the v1 database connection reaches the
// primary, in a read-only transaction.
func dbV1IsPrimary(ctx context.Context) (bool, error) {
	if v1DB == nil {
		return false, errors.New("v1 database is not configured")
	}
	queryCtx, cancel := withQueryTimeout(ctx)
	defer cancel()
	tx, err := v1DB.BeginTx(queryCtx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return false, err
	}
	defer tx.Rollback() //nolint:errcheck
	var primary bool
	if err := tx.NewRaw("SELECT NOT pg_is_in_recovery()").Scan(queryCtx, &primary); err != nil {
		return false, err
	}
	return primary, nil
}

// dbReadTombstoneV1State reads, in one READ ONLY transaction on the v1
// database, whether the platform.community__c row exists and the times of
// its COMMITTEEMEMBER DELETE rows in platform.committee_audit_log. It selects
// no email or name column.
func dbReadTombstoneV1State(ctx context.Context, recordSFID string) (tombstoneV1State, error) {
	if v1DB == nil {
		return tombstoneV1State{}, errors.New("v1 database is not configured")
	}
	queryCtx, cancel := withQueryTimeout(ctx)
	defer cancel()
	tx, err := v1DB.BeginTx(queryCtx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return tombstoneV1State{}, err
	}
	defer tx.Rollback() //nolint:errcheck
	var row struct {
		Primary   bool            `bun:"is_primary"`
		RowExists bool            `bun:"row_exists"`
		Deletes   json.RawMessage `bun:"audit_deletes"`
	}
	err = tx.NewRaw(`
SELECT NOT pg_is_in_recovery() AS is_primary,
 EXISTS (SELECT 1 FROM platform.community__c WHERE sfid = ?) AS row_exists,
 COALESCE((SELECT json_agg(a.created_at ORDER BY a.created_at) FROM (
  SELECT created_at FROM platform.committee_audit_log
  WHERE record_type = 'COMMITTEEMEMBER' AND action = 'DELETE' AND sub_record_id = ?
  ORDER BY created_at DESC LIMIT ?
 ) a), '[]'::json) AS audit_deletes`, recordSFID, recordSFID, tombstoneAuditRowLimit).Scan(queryCtx, &row)
	if err != nil {
		return tombstoneV1State{}, err
	}
	state := tombstoneV1State{Primary: row.Primary, RowExists: row.RowExists}
	var stamps []string
	if err := json.Unmarshal(row.Deletes, &stamps); err != nil {
		return tombstoneV1State{}, fmt.Errorf("decode audit-log delete times: %w", err)
	}
	for _, s := range stamps {
		t, err := parseTimestamp(s)
		if err != nil {
			return tombstoneV1State{}, err
		}
		state.AuditDeletes = append(state.AuditDeletes, t.UTC())
	}
	return state, nil
}

// tombstoneOutcome is the result for one key. Its log fields never carry the
// value or the email.
type tombstoneOutcome struct {
	action           string
	revision         uint64
	revisionAfter    uint64
	rawSHA256        string
	canonicalSHA256  string
	encoding         string
	encodingAfter    string
	mapping          string
	v1Row            string
	auditDeleteAt    string
	extractedBefore  any
	receivedBefore   any
	sdcKeyNull       bool
	plannedAction    string
	unexpected       bool
	err              error
	canonicalAfter   string
	deletedAtWritten string
}

func (o *tombstoneOutcome) logFields(item tombstoneInputItem, requireAudit bool) []any {
	fields := []any{
		"sfid", item.sfid,
		"action", o.action,
		"revision", o.revision,
		"raw_sha256", o.rawSHA256,
		"canonical_sha256", o.canonicalSHA256,
		"encoding", o.encoding,
		"mapping", o.mapping,
		"v1_row", o.v1Row,
		"deleted_at", item.deletedAtValue,
		"audit_delete_at", o.auditDeleteAt,
		"require_audit_delete", requireAudit,
		"_sdc_extracted_at_before", o.extractedBefore,
		"_sdc_received_at_before", o.receivedBefore,
		"sdc_key_null", o.sdcKeyNull,
	}
	if o.action == tombActionWritten {
		fields = append(fields,
			"revision_before", o.revision,
			"revision_after", o.revisionAfter,
			"encoding_after", o.encodingAfter,
			"canonical_sha256_after", o.canonicalAfter,
			"_sdc_deleted_at", o.deletedAtWritten)
	}
	if o.plannedAction != "" {
		fields = append(fields, "planned_action", o.plannedAction, "unexpected", o.unexpected)
	}
	if o.err != nil {
		fields = append(fields, errKey, o.err)
	}
	return fields
}

// tombstoneV1ObjectsResult is the run summary.
type tombstoneV1ObjectsResult struct {
	dryRun          bool
	input           int
	counts          map[string]int
	sdcKeyNull      int
	errors          int
	unexpectedSkips int
	interrupted     bool
	elapsed         time.Duration
}

func (r *tombstoneV1ObjectsResult) logFields() []any {
	fields := []any{"dry_run", r.dryRun, "input", r.input}
	for _, a := range tombstoneActions {
		fields = append(fields, a, r.counts[a])
	}
	return append(fields,
		"sdc_key_null", r.sdcKeyNull,
		"errors", r.errors,
		"unexpected_skips", r.unexpectedSkips,
		"interrupted", r.interrupted,
		"elapsed", r.elapsed.String())
}

// failed reports whether the Job should exit non-zero.
func (r *tombstoneV1ObjectsResult) failed() bool {
	return r.errors > 0 || r.unexpectedSkips > 0 || r.interrupted
}

// checkMemberBackfillLockFree returns errTombstoneLockHeld when the member
// backfill lease has a heartbeat younger than memberBackfillLockStale. An
// expired lease (zero heartbeat) or no lease is free.
func checkMemberBackfillLockFree(ctx context.Context, reader mappingReader) error {
	entry, err := reader.Get(ctx, memberBackfillLockKey)
	if errors.Is(err, ErrKeyNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read member backfill lock: %w", err)
	}
	if isTombstonedMapping(entry.Value) {
		return nil
	}
	var lock memberBackfillLock
	if err := json.Unmarshal(entry.Value, &lock); err != nil {
		return fmt.Errorf("decode member backfill lock: %w", err)
	}
	if age := tombstoneNow().Sub(lock.HeartbeatAt); age < memberBackfillLockStale {
		return fmt.Errorf("%w (owner %s, last heartbeat %s ago)", errTombstoneLockHeld, lock.Owner, age.Round(time.Second))
	}
	return nil
}

// runTombstoneV1Objects processes every input key in order. A live run writes
// only keys its reviewed plan listed as would_write and that pass every check
// again; nothing is written to the mapping store, v1 or v2.
func runTombstoneV1Objects(ctx context.Context, run *tombstoneRun, reader mappingReader) (*tombstoneV1ObjectsResult, error) {
	start := tombstoneNow()
	res := &tombstoneV1ObjectsResult{dryRun: run.opts.dryRun, input: len(run.items), counts: map[string]int{}}
	defer func() { res.elapsed = tombstoneNow().Sub(start) }()

	if !run.opts.dryRun && run.planUseMsgpack != run.opts.useMsgpack {
		return res, fmt.Errorf("--tombstone-plan was listed with USE_MSGPACK=%t, this run has %t", run.planUseMsgpack, run.opts.useMsgpack)
	}
	if err := checkMemberBackfillLockFree(ctx, reader); err != nil {
		if !run.opts.dryRun {
			return res, err
		}
		logger.With(errKey, err).WarnContext(ctx, "tombstone dry run: committee member backfill lock is held or unreadable; a live run would refuse to start")
	}

	if run.opts.dryRun {
		logger.With(
			"dry_run", true,
			"prefix", run.opts.prefix,
			"input_sha256", run.inputSHA256,
			"entries", len(run.items),
			"require_audit_delete", run.opts.requireAuditDelete,
			"use_msgpack", run.opts.useMsgpack,
		).InfoContext(ctx, tombstonePlanHeaderMsg)
	}

	var limiter *rate.Limiter
	if !run.opts.dryRun {
		limiter = rate.NewLimiter(rate.Limit(run.opts.emitRate), 1)
	}
	written := 0
	for _, item := range run.items {
		if ctx.Err() != nil {
			res.interrupted = true
			return res, ctx.Err()
		}
		var out tombstoneOutcome
		if run.opts.limit > 0 && written >= run.opts.limit {
			out.action = tombActionSkippedLimit
		} else {
			var err error
			out, err = tombstoneOne(ctx, run, item, reader, limiter)
			if err != nil {
				// A fatal condition (lock taken, context cancelled): stop
				// before any further write.
				res.interrupted = true
				return res, err
			}
		}
		if out.action == tombActionWritten {
			written++
		}
		if !run.opts.dryRun {
			planned := run.plan[item.sfid].action
			out.plannedAction = planned
			out.unexpected = tombstoneUnexpected(out.action, planned)
			if out.unexpected {
				res.unexpectedSkips++
			}
		}
		res.counts[out.action]++
		if out.sdcKeyNull {
			res.sdcKeyNull++
		}
		if tombstoneErrorActions[out.action] {
			res.errors++
		}
		log := logger.With(out.logFields(item, run.opts.requireAuditDelete)...)
		switch {
		case run.opts.dryRun:
			log.InfoContext(ctx, tombstonePlanEntryMsg)
		case out.action == tombActionWritten:
			log.InfoContext(ctx, "tombstone: marked v1-objects key deleted")
		case tombstoneErrorActions[out.action] || out.unexpected:
			log.ErrorContext(ctx, "tombstone: key not written")
		default:
			log.InfoContext(ctx, "tombstone: key skipped as planned")
		}
	}
	return res, nil
}

// tombstoneUnexpected reports whether a live outcome differs from what the
// reviewed plan showed for the key.
func tombstoneUnexpected(action, planned string) bool {
	switch action {
	case tombActionWritten:
		return planned != tombActionWouldWrite
	case tombActionSkippedLimit:
		return false
	default:
		return action != planned
	}
}

// decodeTombstoneValue decodes a v1-objects value like handleKVPut (JSON,
// then MessagePack). JSON numbers stay json.Number so re-encoding does not
// rewrite them as float64.
func decodeTombstoneValue(raw []byte) (map[string]any, string, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var data map[string]any
	jsonErr := dec.Decode(&data)
	if jsonErr == nil {
		if _, err := dec.Token(); err == io.EOF && data != nil {
			return data, "json", nil
		}
		jsonErr = errors.New("trailing data after JSON object")
	}
	data = nil
	if err := msgpack.Unmarshal(raw, &data); err != nil || data == nil {
		return nil, "", fmt.Errorf("value is neither a JSON nor a MessagePack object (json: %v)", jsonErr)
	}
	return data, "msgpack", nil
}

// canonicalTombstoneHash is the sha256 of the decoded map as JSON. Go sorts
// map keys, so the hash does not depend on the stored encoding or key order.
// A number that no Go numeric type holds exactly keeps its JSON text.
func canonicalTombstoneHash(data map[string]any) (string, error) {
	norm, err := normalizeJSONNumbers(data, true)
	if err != nil {
		return "", err
	}
	b, err := json.Marshal(norm)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

// errInexactJSONNumber reports a JSON number that int64, uint64 and float64
// cannot hold without changing its value. The error never echoes the value.
var errInexactJSONNumber = errors.New("JSON number cannot be represented exactly")

// maxExactCheckExponent bounds the decimal exponent handed to big.Rat, whose
// cost grows with it. Larger exponents are treated as inexact.
const maxExactCheckExponent = 400

// normalizeJSONNumbers replaces json.Number with int64, uint64 or float64, so a value
// decoded from JSON hashes like the same value decoded from MessagePack and
// is not encoded as a MessagePack string. A number none of them holds
// exactly (e.g. 9007199254740993.0, or a decimal with more significant
// digits than float64 keeps) is an errInexactJSONNumber, or with keepInexact
// stays a json.Number.
func normalizeJSONNumbers(v any, keepInexact bool) (any, error) {
	switch t := v.(type) {
	case json.Number:
		if n, ok := exactJSONNumber(t); ok {
			return n, nil
		}
		if keepInexact {
			return t, nil
		}
		return nil, errInexactJSONNumber
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, val := range t {
			n, err := normalizeJSONNumbers(val, keepInexact)
			if err != nil {
				return nil, fmt.Errorf("field %q: %w", k, err)
			}
			out[k] = n
		}
		return out, nil
	case []any:
		out := make([]any, len(t))
		for i, val := range t {
			n, err := normalizeJSONNumbers(val, keepInexact)
			if err != nil {
				return nil, fmt.Errorf("index %d: %w", i, err)
			}
			out[i] = n
		}
		return out, nil
	default:
		return v, nil
	}
}

// exactJSONNumber converts n to int64, uint64 or float64 when that keeps its
// value: an integer literal in range, a float64 whose shortest form has the
// same value, or an integral decimal or exponent form in int64/uint64 range.
func exactJSONNumber(n json.Number) (any, bool) {
	s := n.String()
	if i, err := strconv.ParseInt(s, 10, 64); err == nil {
		return i, true
	}
	// Integers above MaxInt64 that fit in uint64 would lose precision
	// as float64.
	if u, err := strconv.ParseUint(s, 10, 64); err == nil {
		return u, true
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || jsonNumberExponent(s) > maxExactCheckExponent {
		return nil, false
	}
	want, ok := new(big.Rat).SetString(s)
	if !ok {
		return nil, false
	}
	if got, ok := new(big.Rat).SetString(strconv.FormatFloat(f, 'g', -1, 64)); ok && got.Cmp(want) == 0 {
		return f, true
	}
	if want.IsInt() {
		num := want.Num()
		if num.IsInt64() {
			return num.Int64(), true
		}
		if num.IsUint64() {
			return num.Uint64(), true
		}
	}
	return nil, false
}

// jsonNumberExponent returns the absolute value of the exponent part of a
// JSON number, or 0 when it has none. An exponent too long to parse counts
// as out of range.
func jsonNumberExponent(s string) int {
	i := strings.IndexAny(s, "eE")
	if i < 0 {
		return 0
	}
	e, err := strconv.Atoi(strings.TrimPrefix(s[i+1:], "+"))
	if err != nil {
		return math.MaxInt
	}
	if e < 0 {
		return -e
	}
	return e
}

// encodeTombstoneValue encodes like handleWALDelete: MessagePack when
// USE_MSGPACK is set, JSON otherwise. MessagePack refuses a number it
// cannot hold exactly instead of rounding it; JSON keeps the original text.
func encodeTombstoneValue(data map[string]any, useMsgpack bool) ([]byte, string, error) {
	if useMsgpack {
		norm, err := normalizeJSONNumbers(data, false)
		if err != nil {
			return nil, "msgpack", err
		}
		b, err := msgpack.Marshal(norm)
		return b, "msgpack", err
	}
	b, err := json.Marshal(data)
	return b, "json", err
}

// tombstoneMappingKeys returns the forward mapping keys to check for a
// record id: the id itself and, for a Salesforce ID, its 15/18-char forms.
func tombstoneMappingKeys(id string) []string {
	keys := []string{tombstoneMemberForwardPrefix + id}
	if sfid.IsValid(id) {
		if n18, err := sfid.Normalize18(id); err == nil {
			for _, alt := range []string{n18, n18[:15]} {
				if alt != id {
					keys = append(keys, tombstoneMemberForwardPrefix+alt)
				}
			}
		}
	}
	return keys
}

// tombstoneOne processes one key. It returns an error only for a condition
// that must stop the whole run.
func tombstoneOne(ctx context.Context, run *tombstoneRun, item tombstoneInputItem, reader mappingReader, limiter *rate.Limiter) (tombstoneOutcome, error) {
	out := tombstoneOutcome{mapping: "not_checked", v1Row: "not_checked"}
	if item.wrongPrefix {
		out.action = tombActionWrongPrefix
		return out, nil
	}

	entry, err := v1KV.Get(ctx, item.key)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		out.action = tombActionMissing
		return out, nil
	}
	if err != nil {
		if ctx.Err() != nil {
			return out, ctx.Err()
		}
		out.action, out.err = tombActionGetError, err
		return out, nil
	}
	out.revision = entry.Revision()
	raw := entry.Value()
	rawSum := sha256.Sum256(raw)
	out.rawSHA256 = hex.EncodeToString(rawSum[:])
	if len(raw) == 0 {
		out.action = tombActionEmptyValue
		return out, nil
	}
	data, encoding, err := decodeTombstoneValue(raw)
	if err != nil {
		out.action = tombActionUndecodable
		return out, nil
	}
	out.encoding = encoding
	if out.canonicalSHA256, err = canonicalTombstoneHash(data); err != nil {
		out.action, out.err = tombActionEncodeError, err
		return out, nil
	}
	out.extractedBefore = data["_sdc_extracted_at"]
	out.receivedBefore = data["_sdc_received_at"]

	if recordSFID, _ := data["sfid"].(string); strings.TrimSpace(recordSFID) != item.sfid {
		out.action = tombActionSFIDMismatch
		return out, nil
	}
	if deletedAt, present := data["_sdc_deleted_at"]; present {
		if deletedAt == nil || deletedAt == "" {
			// target-nats-kv treats key presence as deleted; handleKVPut
			// does not. Reported, not skipped.
			out.sdcKeyNull = true
		} else {
			out.action = tombActionAlreadyDeleted
			return out, nil
		}
	}
	if isDeleted, ok := data["isdeleted"].(bool); ok && isDeleted {
		out.action = tombActionAlreadySoftDeleted
		return out, nil
	}

	var planned tombstonePlanEntry
	if !run.opts.dryRun {
		planned = run.plan[item.sfid]
		if planned.revision != out.revision || planned.canonicalSHA256 != out.canonicalSHA256 {
			out.action = tombActionPlanChanged
			return out, nil
		}
	}

	// Any forward mapping, live or tombstoned, refuses the key: a marker on
	// a live mapping deletes the v2 member.
	if stop, err := checkTombstoneMapping(ctx, reader, item.sfid, &out); stop || err != nil {
		return out, err
	}

	state, err := tombstoneV1SnapshotFn(ctx, item.sfid)
	switch {
	case err != nil:
		if ctx.Err() != nil {
			return out, ctx.Err()
		}
		out.v1Row = "error"
		out.action, out.err = tombActionV1CheckError, err
		return out, nil
	case !state.Primary:
		out.v1Row = "error"
		out.action, out.err = tombActionV1CheckError, errors.New("v1 database connection is not the primary")
		return out, nil
	case state.RowExists:
		out.v1Row = "present"
		out.action = tombActionV1RowExists
		return out, nil
	}
	out.v1Row = "absent"
	var closest time.Time
	for _, t := range state.AuditDeletes {
		if closest.IsZero() || absDuration(t.Sub(item.deletedAt)) < absDuration(closest.Sub(item.deletedAt)) {
			closest = t
		}
	}
	if !closest.IsZero() {
		out.auditDeleteAt = closest.UTC().Format(time.RFC3339Nano)
	}
	if run.opts.requireAuditDelete {
		if closest.IsZero() {
			out.action = tombActionAuditMissing
			return out, nil
		}
		if absDuration(closest.Sub(item.deletedAt)) > tombstoneAuditTolerance {
			out.action = tombActionAuditMismatch
			return out, nil
		}
	}

	if run.opts.dryRun {
		// Encode once so the plan shows a value the live run could not
		// write (a number MessagePack cannot hold exactly).
		if _, _, err := encodeTombstoneValue(data, run.opts.useMsgpack); err != nil {
			out.action, out.err = tombActionEncodeError, err
			return out, nil
		}
		out.action = tombActionWouldWrite
		return out, nil
	}
	if planned.action != tombActionWouldWrite {
		out.action = tombActionNotPlanned
		return out, nil
	}

	data["_sdc_extracted_at"] = item.deletedAtValue
	data["_sdc_received_at"] = tombstoneNow().UTC().Format(time.RFC3339)
	data["_sdc_deleted_at"] = item.deletedAtValue
	value, encodingAfter, err := encodeTombstoneValue(data, run.opts.useMsgpack)
	if err != nil {
		out.action, out.err = tombActionEncodeError, err
		return out, nil
	}
	if out.canonicalAfter, err = canonicalTombstoneHash(data); err != nil {
		out.action, out.err = tombActionEncodeError, err
		return out, nil
	}
	if err := limiter.Wait(ctx); err != nil {
		return out, err
	}
	if tombstoneAfterPaceHook != nil {
		tombstoneAfterPaceHook(item.sfid)
	}
	// Both checks run after pacing, immediately before the write: a member
	// backfill started since the run began would be re-emitting these keys,
	// and a live member create could have written a forward mapping while
	// this key waited. This narrows, but cannot close, the window against a
	// create already in flight: its mapping write does not change this key's
	// revision.
	if err := checkMemberBackfillLockFree(ctx, reader); err != nil {
		return out, err
	}
	if stop, err := checkTombstoneMapping(ctx, reader, item.sfid, &out); stop || err != nil {
		return out, err
	}
	// Revision-checked Update only: never Put, never Create.
	revisionAfter, err := v1KV.Update(ctx, item.key, value, out.revision)
	if err != nil {
		if isRevisionMismatchError(err) {
			out.action = tombActionRevisionRace
			return out, nil
		}
		out.action, out.err = tombActionWriteError, err
		return out, nil
	}
	out.action = tombActionWritten
	out.revisionAfter = revisionAfter
	out.encodingAfter = encodingAfter
	out.deletedAtWritten = item.deletedAtValue
	return out, nil
}

// absDuration returns |d|. time.Duration's minimum has no positive
// counterpart (and Time.Sub saturates to it), so it saturates to the maximum
// instead of overflowing back to a negative value that would pass the audit
// tolerance check.
func absDuration(d time.Duration) time.Duration {
	if d == math.MinInt64 {
		return math.MaxInt64
	}
	if d < 0 {
		return -d
	}
	return d
}

// checkTombstoneMapping looks up every forward mapping key for id and sets
// out.mapping. It returns stop=true with out.action set when the key must be
// refused (any mapping, live or tombstoned, or a lookup error), and a non-nil
// error only when the run's context ended.
func checkTombstoneMapping(ctx context.Context, reader mappingReader, id string, out *tombstoneOutcome) (bool, error) {
	out.mapping = "absent"
	for _, mk := range tombstoneMappingKeys(id) {
		m, err := reader.Get(ctx, mk)
		if errors.Is(err, ErrKeyNotFound) {
			continue
		}
		if err != nil {
			if ctx.Err() != nil {
				return true, ctx.Err()
			}
			out.mapping = "error"
			out.action, out.err = tombActionMappingCheckError, err
			return true, nil
		}
		if isTombstonedMapping(m.Value) {
			out.mapping = "tombstoned"
		} else {
			out.mapping = "live"
		}
		out.action = tombActionHasMapping
		return true, nil
	}
	return false, nil
}

// runTombstoneV1ObjectsJob runs the one-shot after main has connected NATS and
// the v1 database, and returns the process exit code.
func runTombstoneV1ObjectsJob(ctx context.Context, run *tombstoneRun) int {
	defer func() {
		if v1DB != nil {
			_ = v1DB.Close()
		}
	}()
	// The absence and audit checks must read the primary (the V1_DB_*
	// connection is documented as a replica elsewhere); fail fast.
	primary, err := tombstoneV1IsPrimaryFn(ctx)
	if err != nil {
		logger.With(errKey, err).Error("tombstone: could not check that the v1 database is the primary")
		return 1
	}
	if !primary {
		logger.Error("tombstone: the v1 database connection is a replica; point V1_DB_* at the primary")
		return 1
	}
	reader, closeReader, err := openReadOnlyMappingReader(ctx, cfg, mappingsKV)
	if err != nil {
		logger.With(errKey, err, "mode", string(cfg.V1MappingsStoreMode)).Error("tombstone: error opening v1-mappings reader")
		return 1
	}
	defer closeReader()

	logger.With(
		"dry_run", run.opts.dryRun,
		"input", len(run.items),
		"input_sha256", run.inputSHA256,
		"require_audit_delete", run.opts.requireAuditDelete,
		"use_msgpack", run.opts.useMsgpack,
		"emit_rate", run.opts.emitRate,
		"limit", run.opts.limit,
		"mode", string(cfg.V1MappingsStoreMode),
	).Info("starting v1-objects tombstone run")

	res, runErr := runTombstoneV1Objects(ctx, run, reader)
	if runErr != nil {
		res.interrupted = true
		logger.With(append(res.logFields(), errKey, runErr)...).Error("tombstone run stopped")
		return 1
	}
	if res.failed() {
		logger.With(res.logFields()...).Error("tombstone run completed with errors or unexpected skips")
		return 1
	}
	logger.With(res.logFields()...).Info("tombstone run completed")
	return 0
}
