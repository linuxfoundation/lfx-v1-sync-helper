// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	committeeservice "github.com/linuxfoundation/lfx-v2-committee-service/gen/committee_service"
	"golang.org/x/time/rate"
)

// --backfill-committee-member-data copies selected v1 field values onto
// committee members that are already mapped in v2. The v1→v2 mappers only
// run when a v1 row changes, so a mapper fix (e.g. #256 for the voting start
// date) never reaches members whose rows were last edited before it. This
// one-shot reads each target member's current v2 record and its v1
// platform-community__c row and, per selected field, fills v2 from v1. The
// write is a full replace of the current v2 record with only the changed
// fields altered, conditional on its ETag, made with the helper's own service
// principal (never an impersonated v1 editor). Enrichment is not skipped:
// the update payload has no avatar, and committee-service only sets a
// member's avatar on update from its auth-service enrichment, so a
// SkipEnrichment write would clear it. This matches the live v1→v2 update
// path, which also lets committee-service enrich.

const (
	// defaultMemberDataEmitRate is the default write rate. It is lower than
	// the --emit-rate flag default because each write is a committee-service
	// audit event and a domain event.
	defaultMemberDataEmitRate = 1.0

	// memberDataTimeout bounds the reads and the write for one member.
	memberDataTimeout = 2 * time.Minute
)

// memberDataField is one copyable field: where its value is read in v1, where
// it lives in v2, and any guard that makes it inapplicable to a member.
type memberDataField struct {
	// name is the --fields token.
	name string
	// v1 returns the normalized v1 value; "" means v1 has none.
	v1 func(row map[string]any) string
	// v2 returns the normalized current v2 value; "" means v2 has none.
	v2 func(m *committeeservice.CommitteeMemberFullWithReadonlyAttributes) string
	// valid reports whether a non-empty normalized v1 value may be written.
	// A rejected value returns false and an error saying why:
	// errMemberDataV1TooLong is skipped as v1_too_long, any other error as
	// v1_invalid. The error never carries the value. nil accepts any value.
	valid func(value string) (bool, error)
	// set writes value into an update payload built from the current member.
	set func(p *committeeservice.UpdateCommitteeMemberPayload, value string)
	// precheck returns a skip reason when the field must not be written for
	// this member, or "".
	precheck func(m *committeeservice.CommitteeMemberFullWithReadonlyAttributes) string
	// allowHelperEdited lets the field be copied from a v1 row whose
	// lastmodifiedbyid is this helper. Other fields skip such a row
	// (v1_edited_by_helper), since the live v1→v2 path drops it too.
	allowHelperEdited bool
}

// Errors a memberDataField.valid returns for a v1 value it does not accept.
var (
	errMemberDataV1Invalid = errors.New("v1 value is not valid for the field")
	errMemberDataV1TooLong = errors.New("v1 value is longer than the field allows")
)

// memberJobTitleMaxLen is the v2 committee member job_title limit
// (committee-service design/type.go MaxLength(200)); Goa counts runes.
const memberJobTitleMaxLen = 200

// normalizeMemberJobTitle trims a job title and treats the "-" placeholder,
// which v1 rows and some v2 members hold for "no title", as empty.
func normalizeMemberJobTitle(s string) string {
	s = strings.TrimSpace(s)
	if s == "-" {
		return ""
	}
	return s
}

// memberDataFields is the --fields allowlist. To add a field (for example
// voting_end_date, role_start_date or role_end_date), add one entry
// with its v1 source (reuse the v1→v2 mapper's helper so both paths read the
// same column), its v2 path, and any guard the live v1→v2 path applies.
//
// Organization and names are deliberately not here. Writing organization can
// make committee-service answer 400 on committees that require an
// organization (voting or business email), and names are a separate policy
// decision.
var memberDataFields = map[string]memberDataField{
	"voting_start_date": {
		name: "voting_start_date",
		v1: func(row map[string]any) string {
			return extractDateOnly(strings.TrimSpace(v1VotingStartDate(row)))
		},
		v2: func(m *committeeservice.CommitteeMemberFullWithReadonlyAttributes) string {
			if m.Voting == nil {
				return ""
			}
			return extractDateOnly(strings.TrimSpace(stringPtrToString(m.Voting.StartDate)))
		},
		// Only a real calendar date is written, never a placeholder such as
		// "None" or "null" that the column might hold.
		valid: func(value string) (bool, error) {
			if _, err := time.Parse(time.DateOnly, value); err != nil {
				return false, errMemberDataV1Invalid
			}
			return true, nil
		},
		set: func(p *committeeservice.UpdateCommitteeMemberPayload, value string) {
			if p.Voting == nil {
				// precheck guarantees a voting status; never invent one.
				return
			}
			v := value
			p.Voting.StartDate = &v
		},
		// The v1→v2 mappers send no voting block for a member without a
		// voting status (preserveUnsetVotingStatus), so a start date is not
		// written for one either.
		precheck: func(m *committeeservice.CommitteeMemberFullWithReadonlyAttributes) string {
			if m.Voting == nil || normalizeVotingStatus(m.Voting.Status) == "" {
				return "voting_status_unset"
			}
			return ""
		},
	},
	// v1 wins for titles. The source is the row's title column, the key the
	// v1→v2 member mappers read. "-" is empty on both sides: a v1 "-" is never
	// copied (v1_empty), and a v2 "-" is filled without --overwrite. Values
	// compare exactly after trimming, so a case-only difference is v2_set
	// unless --overwrite is passed. A title over the v2 limit is skipped as
	// v1_too_long, never truncated.
	//
	// It is copied from rows the helper last edited: v1 copies a title onto
	// the person's other rows in the same project without changing their
	// lastmodifiedbyid, so the live loop guard drops exactly the titles this
	// field repairs. A row the helper wrote from v2 already holds v2's title
	// and is a noop; a v2→v1 PATCH still in flight is caught by the
	// pending_marker check.
	"job_title": {
		name:              "job_title",
		allowHelperEdited: true,
		v1: func(row map[string]any) string {
			title, _ := row["title"].(string)
			return normalizeMemberJobTitle(title)
		},
		v2: func(m *committeeservice.CommitteeMemberFullWithReadonlyAttributes) string {
			return normalizeMemberJobTitle(stringPtrToString(m.JobTitle))
		},
		valid: func(value string) (bool, error) {
			if n := utf8.RuneCountInString(value); n > memberJobTitleMaxLen {
				return false, fmt.Errorf("%w: %d characters, limit %d", errMemberDataV1TooLong, n, memberJobTitleMaxLen)
			}
			return true, nil
		},
		set: func(p *committeeservice.UpdateCommitteeMemberPayload, value string) {
			v := value
			p.JobTitle = &v
		},
	},
}

// parseMemberDataFields parses the --fields value: comma-separated names
// from memberDataFields, de-duplicated and returned in sorted order.
func parseMemberDataFields(value string) ([]memberDataField, error) {
	seen := map[string]bool{}
	var names []string
	for _, raw := range strings.Split(value, ",") {
		name := strings.TrimSpace(raw)
		if name == "" {
			continue
		}
		if _, ok := memberDataFields[name]; !ok {
			return nil, fmt.Errorf("--fields: unknown field %q (known: %s)", name, strings.Join(knownMemberDataFields(), ", "))
		}
		if !seen[name] {
			seen[name] = true
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		return nil, fmt.Errorf("--fields: at least one field is required (known: %s)", strings.Join(knownMemberDataFields(), ", "))
	}
	sort.Strings(names)
	fields := make([]memberDataField, 0, len(names))
	for _, name := range names {
		fields = append(fields, memberDataFields[name])
	}
	return fields, nil
}

func knownMemberDataFields() []string {
	names := make([]string, 0, len(memberDataFields))
	for name := range memberDataFields {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// memberDataChange is a field to write and its new value.
type memberDataChange struct {
	field memberDataField
	value string
}

// computeMemberDataChanges decides, per field, whether to write the v1 value
// into v2. An empty v1 value is never written, so the command never clears a
// v2 value. Without overwrite a field is written only when v2 is empty; with
// overwrite, whenever the normalized values differ. A v1 value the field
// does not accept is skipped as v1_too_long when it is over the field's
// length limit and as v1_invalid otherwise. skips maps each field
// that is not written for a reason other than already matching to that
// reason.
func computeMemberDataChanges(fields []memberDataField, member *committeeservice.CommitteeMemberFullWithReadonlyAttributes, row map[string]any, overwrite bool) (changes []memberDataChange, skips map[string]string) {
	skips = map[string]string{}
	for _, f := range fields {
		if f.precheck != nil {
			if reason := f.precheck(member); reason != "" {
				skips[f.name] = reason
				continue
			}
		}
		v1Value := f.v1(row)
		if v1Value == "" {
			skips[f.name] = "v1_empty"
			continue
		}
		if f.valid != nil {
			// A value is accepted only when valid says ok with no error, so a
			// validator whose two results disagree never lets a value through.
			if ok, err := f.valid(v1Value); !ok || err != nil {
				skips[f.name] = memberDataInvalidReason(err)
				continue
			}
		}
		v2Value := f.v2(member)
		switch {
		case v2Value == v1Value:
			// Already equal: nothing to do, not a skip.
		case v2Value == "" || overwrite:
			changes = append(changes, memberDataChange{field: f, value: v1Value})
		default:
			skips[f.name] = "v2_set"
		}
	}
	return changes, skips
}

// memberDataInvalidReason is the skip reason for a v1 value a field's valid
// rejected with err.
func memberDataInvalidReason(err error) string {
	if errors.Is(err, errMemberDataV1TooLong) {
		return "v1_too_long"
	}
	return "v1_invalid"
}

// memberPayloadDiffs lists the fields where member differs from payload,
// using the field names of the committee-service member. A nil pointer and
// an empty string are equal, and dates compare by calendar date. It is the
// full-replace check: a payload built from member differs from it only in
// the fields that were changed on purpose.
func memberPayloadDiffs(m *committeeservice.CommitteeMemberFullWithReadonlyAttributes, p *committeeservice.UpdateCommitteeMemberPayload) []string {
	var diffs []string
	str := func(name, a, b string) {
		if a != b {
			diffs = append(diffs, name)
		}
	}
	date := func(name string, a, b *string) {
		str(name, extractDateOnly(strings.TrimSpace(stringPtrToString(a))), extractDateOnly(strings.TrimSpace(stringPtrToString(b))))
	}
	str("username", stringPtrToString(m.Username), stringPtrToString(p.Username))
	// Compared like the member no-op check: trimmed, case-insensitive.
	str("email", strings.ToLower(strings.TrimSpace(stringPtrToString(m.Email))), strings.ToLower(strings.TrimSpace(p.Email)))
	str("first_name", stringPtrToString(m.FirstName), stringPtrToString(p.FirstName))
	str("last_name", stringPtrToString(m.LastName), stringPtrToString(p.LastName))
	str("job_title", stringPtrToString(m.JobTitle), stringPtrToString(p.JobTitle))
	str("linkedin_profile", stringPtrToString(m.LinkedinProfile), stringPtrToString(p.LinkedinProfile))
	str("appointed_by", m.AppointedBy, p.AppointedBy)
	str("status", m.Status, p.Status)

	if (m.Role == nil) != (p.Role == nil) {
		diffs = append(diffs, "role")
	} else if m.Role != nil {
		str("role.name", m.Role.Name, p.Role.Name)
		date("role.start_date", m.Role.StartDate, p.Role.StartDate)
		date("role.end_date", m.Role.EndDate, p.Role.EndDate)
	}

	if (m.Voting == nil) != (p.Voting == nil) {
		diffs = append(diffs, "voting")
	} else if m.Voting != nil {
		str("voting.status", m.Voting.Status, p.Voting.Status)
		date("voting.start_date", m.Voting.StartDate, p.Voting.StartDate)
		date("voting.end_date", m.Voting.EndDate, p.Voting.EndDate)
	}

	if (m.Organization == nil) != (p.Organization == nil) {
		diffs = append(diffs, "organization")
	} else if m.Organization != nil {
		str("organization.id", stringPtrToString(m.Organization.ID), stringPtrToString(p.Organization.ID))
		str("organization.name", stringPtrToString(m.Organization.Name), stringPtrToString(p.Organization.Name))
		str("organization.website", stringPtrToString(m.Organization.Website), stringPtrToString(p.Organization.Website))
	}
	return diffs
}

// memberVerifyDiffs compares the member re-read after a write with the sent
// payload, ignoring what committee-service enrichment may set itself: the
// username (resolved from the email) and a first or last name the payload
// left empty.
func memberVerifyDiffs(m *committeeservice.CommitteeMemberFullWithReadonlyAttributes, p *committeeservice.UpdateCommitteeMemberPayload) []string {
	expected := *p
	expected.Username = m.Username
	if stringPtrToString(p.FirstName) == "" {
		expected.FirstName = m.FirstName
	}
	if stringPtrToString(p.LastName) == "" {
		expected.LastName = m.LastName
	}
	return memberPayloadDiffs(m, &expected)
}

// backfillMemberDataOpts configures a run.
type backfillMemberDataOpts struct {
	fields    []memberDataField
	overwrite bool
	dryRun    bool
	// limit caps writes (would-be writes in a dry run); 0 is unlimited.
	limit    int
	emitRate float64
	// targets are explicit committee/member pairs.
	targets []committeeMemberTarget
	// committees are v2 committee UIDs whose members are all targets.
	committees []string
	// inputDuplicates counts duplicate pairs already dropped by the parser.
	inputDuplicates int
	// wait paces writes; nil uses a limiter at emitRate.
	wait func(context.Context) error
	// readWait paces the store reads: it runs once before every mapping-store,
	// pending-marker and v1-objects read, so the run's total read rate stays
	// at or below its limit whatever the mapping-store mode. nil uses a
	// limiter at memberScopedReadRate, as the scoped member backfill does,
	// since the deployment shares NATS. Committee-service reads are HTTP and
	// are not paced here, as in the scoped member backfill.
	readWait func(context.Context) error
}

// Per-member actions. Skip and failure actions carry a reason after the colon.
const (
	memberDataUpdated     = "updated"
	memberDataWouldUpdate = "would_update"
	memberDataNoop        = "noop"
)

// backfillMemberDataResult summarizes a run.
type backfillMemberDataResult struct {
	dryRun      bool
	overwrite   bool
	fields      []string
	targets     int
	duplicates  int
	updated     int
	wouldUpdate int
	noop        int
	skipped     map[string]int
	failed      map[string]int
	interrupted bool
}

func (r *backfillMemberDataResult) failures() int {
	n := 0
	for _, c := range r.failed {
		n += c
	}
	return n
}

// logFields returns the summary log fields.
func (r *backfillMemberDataResult) logFields() []any {
	out := []any{
		"dry_run", r.dryRun,
		"overwrite", r.overwrite,
		"fields", r.fields,
		"targets", r.targets,
		"duplicates", r.duplicates,
		"updated", r.updated,
		"would_update", r.wouldUpdate,
		"noop", r.noop,
		"interrupted", r.interrupted,
	}
	for _, kv := range []struct {
		prefix string
		m      map[string]int
	}{{"skipped_", r.skipped}, {"failed_", r.failed}} {
		keys := make([]string, 0, len(kv.m))
		for k := range kv.m {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			out = append(out, kv.prefix+k, kv.m[k])
		}
	}
	return out
}

// memberDataOutcome is the result for one member.
type memberDataOutcome struct {
	kind   string // memberDataUpdated, memberDataWouldUpdate, memberDataNoop, "skipped" or "failed"
	reason string // for skipped and failed
	fields []string
	skips  map[string]string
	err    error
	// interrupted is true when a read wait failed because the run context
	// ended; the member is not counted.
	interrupted bool
	// attempted is true when a live run reached the write step for the
	// member, whatever the outcome; it counts toward --limit, so a failure
	// before the request (token, marker) cannot make the run try more members
	// than the limit.
	attempted bool
}

func memberDataSkip(reason string) memberDataOutcome {
	return memberDataOutcome{kind: "skipped", reason: reason}
}

func memberDataFail(reason string, err error) memberDataOutcome {
	return memberDataOutcome{kind: "failed", reason: reason, err: err}
}

// backfillCommitteeMemberData runs the backfill. It returns an error only
// when the run cannot start (no fields, no scope, or a committee listing
// failed); per-member failures are counted in the result.
func backfillCommitteeMemberData(ctx context.Context, opts backfillMemberDataOpts) (*backfillMemberDataResult, error) {
	if len(opts.fields) == 0 {
		return nil, errors.New("no fields selected")
	}
	res := &backfillMemberDataResult{
		dryRun:    opts.dryRun,
		overwrite: opts.overwrite,
		skipped:   map[string]int{},
		failed:    map[string]int{},
	}
	for _, f := range opts.fields {
		res.fields = append(res.fields, f.name)
	}

	targets, duplicates, err := expandMemberDataTargets(ctx, opts.targets, opts.committees)
	if err != nil {
		return nil, err
	}
	if len(targets) == 0 {
		return nil, errors.New("no committee members to process")
	}
	res.targets, res.duplicates = len(targets), duplicates+opts.inputDuplicates

	wait := opts.wait
	if wait == nil {
		emitRate := opts.emitRate
		if emitRate <= 0 {
			emitRate = defaultMemberDataEmitRate
		}
		wait = rate.NewLimiter(rate.Limit(emitRate), 1).Wait
	}
	readWait := opts.readWait
	if readWait == nil {
		readWait = rate.NewLimiter(memberScopedReadRate, 1).Wait
	}

	writes := 0
	for _, target := range targets {
		if ctx.Err() != nil {
			res.interrupted = true
			break
		}
		limitReached := opts.limit > 0 && writes >= opts.limit
		out := backfillOneMemberData(ctx, target, opts, limitReached, wait, readWait)
		if out.interrupted {
			res.interrupted = true
			break
		}

		switch out.kind {
		case memberDataUpdated:
			res.updated++
		case memberDataWouldUpdate:
			res.wouldUpdate++
		case memberDataNoop:
			res.noop++
		case "skipped":
			res.skipped[out.reason]++
		default:
			res.failed[out.reason]++
		}
		if out.attempted || out.kind == memberDataWouldUpdate {
			writes++
		}

		action := out.kind
		if out.reason != "" {
			action += ":" + out.reason
		}
		log := logger.With(
			"committee_uid", target.CommitteeUID,
			"member_uid", target.MemberUID,
			"action", action,
			"fields", out.fields,
			"field_skips", out.skips,
		)
		if out.err != nil {
			log = log.With(errKey, out.err)
		}
		if out.kind == "failed" {
			log.WarnContext(ctx, "backfill-committee-member-data: member")
		} else {
			log.InfoContext(ctx, "backfill-committee-member-data: member")
		}
	}
	if ctx.Err() != nil {
		res.interrupted = true
	}
	return res, nil
}

// expandMemberDataTargets returns the explicit targets plus every member of
// each listed committee, de-duplicated in that order.
func expandMemberDataTargets(ctx context.Context, explicit []committeeMemberTarget, committees []string) ([]committeeMemberTarget, int, error) {
	seen := map[committeeMemberTarget]bool{}
	var out []committeeMemberTarget
	duplicates := 0
	add := func(t committeeMemberTarget) {
		if seen[t] {
			duplicates++
			return
		}
		seen[t] = true
		out = append(out, t)
	}
	for _, t := range explicit {
		add(t)
	}
	for _, committeeUID := range committees {
		listCtx, cancel := context.WithTimeout(ctx, memberDataTimeout)
		members, err := listCommitteeMembersForBackfill(listCtx, committeeUID)
		cancel()
		if err != nil {
			// By type only: the service message can echo request values.
			return nil, 0, fmt.Errorf("list members of committee %s: %s", committeeUID, committeeErrorKind(err))
		}
		for _, m := range members {
			memberUID := stringPtrToString(m.UID)
			if !isLowerUUID(memberUID) {
				logger.With("committee_uid", committeeUID).WarnContext(ctx, "backfill-committee-member-data: committee listing returned a member without a canonical UID, skipping")
				continue
			}
			add(committeeMemberTarget{CommitteeUID: committeeUID, MemberUID: memberUID})
		}
	}
	return out, duplicates, nil
}

// listCommitteeMembersForBackfill lists a committee's members with the
// service principal.
func listCommitteeMembersForBackfill(ctx context.Context, committeeUID string) ([]*committeeservice.CommitteeMemberFullWithReadonlyAttributes, error) {
	token, err := generateCachedJWTToken(ctx, committeeServiceAudience, "")
	if err != nil {
		return nil, err
	}
	members, err := committeeClient.ListCommitteeMembers(ctx, &committeeservice.ListCommitteeMembersPayload{
		BearerToken: &token,
		UID:         committeeUID,
		Version:     "1",
	})
	if err != nil {
		return nil, wrapCommitteeServiceError("failed to list committee members", err)
	}
	return members, nil
}

// backfillOneMemberData processes one member. limitReached means the run has
// used its write budget: a member that would be written is skipped instead.
// readWait runs before every store read (mapping store, pending markers and
// v1-objects), paced on the run context so the per-member timeout does not
// cut a wait short.
func backfillOneMemberData(parent context.Context, target committeeMemberTarget, opts backfillMemberDataOpts, limitReached bool, wait, readWait func(context.Context) error) memberDataOutcome {
	ctx, cancel := context.WithTimeout(parent, memberDataTimeout)
	defer func() { cancel() }()
	committeeUID, memberUID := target.CommitteeUID, target.MemberUID
	paceRead := func() error { return readWait(parent) }
	interrupted := memberDataInterrupted()

	// 1. Current v2 member and its ETag.
	member, etag, err := fetchCommitteeMember(ctx, committeeUID, memberUID)
	if err != nil {
		if isCommitteeServiceNotFound(err) {
			return memberDataSkip("member_not_found")
		}
		return memberDataFail("member_read", errors.New(committeeErrorKind(err)))
	}
	if member == nil {
		return memberDataSkip("member_not_found")
	}
	if got := stringPtrToString(member.CommitteeUID); got != "" && got != committeeUID {
		return memberDataSkip("committee_mismatch")
	}

	// 2. The member's v1 record, which this member must own.
	recordSFID, reason, err := memberDataRecordSFID(ctx, memberUID, paceRead)
	if errors.Is(err, errMemberDataReadWait) {
		return interrupted
	}
	if err != nil {
		return memberDataFail("mapping_read", err)
	}
	if reason != "" {
		return memberDataSkip(reason)
	}
	if paceRead() != nil {
		return interrupted
	}
	owner, err := committeeMemberRecordForwardOwner(ctx, recordSFID, memberUID)
	if err != nil {
		return memberDataFail("mapping_read", err)
	}
	if owner != forwardOwnerSelf {
		return memberDataSkip("forward_not_self")
	}

	// 3. The v1 row.
	row, fields, helperSkips, out := memberDataReadV1Row(ctx, recordSFID, opts.fields, paceRead)
	if out != nil {
		return *out
	}
	if paceRead() != nil {
		return interrupted
	}
	sameCommittee, err := v1RowBelongsToCommittee(ctx, row, committeeUID)
	if err != nil {
		return memberDataFail("mapping_read", err)
	}
	if !sameCommittee {
		return memberDataSkip("v1_committee_mismatch")
	}

	// 4. In-flight writes. A fresh v1→v2 update marker means the live
	// handler is writing this member now; a recent v2→v1 PATCH means the
	// v1-objects replica may not show it yet.
	if out := memberDataInFlight(ctx, memberUID, paceRead); out != nil {
		return *out
	}

	// 5. Change set.
	changes, skips := computeMemberDataChanges(fields, member, row, opts.overwrite)
	for name, reason := range helperSkips {
		skips[name] = reason
	}
	if len(skips) == 0 {
		skips = nil
	}
	changed := make([]string, 0, len(changes))
	for _, c := range changes {
		changed = append(changed, c.field.name)
	}
	if len(changes) == 0 {
		return memberDataOutcome{kind: memberDataNoop, skips: skips}
	}
	if limitReached {
		return memberDataOutcome{kind: "skipped", reason: "limit", fields: changed, skips: skips}
	}
	if opts.dryRun {
		return memberDataOutcome{kind: memberDataWouldUpdate, fields: changed, skips: skips}
	}

	withFields := func(o memberDataOutcome) memberDataOutcome {
		o.fields, o.skips, o.attempted = changed, skips, true
		return o
	}

	// 6. Write: the current record with only the changed fields altered.
	// Never without an ETag: an unconditional full replace could overwrite
	// a concurrent edit made since the read.
	if etag == "" {
		return withFields(memberDataFail("no_etag", errors.New("committee-service returned no ETag")))
	}
	payload := memberToUpdatePayload(member, committeeUID, memberUID, etag)
	for _, c := range changes {
		c.field.set(payload, c.value)
	}
	// No SkipEnrichment: committee-service would then store the member
	// without its avatar (the payload cannot carry one).
	payload.IfMatch = stringToStringPtr(etag)

	// Pace on the run context, not the per-member read timeout, so a low
	// --emit-rate cannot exhaust it; the write gets its own timeout. A stale
	// ETag after a long wait only makes the update fail with a conflict.
	if err := wait(parent); err != nil {
		return withFields(memberDataFail("interrupted", err))
	}
	cancel()
	ctx, cancel = context.WithTimeout(parent, memberDataTimeout)
	defer cancel()

	// 6a. Re-check after the wait. With a low --emit-rate the wait can be
	// long, and a v2→v1 PATCH that lands meanwhile changes v1 and records a
	// recent write without changing the v2 ETag, so the If-Match would not
	// catch it and our marker would drop the echo that corrects it. Re-read
	// the in-flight guards and the v1 row and recompute the change set; any
	// difference skips the member. A skip here counts as a write attempt
	// (attempted), like every outcome past the rate wait.
	if out := memberDataInFlight(ctx, memberUID, paceRead); out != nil {
		if out.interrupted {
			return *out
		}
		return withFields(*out)
	}
	freshRow, freshFields, freshHelperSkips, out := memberDataReadV1Row(ctx, recordSFID, opts.fields, paceRead)
	if out != nil {
		if out.interrupted {
			return *out
		}
		return withFields(*out)
	}
	// A row that became helper-edited during the wait drops the fields that
	// do not allow it, so the change set differs and the member is skipped.
	freshChanges, freshSkips := computeMemberDataChanges(freshFields, member, freshRow, opts.overwrite)
	if !sameMemberDataChanges(changes, freshChanges) ||
		strings.TrimSpace(fmt.Sprint(freshRow["collaboration_name__c"])) != strings.TrimSpace(fmt.Sprint(row["collaboration_name__c"])) {
		return withFields(memberDataSkip("v1_changed_during_wait"))
	}
	// The write goes ahead on the fresh row, so log its field skips: a field
	// the first read skipped as v1_empty may now be v1_edited_by_helper.
	for name, reason := range freshHelperSkips {
		freshSkips[name] = reason
	}
	skips = freshSkips
	if len(skips) == 0 {
		skips = nil
	}

	// The helper's own service principal, never an impersonated v1 editor:
	// committee-service audits this write, and the v1 lastmodifiedbyid did
	// not make it.
	token, err := generateCachedJWTToken(ctx, committeeServiceAudience, "")
	if err != nil {
		return withFields(memberDataFail("token", err))
	}
	payload.BearerToken = &token

	// The v1→v2 marker makes the v2→v1 path drop this write's indexer echo.
	// Without it the echo would reach the member no-op check, which PATCHes
	// v1 with v2's values whenever any other field differs, so this command
	// never writes unmarked.
	if err := putPendingMarker(ctx, markerV1ToV2, markerOpUpdate, markerResourceCommitteeMember, memberUID); err != nil {
		return withFields(memberDataFail("marker_write", err))
	}
	if _, err := committeeClient.UpdateCommitteeMember(ctx, payload); err != nil {
		// Remove the marker only when the write certainly did not happen. A
		// timeout, 5xx or transport error may have committed it, so the
		// marker stays to suppress that echo (it expires on its own).
		if isDefinitiveMemberUpdateFailure(err) {
			deletePendingMarker(context.WithoutCancel(ctx), markerV1ToV2, markerOpUpdate, markerResourceCommitteeMember, memberUID)
		}
		var conflict *committeeservice.ConflictError
		if errors.As(err, &conflict) {
			return withFields(memberDataFail("etag_conflict", errors.New(committeeErrorKind(err))))
		}
		return withFields(memberDataFail("update", errors.New(committeeErrorKind(err))))
	}

	// 7. Verify.
	after, _, err := fetchCommitteeMember(ctx, committeeUID, memberUID)
	if err != nil || after == nil {
		if err == nil {
			err = errors.New("empty member")
		} else {
			err = errors.New(committeeErrorKind(err))
		}
		return withFields(memberDataFail("verify_read", err))
	}
	if diffs := memberVerifyDiffs(after, payload); len(diffs) > 0 {
		return withFields(memberDataFail("verify_mismatch", fmt.Errorf("fields differ after write: %s", strings.Join(diffs, ","))))
	}
	return withFields(memberDataOutcome{kind: memberDataUpdated})
}

// isDefinitiveMemberUpdateFailure reports a committee-service rejection that
// proves the update was not applied: a conflict (stale ETag), bad request,
// forbidden or not found.
func isDefinitiveMemberUpdateFailure(err error) bool {
	var (
		badRequest *committeeservice.BadRequestError
		conflict   *committeeservice.ConflictError
		forbidden  *committeeservice.ForbiddenError
		notFound   *committeeservice.NotFoundError
	)
	return errors.As(err, &badRequest) || errors.As(err, &conflict) || errors.As(err, &forbidden) || errors.As(err, &notFound)
}

// memberDataInterrupted is the outcome of a read wait cut short by the end of
// the run context.
func memberDataInterrupted() memberDataOutcome {
	return memberDataOutcome{kind: "failed", reason: "interrupted", interrupted: true}
}

// memberDataReadV1Row reads the member's v1 row, paced by paceRead, and
// returns the selected fields that may be copied from it. For a row the helper
// last edited, those are the fields with allowHelperEdited; each other field
// is returned in helperSkips as v1_edited_by_helper. A non-nil outcome means
// the member stops there: v1_read, v1_missing, v1_deleted,
// v1_edited_by_helper (no selected field allows such a row), or an
// interrupted wait.
func memberDataReadV1Row(ctx context.Context, recordSFID string, fields []memberDataField, paceRead func() error) (row map[string]any, usable []memberDataField, helperSkips map[string]string, _ *memberDataOutcome) {
	if paceRead() != nil {
		out := memberDataInterrupted()
		return nil, nil, nil, &out
	}
	row, state, err := readV1ObjectState(ctx, "platform-community__c."+recordSFID)
	var out memberDataOutcome
	switch {
	case err != nil:
		out = memberDataFail("v1_read", err)
	case state == v1ObjectMissing:
		out = memberDataSkip("v1_missing")
	case state == v1ObjectDeleted:
		out = memberDataSkip("v1_deleted")
	case !shouldSkipSync(ctx, row):
		return row, fields, nil, nil
	default:
		helperSkips = map[string]string{}
		for _, f := range fields {
			if f.allowHelperEdited {
				usable = append(usable, f)
			} else {
				helperSkips[f.name] = "v1_edited_by_helper"
			}
		}
		if len(usable) > 0 {
			return row, usable, helperSkips, nil
		}
		out = memberDataSkip("v1_edited_by_helper")
	}
	return nil, nil, nil, &out
}

// memberDataInFlight checks for a write in flight: a fresh v1→v2 update
// marker or a recent v2→v1 PATCH record (pending_marker). Each read is paced
// by paceRead. A store error is marker_read. nil means neither is set.
func memberDataInFlight(ctx context.Context, memberUID string, paceRead func() error) *memberDataOutcome {
	var out memberDataOutcome
	if paceRead() != nil {
		out = memberDataInterrupted()
		return &out
	}
	fresh, err := pendingMarkerFresh(ctx, markerV1ToV2, markerOpUpdate, markerResourceCommitteeMember, memberUID)
	if err != nil {
		out = memberDataFail("marker_read", err)
		return &out
	}
	if fresh {
		out = memberDataSkip("pending_marker")
		return &out
	}
	if paceRead() != nil {
		out = memberDataInterrupted()
		return &out
	}
	recent, err := memberDataRecentV1Write(ctx, memberUID)
	if err != nil {
		out = memberDataFail("marker_read", err)
		return &out
	}
	if recent {
		out = memberDataSkip("pending_marker")
		return &out
	}
	return nil
}

// sameMemberDataChanges reports whether two change sets write the same
// fields with the same values.
func sameMemberDataChanges(a, b []memberDataChange) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].field.name != b[i].field.name || a[i].value != b[i].value {
			return false
		}
	}
	return true
}

// memberDataRecentV1Write reports whether this service PATCHed the member in
// v1 within v1MemberWriteFreshness, so the v1-objects replica may not show
// that write yet. Unlike recentV1CommitteeMemberWrite it returns a store
// error instead of treating it as recent, so the member counts as failed
// rather than silently skipped. An unparseable record counts as recent.
func memberDataRecentV1Write(ctx context.Context, memberUID string) (bool, error) {
	entry, err := mappingStore.Get(ctx, v1CommitteeMemberWriteKey(memberUID))
	if errors.Is(err, ErrKeyNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if isTombstonedMapping(entry.Value) {
		return false, nil
	}
	tsPart, _, _ := strings.Cut(strings.TrimSpace(string(entry.Value)), ":")
	ts, err := strconv.ParseInt(tsPart, 10, 64)
	if err != nil {
		return true, nil
	}
	return time.Since(time.Unix(ts, 0)) <= v1MemberWriteFreshness, nil
}

// errMemberDataReadWait reports that a read wait failed because the run
// context ended.
var errMemberDataReadWait = errors.New("read wait interrupted")

// memberDataRecordSFID returns the platform-community__c record SFID of a
// mapped member: the record-sfid companion, else the record field of a legacy
// reverse mapping. A non-empty reason means the member cannot be resolved.
// paceRead runs before each mapping read; its failure is returned as
// errMemberDataReadWait.
func memberDataRecordSFID(ctx context.Context, memberUID string, paceRead func() error) (recordSFID, reason string, err error) {
	if paceRead() != nil {
		return "", "", errMemberDataReadWait
	}
	recordSFID, err = readCommitteeMemberRecordSFIDForDelete(ctx, memberUID)
	if err != nil {
		return "", "", err
	}
	if recordSFID != "" {
		return recordSFID, "", nil
	}
	if paceRead() != nil {
		return "", "", errMemberDataReadWait
	}
	entry, err := getMappingEntryWithRetry(ctx, "committee_member.uid."+memberUID)
	if errors.Is(err, ErrKeyNotFound) {
		return "", "not_mapped", nil
	}
	if err != nil {
		return "", "", fmt.Errorf("read committee member reverse mapping for %s: %w", memberUID, err)
	}
	if isTombstonedMapping(entry.Value) {
		return "", "not_mapped", nil
	}
	_, _, legacyRecord, _, ok := parseCommitteeMemberReverseMapping(strings.TrimSpace(string(entry.Value)))
	if !ok || legacyRecord == "" {
		return "", "no_record_sfid", nil
	}
	return legacyRecord, "", nil
}

// v1RowBelongsToCommittee reports whether the row's collaboration_name__c
// maps (committee.sfid.<id>, as the live v1→v2 handler reads it) to
// committeeUID. A missing, tombstoned or invalid mapping is false; a store
// error is returned.
func v1RowBelongsToCommittee(ctx context.Context, row map[string]any, committeeUID string) (bool, error) {
	collab, _ := row["collaboration_name__c"].(string)
	collab = strings.TrimSpace(collab)
	if collab == "" {
		return false, nil
	}
	entry, err := mappingStore.Get(ctx, "committee.sfid."+collab)
	if errors.Is(err, ErrKeyNotFound) || errors.Is(err, ErrInvalidKey) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read committee mapping: %w", err)
	}
	if isTombstonedMapping(entry.Value) {
		return false, nil
	}
	return strings.TrimSpace(string(entry.Value)) == committeeUID, nil
}

// committeeErrorKind names a committee-service error by type only. Response
// messages can echo request values (such as an email), which this command
// never logs.
func committeeErrorKind(err error) string {
	var (
		badRequest  *committeeservice.BadRequestError
		conflict    *committeeservice.ConflictError
		forbidden   *committeeservice.ForbiddenError
		notFound    *committeeservice.NotFoundError
		internal    *committeeservice.InternalServerError
		unavailable *committeeservice.ServiceUnavailableError
	)
	kinds := []struct {
		name string
		ok   bool
	}{
		{"bad_request", errors.As(err, &badRequest)},
		{"conflict", errors.As(err, &conflict)},
		{"forbidden", errors.As(err, &forbidden)},
		{"not_found", errors.As(err, &notFound)},
		{"internal_server_error", errors.As(err, &internal)},
		{"service_unavailable", errors.As(err, &unavailable)},
		{"timeout", errors.Is(err, context.DeadlineExceeded)},
		{"canceled", errors.Is(err, context.Canceled)},
	}
	for _, k := range kinds {
		if k.ok {
			return "committee-service error: " + k.name
		}
	}
	return "committee-service error: other"
}

// prepareMemberDataInput is the raw flag input of a run.
type prepareMemberDataInput struct {
	fields            string
	overwrite         bool
	committeeMembers  string
	committeeMembersF string
	committees        string
	dryRun            bool
	limit             int
	limitSet          bool
	emitRate          float64
	emitRateSet       bool
}

// prepareBackfillMemberData validates the flags and reads the targets file
// before any configuration or connection is loaded. A run needs at least one
// field and an explicit scope; it never covers every member implicitly.
func prepareBackfillMemberData(in prepareMemberDataInput) (backfillMemberDataOpts, error) {
	fields, err := parseMemberDataFields(in.fields)
	if err != nil {
		return backfillMemberDataOpts{}, err
	}
	targets, err := readCommitteeMemberTargets("committee-members", in.committeeMembers, "committee-members-file", in.committeeMembersF)
	if err != nil {
		return backfillMemberDataOpts{}, err
	}
	var committees []string
	seen := map[string]bool{}
	for _, raw := range strings.Split(in.committees, ",") {
		uid := strings.TrimSpace(raw)
		if uid == "" {
			continue
		}
		if !isLowerUUID(uid) {
			return backfillMemberDataOpts{}, errors.New("--committee: with --backfill-committee-member-data each value must be a canonical lowercase v2 committee UID")
		}
		if !seen[uid] {
			seen[uid] = true
			committees = append(committees, uid)
		}
	}
	if len(targets.Targets) == 0 && len(committees) == 0 {
		return backfillMemberDataOpts{}, errors.New("--backfill-committee-member-data needs a scope: --committee-members, --committee-members-file or --committee")
	}
	limit := 0
	if in.limitSet {
		if in.limit < 0 {
			return backfillMemberDataOpts{}, errors.New("--limit must not be negative")
		}
		limit = in.limit
	}
	emitRate := defaultMemberDataEmitRate
	if in.emitRateSet {
		if in.emitRate <= 0 {
			return backfillMemberDataOpts{}, errors.New("--emit-rate must be greater than zero")
		}
		emitRate = in.emitRate
	}
	return backfillMemberDataOpts{
		fields:     fields,
		overwrite:  in.overwrite,
		dryRun:     in.dryRun,
		limit:      limit,
		emitRate:   emitRate,
		targets:    targets.Targets,
		committees: committees,

		inputDuplicates: targets.Duplicates,
	}, nil
}

// memberDataRejectedFlags are other one-shots' flags that
// --backfill-committee-member-data does not use. They are rejected rather
// than ignored, so an operator cannot believe a run was narrowed when it was
// not.
var memberDataRejectedFlags = []string{
	"relax-committee-settings", "exclude-project", "abandon-hold", "settle-timeout",
	"records", "exclude-stage-prefix", "include-stage-prefix", "allow-formation",
	"check-slugs", "check-committee-names", "force",
}
