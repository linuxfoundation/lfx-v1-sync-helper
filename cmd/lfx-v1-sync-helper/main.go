// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	nats "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"golang.org/x/time/rate"

	projectconstants "github.com/linuxfoundation/lfx-v2-project-service/pkg/constants"
)

const (
	errKey            = "error"
	defaultListenPort = "8080"
	defaultListenBind = "*"
	natsQueue         = "lfx.v1-sync-helper.queue"
	lookupSubject     = "lfx.lookup_v1_mapping"
	// User SFID lookup subjects for resolving v1 platform user SFIDs by username or email.
	lookupUserSFIDByUsernameSubject = "lfx.lookup_v1_user_sfid.by_username"
	lookupUserSFIDByEmailSubject    = "lfx.lookup_v1_user_sfid.by_email"
	// Meeting-invite e-mail lookup subject: an LF username in, the address the
	// person chose for meeting invitations out. Interim until the preference
	// has a v2 store (linuxfoundation/lfx-self-serve-ops#2128).
	lookupUserMeetingEmailByUsernameSubject = "lfx.lookup_v1_user_meeting_email.by_username"
	// Allow a full 65-second committee-event handler to finish before the
	// NATS connection closes. The pod grace period also covers mirror draining.
	gracefulShutdownSeconds = 75
)

var (
	logger     *slog.Logger
	cfg        *Config
	natsConn   *nats.Conn
	jsContext  jetstream.JetStream
	v1KV       jetstream.KeyValue
	mappingsKV jetstream.KeyValue

	// mappingStore is the abstract v1-mappings backing store used by
	// every online (non-backfill) code path and by the one-shot
	// backfills that read/write mappings.
	//
	// mappingStore is nil until a store is assigned (lfx-self-serve-ops#1952):
	//
	//   - One-shot flags: openOneShotMappingStore assigns the
	//     V1_MAPPINGS_STORE_MODE backend (kv | dual | postgres, no schema
	//     apply), and each one-shot exits via exitOneShot, which drains and
	//     closes that store. --backfill-v1-mappings-to-postgres,
	//     --reconcile-project-staff-file and --tombstone-v1-objects do not
	//     use it, so it stays nil for them.
	//   - Long-running service path (no one-shot flag fired):
	//     initMappingStore assigns the mode-configured backend. Dual mode
	//     wraps KV in dualMappingStore which spawns the async mirror worker;
	//     graceful shutdown type-asserts and calls Close() to drain pending
	//     mirrors.
	//
	// See mapping_store.go for the port and V1MappingsStoreMode
	// selection.
	mappingStore MappingStore
)

// needsMappingsKV reports whether the legacy v1-mappings KV bucket must be
// opened: kv and dual modes use it, and so does the one-shot that copies it
// into Postgres. Postgres mode never touches it.
func needsMappingsKV(mode V1MappingsStoreMode, backfillToPG bool) bool {
	return backfillToPG || mode != V1MappingsStoreModePostgres
}

// main parses optional flags and starts the NATS subscribers.
func main() {
	var debug = flag.Bool("d", false, "enable debug logging")
	var port = flag.String("p", "", "health checks port")
	var bind = flag.String("bind", "", "interface to bind on")
	var doBackfillACSProject = flag.Bool("backfill-acs-project", false, "backfill ACS user grants to v2 project settings, then exit")
	var doBackfillACSOrg = flag.Bool("backfill-acs-org", false, "backfill ACS org grants to v2 b2b_org settings, then exit")
	var doBackfillWorkspaces = flag.Bool("backfill-workspaces", false, "backfill legacy workspaces into v2 member-service, then exit")
	var doBackfillCommitteeMemberMappings = flag.Bool("backfill-committee-member-mappings", false, "repair committee-member reverse mappings that store the record sfid instead of the contact SFID, then exit")
	var doBackfillCommitteeMemberNames = flag.Bool("backfill-committee-member-names", false, "populate first_name/last_name on V2 committee members that have no name (members without an LFX account at sync time), then exit")
	var doBackfillCommitteeMemberData = flag.Bool("backfill-committee-member-data", false, "copy the --fields values from v1 onto already-mapped v2 committee members (--committee-members, --committee-members-file and/or --committee scope the run), then exit")
	var memberDataFieldsFlag = flag.String("fields", "", "comma-separated fields to copy from v1 (applicable with --backfill-committee-member-data; known: "+strings.Join(knownMemberDataFields(), ", ")+")")
	var memberDataOverwrite = flag.Bool("overwrite", false, "also replace a v2 value that differs from v1; by default only an empty v2 value is filled (applicable with --backfill-committee-member-data)")
	var committeeMembersFlag = flag.String("committee-members", "", "comma-separated committee_uid:member_uid pairs (applicable with --backfill-committee-member-data)")
	var committeeMembersFile = flag.String("committee-members-file", "", "file of committee_uid:member_uid pairs or JSONL objects with committee_uid and member_uid, one per line; blank and # lines ignored (applicable with --backfill-committee-member-data)")
	var doReconcileCommitteeMemberVoting = flag.Bool("reconcile-committee-member-voting", false, "reconcile V2 committee member voting status into v1 (v2 wins) and backfill missing record-sfid member mappings, then exit")
	var doRepairCommitteeMemberDeletes = flag.Bool("repair-committee-member-deletes", false, "list live v1 committee members whose forward mapping is tombstoned (v2 delete lost, lfx-self-serve-ops#2153) and, on a live run, delete the --records listed in v1, then exit")
	var repairRecords = flag.String("records", "", "comma-separated platform-community__c record SFIDs to delete in v1 (required on a live --repair-committee-member-deletes run)")
	var doBackfillV1MappingsToPG = flag.Bool("backfill-v1-mappings-to-postgres", false, "copy the v1-mappings NATS KV bucket into the Postgres v1_mappings table, then exit (LFXV2-2985)")
	var doBackfillProjects = flag.Bool("backfill-projects", false, "re-emit v1 projects that have no v2 mapping so the running deployment creates them, then exit")
	var doBackfillFormationLeads = flag.Bool("backfill-formation-leads", false, "reconcile Formation Lead in v2 settings for mapped v1 projects, then exit")
	var doBackfillProjectClassifications = flag.Bool("backfill-project-classifications", false, "reconcile v1 industry, technology and technical activity type on mapped v2 projects, then exit")
	var doBackfillCommittees = flag.Bool("backfill-committees", false, "re-emit v1 committees that have no v2 mapping so the running deployment creates them, then exit")
	var doBackfillCommitteeMembers = flag.Bool("backfill-committee-members", false, "re-emit v1 committee members that have no v2 mapping on mapped committees so the running deployment creates them, then exit (lfx-self-serve-ops#2100)")
	var relaxCommitteeSettings = flag.Bool("relax-committee-settings", false, "turn off enable_voting/business_email_required on a committee while its blocked members are re-emitted, then restore them (applicable with --backfill-committee-members)")
	var committeeFilter = flag.String("committee", "", "comma-separated committee SFIDs (15 or 18 chars) or v2 UIDs to process exclusively (applicable with --backfill-committee-members; v2 UIDs only with --backfill-committee-member-data)")
	var excludeProject = flag.String("exclude-project", "", "comma-separated project SFIDs (15 or 18 chars) whose committees are skipped, by the committee's own v1 project (applicable with --backfill-committee-members)")
	var abandonHold = flag.String("abandon-hold", "", "comma-separated committee v2 UIDs whose unrestored settings hold is marked restored without writing v2, after an operator has fixed the committee's settings by hand; refuses while v2 is unreadable or differs from the recorded originals unless --force; does nothing else and takes no other member-backfill flag (applicable with --backfill-committee-members; --dry-run only reports)")
	var settleTimeout = flag.Duration("settle-timeout", defaultMemberSettleTimeout, "how long to wait for each committee's re-emitted members to get a mapping (applicable with --backfill-committee-members)")
	var excludeStagePrefix = flag.String("exclude-stage-prefix", "", "comma-separated, case-insensitive project_status__c prefixes to exclude (applicable with --backfill-projects)")
	var includeStagePrefix = flag.String("include-stage-prefix", "", "comma-separated, case-insensitive project_status__c prefixes to include exclusively (applicable with --backfill-projects)")
	var reconcileProjectStaffFile = flag.String("reconcile-project-staff-file", "", "compare executive director / program manager between v2 and v1 for the project UIDs listed in a file (one per line, at most 1000), then exit; report-only unless --apply-project-staff")
	var projectStaffReportPath = flag.String("project-staff-report", "", "new file (must not exist, created 0600) for the identity-redacted project staff report; required for a report-only run (applicable with --reconcile-project-staff-file)")
	var applyProjectStaff = flag.Bool("apply-project-staff", false, "PATCH v1 for the roles approved in --project-staff-approved-plan (applicable with --reconcile-project-staff-file)")
	var projectStaffApprovedPlan = flag.String("project-staff-approved-plan", "", "reviewed project staff report with per-role approvals; required with --apply-project-staff")
	var emitRate = flag.Float64("emit-rate", 2.0, "maximum record re-emits (or v1 PATCHes) per second (applicable with --backfill-projects, --backfill-committees, --backfill-committee-members, --reconcile-committee-member-voting, --repair-committee-member-deletes, --tombstone-v1-objects, and --apply-project-staff; v2 member updates for --backfill-committee-member-data, where it defaults to 1 unless passed)")
	var allowFormation = flag.Bool("allow-formation", false, "allow formation-staged projects in the same run as non-formation projects (applicable with --backfill-projects)")
	var checkSlugs = flag.Bool("check-slugs", false, "skip candidates whose slug already resolves to a v2 project (applicable with --backfill-projects)")
	var checkCommitteeNames = flag.Bool("check-committee-names", false, "skip candidates whose project UID + name already resolves to a v2 committee via lfx.committee-api.name_to_uid (applicable with --backfill-committees)")
	var forceBackfill = flag.Bool("force", false, "bypass the minimum-mappings safety floor (applicable with --backfill-projects and --backfill-committees), or abandon a settings hold whose v2 settings are unreadable or differ from its recorded originals (applicable with --abandon-hold)")
	var syncUser = flag.String("sync-user", "", "sync profile and alternate emails for a single user by username, then exit")
	var syncUsersFile = flag.String("sync-users-file", "", "sync profile and alternate emails for each username listed in a file (one per line), then exit")
	var migrateMeetingEmailFile = flag.String("migrate-meeting-email-file", "", "copy each listed user's v1 meeting-invitation e-mail preference to Auth0 user_metadata.meeting_email (one username per line), then exit; run before the auth-service user replica is enabled")
	var syncCommittee = flag.String("sync-committee", "", "sync a single committee from v2 to v1 by its v2 UID (repairs a committee with no committee.uid.* mapping at all), then exit")
	var syncCommitteeMembersFlag = flag.String("sync-committee-members", "", "re-run the v2 to v1 sync for the listed committee members, as comma-separated committee_uid:member_uid pairs (one-shot repair, lfx-self-serve-ops#386), then exit")
	var syncCommitteeMembersFile = flag.String("sync-committee-members-file", "", "file of committee members to sync, one committee_uid:member_uid pair or {\"committee_uid\",\"member_uid\"} JSON object per line; # comments and blank lines ignored (combined with --sync-committee-members)")
	var dryRun = flag.Bool("dry-run", false, "log changes without writing them (applicable with --backfill-*, --reconcile-committee-member-voting, --repair-committee-member-deletes, --tombstone-v1-objects, --sync-user, --sync-users-file, --migrate-meeting-email-file, --sync-committee, and --sync-committee-members; rejected with --apply-project-staff)")
	var backfillLimit = flag.Int("limit", 1000, "maximum number of records to process per backfill run: projects for --backfill-projects, committees for --backfill-committees and --backfill-committee-members, writes for --tombstone-v1-objects (0 = unlimited; --backfill-projects, --backfill-committees, --backfill-committee-members and --tombstone-v1-objects are unlimited unless --limit is passed)")
	var doTombstoneV1Objects = flag.Bool("tombstone-v1-objects", false, "mark the --tombstone-input platform-community__c keys in v1-objects deleted (the handleWALDelete marker) after checking each has no member mapping and no v1 row; dry run lists the plan, a live run needs it in --tombstone-plan, then exit (lfx-self-serve-ops#2100)")
	var tombstoneInput = flag.String("tombstone-input", "", "JSONL file, one {\"sfid\": ..., \"deleted_at\": ...} per key (applicable with --tombstone-v1-objects)")
	var tombstonePrefixFlag = flag.String("tombstone-prefix", tombstonePrefix, "v1-objects key prefix; only platform-community__c is accepted (applicable with --tombstone-v1-objects)")
	var tombstonePlan = flag.String("tombstone-plan", "", "saved log of the reviewed --tombstone-v1-objects --dry-run; required on a live run (applicable with --tombstone-v1-objects)")
	var requireAuditDelete = flag.Bool("require-audit-delete", true, "require a v1 audit-log COMMITTEEMEMBER DELETE within 1s of deleted_at; set false only in dev for synthetic keys; a live run must match its plan (applicable with --tombstone-v1-objects)")
	var auth0Rate = flag.Float64("auth0-rate", defaultAuth0RateLimit, "users per second to pace the --sync-users-file and --migrate-meeting-email-file loops")

	flag.Usage = func() {
		flag.PrintDefaults()
		os.Exit(2)
	}
	flag.Parse()

	// Apply the pacing override before any one-shot loop consumes a token.
	if *auth0Rate <= 0 {
		slog.Error("--auth0-rate must be greater than zero")
		os.Exit(1)
	}
	auth0RateLimiter.SetLimit(rate.Limit(*auth0Rate))

	// --limit defaults to 1000 for the user backfills; --backfill-projects
	// needs a default of unlimited (0) since the acceptance criterion is
	// that every unmapped v1 project is created in one run, so only treat
	// --limit as project-scoped when the operator explicitly passed it.
	limitExplicitlySet := false
	emitRateExplicitlySet := false
	flag.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "limit":
			limitExplicitlySet = true
		case "emit-rate":
			emitRateExplicitlySet = true
		}
	})

	if *abandonHold != "" && !*doBackfillCommitteeMembers {
		slog.Error("--abandon-hold requires --backfill-committee-members")
		os.Exit(1)
	}
	// --abandon-hold does nothing else in its run, so a member-backfill flag
	// passed with it would be silently ignored (e.g. --committee would not
	// scope the abandon). Reject them instead.
	if *abandonHold != "" {
		if ignored := setFlagsAmong(memberBackfillRunFlags); len(ignored) > 0 {
			slog.Error("--abandon-hold cannot be combined with other --backfill-committee-members flags", "flags", ignored)
			os.Exit(1)
		}
	}

	// A --sync-committee-members flag that was passed is a request even when
	// its value is empty (an empty target-list variable in a script): it
	// must reach the input check and exit 2, not fall through to the
	// normal service.
	syncMembersFlagsSet := setFlagsAmong([]string{"sync-committee-members", "sync-committee-members-file"})
	syncMembersRequested := len(syncMembersFlagsSet) > 0

	// Enforce mutual exclusion across all one-shot flags.
	oneShotCount := 0
	staffOpts := projectStaffReconcileOptions{
		selectionPath:    *reconcileProjectStaffFile,
		reportPath:       *projectStaffReportPath,
		apply:            *applyProjectStaff,
		approvedPlanPath: *projectStaffApprovedPlan,
		dryRun:           *dryRun,
		emitRate:         *emitRate,
	}
	for _, b := range []bool{*doBackfillACSProject, *doBackfillACSOrg, *doBackfillWorkspaces, *syncUser != "", *syncUsersFile != "", *migrateMeetingEmailFile != "", *syncCommittee != "", syncMembersRequested, *doBackfillCommitteeMemberMappings, *doBackfillCommitteeMemberNames, *doBackfillCommitteeMemberData, *doReconcileCommitteeMemberVoting, *doRepairCommitteeMemberDeletes, *doBackfillV1MappingsToPG, *doBackfillProjects, *doBackfillFormationLeads, *doBackfillProjectClassifications, *doBackfillCommittees, *doBackfillCommitteeMembers, *doTombstoneV1Objects, staffOpts.requested()} {
		if b {
			oneShotCount++
		}
	}
	if oneShotCount > 1 {
		fmt.Fprintln(os.Stderr, "error: one-shot --backfill-*, --reconcile-*, --sync-user, --sync-users-file, --migrate-meeting-email-file, --sync-committee, and --sync-committee-members modes are mutually exclusive")
		os.Exit(2)
	}
	if *repairRecords != "" && !*doRepairCommitteeMemberDeletes {
		fmt.Fprintln(os.Stderr, "error: --records is only valid with --repair-committee-member-deletes")
		os.Exit(2)
	}

	// --backfill-committee-member-data validates its fields and scope before
	// any configuration or connection is loaded.
	var memberDataOpts backfillMemberDataOpts
	if *doBackfillCommitteeMemberData {
		// Other commands' scoping and behaviour flags would be silently
		// ignored (e.g. --exclude-project would not exclude anything).
		if stray := setFlagsAmong(memberDataRejectedFlags); len(stray) > 0 {
			fmt.Fprintf(os.Stderr, "error: %s not valid with --backfill-committee-member-data\n", strings.Join(stray, ", "))
			os.Exit(2)
		}
		var err error
		memberDataOpts, err = prepareBackfillMemberData(prepareMemberDataInput{
			fields:            *memberDataFieldsFlag,
			overwrite:         *memberDataOverwrite,
			committeeMembers:  *committeeMembersFlag,
			committeeMembersF: *committeeMembersFile,
			committees:        *committeeFilter,
			dryRun:            *dryRun,
			limit:             *backfillLimit,
			limitSet:          limitExplicitlySet,
			emitRate:          *emitRate,
			emitRateSet:       emitRateExplicitlySet,
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "error: %v\n", err)
			os.Exit(2)
		}
	} else if stray := setFlagsAmong([]string{"fields", "overwrite", "committee-members", "committee-members-file"}); len(stray) > 0 {
		fmt.Fprintf(os.Stderr, "error: %s only valid with --backfill-committee-member-data\n", strings.Join(stray, ", "))
		os.Exit(2)
	}

	// --sync-committee-members validates its input before any configuration
	// or connection is loaded, so a malformed pair or UID touches nothing.
	var memberTargets committeeMemberTargets
	if syncMembersRequested {
		if slices.Contains(syncMembersFlagsSet, "--sync-committee-members-file") && *syncCommitteeMembersFile == "" {
			fmt.Fprintln(os.Stderr, "error: --sync-committee-members-file is empty")
			os.Exit(2)
		}
		var err error
		memberTargets, err = readSyncCommitteeMemberTargets(*syncCommitteeMembersFlag, *syncCommitteeMembersFile)
		if err != nil {
			fmt.Fprintf(os.Stderr, "error: %v\n", err)
			os.Exit(2)
		}
	}

	if !*doTombstoneV1Objects {
		if stray := setFlagsAmong([]string{"tombstone-input", "tombstone-prefix", "tombstone-plan", "require-audit-delete"}); len(stray) > 0 {
			fmt.Fprintf(os.Stderr, "error: %s only valid with --tombstone-v1-objects\n", strings.Join(stray, ", "))
			os.Exit(2)
		}
	}

	// --tombstone-v1-objects validates its input and, on a live run, the
	// reviewed plan (including plan_audit_mismatch) before any configuration
	// or connection is loaded, so a refused run touches nothing.
	var tombRun *tombstoneRun
	if *doTombstoneV1Objects {
		tombLimit := 0
		if limitExplicitlySet {
			tombLimit = *backfillLimit
		}
		var err error
		tombRun, err = prepareTombstoneV1Objects(tombstoneOptions{
			inputPath:          *tombstoneInput,
			planPath:           *tombstonePlan,
			prefix:             *tombstonePrefixFlag,
			dryRun:             *dryRun,
			requireAuditDelete: *requireAuditDelete,
			emitRate:           *emitRate,
			limit:              tombLimit,
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "error: %v\n", err)
			os.Exit(2)
		}
	}

	// --reconcile-project-staff-file validates its flags, selection file and
	// approved plan before any configuration or client is loaded, so a bad
	// input never reaches NATS, Postgres or an API.
	var staffInput *projectStaffReconcileInput
	if staffOpts.requested() {
		var err error
		staffInput, err = prepareProjectStaffReconcile(staffOpts)
		if err != nil {
			fmt.Fprintf(os.Stderr, "error: %v\n", err)
			os.Exit(2)
		}
	}

	// Initialize a default logger early so init functions can log errors.
	logger = slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{}))
	slog.SetDefault(logger)

	// --backfill-committee-member-mappings, --backfill-v1-mappings-to-postgres,
	// --backfill-projects, and --backfill-committees only need NATS KV and the
	// v1-mappings store fields (Postgres in dual and postgres mode, and always
	// for the v1-mappings backfill); skip full config and API client init.
	// Every other mode, including --backfill-acs-project, --backfill-acs-org,
	// --backfill-committee-member-names and --reconcile-committee-member-voting,
	// needs full config and the JWT, Goa and v1 API clients.
	// --reconcile-committee-member-voting, --repair-committee-member-deletes
	// and --backfill-committee-member-data never read the v1 platform database or call the Auth0 Management API, so
	// they skip those two clients and the Job pod does not need their
	// credentials.
	// --backfill-committee-members reads v2 committee settings and v1
	// organizations from the v1 platform database, but never calls the v1 API
	// or the Auth0 Management API, so it skips those two clients.
	// --reconcile-project-staff-file resolves staff contacts in the v1
	// platform database but never calls the Auth0 Management API, so it skips
	// only that client.
	var err error
	if *doTombstoneV1Objects {
		// Minimal config plus the v1 database and USE_MSGPACK; no JWT, Goa,
		// v1 API or Auth0 clients.
		cfg = LoadTombstoneConfig()
		tombRun.opts.useMsgpack = cfg.UseMsgpack
		if err := initV1DB(context.Background(), cfg); err != nil {
			logger.With(errKey, err).Error("error initializing v1 platform database connection")
			os.Exit(1)
		}
	} else if *doBackfillCommitteeMemberMappings || *doBackfillV1MappingsToPG || *doBackfillProjects || *doBackfillCommittees {
		cfg = LoadMinimalConfig()
	} else {
		cfg, err = LoadConfig()
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error loading configuration: %v\n", err)
			os.Exit(1)
		}
		// Reject an approved plan made against another gateway before any
		// client is initialized.
		if staffInput != nil {
			if err := staffInput.checkGateway(cfg.LFXAPIGateway); err != nil {
				fmt.Fprintf(os.Stderr, "error: %v\n", err)
				os.Exit(2)
			}
		}
		if !*doReconcileCommitteeMemberVoting && !*doRepairCommitteeMemberDeletes && !*doBackfillFormationLeads && !*doBackfillProjectClassifications && !*doBackfillCommitteeMemberData {
			if err := initV1DB(context.Background(), cfg); err != nil {
				logger.With(errKey, err).Error("error initializing v1 platform database connection")
				os.Exit(1)
			}
		}
		if err := initJWTClient(cfg); err != nil {
			logger.With(errKey, err).Error("error initializing JWT client")
			os.Exit(1)
		}
		if err := initGoaClients(cfg); err != nil {
			logger.With(errKey, err).Error("error initializing Goa clients")
			os.Exit(1)
		}
		if !*doBackfillFormationLeads && !*doBackfillProjectClassifications && !*doBackfillCommitteeMembers && !*doBackfillCommitteeMemberData {
			if err := initV1Client(cfg); err != nil {
				logger.With(errKey, err).Error("error initializing v1 client")
				os.Exit(1)
			}
		}
		// --sync-committee-members never reaches the Auth0 user handlers.
		if !*doReconcileCommitteeMemberVoting && !*doRepairCommitteeMemberDeletes && staffInput == nil && !*doBackfillFormationLeads && !*doBackfillProjectClassifications && !*doBackfillCommitteeMembers && len(memberTargets.Targets) == 0 && !*doBackfillCommitteeMemberData {
			if err := initAuth0MgmtClient(cfg); err != nil {
				logger.With(errKey, err).Error("error initializing Auth0 Management API client")
				os.Exit(1)
			}
		}
	}

	// Reinitialize logger with debug options if requested.
	if cfg.Debug || *debug {
		logger = slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
			Level:     slog.LevelDebug,
			AddSource: true,
		}))
		slog.SetDefault(logger)
	}

	// Apply defaults for port/bind from config if not set via flags.
	if *port == "" {
		*port = cfg.Port
	}
	if *bind == "" {
		*bind = cfg.Bind
	}
	if *port == "" {
		*port = defaultListenPort
	}
	if *bind == "" {
		*bind = defaultListenBind
	}

	// Support GET/POST monitoring "ping".
	http.HandleFunc("/livez", func(w http.ResponseWriter, _ *http.Request) {
		// This always returns as long as the service is still running. As this
		// endpoint is expected to be used as a Kubernetes liveness check, this
		// service must likewise self-detect non-recoverable errors and
		// self-terminate.
		fmt.Fprintf(w, "OK\n") //nolint:errcheck
	})

	// Basic health check.
	http.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if natsConn == nil {
			http.Error(w, "no NATS connection", http.StatusServiceUnavailable)
			return
		}
		if !natsConn.IsConnected() || natsConn.IsDraining() {
			http.Error(w, "NATS connection not ready", http.StatusServiceUnavailable)
			return
		}
		// In postgres-only mode the pod cannot serve any mapping
		// read/write without a live Postgres connection, so a
		// dead-pool pod must fail readiness so the Service stops
		// routing to it. Dual mode is deliberately NATS-authoritative
		// (Postgres is a best-effort shadow) so a PG outage does NOT
		// affect readiness there; the diff-scan tooling catches the
		// resulting drift before cutover.
		if cfg != nil && cfg.V1MappingsStoreMode == V1MappingsStoreModePostgres && pgPool != nil {
			pingCtx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
			defer cancel()
			if err := pgPool.Ping(pingCtx); err != nil {
				http.Error(w, "Postgres not ready: "+err.Error(), http.StatusServiceUnavailable)
				return
			}
		}
		fmt.Fprintf(w, "OK\n") //nolint:errcheck
	})

	// Add an http listener for health checks. This server does NOT participate
	// in the graceful shutdown process; we want it to stay up until the process
	// is killed, to avoid liveness checks failing during the graceful shutdown.
	var addr string
	if *bind == "*" {
		addr = ":" + *port
	} else {
		addr = *bind + ":" + *port
	}
	httpServer := &http.Server{
		Addr:              addr,
		Handler:           http.DefaultServeMux,
		ReadHeaderTimeout: 3 * time.Second,
	}
	go func() {
		err := httpServer.ListenAndServe()
		if err != nil && err != http.ErrServerClosed {
			logger.With(errKey, err).Error("http listener error")
			os.Exit(1)
		}
	}()

	// Create a wait group which is used to wait while draining (gracefully
	// closing) a connection.
	gracefulCloseWG := sync.WaitGroup{}

	// Support graceful shutdown. signal.NotifyContext wires SIGINT /
	// SIGTERM directly to the process-wide context — this way the
	// one-shot backfills (which run long-running scans and exit
	// before the normal `<-done>` service loop is reached) observe a
	// kubectl-driven cancellation and clean up on their own,
	// including the deferred staging-table DROP in
	// backfill_v1_mappings_pg.go. The long-running service path also
	// exits when ctx is cancelled via the shared done channel.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	done := make(chan os.Signal, 1)
	signal.Notify(done, os.Interrupt, syscall.SIGINT, syscall.SIGTERM)

	// Create NATS connection.
	gracefulCloseWG.Add(1)
	natsConn, err = nats.Connect(
		cfg.NATSURL,
		nats.DrainTimeout(gracefulShutdownSeconds*time.Second),
		nats.ErrorHandler(func(_ *nats.Conn, s *nats.Subscription, err error) {
			if s != nil {
				logger.With(errKey, err, "subject", s.Subject, "queue", s.Queue).Error("async NATS error")
			} else {
				logger.With(errKey, err).Error("async NATS error outside subscription")
			}
		}),
		nats.ClosedHandler(func(nc *nats.Conn) {
			if ctx.Err() != nil {
				// If our parent background context has already been canceled, this is
				// a graceful shutdown. Decrement the wait group but do not exit, to
				// allow other graceful shutdown steps to complete.
				gracefulCloseWG.Done()
				return
			}
			// Otherwise, max reconnect attempts have been exhausted or the
			// server closed the connection with a protocol error. Log the last
			// error so the cause is visible, then exit.
			logger.With(errKey, nc.LastError()).Error("NATS connection closed outside graceful shutdown; exiting")
			// Send a synthetic interrupt and give any graceful-shutdown tasks 5
			// seconds to clean up.
			done <- os.Interrupt
			time.Sleep(5 * time.Second)
			// Exit with an error instead of decrementing the wait group.
			os.Exit(1)
		}),
	)
	if err != nil {
		logger.With(errKey, err).Error("error creating NATS client")
		os.Exit(1)
	}

	// Create JetStream context
	jsContext, err = jetstream.New(natsConn)
	if err != nil {
		logger.With(errKey, err).Error("error creating JetStream context")
		os.Exit(1)
	}

	// Create KV bucket connections for v1 objects (from Meltano)
	v1KV, err = jsContext.KeyValue(ctx, v1ObjectsBucket)
	if err != nil {
		logger.With(errKey, err).Error("error accessing v1-objects KV bucket")
		os.Exit(1)
	}
	// Reject over-long or malformed keys before any NATS operation, so no
	// message can make the helper emit a subject the server closes the
	// connection over (lfx-self-serve-ops#1933).
	v1KV = newBoundedKV(v1KV)

	// The legacy v1-mappings KV bucket is opened only when something reads or
	// writes it: kv and dual modes, and the one-shot that copies it into
	// Postgres. In postgres mode the bucket may be absent, so it is neither
	// opened nor required (lfx-self-serve-ops#1952).
	if needsMappingsKV(cfg.V1MappingsStoreMode, *doBackfillV1MappingsToPG) {
		mappingsKV, err = jsContext.KeyValue(ctx, v1MappingsBucket)
		if err != nil {
			logger.With(errKey, err).Error("error accessing v1-mappings KV bucket")
			os.Exit(1)
		}
		mappingsKV = newBoundedKV(mappingsKV)
	} else {
		logger.With("mode", string(cfg.V1MappingsStoreMode)).Info("v1-mappings KV bucket not opened")
	}

	// One-shot jobs read and write the same v1-mappings backend as the
	// deployment: in postgres mode the KV bucket is no longer written, so a
	// KV-backed one-shot would read stale mappings (re-emitting records that
	// are already mapped) and write where the service never reads.
	// openOneShotMappingStore follows V1_MAPPINGS_STORE_MODE without applying
	// schema. --reconcile-project-staff-file and --tombstone-v1-objects open
	// their own read-only reader, and --backfill-v1-mappings-to-postgres
	// copies the KV bucket by design, so none of them uses the one-shot store.
	// mappingStore stays nil until a store is opened; the long-running service
	// path wires its store with initMappingStore after every one-shot branch
	// has exited.
	mappingStore = nil
	closeOneShotStore := func() {}
	if oneShotCount > 0 && staffInput == nil && !*doBackfillV1MappingsToPG && !*doTombstoneV1Objects {
		store, closeStore, err := openOneShotMappingStore(ctx, cfg, mappingsKV)
		if err != nil {
			logger.With(errKey, err, "mode", string(cfg.V1MappingsStoreMode)).Error("error initializing v1-mappings store")
			os.Exit(1)
		}
		mappingStore, closeOneShotStore = store, closeStore
		logger.With("mode", string(cfg.V1MappingsStoreMode)).Info("v1-mappings store initialized for one-shot")
	}
	// exitOneShot drains the dual-mode mirror queue and closes the Postgres
	// pool before exiting, since os.Exit skips deferred calls.
	exitOneShot := func(code int) {
		closeOneShotStore()
		os.Exit(code)
	}

	// Handle --backfill-acs-project flag: populate v2 project settings from ACS grants, then exit.
	if *doBackfillACSProject {
		logger.With("dry_run", *dryRun).Info("starting ACS project grants backfill")
		if err := backfillACSProjectGrants(ctx, *dryRun); err != nil {
			logger.With(errKey, err).Error("error during ACS project grants backfill")
			exitOneShot(1)
		}
		logger.Info("ACS project grants backfill completed successfully")
		exitOneShot(0)
	}
	if *doBackfillFormationLeads {
		result, err := backfillFormationLeads(ctx, *dryRun, *backfillLimit, *emitRate)
		logger.With("scanned", result.scanned, "mapped", result.mapped, "changed", result.changed,
			"updated", result.updated, "skipped", result.skipped, "v2_only_conflicts", result.v2Only,
			"errors", result.errors, "dry_run", *dryRun).
			Info("formation lead backfill summary")
		if err != nil {
			logger.With(errKey, err).Error("formation lead backfill failed")
			exitOneShot(1)
		}
		exitOneShot(0)
	}

	// Handle --backfill-projects flag: re-emit v1 projects with no v2 mapping
	// so the running deployment's KV consumer creates them, then exit.
	if *doBackfillProjects {
		projectLimit := *backfillLimit
		if !limitExplicitlySet {
			projectLimit = 0
		}
		opts := backfillProjectsOptions{
			dryRun:               *dryRun,
			limit:                projectLimit,
			emitRate:             *emitRate,
			excludeStagePrefixes: parseStagePrefixList(*excludeStagePrefix),
			includeStagePrefixes: parseStagePrefixList(*includeStagePrefix),
			allowFormation:       *allowFormation,
			checkSlugs:           *checkSlugs,
			force:                *forceBackfill,
		}
		logger.With("dry_run", *dryRun, "emit_rate", *emitRate, "limit", projectLimit).Info("starting project backfill")
		res, err := backfillProjects(ctx, opts)
		if err != nil {
			logger.With(errKey, err).Error("error during project backfill")
			exitOneShot(1)
		}
		logger.With(res.logFields()...).Info("project backfill completed successfully")
		exitOneShot(0)
	}
	if *doBackfillProjectClassifications {
		result, err := backfillProjectClassifications(ctx, *dryRun, *backfillLimit, *emitRate)
		logger.With("scanned", result.scanned, "mapped", result.mapped, "changed", result.changed,
			"updated", result.updated, "skipped", result.skipped, "v2_only_conflicts", result.v2Only,
			"errors", result.errors, "dry_run", *dryRun).
			Info("project classification backfill summary")
		if err != nil {
			logger.With(errKey, err).Error("project classification backfill failed")
			exitOneShot(1)
		}
		exitOneShot(0)
	}

	// Handle --backfill-committees flag: re-emit v1 committees with no v2
	// mapping so the running deployment's KV consumer creates them, then exit.
	if *doBackfillCommittees {
		committeeLimit := *backfillLimit
		if !limitExplicitlySet {
			committeeLimit = 0
		}
		opts := backfillCommitteesOptions{
			dryRun:              *dryRun,
			limit:               committeeLimit,
			emitRate:            *emitRate,
			checkCommitteeNames: *checkCommitteeNames,
			force:               *forceBackfill,
		}
		logger.With(
			"dry_run", *dryRun, "emit_rate", *emitRate, "limit", committeeLimit,
			"check_committee_names", *checkCommitteeNames,
		).Info("starting committee backfill")
		res, err := backfillCommittees(ctx, opts)
		if err != nil {
			logger.With(errKey, err).Error("error during committee backfill")
			exitOneShot(1)
		}
		logger.With(res.logFields()...).Info("committee backfill completed successfully")
		exitOneShot(0)
	}

	// Handle --backfill-committee-members flag: re-emit unmapped v1 members of
	// mapped committees, relaxing blocking committee settings if asked, then exit.
	if *doBackfillCommitteeMembers {
		memberLimit := *backfillLimit
		if !limitExplicitlySet {
			memberLimit = 0
		}
		opts := backfillCommitteeMembersOptions{
			dryRun:          *dryRun,
			relaxSettings:   *relaxCommitteeSettings,
			committees:      parseStagePrefixList(*committeeFilter),
			excludeProjects: parseStagePrefixList(*excludeProject),
			limit:           memberLimit,
			emitRate:        *emitRate,
			settleTimeout:   *settleTimeout,
		}
		// This backfill reads and writes the mappings the live service uses
		// (member mappings it waits for, and the settings holds its guards
		// read) through the shared one-shot store opened above for
		// V1_MAPPINGS_STORE_MODE. A dry run writes nothing to it.
		if *abandonHold != "" {
			uids := parseStagePrefixList(*abandonHold)
			logger.With("dry_run", *dryRun, "force", *forceBackfill, "committee_uids", uids, "v1_mappings_store_mode", cfg.V1MappingsStoreMode).
				Info("abandoning committee settings holds")
			if err := abandonCommitteeSettingsHolds(ctx, uids, *dryRun, *forceBackfill); err != nil {
				logger.With(errKey, err).Error("error abandoning committee settings holds")
				exitOneShot(1)
			}
			exitOneShot(0)
		}
		// --committee reads only those committees' rows (member record
		// SFIDs from the v1 database, then direct v1-objects Gets); without
		// it the whole platform-community__c keyspace is scanned.
		memberSource := memberSourceScan
		if len(opts.committees) > 0 {
			memberSource = memberSourceV1DB
		}
		logger.With(
			"dry_run", *dryRun, "relax_committee_settings", *relaxCommitteeSettings, "committees", opts.committees, "member_source", memberSource,
			"exclude_projects", opts.excludeProjects, "limit", memberLimit, "emit_rate", *emitRate, "settle_timeout", *settleTimeout,
			"v1_mappings_store_mode", cfg.V1MappingsStoreMode,
		).Info("starting committee member backfill")
		_, err = backfillCommitteeMembers(ctx, opts)
		if err != nil {
			logger.With(errKey, err).Error("error during committee member backfill")
			exitOneShot(1)
		}
		exitOneShot(0)
	}

	// Handle --backfill-acs-org flag: populate v2 b2b_org settings from ACS org grants, then exit.
	if *doBackfillACSOrg {
		logger.With("dry_run", *dryRun).Info("starting ACS org grants backfill")
		if err := backfillACSOrgGrants(ctx, *dryRun); err != nil {
			logger.With(errKey, err).Error("error during ACS org grants backfill")
			exitOneShot(1)
		}
		logger.Info("ACS org grants backfill completed successfully")
		exitOneShot(0)
	}

	// Handle --sync-user flag: sync profile and alternate emails for a single user, then exit.
	if *syncUser != "" {
		logger.With("username", *syncUser, "dry_run", *dryRun).Info("starting single-user sync")
		if err := syncSingleUser(ctx, *syncUser, *dryRun); err != nil {
			logger.With(errKey, err).Error("error during single-user sync")
			exitOneShot(1)
		}
		exitOneShot(0)
	}

	// Handle --sync-users-file flag: batch sync from a file of usernames.
	if *syncUsersFile != "" {
		logger.With("file", *syncUsersFile, "dry_run", *dryRun).Info("starting batch user sync from file")
		result, err := syncUsersFromFile(ctx, *syncUsersFile, *dryRun)
		if err != nil {
			logger.With(errKey, err).Error("error during batch user sync")
			exitOneShot(1)
		}
		logger.With(
			"users_processed", result.processed,
			"users_succeeded", result.succeeded,
			"users_failed", result.failed,
		).Info("batch user sync completed")
		if result.failed > 0 {
			exitOneShot(1)
		}
		exitOneShot(0)
	}

	// Handle --migrate-meeting-email-file: copy the v1 meeting-invitation
	// preference to Auth0 for a file of usernames, then exit.
	if *migrateMeetingEmailFile != "" {
		logger.With("file", *migrateMeetingEmailFile, "dry_run", *dryRun, "auth0_rate", *auth0Rate).
			Info("starting meeting email migration from file")
		res, err := migrateMeetingEmailsFromFile(ctx, *migrateMeetingEmailFile, *dryRun)
		logger.With(res.logFields()...).With("dry_run", *dryRun).Info("meeting email migration summary")
		if err != nil {
			logger.With(errKey, err).Error("error during meeting email migration")
			exitOneShot(1)
		}
		if res.failed > 0 {
			exitOneShot(1)
		}
		exitOneShot(0)
	}

	// Handle --sync-committee flag: sync a single committee from v2 to v1, then exit.
	if *syncCommittee != "" {
		if err := syncSingleCommittee(ctx, *syncCommittee, *dryRun); err != nil {
			logger.With(errKey, err, "committee_uid", *syncCommittee).Error("error during single-committee sync")
			exitOneShot(1)
		}
		exitOneShot(0)
	}

	// Handle --sync-committee-members: re-run the v2 to v1 sync for the listed
	// committee members as their final delivery, then exit.
	if len(memberTargets.Targets) > 0 {
		exitOneShot(runSyncCommitteeMembers(ctx, memberTargets, *dryRun))
	}

	// Handle --backfill-workspaces flag: backfill legacy workspaces into v2 member-service, then exit.
	if *doBackfillWorkspaces {
		logger.With("dry_run", *dryRun).Info("starting workspace backfill")
		if err := backfillWorkspaces(ctx, *dryRun); err != nil {
			logger.With(errKey, err).Error("error during workspace backfill")
			exitOneShot(1)
		}
		logger.Info("workspace backfill completed successfully")
		exitOneShot(0)
	}

	// Handle --backfill-committee-member-mappings flag: repair committee-member
	// reverse mappings that store the record sfid instead of the contact SFID
	// (LFXV2-2673), then exit.
	if *doBackfillCommitteeMemberMappings {
		logger.With("dry_run", *dryRun).Info("starting committee-member reverse-mapping backfill")
		res, err := backfillCommitteeMemberMappings(ctx, *dryRun)
		if err != nil {
			logger.With(errKey, err).Error("error during committee-member reverse-mapping backfill")
			exitOneShot(1)
		}
		logger.With(
			"inspected", res.inspected,
			"poisoned", res.poisoned,
			"fixed", res.fixed,
			"already_ok", res.alreadyOK,
			"unresolved", res.unresolved,
			"malformed", res.malformed,
			"tombstoned", res.tombstoned,
			"conflicted", res.conflicted,
		).Info("committee-member reverse-mapping backfill completed successfully")
		exitOneShot(0)
	}

	// Handle --backfill-committee-member-names flag: populate first_name/last_name
	// on V2 committee members whose name fields are empty because the member had no
	// LFX account at sync time (linuxfoundation/lfx-self-serve-ops#3), then exit.
	if *doBackfillCommitteeMemberNames {
		logger.With("dry_run", *dryRun).Info("starting committee-member name backfill")
		res, err := backfillCommitteeMemberNames(ctx, *dryRun)
		if err != nil {
			logger.With(errKey, err).Error("error during committee-member name backfill")
			exitOneShot(1)
		}
		logger.With(
			"inspected", res.inspected,
			"skipped", res.skipped,
			"no_mapping", res.noMapping,
			"no_name", res.noName,
			"updated", res.updated,
			"dry_run", res.dryRun,
			"errored", res.errored,
		).Info("committee-member name backfill completed successfully")
		exitOneShot(0)
	}

	// Handle --backfill-committee-member-data: copy selected v1 field values
	// onto already-mapped v2 committee members, then exit.
	if *doBackfillCommitteeMemberData {
		logger.With(
			"dry_run", memberDataOpts.dryRun, "overwrite", memberDataOpts.overwrite,
			"limit", memberDataOpts.limit, "emit_rate", memberDataOpts.emitRate,
			"targets", len(memberDataOpts.targets), "committees", len(memberDataOpts.committees),
		).Info("starting committee-member data backfill")
		res, err := backfillCommitteeMemberData(ctx, memberDataOpts)
		if err != nil {
			logger.With(errKey, err).Error("error during committee-member data backfill")
			exitOneShot(1)
		}
		summary := logger.With(res.logFields()...)
		if res.failures() > 0 || res.interrupted {
			summary.Error("committee-member data backfill finished with failures")
			exitOneShot(1)
		}
		summary.Info("committee-member data backfill completed successfully")
		exitOneShot(0)
	}

	// Handle --reconcile-committee-member-voting flag: PATCH v1 committee member
	// voting status to match V2 (v2 wins) and backfill the record-sfid mappings
	// of members created in Self Serve (lfx-self-serve#4079), then exit.
	if *doReconcileCommitteeMemberVoting {
		logger.With("dry_run", *dryRun, "emit_rate", *emitRate).Info("starting committee-member voting reconciliation")
		res, err := reconcileCommitteeMemberVoting(ctx, reconcileCommitteeMemberVotingOpts{dryRun: *dryRun, emitRate: *emitRate})
		if err != nil {
			logger.With(append(res.logFields(), errKey, err)...).Error("error during committee-member voting reconciliation")
			exitOneShot(1)
		}
		// Per-member failures do not stop the run, but this Job is the repair
		// step, so they must fail it rather than leave drift behind a success.
		if res.errored > 0 {
			logger.With(res.logFields()...).Error("committee-member voting reconciliation completed with errors")
			exitOneShot(1)
		}
		logger.With(res.logFields()...).Info("committee-member voting reconciliation completed successfully")
		exitOneShot(0)
	}

	// Handle --repair-committee-member-deletes: list v1 committee members left
	// live by a lost v2 delete (lfx-self-serve-ops#2153) and, on a live run,
	// delete the listed records in v1, then exit.
	if *doRepairCommitteeMemberDeletes {
		records := parseRepairRecordList(*repairRecords)
		logger.With("dry_run", *dryRun, "emit_rate", *emitRate, "records", records).Info("starting committee-member delete repair")
		res, err := repairCommitteeMemberDeletes(ctx, repairMemberDeletesOpts{dryRun: *dryRun, emitRate: *emitRate, records: records})
		if err != nil {
			logger.With(append(res.logFields(), errKey, err)...).Error("error during committee-member delete repair")
			exitOneShot(1)
		}
		if res.failed() {
			logger.With(res.logFields()...).Error("committee-member delete repair completed with errors or skipped records")
			exitOneShot(1)
		}
		logger.With(res.logFields()...).Info("committee-member delete repair completed successfully")
		exitOneShot(0)
	}

	// Handle --reconcile-project-staff-file: report executive director /
	// program manager drift for the selected projects, or PATCH v1 for the
	// reviewed approvals (lfx-self-serve#5034), then exit. It opens its own
	// read-only mapping reader for V1_MAPPINGS_STORE_MODE and never runs
	// initMappingStore, so no schema is applied and no mirror worker starts.
	if staffInput != nil {
		os.Exit(runProjectStaffReconcile(ctx, staffInput))
	}

	// Handle --tombstone-v1-objects: mark stale platform-community__c keys
	// deleted (lfx-self-serve-ops#2100). It reads mappings through a
	// read-only reader (no schema, no mirror worker) and writes only
	// v1-objects keys, then exits.
	if tombRun != nil {
		os.Exit(runTombstoneV1ObjectsJob(ctx, tombRun))
	}

	// Handle --backfill-v1-mappings-to-postgres flag: copy the v1-mappings NATS
	// KV bucket into the Postgres v1_mappings table, then exit (LFXV2-2985).
	if *doBackfillV1MappingsToPG {
		logger.With("dry_run", *dryRun).Info("starting v1-mappings Postgres backfill")
		// --dry-run needs Postgres credentials only when it will
		// actually connect; the backfill itself no-ops COPY/upsert
		// in dry-run mode, so open a pool WITHOUT running schema DDL
		// (that would fail on a read-only replica or without a
		// working DSN, which is exactly the case a dry-run should
		// tolerate). Non-dry-run uses initPGPoolWithSchema so the
		// v1_mappings table is created before the first COPY.
		var pool *pgxpool.Pool
		if *dryRun {
			pool, err = initPGPool(ctx, cfg)
		} else {
			pool, err = initPGPoolWithSchema(ctx, cfg)
		}
		if err != nil {
			logger.With(errKey, err).Error("error initializing Postgres pool for v1-mappings backfill")
			os.Exit(1)
		}
		defer pool.Close()
		res, err := backfillV1MappingsToPostgres(ctx, pool, *dryRun)
		fields := []any{
			"visits", res.visits,
			"live", res.live,
			"tombstoned", res.tombstoned,
			"empty", res.empty,
			"native_del", res.nativeDel,
			"staged", res.staged,
			"inserted_rows", res.insertedRows,
			"batches", res.batches,
			"workers", res.workers,
			"max_seq", res.maxSeq,
			"elapsed", res.elapsed.String(),
			"dry_run", res.dryRun,
		}
		if err != nil {
			logger.With(append(fields, errKey, err)...).Error("error during v1-mappings Postgres backfill")
			os.Exit(1)
		}
		logger.With(fields...).Info("v1-mappings Postgres backfill completed successfully")
		os.Exit(0)
	}

	// Wire the online MappingStore based on V1_MAPPINGS_STORE_MODE.
	// This is the runtime port that all non-backfill callers use to
	// read/write v1-mappings state. In "kv" mode the store is a thin
	// adapter over mappingsKV so behaviour is unchanged; in "dual" or
	// "postgres" mode a pgxpool is opened and the embedded schema is
	// applied idempotently before the store is exposed. See
	// mapping_store.go for the interface and semantic contract.
	mappingStore, err = initMappingStore(ctx, cfg, mappingsKV)
	if err != nil {
		logger.With(errKey, err, "mode", string(cfg.V1MappingsStoreMode)).Error("error initializing v1-mappings store")
		os.Exit(1)
	}
	logger.With("mode", string(cfg.V1MappingsStoreMode)).Info("v1-mappings store initialized")
	if cfg.V2ToV1ProjectStaffSyncEnabled {
		go runFormationLeadReconciles(ctx)
	}

	// Create or get the JetStream pull consumer for v1 objects KV bucket
	// This replaces the KV Watch() method to enable horizontal scaling
	consumerName := "v1-sync-helper-kv-consumer"
	streamName := "KV_v1-objects"

	consumer, err := jsContext.CreateOrUpdateConsumer(ctx, streamName, jetstream.ConsumerConfig{
		Name:          consumerName,
		Durable:       consumerName,
		DeliverPolicy: jetstream.DeliverLastPerSubjectPolicy,
		AckPolicy:     jetstream.AckExplicitPolicy,
		FilterSubject: "$KV.v1-objects.>",
		MaxDeliver:    kvConsumerMaxDeliver,
		AckWait:       30 * time.Second,
		MaxAckPending: 1000,
		Description:   "durable/shared KV bucket watcher for v1-sync-helper pods",
	})
	if err != nil {
		logger.With(errKey, err, "consumer", consumerName, "stream", streamName).Error("error creating JetStream pull consumer")
		os.Exit(1)
	}

	// Start consuming KV updates using the JetStream consumer with error handling.
	kvConsumerCtx, err := consumer.Consume(kvMessageHandler, jetstream.ConsumeErrHandler(func(_ jetstream.ConsumeContext, err error) {
		logger.With(errKey, err).Error("KV consumer error encountered")
	}))
	if err != nil {
		logger.With(errKey, err, "consumer", consumerName).Error("error starting KV consumer")
		os.Exit(1)
	}
	defer kvConsumerCtx.Stop()

	// Subscribe to WAL-listener events from the wal_listener stream
	walStreamName := "wal_listener"
	walConsumerName := "v1-sync-helper-wal-consumer"

	// Create or get consumer for WAL listener events
	walConsumer, err := jsContext.CreateOrUpdateConsumer(ctx, walStreamName, jetstream.ConsumerConfig{
		Name:          walConsumerName,
		Durable:       walConsumerName,
		DeliverPolicy: jetstream.DeliverAllPolicy,
		AckPolicy:     jetstream.AckExplicitPolicy,
		FilterSubject: "wal_listener.*",
		MaxDeliver:    3,
		AckWait:       30 * time.Second,
		MaxAckPending: 100,
		Description:   "WAL listener consumer for v1-sync-helper",
	})
	if err != nil {
		logger.With(errKey, err, "consumer", walConsumerName, "stream", walStreamName).Error("error creating WAL listener consumer")
		os.Exit(1)
	}

	// Start consuming WAL listener messages with error handling.
	walConsumerCtx, err := walConsumer.Consume(walIngestHandler, jetstream.ConsumeErrHandler(func(_ jetstream.ConsumeContext, err error) {
		logger.With(errKey, err).Error("WAL consumer error encountered")
	}))
	if err != nil {
		logger.With(errKey, err, "consumer", walConsumerName).Error("error starting WAL listener consumer")
		os.Exit(1)
	}
	defer walConsumerCtx.Stop()

	// Optionally subscribe to DynamoDB stream events.
	var dynamodbConsumerCtx jetstream.ConsumeContext
	if cfg.DynamoDBIngestEnabled {
		dynamodbStreamName := cfg.DynamoDBStreamName
		dynamodbConsumerName := "v1-sync-helper-dynamodb-consumer"

		dynamodbConsumer, err := jsContext.CreateOrUpdateConsumer(ctx, dynamodbStreamName, jetstream.ConsumerConfig{
			Name:          dynamodbConsumerName,
			Durable:       dynamodbConsumerName,
			DeliverPolicy: jetstream.DeliverAllPolicy,
			AckPolicy:     jetstream.AckExplicitPolicy,
			FilterSubject: dynamodbStreamName + ".>",
			MaxDeliver:    3,
			AckWait:       30 * time.Second,
			MaxAckPending: 100,
			Description:   "DynamoDB stream consumer for v1-sync-helper",
		})
		if err != nil {
			logger.With(errKey, err, "consumer", dynamodbConsumerName, "stream", dynamodbStreamName).Error("error creating DynamoDB stream consumer")
			os.Exit(1)
		}

		dynamodbConsumerCtx, err = dynamodbConsumer.Consume(dynamodbIngestHandler, jetstream.ConsumeErrHandler(func(_ jetstream.ConsumeContext, err error) {
			logger.With(errKey, err).Error("DynamoDB stream consumer error encountered")
		}))
		if err != nil {
			logger.With(errKey, err, "consumer", dynamodbConsumerName).Error("error starting DynamoDB stream consumer")
			os.Exit(1)
		}
		defer dynamodbConsumerCtx.Stop()

		logger.With("stream", dynamodbStreamName, "consumer", dynamodbConsumerName).Info("DynamoDB stream consumer started")
	}

	// Subscribe to the lookup function for bidirectional v1-v2 mapping queries.
	// Supports both v1->v2 and v2->v1 lookups depending on the key format used.
	_, err = natsConn.QueueSubscribe(lookupSubject, natsQueue, lookupHandler)
	if err != nil {
		logger.With(errKey, err, "subject", lookupSubject).Error("error subscribing to NATS lookup subject")
		os.Exit(1)
	}

	// Subscribe to user SFID lookup functions for resolving v1 platform user SFIDs.
	// These use secondary indexes with validation to handle stale data.
	_, err = natsConn.QueueSubscribe(lookupUserSFIDByUsernameSubject, natsQueue, userSFIDByUsernameHandler)
	if err != nil {
		logger.With(errKey, err, "subject", lookupUserSFIDByUsernameSubject).Error("error subscribing to user SFID by username lookup subject")
		os.Exit(1)
	}
	_, err = natsConn.QueueSubscribe(lookupUserSFIDByEmailSubject, natsQueue, userSFIDByEmailHandler)
	if err != nil {
		logger.With(errKey, err, "subject", lookupUserSFIDByEmailSubject).Error("error subscribing to user SFID by email lookup subject")
		os.Exit(1)
	}
	// Subscribe to the meeting-invite e-mail lookup by username (interim, see
	// lookupUserMeetingEmailByUsernameSubject).
	_, err = natsConn.QueueSubscribe(lookupUserMeetingEmailByUsernameSubject, natsQueue, userMeetingEmailByUsernameHandler)
	if err != nil {
		logger.With(errKey, err, "subject", lookupUserMeetingEmailByUsernameSubject).Error("error subscribing to user meeting email by username lookup subject")
		os.Exit(1)
	}

	// Subscribe to auth-service profile update events for v2-to-v1 sync.
	_, err = natsConn.QueueSubscribe("lfx.user_profile.updated", natsQueue, handleUserProfileUpdated)
	if err != nil {
		logger.With(errKey, err, "subject", "lfx.user_profile.updated").Error("error subscribing to user profile updated subject")
		os.Exit(1)
	}

	// Subscribe to project-service settings events for v2-to-v1 project staff
	// sync (executive director and program manager only; GH-1802).
	//
	// Ordering note: a queue group does not preserve per-project ordering
	// across replicas. nats.go serializes delivery per subscription within a
	// process, so at the chart's default of one app replica this handler is
	// fully serialized; with two or more replicas, two rapid edits to the same
	// staff field can be processed concurrently and their PATCHes complete out
	// of order, leaving v1 (and, via the v1->v2 echo, eventually v2) with the
	// older assignment. The event contract carries no sequence/timestamp to
	// reject a stale delivery. Accepted for now given the single-replica
	// deployment and rare, human-paced staff edits; if the app ever scales
	// out, add cross-replica per-project serialization (re-reading current v2
	// settings inside the lock before PATCHing) or move to ordered
	// consumption.
	if cfg.V2ToV1ProjectStaffSyncEnabled {
		_, err = natsConn.QueueSubscribe(projectconstants.ProjectSettingsUpdatedSubject, natsQueue, handleProjectSettingsUpdated)
		if err != nil {
			logger.With(errKey, err, "subject", projectconstants.ProjectSettingsUpdatedSubject).Error("error subscribing to project settings updated subject")
			os.Exit(1)
		}
		logger.With("subject", projectconstants.ProjectSettingsUpdatedSubject).Info("v2-to-v1 project staff sync enabled, subscription registered")
	} else {
		logger.With("subject", projectconstants.ProjectSettingsUpdatedSubject).Info("v2-to-v1 project staff sync disabled, skipping subscription")
	}

	// Subscribe to indexer domain events for bidirectional committee sync via a durable
	// JetStream consumer on the committee-events stream. The stream captures
	// lfx.committee.>, lfx.committee_member.> and lfx.committee_settings.> subjects published by the indexer service
	// after every successful OpenSearch write. Using JetStream gives at-least-once delivery,
	// replacing the at-most-once core NATS QueueSubscribe that could silently drop events.
	committeeEventsConsumer, err := jsContext.CreateOrUpdateConsumer(ctx, committeeEventsStreamName, committeeEventsConsumerConfig())
	if err != nil {
		logger.With(errKey, err, "consumer", committeeEventsConsumerName, "stream", committeeEventsStreamName).Error("error creating committee-events consumer")
		os.Exit(1)
	}

	committeeEventsConsumerCtx, err := consumeCommitteeEvents(committeeEventsConsumer, committeeEventsIngestHandler)
	if err != nil {
		logger.With(errKey, err, "consumer", committeeEventsConsumerName).Error("error starting committee-events consumer")
		os.Exit(1)
	}
	defer committeeEventsConsumerCtx.Stop()

	logger.With("stream", committeeEventsStreamName, "consumer", committeeEventsConsumerName).Info("committee-events consumer started")

	// Identity events: one wildcard durable NACK Consumer, started only when
	// IDENTITY_SYNC_ENABLED is set. Bind failures are logged and skipped so
	// the other subscriptions stay up.
	identityConsumerCtxs := startIdentityEventConsumers(ctx, jsContext, cfg)
	defer func() {
		for _, consumeCtx := range identityConsumerCtxs {
			consumeCtx.Stop()
		}
	}()

	// Subscribe to project indexer events via core NATS for bidirectional project sync.
	// The indexer publishes lfx.project.{action} after every successful OpenSearch write.
	for _, subject := range []string{"lfx.project.created", "lfx.project.updated", "lfx.project.deleted"} {
		if _, err = natsConn.QueueSubscribe(subject, natsQueue, projectIndexerEventHandler); err != nil {
			logger.With(errKey, err, "subject", subject).Error("error subscribing to project indexer event subject")
			os.Exit(1)
		}
	}

	// This next line blocks until SIGINT or SIGTERM is received, or NATS disconnects.
	<-done

	// Begin graceful shutdown process.
	logger.Debug("beginning graceful shutdown")

	// Drain consumers first (non-blocking) to mitigate "nats: connection closed"
	// errors in the ConsumeErrHandler.
	kvConsumerCtx.Drain()
	walConsumerCtx.Drain()
	committeeEventsConsumerCtx.Drain()
	for _, consumeCtx := range identityConsumerCtxs {
		consumeCtx.Drain()
	}
	if dynamodbConsumerCtx != nil {
		dynamodbConsumerCtx.Drain()
	}

	// Cancel the background context. signal.NotifyContext also cancels
	// ctx on SIGTERM, so this defensive cancel is idempotent when the
	// shutdown was signal-driven; it is required when the shutdown was
	// triggered by the NATS ClosedHandler synthesising an interrupt.
	stop()

	// Drain the connection, which will drain all remaining subscriptions, then
	// close the connection when complete (including the consumer draining).
	if !natsConn.IsClosed() && !natsConn.IsDraining() {
		logger.Info("draining NATS connection")
		if err := natsConn.Drain(); err != nil {
			logger.With(errKey, err).Error("error draining NATS connection")
			os.Exit(1)
		}
	}

	// Wait for the graceful shutdown steps to complete.
	logger.Debug("waiting for graceful shutdown steps to complete")
	gracefulCloseWG.Wait()
	logger.Debug("graceful shutdown steps completed")

	// Drain the online MappingStore's async mirror queue before we
	// close the Postgres pool. Only dualMappingStore has a background
	// worker; kv- and postgres-only modes are no-ops here (they don't
	// implement Closer).
	if closer, ok := mappingStore.(interface{ Close() error }); ok {
		logger.Debug("draining dual-store mirror queue")
		if err := closer.Close(); err != nil {
			logger.With(errKey, err).Warn("error draining mapping store on shutdown")
		}
	}

	// Close the Postgres pool if the online MappingStore backend
	// opened one (dual or postgres mode). Kv-only mode never allocates
	// pgPool so this is a no-op.
	if pgPool != nil {
		logger.Debug("closing Postgres pool")
		pgPool.Close()
	}

	// Immediately close the HTTP server after graceful shutdown has finished.
	if err = httpServer.Close(); err != nil {
		logger.With(errKey, err).Error("http listener error on close")
	}
}
