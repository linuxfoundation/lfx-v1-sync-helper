<!-- Copyright The Linux Foundation and each contributor to LFX. -->
<!-- SPDX-License-Identifier: MIT -->

# compare_committee_members

A repeatable, read-only check that every committee roster in PCC (LFX v1) matches its LFX v2 counterpart. It sends only HTTP GET requests, using the token from `lfx auth token`, to the v1 API gateway and the v2 LFX API. It refuses redirects, so the token never goes to another host, and escapes every ID it puts in a request path. It uses no NATS, Postgres, OpenSearch client or kubectl, and it makes no writes.

Log in first with `lfx auth login`, then:

```sh
uv run compare_committee_members.py run                      # full sweep
uv run compare_committee_members.py run --committee <v2 uid> # one committee (repeatable)
uv run compare_committee_members.py run --recheck latest     # only the last run's problems
uv run compare_committee_members.py run --refresh-map        # ignore the cached committee pairing
uv run compare_committee_members.py run --workers 8          # concurrent requests (default 24)
uv run compare_committee_members.py summary latest           # rewrite summary.md
uv run compare_committee_members.py diff <old run> latest    # drift: new / fixed / persisting
```

`run` also writes `summary.md` when it finishes. A run directory can be named by its timestamp, by its full path, or as `latest`.

`--workers` sets how many requests run at once against the production APIs; lower it to go easier on them. `--refresh-map` makes a `--committee` or `--recheck` run ignore the pairing cache and pair its committees again (a full run always does).

## Run data

Run data contains member emails and names. It is written only under `~/.local/share/lfx-v1v2-member-check/` (directory mode 0700, files 0600). Set `LFX_V1V2_CHECK_DIR` to use a different directory. Never commit run data.

```text
cache/committee-map.json   confirmed v2 committee → v1 project/committee pairs
                           (committee-map-<hash>.json for non-default --v1-base/--v2-base)
runs/<UTC timestamp>/
  committees.jsonl         one line per committee: status, counts, findings
  meta.json                mode, duration, HTTP call counts, tool git SHA
  summary.md               totals, findings by tag and field, worst committees
  drift.md, drift.jsonl    written by `diff` into the newer run
```

Each committee line has one of these statuses:

| Status | Meaning |
|---|---|
| `match` | No findings. |
| `known_gaps_only` | The rosters still differ, but every finding is tagged `known-gap:*`: a difference the sync helper makes by design or by a known defect, such as a v1 member with a blank email that is never synced. It is not a match; `summary` counts it with `match` only as "no real findings", and reports `match` alone as identical rosters. |
| `mismatch` | At least one `real` finding. |
| `unpaired_v2` | No v1 committee was found for this v2 committee: no v1 project for its project's slug, its committees' indexed slugs resolve to different v1 projects (only when the v2 project record is missing), another v2 project resolves to the same v1 project, or no single committee with its name. The row's `reason` says which. |
| `missing_v2` | A committee that `--committee` or `--recheck` asked for is no longer in the v2 committee list (deleted, or not visible to the token). The row keeps the previous run's name and project, and the next `--recheck` asks for it again. |
| `v1_only_committee` | A v1 committee with no v2 counterpart: either under a paired project with no v2 committee of the same name, or under a v1 project that has no v2 committee at all. Full runs only. |
| `error` | An API call failed after retries. An HTTP 200 with an empty body or a JSON `null` counts as a failed call and is retried, so an unread roster or committee list is never taken for an empty one. |

## How it pairs records

Committees are paired in two steps:

1. v2 committees are grouped by `project_uid`, and the v2 project's current slug, from its record in `/query/resources?type=project` (one paged list per run), is resolved against `project-service/v1/projects?slug=`. A committee's indexed `project_slug` is the slug its project had when the committee was last written, so it goes stale when the project is renamed (CDM's committees are still indexed as `isda-cdm`), and a stale slug can now belong to another v1 project; it is not used while the v2 project record has a slug. A row's `project_slug` is the current slug, and `indexed_project_slug` records a different indexed one.

   Only when the committees' `project_uid` has no v2 project record, or the record has no slug, does the tool fall back to every slug indexed on that project's committees. Neither the v2 committee nor the v2 project record carries the v1 project ID, so when those slugs resolve to more than one v1 project the project's committees are all reported `unpaired_v2` rather than guessed, and none is cached. Those v1 projects are left out of the v1-only sweep by slug, like any v2 project that did not resolve.

   Two v2 projects can also resolve to the same v1 project, for example when one falls back to an indexed slug that is now the other's current slug. Each would pair its committees with that one v1 project's roster, and nothing in v2 says which one it is, so the committees of both are reported `unpaired_v2`, with a reason naming the other v2 project, and none is cached. The v1 project is left out of the v1-only sweep by slug. Every v2 project that shares a candidate slug with the one being paired is checked, including in a scoped run, whose other projects are outside its scope.
2. The v1 committee tree is flattened, and committees are matched by name: every exact match in the project first, then a trimmed, case-insensitive match among the committees left, so a loose match never takes a v1 committee that another v2 committee matches exactly. A name that several v1 committees share is left unpaired rather than guessed, and so is a loose name that several of the v1 committees left, or several of the v2 committees left, share (v1 `Board` with v2 `board` and `BOARD`). Only made pairs are cached, so an ambiguous one never is.

Confirmed pairs are cached, so `--committee` and `--recheck` runs skip the project and tree calls, and skip the v2 project list when every committee they check is cached; their rows then show the committees' indexed `project_slug`. A full run rebuilds the cache, and a scoped run drops the pair of any committee it finds unpaired; a scoped run whose committees are all cached does not pair them again, so use `--refresh-map` to check a cached pair against a v2 project that has since come to share its v1 project. The cache is kept per pair of API bases, and `--recheck` and `diff` refuse runs made against different bases.

Members are paired by email, trimmed and lowercased, within a committee pair. A member left on one side is then cross-checked by username (case-insensitive) against the other side's roster; see `known-gap:alternate-email`.

## Coverage

A full run checks every v1 committee:

- For each v1 project that some v2 committee points at, the v1 committee tree is read, and every v1 committee left unpaired is reported as `v1_only_committee`.
- Every other v1 project is then read from `project-service/v1/projects` (one paged list), and its committee tree is read too. Each committee found is reported as `v1_only_committee` with the reason `no v2 committee in this project` and the v1 project's `v1_project_status`. A v1 project is left out of this sweep by the v1 project ID a v2 project resolved to, through its current slug or the fallback, so a renamed project's v1 committees are not reported v1-only, and a stale indexed slug cannot hide another v1 project that now owns it; only the slugs (current and indexed) of v2 projects that resolved to no v1 project, or failed with an error, are left out by slug. Most of these projects have no committees, so this adds about one small GET per project, roughly 1,500 on production.

`--committee` and `--recheck` runs check only the v2 committees they name.

## Compared fields and normalization

The comparison follows the v1 → v2 mapping in `handlers_committees.go` (`mapV1DataToCommitteeMember*Payload`).

| v1 | v2 | Treated as equal |
|---|---|---|
| `FirstName`, `LastName`, `Username`, `Title` | `first_name`, `last_name`, `username`, `job_title` | Values match after trimming. |
| `Role` | `role.name` | A role outside the allowlist counts as `None`; as in the sync helper, the value is not trimmed before the lookup. Empty and `None` are equal. |
| `RoleStartDate`, `RoleEndDate`, `VotingStartDate`, `VotingEndDate` | the matching dates | The first 10 characters match. The Go zero time `0001-01-01` counts as empty. |
| `VotingStatus` | `voting.status` | An empty v2 status equals v1 empty, `None` or `Observer`. |
| `AppointedBy` | `appointed_by` | A value outside the allowlist, untrimmed, counts as `None`. |
| `Status` | `status` | Empty counts as `Active`. |

Emails that differ only in case are reported as `email_case`.

Organization (`organization.id`, `name` and `website`) is not compared. v2 organizations are b2b_org records that committee maintainers manage, so they legitimately differ from the v1 Salesforce account.

## Finding tags

A finding is either `real` or one of the known sync-helper gaps below. Known gaps are reported, not hidden, so `diff` shows them closing when they are repaired.

| Tag | Cause |
|---|---|
| `known-gap:blank-email` | v1 member with no email. The sync helper skips it. |
| `known-gap:duplicate-email` | Several v1 rows with one email on a committee. v2 rejects the duplicates with a 409. |
| `known-gap:voting-start-not-backfilled` | v1 `votind_start_date__c` is set but v2 is empty. Fixed for new writes in #256; existing members have not been backfilled. |
| `known-gap:voting-dates-without-status` | Voting dates differ on a member whose voting status is empty or `None` on both sides. v1 → v2 writes the voting block only when `voting_status__c` is set. |
| `known-gap:role-dates-without-role` | Role dates differ on a member whose role is empty or `None` on both sides. v1 → v2 maps role dates only when `role__c` is set, and v1 doesn't keep role dates that v2 sends with a `None` role. |
| `known-gap:alternate-email` | A member on one side only whose username is on the other side's roster under a different email: the same LF account, added with another of its emails. The finding lists the other side's email(s) in `matched_emails`. v2 can hold such a person twice, v1 once. |
| `known-gap:username-invalid` | The v1 username contains a space or `@`, so the sync helper doesn't send it. |
| `known-gap:username-email-lookup` | Any other username difference. On every write, committee-service replaces the username with its own lookup from email to LFID (`committee_member_writer.go`), while v1 shows the linked contact's username. |

## Tracking drift

`diff OLD NEW` matches findings on the key committee + email + kind + field, and reports each as new, fixed, persisting or unchecked. A committee's status other than a compared pairing (`unpaired_v2`, `missing_v2`, `v1_only_committee`, `error`) is tracked as a finding of its own.

- Only committees present in `NEW` are in scope, so diffing a `--recheck` run against a full run never reports unchecked committees as fixed.
- A `v1_only_committee` row is keyed by its v1 committee ID. When a later run pairs that v1 committee (same v1 project and committee ID) with a v2 committee, the old `v1_only_committee` finding is reported as fixed.
- A member finding is fixed only if `NEW` compared both rosters (`match`, `known_gaps_only` or `mismatch`). On a committee that is `unpaired_v2`, `missing_v2` or `error` in `NEW`, old member findings are reported as unchecked.
- A committee-level finding, such as an old `unpaired_v2`, is unchecked when the committee is `missing_v2` in `NEW` or errored before it was paired.

Typical loop:

1. A full `run` gives the baseline.
2. Repair data.
3. `run --recheck latest`, then `diff <baseline> latest`.

## Expected time

Measured on production with 24 workers (full run on 2026-12-15, the rest on 2026-12-14):

| Run | Time |
|---|---|
| Full run: 3,129 v2 committees and 2,137 v2 projects, about 75k members per side, about 9.1k GETs, including the sweep of v1 projects with no v2 committee | About 3 minutes. |
| `--recheck` of 1,730 committees, using the pairing cache | About 1 minute. |
| `summary`, `diff` | Seconds. |

The v1 committee-tree endpoint omits some committees from every page while still counting them in `TotalSize`; cncf, for example, returns 35 of 36. `meta.json` lists the shortfall per project in `v1_committees_omitted_by_api`.

The v1 member list's order is not stable across pages, so a large committee can come back with some rows twice and others missing while the row count still matches `TotalSize`; which rows depends on the page size. Member rows are therefore de-duplicated by record `ID`, and a list left short of `TotalSize` is read again from the start with another page size (the whole list in one page, then 300), up to 3 reads, merging the unique rows. A committee still short after that is reported as `error`.

## Tests

```sh
python3 -m unittest test_compare_committee_members
```
