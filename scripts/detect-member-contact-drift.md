<!-- Copyright The Linux Foundation and each contributor to LFX. -->
<!-- SPDX-License-Identifier: MIT -->

# Detect committee members left on a merged-away contact

`detect_member_contact_drift.py` is an offline, **read-only** diff for
lfx-self-serve-ops#2453. Before lfid-management-lowdefy v2.7.1, the support
merge page rewrote `platform.community__c.contact_name__c` without bumping
`lastmodifieddate` or `systemmodstamp`. The WAL timestamp gate
(`shouldUpdateBasedOnTimestamps`) dropped those changes. The v2 member, its
username and names, and the `committee_member.uid.<uid>` reverse mapping kept
the old contact.

The `v1-objects` KV holds the same stale value, so the current contact must come
from the v1 database. The script only reads CSV exports and connects to nothing.

## Exports

Take the exports close together, from a read-only role. Write them to files in a
private directory, **never to pod stdout**: prod pod output is collected into
Datadog. Select only IDs, hashes and flags. Each export is a `COPY ... TO STDOUT`
ending in `\g <file>`, which psql writes to that file; unlike `\copy`, it can
span several lines.

### v1 database (`V1_DB_*`)

`v1_rows.csv` lists every committee member row, deleted ones included:

```sql
COPY (SELECT sfid AS record_sfid, project_name__c AS project_sfid,
              collaboration_name__c AS committee_sfid, contact_name__c AS contact_sfid,
              coalesce(isdeleted, false) AS isdeleted
       FROM platform.community__c) TO STDOUT WITH (FORMAT csv, HEADER)
\g v1_rows.csv
```

`merges.csv` combines merge-page requests with the audit trail of contact
changes that left `lastmodifieddate` unchanged. The second part is the
signature of the gated UPDATE, and it also covers runs that never wrote a
`merge_request`:

```sql
COPY (SELECT d.origin_id, d.target_id, d.created_at AS merged_at
       FROM platform.merge_request_detail d
       JOIN platform.merge_request r ON r.id = d.merge_request_id
       WHERE r.request_source <> 'email_claim'
       UNION ALL
       SELECT a.old_record->>'contact_name__c', a.new_record->>'contact_name__c', a.created_at
       FROM platform.committee_audit_log a
       WHERE a.record_type = 'COMMITTEEMEMBER' AND a.action = 'UPDATE'
         AND a.old_record->>'contact_name__c' IS DISTINCT FROM a.new_record->>'contact_name__c'
         AND a.old_record->>'lastmodifieddate' IS NOT DISTINCT FROM a.new_record->>'lastmodifieddate')
TO STDOUT WITH (FORMAT csv, HEADER)
\g merges.csv
```

`merge_request_detail` starts on 2023-11-02 and `committee_audit_log` on
2023-11-23. Older merges can only cause drift if they ran after the row's first
`v1-objects` load: that load read the rows as they were. Drift without a
recorded merge still shows up as `contact_drift_other`.

`contacts.csv` is optional and is needed for the username check:

```sql
COPY (SELECT sfid AS contact_sfid, coalesce(isdeleted, false) AS isdeleted,
              CASE WHEN coalesce(username__c, '') = '' THEN ''
                   ELSE encode(sha256(convert_to(username__c, 'UTF8')), 'hex') END AS username_sha256
       FROM salesforce.merged_user) TO STDOUT WITH (FORMAT csv, HEADER)
\g contacts.csv
```

An empty hash means "unknown", so a blank username is never counted as drift.

### Mapping store (`V1_MAPPINGS_*`, prod runs in postgres mode)

```sql
COPY (SELECT mapping_key, mapping_value, tombstoned FROM v1_mappings
       WHERE mapping_key LIKE 'committee\_member.uid.%'
          OR mapping_key LIKE 'committee\_member.record\_sfid.%'
          OR mapping_key LIKE 'committee\_member.sfid.%') TO STDOUT WITH (FORMAT csv, HEADER)
\g mappings.csv
```

### v2 members (optional)

`v2_members.csv` has the columns `member_uid,committee_uid,username_sha256`,
taken from `KV_committee-members` (skip `lookup/` keys). Hash the username as
lowercase hex sha256 of its UTF-8 bytes, and leave the column empty when the
username is empty.

## Run

```bash
python3 scripts/detect_member_contact_drift.py \
  --v1-rows v1_rows.csv --merges merges.csv --mappings mappings.csv \
  [--contacts contacts.csv --v2-members v2_members.csv] \
  --output member_drift.csv --users-output affected_users.csv
```

Stdout prints only per-status counts. `member_drift.csv` has one row per live
reverse mapping:

| Status | Meaning | Action |
|---|---|---|
| `contact_drift_merge` | The mapping names a contact that a merge, or a chain of merges, replaced with the row's current contact. | Re-sync the row. |
| `contact_drift_other` | The mapping and the row name different contacts, and no recorded merge explains the change. | Investigate, then re-sync. |
| `username_drift` | The contacts agree (or the reverse mapping is in the legacy form), but the v2 username differs from the contact's `merged_user` username. | Re-sync the row. |
| `origin_still_referenced` | The record can't be resolved, and the mapping names a merged-away contact. | Find the row by committee and new contact. |
| `record_deleted_v1` / `record_missing_v1` | The linked v1 row is deleted or absent. | Out of scope here (see #2100). |
| `record_unresolved` | There is no companion, unique forward mapping, or unique committee+contact row. | Investigate. |
| `record_owner_conflict` | The resolved record's `committee_member.sfid.*` forward mapping names another member (for example a stale companion), or its 15-char and 18-char forward keys name different members. A PATCH of that row would re-sync the other member. | Repair the mappings by hand. |
| `forward_mapping_missing` | The row would be `contact_drift_merge`, `contact_drift_other` or `username_drift`, but its `committee_member.sfid.<record>` forward mapping is missing, tombstoned or malformed (a value other than `<committee>:<member>` or a bare member UID). The sync-helper finds the member only by that key: on a miss or a malformed value it creates a member, and on a tombstone it skips the event, so a re-sync would not update this member. | Repair the forward mapping by hand, then re-run the detector. |
| `committee_mismatch`, `bad_reverse_mapping`, `legacy_reverse` | Mapping anomalies; `legacy_reverse` rows can't be checked by contact. | Investigate. |
| `ok` | The mapping and the row agree. | None. |

The `record_source` column says how the script found the record: `companion`,
`forward`, `legacy_reverse`, or `committee_contact`. A forward mapping keyed by
the mapped contact SFID (older members) does not name a row, so it is ignored
and the committee+contact fallback is used instead. Whatever the source, a record
whose forward mapping belongs to another member is reported as
`record_owner_conflict`, never as drift. A row that would need a re-sync but has
no live forward mapping for its record is reported as `forward_mapping_missing`.
A reverse mapping with an empty project field (`:<committee>:<contact>`, written
when the v1 row had no `project_name__c`) is still checked; `project_sfid` is
then taken from the v1 row, and left empty when the row has none.

`affected_users.csv` lists every merge's final surviving contact, plus the
current contact of every drifted member. Resolve those SFIDs to usernames into a
private file, then run `--sync-users-file <file> --dry-run`. The dry run shows
which Auth0 profiles and alternate emails are behind v1.

## Re-sync

Touch each drifted `community__c` row so that WAL re-delivers it. A fresh event
rewrites the v2 member and all three mappings. `resync_member_contact_drift.py`
does this with a same-value v1 PATCH, addressed by the row's **current** contact
SFID and sent with your `lfx auth token`. The token must not be the sync-helper
client's, or `shouldSkipSync` drops the event as an echo.

Any v1 member PATCH copies the row's `account__c` and `title` to every row in
the project with the same email (`UpdateCommitteeMemberMetadata`). First list
the rows where that would overwrite a sibling with a different value. The
export also records the row's own org and a hash of its title, which the script
compares with the live row before each PATCH. Put the `contact_drift_merge`
record SFIDs into the array literal. The detector writes them in 18-char form;
the query also matches a row whose `sfid` is stored in 15-char form, and the
script compares both forms:

```sql
COPY (SELECT c.sfid AS record_sfid, count(o.sfid) AS conflicting_siblings,
              coalesce(c.account__c, '') AS account_sfid,
              CASE WHEN btrim(coalesce(c.title, '')) = '' THEN ''
                   ELSE encode(sha256(convert_to(btrim(c.title), 'UTF8')), 'hex') END AS title_sha256
       FROM (SELECT '{<record>,<record>}'::text[] AS ids) r
       CROSS JOIN platform.community__c c
       LEFT JOIN platform.community__c o
         ON o.project_name__c = c.project_name__c AND o.contactemail__c = c.contactemail__c
        AND o.sfid <> c.sfid AND NOT coalesce(o.isdeleted, false)
        AND ((coalesce(c.account__c, '') <> '' AND o.account__c IS DISTINCT FROM c.account__c)
          OR (coalesce(c.title, '') <> '' AND o.title IS DISTINCT FROM c.title))
       WHERE c.sfid = ANY(r.ids || ARRAY(SELECT left(i, 15) FROM unnest(r.ids) i
                                          WHERE length(i) = 18))
       GROUP BY c.sfid, c.account__c, c.title) TO STDOUT WITH (FORMAT csv, HEADER)
\g siblings.csv
```

Then:

```bash
# dry run: GETs only; logs each planned PATCH
python3 scripts/resync_member_contact_drift.py --drift member_drift.csv \
  --siblings siblings.csv --output resync_dry.csv
# test on a few rows, then the rest
python3 scripts/resync_member_contact_drift.py ... --records <sfid,sfid> --apply
python3 scripts/resync_member_contact_drift.py ... --apply --output resync.csv
```

The sibling count is only valid while nothing edits these members. Freeze v1
committee member edits in the affected projects from the sibling export until
the `--apply` run ends, and re-export `siblings.csv` right before each `--apply`
run. The script re-reads the PATCHed row itself and skips it as
`skipped_source_changed` when its org or title no longer matches the export,
but it cannot re-read the sibling rows, and nothing makes the check atomic with
the PATCH. Re-export and re-run for skipped rows.

`--records` with an empty value (for example an unset shell variable) is an
error, not an unscoped run. A row with no `project_sfid` is skipped as
`skipped_no_project`, since the PATCH path needs one. Member and record IDs from
the v1 API match in either 15- or 18-character form. The v1 API matches the
contact exactly, so the script queries both stored forms of each contact and
sends the PATCH to the live row's `MemberID` as v1 stores it.

Rows with sibling conflicts are skipped. Fix them by hand after deciding which
org or title is correct. Re-run the exports and the detection script afterwards
and expect no `contact_drift_*` rows.

## Privacy

The CSVs hold record, contact and member IDs and username hashes. An unkeyed
sha256 of a known username can be checked against the hash, so treat the files
as sensitive. Keep them on encrypted local storage and delete them when the
issue closes.
