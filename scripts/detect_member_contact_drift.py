#!/usr/bin/env python3
# Copyright The Linux Foundation and each contributor to LFX.
# SPDX-License-Identifier: MIT

"""Find committee members whose mappings still name a contact that a v1 merge replaced.

Reads exported CSV snapshots only; it contacts and writes nothing. Before
lfid-management-lowdefy v2.7.1 the support merge page rewrote
platform.community__c.contact_name__c without bumping lastmodifieddate or
systemmodstamp, so the WAL timestamp gate dropped the change and the v2 member
and its committee_member.uid.* reverse mapping kept the old contact
(lfx-self-serve-ops#2453). The v1-objects KV holds the same stale value, so the
current contact must come from the v1 database export.

Inputs (snapshots taken as close together as possible):
  --v1-rows     record_sfid,project_sfid,committee_sfid,contact_sfid,isdeleted
                (every platform.community__c row, deleted ones included)
  --merges      origin_id,target_id,merged_at (merge_request_detail and
                committee_audit_log contact changes; duplicates allowed)
  --mappings    mapping_key,mapping_value,tombstoned (committee_member.uid.*,
                committee_member.record_sfid.* and committee_member.sfid.*)
  --contacts    optional: contact_sfid,isdeleted,username_sha256 (merged_user)
  --v2-members  optional: member_uid,committee_uid,username_sha256

Writes one CSV row per live reverse mapping to --output, the contacts whose
users may need a profile sync to --users-output, and per-status counts (no
identifiers) to stdout as JSON.
"""

import argparse
import csv
import json
import re
import sys
from collections import Counter, defaultdict
from pathlib import Path

REVERSE_PREFIX = "committee_member.uid."
COMPANION_PREFIX = "committee_member.record_sfid."
FORWARD_PREFIX = "committee_member.sfid."

FIELDS = (
    "status",
    "member_uid",
    "committee_uid",
    "project_sfid",
    "committee_sfid",
    "record_sfid",
    "record_source",
    "mapped_contact_sfid",
    "v1_contact_sfid",
    "merge_target_sfid",
    "merged_at",
    "username_check",
)

USER_FIELDS = ("contact_sfid", "reason")

# Statuses whose fix is a re-sync of the v1 row.
# Never a member UID: marks a record whose forward keys name different members.
OWNER_CONFLICT = "\x00conflict"
RESYNC_STATUSES = {"contact_drift_merge", "contact_drift_other", "username_drift"}

UUID_RE = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)
SFID_RE = re.compile(r"^[a-zA-Z0-9]{15}([a-zA-Z0-9]{3})?$")
_SUFFIX_CHARS = "ABCDEFGHIJKLMNOPQRSTUVWXYZ012345"
TRUE_VALUES = {"t", "true", "1", "yes", "y"}


def normalize_sfid(value: str) -> str:
    """Return the 18-char form of a 15-char Salesforce ID; other values unchanged.

    18-char values are returned as is: some v1 IDs (e.g. lf-prefixed lead IDs)
    are 18 chars without a Salesforce checksum.
    """
    value = value.strip()
    if len(value) != 15 or not value.isalnum():
        return value
    suffix = ""
    for chunk in range(3):
        bits = 0
        for position, char in enumerate(value[chunk * 5 : chunk * 5 + 5]):
            if "A" <= char <= "Z":
                bits |= 1 << position
        suffix += _SUFFIX_CHARS[bits]
    return value + suffix


def is_true(value: str) -> bool:
    return value.strip().lower() in TRUE_VALUES


def read_csv(path: Path, required: set[str]):
    with path.open(newline="", encoding="utf-8-sig") as source:
        reader = csv.DictReader(source)
        if reader.fieldnames is None or not required.issubset(reader.fieldnames):
            raise ValueError(f"{path}: required columns: {', '.join(sorted(required))}")
        for line, raw in enumerate(reader, start=2):
            if any(raw.get(column) is None for column in required):
                raise ValueError(f"{path}:{line}: missing required CSV cell")
            yield line, {
                column: (value or "").strip() for column, value in raw.items() if column
            }


def load_v1_rows(path: Path) -> dict[str, dict[str, object]]:
    """Return record SFID -> its v1 row; "deleted" is a bool, the rest strings."""
    rows: dict[str, dict[str, object]] = {}
    required = {
        "record_sfid",
        "project_sfid",
        "committee_sfid",
        "contact_sfid",
        "isdeleted",
    }
    for line, row in read_csv(path, required):
        record = normalize_sfid(row["record_sfid"])
        if not record or record in rows:
            raise ValueError(f"{path}:{line}: empty or duplicate record_sfid")
        rows[record] = {
            "project_sfid": normalize_sfid(row["project_sfid"]),
            "committee_sfid": normalize_sfid(row["committee_sfid"]),
            "contact_sfid": normalize_sfid(row["contact_sfid"]),
            "deleted": is_true(row["isdeleted"]),
        }
    return rows


def load_merges(path: Path) -> dict[str, tuple[str, str]]:
    """Return origin -> (target, merged_at), keeping the latest merge per origin."""
    merges: dict[str, tuple[str, str]] = {}
    for line, row in read_csv(path, {"origin_id", "target_id", "merged_at"}):
        origin = normalize_sfid(row["origin_id"])
        target = normalize_sfid(row["target_id"])
        if not origin or not target:
            raise ValueError(f"{path}:{line}: empty origin_id or target_id")
        if origin == target:
            continue
        current = merges.get(origin)
        if current is None or row["merged_at"] > current[1]:
            merges[origin] = (target, row["merged_at"])
    return merges


def load_mappings(path: Path) -> dict[str, str]:
    """Return live mapping key -> value; tombstoned keys are dropped."""
    live = {}
    for line, row in read_csv(path, {"mapping_key", "mapping_value", "tombstoned"}):
        key = row["mapping_key"]
        if not key or key in live:
            raise ValueError(f"{path}:{line}: empty or duplicate mapping_key")
        if not is_true(row["tombstoned"]) and row["mapping_value"] != "!del":
            live[key] = row["mapping_value"]
    return live


def load_keyed(path: Path, key: str, required: set[str]) -> dict[str, dict[str, str]]:
    rows = {}
    for line, row in read_csv(path, required | {key}):
        identifier = row[key] if key != "contact_sfid" else normalize_sfid(row[key])
        if not identifier or identifier in rows:
            raise ValueError(f"{path}:{line}: empty or duplicate {key}")
        rows[identifier] = row
    return rows


def final_target(contact: str, merges: dict[str, tuple[str, str]]):
    """Follow a merge chain (A->B->C) to its surviving contact.

    Returns (final_target, merged_at of the first hop), or ("", "") when the
    contact was never merged away. A cycle stops at the last unseen contact.
    """
    if contact not in merges:
        return "", ""
    first_merged_at = merges[contact][1]
    seen = {contact}
    current = contact
    while current in merges:
        nxt = merges[current][0]
        if nxt in seen:
            break
        seen.add(nxt)
        current = nxt
    return current, first_merged_at


def parse_reverse(value: str):
    """Mirror parseCommitteeMemberReverseMapping (ingest_indexer.go).

    Returns (project, committee, record, contact) or None when unparseable.
    A UUID third field is the legacy record form (no contact). The project
    field may be empty: handleCommitteeMemberUpdate writes ":<committee>:<contact>"
    when the v1 row has no project_name__c, and the Go parser accepts it.
    """
    parts = value.split(":", 2)
    if len(parts) != 3 or not parts[1] or not parts[2]:
        return None
    project, committee, third = (part.strip() for part in parts)
    if UUID_RE.match(third):
        return normalize_sfid(project), normalize_sfid(committee), third, ""
    if not SFID_RE.match(third):
        return None
    return normalize_sfid(project), normalize_sfid(committee), "", normalize_sfid(third)


def compare(v1_rows, merges, mappings, contacts=None, v2_members=None):
    forward_by_member: dict[str, list[str]] = defaultdict(list)
    owner_by_record: dict[str, str] = {}
    committee_by_member: dict[str, str] = {}
    for key, value in mappings.items():
        if not key.startswith(FORWARD_PREFIX):
            continue
        record = normalize_sfid(key[len(FORWARD_PREFIX) :])
        committee_uid, _, member_uid = value.rpartition(":")
        if value.count(":") > 1 or not member_uid:
            # handleCommitteeMemberUpdate accepts only "<committee>:<member>"
            # or a bare member UID; anything else takes its create path, so
            # the key does not name an owner (forward_mapping_missing).
            continue
        forward_by_member[member_uid].append(record)
        if owner_by_record.get(record, member_uid) != member_uid:
            # A 15-char and an 18-char key for one record name different
            # members. handleCommitteeMemberUpdate reads the exact key the WAL
            # sends, which the export does not show, so neither owner is
            # trusted: OWNER_CONFLICT matches no member (record_owner_conflict).
            owner_by_record[record] = OWNER_CONFLICT
        else:
            owner_by_record[record] = member_uid
        if committee_uid:
            committee_by_member[member_uid] = committee_uid

    rows_by_committee_contact: dict[tuple[str, str], list[str]] = defaultdict(list)
    for record, row in v1_rows.items():
        if not row["deleted"]:
            rows_by_committee_contact[
                (row["committee_sfid"], row["contact_sfid"])
            ].append(record)

    for key in sorted(mappings):
        if not key.startswith(REVERSE_PREFIX):
            continue
        member_uid = key[len(REVERSE_PREFIX) :]
        out = dict.fromkeys(FIELDS, "")
        out["member_uid"] = member_uid
        out["committee_uid"] = committee_by_member.get(member_uid, "")
        if v2_members and member_uid in v2_members:
            out["committee_uid"] = out["committee_uid"] or v2_members[member_uid].get(
                "committee_uid", ""
            )

        parsed = parse_reverse(mappings[key])
        if parsed is None:
            out["status"] = "bad_reverse_mapping"
            yield out
            continue
        project, committee, legacy_record, mapped_contact = parsed
        out.update(
            project_sfid=project,
            committee_sfid=committee,
            mapped_contact_sfid=mapped_contact,
        )

        record, source = resolve_record(
            member_uid,
            mappings,
            forward_by_member,
            legacy_record,
            rows_by_committee_contact,
            committee,
            mapped_contact,
        )
        out["record_sfid"], out["record_source"] = record, source

        target, merged_at = (
            final_target(mapped_contact, merges) if mapped_contact else ("", "")
        )
        if record and owner_by_record.get(record, member_uid) != member_uid:
            # The record's forward mapping names another member (e.g. a stale
            # companion), so a PATCH of that row would re-sync the other member.
            out["status"] = "record_owner_conflict"
            out["merge_target_sfid"], out["merged_at"] = target, merged_at
            yield out
            continue
        row = v1_rows.get(record) if record else None

        if row is None:
            out["status"] = (
                "origin_still_referenced"
                if target
                else ("record_unresolved" if not record else "record_missing_v1")
            )
            out["merge_target_sfid"], out["merged_at"] = target, merged_at
            yield out
            continue

        current = row["contact_sfid"]
        out["v1_contact_sfid"] = current
        if not out["project_sfid"]:
            # Empty in the reverse mapping; the re-sync PATCH path needs one.
            out["project_sfid"] = row["project_sfid"]
        out["username_check"] = username_check(
            member_uid, current, contacts, v2_members
        )

        if row["deleted"]:
            out["status"] = "record_deleted_v1"
        elif row["committee_sfid"] != committee:
            out["status"] = "committee_mismatch"
        elif not mapped_contact:
            out["status"] = (
                "username_drift"
                if out["username_check"] == "mismatch"
                else "legacy_reverse"
            )
        elif mapped_contact != current:
            if target == current:
                out["status"] = "contact_drift_merge"
                out["merge_target_sfid"], out["merged_at"] = target, merged_at
            else:
                out["status"] = "contact_drift_other"
                out["merge_target_sfid"], out["merged_at"] = target, merged_at
        elif out["username_check"] == "mismatch":
            out["status"] = "username_drift"
        else:
            out["status"] = "ok"
        if out["status"] in RESYNC_STATUSES and record not in owner_by_record:
            # handleCommitteeMemberUpdate finds the member only by the live
            # record-keyed forward mapping: on a miss it creates a member, and
            # on a tombstone it skips the event, so a re-sync would not update
            # this member.
            out["status"] = "forward_mapping_missing"
        yield out


def resolve_record(
    member_uid,
    mappings,
    forward_by_member,
    legacy_record,
    rows_by_committee_contact,
    committee,
    mapped_contact,
):
    companion = mappings.get(COMPANION_PREFIX + member_uid, "")
    if companion:
        return normalize_sfid(companion), "companion"
    # A forward key can hold the contact SFID instead of a record SFID
    # (pre-#4079 members, or a create result without a record ID), so it
    # does not name the row; leave those to the committee/contact fallback.
    forwards = [
        record
        for record in forward_by_member.get(member_uid, [])
        if record != mapped_contact
    ]
    if len(forwards) == 1:
        return forwards[0], "forward"
    if legacy_record:
        return legacy_record, "legacy_reverse"
    if mapped_contact:
        candidates = rows_by_committee_contact.get((committee, mapped_contact), [])
        if len(candidates) == 1:
            return candidates[0], "committee_contact"
    return "", "ambiguous_forward" if len(forwards) > 1 else ""


def username_check(member_uid, contact, contacts, v2_members) -> str:
    if not contacts or not v2_members:
        return "unknown"
    member = v2_members.get(member_uid)
    person = contacts.get(contact)
    if member is None or person is None or is_true(person.get("isdeleted", "")):
        return "unknown"
    v2_hash = member.get("username_sha256", "")
    v1_hash = person.get("username_sha256", "")
    if not v2_hash or not v1_hash:
        # sync-helper sends no username for empty or unsafe uids; committee-service
        # then resolves one from the seat email, so a blank side proves nothing.
        return "unknown"
    return "match" if v2_hash == v1_hash else "mismatch"


def affected_users(results, merges):
    reasons: dict[str, set[str]] = defaultdict(set)
    for origin in merges:
        target, _ = final_target(origin, merges)
        reasons[target].add("merge_target")
    for row in results:
        if (
            row["status"] in RESYNC_STATUSES | {"forward_mapping_missing"}
            and row["v1_contact_sfid"]
        ):
            reasons[row["v1_contact_sfid"]].add(row["status"])
    for contact in sorted(reasons):
        yield {"contact_sfid": contact, "reason": ";".join(sorted(reasons[contact]))}


def write_csv(path: Path, fields, rows) -> None:
    with path.open("w", newline="", encoding="utf-8") as sink:
        writer = csv.DictWriter(sink, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--v1-rows", type=Path, required=True)
    parser.add_argument("--merges", type=Path, required=True)
    parser.add_argument("--mappings", type=Path, required=True)
    parser.add_argument("--contacts", type=Path)
    parser.add_argument("--v2-members", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--users-output", type=Path)
    args = parser.parse_args()

    try:
        v1_rows = load_v1_rows(args.v1_rows)
        merges = load_merges(args.merges)
        mappings = load_mappings(args.mappings)
        contacts = (
            load_keyed(args.contacts, "contact_sfid", {"isdeleted", "username_sha256"})
            if args.contacts
            else None
        )
        v2_members = (
            load_keyed(
                args.v2_members, "member_uid", {"committee_uid", "username_sha256"}
            )
            if args.v2_members
            else None
        )
        results = list(compare(v1_rows, merges, mappings, contacts, v2_members))
        write_csv(args.output, FIELDS, results)
        if args.users_output:
            write_csv(args.users_output, USER_FIELDS, affected_users(results, merges))
    except (OSError, ValueError) as exc:
        parser.error(str(exc))

    summary = Counter(row["status"] for row in results)
    json.dump(
        {
            "members": len(results),
            "merges": len(merges),
            "status": dict(sorted(summary.items())),
        },
        sys.stdout,
        indent=2,
    )
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
