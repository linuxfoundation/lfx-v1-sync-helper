# Copyright The Linux Foundation and each contributor to LFX.
# SPDX-License-Identifier: MIT

import csv
import tempfile
import unittest
from pathlib import Path

from detect_member_contact_drift import (
    affected_users,
    compare,
    final_target,
    load_mappings,
    load_merges,
    load_v1_rows,
    normalize_sfid,
)

PROJECT = "a0950000001TestAAA"
COMMITTEE = "a0950000002TestAAA"
OTHER_COMMITTEE = "a0950000003TestAAA"
OLD = "lfOldContactId0001"
MID = "00Q5000000MidLdAAA"
NEW = "0035000000XyZabAAF"
STRANGER = "0035000000OtherAAA"


def uid(n: int) -> str:
    return f"00000000-0000-4000-8000-{n:012d}"


def rec(n: int) -> str:
    return f"a0B41000000{n:04d}AAA"


def v1(record, contact, committee=COMMITTEE, deleted=False):
    return record, {
        "project_sfid": PROJECT,
        "committee_sfid": committee,
        "contact_sfid": contact,
        "deleted": deleted,
    }


class DetectMemberContactDriftTests(unittest.TestCase):
    def test_classifies_every_status(self):
        committee_uid = uid(999)
        v1_rows = dict(
            [
                v1(rec(1), NEW),  # merged row, mapping stale
                v1(rec(2), NEW),  # in sync
                v1(rec(3), NEW),  # chained merge OLD -> MID -> NEW
                v1(rec(4), NEW),  # contact changed without a merge record
                v1(rec(5), NEW, deleted=True),
                v1(rec(6), NEW, committee=OTHER_COMMITTEE),
                v1(rec(7), NEW),  # legacy reverse mapping
            ]
        )
        merges = {OLD: (MID, "2024-01-01"), MID: (NEW, "2025-01-01")}
        mappings = {
            REVERSE + uid(1): f"{PROJECT}:{COMMITTEE}:{MID}",
            COMPANION + uid(1): rec(1),
            FORWARD + rec(1): f"{committee_uid}:{uid(1)}",
            REVERSE + uid(2): f"{PROJECT}:{COMMITTEE}:{NEW}",
            FORWARD + rec(2): f"{committee_uid}:{uid(2)}",
            REVERSE + uid(3): f"{PROJECT}:{COMMITTEE}:{OLD}",
            COMPANION + uid(3): rec(3),
            FORWARD + rec(3): f"{committee_uid}:{uid(3)}",
            REVERSE + uid(4): f"{PROJECT}:{COMMITTEE}:{STRANGER}",
            COMPANION + uid(4): rec(4),
            FORWARD + rec(4): f"{committee_uid}:{uid(4)}",
            REVERSE + uid(5): f"{PROJECT}:{COMMITTEE}:{NEW}",
            COMPANION + uid(5): rec(5),
            REVERSE + uid(6): f"{PROJECT}:{COMMITTEE}:{NEW}",
            COMPANION + uid(6): rec(6),
            REVERSE + uid(7): f"{PROJECT}:{COMMITTEE}:{uid(7)}",
            FORWARD + rec(7): uid(7),  # legacy bare member UID
            # Old contact still referenced, row moved and no record link.
            REVERSE + uid(8): f"{PROJECT}:{COMMITTEE}:{OLD}",
            # Record link points at a row that is gone from v1.
            REVERSE + uid(9): f"{PROJECT}:{COMMITTEE}:{NEW}",
            COMPANION + uid(9): rec(9),
            REVERSE + uid(10): "not-a-mapping",
            REVERSE + uid(11): f"{PROJECT}:{COMMITTEE}:{STRANGER}",
        }

        rows = {r["member_uid"]: r for r in compare(v1_rows, merges, mappings)}
        self.assertEqual(
            {member: row["status"] for member, row in rows.items()},
            {
                uid(1): "contact_drift_merge",
                uid(2): "ok",
                uid(3): "contact_drift_merge",
                uid(4): "contact_drift_other",
                uid(5): "record_deleted_v1",
                uid(6): "committee_mismatch",
                uid(7): "legacy_reverse",
                uid(8): "origin_still_referenced",
                uid(9): "record_missing_v1",
                uid(10): "bad_reverse_mapping",
                uid(11): "record_unresolved",
            },
        )
        self.assertEqual(rows[uid(2)]["committee_uid"], committee_uid)
        self.assertEqual(rows[uid(2)]["record_source"], "forward")
        self.assertEqual(rows[uid(7)]["record_source"], "forward")
        self.assertEqual(rows[uid(3)]["merge_target_sfid"], NEW)
        self.assertEqual(rows[uid(3)]["merged_at"], "2024-01-01")
        self.assertEqual(rows[uid(8)]["merge_target_sfid"], NEW)

    def test_empty_project_field_takes_project_from_v1_row(self):
        committee_uid = uid(999)
        v1_rows = dict([v1(rec(1), NEW)])
        mappings = {
            # handleCommitteeMemberUpdate writes an empty project field when
            # the v1 row has no project_name__c.
            REVERSE + uid(1): f":{COMMITTEE}:{OLD}",
            COMPANION + uid(1): rec(1),
            FORWARD + rec(1): f"{committee_uid}:{uid(1)}",
            # An empty committee or contact field is still unparseable.
            REVERSE + uid(2): f"{PROJECT}::{NEW}",
            REVERSE + uid(3): f"{PROJECT}:{COMMITTEE}:",
        }
        rows = {
            r["member_uid"]: r
            for r in compare(v1_rows, {OLD: (NEW, "2024-01-01")}, mappings)
        }
        self.assertEqual(rows[uid(1)]["status"], "contact_drift_merge")
        self.assertEqual(rows[uid(1)]["project_sfid"], PROJECT)
        self.assertEqual(rows[uid(2)]["status"], "bad_reverse_mapping")
        self.assertEqual(rows[uid(3)]["status"], "bad_reverse_mapping")

    def test_committee_contact_fallback_and_ambiguity(self):
        v1_rows = dict([v1(rec(1), NEW), v1(rec(2), STRANGER), v1(rec(3), STRANGER)])
        mappings = {
            REVERSE + uid(1): f"{PROJECT}:{COMMITTEE}:{NEW}",
            REVERSE + uid(2): f"{PROJECT}:{COMMITTEE}:{STRANGER}",
        }
        rows = {r["member_uid"]: r for r in compare(v1_rows, {}, mappings)}
        self.assertEqual(rows[uid(1)]["status"], "ok")
        self.assertEqual(rows[uid(1)]["record_source"], "committee_contact")
        self.assertEqual(rows[uid(2)]["status"], "record_unresolved")

    def test_contact_keyed_forward_uses_committee_contact_fallback(self):
        committee_uid = uid(999)
        v1_rows = dict([v1(rec(1), NEW)])
        mappings = {
            REVERSE + uid(1): f"{PROJECT}:{COMMITTEE}:{NEW}",
            # Forward keyed by the contact SFID, not the record SFID.
            FORWARD + NEW: f"{committee_uid}:{uid(1)}",
        }
        rows = {r["member_uid"]: r for r in compare(v1_rows, {}, mappings)}
        self.assertEqual(rows[uid(1)]["status"], "ok")
        self.assertEqual(rows[uid(1)]["record_sfid"], rec(1))
        self.assertEqual(rows[uid(1)]["record_source"], "committee_contact")
        self.assertEqual(rows[uid(1)]["committee_uid"], committee_uid)

    def test_record_owned_by_another_member_is_not_actionable(self):
        committee_uid = uid(999)
        v1_rows = dict([v1(rec(1), NEW), v1(rec(2), NEW)])
        merges = {OLD: (NEW, "2024-01-01")}
        mappings = {
            # Stale companion: rec(1) is owned by uid(2)'s forward mapping.
            REVERSE + uid(1): f"{PROJECT}:{COMMITTEE}:{OLD}",
            COMPANION + uid(1): rec(1),
            REVERSE + uid(2): f"{PROJECT}:{COMMITTEE}:{OLD}",
            FORWARD + rec(1): f"{committee_uid}:{uid(2)}",
            # Legacy bare member UID owning its own record is not a conflict.
            REVERSE + uid(3): f"{PROJECT}:{COMMITTEE}:{OLD}",
            COMPANION + uid(3): rec(2),
            FORWARD + rec(2): uid(3),
        }
        rows = {r["member_uid"]: r for r in compare(v1_rows, merges, mappings)}
        self.assertEqual(rows[uid(1)]["status"], "record_owner_conflict")
        self.assertEqual(rows[uid(1)]["record_sfid"], rec(1))
        self.assertEqual(rows[uid(1)]["merge_target_sfid"], NEW)
        self.assertEqual(rows[uid(2)]["status"], "contact_drift_merge")
        self.assertEqual(rows[uid(3)]["status"], "contact_drift_merge")

    def test_conflicting_15_and_18_char_forward_owners(self):
        short = "a0B410000005555"
        full = normalize_sfid(short)
        v1_rows = dict([v1(full, NEW)])
        merges = {OLD: (NEW, "2024-01-01")}
        forwards = [(FORWARD + full, uid(2)), (FORWARD + short, uid(1))]
        # Neither key order may let the last owner win.
        for order in (forwards, forwards[::-1]):
            mappings = {
                REVERSE + uid(1): f"{PROJECT}:{COMMITTEE}:{OLD}",
                COMPANION + uid(1): short,
                REVERSE + uid(2): f"{PROJECT}:{COMMITTEE}:{OLD}",
                COMPANION + uid(2): full,
                **{key: f"{uid(999)}:{member}" for key, member in order},
            }
            rows = {r["member_uid"]: r for r in compare(v1_rows, merges, mappings)}
            self.assertEqual(rows[uid(1)]["status"], "record_owner_conflict")
            self.assertEqual(rows[uid(2)]["status"], "record_owner_conflict")

    def test_missing_forward_mapping_is_not_actionable(self):
        committee_uid = uid(999)
        v1_rows = dict([v1(rec(1), NEW), v1(rec(2), NEW), v1(rec(3), NEW)])
        merges = {OLD: (NEW, "2024-01-01")}
        mappings = {
            # Companion only: no forward mapping for the record.
            REVERSE + uid(1): f"{PROJECT}:{COMMITTEE}:{OLD}",
            COMPANION + uid(1): rec(1),
            # Contact differs without a merge, no forward mapping.
            REVERSE + uid(2): f"{PROJECT}:{COMMITTEE}:{STRANGER}",
            COMPANION + uid(2): rec(2),
            # Live forward mapping naming this member stays actionable.
            REVERSE + uid(3): f"{PROJECT}:{COMMITTEE}:{OLD}",
            COMPANION + uid(3): rec(3),
            FORWARD + rec(3): f"{committee_uid}:{uid(3)}",
        }
        rows = {r["member_uid"]: r for r in compare(v1_rows, merges, mappings)}
        self.assertEqual(rows[uid(1)]["status"], "forward_mapping_missing")
        self.assertEqual(rows[uid(1)]["record_sfid"], rec(1))
        self.assertEqual(rows[uid(1)]["merge_target_sfid"], NEW)
        self.assertEqual(rows[uid(2)]["status"], "forward_mapping_missing")
        self.assertEqual(rows[uid(3)]["status"], "contact_drift_merge")

    def test_malformed_forward_mapping_is_not_actionable(self):
        # handleCommitteeMemberUpdate takes its create path for a colon-form
        # value that is not exactly "<committee>:<member>" with a member UID.
        committee_uid = uid(999)
        v1_rows = dict([v1(rec(1), NEW), v1(rec(2), NEW)])
        mappings = {
            REVERSE + uid(1): f"{PROJECT}:{COMMITTEE}:{OLD}",
            COMPANION + uid(1): rec(1),
            FORWARD + rec(1): f"{committee_uid}:extra:{uid(1)}",
            REVERSE + uid(2): f"{PROJECT}:{COMMITTEE}:{OLD}",
            COMPANION + uid(2): rec(2),
            FORWARD + rec(2): f"{committee_uid}:",
        }
        rows = {
            r["member_uid"]: r for r in compare(v1_rows, {OLD: (NEW, "1")}, mappings)
        }
        self.assertEqual(rows[uid(1)]["status"], "forward_mapping_missing")
        self.assertEqual(rows[uid(2)]["status"], "forward_mapping_missing")

    def test_tombstoned_forward_mapping_is_not_actionable(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "mappings.csv"
            write(
                path,
                ["mapping_key", "mapping_value", "tombstoned"],
                [
                    [REVERSE + uid(1), f"{PROJECT}:{COMMITTEE}:{OLD}", "f"],
                    [COMPANION + uid(1), rec(1), "f"],
                    [FORWARD + rec(1), "", "t"],
                ],
            )
            mappings = load_mappings(path)
        rows = list(compare(dict([v1(rec(1), NEW)]), {OLD: (NEW, "1")}, mappings))
        self.assertEqual(rows[0]["status"], "forward_mapping_missing")

    def test_username_check(self):
        v1_rows = dict([v1(rec(1), NEW), v1(rec(2), NEW), v1(rec(3), NEW)])
        mappings = {}
        for n in (1, 2, 3):
            mappings[REVERSE + uid(n)] = f"{PROJECT}:{COMMITTEE}:{NEW}"
            mappings[COMPANION + uid(n)] = rec(n)
            mappings[FORWARD + rec(n)] = uid(n)
        contacts = {NEW: {"isdeleted": "f", "username_sha256": "h-new"}}
        v2_members = {
            uid(1): {"committee_uid": "", "username_sha256": "h-new"},
            uid(2): {"committee_uid": "", "username_sha256": "h-old"},
            uid(3): {"committee_uid": "", "username_sha256": ""},
        }
        rows = {
            r["member_uid"]: r
            for r in compare(v1_rows, {}, mappings, contacts, v2_members)
        }
        self.assertEqual(rows[uid(1)]["status"], "ok")
        self.assertEqual(rows[uid(2)]["status"], "username_drift")
        self.assertEqual(rows[uid(3)]["username_check"], "unknown")
        self.assertEqual(rows[uid(3)]["status"], "ok")

    def test_final_target_handles_chains_and_cycles(self):
        merges = {"A": ("B", "1"), "B": ("C", "2"), "X": ("Y", "3"), "Y": ("X", "4")}
        self.assertEqual(final_target("A", merges), ("C", "1"))
        self.assertEqual(final_target("C", merges), ("", ""))
        self.assertEqual(final_target("X", merges)[0], "Y")

    def test_normalize_sfid(self):
        self.assertEqual(normalize_sfid("0035000000XyZab"), "0035000000XyZabAAF")
        self.assertEqual(normalize_sfid(OLD), OLD)

    def test_affected_users(self):
        results = [
            {"status": "contact_drift_merge", "v1_contact_sfid": NEW},
            {"status": "ok", "v1_contact_sfid": STRANGER},
        ]
        users = list(affected_users(results, {OLD: (NEW, "1"), MID: (STRANGER, "2")}))
        self.assertEqual(
            users,
            [
                {"contact_sfid": STRANGER, "reason": "merge_target"},
                {"contact_sfid": NEW, "reason": "contact_drift_merge;merge_target"},
            ],
        )

    def test_loaders(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            rows_path = base / "rows.csv"
            write(
                rows_path,
                [
                    "record_sfid",
                    "project_sfid",
                    "committee_sfid",
                    "contact_sfid",
                    "isdeleted",
                ],
                [[rec(1), PROJECT, COMMITTEE, "0035000000XyZab", "t"]],
            )
            loaded = load_v1_rows(rows_path)
            self.assertEqual(loaded[rec(1)]["contact_sfid"], NEW)
            self.assertTrue(loaded[rec(1)]["deleted"])

            merges_path = base / "merges.csv"
            write(
                merges_path,
                ["origin_id", "target_id", "merged_at"],
                [[OLD, MID, "2024-01-01"], [OLD, NEW, "2025-01-01"], [NEW, NEW, "x"]],
            )
            self.assertEqual(load_merges(merges_path), {OLD: (NEW, "2025-01-01")})

            mappings_path = base / "mappings.csv"
            write(
                mappings_path,
                ["mapping_key", "mapping_value", "tombstoned"],
                [["a", "1", "f"], ["b", "", "t"], ["c", "!del", "false"]],
            )
            self.assertEqual(load_mappings(mappings_path), {"a": "1"})

            write(
                mappings_path,
                ["mapping_key", "mapping_value", "tombstoned"],
                [["a", "1", "f"], ["a", "2", "f"]],
            )
            with self.assertRaises(ValueError):
                load_mappings(mappings_path)
            write(mappings_path, ["mapping_key"], [["a"]])
            with self.assertRaises(ValueError):
                load_mappings(mappings_path)


REVERSE = "committee_member.uid."
COMPANION = "committee_member.record_sfid."
FORWARD = "committee_member.sfid."


def write(path: Path, header, rows) -> None:
    with path.open("w", newline="", encoding="utf-8") as sink:
        writer = csv.writer(sink)
        writer.writerow(header)
        writer.writerows(rows)


if __name__ == "__main__":
    unittest.main()
