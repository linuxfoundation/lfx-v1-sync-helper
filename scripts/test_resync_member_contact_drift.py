# Copyright The Linux Foundation and each contributor to LFX.
# SPDX-License-Identifier: MIT

import json
import tempfile
import unittest
from pathlib import Path

from resync_member_contact_drift import (
    AuthAbort,
    Client,
    WritesDisabled,
    build_body,
    load_work,
    result_exit_code,
    run,
)

RECORD = "11111111-1111-4111-8111-111111111111"
CONTACT = "0035000000XyZabAAF"


def item(**overrides):
    base = {
        "member_uid": "22222222-2222-4222-8222-222222222222",
        "record_sfid": RECORD,
        "project_sfid": "a0950000001TestAAA",
        "committee_sfid": "33333333-3333-4333-8333-333333333333",
        "contact_sfid": CONTACT,
        "conflicting_siblings": 0,
    }
    base.update(overrides)
    return base


class FakeTransport:
    def __init__(self, members, patch_status=200):
        self.members = members
        self.patch_status = patch_status
        self.calls = []

    def __call__(self, method, url, headers, data, timeout):
        self.calls.append((method, url, json.loads(data) if data else None))
        if method == "GET":
            body = {"Data": self.members, "Metadata": {"TotalSize": len(self.members)}}
            return 200, json.dumps(body).encode()
        return self.patch_status, b"{}"


def client(transport, apply):
    return Client(
        rate=0,
        allow_writes=apply,
        transport=transport,
        token_fn=lambda: "tok",
        sleep=lambda _: None,
    )


class ResyncTests(unittest.TestCase):
    def test_dry_run_sends_no_patch(self):
        t = FakeTransport(
            [{"ID": RECORD, "MemberID": CONTACT, "RoleStartDate": "2024-01-02"}]
        )
        results = list(run(client(t, False), [item()], apply=False))
        self.assertEqual(results[0]["status"], "would_patch")
        self.assertEqual([c[0] for c in t.calls], ["GET"])

    def test_apply_sends_same_dates(self):
        member = {
            "ID": RECORD,
            "MemberID": CONTACT,
            "RoleStartDate": "2024-01-02",
            "VotingEndDate": None,
            "Title": "Chair",
        }
        t = FakeTransport([member])
        results = list(run(client(t, True), [item()], apply=True))
        self.assertEqual(results[0]["status"], "patched")
        method, url, body = t.calls[-1]
        self.assertEqual(method, "PATCH")
        self.assertTrue(url.endswith(f"/members/{CONTACT}"))
        self.assertEqual(body, {"RoleStartDate": "2024-01-02"})

    def test_skips(self):
        cases = [
            ([], "skipped_member_gone"),
            (
                [{"ID": RECORD, "MemberID": CONTACT}, {"ID": "x", "MemberID": CONTACT}],
                "skipped_duplicate_contact",
            ),
            ([{"ID": "other", "MemberID": CONTACT}], "skipped_record_mismatch"),
            (
                [{"ID": RECORD, "MemberID": CONTACT, "VotingStatus": ""}],
                "skipped_no_body",
            ),
        ]
        for members, status in cases:
            t = FakeTransport(members)
            self.assertEqual(
                next(run(client(t, True), [item()], apply=True))["status"], status
            )
            self.assertNotIn("PATCH", [c[0] for c in t.calls])

    def test_sibling_guard_and_limit(self):
        t = FakeTransport([{"ID": RECORD, "MemberID": CONTACT, "Title": "Chair"}])
        work = [
            item(conflicting_siblings=2),
            item(conflicting_siblings=None),
            item(),
            item(),
        ]
        statuses = [r["status"] for r in run(client(t, True), work, True, limit=1)]
        self.assertEqual(
            statuses,
            [
                "skipped_sibling_conflict",
                "skipped_no_sibling_check",
                "patched",
                "skipped_limit",
            ],
        )

    def test_failed_patches_count_toward_limit(self):
        t = FakeTransport(
            [{"ID": RECORD, "MemberID": CONTACT, "Title": "Chair"}], patch_status=503
        )
        statuses = [
            r["status"] for r in run(client(t, True), [item(), item()], True, 1)
        ]
        self.assertEqual(statuses, ["failed_http_503", "skipped_limit"])
        self.assertEqual([c[0] for c in t.calls].count("PATCH"), 1)

    def test_skip_before_patch_does_not_count_toward_limit(self):
        t = FakeTransport([])
        statuses = [
            r["status"] for r in run(client(t, True), [item(), item()], True, 1)
        ]
        self.assertEqual(statuses, ["skipped_member_gone", "skipped_member_gone"])

    def test_load_work_blank_sibling_count_is_unchecked(self):
        other = "44444444-4444-4444-8444-444444444444"
        bad = "55555555-5555-4555-8555-555555555555"
        with tempfile.TemporaryDirectory() as tmp:
            drift = Path(tmp, "drift.csv")
            siblings = Path(tmp, "siblings.csv")
            header = (
                "status,member_uid,project_sfid,committee_sfid,"
                "record_sfid,v1_contact_sfid\n"
            )
            rows = "".join(
                f"contact_drift_merge,m,a0950000001TestAAA,c,{r},{CONTACT}\n"
                for r in (RECORD, other, bad)
            )
            drift.write_text(header + rows, encoding="utf-8")
            siblings.write_text(
                f"record_sfid,conflicting_siblings\n{RECORD},\n{other},0\n{bad},x\n",
                encoding="utf-8",
            )
            work = {w["record_sfid"]: w for w in load_work(drift, siblings)}
        self.assertIsNone(work[RECORD]["conflicting_siblings"])
        self.assertEqual(work[other]["conflicting_siblings"], 0)
        self.assertIsNone(work[bad]["conflicting_siblings"])

    def test_result_exit_code(self):
        self.assertEqual(result_exit_code({"patched": 2, "skipped_limit": 1}), 0)
        self.assertEqual(result_exit_code({"patched": 1, "skipped_read_failed": 1}), 1)
        self.assertEqual(result_exit_code({"failed_http_0": 1}), 1)

    def test_writes_disabled_and_auth_abort(self):
        t = FakeTransport([], patch_status=403)
        with self.assertRaises(WritesDisabled):
            client(t, False).request("PATCH", "x", body={})
        with self.assertRaises(AuthAbort):
            client(t, True).request("PATCH", "x", body={})

    def test_build_body(self):
        self.assertEqual(
            build_body({"OrganizationID": "001"}), {"OrganizationID": "001"}
        )
        self.assertEqual(
            build_body({"Status": "Active", "VotingStatus": "Observer"}),
            {"Status": "Active"},
        )
        with self.assertRaises(ValueError):
            build_body({"RoleStartDate": "2024-01-02T00:00:00Z"})


if __name__ == "__main__":
    unittest.main()
