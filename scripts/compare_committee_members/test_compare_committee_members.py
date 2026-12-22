# Copyright The Linux Foundation and each contributor to LFX.
# SPDX-License-Identifier: MIT

"""Offline tests for compare_committee_members.

Placeholder people and example.com emails only; no network.
"""

import contextlib
import http.client
import io
import json
import os
import pathlib
import re
import subprocess
import tempfile
import unittest
import urllib.error
import urllib.parse
import urllib.request
import urllib.response
from typing import ClassVar
from unittest import mock

import compare_committee_members as ccm

ORG = "0010000000OrgAAAAA"
REC = "00000000-0000-4000-8000-00000000000{}"
UID = "10000000-0000-4000-8000-00000000000{}"


def v1_row(n=1, **kw):
    row = {
        "ID": REC.format(n),
        "MemberID": "0030000000AbCdEAAA",
        "FirstName": "First",
        "LastName": "Last",
        "Email": f"First.Last{n}@example.com",
        "Username": f"first-last{n}",
        "OrganizationID": ORG,
        "Organization": {"ID": ORG, "Name": "Example Org", "Website": "example.com"},
        "Title": "Engineer",
        "Role": "Chair",
        "RoleStartDate": "2020-01-02",
        "VotingStatus": "Voting Rep",
        "VotingStartDate": "2020-01-02",
        "VotingEndDate": "2026-12-31",
        "AppointedBy": "Membership Entitlement",
        "Status": "Active",
    }
    row.update(kw)
    return row


def v2_member(n=1, **kw):
    m = {
        "uid": UID.format(n),
        "first_name": "First",
        "last_name": "Last",
        "email": f"First.Last{n}@example.com",
        "username": f"first-last{n}",
        "organization": {
            "id": ORG[:15],
            "name": "Example Org",
            "website": "https://www.example.com/",
        },
        "job_title": "Engineer",
        "role": {"name": "Chair", "start_date": "2020-01-02T00:00:00Z"},
        "voting": {
            "status": "Voting Rep",
            "start_date": "2020-01-02",
            "end_date": "2026-12-31",
        },
        "appointed_by": "Membership Entitlement",
        "status": "Active",
    }
    m.update(kw)
    return m


def fields(findings):
    return {(f["kind"], f["field"], f["tag"]) for f in findings}


class CompareRosters(unittest.TestCase):
    def test_identical(self):
        f, st = ccm.compare_rosters(
            [v1_row(1), v1_row(2)], [v2_member(1), v2_member(2)]
        )
        self.assertEqual(f, [])
        self.assertEqual(st, {"v1_members": 2, "v2_members": 2})

    def test_pairs_by_email_case_insensitively(self):
        f, _ = ccm.compare_rosters(
            [v1_row(1)], [v2_member(1, email="first.last1@example.com")]
        )
        self.assertEqual(fields(f), {("field", "email_case", "real")})

    def test_one_sided(self):
        f, _ = ccm.compare_rosters([v1_row(1)], [v2_member(2)])
        self.assertEqual(fields(f), {("v1_only", "", "real"), ("v2_only", "", "real")})

    def test_one_sided_alternate_email_by_username(self):
        f, _ = ccm.compare_rosters(
            [v1_row(1)],
            [v2_member(1), v2_member(2, username="first-last1")],
        )
        self.assertEqual(fields(f), {("v2_only", "", "known-gap:alternate-email")})
        self.assertEqual(f[0]["matched_emails"], ["first.last1@example.com"])
        f, _ = ccm.compare_rosters(
            [v1_row(1), v1_row(2, Username="first-last1")], [v2_member(1)]
        )
        self.assertEqual(fields(f), {("v1_only", "", "known-gap:alternate-email")})

    def test_one_sided_without_username_stays_real(self):
        f, _ = ccm.compare_rosters(
            [v1_row(1, Username="")], [v2_member(2, username="")]
        )
        self.assertEqual(fields(f), {("v1_only", "", "real"), ("v2_only", "", "real")})

    def test_blank_email_is_known_gap(self):
        f, _ = ccm.compare_rosters([v1_row(1, Email="")], [])
        self.assertEqual(fields(f), {("v1_only", "", "known-gap:blank-email")})

    def test_duplicate_v1_email(self):
        f, _ = ccm.compare_rosters(
            [v1_row(1), v1_row(1, ID=REC.format(9))], [v2_member(1)]
        )
        self.assertEqual(
            fields(f), {("duplicate_email", "v1", "known-gap:duplicate-email")}
        )

    def test_role_outside_allowlist_maps_to_none(self):
        f, _ = ccm.compare_rosters(
            [v1_row(1, Role="Grand Poobah")],
            [v2_member(1, role={"name": "None", "start_date": "2020-01-02"})],
        )
        self.assertEqual(f, [])
        f, _ = ccm.compare_rosters([v1_row(1, Role="Secretary")], [v2_member(1)])
        self.assertEqual(fields(f), {("field", "role", "real")})

    def test_empty_role_and_appointed_by(self):
        f, _ = ccm.compare_rosters(
            [v1_row(1, Role=None, RoleStartDate=None, AppointedBy="Someone")],
            [v2_member(1, role=None, appointed_by="None")],
        )
        self.assertEqual(f, [])

    def test_status_defaults_active(self):
        f, _ = ccm.compare_rosters([v1_row(1, Status="")], [v2_member(1)])
        self.assertEqual(f, [])

    def test_voting_observer_equals_empty(self):
        f, _ = ccm.compare_rosters(
            [
                v1_row(
                    1, VotingStatus="Observer", VotingStartDate=None, VotingEndDate=None
                )
            ],
            [v2_member(1, voting=None)],
        )
        self.assertEqual(f, [])

    def test_voting_start_not_backfilled(self):
        f, _ = ccm.compare_rosters(
            [v1_row(1)],
            [v2_member(1, voting={"status": "Voting Rep", "end_date": "2026-12-31"})],
        )
        self.assertEqual(
            fields(f),
            {("field", "voting_start", "known-gap:voting-start-not-backfilled")},
        )

    def test_organization_not_compared(self):
        f, _ = ccm.compare_rosters(
            [v1_row(1)],
            [v2_member(1, organization={"name": "Other Org", "website": "other.org"})],
        )
        self.assertEqual(f, [])
        f, _ = ccm.compare_rosters([v1_row(1)], [v2_member(1, organization=None)])
        self.assertEqual(f, [])

    def test_go_zero_date_is_empty(self):
        f, _ = ccm.compare_rosters(
            [v1_row(1, RoleEndDate=None)],
            [
                v2_member(
                    1,
                    role={
                        "name": "Chair",
                        "start_date": "2020-01-02",
                        "end_date": "0001-01-01T00:00:00Z",
                    },
                )
            ],
        )
        self.assertEqual(f, [])

    def test_role_dates_without_role(self):
        f, _ = ccm.compare_rosters([v1_row(1, Role=None)], [v2_member(1, role=None)])
        self.assertEqual(
            fields(f), {("field", "role_start", "known-gap:role-dates-without-role")}
        )
        f, _ = ccm.compare_rosters([v1_row(1)], [v2_member(1, role={"name": "Chair"})])
        self.assertEqual(fields(f), {("field", "role_start", "real")})

    def test_username_invalid(self):
        f, _ = ccm.compare_rosters(
            [v1_row(1, Username="first last")], [v2_member(1, username="")]
        )
        self.assertEqual(
            fields(f), {("field", "username", "known-gap:username-invalid")}
        )

    def test_username_email_lookup(self):
        f, _ = ccm.compare_rosters([v1_row(1)], [v2_member(1, username="first-last-9")])
        self.assertEqual(
            fields(f), {("field", "username", "known-gap:username-email-lookup")}
        )

    def test_role_dates_with_no_role_on_either_side(self):
        f, _ = ccm.compare_rosters(
            [v1_row(1, Role="None", RoleStartDate=None)],
            [v2_member(1, role={"name": "None", "start_date": "2020-01-02"})],
        )
        self.assertEqual(
            fields(f), {("field", "role_start", "known-gap:role-dates-without-role")}
        )

    def test_voting_dates_without_status(self):
        f, _ = ccm.compare_rosters(
            [v1_row(1, VotingStatus="None")], [v2_member(1, voting=None)]
        )
        self.assertEqual(
            fields(f),
            {
                ("field", "voting_start", "known-gap:voting-dates-without-status"),
                ("field", "voting_end", "known-gap:voting-dates-without-status"),
            },
        )

    def test_role_allowlist_is_not_trimmed(self):
        # Go looks up the raw value, so "Chair " is written to v2 as None
        f, _ = ccm.compare_rosters(
            [v1_row(1, Role="Chair ", RoleStartDate=None)],
            [v2_member(1, role={"name": "None"})],
        )
        self.assertEqual(f, [])

    def test_duplicate_email_compares_lowest_record(self):
        rows = [v1_row(1, ID=REC.format(9), Title="Director"), v1_row(1)]
        for order in (rows, rows[::-1]):
            f, _ = ccm.compare_rosters(order, [v2_member(1)])
            self.assertEqual(
                fields(f), {("duplicate_email", "v1", "known-gap:duplicate-email")}
            )

    def test_real_field_difference(self):
        f, _ = ccm.compare_rosters([v1_row(1, Title="Director")], [v2_member(1)])
        self.assertEqual(fields(f), {("field", "job_title", "real")})


class MatchCommittees(unittest.TestCase):
    def test_exact_then_loose(self):
        v2 = [
            {"uid": "a", "name": "Board"},
            {"uid": "b", "name": " Marketing "},
            {"uid": "c", "name": "Gone"},
        ]
        tree = ccm.flatten_tree(
            [
                {
                    "ID": "1",
                    "Name": "Board",
                    "Subcommittees": [{"ID": "2", "Name": "marketing"}],
                },
                {"ID": "3", "Name": "Legal"},
            ]
        )
        pairs, v2_left, v1_left = ccm.match_committees(v2, tree)
        self.assertEqual(
            [(c["uid"], v["ID"], how) for c, v, how in pairs],
            [("a", "1", "exact"), ("b", "2", "loose")],
        )
        self.assertEqual([c["uid"] for c in v2_left], ["c"])
        self.assertEqual([v["ID"] for v in v1_left], ["3"])

    def test_ambiguous_exact_match_is_unpaired(self):
        pairs, v2_left, v1_left = ccm.match_committees(
            [{"uid": "a", "name": "TSC"}],
            [{"ID": "1", "Name": "TSC"}, {"ID": "2", "Name": "TSC"}],
        )
        self.assertEqual(pairs, [])
        self.assertEqual([c["uid"] for c in v2_left], ["a"])
        self.assertEqual(len(v1_left), 2)

    def test_loose_match_does_not_take_another_exact_match(self):
        # "board" sorts first by uid, but "Board" matches the v1 name exactly
        for uids in (("a", "b"), ("b", "a")):
            pairs, v2_left, v1_left = ccm.match_committees(
                [{"uid": uids[0], "name": "board"}, {"uid": uids[1], "name": "Board"}],
                [{"ID": "1", "Name": "Board"}],
            )
            self.assertEqual(
                [(c["uid"], v["ID"], how) for c, v, how in pairs],
                [(uids[1], "1", "exact")],
            )
            self.assertEqual([c["uid"] for c in v2_left], [uids[0]])
            self.assertEqual(v1_left, [])

    def test_ambiguous_loose_match_is_unpaired(self):
        pairs, v2_left, _ = ccm.match_committees(
            [{"uid": "a", "name": "tac"}],
            [{"ID": "1", "Name": "TAC"}, {"ID": "2", "Name": "Tac"}],
        )
        self.assertEqual(pairs, [])
        self.assertEqual(len(v2_left), 1)

    def test_case_distinct_v2_names_loose_match_is_unpaired(self):
        for uids in (("a", "b"), ("b", "a")):
            pairs, v2_left, v1_left = ccm.match_committees(
                [{"uid": uids[0], "name": "board"}, {"uid": uids[1], "name": "BOARD"}],
                [{"ID": "1", "Name": "Board"}],
            )
            self.assertEqual(pairs, [])
            self.assertEqual([c["uid"] for c in v2_left], ["a", "b"])
            self.assertEqual([v["ID"] for v in v1_left], ["1"])


def line(uid, findings, status="mismatch", **kw):
    ln = {
        "key": ccm.committee_key(uid),
        "committee_uid": uid,
        "name": "C",
        "project_slug": "p",
        "status": status,
        "findings": findings,
    }
    ln.update(kw)
    return ln


def v1_only_line(v1_project_id, v1_committee_id):
    return {
        "key": ccm.committee_key(None, v1_committee_id),
        "committee_uid": "",
        "name": "C",
        "project_slug": "p",
        "v1_project_id": v1_project_id,
        "v1_committee_id": v1_committee_id,
        "status": "v1_only_committee",
        "findings": [],
    }


def finding(email, field="job_title"):
    return {
        "kind": "field",
        "field": field,
        "email": email,
        "v1": "a",
        "v2": "b",
        "tag": "real",
    }


class UnpairedReason(unittest.TestCase):
    def test_reasons(self):
        r = ccm.unpaired_reason
        self.assertEqual(r(2, 0, 1), "several v1 committees have this name")
        self.assertEqual(
            r(0, 2, 1),
            "several v1 committees have this name ignoring case and spacing",
        )
        self.assertEqual(
            r(0, 1, 2),
            "several v2 committees have this name ignoring case and spacing",
        )
        self.assertTrue(r(0, 0, 2).startswith("no v1 committee with this name, and"))
        self.assertEqual(r(0, 0, 1), "no v1 committee with this name")


class FindingKey(unittest.TestCase):
    def test_blank_email_v2_only_rows_stay_distinct(self):
        ln = line("u1", [])
        keys = {
            ccm.finding_key(ln, {"kind": "v2_only", "field": "", "email": "", "v2": u})
            for u in ("x", "y")
        }
        self.assertEqual(len(keys), 2)


class Http(unittest.TestCase):
    def test_path_segment_is_escaped(self):
        self.assertEqual(ccm.seg("a/../b?x#y"), "a%2F..%2Fb%3Fx%23y")
        with self.assertRaises(ccm.ApiError):
            ccm.seg(" ")

    def test_redirect_is_refused(self):
        class Redirect(urllib.request.BaseHandler):
            handler_order = 100  # answer before the real HTTPS handler

            def https_open(self, req):
                hdrs = http.client.HTTPMessage()
                hdrs["Location"] = "http://other.example.com/"
                resp = urllib.response.addinfourl(
                    io.BytesIO(b""), hdrs, req.full_url, 302
                )
                resp.msg = "Found"
                return resp

        opener = urllib.request.build_opener(ccm._NoRedirect, Redirect)
        with self.assertRaises(urllib.error.HTTPError) as cm:
            opener.open("https://api.example.com/x")
        self.assertEqual(cm.exception.code, 302)


class FakeV1(ccm.Http):
    """Http whose get_ok replays scripted v1 reads, one flat list of row
    numbers per full read, sliced by offset and pageSize. No network."""

    def __init__(self, reads, total):
        super().__init__()
        self.reads, self.total, self.requests = reads, total, []

    def get_ok(self, side, path, params=None):
        self.requests.append(dict(params))
        n = sum(1 for p in self.requests if p["offset"] == 0) - 1
        flat = self.reads[min(n, len(self.reads) - 1)]
        off, end = params["offset"], params["offset"] + params["pageSize"]
        return {
            "Data": [v1_row(r) for r in flat[off:end]],
            "Metadata": {"TotalSize": self.total},
        }


class V1Paged(unittest.TestCase):
    def ids(self, rows):
        return sorted(r["ID"] for r in rows)

    def test_duplicate_and_skipped_rows_are_reread(self):
        # first read repeats row 2 and skips row 4; the re-read has row 4
        http = FakeV1([[1, 2, 2, 3], [1, 4, 2, 3]], total=4)
        rows = http.v1_paged("members", page_size=2)
        self.assertEqual(self.ids(rows), [REC.format(n) for n in (1, 2, 3, 4)])
        # the re-read asks for the whole list in one page
        self.assertEqual(
            [(p["offset"], p["pageSize"]) for p in http.requests],
            [(0, 2), (2, 2), (0, 4)],
        )

    def test_persistently_short_read_raises(self):
        http = FakeV1([[1, 2, 2, 3]], total=4)
        with self.assertRaises(ccm.ApiError) as cm:
            http.v1_paged("members", page_size=2)
        self.assertIn("read 3 unique rows of 4", str(cm.exception))
        starts = [p for p in http.requests if p["offset"] == 0]
        self.assertEqual(len(starts), ccm.V1_READ_ATTEMPTS)

    def test_clean_read_makes_no_extra_requests(self):
        http = FakeV1([[1, 2, 3, 4]], total=4)
        rows = http.v1_paged("members", page_size=2)
        self.assertEqual(self.ids(rows), [REC.format(n) for n in (1, 2, 3, 4)])
        self.assertEqual([p["offset"] for p in http.requests], [0, 2])

    def test_rows_without_id_are_kept_once(self):
        http = FakeV1([[1, 2, 2, 3], [1, 4, 2, 3]], total=4)
        orig = http.get_ok

        def no_id_for_row_3(side, path, params=None):
            d = orig(side, path, params)
            for r in d["Data"]:
                if r["ID"] == REC.format(3):
                    r["ID"] = None
            return d

        http.get_ok = no_id_for_row_3
        rows = http.v1_paged("members", page_size=2)
        self.assertEqual(len(rows), 4)
        self.assertEqual(sum(1 for r in rows if r["ID"] is None), 1)


class FakeResponse:
    """A response with data as its JSON body; bytes are sent as they are."""

    def __init__(self, data, status=200):
        body = data if isinstance(data, bytes) else json.dumps(data).encode()
        self.status, self._body = status, body

    def read(self):
        return self._body

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class TruncatedResponse(FakeResponse):
    """A 200 response whose body read raises, as when the connection closes
    before the advertised Content-Length arrives."""

    def __init__(self, exc):
        super().__init__(None)
        self._exc = exc

    def read(self):
        raise self._exc


class ScriptedOpener:
    """Replays HTTP errors ((code, headers)), body read failures (exceptions)
    or bodies (raw bytes, or anything else as JSON); no network."""

    def __init__(self, script):
        self.script, self.auth = list(script), []

    def open(self, req, timeout=None):
        self.auth.append(req.get_header("Authorization"))
        item = self.script.pop(0)
        if isinstance(item, BaseException):
            return TruncatedResponse(item)
        if not isinstance(item, tuple):
            return FakeResponse(item)
        code, headers = item
        hdrs = http.client.HTTPMessage()
        for k, v in headers.items():
            hdrs[k] = v
        raise urllib.error.HTTPError(req.full_url, code, "err", hdrs, io.BytesIO())


class HttpRetry(unittest.TestCase):
    def setUp(self):
        self.tokens = iter(["tok-1", "tok-2", "tok-3"])
        run = mock.patch.object(ccm.subprocess, "run", side_effect=self.fake_token)
        self.token_calls = run.start()
        self.addCleanup(run.stop)
        sleep = mock.patch.object(ccm.time, "sleep")
        self.sleep = sleep.start()
        self.addCleanup(sleep.stop)

    def fake_token(self, argv, **kw):
        self.assertEqual(argv, ["lfx", "auth", "token"])
        return subprocess.CompletedProcess(argv, 0, next(self.tokens) + "\n", "")

    def get(self, script, retries=5):
        h = ccm.Http()
        h._opener = ScriptedOpener(script)
        return h, h.get("v2", "/x", {"v": "1"}, retries=retries)

    def waits(self):
        return [c.args[0] for c in self.sleep.call_args_list]

    def test_5xx_backs_off_exponentially(self):
        _, res = self.get([(503, {}), (502, {}), {"ok": 1}])
        self.assertEqual(res, (200, {"ok": 1}))
        self.assertEqual(self.waits(), [2, 4])

    def test_429_honors_retry_after(self):
        _, res = self.get([(429, {"Retry-After": "7"}), (429, {}), {"ok": 1}])
        self.assertEqual(res, (200, {"ok": 1}))
        self.assertEqual(self.waits(), [7, 4])

    def test_retry_after_is_capped(self):
        self.get([(429, {"Retry-After": "600"}), {"ok": 1}])
        self.assertEqual(self.waits(), [60])

    def test_gives_up_after_retries(self):
        _, res = self.get([(500, {})] * 3, retries=2)
        self.assertEqual(res, (500, None))
        self.assertEqual(self.waits(), [2, 4])

    def test_truncated_body_is_retried(self):
        cut = http.client.IncompleteRead(b'{"o', 10)
        _, res = self.get([cut, {"ok": 1}])
        self.assertEqual(res, (200, {"ok": 1}))
        self.assertEqual(self.waits(), [2])

    def test_truncated_body_after_retries_is_an_api_error(self):
        cut = http.client.IncompleteRead(b"", 10)
        with self.assertRaisesRegex(ccm.ApiError, "IncompleteRead|bytes read"):
            self.get([cut] * 3, retries=2)
        self.assertEqual(self.waits(), [2, 4])

    def test_null_body_is_retried(self):
        _, res = self.get([None, {"ok": 1}])
        self.assertEqual(res, (200, {"ok": 1}))
        self.assertEqual(self.waits(), [2])

    def test_empty_body_is_retried(self):
        _, res = self.get([b"", {"ok": 1}])
        self.assertEqual(res, (200, {"ok": 1}))
        self.assertEqual(self.waits(), [2])

    def test_empty_or_null_body_after_retries_is_an_api_error(self):
        for body in (None, b""):
            with self.subTest(body=body):
                self.sleep.reset_mock()
                with self.assertRaisesRegex(ccm.ApiError, "empty or null body"):
                    self.get([body] * 3, retries=2)
                self.assertEqual(self.waits(), [2, 4])

    def test_empty_list_is_data(self):
        _, res = self.get([[]])
        self.assertEqual(res, (200, []))
        self.assertEqual(self.waits(), [])

    def test_null_roster_page_is_an_api_error_not_an_empty_roster(self):
        h = ccm.Http()
        h._opener = ScriptedOpener([None] * 6)
        with self.assertRaisesRegex(ccm.ApiError, "empty or null body"):
            h.v1_paged("members")

    def test_null_v2_listing_is_an_api_error_not_an_empty_list(self):
        h = ccm.Http()
        h._opener = ScriptedOpener([None] * 6)
        with self.assertRaisesRegex(ccm.ApiError, "empty or null body"):
            h.v2_query([("type", "committee")])

    def test_other_errors_are_not_retried(self):
        _, res = self.get([(404, {})])
        self.assertEqual(res, (404, None))
        self.assertEqual(self.waits(), [])

    def test_401_refreshes_the_token_once(self):
        h, res = self.get([(401, {}), {"ok": 1}])
        self.assertEqual(res, (200, {"ok": 1}))
        self.assertEqual(h._opener.auth, ["Bearer tok-1", "Bearer tok-2"])
        self.assertEqual(self.token_calls.call_count, 2)
        self.assertEqual(self.waits(), [])

    def test_second_401_is_returned(self):
        _, res = self.get([(401, {}), (401, {})])
        self.assertEqual(res, (401, None))
        self.assertEqual(self.token_calls.call_count, 2)

    def test_token_is_reused_between_requests(self):
        h = ccm.Http()
        h._opener = ScriptedOpener([{"a": 1}, {"b": 2}])
        h.get("v1", "/x")
        h.get("v2", "/y")
        self.assertEqual(self.token_calls.call_count, 1)
        self.assertEqual(h.calls, {"v1": 1, "v2": 1})


class V1Tree(unittest.TestCase):
    def test_subcommittees_flattened_and_shortfall_recorded(self):
        h = ccm.Http()
        tree = [{"ID": "1", "Subcommittees": [{"ID": "2"}]}, {"ID": "3"}]
        h.get_ok = lambda *a, **k: {"Data": tree, "Metadata": {"TotalSize": 4}}
        rows, hidden = h.v1_tree("p1")
        self.assertEqual([r["ID"] for r in rows], ["1", "3", "2"])
        self.assertEqual(hidden, 1)


class World:
    """Canned v1 and v2 data for FakeApi."""

    def __init__(self):
        self.v1_projects = [
            {"ID": "p1", "Slug": "proj-a", "Name": "A", "Status": "Active"},
            {"ID": "p2", "Slug": "proj-b", "Name": "B", "Status": "Active"},
            {"ID": "p3", "Slug": "proj-c", "Name": "C", "Status": "Archived"},
        ]
        self.trees = {
            "p1": [
                {"ID": "c1", "Name": "Board"},
                {"ID": "c2", "Name": "TAC"},
                {"ID": "c3", "Name": "Legal", "TotalMembers": 2},
            ],
            "p2": [{"ID": "c9", "Name": "TSC", "TotalMembers": 7}],
            "p3": [],
        }
        self.v1_members = {"c1": [v1_row(1)], "c2": [v1_row(2)]}
        self.v2_committees = [
            {
                "uid": "u1",
                "name": "Board",
                "project_uid": "v2p",
                "project_slug": "proj-a",
            },
            {
                "uid": "u2",
                "name": "TAC",
                "project_uid": "v2p",
                "project_slug": "proj-a",
            },
        ]
        # v2 project records by uid: the current slug, which committees'
        # indexed project_slug may not have caught up with
        self.v2_projects = {"v2p": {"uid": "v2p", "slug": "proj-a", "name": "A"}}
        self.v2_members = {
            "u1": [v2_member(1)],
            "u2": [v2_member(2, job_title="Director")],
        }


class FakeApi(ccm.Http):
    """Http that answers every GET from a World. No network."""

    world = None
    instances: ClassVar[list] = []

    def __init__(self, v1_base=ccm.V1_BASE, v2_base=ccm.V2_BASE):
        super().__init__(v1_base, v2_base)
        self.paths = []
        FakeApi.instances.append(self)

    def get(self, side, path, params=None, retries=5):
        w, path = self.world, path.lstrip("/")
        params = dict(params or {})
        if "?" in path:
            params.update(urllib.parse.parse_qsl(path.split("?", 1)[1]))
        self.paths.append((side, path.split("?")[0], params))
        self.calls[side] += 1
        if side == "v2" and path.startswith("query/resources"):
            rows = {
                "committee": w.v2_committees,
                "project": list(w.v2_projects.values()),
            }[params["type"]]
            return 200, {"resources": [{"data": r} for r in rows]}
        m = re.fullmatch(r"committees/([^/]+)/members", path)
        if side == "v2" and m:
            rows = w.v2_members.get(m[1])
            return (404, None) if rows is None else (200, rows)
        if path == "project-service/v1/projects":
            if "slug" in params:
                hit = [p for p in w.v1_projects if p["Slug"] == params["slug"]]
                return 200, {"Data": hit}
            return 200, self.page(w.v1_projects, params)
        m = re.fullmatch(r"project-service/v2/projects/([^/]+)/committees", path)
        if m:
            tree = w.trees[m[1]]
            return 200, {"Data": tree, "Metadata": {"TotalSize": len(tree)}}
        m = re.fullmatch(
            r"project-service/v2/projects/[^/]+/committees/([^/]+)/members", path
        )
        if m:
            return 200, self.page(w.v1_members.get(m[1], []), params)
        raise AssertionError(f"unexpected GET {side} {path}")

    @staticmethod
    def page(rows, params):
        off, end = params["offset"], params["offset"] + params["pageSize"]
        return {"Data": rows[off:end], "Metadata": {"TotalSize": len(rows)}}


class CmdRun(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = pathlib.Path(tmp.name)
        for p in (
            mock.patch.dict(os.environ, {"LFX_V1V2_CHECK_DIR": tmp.name}),
            mock.patch.object(ccm, "Http", FakeApi),
            mock.patch.object(ccm, "git_sha", lambda: ""),
            mock.patch.object(FakeApi, "world", World()),
            mock.patch.object(FakeApi, "instances", []),
        ):
            p.start()
            self.addCleanup(p.stop)

    def run_tool(self, *argv):
        out = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(ccm.main(["run", "--workers", "2", *argv]), 0)
        run = pathlib.Path(out.getvalue().split()[0])
        rows = ccm.read_lines(run)
        return run, {ln["key"]: ln for ln in rows}

    def cache(self):
        return json.loads((self.dir / "cache" / "committee-map.json").read_text())

    def test_full_run_covers_v1_projects_without_v2_committees(self):
        _, rows = self.run_tool()
        self.assertEqual(
            {k: ln["status"] for k, ln in rows.items()},
            {
                "v2:u1": "match",
                "v2:u2": "mismatch",
                "v1:c3": "v1_only_committee",
                "v1:c9": "v1_only_committee",
            },
        )
        self.assertEqual(rows["v1:c9"]["project_slug"], "proj-b")
        self.assertEqual(rows["v1:c9"]["v1_project_id"], "p2")
        self.assertEqual(rows["v1:c9"]["reason"], "no v2 committee in this project")
        # the paired project's tree is read once, not again by the sweep
        trees = [
            p for _s, p, _q in FakeApi.instances[-1].paths if p.endswith("/committees")
        ]
        self.assertEqual(
            sorted(trees),
            [f"project-service/v2/projects/{p}/committees" for p in ("p1", "p2", "p3")],
        )
        self.assertEqual(set(self.cache()), {"u1", "u2"})

    def test_stale_slug_with_no_v1_owner_still_resolves(self):
        # u2 still carries proj-old, an old slug that no v1 project has now
        FakeApi.world.v2_committees[1]["project_slug"] = "proj-old"
        _, rows = self.run_tool()
        self.assertEqual(rows["v2:u2"]["v1_project_id"], "p1")
        self.assertEqual(rows["v2:u2"]["status"], "mismatch")
        self.assertEqual(rows["v1:c9"]["status"], "v1_only_committee")
        self.assertEqual(rows["v1:c9"]["reason"], "no v2 committee in this project")

    def test_renamed_project_pairs_by_its_current_slug(self):
        # both committees are indexed under proj-old, the project's slug before
        # a rename; no v1 project has it, and the v2 project is now proj-a
        for c in FakeApi.world.v2_committees:
            c["project_slug"] = "proj-old"
        _, rows = self.run_tool()
        self.assertEqual(rows["v2:u1"]["status"], "match")
        self.assertEqual(rows["v2:u2"]["status"], "mismatch")
        for k in ("v2:u1", "v2:u2"):
            self.assertEqual(rows[k]["v1_project_id"], "p1")
            self.assertEqual(rows[k]["project_slug"], "proj-a")
            self.assertEqual(rows[k]["indexed_project_slug"], "proj-old")
        # p1 is covered by the v2 project, so the sweep does not call its
        # paired committees v1-only; only its unpaired c3 and p2's c9 are
        self.assertNotIn("v1:c1", rows)
        self.assertNotIn("v1:c2", rows)
        self.assertEqual(rows["v1:c3"]["status"], "v1_only_committee")
        self.assertEqual(rows["v1:c3"]["v1_project_id"], "p1")
        self.assertEqual(rows["v1:c9"]["status"], "v1_only_committee")
        self.assertEqual(set(self.cache()), {"u1", "u2"})
        slugs = [q["slug"] for _s, _p, q in FakeApi.instances[-1].paths if "slug" in q]
        self.assertEqual(slugs, ["proj-a"])

    def test_current_slug_wins_over_a_stale_slug_another_project_owns(self):
        # u2 still carries proj-b, an old slug now owned by v1 project p2; the
        # v2 project record says proj-a, so both pair in p1 and p2 is swept
        FakeApi.world.v2_committees[1]["project_slug"] = "proj-b"
        _, rows = self.run_tool()
        self.assertEqual(rows["v2:u2"]["v1_project_id"], "p1")
        self.assertEqual(rows["v2:u2"]["indexed_project_slug"], "proj-b")
        self.assertEqual(rows["v1:c9"]["status"], "v1_only_committee")
        self.assertEqual(rows["v1:c9"]["reason"], "no v2 committee in this project")

    def test_missing_v2_project_record_falls_back_to_indexed_slugs(self):
        FakeApi.world.v2_projects.clear()
        _, rows = self.run_tool()
        self.assertEqual(rows["v2:u1"]["status"], "match")
        self.assertEqual(rows["v2:u2"]["v1_project_id"], "p1")
        self.assertEqual(rows["v2:u2"]["project_slug"], "proj-a")
        self.assertNotIn("indexed_project_slug", rows["v2:u2"])
        self.assertEqual(set(self.cache()), {"u1", "u2"})

    def test_v2_project_record_without_slug_falls_back(self):
        FakeApi.world.v2_projects["v2p"]["slug"] = ""
        FakeApi.world.v2_committees[1]["project_slug"] = "proj-old"
        _, rows = self.run_tool()
        self.assertEqual(rows["v2:u2"]["v1_project_id"], "p1")
        self.assertEqual(rows["v2:u2"]["project_slug"], "proj-old")

    def test_fallback_slugs_of_different_v1_projects_are_unpaired(self):
        # no v2 project record, and u2 still carries proj-b, an old slug now
        # owned by v1 project p2: never guess, in whatever order v2 lists them
        FakeApi.world.v2_projects.clear()
        FakeApi.world.v2_committees[1]["project_slug"] = "proj-b"
        reason = (
            "project slugs 'proj-a' and 'proj-b' resolve to different v1 projects"
            " (p1, p2) (no v2 project slug for its project_uid; used the"
            " committees' indexed slugs)"
        )
        for order in (1, -1):
            FakeApi.world.v2_committees.reverse()
            _, rows = self.run_tool()
            with self.subTest(order=order):
                for k in ("v2:u1", "v2:u2"):
                    self.assertEqual(rows[k]["status"], "unpaired_v2")
                    self.assertEqual(rows[k]["reason"], reason)
                    self.assertEqual(rows[k]["v1_project_id"], "")
                self.assertNotIn("v1:c9", rows)
                self.assertEqual(self.cache(), {})

    def add_rival_project(self, slugs=("proj-a",)):
        """v2 project v2q has no project record, so it falls back to its
        committees' indexed slugs; with proj-a it reaches v1 project p1 too."""
        for n, slug in enumerate(slugs, 5):
            FakeApi.world.v2_committees.append(
                {
                    "uid": f"u{n}",
                    "name": "Board",
                    "project_uid": "v2q",
                    "project_slug": slug,
                }
            )

    def test_v2_projects_that_resolve_to_one_v1_project_are_unpaired(self):
        self.add_rival_project()
        reasons = {
            "v2:u1": "v1 project p1 (slug 'proj-a') is also the v1 project of"
            " project_uid v2q",
            "v2:u2": "v1 project p1 (slug 'proj-a') is also the v1 project of"
            " project_uid v2q",
            "v2:u5": "v1 project p1 (slug 'proj-a') is also the v1 project of"
            " project_uid v2p",
        }
        for order in (1, -1):
            FakeApi.world.v2_committees.reverse()
            _, rows = self.run_tool()
            with self.subTest(order=order):
                for k, reason in reasons.items():
                    self.assertEqual(rows[k]["status"], "unpaired_v2")
                    self.assertEqual(rows[k]["reason"], reason)
                    self.assertEqual(rows[k]["v1_project_id"], "")
                # p1 is not compared against either, and not swept as v1-only
                for k in ("v1:c1", "v1:c2", "v1:c3"):
                    self.assertNotIn(k, rows)
                self.assertEqual(rows["v1:c9"]["status"], "v1_only_committee")
                self.assertEqual(self.cache(), {})
                rosters = [
                    p
                    for _s, p, _q in FakeApi.instances[-1].paths
                    if p.endswith("/members")
                ]
                self.assertEqual(rosters, [])

    def test_collision_drops_pairs_cached_before_it(self):
        self.run_tool()
        self.assertEqual(set(self.cache()), {"u1", "u2"})
        self.add_rival_project()
        _, rows = self.run_tool("--committee", "u1", "--refresh-map")
        self.assertEqual(list(rows), ["v2:u1"])
        self.assertEqual(rows["v2:u1"]["status"], "unpaired_v2")
        self.assertIn("project_uid v2q", rows["v2:u1"]["reason"])
        self.assertEqual(self.cache(), {})

    def test_scoped_run_sees_a_rival_outside_its_scope(self):
        self.add_rival_project()
        _, rows = self.run_tool("--committee", "u1")
        self.assertEqual(list(rows), ["v2:u1"])
        self.assertEqual(rows["v2:u1"]["status"], "unpaired_v2")
        self.assertIn("project_uid v2q", rows["v2:u1"]["reason"])

    def test_rival_that_resolves_to_several_v1_projects_does_not_block(self):
        # v2q's indexed slugs reach p1 and p2, so v2q is unpaired on its own,
        # and v2p still pairs with p1
        self.add_rival_project(slugs=("proj-a", "proj-b"))
        _, rows = self.run_tool()
        self.assertEqual(rows["v2:u1"]["status"], "match")
        self.assertEqual(rows["v2:u2"]["status"], "mismatch")
        for k in ("v2:u5", "v2:u6"):
            self.assertEqual(rows[k]["status"], "unpaired_v2")
            self.assertIn("resolve to different v1 projects", rows[k]["reason"])
        self.assertEqual(set(self.cache()), {"u1", "u2"})

    def test_unresolved_project_slug_is_not_swept(self):
        # no v1 project matches proj-x, so its v1 namesake is not swept as v1-only
        FakeApi.world.v2_committees.append(
            {"uid": "u9", "name": "TSC", "project_uid": "v2x", "project_slug": "proj-x"}
        )
        FakeApi.world.v1_projects.append(
            {"ID": "p9", "Slug": "Proj-X", "Name": "X", "Status": "Active"}
        )
        FakeApi.world.trees["p9"] = [{"ID": "c99", "Name": "TSC"}]
        _, rows = self.run_tool()
        self.assertEqual(rows["v2:u9"]["status"], "unpaired_v2")
        self.assertNotIn("v1:c99", rows)

    def test_ambiguous_loose_pair_is_unpaired_and_not_cached(self):
        FakeApi.world.v2_committees[0]["name"] = "board"
        FakeApi.world.v2_committees.append(
            {
                "uid": "u3",
                "name": "BOARD",
                "project_uid": "v2p",
                "project_slug": "proj-a",
            }
        )
        _, rows = self.run_tool()
        for k in ("v2:u1", "v2:u3"):
            self.assertEqual(rows[k]["status"], "unpaired_v2")
            self.assertEqual(
                rows[k]["reason"],
                "several v2 committees have this name ignoring case and spacing",
            )
        self.assertEqual(rows["v1:c1"]["status"], "v1_only_committee")
        self.assertEqual(set(self.cache()), {"u2"})

    def test_v2_duplicates_with_no_v1_namesake_say_both(self):
        FakeApi.world.trees["p1"][0]["Name"] = "Governing Board"
        FakeApi.world.v2_committees[0]["name"] = "board"
        FakeApi.world.v2_committees.append(
            {
                "uid": "u3",
                "name": "BOARD",
                "project_uid": "v2p",
                "project_slug": "proj-a",
            }
        )
        _, rows = self.run_tool()
        for k in ("v2:u1", "v2:u3"):
            self.assertEqual(rows[k]["status"], "unpaired_v2")
            self.assertEqual(
                rows[k]["reason"],
                "no v1 committee with this name, and several v2 committees have"
                " it ignoring case and spacing",
            )

    def test_scoped_run_uses_the_pairing_cache(self):
        self.run_tool()
        _, rows = self.run_tool("--committee", "u2")
        self.assertEqual(list(rows), ["v2:u2"])
        self.assertEqual(rows["v2:u2"]["pairing"], "cache")
        self.assertEqual(rows["v2:u2"]["status"], "mismatch")
        paths = [p for _s, p, _q in FakeApi.instances[-1].paths]
        self.assertNotIn("project-service/v1/projects", paths)
        # every pair is cached, so the v2 projects are not listed either
        types = [q.get("type") for _s, _p, q in FakeApi.instances[-1].paths]
        self.assertNotIn("project", types)
        self.assertFalse(any(p.endswith("/committees") for p in paths))

    def test_refresh_map_drops_a_pair_that_became_unpaired(self):
        self.run_tool()
        FakeApi.world.trees["p1"][1]["Name"] = "Technical Advisory Council"
        _, rows = self.run_tool("--committee", "u2", "--refresh-map")
        self.assertEqual(rows["v2:u2"]["status"], "unpaired_v2")
        self.assertNotIn("u2", self.cache())

    def test_recheck_writes_missing_v2_row(self):
        full, _ = self.run_tool()
        FakeApi.world.v2_committees.pop()  # u2 is no longer listed in v2
        recheck, rows = self.run_tool("--recheck", full.name)
        self.assertEqual(rows["v2:u2"]["status"], "missing_v2")
        self.assertEqual(rows["v2:u2"]["name"], "TAC")
        self.assertEqual(rows["v2:u2"]["v1_committee_id"], "c2")
        self.assertNotIn("u2", self.cache())
        d = ccm.drift(ccm.read_lines(full), ccm.read_lines(recheck))
        self.assertEqual(d["fixed"], [])
        self.assertEqual(
            d["unchecked"], ["v2:u2|first.last2@example.com|field|job_title|"]
        )
        self.assertEqual(d["new"], ["v2:u2|||missing_v2|"])
        # the missing committee stays in the next recheck's scope
        _, rows = self.run_tool("--recheck", recheck.name)
        self.assertEqual(rows["v2:u2"]["status"], "missing_v2")

    def test_committee_flag_writes_missing_v2_row(self):
        _, rows = self.run_tool("--committee", "gone")
        self.assertEqual(rows["v2:gone"]["status"], "missing_v2")


class Summary(unittest.TestCase):
    def test_markdown_cell_is_escaped(self):
        self.assertEqual(ccm.md("a | b\nc"), "a \\| b c")

    def test_known_gaps_only_is_not_counted_as_identical(self):
        with tempfile.TemporaryDirectory() as tmp:
            run = pathlib.Path(tmp)
            gap = dict(finding("", "blank_email"), kind="v1_only", tag="known-gap:x")
            ln = line("u1", [gap], status="known_gaps_only")
            (run / "committees.jsonl").write_text(json.dumps(ln) + "\n")
            with contextlib.redirect_stderr(io.StringIO()):
                ccm.write_summary(run)
            text = (run / "summary.md").read_text()
        self.assertIn("identical rosters (match): 0 of 1 (0.0%)", text)
        self.assertIn("no real findings (match + known_gaps_only): 1 of 1", text)
        self.assertNotIn("fully matching", text)


class Drift(unittest.TestCase):
    def test_new_fixed_persisting(self):
        old = [
            line("u1", [finding("a@example.com"), finding("b@example.com")]),
            line("u2", [finding("c@example.com")]),
        ]
        new = [
            line("u1", [finding("a@example.com"), finding("d@example.com")]),
            line("u2", [], "match"),
        ]
        d = ccm.drift(old, new)
        self.assertEqual(len(d["persisting"]), 1)
        self.assertEqual(len(d["new"]), 1)
        self.assertEqual(len(d["fixed"]), 2)

    def test_recheck_scope_excludes_unchecked_committees(self):
        old = [
            line("u1", [finding("a@example.com")]),
            line("u2", [finding("c@example.com")]),
        ]
        new = [line("u1", [finding("a@example.com")])]
        d = ccm.drift(old, new)
        self.assertEqual(
            (len(d["new"]), len(d["fixed"]), len(d["persisting"])), (0, 0, 1)
        )

    def test_errored_committee_is_unchecked_not_fixed(self):
        old = [line("u1", [finding("a@example.com")])]
        new = [line("u1", [], "error")]
        d = ccm.drift(old, new)
        self.assertEqual(
            (len(d["fixed"]), len(d["unchecked"]), len(d["new"])), (0, 1, 1)
        )

    def test_committee_level_status_tracked(self):
        old = [line("u1", [], "unpaired_v2")]
        new = [line("u1", [], "match")]
        self.assertEqual(len(ccm.drift(old, new)["fixed"]), 1)

    def test_repaired_v1_only_committee_is_fixed(self):
        old = [v1_only_line("p1", "c1")]
        new = [line("u1", [], "match", v1_project_id="p1", v1_committee_id="c1")]
        d = ccm.drift(old, new)
        self.assertEqual(d["fixed"], ["v1:c1|||v1_only_committee|"])
        self.assertEqual((d["new"], d["unchecked"]), ([], []))

    def test_v1_only_committee_paired_but_roster_errored_is_fixed(self):
        old = [v1_only_line("p1", "c1")]
        new = [line("u1", [], "error", v1_project_id="p1", v1_committee_id="c1")]
        d = ccm.drift(old, new)
        self.assertEqual(d["fixed"], ["v1:c1|||v1_only_committee|"])

    def test_still_v1_only_committee_persists(self):
        old = [v1_only_line("p1", "c1")]
        d = ccm.drift(old, [v1_only_line("p1", "c1")])
        self.assertEqual(d["persisting"], ["v1:c1|||v1_only_committee|"])
        self.assertEqual(d["fixed"], [])

    def test_v1_only_committee_of_another_project_is_out_of_scope(self):
        old = [v1_only_line("p1", "c1")]
        new = [line("u1", [], "match", v1_project_id="p2", v1_committee_id="c1")]
        d = ccm.drift(old, new)
        self.assertEqual((d["fixed"], d["persisting"], d["unchecked"]), ([], [], []))

    def test_unpaired_committee_member_findings_are_unchecked(self):
        old = [line("u1", [finding("a@example.com")])]
        new = [line("u1", [], "unpaired_v2")]
        d = ccm.drift(old, new)
        self.assertEqual(
            (len(d["fixed"]), len(d["unchecked"]), len(d["new"])), (0, 1, 1)
        )

    def test_missing_v2_committee_is_unchecked_not_fixed(self):
        old = [
            line("u1", [finding("a@example.com")]),
            line("u2", [], "unpaired_v2"),
        ]
        new = [line("u1", [], "missing_v2"), line("u2", [], "missing_v2")]
        d = ccm.drift(old, new)
        self.assertEqual(d["fixed"], [])
        self.assertEqual(len(d["unchecked"]), 2)
        self.assertEqual(len(d["new"]), 2)

    def test_pairing_finding_after_error(self):
        old = [line("u1", [], "unpaired_v2")]
        # an error before pairing says nothing about the pairing
        d = ccm.drift(old, [line("u1", [], "error")])
        self.assertEqual((d["fixed"], len(d["unchecked"])), ([], 1))
        # an error after pairing (the row names its v1 committee) repaired it
        d = ccm.drift(old, [line("u1", [], "error", v1_committee_id="c1")])
        self.assertEqual(len(d["fixed"]), 1)

    def test_error_persists(self):
        d = ccm.drift([line("u1", [], "error")], [line("u1", [], "error")])
        self.assertEqual(len(d["persisting"]), 1)


if __name__ == "__main__":
    unittest.main()
