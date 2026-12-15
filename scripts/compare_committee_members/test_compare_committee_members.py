# Copyright The Linux Foundation and each contributor to LFX.
# SPDX-License-Identifier: MIT

"""Offline tests for compare_committee_members (placeholder people, example.com emails)."""

import http.client
import io
import unittest
import urllib.error
import urllib.request
import urllib.response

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

    def test_ambiguous_loose_match_is_unpaired(self):
        pairs, v2_left, _ = ccm.match_committees(
            [{"uid": "a", "name": "tac"}],
            [{"ID": "1", "Name": "TAC"}, {"ID": "2", "Name": "Tac"}],
        )
        self.assertEqual(pairs, [])
        self.assertEqual(len(v2_left), 1)


def line(uid, findings, status="mismatch"):
    return {
        "key": ccm.committee_key(uid),
        "committee_uid": uid,
        "name": "C",
        "project_slug": "p",
        "status": status,
        "findings": findings,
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
        off, size = params["offset"], params["pageSize"]
        return {
            "Data": [v1_row(r) for r in flat[off : off + size]],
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


class Summary(unittest.TestCase):
    def test_markdown_cell_is_escaped(self):
        self.assertEqual(ccm.md("a | b\nc"), "a \\| b c")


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


if __name__ == "__main__":
    unittest.main()
