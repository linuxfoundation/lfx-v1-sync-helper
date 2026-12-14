# Copyright The Linux Foundation and each contributor to LFX.
# SPDX-License-Identifier: MIT

"""Offline tests for compare_committee_members (placeholder people, example.com emails)."""

import unittest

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

    def test_org_unresolved(self):
        f, _ = ccm.compare_rosters([v1_row(1)], [v2_member(1, organization=None)])
        self.assertEqual({x[2] for x in fields(f)}, {"known-gap:org-unresolved"})

    def test_org_id_not_b2b(self):
        f, _ = ccm.compare_rosters(
            [v1_row(1)],
            [
                v2_member(
                    1, organization={"name": "Example Org", "website": "example.com"}
                )
            ],
        )
        self.assertEqual(fields(f), {("field", "org_id", "known-gap:org-id-not-b2b")})

    def test_org_website_source(self):
        f, _ = ccm.compare_rosters(
            [v1_row(1)],
            [
                v2_member(
                    1,
                    organization={
                        "id": ORG,
                        "name": "Example Org",
                        "website": "http://example.org",
                    },
                )
            ],
        )
        self.assertEqual(
            fields(f), {("field", "org_website", "known-gap:org-website-source")}
        )

    def test_org_website_source_when_v2_website_empty(self):
        f, _ = ccm.compare_rosters(
            [v1_row(1)], [v2_member(1, organization={"id": ORG, "name": "Example Org"})]
        )
        self.assertEqual(
            fields(f), {("field", "org_website", "known-gap:org-website-source")}
        )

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

    def test_committee_level_status_tracked(self):
        old = [line("u1", [], "unpaired_v2")]
        new = [line("u1", [], "match")]
        self.assertEqual(len(ccm.drift(old, new)["fixed"]), 1)


if __name__ == "__main__":
    unittest.main()
