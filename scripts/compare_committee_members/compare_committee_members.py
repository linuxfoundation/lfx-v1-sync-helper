#!/usr/bin/env python3
# Copyright The Linux Foundation and each contributor to LFX.
# SPDX-License-Identifier: MIT
# /// script
# requires-python = ">=3.12"
# dependencies = []
# ///

"""Compare every committee roster between PCC (LFX v1) and LFX v2, repeatably.

READ-ONLY. Only HTTP GET requests, with the bearer token from `lfx auth token`
(never printed): the v1 API gateway and the v2 LFX API. No NATS, Postgres,
OpenSearch client or kubectl, and no writes to any API.

Subcommands:
  run      Fetch both sides and write a run directory (committees.jsonl, meta.json).
  summary  Write summary.md for a run.
  diff     Track drift between two runs: new, fixed and persisting findings.

  uv run compare_committee_members.py run                      # full sweep
  uv run compare_committee_members.py run --committee <v2 uid> # pilot / one committee
  uv run compare_committee_members.py run --recheck latest     # last run's problems
  uv run compare_committee_members.py summary latest
  uv run compare_committee_members.py diff <old run> latest

Endpoints (all GET):
  v2  /query/resources?v=1&type=committee        list every committee (paginated)
  v2  /query/resources?v=1&type=project          every project's current slug
  v2  /committees/{uid}/members?v=1              full roster, unpaginated
  v1  project-service/v1/projects?slug=<slug>    v1 project for a v2 project slug
  v1  project-service/v1/projects                all v1 projects (full runs only)
  v1  project-service/v2/projects/{p}/committees committee tree (subcommittees nested)
  v1  project-service/v2/projects/{p}/committees/{c}/members?pageSize=&offset=

Pairing:
  Committees: the v2 project's current slug (looked up by project_uid; the
  committees' indexed project_slug only when there is no v2 project record)
  -> v1 project; then committee name, exact first, then trimmed and
  case-insensitive. Confirmed pairs are cached in
  <data dir>/cache/committee-map.json. A full run also reads the committee tree
  of every v1 project that no v2 committee points at, and reports each of its
  committees as v1_only_committee.
  Members: by email (trimmed, lowercased) within a committee pair; a member
  left on one side is cross-checked by username (known-gap:alternate-email).

Every finding has the stable key (committee, email, field) and a tag: `real`
or `known-gap:<reason>` for differences the sync helper produces by design or
by a known, not yet repaired, defect. `diff` matches findings on that key.

Run data holds member emails and names. It is written only under the data
directory (default ~/.local/share/lfx-v1v2-member-check, mode 0700, override
with LFX_V1V2_CHECK_DIR) and must never be committed.
"""

import argparse
import collections
import concurrent.futures as cf
import datetime as dt
import hashlib
import http.client
import json
import os
import pathlib
import re
import subprocess  # nosec B404: fixed argv only (lfx auth token, git rev-parse)
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

HERE = pathlib.Path(__file__).resolve().parent
V1_BASE = "https://api-gw.platform.linuxfoundation.org"
V2_BASE = "https://lfx-api.v2.cluster.lfx.dev"
DEFAULT_DIR = pathlib.Path.home() / ".local" / "share" / "lfx-v1v2-member-check"
TOKEN_MAX_AGE = 600  # seconds
V1_PAGE = 500
V1_READ_ATTEMPTS = 3  # full reads of a v1 list that comes back short
V1_RETRY_PAGE = 300  # third read's page size, so page boundaries move
V1_TREE_PAGE = 1000
V2_PAGE = 100

# handlers_committees.go allowedRoleNames / allowedAppointedByValues: anything
# else is written to v2 as "None".
ALLOWED_ROLES = {
    "Chair",
    "Counsel",
    "Developer Seat",
    "TAC/TOC Representative",
    "Director",
    "Lead",
    "None",
    "Secretary",
    "Treasurer",
    "Vice Chair",
    "LF Staff",
}
ALLOWED_APPOINTED_BY = {
    "Community",
    "Membership Entitlement",
    "Vote of End User Member Class",
    "Vote of TSC Committee",
    "Vote of TAC Committee",
    "Vote of Academic Member Class",
    "Vote of Lab Member Class",
    "Vote of Marketing Committee",
    "Vote of Governing Board",
    "Vote of General Member Class",
    "Vote of End User Committee",
    "Vote of TOC Committee",
    "Vote of Gold Member Class",
    "Vote of Silver Member Class",
    "Vote of Strategic Membership Class",
    "None",
}


class ApiError(Exception):
    pass


# Errors from a failed call or an unexpected API response shape: they mark one
# committee or project as `error` instead of ending the run.
BAD_DATA = (ApiError, KeyError, TypeError, AttributeError, ValueError)


def log(*a):
    print(*a, file=sys.stderr, flush=True)


# --------------------------------------------------------------------------
# Normalization and comparison (pure; unit-tested)
# --------------------------------------------------------------------------
def s(v):
    """Trimmed string; None -> ''."""
    return "" if v is None else str(v).strip()


def none_empty(v):
    """'None' (any case), 'null' and '' all mean empty."""
    t = s(v)
    return "" if t.lower() in ("none", "null") else t


def norm_email(v):
    return s(v).lower()


def norm_date(v):
    """First 10 chars of an ISO date; the Go zero time (0001-01-01) means empty."""
    t = none_empty(v)
    t = t[:10] if re.match(r"^\d{4}-\d{2}-\d{2}", t) else t
    return "" if t == "0001-01-01" else t


def voting_equal(v1, v2):
    """v2 empty matches v1 '', 'None' or 'Observer' (what v2->v1 writes for an
    empty v2 status); otherwise case-insensitive equal."""
    a, b = none_empty(v1).lower(), none_empty(v2).lower()
    if b == "":
        return a in ("", "observer")
    return a == b


def v1_view(m):
    """Flatten a PCC committee member row to comparable fields."""
    return {
        "record_id": s(m.get("ID")),
        "contact_id": s(m.get("MemberID")),
        "first_name": s(m.get("FirstName")),
        "last_name": s(m.get("LastName")),
        "email": s(m.get("Email")),
        "username": s(m.get("Username")),
        "job_title": s(m.get("Title")),
        "role": "" if m.get("Role") is None else str(m.get("Role")),
        "role_start": s(m.get("RoleStartDate")),
        "role_end": s(m.get("RoleEndDate")),
        "voting_status": s(m.get("VotingStatus")),
        "voting_start": s(m.get("VotingStartDate")),
        "voting_end": s(m.get("VotingEndDate")),
        "appointed_by": (
            "" if m.get("AppointedBy") is None else str(m.get("AppointedBy"))
        ),
        "status": s(m.get("Status")),
    }


def v2_view(m):
    """Flatten a v2 committee member to comparable fields."""
    role, voting = m.get("role") or {}, m.get("voting") or {}
    return {
        "uid": s(m.get("uid")),
        "first_name": s(m.get("first_name")),
        "last_name": s(m.get("last_name")),
        "email": s(m.get("email")),
        "username": s(m.get("username")),
        "job_title": s(m.get("job_title")),
        "role": s(role.get("name")),
        "role_start": s(role.get("start_date")),
        "role_end": s(role.get("end_date")),
        "voting_status": s(voting.get("status")),
        "voting_start": s(voting.get("start_date")),
        "voting_end": s(voting.get("end_date")),
        "appointed_by": s(m.get("appointed_by")),
        "status": s(m.get("status")),
    }


def norm_name(v):
    """Committee name key for the loose match: trimmed, inner space collapsed,
    casefolded."""
    return re.sub(r"\s+", " ", s(v)).casefold()


def mapped_role(v1_role):
    """What the sync helper writes to v2 for a v1 role__c. Like the Go
    allowlist lookup, the value is not trimmed first."""
    r = "" if v1_role is None else str(v1_role)
    return r if r in ALLOWED_ROLES else "None"


def mapped_appointed_by(v1_value):
    a = "" if v1_value is None else str(v1_value)
    return a if a in ALLOWED_APPOINTED_BY else "None"


def _plain(a, b):
    return s(a) == s(b)


def _role_eq(a, b):
    return none_empty(mapped_role(a) if s(a) else "") == none_empty(b)


def _appointed_eq(a, b):
    return none_empty(mapped_appointed_by(a)) == none_empty(b)


def _status_eq(a, b):
    return (s(a) or "Active").lower() == (s(b) or "Active").lower()


def _date_eq(a, b):
    return norm_date(a) == norm_date(b)


# Fields compared on a paired member (v1 -> v2 mapping in handlers_committees.go).
# email is the pairing key, so it is only checked for its exact spelling.
FIELD_EQ = {
    "first_name": _plain,
    "last_name": _plain,
    "username": _plain,
    "job_title": _plain,
    "role": _role_eq,
    "role_start": _date_eq,
    "role_end": _date_eq,
    "voting_status": voting_equal,
    "voting_start": _date_eq,
    "voting_end": _date_eq,
    "appointed_by": _appointed_eq,
    "status": _status_eq,
}
COMPARED = list(FIELD_EQ)


def field_equal(field, v1v, v2v):
    return FIELD_EQ[field](v1v, v2v)


def tag_field(field, v1v, v2v, v2_member, v1_member=None):
    """Classify a field difference as real or a known sync-helper gap."""
    v1_member = v1_member or {}
    if (
        field in ("voting_start", "voting_end")
        and not none_empty(v1_member.get("voting_status"))
        and not none_empty(v2_member.get("voting_status"))
    ):
        # v1->v2 writes the voting block only when voting_status__c is set
        # (handlers_committees.go), so dates without a status never reach v2.
        return "known-gap:voting-dates-without-status"
    if field == "voting_start" and s(v1v) and not s(v2v):
        # lfx-v1-sync-helper#256 reads votind_start_date__c; existing members
        # are not backfilled.
        return "known-gap:voting-start-not-backfilled"
    if (
        field in ("role_start", "role_end")
        and not none_empty(v1_member.get("role"))
        and not none_empty(v2_member.get("role"))
    ):
        # v1->v2 maps role dates only inside the role block (role__c non-empty),
        # and v1 does not keep role dates sent with an empty/None role.
        return "known-gap:role-dates-without-role"
    if field == "username":
        # committee-service replaces the username with its email -> LFID lookup
        # on every write (committee_member_writer.go); v1 shows the contact's.
        return (
            "known-gap:username-invalid"
            if s(v1v) and not s(v2v) and re.search(r"[\s@]", s(v1v))
            else "known-gap:username-email-lookup"
        )
    return "real"


def compare_rosters(v1_rows, v2_rows):
    """Compare one committee pair. Returns (findings, stats).

    findings: list of dicts with kind (field|v1_only|v2_only|duplicate_email),
    field, email (lowercased), v1, v2 and tag.
    """
    v1v = [v1_view(r) for r in v1_rows]
    v2v = [v2_view(r) for r in v2_rows]
    findings = []
    by1 = collections.defaultdict(list)
    for v in v1v:
        by1[norm_email(v["email"])].append(v)
    by2 = collections.defaultdict(list)
    for v in v2v:
        by2[norm_email(v["email"])].append(v)

    for email in sorted(set(by1) | set(by2)):
        # sorted so duplicate emails always compare the same row, whatever the API order
        a = sorted(by1.get(email, []), key=lambda v: v["record_id"])
        b = sorted(by2.get(email, []), key=lambda v: v["uid"])
        if not email:
            for v in a:
                findings.append(
                    {
                        "kind": "v1_only",
                        "field": "",
                        "email": "",
                        "v1": v["record_id"],
                        "v2": None,
                        "tag": "known-gap:blank-email",
                    }
                )
            for v in b:
                findings.append(
                    {
                        "kind": "v2_only",
                        "field": "",
                        "email": "",
                        "v1": None,
                        "v2": v["uid"],
                        "tag": "real",
                    }
                )
            continue
        if len(a) > 1:
            findings.append(
                {
                    "kind": "duplicate_email",
                    "field": "v1",
                    "email": email,
                    "v1": [v["record_id"] for v in a],
                    "v2": None,
                    "tag": "known-gap:duplicate-email",
                }
            )
        if len(b) > 1:
            findings.append(
                {
                    "kind": "duplicate_email",
                    "field": "v2",
                    "email": email,
                    "v1": None,
                    "v2": [v["uid"] for v in b],
                    "tag": "real",
                }
            )
        if a and not b:
            findings.append(
                {
                    "kind": "v1_only",
                    "field": "",
                    "email": email,
                    "v1": a[0]["record_id"],
                    "v2": None,
                    "tag": "real",
                }
            )
            continue
        if b and not a:
            findings.append(
                {
                    "kind": "v2_only",
                    "field": "",
                    "email": email,
                    "v1": None,
                    "v2": b[0]["uid"],
                    "tag": "real",
                }
            )
            continue
        x, y = a[0], b[0]
        if (
            s(x["email"]) != s(y["email"])
            and s(x["email"]).lower() == s(y["email"]).lower()
        ):
            findings.append(
                {
                    "kind": "field",
                    "field": "email_case",
                    "email": email,
                    "v1": x["email"],
                    "v2": y["email"],
                    "tag": "real",
                }
            )
        for f in COMPARED:
            if not field_equal(f, x.get(f, ""), y.get(f, "")):
                findings.append(
                    {
                        "kind": "field",
                        "field": f,
                        "email": email,
                        "v1": x.get(f) or None,
                        "v2": y.get(f) or None,
                        "tag": tag_field(f, x.get(f, ""), y.get(f, ""), y, x),
                    }
                )
    tag_alternate_emails(findings, v1v, v2v)
    stats = {"v1_members": len(v1v), "v2_members": len(v2v)}
    return findings, stats


def _emails_by_username(views):
    out = collections.defaultdict(set)
    for v in views:
        u = s(v.get("username")).lower()
        if u and norm_email(v["email"]):
            out[u].add(norm_email(v["email"]))
    return out


def tag_alternate_emails(findings, v1v, v2v):
    """Cross-check one-sided members by username.

    A member on one side only, whose username is on the other side's roster
    under a different email, is the same person with an alternate email:
    tag it known-gap:alternate-email and record the other side's email(s)
    in "matched_emails".
    """
    users = {"v1_only": _emails_by_username(v2v), "v2_only": _emails_by_username(v1v)}
    username = {
        "v1_only": {v["record_id"]: s(v.get("username")).lower() for v in v1v},
        "v2_only": {v["uid"]: s(v.get("username")).lower() for v in v2v},
    }
    for f in findings:
        if f["kind"] not in users or not f["email"] or f["tag"] != "real":
            continue
        rid = f["v1"] if f["kind"] == "v1_only" else f["v2"]
        u = username[f["kind"]].get(rid, "")
        other = users[f["kind"]].get(u, set()) - {f["email"]}
        if u and other:
            f["tag"] = "known-gap:alternate-email"
            f["matched_emails"] = sorted(other)


def match_committees(v2_committees, v1_tree):
    """Pair one project's v2 committees with its flattened v1 committees.

    Every exact match in the project is made before any loose match, so a
    loose match cannot take a v1 committee that another v2 committee matches
    exactly. A name that several v1 committees share exactly is left unpaired,
    and so is a loose name that several v1 committees, or several still
    unpaired v2 committees, share (v1 `Board` with v2 `board` and `BOARD`).

    Returns (pairs [(v2, v1, how)], v2_unpaired, v1_unpaired).
    """
    v1_left = list(v1_tree)
    pairs, loose_todo, v2_left = [], [], []
    for c in sorted(v2_committees, key=lambda c: s(c.get("uid"))):
        exact = [v for v in v1_left if v.get("Name") == c.get("name")]
        if len(exact) == 1:
            v1_left.remove(exact[0])
            pairs.append((c, exact[0], "exact"))
        elif exact:
            v2_left.append(c)
        else:
            loose_todo.append(c)
    v2_loose = collections.Counter(
        norm_name(c.get("name")) for c in loose_todo + v2_left
    )
    for c in loose_todo:
        cands = [
            v for v in v1_left if norm_name(v.get("Name")) == norm_name(c.get("name"))
        ]
        if len(cands) == 1 and v2_loose[norm_name(c.get("name"))] == 1:
            v1_left.remove(cands[0])
            pairs.append((c, cands[0], "loose"))
        else:
            v2_left.append(c)
    pairs.sort(key=lambda p: s(p[0].get("uid")))
    v2_left.sort(key=lambda c: s(c.get("uid")))
    return pairs, v2_left, v1_left


def unpaired_reason(v1_exact, v1_loose, v2_loose):
    """Why a v2 committee is left unpaired, from the number of v1 committees
    with its exact name, of unpaired v1 committees with its loose name, and of
    unpaired v2 committees with its loose name."""
    if v1_exact > 1:
        return "several v1 committees have this name"
    if v1_loose > 1:
        return "several v1 committees have this name ignoring case and spacing"
    if v1_loose and v2_loose > 1:
        return "several v2 committees have this name ignoring case and spacing"
    if v2_loose > 1:
        return (
            "no v1 committee with this name, and several v2 committees have it"
            " ignoring case and spacing"
        )
    return "no v1 committee with this name"


def flatten_tree(committees):
    out = []
    stack = collections.deque(committees or [])
    while stack:
        c = stack.popleft()
        out.append(c)
        stack.extend(c.get("Subcommittees") or [])
    return out


def finding_key(line, f):
    return "|".join(
        [
            line["key"],
            f.get("email", ""),
            f["kind"],
            f.get("field", ""),
            # blank-email rows have no email; keep them distinct by record
            (
                s(f.get("v1") if f["kind"] == "v1_only" else f.get("v2"))
                if not f.get("email") and f["kind"] in ("v1_only", "v2_only")
                else ""
            ),
        ]
    )


def committee_key(v2uid=None, v1id=None):
    return f"v2:{v2uid}" if v2uid else f"v1:{v1id}"


# --------------------------------------------------------------------------
# HTTP (GET only; one token shared by every thread)
# --------------------------------------------------------------------------
class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """Refuse redirects: urllib would resend the Authorization header to the
    new location, whatever its host or scheme. These APIs do not redirect."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def seg(v):
    """One URL path segment from an API value, escaped so it cannot change the path."""
    t = s(v)
    if not t:
        raise ApiError("empty id in a request path")
    return urllib.parse.quote(t, safe="")


class Http:
    def __init__(self, v1_base=V1_BASE, v2_base=V2_BASE):
        for base in (v1_base, v2_base):
            if not base.startswith("https://"):
                raise ApiError(f"base URL must be https: {base}")
        self.v1_base, self.v2_base = v1_base.rstrip("/"), v2_base.rstrip("/")
        self._tok, self._tok_at = None, 0.0
        self._lock = threading.Lock()
        self._opener = urllib.request.build_opener(_NoRedirect)
        self.calls = collections.Counter()

    def token(self, force=False, seen=None):
        with self._lock:
            stale = time.time() - self._tok_at > TOKEN_MAX_AGE
            if self._tok is None or stale or (force and self._tok == seen):
                try:
                    out = subprocess.run(  # nosec B603 B607: fixed argv, lfx on PATH
                        ["lfx", "auth", "token"],
                        capture_output=True,
                        text=True,
                        check=True,
                        timeout=60,
                        stdin=subprocess.DEVNULL,
                    )
                except (
                    subprocess.CalledProcessError,
                    subprocess.TimeoutExpired,
                    FileNotFoundError,
                ) as e:
                    raise ApiError(
                        "`lfx auth token` failed; log in with `lfx auth login`"
                    ) from e
                tok = out.stdout.strip()
                if not tok:
                    raise ApiError("`lfx auth token` returned an empty token")
                self._tok, self._tok_at = tok, time.time()
            return self._tok

    def get(self, side, path, params=None, retries=5):
        """GET <base>/path. Returns (status, json). 404 returns (404, None).

        A 200 with an empty body or a JSON null is retried like a cut-short
        body and is an ApiError once retries run out: read as no data, it
        would make an unread roster or committee list look empty."""
        base = self.v1_base if side == "v1" else self.v2_base
        url = f"{base}/{path.lstrip('/')}"
        if params:
            url += ("&" if "?" in url else "?") + urllib.parse.urlencode(params)
        attempt, refreshed = 0, False
        while True:
            tok = self.token()
            req = urllib.request.Request(
                url,
                method="GET",
                headers={
                    "Authorization": f"Bearer {tok}",
                    "Accept": "application/json",
                },
            )
            if req.get_method() != "GET":
                raise ApiError("refusing a non-GET request")
            with self._lock:
                self.calls[side] += 1
            try:
                # base URLs are checked to be https in __init__; no redirects
                with self._opener.open(req, timeout=90) as r:  # nosec B310
                    status, body = r.status, r.read()
                data = json.loads(body) if body else None
                if status == 200 and data is None:
                    raise ValueError("HTTP 200 with an empty or null body")
                return status, data
            except urllib.error.HTTPError as e:
                if e.code == 401 and not refreshed:
                    self.token(force=True, seen=tok)
                    refreshed = True
                    continue
                if e.code in (429, 500, 502, 503, 504) and attempt < retries:
                    attempt += 1
                    wait = min(30, 2**attempt)
                    after = (e.headers or {}).get("Retry-After", "")
                    if e.code == 429 and after.isdigit():
                        wait = min(60, int(after))
                    time.sleep(wait)
                    continue
                return e.code, None
            except (
                urllib.error.URLError,
                http.client.HTTPException,  # IncompleteRead: body cut short
                TimeoutError,
                OSError,
                ValueError,
            ) as e:
                if attempt < retries:
                    attempt += 1
                    time.sleep(min(30, 2**attempt))
                    continue
                raise ApiError(f"{side} GET {path.split('?')[0]}: {e}") from e

    def get_ok(self, side, path, params=None):
        st, d = self.get(side, path, params)
        if st != 200:
            raise ApiError(f"{side} GET {path.split('?')[0]} returned HTTP {st}")
        return d

    def v1_paged(self, path, page_size=V1_PAGE):
        """All rows of an offset-paged v1 list, de-duplicated by record ID.

        The v1 member list's order is not stable across pages, so a read can
        return a row twice and skip another while the row count still equals
        TotalSize. Which rows depends on the page size, not on chance (seen on
        prod: 1,098 unique of 1,112 at pageSize 500 on every read, all 1,112
        in one page). A read left short of TotalSize after de-duplication is
        repeated from offset 0 with another page size, first the whole list in
        one page, then V1_RETRY_PAGE, up to V1_READ_ATTEMPTS reads, and the
        unique rows of all reads are merged. Rows without an ID are kept from
        the first read only, so a re-read cannot add them twice."""
        out, seen, total = [], set(), None
        for attempt in range(1, V1_READ_ATTEMPTS + 1):
            sizes = (page_size, max(page_size, total or 0), V1_RETRY_PAGE)
            size = sizes[min(attempt, len(sizes)) - 1]
            offset = 0
            while True:
                q = {"pageSize": size, "offset": offset}
                d = self.get_ok("v1", path, q) or {}
                data = d.get("Data") or []
                for row in data:
                    rid = s(row.get("ID")) if isinstance(row, dict) else ""
                    if not rid:
                        if attempt == 1:
                            out.append(row)
                    elif rid not in seen:
                        seen.add(rid)
                        out.append(row)
                total = (d.get("Metadata") or {}).get("TotalSize")
                offset += len(data)
                if not data or total is None or offset >= total:
                    break
            if total is None or len(out) >= total:
                break
        if total is not None and len(out) != total:
            raise ApiError(
                f"v1 GET {path}: read {len(out)} unique rows of {total}"
                f" in {attempt} attempt(s)"
            )
        return out

    def v1_tree(self, project_id):
        """A v1 project's committees, subcommittees flattened, and the shortfall
        against TotalSize. Data holds only top-level committees with their
        subcommittees nested; TotalSize also counts committees the endpoint
        never returns on any page (seen on prod, e.g. 35 of 36), so a shortfall
        is recorded rather than treated as a failed read."""
        d = (
            self.get_ok(
                "v1",
                f"project-service/v2/projects/{seg(project_id)}/committees",
                {"pageSize": V1_TREE_PAGE, "offset": 0},
            )
            or {}
        )
        tree = flatten_tree(d.get("Data") or [])
        total = (d.get("Metadata") or {}).get("TotalSize")
        if len(d.get("Data") or []) >= V1_TREE_PAGE:
            raise ApiError(
                f"v1 committees of {project_id}: more than {V1_TREE_PAGE}"
                " top-level committees"
            )
        return tree, max(0, (total or 0) - len(tree))

    def v2_query(self, params):
        out, tok, seen = [], None, set()
        while True:
            q = [("v", "1"), ("page_size", str(V2_PAGE))] + list(params)
            if tok:
                q.append(("page_token", tok))
            d = self.get_ok("v2", "/query/resources?" + urllib.parse.urlencode(q)) or {}
            for r in d.get("resources") or []:
                data = r.get("data") or {}
                if s(data.get("uid")):
                    out.append(data)
                else:
                    log("  skipped a v2 resource with no uid")
            tok = d.get("page_token")
            if not tok:
                return out
            if tok in seen:
                raise ApiError("v2 query repeated a page_token")
            seen.add(tok)


# --------------------------------------------------------------------------
# Data directory
# --------------------------------------------------------------------------
def data_dir():
    d = pathlib.Path(os.environ.get("LFX_V1V2_CHECK_DIR") or DEFAULT_DIR)
    for sub in ("", "runs", "cache"):
        (d / sub).mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(d, 0o700)
    return d


def resolve_run(name):
    runs = data_dir() / "runs"
    if name == "latest":
        done = sorted(p for p in runs.iterdir() if (p / "meta.json").exists())
        if not done:
            raise SystemExit("no completed runs")
        return done[-1]
    p = pathlib.Path(name)
    if not p.is_absolute():
        p = runs / name
    if not (p / "committees.jsonl").exists():
        raise SystemExit(f"not a run directory: {p}")
    return p


def cache_file(dd, v1_base, v2_base):
    """The committee pairing cache for one pair of API bases."""
    if (v1_base, v2_base) == (V1_BASE, V2_BASE):
        return dd / "cache" / "committee-map.json"
    h = hashlib.sha256(f"{v1_base} {v2_base}".encode()).hexdigest()[:12]
    return dd / "cache" / f"committee-map-{h}.json"


def run_bases(run):
    meta = load_json(run / "meta.json", {})
    return meta.get("v1_base"), meta.get("v2_base")


def load_json(path, default):
    try:
        return json.loads(path.read_text())
    except (FileNotFoundError, ValueError):
        return default


def save_json(path, obj):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(obj, indent=1, sort_keys=True))
    os.chmod(tmp, 0o600)
    tmp.replace(path)


def read_lines(run):
    with open(run / "committees.jsonl") as f:
        return [json.loads(x) for x in f if x.strip()]


def git_sha():
    try:
        return subprocess.run(  # nosec B603 B607: fixed argv, git on PATH
            ["git", "-C", str(HERE), "rev-parse", "--short", "HEAD"],
            capture_output=True,
            text=True,
            check=True,
            timeout=10,
        ).stdout.strip()
    except (
        subprocess.CalledProcessError,
        subprocess.TimeoutExpired,
        FileNotFoundError,
    ):
        return ""


# --------------------------------------------------------------------------
# run
# --------------------------------------------------------------------------
def cmd_run(args):
    dd = data_dir()
    started = time.time()
    http = Http(args.v1_base, args.v2_base)
    prev = resolve_run(args.recheck) if args.recheck else None
    if prev and run_bases(prev) != (http.v1_base, http.v2_base):
        raise ApiError(f"{prev.name} was run against other API bases")
    stamp = dt.datetime.now(dt.UTC).strftime("%Y%m%dT%H%M%SZ")
    run_dir = dd / "runs" / stamp
    n = 1
    while run_dir.exists():
        n += 1
        run_dir = dd / "runs" / f"{stamp}-{n}"
    run_dir.mkdir(mode=0o700)
    cache_path = cache_file(dd, http.v1_base, http.v2_base)
    # a full run rebuilds the pairing cache, so stale pairs do not survive it
    full_run = not (args.committee or args.recheck)
    cache = {} if args.refresh_map or full_run else load_json(cache_path, {})
    cache_lock = threading.Lock()

    log("listing v2 committees ...")
    v2_all = http.v2_query([("type", "committee")])
    log(f"  {len(v2_all)} v2 committees")

    scope, prev_rows = None, {}
    if args.committee:
        scope = set(args.committee)
    elif prev:
        prev_rows = {
            ln["committee_uid"]: ln
            for ln in read_lines(prev)
            if ln.get("committee_uid") and ln["status"] not in ("match",)
        }
        scope = set(prev_rows)
        log(f"  recheck of {prev.name}: {len(scope)} committees")
    full = scope is None
    committees = [c for c in v2_all if full or c.get("uid") in scope]
    missing = sorted(scope - {c.get("uid") for c in committees}) if scope else []

    # A committee's indexed project_slug is the slug its project had when the
    # committee was last written, so it goes stale when the project is renamed.
    # The current slug comes from the v2 project record, by project_uid. It is
    # read only when some committee has to be paired again.
    v2_projects = {}
    if full or any(c.get("uid") not in cache for c in committees):
        log("listing v2 projects ...")
        v2_projects = {s(p["uid"]): p for p in http.v2_query([("type", "project")])}
        log(f"  {len(v2_projects)} v2 projects")

    def current_project(c):
        """The v2 project record of a committee's project_uid, or {}."""
        return v2_projects.get(s(c.get("project_uid"))) or {}

    # Group by project UID: a committee's indexed project_slug is only set when
    # the committee is written, so it can be stale after a slug rename.
    def project_key(c):
        return s(c.get("project_uid")) or "slug:" + s(c.get("project_slug"))

    v2_by_project = collections.defaultdict(list)
    for c in v2_all:
        v2_by_project[project_key(c)].append(c)
    by_project = collections.defaultdict(list)
    for c in committees:
        by_project[project_key(c)].append(c)

    out_lock = threading.Lock()
    out_path = run_dir / "committees.jsonl"
    out_path.touch(mode=0o600)
    os.chmod(out_path, 0o600)
    counters = collections.Counter()
    hidden_by_project = {}
    resolved_v1_projects, resolved_pkeys = set(), set()

    def emit(line):
        with out_lock, open(out_path, "a") as out:
            out.write(json.dumps(line, sort_keys=True) + "\n")
            counters[line["status"]] += 1
            n = sum(counters.values())
            if n % 100 == 0:
                log(f"  {n} committees written ({dict(counters)})")

    def base_line(c=None, v1c=None, v1p=""):
        proj = current_project(c or {})
        indexed = s((c or {}).get("project_slug"))
        line = {
            "key": committee_key(
                c.get("uid") if c else None, v1c.get("ID") if v1c else None
            ),
            "committee_uid": s(c.get("uid")) if c else "",
            "name": s((c or {}).get("name") or (v1c or {}).get("Name")),
            "project_slug": s(proj.get("slug")) or indexed,
            "project_uid": s((c or {}).get("project_uid")),
            "project_name": s(proj.get("name") or (c or {}).get("project_name")),
            "category": s((c or {}).get("category")),
            "v1_project_id": v1p,
            "v1_committee_id": s((v1c or {}).get("ID")),
            "findings": [],
        }
        if s(proj.get("slug")) and indexed and indexed != s(proj.get("slug")):
            line["indexed_project_slug"] = indexed
        return line

    slug_hits = {}

    def v1_project_by_slug(slug):
        """The one v1 project whose slug is slug ignoring case, or None. Each
        slug is looked up once per run."""
        with cache_lock:
            if slug in slug_hits:
                return slug_hits[slug]
        proj = http.get_ok("v1", "project-service/v1/projects", {"slug": slug}) or {}
        data = [
            p
            for p in proj.get("Data") or []
            if s(p.get("Slug")).lower() == slug.lower()
        ]
        hit = data[0] if len(data) == 1 else None
        with cache_lock:
            slug_hits[slug] = hit
        return hit

    def v1_projects(slugs):
        """{v1 project id: project} for every candidate slug with exactly one
        match. Every slug is resolved, so the result does not depend on the
        order the committees were listed in."""
        found = {}
        for slug in slugs:
            hit = v1_project_by_slug(slug)
            if hit:
                found.setdefault(s(hit.get("ID")), hit)
        return found

    def project_slugs(pkey):
        """A v2 project's candidate v1 slugs and how they were chosen."""
        all_v2 = v2_by_project[pkey]
        current = s(current_project(all_v2[0]).get("slug"))
        if current:
            # The project's current slug is the only key: the indexed slugs
            # may be stale, and a stale one can now belong to another project.
            return [current], "project_uid"
        # No v2 project record (or no slug on it): fall back to every slug
        # indexed on the project's committees.
        return sorted({s(c.get("project_slug")) for c in all_v2} - {""}), "indexed_slug"

    # v2 projects by each candidate slug, lower-cased: only v2 projects that
    # share a candidate slug can resolve to the same v1 project
    pkeys_by_slug = collections.defaultdict(set)
    for pkey in v2_by_project:
        for slug in project_slugs(pkey)[0]:
            pkeys_by_slug[slug.lower()].add(pkey)

    def rivals(pkey, pid, slug):
        """The other v2 projects that resolve to v1 project pid too, sorted.
        Two v2 projects can both reach one v1 project, e.g. when one's stale
        indexed slug (used only by the fallback) is the other's current slug."""
        return sorted(
            other
            for other in pkeys_by_slug[slug.lower()] - {pkey}
            if list(v1_projects(project_slugs(other)[0])) == [pid]
        )

    def describe_project(pkey):
        if pkey.startswith("slug:"):
            return f"indexed slug {pkey.removeprefix('slug:')!r}"
        return f"project_uid {pkey}"

    def unpair_project(all_v2, comms, reason):
        """Report a project's in-scope committees unpaired_v2 and drop every
        cached pair of its committees."""
        with cache_lock:
            for c in all_v2:
                cache.pop(c["uid"], None)
        for c in comms:
            line = base_line(c)
            line.update(status="unpaired_v2", reason=reason)
            emit(line)

    def resolve_project(pkey, comms):
        """Return [(v2 committee, v1 project id, v1 committee, how)]; unpaired
        and v1-only committees are emitted as they are found."""
        cached = [(c, cache.get(c["uid"])) for c in comms]
        if not full and all(v for _c, v in cached):
            return [
                (
                    c,
                    v["v1_project_id"],
                    {"ID": v["v1_committee_id"], "Name": v["v1_name"]},
                    "cache",
                )
                for c, v in cached
            ]
        all_v2 = v2_by_project[pkey]
        slugs, via = project_slugs(pkey)
        found = v1_projects(slugs)
        if len(found) != 1:
            # Only the fallback can find several v1 projects: a stale indexed
            # slug can now belong to another v1 project, and v2 records carry
            # no v1 project ID to choose between them, so never guess.
            quoted = list(map(repr, slugs))
            reason = (
                f"no v1 project with slug {' or '.join(quoted)}"
                if not found
                else f"project slugs {' and '.join(quoted)} resolve to different"
                f" v1 projects ({', '.join(sorted(found))})"
            ) + (
                " (no v2 project slug for its project_uid; used the committees'"
                " indexed slugs)"
                if via == "indexed_slug"
                else ""
            )
            unpair_project(all_v2, comms, reason)
            return []
        pid, proj = next(iter(found.items()))
        slug = s(proj.get("Slug"))
        rival = rivals(pkey, pid, slug)
        if rival:
            # Both would pair same-named committees with one v1 roster, and
            # nothing in v2 says which project the v1 project is, so neither
            # is paired; the v1 project is left out of the sweep by slug.
            unpair_project(
                all_v2,
                comms,
                f"v1 project {pid} (slug {slug!r}) is also the v1 project of"
                f" {', '.join(map(describe_project, rival))}",
            )
            return []
        with cache_lock:
            resolved_v1_projects.add(pid)
            resolved_pkeys.add(pkey)
        tree, hidden = http.v1_tree(pid)
        if hidden:
            with cache_lock:
                hidden_by_project[slug] = hidden
        # In a scoped run only this project's in-scope committees are compared,
        # so v1-only committees are judged against all of its v2 committees.
        pairs, v2_left, v1_left = match_committees(all_v2, tree)
        in_scope = {c["uid"] for c in comms}
        names = collections.Counter(v.get("Name") for v in tree)
        v2_names = collections.Counter(norm_name(c.get("name")) for c in v2_left)
        v1_names = collections.Counter(norm_name(v.get("Name")) for v in v1_left)
        with cache_lock:
            for c in v2_left:
                cache.pop(c["uid"], None)
        res = []
        for c, v1c, how in pairs:
            with cache_lock:
                cache[c["uid"]] = {
                    "v1_project_id": pid,
                    "v1_committee_id": s(v1c.get("ID")),
                    "v1_name": s(v1c.get("Name")),
                }
            if c["uid"] in in_scope:
                res.append((c, pid, v1c, how))
        for c in v2_left:
            if c["uid"] in in_scope:
                line = base_line(c, v1p=pid)
                line.update(
                    status="unpaired_v2",
                    reason=unpaired_reason(
                        names[c.get("name")],
                        v1_names[norm_name(c.get("name"))],
                        v2_names[norm_name(c.get("name"))],
                    )
                    + (
                        f" (v1 API omits {hidden} of this project's committees)"
                        if hidden
                        else ""
                    ),
                )
                emit(line)
        if full:
            for v1c in v1_left:
                line = base_line(None, v1c, pid)
                line.update(
                    project_slug=slug,
                    project_uid=s(comms[0].get("project_uid")),
                    project_name=s(
                        current_project(comms[0]).get("name")
                        or comms[0].get("project_name")
                    ),
                    status="v1_only_committee",
                    v1_total_members=v1c.get("TotalMembers"),
                )
                emit(line)
        return res

    def sweep_v1_projects():
        """Full runs: report the committees of v1 projects that no v2 committee
        points at. Projects with a v2 committee are covered by resolve_project;
        this reads the v1 project list once and the committee tree of each
        other project, and writes every committee found as v1_only_committee.
        A project is skipped by the v1 project ID a v2 project resolved to,
        through its current slug or the fallback. Only the slugs of v2
        projects that did not resolve (no v1 match, or an error), current and
        indexed, are skipped by slug, so a stale indexed slug of a resolved
        project cannot hide another v1 project that now owns that slug."""
        v2_slugs = {
            x.lower()
            for c in v2_all
            if project_key(c) not in resolved_pkeys
            for x in (s(c.get("project_slug")), s(current_project(c).get("slug")))
            if x
        }
        try:
            projects = http.v1_paged("project-service/v1/projects")
        except BAD_DATA as e:
            line = base_line()
            line.update(
                key="v1-projects",
                status="error",
                error=f"v1 project list: {type(e).__name__}: {e}",
            )
            return emit(line)
        todo = [
            p
            for p in projects
            if s(p.get("ID"))
            and s(p.get("ID")) not in resolved_v1_projects
            and s(p.get("Slug")).lower() not in v2_slugs
        ]
        log(f"  {len(todo)} v1 projects with no v2 committee; reading their trees")

        def one(p):
            pid, slug = s(p.get("ID")), s(p.get("Slug"))
            try:
                tree, hidden = http.v1_tree(pid)
            except BAD_DATA as e:
                line = base_line(v1p=pid)
                line.update(
                    key=f"v1-project:{pid}",
                    project_slug=slug,
                    status="error",
                    error=f"v1 committees of project {slug}: {e}",
                )
                return emit(line)
            if hidden:
                with cache_lock:
                    hidden_by_project[slug] = hidden
            for v1c in tree:
                line = base_line(None, v1c, pid)
                line.update(
                    project_slug=slug,
                    project_name=s(p.get("Name")),
                    v1_project_status=s(p.get("Status")),
                    status="v1_only_committee",
                    reason="no v2 committee in this project",
                    v1_total_members=v1c.get("TotalMembers"),
                )
                emit(line)

        with cf.ThreadPoolExecutor(max_workers=args.workers) as ex:
            list(ex.map(one, todo))

    def compare_one(c, pid, v1c, how):
        line = base_line(c, v1c, pid)
        line["pairing"] = how
        try:
            v1_rows = http.v1_paged(
                f"project-service/v2/projects/{seg(pid)}"
                f"/committees/{seg(v1c['ID'])}/members"
            )
            st, v2_rows = http.get(
                "v2", f"/committees/{seg(c['uid'])}/members", {"v": "1"}
            )
            if st == 404:
                line.update(status="error", error="v2 committee not found")
                return emit(line)
            if st != 200:
                raise ApiError(f"v2 members HTTP {st}")
            if not isinstance(v2_rows, list) or not all(
                isinstance(m, dict) for m in v2_rows
            ):
                raise ApiError("v2 members response is not a list of objects")
            findings, stats = compare_rosters(v1_rows, v2_rows)
        except BAD_DATA as e:  # one bad committee must not end the run
            line.update(status="error", error=f"{type(e).__name__}: {e}")
            return emit(line)
        line.update(stats)
        line["findings"] = findings
        line["status"] = (
            "match"
            if not findings
            else (
                "mismatch"
                if any(f["tag"] == "real" for f in findings)
                else "known_gaps_only"
            )
        )
        emit(line)

    # A requested committee that is not in the v2 list keeps a row, so `diff`
    # reports its old findings as unchecked and the next recheck asks again.
    for uid in missing:
        log(f"  {uid}: not in the v2 committee list (deleted or not visible)")
        old = prev_rows.get(uid, {})
        line = base_line({"uid": uid})
        for k in ("name", "project_slug", "project_uid", "project_name", "category"):
            line[k] = s(old.get(k))
        line["v1_project_id"] = s(old.get("v1_project_id"))
        line["v1_committee_id"] = s(old.get("v1_committee_id"))
        line.update(status="missing_v2", reason="not in the v2 committee list")
        emit(line)
        with cache_lock:
            cache.pop(uid, None)

    pairs = []
    with cf.ThreadPoolExecutor(max_workers=args.workers) as ex:
        futs = {
            ex.submit(resolve_project, pkey, comms): (pkey, comms)
            for pkey, comms in by_project.items()
        }
        for f in cf.as_completed(futs):
            _pkey, comms = futs[f]
            try:
                pairs.extend(f.result())
            except BAD_DATA as e:  # one bad project must not end the run
                for c in comms:
                    line = base_line(c)
                    line.update(
                        status="error",
                        error=f"project {line['project_slug']}: {e}",
                    )
                    emit(line)
    if full:
        sweep_v1_projects()
    log(f"  {len(pairs)} committee pairs; comparing rosters ...")
    with cf.ThreadPoolExecutor(max_workers=args.workers) as ex:
        list(ex.map(lambda p: compare_one(*p), pairs))
    with cache_lock:
        save_json(cache_path, cache)

    meta = {
        "started": dt.datetime.fromtimestamp(started, dt.UTC).isoformat(),
        "seconds": round(time.time() - started),
        "mode": "full" if full else ("recheck" if args.recheck else "committees"),
        "recheck_of": prev.name if prev else None,
        "scope_committees": len(committees),
        "status_counts": dict(counters),
        "v1_committees_omitted_by_api": hidden_by_project,
        "http_calls": dict(http.calls),
        "workers": args.workers,
        "tool_sha": git_sha(),
        "v1_base": http.v1_base,
        "v2_base": http.v2_base,
    }
    save_json(run_dir / "meta.json", meta)
    log(f"done in {meta['seconds']}s: {dict(counters)}; calls {dict(http.calls)}")
    print(run_dir)
    write_summary(run_dir)
    return 0


# --------------------------------------------------------------------------
# summary
# --------------------------------------------------------------------------
def md(v):
    """A value safe inside a Markdown table cell."""
    return re.sub(r"\s+", " ", s(v)).replace("|", "\\|")


def write_summary(run_dir):
    lines = read_lines(run_dir)
    meta = load_json(run_dir / "meta.json", {})
    st = collections.Counter(ln["status"] for ln in lines)
    tags, fields_real, kinds = (
        collections.Counter(),
        collections.Counter(),
        collections.Counter(),
    )
    by_project = collections.Counter()
    worst = []
    members = collections.Counter()
    for ln in lines:
        members["v1"] += ln.get("v1_members") or 0
        members["v2"] += ln.get("v2_members") or 0
        real = 0
        for f in ln["findings"]:
            tags[f["tag"]] += 1
            kinds[(f["kind"], f["tag"] == "real")] += 1
            if f["tag"] == "real":
                real += 1
                fields_real[f["field"] or f["kind"]] += 1
        if real:
            by_project[ln["project_slug"]] += real
            worst.append((real, ln["project_slug"], ln["name"], ln["committee_uid"]))
    worst.sort(reverse=True)
    paired = st["match"] + st["mismatch"] + st["known_gaps_only"]
    r = [
        f"# v1 ↔ v2 committee member check: {run_dir.name}",
        "",
        (
            f"Mode {meta.get('mode')}, {meta.get('seconds')}s, "
            f"HTTP calls {meta.get('http_calls')}, tool {meta.get('tool_sha') or '?'}."
        ),
        "",
        "| Committees | Count |",
        "|---|---|",
    ]
    for k in (
        "match",
        "known_gaps_only",
        "mismatch",
        "unpaired_v2",
        "missing_v2",
        "v1_only_committee",
        "error",
    ):
        r.append(f"| {k} | {st[k]} |")
    r += [
        "",
        f"Paired committees: {paired}; members compared v1 {members['v1']}, "
        f"v2 {members['v2']}. "
        f"Committees with identical rosters (match): {st['match']} of {paired}"
        + (f" ({100 * st['match'] / paired:.1f}%)" if paired else "")
        + "; with no real findings (match + known_gaps_only): "
        f"{st['match'] + st['known_gaps_only']} of {paired}"
        + (
            f" ({100 * (st['match'] + st['known_gaps_only']) / paired:.1f}%)."
            if paired
            else "."
        )
        + " known_gaps_only rosters still differ, only in ways tagged known-gap.",
        "",
        "## Findings by tag",
        "",
        "| Tag | Findings |",
        "|---|---|",
    ]
    r += [f"| {t} | {n} |" for t, n in tags.most_common()]
    r += [
        "",
        "## Real findings by field or kind",
        "",
        "| Field / kind | Findings |",
        "|---|---|",
    ]
    r += [f"| {f} | {n} |" for f, n in fields_real.most_common()]
    r += [
        "",
        "## Projects with the most real findings",
        "",
        "| Project | Findings |",
        "|---|---|",
    ]
    r += [f"| {md(p)} | {n} |" for p, n in by_project.most_common(25)]
    r += [
        "",
        "## Committees with the most real findings",
        "",
        "| Findings | Project | Committee | v2 UID |",
        "|---|---|---|---|",
    ]
    r += [f"| {n} | {md(p)} | {md(nm)} | {u} |" for n, p, nm, u in worst[:40]]
    errs = [
        ln for ln in lines if ln["status"] in ("error", "unpaired_v2", "missing_v2")
    ]
    if errs:
        r += [
            "",
            "## Errors and unpaired or missing v2 committees",
            "",
            "| Status | Project | Committee | Detail |",
            "|---|---|---|---|",
        ]
        r += [
            f"| {ln['status']} | {md(ln['project_slug'])} | {md(ln['name'])} "
            f"| {md(ln.get('error') or ln.get('reason', ''))} |"
            for ln in errs[:200]
        ]
    (run_dir / "summary.md").write_text("\n".join(r) + "\n")
    os.chmod(run_dir / "summary.md", 0o600)
    log(f"wrote {run_dir / 'summary.md'}")


def cmd_summary(args):
    write_summary(resolve_run(args.run))
    return 0


# --------------------------------------------------------------------------
# diff (drift between runs)
# --------------------------------------------------------------------------
# A committee whose rosters were both read and compared.
COMPARED_STATUSES = ("match", "known_gaps_only", "mismatch")
# Committee-level statuses that `diff` tracks as a finding of their own.
COMMITTEE_STATUSES = ("unpaired_v2", "v1_only_committee", "missing_v2", "error")
# A committee whose pairing is not known either: its pairing status is unchecked.
UNKNOWN_PAIRING = ("error", "missing_v2")


def index_findings(lines):
    idx = {}
    for ln in lines:
        for f in ln["findings"]:
            idx[finding_key(ln, f)] = (ln, f)
        if ln["status"] in COMMITTEE_STATUSES:
            idx[f"{ln['key']}|||{ln['status']}|"] = (
                ln,
                {
                    "kind": ln["status"],
                    "field": "",
                    "email": "",
                    "tag": "real",
                    "v1": None,
                    "v2": None,
                },
            )
    return idx


def drift(old_lines, new_lines):
    """Compare findings of two runs.

    Only committees present in the new run are in scope, so a recheck does not
    report unchecked committees as fixed. A v1-only committee (key `v1:<id>`)
    that the new run pairs with a v2 committee is in scope under its v2 key,
    matched by v1 project and committee ID, so creating it in v2 shows as fixed.

    An old finding absent from the new run is fixed only if the new run
    checked it: a member finding needs both rosters compared (a status in
    COMPARED_STATUSES), and a committee-level finding needs the pairing to be
    known (not `missing_v2`, nor an `error` before pairing). Otherwise it is
    unchecked."""
    by_key = {ln["key"]: ln for ln in new_lines}
    by_v1 = {
        (ln.get("v1_project_id"), ln.get("v1_committee_id")): ln
        for ln in new_lines
        if ln.get("v1_committee_id")
        and ln["status"] not in ("unpaired_v2", "missing_v2")
    }

    def new_row(old_ln):
        row = by_key.get(old_ln["key"])
        if row is None and old_ln["key"].startswith("v1:"):
            v1 = (old_ln.get("v1_project_id"), old_ln.get("v1_committee_id"))
            row = by_v1.get(v1)
        return row

    def checked(f, row):
        if f["kind"] not in COMMITTEE_STATUSES:
            return row["status"] in COMPARED_STATUSES
        # an error row that names its v1 committee failed after pairing
        return row["status"] not in UNKNOWN_PAIRING or bool(
            row["status"] == "error" and row.get("v1_committee_id")
        )

    old_all = index_findings(old_lines)
    new = index_findings(new_lines)
    fixed, persisting, unchecked = [], [], []
    for k, (old_ln, f) in old_all.items():
        row = new_row(old_ln)
        if row is None:
            continue  # committee not in the new run: out of scope
        if k in new:
            persisting.append(k)
        elif checked(f, row):
            fixed.append(k)
        else:
            unchecked.append(k)
    return {
        "new": sorted(set(new) - set(old_all)),
        "fixed": sorted(fixed),
        "persisting": sorted(persisting),
        "unchecked": sorted(unchecked),
        "_old": old_all,
        "_new": new,
    }


def cmd_diff(args):
    old_run, new_run = resolve_run(args.old), resolve_run(args.new)
    if run_bases(old_run) != run_bases(new_run):
        raise ApiError("the two runs used different API bases")
    d = drift(read_lines(old_run), read_lines(new_run))
    rows = []
    for state in ("new", "fixed", "persisting", "unchecked"):
        src = d["_new"] if state in ("new", "persisting") else d["_old"]
        for k in d[state]:
            ln, f = src[k]
            rows.append(
                {
                    "state": state,
                    "key": k,
                    "project_slug": ln["project_slug"],
                    "committee": ln["name"],
                    "committee_uid": ln["committee_uid"],
                    "kind": f["kind"],
                    "field": f.get("field", ""),
                    "email": f.get("email", ""),
                    "tag": f["tag"],
                    "v1": f.get("v1"),
                    "v2": f.get("v2"),
                }
            )
    with open(new_run / "drift.jsonl", "w") as fh:
        fh.writelines(json.dumps(row, sort_keys=True) + "\n" for row in rows)
    os.chmod(new_run / "drift.jsonl", 0o600)
    c = collections.Counter(
        (r["state"], r["tag"], r["field"] or r["kind"]) for r in rows
    )
    r = [
        f"# Drift {old_run.name} → {new_run.name}",
        "",
        (
            f"New {len(d['new'])}, fixed {len(d['fixed'])}, "
            f"persisting {len(d['persisting'])}, unchecked {len(d['unchecked'])} "
            f"(scope: committees in {new_run.name}; unchecked = old findings it "
            "could not check: member findings on a committee it did not compare, "
            "and pairing findings on a committee that errored before pairing or "
            "is missing from v2)."
        ),
        "",
        "| State | Tag | Field / kind | Findings |",
        "|---|---|---|---|",
    ]
    r += [
        f"| {a} | {b} | {f} | {n} |"
        for (a, b, f), n in sorted(c.items(), key=lambda x: (x[0][0], -x[1]))
    ]
    (new_run / "drift.md").write_text("\n".join(r) + "\n")
    os.chmod(new_run / "drift.md", 0o600)
    log(f"wrote {new_run / 'drift.md'}")
    print(
        f"new {len(d['new'])}, fixed {len(d['fixed'])}, "
        f"persisting {len(d['persisting'])}, unchecked {len(d['unchecked'])}"
    )
    return 0


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run", help="fetch both sides and write a run directory")
    g = r.add_mutually_exclusive_group()
    g.add_argument("--committee", action="append", help="v2 committee UID (repeatable)")
    g.add_argument(
        "--recheck",
        metavar="RUN",
        help="only committees that were not a full match in RUN ('latest')",
    )
    r.add_argument(
        "--workers", type=int, default=24, help="concurrent requests (default 24)"
    )
    r.add_argument(
        "--refresh-map", action="store_true", help="ignore the cached committee pairing"
    )
    r.add_argument("--v1-base", default=V1_BASE)
    r.add_argument("--v2-base", default=V2_BASE)
    sm = sub.add_parser("summary", help="write summary.md for a run")
    sm.add_argument("run")
    df = sub.add_parser("diff", help="drift between two runs")
    df.add_argument("old")
    df.add_argument("new")
    args = ap.parse_args(argv)
    try:
        return {"run": cmd_run, "summary": cmd_summary, "diff": cmd_diff}[args.cmd](
            args
        )
    except ApiError as e:
        log(f"error: {e}")
        return 2


if __name__ == "__main__":
    sys.exit(main())
