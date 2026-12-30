#!/usr/bin/env python3
# Copyright The Linux Foundation and each contributor to LFX.
# SPDX-License-Identifier: MIT

"""Re-sync committee members left on a merged-away contact (lfx-self-serve-ops#2453).

DRY-RUN BY DEFAULT: without --apply only GETs are sent and each planned PATCH
is logged. The bearer token (`lfx auth token`) is never printed. The token is
the operator's, not the sync-helper's, so the resulting WAL event is not
dropped by shouldSkipSync as an echo.

Inputs:
  --drift     member_drift.csv from detect_member_contact_drift.py; only
              contact_drift_merge rows are used.
  --siblings  record_sfid,conflicting_siblings,account_sfid,title_sha256 from
              the runbook query. A row with conflicting_siblings > 0 is
              skipped: v1 copies the PATCHed row's account__c and title to
              every row in the project with the same email
              (UpdateCommitteeMemberMetadata), so a sibling with a different
              org or title would be overwritten. account_sfid and title_sha256
              are the row's own values when the count was taken.

For each row the member is re-read live by its current contact. It is skipped
unless exactly one row for that contact is on the committee and its ID is the
record SFID (a PATCH matches on contact), and unless its live org and title
still match the sibling export (otherwise the count no longer applies). The
sibling rows themselves cannot be re-read here, so keep v1 member edits frozen
from the sibling export until the run ends. The PATCH is
  PATCH project-service/v2/projects/{project}/committees/{committee}/members/{contact}
with the four role/voting dates copied back unchanged (the server nulls any it
does not receive). With no dates, the first non-empty Title, OrganizationID,
Status or VotingStatus is sent back instead. The PATCH bumps the row's
timestamps; lfx-v1-sync-helper then updates the v2 member and rewrites its
mappings to the current contact.

Results go to --output as CSV; progress logs (IDs only) go to stderr.
"""

import argparse
import csv
import hashlib
import json
import random
import re
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

from detect_member_contact_drift import normalize_sfid

BASE = "https://api-gw.platform.linuxfoundation.org"
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
DATE_FIELDS = ("RoleStartDate", "RoleEndDate", "VotingStartDate", "VotingEndDate")
RETRY_STATUSES = (429, 500, 502, 503, 504)
RESULT_FIELDS = (
    "member_uid",
    "record_sfid",
    "project_sfid",
    "committee_sfid",
    "contact_sfid",
    "status",
    "detail",
)


class AuthAbort(Exception):
    pass


class WritesDisabled(Exception):
    pass


def log(level, msg, **fields):
    print(json.dumps({"level": level, "msg": msg, **fields}), file=sys.stderr)


def urllib_transport(method, url, headers, data, timeout):
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:  # nosec B310
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


def lfx_token():
    out = subprocess.run(  # nosec B603 B607
        ["lfx", "auth", "token"],
        capture_output=True,
        text=True,
        check=True,
        timeout=60,
        stdin=subprocess.DEVNULL,
    )
    tok = out.stdout.strip()
    if not tok:
        raise RuntimeError("lfx auth token returned empty token")
    return tok


class Client:
    def __init__(
        self,
        rate=2.0,
        allow_writes=False,
        transport=urllib_transport,
        token_fn=lfx_token,
        sleep=time.sleep,
        clock=time.monotonic,
        retries=5,
    ):
        self.allow_writes = allow_writes
        self.transport = transport
        self.token_fn = token_fn
        self.sleep = sleep
        self.clock = clock
        self.retries = retries
        self.interval = 1.0 / rate if rate > 0 else 0.0
        self._next = 0.0
        self._tok = None

    def _wait(self):
        now = self.clock()
        if now < self._next:
            self.sleep(self._next - now)
            now = self._next
        self._next = now + self.interval

    def token(self, refresh=False):
        if self._tok is None or refresh:
            self._tok = self.token_fn()
        return self._tok

    def request(self, method, path, params=None, body=None):
        """Returns (status, parsed_json_or_None). status 0 = network failure."""
        if method != "GET" and not self.allow_writes:
            raise WritesDisabled(f"{method} attempted without --apply")
        url = f"{BASE}/{path.lstrip('/')}"
        if params:
            url += "?" + urllib.parse.urlencode(params)
        data = json.dumps(body).encode() if body is not None else None
        attempt, refreshed = 0, False
        while True:
            headers = {
                "Authorization": f"Bearer {self.token()}",
                "Accept": "application/json",
            }
            if data is not None:
                headers["Content-Type"] = "application/json"
            self._wait()
            try:
                status, raw = self.transport(method, url, headers, data, 60)
            except (urllib.error.URLError, TimeoutError, OSError) as e:
                # A PATCH may have been applied; never resend it blindly.
                if method == "GET" and attempt < self.retries:
                    attempt += 1
                    self.sleep(min(30, 2**attempt + random.random()))  # nosec B311
                    continue
                log("error", "network error", method=method, error=type(e).__name__)
                return 0, None
            try:
                parsed = json.loads(raw) if raw else None
            except ValueError:
                parsed = None
            if status == 401 and not refreshed:
                self.token(refresh=True)
                refreshed = True
                continue
            if status in RETRY_STATUSES and method == "GET" and attempt < self.retries:
                attempt += 1
                self.sleep(min(30, 2**attempt + random.random()))  # nosec B311
                continue
            if method != "GET" and status in (401, 403):
                raise AuthAbort(f"{method} -> HTTP {status}")
            return status, parsed


def members_path(item):
    q = urllib.parse.quote
    return (
        f"project-service/v2/projects/{q(item['project_sfid'], safe='')}"
        f"/committees/{q(item['committee_sfid'], safe='')}/members"
    )


def contact_forms(contact):
    """The stored forms a contact SFID may have: itself, plus its 15-char form
    when it is the checksummed expansion of one (the detector writes 18-char).
    """
    forms = [contact]
    if len(contact) == 18 and normalize_sfid(contact[:15]) == contact:
        forms.append(contact[:15])
    return forms


def read_member(client, item):
    """Returns (status, member, detail); status None means usable.

    The member filter and the PATCH path match contact_name__c exactly, so
    every stored form of the contact is queried.
    """
    rows, ids = [], set()
    for contact in contact_forms(item["contact_sfid"]):
        offset = 0
        while True:
            st, d = client.request(
                "GET",
                members_path(item),
                {
                    "pageSize": 200,
                    "offset": offset,
                    "$filter": f"memberid eq {contact}",
                },
            )
            if st != 200 or not isinstance(d, dict):
                return "skipped_read_failed", None, f"member list GET -> HTTP {st}"
            data = d.get("Data") or []
            for r in data:
                key = r.get("ID") if isinstance(r, dict) else None
                if key is None or key not in ids:
                    ids.add(key)
                    rows.append(r)
            offset += len(data)
            total = (d.get("Metadata") or {}).get("TotalSize")
            if not data or total is None or offset >= total:
                break
    mine = [
        r
        for r in rows
        if isinstance(r, dict) and same_sfid(r.get("MemberID"), item["contact_sfid"])
    ]
    if not mine:
        return "skipped_member_gone", None, "contact not on committee"
    if len(mine) > 1:
        return "skipped_duplicate_contact", None, f"{len(mine)} rows for contact"
    if not same_sfid(mine[0].get("ID"), item["record_sfid"]):
        return "skipped_record_mismatch", mine[0], "contact row is another record"
    return None, mine[0], ""


def same_sfid(value, sfid) -> bool:
    """True when value is the same Salesforce ID as sfid, in 15- or 18-char form."""
    return isinstance(value, str) and normalize_sfid(value) == normalize_sfid(sfid)


def title_sha256(value) -> str:
    """Hex sha256 of a trimmed title, "" for none (the runbook export's form)."""
    title = value.strip() if isinstance(value, str) else ""
    return hashlib.sha256(title.encode("utf-8")).hexdigest() if title else ""


def source_changed(member, item):
    """Detail when the live org or title differs from the sibling export, else ""."""
    org = member.get("OrganizationID")
    live_org = normalize_sfid(org) if isinstance(org, str) else ""
    changed = []
    if live_org != item["export_account_sfid"]:
        changed.append("organization")
    if title_sha256(member.get("Title")) != item["export_title_sha256"]:
        changed.append("title")
    return ",".join(changed)


def build_body(member):
    """Same-value PATCH body, or raises ValueError when none can be built."""
    body = {}
    for field in DATE_FIELDS:
        value = member.get(field)
        if value in (None, ""):
            continue
        if not isinstance(value, str) or not DATE_RE.match(value):
            raise ValueError(f"{field} is not YYYY-MM-DD")
        body[field] = value
    if body:
        return body
    for field in ("Title", "OrganizationID", "Status", "VotingStatus"):
        value = member.get(field)
        if isinstance(value, str) and value.strip():
            return {field: value}
    raise ValueError("no date, title, organization or status to send back")


def resync_one(client, item, apply):
    st, member, detail = read_member(client, item)
    if st:
        return st, detail
    changed = source_changed(member, item)
    if changed:
        return "skipped_source_changed", f"{changed} changed since sibling export"
    try:
        body = build_body(member)
    except ValueError as e:
        return "skipped_no_body", str(e)
    if not apply:
        return "would_patch", "fields=" + ",".join(sorted(body))
    # The live row's MemberID is the contact as stored; PATCH matches it exactly.
    path = f"{members_path(item)}/{urllib.parse.quote(member['MemberID'], safe='')}"
    st, _ = client.request("PATCH", path, body=body)
    if 200 <= st < 300:
        return "patched", "fields=" + ",".join(sorted(body))
    return f"failed_http_{st}", "outcome unknown" if st == 0 else ""


def read_csv(path: Path, required):
    with path.open(newline="", encoding="utf-8-sig") as source:
        reader = csv.DictReader(source)
        if reader.fieldnames is None or not set(required) <= set(reader.fieldnames):
            raise ValueError(f"{path}: required columns: {', '.join(required)}")
        return [{k: (v or "").strip() for k, v in row.items() if k} for row in reader]


def parse_count(value):
    """Sibling count, or None when blank or not a non-negative integer."""
    try:
        count = int(value)
    except (TypeError, ValueError):
        return None
    return count if count >= 0 else None


def load_work(drift_path: Path, siblings_path: Path, records=None):
    rows = read_csv(
        drift_path,
        (
            "status",
            "member_uid",
            "project_sfid",
            "committee_sfid",
            "record_sfid",
            "v1_contact_sfid",
        ),
    )
    # The detector writes record SFIDs in 18-char form; the sibling export and
    # --records may carry the 15-char form, so every side is compared normalized.
    siblings = {
        normalize_sfid(row["record_sfid"]): row
        for row in read_csv(
            siblings_path,
            ("record_sfid", "conflicting_siblings", "account_sfid", "title_sha256"),
        )
    }
    work, seen = [], set()
    for row in rows:
        if row["status"] != "contact_drift_merge":
            continue
        record = normalize_sfid(row["record_sfid"])
        if records is not None and record not in records:
            continue
        if record in seen:
            continue
        seen.add(record)
        sibling = siblings.get(record, {})
        work.append(
            {
                "member_uid": row["member_uid"],
                "record_sfid": row["record_sfid"],
                "project_sfid": row["project_sfid"],
                "committee_sfid": row["committee_sfid"],
                "contact_sfid": row["v1_contact_sfid"],
                "conflicting_siblings": parse_count(
                    sibling.get("conflicting_siblings")
                ),
                "export_account_sfid": normalize_sfid(sibling.get("account_sfid", "")),
                "export_title_sha256": sibling.get("title_sha256", "").lower(),
            }
        )
    return work


def dispatched(status):
    """True when resync_one reached the PATCH (or would have, in a dry run)."""
    return status in ("patched", "would_patch") or status.startswith("failed")


def run(client, work, apply, limit=0):
    """--limit counts every dispatched PATCH, failed or unknown ones included."""
    patched = 0
    for item in work:
        result = {k: item.get(k, "") for k in RESULT_FIELDS}
        if not item["project_sfid"]:
            result.update(status="skipped_no_project", detail="no project SFID")
        elif item["conflicting_siblings"] is None:
            result.update(status="skipped_no_sibling_check", detail="")
        elif item["conflicting_siblings"] > 0:
            result.update(
                status="skipped_sibling_conflict",
                detail=f"{item['conflicting_siblings']} same-email row(s) differ",
            )
        elif limit and patched >= limit:
            result.update(status="skipped_limit", detail="")
        else:
            status, detail = resync_one(client, item, apply)
            result.update(status=status, detail=detail)
            if dispatched(status):
                patched += 1
        log(
            "info",
            "row processed",
            record_sfid=item["record_sfid"],
            status=result["status"],
        )
        yield result


def result_exit_code(counts):
    """1 when any row failed or could not be read, else 0."""
    if any(s.startswith("failed") or s == "skipped_read_failed" for s in counts):
        return 1
    return 0


def parse_records(value):
    """--records as a set of record SFIDs, or None when the flag was omitted.

    A given but empty value (e.g. an unset shell variable) raises ValueError
    rather than widening the run to every eligible row.
    """
    if value is None:
        return None
    records = {normalize_sfid(r) for r in value.split(",") if r.strip()}
    if not records:
        raise ValueError("--records was given but names no record SFID")
    return records


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--drift", type=Path, required=True)
    parser.add_argument("--siblings", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--records", help="comma-separated record SFIDs to limit the run to"
    )
    parser.add_argument("--limit", type=int, default=0, help="max PATCHes (0 = all)")
    parser.add_argument("--rate", type=float, default=2.0, help="requests per second")
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()

    try:
        records = parse_records(args.records)
        work = load_work(args.drift, args.siblings, records)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))

    client = Client(rate=args.rate, allow_writes=args.apply)
    counts: dict[str, int] = {}
    exit_code = 0
    with args.output.open("w", newline="", encoding="utf-8") as sink:
        writer = csv.DictWriter(sink, fieldnames=RESULT_FIELDS)
        writer.writeheader()
        try:
            for result in run(client, work, args.apply, args.limit):
                writer.writerow(result)
                sink.flush()
                counts[result["status"]] = counts.get(result["status"], 0) + 1
        except AuthAbort as e:
            log("error", "authorization failed; stopping", error=str(e))
            exit_code = 2
    json.dump(
        {
            "apply": args.apply,
            "rows": len(work),
            "status": dict(sorted(counts.items())),
        },
        sys.stdout,
        indent=2,
    )
    sys.stdout.write("\n")
    return exit_code or result_exit_code(counts)


if __name__ == "__main__":
    sys.exit(main())
