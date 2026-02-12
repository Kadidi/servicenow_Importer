#!/usr/bin/env python3
"""
Daily ServiceNow incident sync (all incidents).

What it does:
1) Baseline mode (optional): pull all incident headers (sys_id/number/timestamps) for inventory.
2) Daily mode: incremental sync since a watermark:
   A) newly created incidents since watermark (sys_created_on)
   B) updated incidents since watermark (sys_updated_on)
   C) journal updates since watermark (sys_journal_field for comments/work_notes)
   D) attachment updates since watermark (sys_attachment for incident attachments)

Then for all impacted incident sys_ids:
- fetch full incident record (selected fields)
- fetch all journal entries (comments/work_notes) for that incident
- fetch all attachment metadata for that incident
- optionally download attachment binaries

Default "offline stash":
- writes one JSON bundle per incident to ./stash (configurable).
Replace `save_incident_bundle()` with DB upserts as needed.

Env vars:
  SN_INSTANCE            e.g. https://yourinstance.service-now.com
  SN_USER                username
  SN_PASS_FILE           path to password file (optional, default /secrets/snpw)
  SN_PASSWD              password (optional fallback)
  WATERMARK_FILE         default ./sn_watermark.txt
  STASH_DIR              default ./stash
  DAYS_BACK              if watermark missing, start from now - DAYS_BACK (default 3)
  PAGE_SIZE              default 1000
  DOWNLOAD_ATTACHMENTS   "true"/"false" (default false)
  MODE                   "daily" (default) or "baseline"
"""

import os
import json
import time
import datetime as dt
from typing import Any, Dict, List, Optional, Set

import requests
from requests.auth import HTTPBasicAuth


# ----------------------------
# Config
# ----------------------------


SN_URL = 'https://nersc.servicenowservices.com/api/now/table/u_jobs_aggregations'
SN_INSTANCE = 'https://nersc.servicenowservices.com'
#SN_USER = ''
#SN_PASS = ''
SN_START = os.environ.get("SN_START")
SN_END = os.environ.get("SN_END")
SN_INC = os.environ.get("SN_INC",500)

SN_INSTANCE = os.environ.get("SN_INSTANCE")  # https://xxx.service-now.com
SN_USER = os.environ.get("SN_USER")
SN_PASS_FILE = os.environ.get("SN_PASS_FILE", "/secrets/snpw")
#SN_PASSWD_ENV = os.environ.get("SN_PASSWD")
SN_PASSWD_ENV =SN_PASS 

WATERMARK_FILE = os.environ.get("WATERMARK_FILE", "./sn_watermark.txt")
STASH_DIR = os.environ.get("STASH_DIR", "./stash")
DAYS_BACK = int(os.environ.get("DAYS_BACK", "3"))
PAGE_SIZE = int(os.environ.get("PAGE_SIZE", "1000"))
DOWNLOAD_ATTACHMENTS = os.environ.get("DOWNLOAD_ATTACHMENTS", "false").lower() in ("1", "true", "yes")

HEADERS = {
    "Accept": "application/json",
    "Content-Type": "application/json",
}


# ----------------------------
# Helpers
# ----------------------------
def read_password() -> Optional[str]:
    if SN_PASSWD_ENV and SN_PASSWD_ENV.strip():
        return SN_PASSWD_ENV.strip()
    try:
        with open(SN_PASS_FILE, "r", encoding="utf-8") as f:
            pw = f.read().strip()
            return pw if pw else None
    except FileNotFoundError:
        return None


def ensure_env():
    missing = []
    if not SN_INSTANCE:
        missing.append("SN_INSTANCE")
    if not SN_USER:
        missing.append("SN_USER")
    pw = read_password()
    if not pw:
        missing.append("SN_PASS_FILE or SN_PASSWD")
    if missing:
        raise SystemExit(f"Missing required configuration: {', '.join(missing)}")


def sn_dt_str(d: dt.datetime) -> str:
    # ServiceNow Table API commonly accepts: "YYYY-MM-DD HH:MM:SS"
    return d.strftime("%Y-%m-%d %H:%M:%S")


def parse_watermark(s: str) -> Optional[dt.datetime]:
    s = (s or "").strip()
    if not s:
        return None
    try:
        return dt.datetime.strptime(s, "%Y-%m-%d %H:%M:%S")
    except ValueError:
        return None


def load_watermark() -> dt.datetime:
    if os.path.exists(WATERMARK_FILE):
        with open(WATERMARK_FILE, "r", encoding="utf-8") as f:
            wm = parse_watermark(f.read())
            if wm:
                return wm
    return dt.datetime.now() - dt.timedelta(days=DAYS_BACK)


def save_watermark(wm: dt.datetime) -> None:
    with open(WATERMARK_FILE, "w", encoding="utf-8") as f:
        f.write(sn_dt_str(wm))


def retry_request(fn, max_tries=6, base_sleep=1.0):
    last_exc = None
    for i in range(max_tries):
        try:
            return fn()
        except (requests.RequestException, requests.Timeout) as e:
            last_exc = e
            sleep_s = base_sleep * (2 ** i)
            time.sleep(min(sleep_s, 30))
    raise last_exc  # type: ignore


def and_query(a: str, b: str) -> str:
    a = (a or "").strip()
    b = (b or "").strip()
    if a and b:
        return f"{a}^{b}"
    return a or b


def time_window_query(field: str, start: dt.datetime, end: Optional[dt.datetime] = None) -> str:
    if end:
        return f"{field}>={sn_dt_str(start)}^{field}<={sn_dt_str(end)}"
    return f"{field}>={sn_dt_str(start)}"


def sn_get_table(
    table: str,
    encoded_query: str,
    fields: Optional[List[str]] = None,
    limit: int = PAGE_SIZE,
    order_by: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """
    Fetch all records from a ServiceNow table matching an encoded query, with pagination.
    Uses the ServiceNow Table API: /api/now/table/<table>
    """
    base_url = f"{SN_INSTANCE}/api/now/table/{table}"
    auth = HTTPBasicAuth(SN_USER, read_password())

    results: List[Dict[str, Any]] = []
    offset = 0

    while True:
        params: Dict[str, Any] = {
            "sysparm_query": encoded_query or "",
            "sysparm_limit": limit,
            "sysparm_offset": offset,
            "sysparm_display_value": "false",
            "sysparm_exclude_reference_link": "true",
        }
        if fields:
            params["sysparm_fields"] = ",".join(fields)
        if order_by:
            if order_by.startswith("DESC:"):
                params["sysparm_order_byDESC"] = order_by.replace("DESC:", "", 1)
            else:
                params["sysparm_order_by"] = order_by

        def do():
            r = requests.get(base_url, params=params, auth=auth, headers=HEADERS, timeout=60)
            r.raise_for_status()
            return r.json()

        payload = retry_request(do)
        batch = payload.get("result", [])
        if not batch:
            break

        results.extend(batch)
        offset += len(batch)

        if len(batch) < limit:
            break

        time.sleep(0.1)

    return results


def save_incident_bundle(bundle: Dict[str, Any], stash_dir: str = STASH_DIR) -> None:
    """Default stash: one JSON file per incident sys_id."""
    os.makedirs(stash_dir, exist_ok=True)
    sys_id = bundle["incident"]["sys_id"]
    path = os.path.join(stash_dir, f"incident_{sys_id}.json")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(bundle, f, indent=2, sort_keys=True, default=str)


def download_attachment(attachment_sys_id: str, out_dir: str) -> Optional[str]:
    """
    Download attachment binary.
    Common endpoint: GET /api/now/attachment/{sys_id}/file
    Permissions vary by instance/role.
    """
    os.makedirs(out_dir, exist_ok=True)
    url = f"{SN_INSTANCE}/api/now/attachment/{attachment_sys_id}/file"
    auth = HTTPBasicAuth(SN_USER, read_password())

    def do():
        r = requests.get(url, auth=auth, headers={"Accept": "*/*"}, timeout=120)
        r.raise_for_status()
        return r

    r = retry_request(do)

    fname = attachment_sys_id
    cd = r.headers.get("Content-Disposition", "")
    if "filename=" in cd:
        fname = cd.split("filename=", 1)[1].strip().strip('"')

    path = os.path.join(out_dir, fname)
    with open(path, "wb") as f:
        f.write(r.content)
    return path


# ----------------------------
# Core sync logic
# ----------------------------
def baseline_dump_headers() -> None:
    """
    One-time inventory of all incidents (headers only).
    Useful if you want an initial list of incident sys_ids/numbers.
    """
    ensure_env()
    fields = ["sys_id", "number", "sys_created_on", "sys_updated_on"]
    # empty query = all records
    incidents = sn_get_table("incident", "", fields=fields, order_by="sys_created_on")

    os.makedirs(STASH_DIR, exist_ok=True)
    path = os.path.join(STASH_DIR, "baseline_incidents_headers.json")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(incidents, f, indent=2, sort_keys=True, default=str)

    print(f"[INFO] Baseline dumped {len(incidents)} incident headers to {path}")


def list_new_incidents_since(wm: dt.datetime) -> List[Dict[str, Any]]:
    q = time_window_query("sys_created_on", wm)
    fields = ["sys_id", "number", "sys_created_on", "sys_updated_on"]
    return sn_get_table("incident", q, fields=fields, order_by="sys_created_on")


def list_updated_incidents_since(wm: dt.datetime) -> List[Dict[str, Any]]:
    q = time_window_query("sys_updated_on", wm)
    fields = ["sys_id", "number", "sys_created_on", "sys_updated_on"]
    return sn_get_table("incident", q, fields=fields, order_by="sys_updated_on")


def list_journal_updates_since(wm: dt.datetime) -> List[Dict[str, Any]]:
    """
    Detect comment/work_notes activity since wm by reading sys_journal_field deltas.
    """
    q = and_query("name=incident", time_window_query("sys_updated_on", wm))
    q = and_query(q, "elementINcomments,work_notes")
    fields = ["sys_id", "element", "element_id", "sys_updated_on"]
    return sn_get_table("sys_journal_field", q, fields=fields, order_by="sys_updated_on")


def list_attachment_updates_since(wm: dt.datetime) -> List[Dict[str, Any]]:
    """
    Detect attachment activity since wm by reading sys_attachment deltas.
    """
    q = and_query("table_name=incident", time_window_query("sys_updated_on", wm))
    fields = ["sys_id", "table_sys_id", "sys_updated_on"]
    return sn_get_table("sys_attachment", q, fields=fields, order_by="sys_updated_on")


def fetch_incident_full(sys_id: str) -> Dict[str, Any]:
    """
    Fetch incident fields we care about.
    If you want truly all fields, set fields=None (heavier payload).
    """
    q = f"sys_id={sys_id}"
    fields = [
        "sys_id", "number", "sys_created_on", "sys_updated_on",
        "state", "short_description", "description",
        "priority", "severity", "urgency", "impact",
        "assignment_group", "assigned_to", "caller_id",
        "opened_at", "closed_at", "close_code", "close_notes",
        "sys_created_by", "sys_updated_by",
    ]
    recs = sn_get_table("incident", q, fields=fields, limit=1)
    return recs[0] if recs else {"sys_id": sys_id}


def fetch_incident_journal(sys_id: str) -> List[Dict[str, Any]]:
    q = and_query("name=incident", f"element_id={sys_id}")
    q = and_query(q, "elementINcomments,work_notes")
    fields = ["sys_id", "element", "element_id", "value", "sys_created_on", "sys_updated_on", "sys_created_by"]
    return sn_get_table("sys_journal_field", q, fields=fields, order_by="sys_created_on")


def fetch_incident_attachments(sys_id: str) -> List[Dict[str, Any]]:
    q = and_query("table_name=incident", f"table_sys_id={sys_id}")
    fields = ["sys_id", "table_sys_id", "file_name", "content_type", "size_bytes", "sys_created_on", "sys_updated_on"]
    return sn_get_table("sys_attachment", q, fields=fields, order_by="sys_created_on")


def daily_sync() -> None:
    ensure_env()

    wm = load_watermark()
    now = dt.datetime.now()

    print(f"[INFO] Watermark start: {sn_dt_str(wm)}")
    print(f"[INFO] Sync run time:    {sn_dt_str(now)}")

    new_incidents = list_new_incidents_since(wm)
    updated_incidents = list_updated_incidents_since(wm)
    journal_updates = list_journal_updates_since(wm)
    attachment_updates = list_attachment_updates_since(wm)

    impacted_sys_ids: Set[str] = set()

    for r in new_incidents:
        impacted_sys_ids.add(r.get("sys_id"))
    for r in updated_incidents:
        impacted_sys_ids.add(r.get("sys_id"))
    for j in journal_updates:
        eid = j.get("element_id")
        if eid:
            impacted_sys_ids.add(eid)
    for a in attachment_updates:
        tid = a.get("table_sys_id")
        if tid:
            impacted_sys_ids.add(tid)

    # Clean out any Nones (defensive)
    impacted_sys_ids.discard(None)  # type: ignore

    print(f"[INFO] New incidents since wm:      {len(new_incidents)}")
    print(f"[INFO] Updated incidents since wm:  {len(updated_incidents)}")
    print(f"[INFO] Journal updates since wm:    {len(journal_updates)}")
    print(f"[INFO] Attachment updates since wm: {len(attachment_updates)}")
    print(f"[INFO] Total impacted incidents:    {len(impacted_sys_ids)}")

    # Fetch and stash impacted incidents
    for idx, sys_id in enumerate(sorted(impacted_sys_ids)):
        try:
            incident = fetch_incident_full(sys_id)
            journal = fetch_incident_journal(sys_id)
            attachments = fetch_incident_attachments(sys_id)

            bundle: Dict[str, Any] = {
                "incident": incident,
                "journal": journal,
                "attachments": attachments,
                "synced_at": sn_dt_str(now),
            }

            if DOWNLOAD_ATTACHMENTS and attachments:
                out_dir = os.path.join(STASH_DIR, "attachments", sys_id)
                downloaded = []
                for att in attachments:
                    att_id = att.get("sys_id")
                    if not att_id:
                        continue
                    try:
                        path = download_attachment(att_id, out_dir)
                        downloaded.append({"sys_id": att_id, "path": path})
                    except Exception as e:
                        downloaded.append({"sys_id": att_id, "error": str(e)})
                bundle["downloaded_attachments"] = downloaded

            save_incident_bundle(bundle)

            if (idx + 1) % 50 == 0:
                print(f"[INFO] Processed {idx + 1}/{len(impacted_sys_ids)} incidents...")

        except Exception as e:
            print(f"[ERROR] Failed processing incident sys_id={sys_id}: {e}")

    # Advance watermark at end of run
    save_watermark(now)
    print(f"[INFO] Watermark updated to: {sn_dt_str(now)}")
    print("[INFO] Daily sync complete.")


if __name__ == "__main__":
    mode = (os.environ.get("MODE") or "daily").strip().lower()
    if mode == "baseline":
        baseline_dump_headers()
    else:
        daily_sync()
