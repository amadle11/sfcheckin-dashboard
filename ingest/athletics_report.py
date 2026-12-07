"""
One-off: Athletics report for Pablo (members, check-ins and new signups since Sep 1).

Reads BigQuery (members, members_daily, checkins_raw) and ABC class bookings, then writes
tabs prefixed "ath_" to Anthony's PRIVATE Google Sheet. Logs print counts only, because
Actions logs in this public repo are public.

    python ingest/athletics_report.py --start 2026-09-01 --end 2026-12-06

Needs ABC_APP_ID, ABC_APP_KEY, GCP_SERVICE_ACCOUNT_JSON and OUT_SHEET_ID.
"""

import argparse
import json
import os
import sys
import time
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone

from google.cloud import bigquery

sys.path.insert(0, os.path.dirname(__file__))
from abc_to_bigquery import CLUB_TZ, bq_client, fetch_pages  # noqa: E402

TYPES = ["ATHLETICS", "COMP - ATHLETICS", "EMP - ATHLETICS"]
M = "`sigfit.checkInData.members`"
RAW = "`sigfit.checkInData.checkins_raw`"
SNAP = "`sigfit.checkInData.members_daily`"
MATCH = "(UPPER(IFNULL(m.membership_type,'')) IN UNNEST(@types) OR STRPOS(LOWER(IFNULL(m.membership_type,'')), 'athletic') > 0)"


def sheet_session():
    from google.auth.transport.requests import AuthorizedSession
    from google.oauth2 import service_account
    info = json.loads(os.environ["GCP_SERVICE_ACCOUNT_JSON"])
    creds = service_account.Credentials.from_service_account_info(
        info, scopes=["https://www.googleapis.com/auth/spreadsheets"])
    sess = AuthorizedSession(creds)
    base = f"https://sheets.googleapis.com/v4/spreadsheets/{os.environ['OUT_SHEET_ID']}"
    meta = sess.get(base, params={"fields": "sheets.properties.title"}, timeout=60)
    if meta.status_code in (403, 404):
        sys.exit("Can't open the output sheet. Share it (Editor) with the service account.")
    meta.raise_for_status()
    return sess, base, meta


def q(client, sql, start, end):
    cfg = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ArrayQueryParameter("types", "STRING", TYPES),
        bigquery.ScalarQueryParameter("start", "DATE", start),
        bigquery.ScalarQueryParameter("end", "DATE", end),
    ])
    return [dict(r) for r in client.query(sql, job_config=cfg).result()]


def s(v):
    if v is None:
        return ""
    if isinstance(v, (date, datetime)):
        return v.isoformat()
    if isinstance(v, (int, float, str, bool)):
        return v
    return str(v)


def table(rows):
    if not rows:
        return [["(none)"]]
    keys = list(rows[0].keys())
    return [keys] + [[s(r[k]) for k in keys] for r in rows]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--start", type=date.fromisoformat, default=date(2026, 9, 1))
    p.add_argument("--end", type=date.fromisoformat)
    a = p.parse_args()
    end = a.end or datetime.now(CLUB_TZ).date() - timedelta(days=1)
    start = a.start
    sh, base, meta = sheet_session()
    client = bq_client()
    tabs = {}

    # Every membership type in ABC with member counts (to confirm which are Athletics).
    tabs["ath_types"] = table(q(client, f"""
        SELECT IFNULL(m.membership_type,'(blank)') AS membership_type, members, active, signed_in_window,
          {MATCH} AS counted_as_athletics
        FROM (SELECT membership_type, COUNT(*) AS members,
                COUNTIF(COALESCE(is_active, LOWER(member_status)='active')) AS active,
                COUNTIF(sign_date BETWEEN @start AND @end) AS signed_in_window
              FROM {M} GROUP BY membership_type) m
        ORDER BY members DESC""", start, end))

    # Roster: one row per Athletics member, with check-ins in the window by month.
    ath = f"""ath AS (
      SELECT m.*, TRIM(CONCAT(IFNULL(m.first_name,''),' ',IFNULL(m.last_name,''))) AS name,
        COALESCE(m.is_active, LOWER(m.member_status)='active') AS active
      FROM {M} m WHERE {MATCH}
      QUALIFY ROW_NUMBER() OVER (PARTITION BY m.member_id ORDER BY m.sign_date DESC) = 1),
    ci AS (
      SELECT * FROM {RAW} WHERE checkin_date BETWEEN @start AND @end
      QUALIFY ROW_NUMBER() OVER (PARTITION BY checkin_id ORDER BY loaded_at DESC) = 1)"""
    roster = q(client, f"""
        WITH {ath},
        c AS (SELECT member_id, COUNT(*) AS n,
                COUNTIF(EXTRACT(MONTH FROM checkin_date)=9) AS m09, COUNTIF(EXTRACT(MONTH FROM checkin_date)=10) AS m10,
                COUNTIF(EXTRACT(MONTH FROM checkin_date)=11) AS m11, COUNTIF(EXTRACT(MONTH FROM checkin_date)=12) AS m12,
                COUNT(DISTINCT checkin_date) AS days, MAX(checkin_date) AS last_in_window
              FROM ci GROUP BY member_id)
        SELECT ath.member_id, name, membership_type, member_status, join_status, active, term, managed_type, renewal_type,
          entry_source, sign_date, begin_date, since_date, expiration_date, created_date, is_past_due, age,
          first_checkin_date, last_checkin_date, total_checkins,
          IFNULL(c.n,0) AS checkins_window, IFNULL(c.days,0) AS days_window,
          IFNULL(c.m09,0) AS sep, IFNULL(c.m10,0) AS oct, IFNULL(c.m11,0) AS nov, IFNULL(c.m12,0) AS dec_mtd, c.last_in_window
        FROM ath LEFT JOIN c USING (member_id)
        ORDER BY checkins_window DESC, name""", start, end)
    print(f"Athletics members in table: {len(roster)}")

    # Check-in stations and statuses for Athletics members (to see where they check in).
    tabs["ath_stations"] = table(q(client, f"""
        WITH {ath}
        SELECT IFNULL(station,'') AS station, IFNULL(checkin_status,'') AS status, COUNT(*) AS checkins,
          COUNT(DISTINCT ci.member_id) AS members
        FROM ci JOIN ath USING (member_id) GROUP BY 1,2 ORDER BY checkins DESC""", start, end))

    # Weekly check-ins and unique members.
    tabs["ath_weekly"] = table(q(client, f"""
        WITH {ath}
        SELECT DATE_TRUNC(checkin_date, WEEK(MONDAY)) AS week, COUNT(*) AS checkins, COUNT(DISTINCT ci.member_id) AS members
        FROM ci JOIN ath USING (member_id) GROUP BY 1 ORDER BY 1""", start, end))
    tabs["ath_monthly"] = table(q(client, f"""
        WITH {ath}
        SELECT FORMAT_DATE('%Y-%m', checkin_date) AS month, COUNT(*) AS checkins, COUNT(DISTINCT ci.member_id) AS members,
          COUNT(DISTINCT CONCAT(ci.member_id, CAST(checkin_date AS STRING))) AS member_days
        FROM ci JOIN ath USING (member_id) GROUP BY 1 ORDER BY 1""", start, end))
    tabs["ath_weekday"] = table(q(client, f"""
        WITH {ath}
        SELECT FORMAT_DATE('%a', checkin_date) AS weekday, EXTRACT(DAYOFWEEK FROM checkin_date) AS d,
          EXTRACT(HOUR FROM checkin_datetime) AS hour, COUNT(*) AS checkins
        FROM ci JOIN ath USING (member_id) GROUP BY 1,2,3 ORDER BY 2,3""", start, end))

    # Daily snapshots: Athletics members by type and status over time (roster history).
    snap = q(client, f"""
        SELECT snapshot_date, membership_type, member_status, is_active, members FROM {SNAP} m
        WHERE {MATCH} AND snapshot_date >= DATE_SUB(@start, INTERVAL 7 DAY) ORDER BY 1,2,3""", start, end)
    tabs["ath_snapshots"] = table(snap)
    first = q(client, f"SELECT MIN(snapshot_date) AS first, MAX(snapshot_date) AS last, COUNT(DISTINCT snapshot_date) AS days FROM {SNAP}", start, end)
    print(f"Snapshot rows: {len(snap)}")

    # ABC class bookings by Athletics members, by event name (in case Athletics runs as classes).
    ids = {r["member_id"] for r in roster}
    events, bookings, per_member, skipped = defaultdict(lambda: Counter()), 0, Counter(), []
    day = start
    while day <= end:
        evs = None
        for attempt in range(5):
            try:
                evs = fetch_pages("/calendars/events", "events", {"eventDateRange": f"{day},{day + timedelta(days=1)}"})
                break
            except Exception as err:  # ABC sometimes answers 502; wait and retry
                print(f"{day}: retry {attempt + 1} ({str(err)[:40]})", flush=True)
                time.sleep(10 * (attempt + 1))
        if evs is None:
            skipped.append(day.isoformat())
            evs = []
        for e in evs:
            if (e.get("eventTimestamp") or "")[:10] != day.isoformat() or "cancel" in str(e.get("status") or "").lower():
                continue
            name = (e.get("eventName") or "").strip().upper()
            ev = events[name]
            ev["events"] += 1
            for m in e.get("members") or []:
                st = str(m.get("attendedStatus") or "").lower()
                if "cancel" in st or "not attend" in st or "no show" in st:
                    continue
                ev["bookings"] += 1
                if m.get("memberId") in ids:
                    ev["athletics_bookings"] += 1
                    per_member[m["memberId"]] += 1
                    bookings += 1
        if day.day == 1:
            print(f"{day}: events pulled", flush=True)
        day += timedelta(days=1)
    tabs["ath_events"] = [["event_name", "events", "bookings", "athletics_member_bookings", "looks_athletic"]] + [
        [n, c["events"], c["bookings"], c["athletics_bookings"], int(any(w in n for w in ("ATHLET", "SPORT", "SPEED", "AGILITY", "TEAM", "YOUTH", "KIDS", "PERFORM")))]
        for n, c in sorted(events.items(), key=lambda kv: (-kv[1]["athletics_bookings"], -kv[1]["bookings"]))]
    print(f"Event names: {len(events)}, Athletics-member bookings: {bookings}")

    rows = table(roster)
    if len(rows) > 1:
        rows[0].append("classes_booked_window")
        for r, src in zip(rows[1:], roster):
            r.append(per_member.get(src["member_id"], 0))
    tabs["ath_members"] = rows
    tabs["ath_meta"] = [["key", "value"], ["run_at", datetime.now(timezone.utc).isoformat()],
                        ["start", start.isoformat()], ["end", end.isoformat()],
                        ["types", json.dumps(TYPES)], ["event_days_skipped", json.dumps(skipped)], ["snapshots", json.dumps(first, default=str)],
                        ["members_loaded_at", s(q(client, f"SELECT MAX(loaded_at) AS t FROM {M}", start, end)[0]["t"])]]

    have = {x["properties"]["title"] for x in meta.json().get("sheets", [])}
    add = [{"addSheet": {"properties": {"title": t}}} for t in tabs if t not in have]
    if add:
        sh.post(f"{base}:batchUpdate", json={"requests": add}, timeout=60).raise_for_status()
    sh.post(f"{base}/values:batchClear", json={"ranges": [f"'{t}'" for t in tabs]}, timeout=60).raise_for_status()
    sh.post(f"{base}/values:batchUpdate", json={"valueInputOption": "RAW",
            "data": [{"range": f"'{t}'!A1", "values": r} for t, r in tabs.items()]}, timeout=120).raise_for_status()
    print(f"Wrote {len(tabs)} tabs.")


if __name__ == "__main__":
    main()
