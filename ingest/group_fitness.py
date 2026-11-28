"""
Group fitness data into BigQuery, for the Group Fitness page of Sig Fit Reporting.

Two sources:
  1. The "Group Fitness Numbers" Google Sheet, tab "2025 CLASS INPUT": one row per
     scheduled class with the confirmed attendee count. This is the source of truth.
  2. ABC calendar events: bookings per class, for comparison. Counts only, no names.

Usage (run by GitHub Actions after the hourly check-in import):

    python ingest/group_fitness.py                      # sheet + ABC events for yesterday/today
    python ingest/group_fitness.py --sheet              # sheet only
    python ingest/group_fitness.py --events --start 2025-05-01 --end 2026-11-28   # backfill events

The sheet must be shared (Viewer) with the service account's email, and the Google
Sheets API must be enabled in the sigfit project. If either is missing, the script
prints what to do and exits without failing the check-in import.
"""

import argparse
import json
import os
import sys
from collections import Counter
from datetime import date, datetime, time, timedelta, timezone

from google.auth.transport.requests import AuthorizedSession
from google.cloud import bigquery
from google.oauth2 import service_account

sys.path.insert(0, os.path.dirname(__file__))
from abc_to_bigquery import CLUB_TZ, DATASET, PROJECT, bq_client, fetch_pages  # noqa: E402

# Access to the sheet is controlled by Drive sharing, not by knowing its id.
SHEET_ID = os.environ.get("GF_SHEET_ID", "1F9j3DXfs9YgpeTURiRcT1bX-6TqX-yg0pRvQ_IYT5Yc")
SHEET_RANGE = "'2025 CLASS INPUT'!B:O"
# Group Fitness Summary holds instructor pay rates (tab "Rates").
SUMMARY_SHEET_ID = os.environ.get("GF_SUMMARY_SHEET_ID", "1kfx78AeFCT16-S1H_P_mPCG-iHOoliurmgxKueQB-PU")
RATES_RANGE = "'Rates'!A:C"
RATES_TABLE = f"{PROJECT}.{DATASET}.gf_instructor_rates"
RATES_SCHEMA = [
    bigquery.SchemaField("instructor_formal", "STRING"),  # e.g. "Aymar, Pablo"
    bigquery.SchemaField("rate_per_class", "NUMERIC"),
    bigquery.SchemaField("bonus_per_attendee", "NUMERIC"),
    bigquery.SchemaField("loaded_at", "TIMESTAMP"),
]

CLASSES_TABLE = f"{PROJECT}.{DATASET}.group_fitness_classes"
EVENTS_TABLE = f"{PROJECT}.{DATASET}.abc_class_events"

CLASSES_SCHEMA = [
    bigquery.SchemaField("class_date", "DATE"),
    bigquery.SchemaField("day", "STRING"),
    bigquery.SchemaField("class_time", "STRING"),  # HH:MM, 24-hour
    bigquery.SchemaField("class_name", "STRING"),
    bigquery.SchemaField("area", "STRING"),  # STUDIO, BOXING, CROSSFIT, YOGA
    bigquery.SchemaField("instructor", "STRING"),  # who taught it (the sub if there was one)
    bigquery.SchemaField("scheduled_instructor", "STRING"),
    bigquery.SchemaField("instructor_formal", "STRING"),  # ABC-style "Last, First" of who taught it, matches Rates
    bigquery.SchemaField("was_sub", "BOOL"),
    bigquery.SchemaField("cancelled", "BOOL"),
    bigquery.SchemaField("attendees", "INT64"),  # null = not entered yet
    bigquery.SchemaField("loaded_at", "TIMESTAMP"),
]

EVENTS_SCHEMA = [
    bigquery.SchemaField("event_id", "STRING"),
    bigquery.SchemaField("event_date", "DATE"),
    bigquery.SchemaField("event_time", "STRING"),  # HH:MM, club time
    bigquery.SchemaField("event_name", "STRING"),
    bigquery.SchemaField("category", "STRING"),
    bigquery.SchemaField("status", "STRING"),
    bigquery.SchemaField("duration", "INT64"),
    bigquery.SchemaField("instructor", "STRING"),
    bigquery.SchemaField("max_attendees", "INT64"),
    bigquery.SchemaField("booked", "INT64"),
    bigquery.SchemaField("attended", "INT64"),
    bigquery.SchemaField("attendance_statuses", "STRING"),  # JSON counts per ABC status
    bigquery.SchemaField("loaded_at", "TIMESTAMP"),
]

SHEETS_EPOCH = date(1899, 12, 30)  # Google Sheets serial date 0


# --------------------------------------------------
# Sheet
# --------------------------------------------------
def _sheet_date(v):
    if isinstance(v, (int, float)):
        return (SHEETS_EPOCH + timedelta(days=int(v))).isoformat()
    return None


def _sheet_time(v):
    """Serial fraction of a day (0.25 = 6:00) or text like '10:45 AM'."""
    if isinstance(v, (int, float)):
        minutes = round((v % 1) * 24 * 60)
        return f"{minutes // 60:02d}:{minutes % 60:02d}"
    if isinstance(v, str):
        for fmt in ("%I:%M %p", "%I:%M%p", "%H:%M", "%I:%M:%p"):
            try:
                return datetime.strptime(v.strip().upper(), fmt).strftime("%H:%M")
            except ValueError:
                pass
    return None


def _text(v):
    s = str(v).strip() if v is not None else ""
    return s or None


def fetch_sheet(sheet_id=SHEET_ID, rng=SHEET_RANGE, label="Group Fitness Numbers"):
    info = json.loads(os.environ["GCP_SERVICE_ACCOUNT_JSON"])
    creds = service_account.Credentials.from_service_account_info(
        info, scopes=["https://www.googleapis.com/auth/spreadsheets.readonly"])
    session = AuthorizedSession(creds)
    resp = session.get(
        f"https://sheets.googleapis.com/v4/spreadsheets/{sheet_id}/values/{rng}",
        params={"valueRenderOption": "UNFORMATTED_VALUE", "dateTimeRenderOption": "SERIAL_NUMBER"},
        timeout=120,
    )
    if resp.status_code == 403 and "has not been used" in resp.text:
        sys.exit("Google Sheets API is off for this project. Turn it on: "
                 "gcloud services enable sheets.googleapis.com --project sigfit")
    if resp.status_code in (403, 404):
        sys.exit(f"Can't open the {label} sheet. Share it (Viewer) with {info.get('client_email')}.")
    resp.raise_for_status()
    return resp.json().get("values", [])


def sheet_rows(values):
    """Columns B:O of '2025 CLASS INPUT' -> one row per class."""
    loaded_at = datetime.now(timezone.utc).isoformat()
    # Subs are typed as display names ("JOEY KLINEBURGER"); find each one's formal name
    # ("Klineburger III, Joseph F") from the rows where they're the scheduled instructor.
    pairs = Counter()
    for r in values:
        r = list(r) + [None] * (14 - len(r))
        if _text(r[4]) and _text(r[5]):
            pairs[(_text(r[4]).upper(), _text(r[5]))] += 1
    formal_of = {}
    for (display, formal), _ in pairs.most_common():
        formal_of.setdefault(display, formal)
    rows = []
    for r in values:
        r = list(r) + [None] * (14 - len(r))
        # B day, C date, D time, E class, F instructor, G instructor (ABC name),
        # H cancelled?, I instructor switch, J attendees, K id, L automated, O area
        day, d, t, name, instr, instr_formal, cancelled, switch, attendees = r[0:9]
        automated, area = r[10], r[13]
        class_date = _sheet_date(d)
        if not class_date or not _text(name):
            continue
        sub = _text(switch)
        is_num = lambda v: isinstance(v, (int, float)) and not isinstance(v, bool)
        # J is typed in; L is counted from the sign-in sheets. Use L only when J is blank.
        count = attendees if is_num(attendees) else (automated if is_num(automated) and automated > 0 else None)
        rows.append({
            "class_date": class_date,
            "day": _text(day),
            "class_time": _sheet_time(t),
            "class_name": _text(name),
            "area": _text(area),
            "instructor": sub or _text(instr),
            "scheduled_instructor": _text(instr),
            "instructor_formal": formal_of.get(sub.upper(), sub) if sub else _text(instr_formal),
            "was_sub": bool(sub),
            "cancelled": cancelled is True or str(cancelled).upper() == "TRUE",
            "attendees": int(count) if count is not None else None,
            "loaded_at": loaded_at,
        })
    return rows


def load_sheet(client):
    rows = sheet_rows(fetch_sheet())
    job_config = bigquery.LoadJobConfig(
        schema=CLASSES_SCHEMA, write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE)
    client.load_table_from_json(rows, CLASSES_TABLE, job_config=job_config).result()
    entered = sum(1 for r in rows if r["attendees"] is not None)
    print(f"Group fitness sheet: {len(rows)} classes loaded ({entered} with attendance entered).")


def load_rates(client):
    loaded_at = datetime.now(timezone.utc).isoformat()
    rows = []
    for r in fetch_sheet(SUMMARY_SHEET_ID, RATES_RANGE, "Group Fitness Summary"):
        r = list(r) + [None] * (3 - len(r))
        name, rate, bonus = _text(r[0]), r[1], r[2]
        if not name or not isinstance(rate, (int, float)):
            continue
        rows.append({
            "instructor_formal": name,
            "rate_per_class": round(float(rate), 2),
            "bonus_per_attendee": round(float(bonus), 2) if isinstance(bonus, (int, float)) else None,
            "loaded_at": loaded_at,
        })
    job_config = bigquery.LoadJobConfig(schema=RATES_SCHEMA, write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE)
    client.load_table_from_json(rows, RATES_TABLE, job_config=job_config).result()
    print(f"Instructor rates: {len(rows)} loaded.")


# --------------------------------------------------
# ABC calendar events
# --------------------------------------------------
def _int(v):
    try:
        return int(float(v))
    except (TypeError, ValueError):
        return None


ATTENDED = {"attended", "completed", "checkedin", "checked in", "present", "show", "showed"}


def fetch_events(day):
    # ABC treats the end date as midnight, so a single day is "day,next day".
    events = fetch_pages("/calendars/events", "events", {"eventDateRange": f"{day},{day + timedelta(days=1)}"})
    loaded_at = datetime.now(timezone.utc).isoformat()
    rows, statuses = [], Counter()
    for e in events:
        ts = e.get("eventTimestamp") or ""
        members = e.get("members") or []
        counts = Counter(str(m.get("attendedStatus") or "None") for m in members)
        statuses.update(counts)
        rows.append({
            "event_id": e.get("eventId"),
            "event_date": ts[:10] if len(ts) >= 10 else day.isoformat(),
            "event_time": ts[11:16] if len(ts) >= 16 else None,
            "event_name": e.get("eventName"),
            "category": e.get("category"),
            "status": e.get("status"),
            "duration": _int(e.get("duration")),
            "instructor": e.get("employeeName"),
            "max_attendees": _int(e.get("maxAttendees")),
            "booked": len(members),
            "attended": sum(n for s, n in counts.items() if s.lower() in ATTENDED),
            "attendance_statuses": json.dumps(dict(counts)),
            "loaded_at": loaded_at,
        })
    return rows, statuses


def load_events(client, start, end):
    total, all_statuses, day = 0, Counter(), start
    job_config = bigquery.LoadJobConfig(
        schema=EVENTS_SCHEMA,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        time_partitioning=bigquery.TimePartitioning(field="event_date"),
    )
    while day <= end:
        rows, statuses = fetch_events(day)
        rows = [r for r in rows if r["event_date"] == day.isoformat()]
        if rows:
            partition = f"{EVENTS_TABLE}${day.strftime('%Y%m%d')}"
            client.load_table_from_json(rows, partition, job_config=job_config).result()
        total += len(rows)
        all_statuses.update(statuses)
        day += timedelta(days=1)
    # Status names only (e.g. Attended, NoShow), never member data.
    print(f"ABC events: {total} loaded for {start} to {end}. Booking statuses seen: {dict(all_statuses)}")


def probe_events():
    """Try date-range formats for /calendars/events and print counts only."""
    from abc_to_bigquery import abc_get
    today = datetime.now(CLUB_TZ).date()
    d = today - timedelta(days=2)
    variants = {
        "date,date same day": f"{d},{d}",
        "date,date next day": f"{d},{d + timedelta(days=1)}",
        "timestamps": f"{d} 00:00:00.000000,{d} 23:59:59.999999",
        "week": f"{d - timedelta(days=7)},{d}",
    }
    for label, value in variants.items():
        try:
            data = abc_get("/calendars/events", {"eventDateRange": value, "page": 1, "size": 50})
            ev = data.get("events") or []
            stamps = sorted({(e.get("eventTimestamp") or "")[:10] for e in ev})
            print(f"{label}: status.count={data.get('status', {}).get('count')} events={len(ev)} dates={stamps[:5]} cats={sorted({str(e.get('category')) for e in ev})}")
        except Exception as err:  # error text has no member data
            print(f"{label}: {str(err)[:200]}")
    data = abc_get("/calendars/events", {"page": 1, "size": 50})
    ev = data.get("events") or []
    print(f"no range: events={len(ev)} dates={sorted({(e.get('eventTimestamp') or '')[:10] for e in ev})[:3]}..{sorted({(e.get('eventTimestamp') or '')[:10] for e in ev})[-3:]}")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--sheet", action="store_true", help="load the Group Fitness Numbers sheet")
    p.add_argument("--events", action="store_true", help="load ABC calendar events")
    p.add_argument("--start", type=date.fromisoformat)
    p.add_argument("--end", type=date.fromisoformat)
    p.add_argument("--probe", action="store_true", help="print event counts for a few date formats")
    args = p.parse_args()
    if args.probe:
        probe_events()
        return 0
    both = not (args.sheet or args.events)
    client = bq_client()
    today = datetime.now(CLUB_TZ).date()
    failed = False
    if args.sheet or both:
        try:
            load_sheet(client)
        except SystemExit as e:
            print(f"Group fitness sheet skipped: {e}")
            failed = True
        try:
            load_rates(client)
        except SystemExit as e:
            print(f"Instructor rates skipped: {e}")
    if args.events or both:
        load_events(client, args.start or today - timedelta(days=1), args.end or today)
    return 1 if failed and args.sheet else 0


if __name__ == "__main__":
    sys.exit(main())
