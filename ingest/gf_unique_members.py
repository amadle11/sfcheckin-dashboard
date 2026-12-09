"""
One-off: unique members in yoga-studio classes (yoga, Pilates, sound, sculpt), from ABC class bookings.

Reads ABC calendar events day by day and writes totals, plus a per-member list (name and
class counts, as Anthony asked for), to a PRIVATE Google Sheet. Logs print counts only, because
Actions logs in this public repo are public.

    python ingest/gf_unique_members.py --start 2025-05-01 --end 2026-11-30

Needs ABC_APP_ID, ABC_APP_KEY, GCP_SERVICE_ACCOUNT_JSON and OUT_SHEET_ID (a sheet shared
as Editor with the service account).
"""

import argparse
import json
import os
import re
import sys
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone

from google.auth.transport.requests import AuthorizedSession
from google.oauth2 import service_account

sys.path.insert(0, os.path.dirname(__file__))
from abc_to_bigquery import CLUB_TZ, fetch_pages  # noqa: E402

TYPES = ["YOGA", "PILATES", "SOUND", "SCULPT"]


def class_type(name):
    n = (name or "").upper()
    if "SPIN" in n or "CYCL" in n:  # Spin x Sculpt is a cycling class, not the yoga studio
        return None
    if "PILATES" in n or "PIRATES" in n:
        return "PILATES"
    if "SOUND" in n or "REIKI" in n:
        return "SOUND"
    if "SCULPT" in n:
        return "SCULPT"
    if re.search(r"YOGA|BREATHE|MEDITAT|UNWIND|VINYASA|RESTOR", n) and "CYCL" not in n:
        return "YOGA"
    return None


ATTENDED = {"attended", "completed", "checkedin", "checked in", "present", "show", "showed"}


MEMBER_NAMES = {}


def collect(start, end):
    visits = []  # (date, type, member_id, attended)
    names = defaultdict(lambda: {"events": 0, "booked": 0, "attended": 0, "members": set(), "first": None, "last": None, "category": Counter()})
    statuses, member_keys, event_status = Counter(), Counter(), Counter()
    day = start
    while day <= end:
        for e in fetch_pages("/calendars/events", "events", {"eventDateRange": f"{day},{day + timedelta(days=1)}"}):
            ts = (e.get("eventTimestamp") or "")[:10]
            if ts != day.isoformat():
                continue
            t = class_type(e.get("eventName"))
            if not t:
                continue
            event_status[str(e.get("status"))] += 1
            if "cancel" in str(e.get("status") or "").lower():
                continue
            nm = names[(e.get("eventName") or "").strip().upper()]
            nm["events"] += 1
            nm["category"][str(e.get("category"))] += 1
            nm["first"] = min(nm["first"] or ts, ts)
            nm["last"] = max(nm["last"] or ts, ts)
            for m in e.get("members") or []:
                member_keys.update(m.keys())
                if m.get("memberId"):
                    MEMBER_NAMES[m["memberId"]] = " ".join(str(m.get(k) or "").strip() for k in ("firstName", "lastName")).strip().title()
                st = str(m.get("attendedStatus") or "None")
                statuses[st] += 1
                mid = m.get("memberId") or m.get("id") or m.get("barcode")
                if not mid or "cancel" in st.lower() or "not attend" in st.lower() or "no show" in st.lower() or "noshow" in st.lower():
                    continue
                att = st.lower() in ATTENDED
                nm["booked"] += 1
                nm["attended"] += int(att)
                nm["members"].add(mid)
                visits.append((date.fromisoformat(ts), t, mid, att))
        if day.day == 1:
            print(f"{day}: {len(visits)} bookings so far", flush=True)
        day += timedelta(days=1)
    return visits, names, statuses, member_keys, event_status


def bucket(n):
    return "1" if n == 1 else "2-3" if n <= 3 else "4-9" if n <= 9 else "10+"


def window_stats(visits, lo, hi, attended_only):
    rows = []
    v = [x for x in visits if lo <= x[0] <= hi and (x[3] or not attended_only)]
    for t in TYPES + ["ALL"]:
        per = Counter(x[2] for x in v if t == "ALL" or x[1] == t)
        b = Counter(bucket(n) for n in per.values())
        uniq = len(per)
        rows.append([t, uniq, sum(per.values()), round(sum(per.values()) / uniq, 2) if uniq else 0,
                     b["1"], b["2-3"], b["4-9"], b["10+"], round(100 * (uniq - b["1"]) / uniq, 1) if uniq else 0])
    return rows


def months(lo, hi):
    m = date(lo.year, lo.month, 1)
    while m <= hi:
        nxt = date(m.year + (m.month == 12), m.month % 12 + 1, 1)
        yield m, min(nxt - timedelta(days=1), hi)
        m = nxt


def build(visits, names, statuses, member_keys, event_status, start, end):
    tabs = {}
    tabs["meta"] = [["key", "value"],
                    ["run_at", datetime.now(timezone.utc).isoformat()],
                    ["start", start.isoformat()], ["end", end.isoformat()],
                    ["bookings_kept", len(visits)],
                    ["booking_statuses", json.dumps(dict(statuses))],
                    ["event_statuses", json.dumps(dict(event_status))],
                    ["member_fields", json.dumps(sorted(member_keys))]]
    tabs["names"] = [["event_name", "type", "category", "events", "booked", "attended", "unique_members", "first", "last"]] + [
        [n, class_type(n), json.dumps(dict(d["category"])), d["events"], d["booked"], d["attended"], len(d["members"]), d["first"], d["last"]]
        for n, d in sorted(names.items(), key=lambda kv: -kv[1]["booked"])]
    windows = {
        "all": (start, end), "2026_ytd": (date(2026, 1, 1), end),
        "since_pilates_dec5": (date(2025, 12, 5), end), "since_sculpt_oct2": (date(2026, 10, 2), end),
        "last_30": (end - timedelta(days=29), end), "prev_30": (end - timedelta(days=59), end - timedelta(days=30)),
        "last_90": (end - timedelta(days=89), end), "same_30_last_year": (end - timedelta(days=29 + 365), end - timedelta(days=365)),
        "h1_2026": (date(2026, 1, 1), date(2026, 6, 30)), "h2_2025": (date(2025, 6, 1), date(2025, 11, 30)),
        "jun_nov_2026": (date(2026, 6, 1), end),
        "last_3m": (date(2026, 9, 1), end),
    }
    hdr = ["window", "lo", "hi", "basis", "type", "unique_members", "visits", "visits_per_member", "b1", "b2_3", "b4_9", "b10plus", "pct_repeat"]
    rows = [hdr]
    for w, (lo, hi) in windows.items():
        for basis, att in (("booked", False), ("attended", True)):
            for r in window_stats(visits, lo, hi, att):
                rows.append([w, lo.isoformat(), hi.isoformat(), basis] + r)
    tabs["windows"] = rows

    first_seen = {}
    for d, t, mid, _ in sorted(visits):
        first_seen.setdefault((t, mid), d)
        first_seen.setdefault(("ALL", mid), d)
    rows = [["month", "type", "unique_members", "visits", "new_members", "returned_next_month"]]
    mlist = list(months(start, end))
    for i, (lo, hi) in enumerate(mlist):
        for t in TYPES + ["ALL"]:
            sel = [x for x in visits if lo <= x[0] <= hi and (t == "ALL" or x[1] == t)]
            mem = {x[2] for x in sel}
            new = sum(1 for m in mem if lo <= first_seen[(t, m)] <= hi)
            ret = ""
            if i + 1 < len(mlist):
                nlo, nhi = mlist[i + 1]
                nxt = {x[2] for x in visits if nlo <= x[0] <= nhi and (t == "ALL" or x[1] == t)}
                ret = len(mem & nxt)
            rows.append([lo.strftime("%Y-%m"), t, len(mem), len(sel), new, ret])
    tabs["monthly"] = rows

    rows = [["window", "combo", "members"]]
    for w in ("all", "2026_ytd", "last_30", "since_sculpt_oct2", "last_3m"):
        lo, hi = windows[w]
        per = defaultdict(set)
        for d, t, mid, _ in visits:
            if lo <= d <= hi:
                per[mid].add(t)
        for combo, n in Counter("+".join(sorted(s)) for s in per.values()).most_common():
            rows.append([w, combo, n])
        multi = sum(1 for s in per.values() if len(s) > 1)
        rows.append([w, "TWO_OR_MORE_TYPES", multi])
    tabs["cross"] = rows

    # Weekday / hour of bookings, all types, last 90 days
    rows = [["weekday", "type", "visits"]]
    lo, hi = windows["last_90"]
    c = Counter((d.strftime("%a"), t) for d, t, _, _ in visits if lo <= d <= hi)
    rows += [[k[0], k[1], n] for k, n in sorted(c.items())]
    tabs["weekday"] = rows

    # Per-member list (private sheet only): classes booked per type, 2026 and since start
    y0, q0 = date(2026, 1, 1), date(2026, 9, 1)
    per = defaultdict(lambda: Counter())
    for d, t, mid, _ in visits:
        p = per[mid]
        p["all"] += 1
        if d >= y0:
            p["y"] += 1
            p["y_" + t] += 1
        if q0 <= d <= date(2026, 11, 30):
            p["q"] += 1
            p["q_" + t] += 1
        p["last"] = max(p["last"], d.toordinal())
    rows = [["name", "classes_2026", "yoga_2026", "pilates_2026", "sound_2026", "sculpt_2026", "classes_sep_nov_2026", "classes_since_may_2025", "last_class",
             "yoga_sep_nov", "pilates_sep_nov", "sound_sep_nov", "sculpt_sep_nov"]]
    for mid, p in sorted(per.items(), key=lambda kv: (-kv[1]["y"], -kv[1]["all"])):
        rows.append([MEMBER_NAMES.get(mid, ""), p["y"], p["y_YOGA"], p["y_PILATES"], p["y_SOUND"], p["y_SCULPT"], p["q"], p["all"],
                     date.fromordinal(p["last"]).isoformat(), p["q_YOGA"], p["q_PILATES"], p["q_SOUND"], p["q_SCULPT"]])
    tabs["members"] = rows
    return tabs


def sheet_session():
    info = json.loads(os.environ["GCP_SERVICE_ACCOUNT_JSON"])
    creds = service_account.Credentials.from_service_account_info(
        info, scopes=["https://www.googleapis.com/auth/spreadsheets"])
    s = AuthorizedSession(creds)
    base = f"https://sheets.googleapis.com/v4/spreadsheets/{os.environ['OUT_SHEET_ID']}"
    meta = s.get(base, params={"fields": "sheets.properties.title"}, timeout=60)
    if meta.status_code in (403, 404):
        sys.exit("Can't open the output sheet. Share it (Editor) with the service account.")
    meta.raise_for_status()
    return s, base, meta


def write_sheet(tabs):
    s, base, meta = sheet_session()
    have = {x["properties"]["title"] for x in meta.json().get("sheets", [])}
    add = [{"addSheet": {"properties": {"title": t}}} for t in tabs if t not in have]
    if add:
        s.post(f"{base}:batchUpdate", json={"requests": add}, timeout=60).raise_for_status()
    s.post(f"{base}/values:batchClear", json={"ranges": [f"'{t}'" for t in tabs]}, timeout=60).raise_for_status()
    data = [{"range": f"'{t}'!A1", "values": rows} for t, rows in tabs.items()]
    s.post(f"{base}/values:batchUpdate", json={"valueInputOption": "RAW", "data": data}, timeout=120).raise_for_status()
    print(f"Wrote {len(tabs)} tabs.")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--start", type=date.fromisoformat, default=date(2025, 5, 1))
    p.add_argument("--end", type=date.fromisoformat)
    a = p.parse_args()
    end = a.end or datetime.now(CLUB_TZ).date() - timedelta(days=1)
    s, base, meta = sheet_session()  # fail fast, before the long ABC pull
    if "status" not in {x["properties"]["title"] for x in meta.json().get("sheets", [])}:
        s.post(f"{base}:batchUpdate", json={"requests": [{"addSheet": {"properties": {"title": "status"}}}]}, timeout=60).raise_for_status()
    s.put(f"{base}/values/'status'!A1", params={"valueInputOption": "RAW"},
          json={"values": [["running", datetime.now(timezone.utc).isoformat(), a.start.isoformat(), end.isoformat()]]}, timeout=60).raise_for_status()
    out = collect(a.start, end)
    print(f"Bookings kept: {len(out[0])}")
    write_sheet(build(*out, a.start, end))


if __name__ == "__main__":
    main()
