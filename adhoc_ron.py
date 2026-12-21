"""
Ad-hoc RON (overnight location) lookup
======================================
Answers "where will these tails be tonight?" for ANY list of tails, using
the same FlightAware AeroAPI logic as psa_ron_forecast.py: a tail
overnights at the destination of its LAST arrival before 04:00 Eastern
tomorrow; a tail with no flights in the window is parked wherever its last
arrival in the previous 7 days put it. No state, nothing committed — the
result goes to the workflow step summary (and the log).

Run via .github/workflows/adhoc_ron.yml (workflow_dispatch, `tails` input,
comma/space-separated). Built 2026-12-21 for a JSX "where are these tails
tonight?" question; works for any program's N-numbers.

Env: AERO_API_KEY (GitHub secret), TAILS (the input list).
"""

import os
import re
import sys
import json
import time
from datetime import datetime, timezone, timedelta
from zoneinfo import ZoneInfo

import requests

BASE = "https://aeroapi.flightaware.com/aeroapi"
ET = ZoneInfo("America/New_York")


def arrival_dt(flight):
    for k in ("actual_in", "actual_on", "estimated_in", "estimated_on", "scheduled_in"):
        v = flight.get(k)
        if v:
            return datetime.fromisoformat(v.replace("Z", "+00:00"))
    return None


def dest_code(flight):
    d = flight.get("destination") or {}
    return d.get("code_iata") or d.get("code") or None


def fetch_flights(session, tail, start, end):
    url = f"{BASE}/flights/{tail}"
    params = {"ident_type": "registration", "start": start, "end": end}
    for _ in range(5):
        r = session.get(url, params=params, timeout=30)
        if r.status_code == 429:
            print(f"  {tail}: rate limited — sleeping 65s")
            time.sleep(65)
            continue
        if r.status_code >= 500:
            print(f"  {tail}: AeroAPI {r.status_code} — retrying in 30s")
            time.sleep(30)
            continue
        if r.status_code in (401, 403):
            raise RuntimeError(f"AeroAPI auth failure {r.status_code}: {r.text[:300]}")
        if r.status_code in (400, 404):
            return None
        r.raise_for_status()
        return r.json().get("flights", [])
    print(f"  {tail}: still rate limited after retries")
    return None


def find_last_known(session, tail, cutoff):
    start = (cutoff - timedelta(days=7)).strftime("%Y-%m-%dT%H:%M:%SZ")
    end = cutoff.strftime("%Y-%m-%dT%H:%M:%SZ")
    flights = fetch_flights(session, tail, start, end)
    if not flights:
        return None
    timestamped = []
    for f in flights:
        if f.get("cancelled") or not (f.get("actual_in") or f.get("actual_on")):
            continue
        dt, code = arrival_dt(f), dest_code(f)
        if dt and code and dt <= cutoff:
            timestamped.append((dt, code))
    if timestamped:
        dt, code = max(timestamped)
        return {"overnight": code, "last_arrival": dt}
    for f in flights:
        code = dest_code(f)
        if not f.get("cancelled") and code and "Arrived" in (f.get("status") or ""):
            return {"overnight": code, "last_arrival": None}
    return None


def main():
    key = os.environ["AERO_API_KEY"].strip()
    session = requests.Session()
    session.headers["x-apikey"] = key

    tails, seen = [], set()
    for t in re.split(r"[\s,;]+", os.environ.get("TAILS", "")):
        t = t.strip().upper()
        if t and t not in seen:
            seen.add(t)
            tails.append(t)
    if not tails:
        print("No tails given.")
        sys.exit(1)

    now = datetime.now(timezone.utc)
    now_et = datetime.now(ET)
    tonight = now_et.date() if now_et.hour >= 12 else now_et.date() - timedelta(days=1)
    start_dt = datetime.combine(tonight, datetime.min.time(), ET).replace(hour=6).astimezone(timezone.utc)
    cutoff = datetime.combine(tonight + timedelta(days=1),
                              datetime.min.time(), ET).replace(hour=4).astimezone(timezone.utc)
    start = start_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    end = cutoff.strftime("%Y-%m-%dT%H:%M:%SZ")

    print(f"Night of {tonight} — {len(tails)} tails\n")
    rows = []
    for i, tail in enumerate(tails, 1):
        flights = fetch_flights(session, tail, start, end)
        row = {"tail": tail, "overnight": None, "confidence": None, "last_arrival": None}
        candidates = []
        for f in flights or []:
            if f.get("cancelled"):
                continue
            dt, code = arrival_dt(f), dest_code(f)
            if dt and code and dt <= cutoff:
                candidates.append((dt, f, code))
        if candidates:
            dt, f, code = max(candidates, key=lambda c: c[0])
            if f.get("actual_in") or f.get("actual_on"):
                conf = "completed" if dt <= now else "in_air"
            elif f.get("actual_off"):
                conf = "in_air"
            elif dt > now:
                conf = "scheduled"
            else:
                conf = "last_known"
            row.update(overnight=code, confidence=conf, last_arrival=dt)
        else:
            time.sleep(6.5)
            lk = find_last_known(session, tail, cutoff)
            if lk:
                row.update(overnight=lk["overnight"], confidence="last_known",
                           last_arrival=lk["last_arrival"])
        rows.append(row)
        print(f"  [{i}/{len(tails)}] {tail}: {row['overnight'] or 'UNKNOWN'} "
              f"({row['confidence'] or 'no data'})")
        time.sleep(6.5)  # Personal tier ~10 queries/min

    lines = [f"## Overnight forecast — night of {tonight}", "",
             "| Tail | Overnight | Confidence | Last arrival (ET) |",
             "|---|---|---|---|"]
    for r in rows:
        la = (r["last_arrival"].astimezone(ET).strftime("%-I:%M %p")
              if isinstance(r["last_arrival"], datetime) else "—")
        lines.append(f"| {r['tail']} | {r['overnight'] or '**UNKNOWN**'} "
                     f"| {r['confidence'] or '—'} | {la} |")
    summary = "\n".join(lines) + "\n"
    print("\n" + summary)
    sp = os.environ.get("GITHUB_STEP_SUMMARY")
    if sp:
        with open(sp, "a") as f:
            f.write(summary)
    # machine-readable line for callers that parse the log
    print("RESULT_JSON: " + json.dumps(
        [{**r, "last_arrival": r["last_arrival"].strftime("%Y-%m-%dT%H:%M:%SZ")
          if isinstance(r["last_arrival"], datetime) else None} for r in rows]))


if __name__ == "__main__":
    main()
