"""
JetBlue APU Wash Data Relay
===========================
Reads "APU Wash.xlsx" from SharePoint and writes jetblue_data.json for the
GitHub Pages dashboard (jetblue.html).

This tracker has NO compliance windows (Sam, 2026-12-16): there is no
"overdue" / "due soon" — just a PRIORITY ordering: which tail has gone the
longest without a completed APU wash. Tails never APU-washed rank above
everything else (matching the hand-kept Priority column on Sheet1, which
this script supersedes).

Workbook shape:
  Sheet1 — tail roster. Columns found BY HEADER: "Reg #" (tail) and "MSN".
           The Priority / LAST DATE SERVICED / LOCATION columns are stale
           hand-kept values and are deliberately ignored (Sam, 2026-12-16).
  Sheet2 — debriefs. Columns found BY HEADER (headers carry stray spaces —
           e.g. "Location "): Name, Date, Location, Tail Number,
           Aircraft Type, APU Wash, Landing Gear Bay Wash,
           Partial Belly Wash.

Service cell coding (Sam, 2026-12-16):
  1   = service completed
  0   = not performed
  0.5 = scheduled and CANCELLED — billing information only; it does NOT
        count as a wash for priority ranking or last-done dates, but it is
        shown in the dashboard's service history.

Local generation / testing:
  Set JETBLUE_LOCAL_XLSX=<path> to read a local workbook instead of
  SharePoint (skips Graph auth). Used to seed the initial committed
  jetblue_data.json.

Credentials (GitHub Secrets — same as the other trackers):
  TENANT_ID, CLIENT_ID, CLIENT_SECRET
"""

import os, json, sys
from datetime import datetime, timezone, date

DRIVE_ID  = "b!_bzXaIx86kOufgJN3ih-BaDIDthKYuxJkJtLi1Bm5irGjCEnK-VHSpBRRm3_SDKU"
FILE_PATH = "Power Flows/Debriefs/APU Wash.xlsx"

SERVICES = ["APU", "LG", "BELLY"]   # data keys used in the JSON


def get_token():
    import requests
    print("Acquiring Graph API token...")
    resp = requests.post(
        f"https://login.microsoftonline.com/{os.environ['TENANT_ID']}/oauth2/v2.0/token",
        data={"grant_type": "client_credentials", "client_id": os.environ["CLIENT_ID"],
              "client_secret": os.environ["CLIENT_SECRET"], "scope": "https://graph.microsoft.com/.default"}
    )
    resp.raise_for_status()
    print("  Token acquired.")
    return resp.json()["access_token"]


def download_excel(token):
    import requests
    print(f"Downloading: {FILE_PATH}")
    encoded = FILE_PATH.replace(" ", "%20")
    resp = requests.get(
        f"https://graph.microsoft.com/v1.0/drives/{DRIVE_ID}/root:/{encoded}:/content",
        headers={"Authorization": f"Bearer {token}"}
    )
    resp.raise_for_status()
    path = "/tmp/apu_wash.xlsx"
    with open(path, "wb") as f:
        f.write(resp.content)
    print(f"  Downloaded {len(resp.content):,} bytes")
    return path


def svc(v):
    """Normalize a service cell to 1 (done), 0.5 (cancelled) or 0."""
    try:
        f = float(v)
    except (TypeError, ValueError):
        return 0
    if f >= 1:
        return 1
    if f == 0.5:
        return 0.5
    return 0


def parse_date(v):
    if v is None: return None
    if isinstance(v, datetime): return v.date()
    if isinstance(v, date): return v
    try:
        return datetime.fromisoformat(str(v).strip()[:10]).date()
    except ValueError:
        return None


def fmt(d): return d.isoformat() if d else None


def hdr_index(header_row, *names):
    """Index of the first header matching any of names (case/space-insensitive)."""
    norm = [str(c or "").strip().lower() for c in header_row]
    for n in names:
        if n in norm:
            return norm.index(n)
    return None


def parse_workbook(path):
    import openpyxl
    wb = openpyxl.load_workbook(path, read_only=True, data_only=True)

    # ── Roster: Sheet1, by header ────────────────────────
    rows = list(wb["Sheet1"].iter_rows(values_only=True))
    ti  = hdr_index(rows[0], "reg #", "reg#", "tail number", "tail")
    mi  = hdr_index(rows[0], "msn")
    if ti is None:
        raise RuntimeError("Sheet1: no 'Reg #' header found")
    tails, msn, seen = [], {}, set()
    for r in rows[1:]:
        if not r or len(r) <= ti or r[ti] is None:
            continue
        t = str(r[ti]).strip().upper()
        if not t or t in seen:
            continue
        seen.add(t)
        tails.append(t)
        if mi is not None and len(r) > mi and r[mi] is not None:
            msn[t] = str(r[mi]).strip()
    print(f"  Roster: {len(tails)} tails")

    # ── Debriefs: Sheet2, by header ──────────────────────
    rows = list(wb["Sheet2"].iter_rows(values_only=True))
    h = rows[0]
    ix = {
        "name":  hdr_index(h, "name"),
        "date":  hdr_index(h, "date"),
        "loc":   hdr_index(h, "location"),
        "tail":  hdr_index(h, "tail number", "tail"),
        "type":  hdr_index(h, "aircraft type"),
        "apu":   hdr_index(h, "apu wash"),
        "lg":    hdr_index(h, "landing gear bay wash"),
        "belly": hdr_index(h, "partial belly wash"),
    }
    missing = [k for k, v in ix.items() if v is None]
    if missing:
        raise RuntimeError(f"Sheet2: missing headers: {missing}")

    def cell(r, k):
        i = ix[k]
        return r[i] if len(r) > i else None

    debriefs = []
    for r in rows[1:]:
        if not r or cell(r, "tail") is None:
            continue
        d = parse_date(cell(r, "date"))
        if d is None:
            continue
        debriefs.append({
            "tail": str(cell(r, "tail")).strip().upper(),
            "date": d,
            "name": str(cell(r, "name") or "").strip(),
            "location": str(cell(r, "loc") or "").strip().upper(),
            "type": str(cell(r, "type") or "").strip(),
            "APU":   svc(cell(r, "apu")),
            "LG":    svc(cell(r, "lg")),
            "BELLY": svc(cell(r, "belly")),
        })
    print(f"  Debriefs: {len(debriefs)} rows")
    wb.close()
    return tails, msn, debriefs


def build_planes(tails, msn, debriefs):
    today = date.today()
    by_tail = {}
    for d in debriefs:
        by_tail.setdefault(d["tail"], []).append(d)

    planes = []
    for tail in tails:
        recs = sorted(by_tail.get(tail, []), key=lambda r: r["date"], reverse=True)
        last = {j: None for j in SERVICES}
        counts = {j: 0 for j in SERVICES}
        for r in recs:
            for j in SERVICES:
                if r[j] == 1:
                    counts[j] += 1
                    if last[j] is None or r["date"] > last[j]:
                        last[j] = r["date"]
        planes.append({
            "tail": tail,
            "msn": msn.get(tail),
            "type": recs[0]["type"] if recs and recs[0]["type"] else None,
            "lastAPU":   fmt(last["APU"]),
            "lastLG":    fmt(last["LG"]),
            "lastBELLY": fmt(last["BELLY"]),
            "daysSinceAPU": (today - last["APU"]).days if last["APU"] else None,
            "apuCount": counts["APU"],
            "lastService":  fmt(recs[0]["date"]) if recs else None,
            "lastLocation": recs[0]["location"] if recs and recs[0]["location"] else None,
            "lastTech":     recs[0]["name"] if recs else None,
        })

    # Priority: never-APU-washed first (by tail for determinism), then
    # oldest completed APU wash first.
    planes.sort(key=lambda p: (p["lastAPU"] is not None, p["lastAPU"] or p["tail"]))
    for i, p in enumerate(planes, 1):
        p["rank"] = i

    print(f"  Built priority list for {len(planes)} planes")
    return planes


def format_debriefs(debriefs):
    out = [{
        "tail": d["tail"], "date": fmt(d["date"]), "name": d["name"],
        "location": d["location"], "type": d["type"],
        "APU": d["APU"], "LG": d["LG"], "BELLY": d["BELLY"],
    } for d in debriefs]
    out.sort(key=lambda r: r["date"], reverse=True)
    return out


if __name__ == "__main__":
    try:
        import openpyxl  # noqa: F401
    except ImportError:
        print("ERROR: pip install openpyxl requests")
        sys.exit(1)

    print("=== JetBlue APU Wash Data Relay ===")
    print(f"Run time: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}\n")

    local = os.environ.get("JETBLUE_LOCAL_XLSX")
    if local:
        print(f"Using local workbook: {local}")
        xlsx_path = local
    else:
        token     = get_token()
        xlsx_path = download_excel(token)

    print("\nParsing workbook...")
    tails, msn, debriefs = parse_workbook(xlsx_path)

    print("\nBuilding priority list...")
    planes       = build_planes(tails, msn, debriefs)
    debriefs_out = format_debriefs(debriefs)

    output = {"generated": datetime.now(timezone.utc).isoformat(),
              "planes": planes, "debriefs": debriefs_out}

    with open("jetblue_data.json", "w") as f:
        json.dump(output, f, indent=2, default=str)

    never = sum(1 for p in planes if p["lastAPU"] is None)
    done  = sum(1 for d in debriefs if d["APU"] == 1)
    cxl   = sum(1 for d in debriefs if d["APU"] == 0.5)
    print(f"\n  Written: jetblue_data.json")
    print(f"  Tails: {len(planes)}  |  Never APU washed: {never}  |  APU washes: {done}  |  Cancelled: {cxl}")
    print("\n=== Done ===")
