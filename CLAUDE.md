# envoy-compliance-tracker

**Owner:** Samuel Kosco — Data Analyst, Foxtrot Aviation Services  
**Repo:** `Foxtrot-Aviation-Services/envoy-compliance-tracker` (private)  
**Hosted at:** `foxtrot-aviation-services.github.io/envoy-compliance-tracker/` (legacy `sam-kosco.github.io/envoy-compliance-tracker/` mirrored — see Org migration)

This repo hosts five separate aircraft detailing compliance dashboards for Foxtrot Aviation Services. All share the same GitHub repository, GitHub Secrets, and Microsoft Entra app registration.


## Org migration (2026-08-19)

Canonical repo: **Foxtrot-Aviation-Services/envoy-compliance-tracker** (private; the Pages
site is public at `foxtrot-aviation-services.github.io/envoy-compliance-tracker/`). The old
`sam-kosco.github.io/envoy-compliance-tracker/` URL stays live via a same-named mirror repo
on Sam's personal account, force-synced by this repo's "Mirror to legacy
URL" workflow (deploy key in `MIRROR_DEPLOY_KEY`). The mirror has Actions
DISABLED — never push to it or run anything there. Retire the legacy URL
(delete the mirror repo + mirror.yml) once the Foxtrot Platform rollout
replaces old links.

> The ONE live tail-management PA flow is "Add/Remove Tails" (2026-09-16):
> HTTP trigger {Program, Tail Number, Action[, Plane Type]}, Switch per
> program, add -> roster row Status=Active (JSX also writes Plane Type),
> remove -> PatchItem Status=Disabled. Every manage workflow POSTs it via
> the ROSTER_FLOW_URL repo secret (async 202 — failures show only in the PA
> run history). All predecessor flows are retired and their repo secrets
> were DELETED 2026-09-17 (ENVOY_ROSTER_ADD_URL / ENVOY_ROSTER_REMOVE_URL /
> PA_TAIL_WEBHOOK_URL / PSA_TAILS_RESPONSE_SET_ID): the four 2026-06-era
> dashboard bridge flows and the two 2026-09-10 Envoy roster flows are dead
> weight in Power Automate — delete them there whenever convenient.
---

## Programs

| Program | Client | Dashboard URL | File |
|---------|--------|---------------|------|
| Envoy | Envoy Air | `/` (index.html) | `index.html` |
| PSA | PSA Airlines | `/psa.html` | `psa.html` |
| Republic (ex-Mesa) | Republic Airways | `/mesa.html` | `mesa.html` |
| GoJet | GoJet Airlines | `/gojet.html` | `gojet.html` |
| Crosswinds | Crosswinds Flight School | `/crosswinds.html` | `crosswinds.html` |
| JetBlue | JetBlue Airways | `/jetblue.html` | `jetblue.html` |

> **Republic bought Mesa** (display rename 2026-10-19/11-02): every
> user-visible label says Republic (page brand, work-order title and
> filename, platform fleet, SC set "Republic Tails", closeout widget
> "Republic Aircrafts Serviced"), while KEYS AND FILES KEEP THE MESA
> NAME — mesa.html, mesa_data.json, manage_mesa_fleet.yml, the "mesa"
> program key, /t/mesa, the Mesa Debriefs workbook + its PA flows, the
> Mesa Debrief JotForm, and the work-order QR key WO_Mesa (closeout
> check maps both MESA and REPUBLIC headers to the Mesa fleet).

> **Tabs:** Envoy, PSA, Mesa, and GoJet each have a **Fleet Tracker** tab and a **Work Order** tab (see "Work Order tab" below). The old page Admin tabs are gone (platform-managed since 2026-09-08). Under
the platform embed a hash like `#work&embed=1` hides the tab bar and the
shell's tabs drive `switchTab` via hashchange. The tab bar sits between the orange band and `<main>`; `<main>` is a plain block and each `#tab-fleet` / `#tab-work` is the 66.66vw grid container (this is why content must live inside a tab page, not directly in `<main>`).

---

## Repository Structure

```
envoy-compliance-tracker/
├── index.html                    # Envoy compliance dashboard (incl. Work Order tab)
├── psa.html                      # PSA compliance dashboard (incl. Work Order tab)
├── mesa.html                     # Mesa compliance dashboard (incl. Work Order tab)
├── gojet.html                    # GoJet compliance dashboard (incl. Work Order tab)
├── crosswinds.html               # Crosswinds compliance dashboard
├── jetblue.html                  # JetBlue APU wash priority dashboard (no compliance windows)
├── data.json                     # Envoy compliance data (auto-generated)
├── psa_data.json                 # PSA compliance data (auto-generated)
├── mesa_data.json                # Mesa compliance data (auto-generated)
├── gojet_data.json               # GoJet compliance data (auto-generated)
├── crosswinds_data.json          # Crosswinds compliance data (auto-generated)
├── jetblue_data.json             # JetBlue APU wash data (auto-generated)
├── fleet_action_result.json      # Last result from manage_fleet.yml (auto-generated)
├── envoy_fleet_action_result.json# Last result from manage_envoy_fleet.yml (auto-generated)
├── envoy_generate_data.py        # Envoy data relay script
├── psa_generate_data.py          # PSA data relay script
├── psa_daily_report.py           # PSA daily emailed Excel report (9 AM Eastern)
├── mesa_generate_data.py         # Mesa data relay script
├── gojet_generate_data.py        # GoJet data relay script
├── crosswinds_generate_data.py   # Crosswinds data relay script
├── jetblue_generate_data.py      # JetBlue APU wash data relay script
└── .github/
    └── workflows/
        ├── data_refresh.yml          # Envoy hourly cron
        ├── psa_data_refresh.yml      # PSA hourly cron
        ├── psa_daily_report.yml      # PSA daily 9 AM Eastern email report
        ├── mesa_data_refresh.yml     # Mesa hourly cron
        ├── gojet_data_refresh.yml    # GoJet hourly cron
        ├── crosswinds_refresh.yml    # Crosswinds — triggered by Power Automate webhook
        ├── jetblue_data_refresh.yml  # JetBlue hourly (dispatcher :57)
        ├── manage_fleet.yml          # PSA tail add/remove — platform-dispatched
        └── manage_envoy_fleet.yml    # Envoy tail add/remove — platform-dispatched
```

---

## How Each Program Works

### Envoy, PSA, Mesa & GoJet
1. Field techs submit JotForm debriefs after each service
2. Power Automate appends submissions to Excel workbooks on SharePoint
3. GitHub Actions runs hourly (`data_refresh.yml` / `psa_data_refresh.yml` / `mesa_data_refresh.yml` / `gojet_data_refresh.yml`)
4. Python script downloads Excel from SharePoint via Microsoft Graph API
5. Script calculates compliance windows and writes `data.json` / `psa_data.json` / `mesa_data.json` / `gojet_data.json`
6. GitHub commits the JSON; GitHub Pages serves the updated dashboard

**SharePoint source files:**
- Envoy: `Power Flows/Debriefs/Envoy Debriefs.xlsx`
- PSA: `Power Flows/Debriefs/PSA Debriefs.xlsx`
- Mesa: `Power Flows/Debriefs/Mesa Debriefs.xlsx`
- GoJet: `Power Flows/Debriefs/GoJet Debriefs.xlsx`

### Crosswinds
1. Field techs complete SafetyCulture audits on mobile
2. Power Automate runs hourly, calls SafetyCulture API for 5 templates (last 7 days)
3. Power Automate handles all Excel writes (Add row / Update row) to `Power Flows/Debriefs/Crosswinds Debriefs.xlsx` — **the Python script never writes to Excel**
4. Power Automate fires `crosswinds_refresh.yml` via GitHub workflow dispatch with a JSON payload of the latest inspections
5. Python script downloads the Excel (read-only), merges it with the incoming payload in memory, calculates rolling 7-day compliance, and writes `crosswinds_data.json`
6. GitHub commits the JSON; GitHub Pages serves the updated dashboard

**SafetyCulture templates:**
| Template ID | Location |
|-------------|----------|
| `template_dcafd01fb49346fba12374215a9e9994` | KFNT |
| `template_c9e29c9d56864b7c8384d18c5c8236bf` | KLAN |
| `template_d48bc6efb7e94758a481ab1f13fbd290` | KOZW |
| `template_7bedfe6abbe04aa595b0a6eac9444da2` | KPTK |
| `template_2eea69a0a73a443ba374bd942db74c00` | KYIP |

**Crosswinds compliance rule:** Each tail must be cleaned **at least twice in a rolling 7-day window**.
- 2+ cleans → Compliant
- 1 clean → Due for Second Clean
- 0 cleans → Noncompliant

**Excel table name:** `Crosswind_Debriefs` (no S)  
**Excel columns:** Date | Name | Location | Tail | Audit ID | Template ID | Report Link

### JetBlue (`jetblue.html`, added 2026-12-16)
**NO compliance windows** (Sam): no "overdue"/"due soon" — just a PRIORITY
list, ranked by time since the last **completed APU wash** (never-washed
tails rank above everything). Source: `Power Flows/Debriefs/APU Wash.xlsx` —
Sheet1 is the tail roster (columns found by header: `Reg #`, `MSN`; its
hand-kept Priority / LAST DATE SERVICED / LOCATION columns are stale and
deliberately ignored), Sheet2 is the debriefs (headers carry stray spaces,
e.g. `Location ` — found by stripped header). Service cells are numeric:
**1 = completed, 0 = not performed, 0.5 = scheduled & CANCELLED** — 0.5 is
billing information only: shown in the service history as a "Cancelled"
chip, never counted for ranking or last-done dates. Tracked in history:
APU Wash, Landing Gear Bay Wash, Partial Belly Wash (JSON keys `APU` /
`LG` / `BELLY`), with location per visit. Locations: MCO, JFK, FLL.
`jetblue_generate_data.py` (supports `JETBLUE_LOCAL_XLSX=<path>` for local
runs) → `jetblue_data.json`, refreshed hourly by `jetblue_data_refresh.yml`
(dispatcher :57, Monitoring/schedules.json). Topline "APU Washes
Completed" / "Scheduled & Cancelled" stats are **monthly averages over a
6-month lookback** (Sam, 2026-12-16), computed client-side from the
debrief list. The page is a platform fleet (single Fleet Tracker tab,
like Crosswinds) and its public client URL is the platform proxy
**`/t/jetblue`** — JetBlue is deliberately NOT in mirror.yml's
workflow_run list (the legacy sam-kosco mirror is not its public URL).
**No Work Order tab and no tail management workflow yet** (Sam,
2026-12-16 — add tails by editing Sheet1's `Reg #` column; an admin
story comes later).

---

## Compliance Logic (Envoy, PSA & Mesa)

Each tracked service has a cycle length. The compliance window is:

```
Window = Cycle Length - Days Since Last Service
```

- **Positive** = days remaining
- **Negative** = days overdue
- **"No Service"** = never performed on this tail

| Status | Condition |
|--------|-----------|
| Noncompliant | Any tracked job window < 0 OR "No Service" |
| Due Soon | No jobs noncompliant AND at least one job window ≤ 7 days |
| Compliant | All tracked job windows > 7 days |

### Envoy Tracked Services
| Code | Service | Cycle |
|------|---------|-------|
| ED1 | Exterior Detail #1 | 30 days |
| ED2 | Exterior Detail #2 | 60 days |
| IHC | Interior Heavy Clean | Info only |

### PSA Tracked Services
| Code | Service | Cycle |
|------|---------|-------|
| CC | Cockpit Clean | 30 days |
| DSC | Deep Seat Clean | 30 days |
| CE | Carpet Extraction | 30 days |
| ED1 | Exterior Detail #1 | 30 days |
| ED2 | Exterior Detail #2 | 30 days |
| Lav | Lav Tank Pressure Wash | 90 days |
| IC/EC/ED3/ED4 | Various | Info only |

### Mesa Tracked Services
Cycles come from the **Service WIndow** sheet in `Mesa Debriefs.xlsx` (read dynamically by the script — edit the sheet to change a window).

| Code | Service | Cycle |
|------|---------|-------|
| IHC | Interior Heavy Clean | 45 days |
| ED | Exterior Detail | 30 days |
| DSC | Deep Seat Clean | 30 days |
| FD | Detailed Flight Deck Clean | 30 days |
| CE | Carpet Extraction | 30 days |
| RON/EC/ESS | RON Clean / Exterior Clean / Disinfection | Info only |
| FCD | Fleet Campaign Decal | **Ignored** (not shown) |

**Mesa specifics:** the Debriefs sheet gained a **Location column 2026-11-02** (inserted at column C, ahead of IAD/Republic joining IAH — historical rows backfilled IAH), which briefly broke the fixed-position parse; `mesa_generate_data.py` now locates every column BY HEADER and defaults a blank location to IAH. The dashboard shows last-location and carries a view-only "Service History by Location" card (PSA pattern). Service cells are recorded as `Yes. <number>`; the trailing number is not used for compliance (the sheet also carries Job Revenue / Aircraft Type columns the tracker ignores). Tail roster comes from the **Tails** sheet (column A). Tail add/remove is platform-managed (`manage_mesa_fleet.yml`).

### GoJet Tracked Services
GoJet uses the same Input-sheet + Tails-roster shape as Mesa, but **has a Location column** (so last-location is shown, like Envoy/PSA). Cycles are fixed at 60 days (no Service Window sheet). Tail numbers are bare (`501`, `534`, …).

| Code | Service | Cycle |
|------|---------|-------|
| ED1 | Exterior Detail #1 | 60 days |
| ED2 | Exterior Detail #2 | 60 days |
| CE | Carpet Extraction | 60 days |
| IHC / RON | Interior Heavy Clean / RON Clean | Info only |

**GoJet specifics:** Debriefs live on the **Input** sheet (cols `Date, Name, Location, Tail Number, IHC, RON, ED1, ED2, CE, Sub ID`); service cells are `Yes. <model>` (same `flag()` logic as Mesa). Tail roster is the **Tails** sheet (column A). No Admin tab — onboard new tails by adding them to the Tails sheet. The relay script supports `GOJET_LOCAL_XLSX=<path>` to read a local workbook instead of SharePoint (used to seed the initial committed `gojet_data.json`).

---

## GitHub Secrets

All three compliance programs share these three secrets:

| Secret | Description |
|--------|-------------|
| `TENANT_ID` | `ede0c57f-549f-4a90-9f8c-7ea130346f95` — Microsoft Entra tenant |
| `CLIENT_ID` | `58191600-ab56-4141-bff6-806805fcbff4` — Foxtrot Report Automation app |
| `CLIENT_SECRET` | App secret — **expires every 24 months**, set a renewal reminder |

The `manage_fleet.yml` workflow additionally requires:

| Secret | Description |
|--------|-------------|
| `SAFETYCULTURE_KEY` | SafetyCulture API token |
| `JOTFORM_KEY` | JotForm API key (Full Access, Enterprise tenant) — API host is `https://foxtrotaviation.jotform.com/API` |


The SharePoint Drive ID used by the compliance refresh scripts:  
`b!_bzXaIx86kOufgJN3ih-BaDIDthKYuxJkJtLi1Bm5irGjCEnK-VHSpBRRm3_SDKU`

---

## Workflows

### `data_refresh.yml` — Envoy
- **Trigger:** Hourly cron + manual dispatch
- **Script:** `envoy_generate_data.py`
- **Output:** commits `data.json`

### `psa_data_refresh.yml` — PSA
- **Trigger:** Hourly cron + manual dispatch
- **Script:** `psa_generate_data.py`
- **Output:** commits `psa_data.json`

### `psa_daily_report.yml` — PSA daily email report
- **Trigger:** Daily cron at 13:00 AND 14:00 UTC + manual dispatch. Both crons fire; `psa_daily_report.py` only sends on the run where it is 9 AM in America/New_York, giving a 9 AM Eastern send year-round across DST.
- **Script:** `psa_daily_report.py` (runs `psa_generate_data.py` first for fresh data — no compliance logic is duplicated)
- **What it does:** Builds `PSA-FoxTrot Compliance MM-DD-YYYY.xlsx` (styled after the Tail List sheet of PSA Debriefs — date cells colored green/yellow/red by per-service compliance window, Last Service colored by overall tail status) and emails it from `foxtrot.automation@foxtrotaviation.com` to the `EMAIL_LIST` at the top of the script. Nothing is committed.
- **Testing:** manual dispatch accepts a comma-separated `recipients` input that overrides `EMAIL_LIST`; `DRY_RUN=1` builds the workbook without emailing.

### `mesa_data_refresh.yml` — Mesa
- **Trigger:** Hourly cron + manual dispatch
- **Script:** `mesa_generate_data.py`
- **Output:** commits `mesa_data.json`

### `gojet_data_refresh.yml` — GoJet
- **Trigger:** Hourly cron + manual dispatch
- **Script:** `gojet_generate_data.py`
- **Output:** commits `gojet_data.json`

### `jetblue_data_refresh.yml` — JetBlue
- **Trigger:** `workflow_dispatch` only — the platform dispatcher fires it hourly at :57 (Monitoring/schedules.json)
- **Script:** `jetblue_generate_data.py` (skips the run when `check_source_modified.py` sees no new save of APU Wash.xlsx)
- **Output:** commits `jetblue_data.json`

### `crosswinds_refresh.yml` — Crosswinds
- **Trigger:** `workflow_dispatch` only (called by Power Automate via GitHub API)
- **Input:** `payload` — JSON array of inspections from Power Automate
- **Script:** `crosswinds_generate_data.py`
- **Output:** commits `crosswinds_data.json`

> **Note:** Every commit to main triggers `pages-build-deployment` automatically. This is expected — GitHub Pages rebuilds on every push.

---

## Work Order tab (Envoy, PSA, Mesa, GoJet)

A client-side tab that lets location staff build a nightly priority work order. No backend — it runs entirely off the already-loaded `DATA.planes` and `window._allTails`, and renders a PDF with **jsPDF** (loaded from cdnjs in `<head>`).

**Flow:** a multi-select search box (chips, styled like the main lookup bar) → **Generate Work Order** → a PDF auto-downloads as `<Program>_Work_Order_<YYYY-MM-DD>.pdf`.

**PDF contents & ordering** (`woGenerate()` in each dashboard's inline script):
- Header (program + "Nightly Work Order" + date), then the full list of tails on shift.
- **NONCOMPLIANT — PRIORITY**, then **DUE SOON**, then **COMPLIANT** ("No additional services required").
- Each noncompliant/due-soon tail lists its overdue **and** due-soon services (red = overdue/never-serviced, amber = due soon), most-overdue service first.
- **Severity ranking:** a tail's score = **total days over compliance summed across all services** (so two services 15d overdue outranks one service 20d overdue). **Any tail with a `"No Service"` service ranks above all tails whose overdue is only numeric** (decision by program owner). Due-soon tails are ordered by soonest service.

The logic is generic over each file's `TRACKED` / `JOB_NAMES` / `CYCLES` constants; the only per-file difference is `const WO_PROGRAM`. To change the feature, edit the `// ===== WORK ORDER =====` block (identical across the four files).

---

## Envoy tail management (`manage_envoy_fleet.yml`)

> **Admin moved to the Foxtrot Platform** (2026-09-08): the dashboards'
> password-gated Admin tabs and their Power Automate bridge flows are
> RETIRED — the public pages now carry only Fleet Tracker / Work Order.
> The platform (Fleets → <fleet> → Admin, Fleet Admins) dispatches these
> workflows server-side via `engine/fleet.py` and polls the committed
> result JSON. **The SharePoint Tail List row is written by Power Automate
> again** (2026-09-10): two "When an HTTP request is received" flows — Add
> (appends the row, Status=Active) and Remove (sets Status=Disabled) — are
> called by this workflow, body `{"tail": "<N-number>"}`. Their SAS-signed
> URLs live in the `ENVOY_ROSTER_ADD_URL` / `ENVOY_ROSTER_REMOVE_URL` repo
> secrets (the Graph workbook API stays WAC-blocked app-only on this tenant,
> which is why the write goes through PA). If a URL secret is unset the step
> is `skipped`, not failed, and the row falls back to a manual edit.

`manage_envoy_fleet.yml` **add_tail and remove_tail are symmetric** (2026-09-10):
both hit the SAME EIGHT JotForm targets, the SafetyCulture "Envoy Tails" response
set, and the SharePoint Tail List (via the PA flow above). add inserts in numeric
order (deduped, `NOT LISTED` / `:Please Select` placeholders preserved) and remove
deletes the option; each target no-ops when already in the desired state:

| Result key | Target | Form / question |
|---|---|---|
| `envoy_debrief` | Envoy Debrief tail dropdown | `222916997891173` Q53 (pipe options) |
| `dfw_debrief` | DFW Debrief tail dropdown | `222277068943160` Q51 (pipe options) |
| `closeout` | Commercial Closeout 2.0 "Envoy Fleet" | `222916060752150` Q45 (widget `fields`, "Tail Number" line) |
| `cmh` | CMH Closeout | `261664495134058` Q6 (widget) |
| `xna` | XNA Closeout | `261954357644972` Q6 (widget) |
| `sgf` | SGF Closeout | `261954499086979` Q6 (widget) |
| `lit` | LIT Closeout | `261955038475971` Q6 (widget) |
| `dfw_closeout` | DFW Closeout | `261755203398967` Q6 (widget) |
| `safetyculture` | SafetyCulture "Envoy Tails" global response set | `responseset_00749b53e9c34c618ee08f3e3e29f014` (GET+PUT, shares `SAFETYCULTURE_KEY`) |

The SafetyCulture PUT sends only labels; SafetyCulture preserves response IDs by
label-match, so reordering never invalidates template bindings or historical
inspection answers (same guarantee `manage_fleet.yml` relies on for PSA Tails).
plus `sharepoint` (the PA Tail List write). Results are committed to
`envoy_fleet_action_result.json`; the platform polls it and renders the
per-target table, and both actions dispatch `data_refresh.yml`.

`remove_tail` now fully reverses `add_tail` (Sam, 2026-09-10 — this replaced the
old "keep the dropdowns for historical debriefs, disable the row by hand" design):
it deletes the option from all eight JotForm lists and the SafetyCulture set, and
the Remove PA flow sets the Tail List Status (**column F**) to `Disabled`.
Removing an option is safe for history — JotForm submissions store the chosen
value as text and SafetyCulture keeps inspection answers on the inspection, so
past records keep their tail; only future selectability goes away.
`envoy_generate_data.py` also excludes `Disabled` tails and dedupes.

> **New location-based closeout forms with a tail dropdown for a tracked
> program MUST be registered here** (Sam, 2026-09-17): add the form/question
> to the program's manage config (envoy: `manage_envoy_fleet.yml` TARGETS;
> psa: `manage_psa_fleet.py`; mesa/gojet/jsx: `manage_fleet_lists.py`
> PROGRAMS) AND to `tail_reconcile.py` PROGRAMS, then run the reconcile
> with `apply=true` to seed it. The full checklist lives in the Commercial
> Closeout Processes CLAUDE.md ("To add the next location-specific
> closeout").

## Added-date baseline (new tails start compliant)

Each roster sheet may carry an **"Added"** column (found by HEADER, position
free): the day the tail joined the fleet, stamped by the "Add/Remove Tails"
PA flow's Add actions. Every relay script (`*_generate_data.py` here + the
JSX repo's) floors ALL last-service dates at that day, so a new tail starts
as if every job were completed on its add date — full windows, Compliant —
instead of "No Service"/Noncompliant (Sam, 2026-09-28). Blank cell or no
column = old behavior (pre-feature rows). The cell may be a real date, ISO
string, or Excel serial. The reconcile/manage machinery ignores the column.

## Tail-list reconcile (`tail_reconcile.yml`)

Utility (workflow_dispatch, inputs `program` = envoy | psa | mesa | gojet |
jsx, `apply`): audits every tail list the program's manage workflow maintains
AND the program's SafetyCulture set against its Debriefs roster sheet
(non-Disabled rows, fetched fresh via Graph). `apply=false` reports per-list
missing/extra/order/duplicates in the step summary; `apply=true` rewrites
only out-of-sync lists to exactly the roster in numeric order, preserving
NOT LISTED / ":Please Select" placeholders (script: `tail_reconcile.py`,
per-program config in its `PROGRAMS` dict — roster sheet/status column/tail
shape + lists; extend there for new lists). First runs 2026-09-16: DFW
Closeout was 6 short + 1 dup (pre-seed) — fixed; SC "JSX Tails" was 6 short
with 2 stale extras — fixed; SC "MESA Tails" existed but was EMPTY — seeded
with all 60; everything else in sync.

## Mesa / GoJet / JSX tail management (`manage_<program>_fleet.yml`)

Platform-dispatched like Envoy/PSA (engine/fleet.py; inputs action + tail,
JSX add also `plane_type` — REQUIRED, one of EMB 145 / EMB 135 / ATR), all
three run the shared `manage_fleet_lists.py` (per-program config at the top
— keep it in step with `tail_reconcile.py`). The SharePoint roster row is
written by the consolidated "Add/Remove Tails" PA flow (see Org migration
note; JSX Location on Sheet2 is still a hand edit — the flow doesn't know
it). add/remove are symmetric; NOT LISTED / ":Please Select" placeholders
preserved; results committed to `<program>_fleet_action_result.json`.
**PSA remove is FULLY symmetric** (2026-09-17, Sam — replacing the old
keep-the-dropdowns design): manage_fleet.yml runs the committed
`manage_psa_fleet.py`, which strips the tail from both JotForm lists and
the SC set and sends the roster Status=Disabled, exactly like the others.

| Program | Targets | Notes |
|---|---|---|
| mesa | Mesa Debrief `220187674891163` Q47 (pipe options), Commercial Closeout `222916060752150` Q298 "Republic Aircrafts Serviced" widget ("Tail Number" line) + SC "Republic Tails" | dropdowns added 2026-09-16; display names Republic since the buyout (keys/files stay mesa) |
| gojet | GoJet Debrief `250554449184058` Q21 (pipe options), Commercial Closeout `222916060752150` Q281 GoJet widget ("Tail Number" line) + SC "GoJet Tails" | tails are BARE ship numbers (`501`) — separate validation everywhere |
| jsx | JSX Debrief `260637830358058` Q19 (pipe options), JSX Closeout `262036208159051` Q7 widget ("Tail Number" line) + SC "JSX Tails" | no refresh dispatch (the JSX tracker lives in its own repo; it reads Sheet2 hourly anyway) |

## PSA Tail List Status column

The SharePoint Tail List (Table3 in `PSA Debriefs.xlsx`, sheet `Tail List`) has a
**Status** column (I). `psa_generate_data.py` excludes tails whose Status is
`Disabled` and dedupes duplicate rows; any other status (Active, blank) is
included, so a forgotten status on a new row doesn't silently drop a tail.

> **Note:** the Microsoft Graph *workbook* API (row-level Excel edits) fails on
> this tenant with app-only auth ("Could not obtain a WAC access token"), so ALL
> Excel row writes must go through Power Automate's Excel connector — this is why
> both the add and remove paths do their SharePoint writes in PA, not in a
> workflow.

## PSA remove semantics (`manage_fleet.yml` remove_tail)

`remove_tail` (platform-dispatched) touches no lists — SafetyCulture/JotForm
dropdown entries are intentionally left in place (historical debriefs still
reference them). It records the action to `fleet_action_result.json` and
dispatches `psa_data_refresh.yml` via the runner's GITHUB_TOKEN. Dropping the
tail from the tracker = setting Status `Disabled` on the Tail List sheet BY
HAND (the PA Update-a-row flow is retired); re-activating = setting it back
to `Active`.

## PSA tail management (`manage_fleet.yml`)

Dispatched from the platform (see the Envoy section's note — same
architecture, program `psa` in `engine/fleet.py`). `add_tail` updates
SafetyCulture "PSA Tails" (`PUT /response_sets`), the PSA Debrief dropdown
(`213263365115146` Q53, pipe options), and the Commercial Closeout 2.0
"PSA Fleet" list (`222916060752150` Q27 — configurable-list widget: the
`fields` property's `Dropdown:dropdown:` line), committing per-target
statuses to `fleet_action_result.json`. Add the SharePoint Tail List row by
hand.

**Tails are inserted in numerical order.** The workflow sorts by the numeric portion after `N` (so `N205JK` lands between `N204NN` and `N206IR`, not after `N1999`). JotForm preserves `Not Listed` as the final option by removing it before the sort and re-appending it after (the Commercial Closeout Q27 dropdown does the same with its `NOT LISTED` option, and dedupes any repeated options while rewriting). SafetyCulture's `PUT /response_sets/{id}` preserves response IDs by label-match, so reordering does not invalidate existing template bindings or historical inspection answers.

### Result file format

`fleet_action_result.json` (committed by `manage_fleet.yml` after each run):

```json
{
  "tail": "N205JK",
  "action": "add_tail",
  "timestamp": "2026-06-04T15:30:00+00:00",
  "safetyculture": {"status": "ok|noop|error", "message": "..."},
  "jotform":       {"status": "ok|noop|error", "message": "..."},
  "closeout":      {"status": "ok|noop|error", "message": "..."}
}
```

The platform polls this file after a dispatch and renders the per-target
table once the `timestamp` passes the dispatch time.

---

## Troubleshooting

### Dashboard shows stale or sample data
The JSON file is missing or the last workflow run failed. Go to **Actions** → select the relevant workflow → **Run workflow** manually. For Crosswinds, use an empty payload `[]` — the script will still read SharePoint and recalculate.

### GitHub Actions fails with 401 Unauthorized
`CLIENT_SECRET` has expired. Renew in Microsoft Entra → App registrations → Foxtrot Report Automation → Certificates & secrets. Update the `CLIENT_SECRET` GitHub Secret in this repo and `sam-kosco/jsx-compliance-tracker`.

### GitHub Actions fails with 404 (file download)
The Excel workbook was moved or renamed on SharePoint. Update `FILE_PATH` in the relevant Python script and commit.

### GitHub Actions fails with 423 Locked (Crosswinds only — legacy)
The Excel file was open in Excel Online or desktop Excel when an older version of the script tried to upload. Current version is read-only so this should not occur. If it does, close the file and re-run.

### Crosswinds Excel table broken after a run
The script no longer writes to Excel — Power Automate handles all writes using native Add row / Update row actions. If the table is still being corrupted, the issue is in the Power Automate flow, not the Python script.

---

## Maintenance

| Task | When | Action |
|------|------|--------|
| Renew CLIENT_SECRET | Every 24 months | Entra → App registrations → Foxtrot Report Automation → new secret → update GitHub Secret |
| Add tail to Envoy fleet | As needed | Foxtrot Platform → Fleets → Envoy → Admin (Fleet Admins) — updates both debrief forms, all five closeout lists, SC set, and the Tail List row |
| Remove tail from Envoy fleet | As needed | Envoy Admin tab → Remove Tail (sets Status=Disabled on the Tail List, column F) |
| Add tail to Mesa fleet | As needed | Foxtrot Platform → Fleets → Mesa → Admin — updates debrief + closeout dropdowns, SC set, and the roster row |
| Add tail to GoJet fleet | As needed | Foxtrot Platform → Fleets → GoJet → Admin — updates debrief dropdown, SC set, and the roster row (bare ship number) |
| Add tail to PSA fleet | As needed | Foxtrot Platform → Fleets → PSA → Admin (Fleet Admins) — updates SafetyCulture, both JotForm lists, and the Tail List row |
| Remove tail from PSA fleet | As needed | Foxtrot Platform → Fleets → PSA → Admin — strips all lists + sets Status=Disabled (fully reverses add) |
| Re-activate a disabled PSA tail | As needed | Set Status back to Active on the Tail List sheet (do NOT re-add via Admin tab — see "Remove Tail") |
| Add tail to Crosswinds fleet | As needed | Add to the Crosswinds Tail Numbers global response set in SafetyCulture AND the `TAILS` list in `crosswinds_generate_data.py` |
| Add tail to JetBlue fleet | As needed | Add the Reg # (+ MSN) to Sheet1 of `APU Wash.xlsx` — no admin workflow yet |
| Pause a refresh | As needed | Comment out the `cron:` line in the relevant workflow YAML |
| Change PSA daily report recipients | As needed | Edit `EMAIL_LIST` at the top of `psa_daily_report.py` |
| Excel file moved on SharePoint | If relocated | Update `FILE_PATH` constant in the relevant Python script |

---

## Key Contacts

| Role | Name | Contact |
|------|------|---------|
| System owner / Data Analyst | Samuel Kosco | samuel.kosco@foxtrotaviation.com |
| Automation sender account | Foxtrot Automation | foxtrot.automation@foxtrotaviation.com |
