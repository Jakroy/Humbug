"""
fetch_observations.py — Fetches historical NWS ASOS observations for HIGH confidence markets.

For each past target date of a HIGH confidence market in the DB:
  1. Determines the ASOS station from resolution_station_id in market_contract_parse
  2. Converts the target date from local timezone to a UTC window
  3. Checks whether the station+day is already complete (see completion rules below)
  4. Fetches hourly METAR observations from NWS API for incomplete days
  5. Parses temperature (°C→°F), wind (m/s→mph), precip (mm), and quality flags
  6. Stores to observations table; persists completion state when threshold is met

Completion rules (checked in order):
  1. A row in observation_day_completions for this (station_id, target_date) → complete
  2. ≥ DISTINCT_HOURS_COMPLETE distinct UTC hours have non-MISSING obs → complete
     (reason: 'hours_complete')
  3. ≥ AGE_FALLBACK_HOURS have passed since end of the UTC window AND
     ≥ AGE_FALLBACK_MIN_OBS non-MISSING obs exist → complete
     (reason: 'age_fallback'; handles station outages so we stop retrying)

After fetching, --summary prints a table of observed daily max vs contract threshold
and the implied market outcome (YES / NO / PENDING).

NWS observations endpoint:
  https://api.weather.gov/stations/{stationId}/observations
  - Returns GeoJSON FeatureCollection of hourly METAR observations
  - Requires User-Agent header; no auth required; no stated rate limit
  - Parameters: start, end (ISO-8601 UTC), limit (default 25, max 500)

Unit conversions:
  Temperature:  wmoUnit:degC   → °F = °C × 9/5 + 32
  Wind speed:   wmoUnit:m_s-1  → mph = m/s × 2.23694
  Precip:       wmoUnit:mm     (stored as-is)

NWS QC codes on observation fields:
  V = Verified          → OK
  C = Corrected         → OK
  S = Screening         → SUSPECT
  Z = Not applicable    → not an error per se
  X = Excluded          → SUSPECT

quality_flag is driven by the temperature field (primary resolution metric):
  - MISSING  if temperature value is null
  - OK       if temp QC ∈ {V, C}
  - SUSPECT  otherwise

Usage:
    python3 fetch_observations.py
    python3 fetch_observations.py --dry-run
    python3 fetch_observations.py --station KSEA --date 2026-02-22
    python3 fetch_observations.py --days-back 30 --summary
"""

import argparse
import sqlite3
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

try:
    from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
except ImportError:  # Python < 3.9
    from backports.zoneinfo import ZoneInfo, ZoneInfoNotFoundError  # type: ignore

import requests

import db_compat

DB_DEFAULT             = "weather_pipeline.db"
NWS_OBS_URL            = "https://api.weather.gov/stations/{station_id}/observations"
USER_AGENT             = "weather-pipeline/0.1"
REQUEST_TIMEOUT        = 15
RETRY_ATTEMPTS         = 3
RETRY_DELAY_S          = 5
OBS_LIMIT              = 500    # well above 24 hourly obs per day; no pagination needed
DEFAULT_DAYS_BACK      = 7
DISTINCT_HOURS_COMPLETE = 18   # ≥18 distinct UTC hours with non-MISSING obs → complete
AGE_FALLBACK_HOURS     = 48    # hours past end_utc before age fallback activates
AGE_FALLBACK_MIN_OBS   = 6     # minimum obs for age fallback to declare complete

# Column order for observations inserts (matches store_observations)
_OBS_COLS = [
    "station_id", "observation_utc", "temp_2m_f", "temp_2m_c",
    "precip_1h_mm", "wind_speed_mph", "raw_metar", "quality_flag", "source_url",
]

# Column order for observation_day_completions inserts
_COMP_COLS = [
    "station_id", "target_date", "obs_count", "distinct_hours",
    "completed_at", "completion_reason",
]


# ---------------------------------------------------------------------------
# HTTP helpers
# ---------------------------------------------------------------------------

def _make_session() -> requests.Session:
    s = requests.Session()
    s.headers.update({"User-Agent": USER_AGENT})
    return s


def _get(session: requests.Session, url: str,
         params: dict | None = None) -> dict:
    """GET with retry + exponential backoff. Returns parsed JSON dict."""
    for attempt in range(1, RETRY_ATTEMPTS + 1):
        try:
            r = session.get(url, params=params, timeout=REQUEST_TIMEOUT)
            r.raise_for_status()
            return r.json()
        except requests.exceptions.HTTPError as exc:
            code = exc.response.status_code if exc.response is not None else 0
            if code < 500:
                raise   # 4xx is not transient; bail immediately
            print(f"  [warn] HTTP {code} attempt {attempt}/{RETRY_ATTEMPTS}: {url}",
                  file=sys.stderr)
        except requests.exceptions.RequestException as exc:
            print(f"  [warn] Request error attempt {attempt}/{RETRY_ATTEMPTS}: {exc}",
                  file=sys.stderr)
        if attempt < RETRY_ATTEMPTS:
            time.sleep(RETRY_DELAY_S * attempt)
    raise RuntimeError(f"All {RETRY_ATTEMPTS} attempts failed: {url}")


# ---------------------------------------------------------------------------
# Date / timezone helpers
# ---------------------------------------------------------------------------

def date_to_utc_range(target_date_str: str, tz_str: str) -> tuple[str, str]:
    """
    Convert a local date (YYYY-MM-DD) + IANA timezone to a UTC ISO-8601 window
    covering midnight-to-midnight in local time.

    Example:
      "2026-02-22" + "America/Chicago" (CST = UTC-6)
      → ("2026-02-22T06:00:00Z", "2026-02-23T05:59:59Z")

    Falls back to UTC if tz_str is unrecognized.
    """
    try:
        tz = ZoneInfo(tz_str)
    except (ZoneInfoNotFoundError, KeyError):
        tz = timezone.utc

    year, month, day = map(int, target_date_str.split("-"))
    start_local = datetime(year, month, day,  0,  0,  0, tzinfo=tz)
    end_local   = datetime(year, month, day, 23, 59, 59, tzinfo=tz)
    start_utc   = start_local.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    end_utc     = end_local.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return start_utc, end_utc


# ---------------------------------------------------------------------------
# DB helpers — observation counts and completion tracking
# ---------------------------------------------------------------------------

def count_distinct_hours(conn, station_id: str,
                         start_utc: str, end_utc: str) -> tuple[int, int]:
    """
    Return (obs_count, distinct_hours) for non-MISSING observations within the
    UTC window.  Uses db_compat.hour_utc_expr() for SQLite/Postgres portability.
    """
    hour_expr = db_compat.hour_utc_expr(conn, "observation_utc")
    row = conn.execute(f"""
        SELECT COUNT(*), COUNT(DISTINCT {hour_expr})
        FROM observations
        WHERE station_id = ? AND observation_utc >= ? AND observation_utc <= ?
          AND quality_flag != 'MISSING'
    """, (station_id, start_utc, end_utc)).fetchone()
    if row:
        return (row[0] or 0), (row[1] or 0)
    return 0, 0


def check_completion(conn, station_id: str, target_date: str,
                     start_utc: str, end_utc: str) -> tuple[bool, str | None]:
    """
    Check whether a station+day is considered "done" and should not be re-fetched.

    Returns (is_complete, reason_string_or_None).

    Priority:
      1. Persisted record in observation_day_completions       → complete immediately
      2. ≥ DISTINCT_HOURS_COMPLETE distinct hours with obs     → 'hours_complete'
      3. ≥ AGE_FALLBACK_HOURS since end_utc AND
         ≥ AGE_FALLBACK_MIN_OBS non-MISSING obs                → 'age_fallback'
    """
    # 1. Persisted completion record
    row = conn.execute(
        "SELECT completion_reason FROM observation_day_completions "
        "WHERE station_id = ? AND target_date = ?",
        (station_id, target_date)
    ).fetchone()
    if row:
        return True, row[0]

    # 2. Compute from raw obs
    obs_count, distinct_hours = count_distinct_hours(conn, station_id, start_utc, end_utc)

    if distinct_hours >= DISTINCT_HOURS_COMPLETE:
        return True, "hours_complete"

    # 3. Age fallback
    end_dt    = datetime.fromisoformat(end_utc.replace("Z", "+00:00"))
    age_hours = (datetime.now(timezone.utc) - end_dt).total_seconds() / 3600.0
    if age_hours >= AGE_FALLBACK_HOURS and obs_count >= AGE_FALLBACK_MIN_OBS:
        return True, "age_fallback"

    return False, None


def mark_complete(conn, station_id: str, target_date: str,
                  obs_count: int, distinct_hours: int,
                  reason: str, dry_run: bool) -> None:
    """
    Persist a completion record so future runs skip this station+day immediately.
    Uses db_compat.execute_ignore() for portability; safe to call multiple times.
    """
    if dry_run:
        return
    db_compat.execute_ignore(
        conn, "observation_day_completions", _COMP_COLS,
        (station_id, target_date, obs_count, distinct_hours,
         db_compat.now_utc(), reason)
    )
    conn.commit()


def station_exists(conn, station_id: str) -> bool:
    return conn.execute(
        "SELECT 1 FROM station_registry WHERE station_id = ?", (station_id,)
    ).fetchone() is not None


# ---------------------------------------------------------------------------
# DB helpers — pending targets
# ---------------------------------------------------------------------------

def get_pending_targets(conn, days_back: int) -> list[dict]:
    """
    Returns distinct (station_id, target_date, timezone) tuples for HIGH confidence
    markets whose target date has already passed (< yesterday UTC, conservative).

    "Past" uses UTC yesterday as the cutoff: since US cities are all UTC−5 to UTC−8,
    any date <= yesterday UTC is guaranteed to be a completed local day.
    """
    yesterday = (date.today() - timedelta(days=1)).isoformat()
    earliest  = (date.today() - timedelta(days=days_back)).isoformat()

    rows = conn.execute("""
        SELECT DISTINCT
            p.resolution_station_id AS station_id,
            p.target_date_local     AS target_date,
            p.target_timezone       AS timezone
        FROM market_contract_parse p
        JOIN markets m ON m.condition_id = p.condition_id
        WHERE p.parse_confidence = 'HIGH'
          AND p.parse_blocked = 0
          AND p.resolution_station_id IS NOT NULL
          AND p.target_date_local <= ?
          AND p.target_date_local >= ?
        ORDER BY p.resolution_station_id, p.target_date_local
    """, (yesterday, earliest)).fetchall()

    return [{"station_id": r[0], "target_date": r[1], "timezone": r[2] or "UTC"}
            for r in rows]


# ---------------------------------------------------------------------------
# NWS observation parsing
# ---------------------------------------------------------------------------

def _extract_measurement(props: dict, key: str) -> tuple[float | None, str]:
    """
    Extract (value, qc_code) from a NWS property measurement dict like:
      {"value": 10.6, "unitCode": "wmoUnit:degC", "qualityControl": "V"}
    Returns (None, "Z") if the key is absent or value is null.
    """
    field = props.get(key)
    if field is None:
        return None, "Z"
    value = field.get("value")
    qc    = str(field.get("qualityControl", "Z"))
    return (float(value) if value is not None else None), qc


def parse_observation(feature: dict) -> dict | None:
    """
    Parse one GeoJSON feature from the NWS FeatureCollection into a DB-ready dict.
    Returns None if the timestamp is missing or unparseable.

    NWS temperature is in degC; we store both °C and the derived °F value.
    Wind is in m/s; we store mph. Precip is in mm.
    """
    props = feature.get("properties", {})

    # Timestamp
    raw_ts = props.get("timestamp", "")
    try:
        obs_dt = datetime.fromisoformat(raw_ts.replace("Z", "+00:00"))
        observation_utc = obs_dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    except (ValueError, AttributeError):
        return None

    # Temperature (°C → °F)
    temp_c, temp_qc = _extract_measurement(props, "temperature")
    temp_f: float | None = round(temp_c * 9 / 5 + 32, 2) if temp_c is not None else None

    # Precipitation last hour (mm)
    precip_mm, _ = _extract_measurement(props, "precipitationLastHour")

    # Wind speed (m/s → mph)
    wind_ms, _ = _extract_measurement(props, "windSpeed")
    wind_mph: float | None = round(wind_ms * 2.23694, 2) if wind_ms is not None else None

    # Raw METAR string
    raw_metar: str | None = props.get("rawMessage")

    # Quality flag driven by temperature
    if temp_c is None:
        quality_flag = "MISSING"
    elif temp_qc in {"V", "C"}:
        quality_flag = "OK"
    else:
        quality_flag = "SUSPECT"

    return {
        "observation_utc": observation_utc,
        "temp_2m_c":       round(temp_c, 4) if temp_c is not None else None,
        "temp_2m_f":       temp_f,
        "precip_1h_mm":    round(precip_mm, 4) if precip_mm is not None else None,
        "wind_speed_mph":  wind_mph,
        "raw_metar":       raw_metar,
        "quality_flag":    quality_flag,
    }


# ---------------------------------------------------------------------------
# NWS API
# ---------------------------------------------------------------------------

def fetch_nws_observations(session: requests.Session,
                           station_id: str,
                           start_utc: str,
                           end_utc: str) -> tuple[list[dict], str]:
    """
    Fetch hourly observations for one station over a UTC range.

    Returns (list_of_parsed_obs, source_url).
    Uses limit=500 — far above 24 obs/day so no pagination is needed.
    Malformed individual observations are silently skipped.
    """
    url    = NWS_OBS_URL.format(station_id=station_id)
    params = {"start": start_utc, "end": end_utc, "limit": OBS_LIMIT}
    source = f"{url}?start={start_utc}&end={end_utc}&limit={OBS_LIMIT}"

    data     = _get(session, url, params=params)
    features = data.get("features", [])

    parsed = [obs for f in features if (obs := parse_observation(f)) is not None]
    return parsed, source


# ---------------------------------------------------------------------------
# DB writes
# ---------------------------------------------------------------------------

def store_observations(conn, station_id: str,
                       obs_list: list[dict],
                       source_url: str,
                       dry_run: bool) -> int:
    """
    Bulk-insert observations. Returns count of newly inserted rows.
    Uses db_compat.executemany_ignore() for SQLite/Postgres portability.
    In dry-run mode, returns the count of what would be inserted.
    """
    if not obs_list:
        return 0
    if dry_run:
        return len(obs_list)

    before = conn.execute(
        "SELECT COUNT(*) FROM observations WHERE station_id = ?", (station_id,)
    ).fetchone()[0]

    rows = [
        (station_id,
         obs["observation_utc"], obs["temp_2m_f"],  obs["temp_2m_c"],
         obs["precip_1h_mm"],    obs["wind_speed_mph"],
         obs["raw_metar"],       obs["quality_flag"], source_url)
        for obs in obs_list
    ]
    db_compat.executemany_ignore(conn, "observations", _OBS_COLS, rows)
    conn.commit()

    after = conn.execute(
        "SELECT COUNT(*) FROM observations WHERE station_id = ?", (station_id,)
    ).fetchone()[0]
    return after - before


# ---------------------------------------------------------------------------
# Summary / reporting
# ---------------------------------------------------------------------------

def print_obs_summary(conn) -> None:
    """
    For each past HIGH confidence market, show the observed daily max and
    implied contract outcome (YES / NO / PENDING).
    """
    markets = conn.execute("""
        SELECT DISTINCT
            p.target_city,
            p.target_date_local,
            p.target_timezone,
            p.threshold_direction,
            p.threshold_value,
            p.resolution_station_id
        FROM market_contract_parse p
        JOIN markets m ON m.condition_id = p.condition_id
        WHERE p.parse_confidence = 'HIGH'
          AND p.parse_blocked = 0
          AND p.resolution_station_id IS NOT NULL
          AND p.target_date_local < date('now')
        ORDER BY p.target_date_local DESC, p.target_city
    """).fetchall()

    if not markets:
        print("No past HIGH confidence markets found.")
        return

    print(f"\n{'─'*97}")
    print(f"{'City':<14} {'Date':<12} {'Dir':<6} {'Thresh':>7}  "
          f"{'Station':<7}  {'Obs':>4}  {'Hrs':>4}  {'DailyMax':>9}  Implied")
    print(f"{'─'*97}")

    for city, target_date, tz_str, direction, threshold, station_id in markets:
        try:
            start_utc, end_utc = date_to_utc_range(target_date, tz_str or "UTC")
        except Exception:
            start_utc = f"{target_date}T00:00:00Z"
            end_utc   = f"{target_date}T23:59:59Z"

        obs_count, distinct_hours = count_distinct_hours(
            conn, station_id, start_utc, end_utc)

        max_row = conn.execute("""
            SELECT MAX(temp_2m_f)
            FROM observations
            WHERE station_id = ? AND observation_utc >= ? AND observation_utc <= ?
              AND quality_flag != 'MISSING'
        """, (station_id, start_utc, end_utc)).fetchone()
        daily_max = max_row[0] if max_row else None

        # Completion marker
        comp_row = conn.execute(
            "SELECT completion_reason FROM observation_day_completions "
            "WHERE station_id=? AND target_date=?",
            (station_id, target_date)
        ).fetchone()
        comp_marker = f" [{comp_row[0]}]" if comp_row else ""

        if daily_max is None:
            implied = "PENDING"
        elif direction == "below":
            implied = "YES" if daily_max < threshold else "NO"
        elif direction == "above":
            implied = "YES" if daily_max > threshold else "NO"
        elif direction == "range":
            implied = "RANGE"
        else:
            implied = "?"

        max_s = f"{daily_max:.1f}°F" if daily_max is not None else "none"
        print(f"{city.title():<14} {target_date:<12} {direction:<6} {threshold:>7.1f}°F  "
              f"{station_id:<7}  {obs_count:>4}  {distinct_hours:>4}  {max_s:>9}  "
              f"{implied}{comp_marker}")


# ---------------------------------------------------------------------------
# Main fetch orchestrator
# ---------------------------------------------------------------------------

def run_fetch(conn,
              session: requests.Session,
              dry_run: bool = False,
              days_back: int = DEFAULT_DAYS_BACK,
              station_filter: str | None = None,
              date_filter: str | None = None) -> dict:
    """
    One complete fetch pass: find pending (station, date) targets, fetch and store.
    Returns a stats dict compatible with scheduler integration.

    targets  — number of (station, date) pairs examined
    fetched  — successful NWS API calls
    inserted — new observation rows written to DB
    skipped  — targets declared complete before fetch
    errors   — count of failed targets
    """
    # Build target list
    if station_filter and date_filter:
        # Manual override: single station+date — look up timezone from DB
        row = conn.execute("""
            SELECT DISTINCT target_timezone FROM market_contract_parse
            WHERE resolution_station_id = ? AND target_date_local = ?
        """, (station_filter, date_filter)).fetchone()
        tz_str  = row[0] if row else "UTC"
        targets = [{"station_id": station_filter,
                    "target_date": date_filter,
                    "timezone": tz_str or "UTC"}]
    else:
        targets = get_pending_targets(conn, days_back)
        if station_filter:
            targets = [t for t in targets if t["station_id"] == station_filter]
        if date_filter:
            targets = [t for t in targets if t["target_date"] == date_filter]

    if not targets:
        print("No pending observation targets found.")
        return {"targets": 0, "fetched": 0, "inserted": 0, "skipped": 0, "errors": 0}

    print(f"Observation targets: {len(targets)}" + (" [DRY RUN]" if dry_run else ""))

    fetched  = 0
    inserted = 0
    skipped  = 0
    errors   = []

    for t in targets:
        station_id  = t["station_id"]
        target_date = t["target_date"]
        tz_str      = t["timezone"]

        # Station must be registered (fetch_forecasts.py ensures this)
        if not station_exists(conn, station_id):
            msg = (f"  [skip] {station_id}: not in station_registry "
                   f"(run fetch_forecasts.py first)")
            print(msg, file=sys.stderr)
            errors.append(msg)
            continue

        # Compute UTC window for local date
        try:
            start_utc, end_utc = date_to_utc_range(target_date, tz_str)
        except Exception as exc:
            msg = (f"  [error] timezone conversion failed for "
                   f"{station_id} {target_date}: {exc}")
            print(msg, file=sys.stderr)
            errors.append(msg)
            continue

        # Check completion state (persisted record or computed from raw obs)
        is_complete, reason = check_completion(
            conn, station_id, target_date, start_utc, end_utc)
        if is_complete:
            print(f"  {station_id}  {target_date}  complete ({reason}) — skipping")
            skipped += 1
            continue

        print(f"  Fetching {station_id}  {target_date}  "
              f"({start_utc} → {end_utc})", end="", flush=True)

        try:
            obs_list, source_url = fetch_nws_observations(
                session, station_id, start_utc, end_utc
            )
            fetched += 1
        except Exception as exc:
            msg = f"\n  [error] NWS fetch failed for {station_id} {target_date}: {exc}"
            print(msg, file=sys.stderr)
            errors.append(msg)
            time.sleep(0.5)
            continue

        if not obs_list:
            print(f"  → 0 observations returned (too recent or station gap)")
            time.sleep(0.5)
            continue

        # Compute daily max for terminal display
        ok_temps  = [o["temp_2m_f"] for o in obs_list
                     if o["temp_2m_f"] is not None and o["quality_flag"] != "MISSING"]
        daily_max = max(ok_temps) if ok_temps else None
        max_s     = f"{daily_max:.1f}°F" if daily_max is not None else "no valid temps"

        n_new    = store_observations(conn, station_id, obs_list, source_url, dry_run)
        inserted += n_new
        print(f"  → {len(obs_list)} obs  {n_new} new  daily_max={max_s}")

        # Post-insert completion check — persist if threshold now met
        obs_count, distinct_hours = count_distinct_hours(
            conn, station_id, start_utc, end_utc)
        is_now_complete, comp_reason = check_completion(
            conn, station_id, target_date, start_utc, end_utc)
        if is_now_complete and comp_reason:
            mark_complete(conn, station_id, target_date,
                          obs_count, distinct_hours, comp_reason, dry_run)
            print(f"    → marked complete: {comp_reason} "
                  f"({distinct_hours} distinct hours, {obs_count} obs)")

        time.sleep(0.5)   # be polite to NWS

    return {
        "targets":  len(targets),
        "fetched":  fetched,
        "inserted": inserted,
        "skipped":  skipped,
        "errors":   len(errors),
    }


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--db", default=DB_DEFAULT,
                        help=f"SQLite DB path (default: {DB_DEFAULT})")
    parser.add_argument("--dry-run", action="store_true",
                        help="Fetch from NWS but do not write to DB")
    parser.add_argument("--station", default=None,
                        help="Fetch only this ASOS station ID (e.g. KSEA)")
    parser.add_argument("--date", default=None,
                        help="Fetch only this local date (YYYY-MM-DD)")
    parser.add_argument("--days-back", type=int, default=DEFAULT_DAYS_BACK,
                        help=f"Days of history to scan for missing obs "
                             f"(default: {DEFAULT_DAYS_BACK})")
    parser.add_argument("--summary", action="store_true",
                        help="Print daily-max vs threshold table after fetching")
    return parser.parse_args()


def main() -> None:
    args = _parse_args()

    if not Path(args.db).exists():
        print(f"[error] Database not found: {args.db}")
        print("Run: python3 setup_db.py && python3 load_markets.py "
              "&& python3 fetch_forecasts.py")
        sys.exit(1)

    conn = sqlite3.connect(args.db)
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA journal_mode = WAL")
    session = _make_session()

    stats = run_fetch(
        conn, session,
        dry_run        = args.dry_run,
        days_back      = args.days_back,
        station_filter = args.station,
        date_filter    = args.date,
    )

    print(f"\nDone: {stats['targets']} targets  "
          f"{stats['fetched']} fetched  "
          f"{stats['inserted']} new obs  "
          f"{stats['skipped']} skipped  "
          f"{stats['errors']} errors")

    if args.summary:
        print_obs_summary(conn)

    conn.close()


if __name__ == "__main__":
    main()
