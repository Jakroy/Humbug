"""
Fetches Open-Meteo weather forecasts for all HIGH confidence markets in the DB.

For each market:
  1. Resolves city → lat/lon from hardcoded ASOS station coordinates
  2. Calls NWS points API once per station to get grid info (cached in station_registry)
  3. Calls Open-Meteo GFS forecast API for the target date
  4. Writes to: forecast_locations, forecast_runs, forecast_values

Idempotent — safe to re-run. Duplicate runs are skipped (UNIQUE constraint).
Model run time is inferred conservatively from the fetch timestamp.

Usage:
    python3 fetch_forecasts.py
    python3 fetch_forecasts.py --db weather_pipeline.db --dry-run
"""

import argparse
import hashlib
import json
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

DB_DEFAULT       = "weather_pipeline.db"
OPEN_METEO_URL   = "https://api.open-meteo.com/v1/forecast"
NWS_POINTS_URL   = "https://api.weather.gov/points/{lat},{lon}"
USER_AGENT       = "weather-pipeline/0.1"
REQUEST_TIMEOUT  = 15
RETRY_ATTEMPTS   = 3
RETRY_DELAY_S    = 5

# ---------------------------------------------------------------------------
# City → (latitude, longitude, ASOS station ID)
# Coordinates are for the primary airport ASOS station, not city centroid.
# Source: NOAA station list. Confirm against contract resolution source.
# ---------------------------------------------------------------------------

CITY_COORDS: dict[str, tuple[float, float, str]] = {
    "seattle":       (47.4439,  -122.3145, "KSEA"),
    "new york":      (40.6413,   -73.7781, "KJFK"),
    "dallas":        (32.8998,   -97.0403, "KDFW"),
    "atlanta":       (33.6407,   -84.4277, "KATL"),
    "miami":         (25.7959,   -80.2870, "KMIA"),
    "chicago":       (41.9742,   -87.9073, "KORD"),
    "los angeles":   (33.9425,  -118.4081, "KLAX"),
    "phoenix":       (33.4373,  -112.0078, "KPHX"),
    "houston":       (29.9844,   -95.3414, "KIAH"),
    "boston":        (42.3601,   -71.0100, "KBOS"),
    "denver":        (39.8561,  -104.6737, "KDEN"),
    "las vegas":     (36.0840,  -115.1537, "KLAS"),
    "minneapolis":   (44.8820,   -93.2218, "KMSP"),
    "portland":      (45.5898,  -122.5951, "KPDX"),
    "san francisco": (37.6213,  -122.3790, "KSFO"),
    "san diego":     (32.7336,  -117.1897, "KSAN"),
    "detroit":       (42.2124,   -83.3534, "KDTW"),
    "philadelphia":  (39.8721,   -75.2411, "KPHL"),
    "charlotte":     (35.2140,   -80.9431, "KCLT"),
    "nashville":     (36.1245,   -86.6782, "KBNA"),
    "washington":    (38.8521,   -77.0377, "KDCA"),
    "new orleans":   (29.9934,   -90.2580, "KMSY"),
    "kansas city":   (39.2976,   -94.7139, "KMCI"),
    "salt lake city":(40.7884,  -111.9779, "KSLC"),
    "albuquerque":   (35.0402,  -106.6090, "KABQ"),
    "anchorage":     (61.1743,  -149.9966, "PANC"),
    "honolulu":      (21.3187,  -157.9224, "PHNL"),
    "memphis":       (35.0425,   -89.9792, "KMEM"),
    "st. louis":     (38.7487,   -90.3700, "KSTL"),
    "indianapolis":  (39.7173,   -86.2944, "KIND"),
    "columbus":      (39.9980,   -82.8919, "KCMH"),
    "pittsburgh":    (40.4915,   -80.2329, "KPIT"),
    "buffalo":       (42.9405,   -78.7322, "KBUF"),
    "raleigh":       (35.8801,   -78.7880, "KRDU"),
    "omaha":         (41.3032,   -95.8942, "KOMA"),
}


# ---------------------------------------------------------------------------
# HTTP helpers
# ---------------------------------------------------------------------------

def _make_session() -> requests.Session:
    s = requests.Session()
    s.headers.update({"User-Agent": USER_AGENT})
    return s


def _get(session: requests.Session, url: str, params: dict | None = None) -> dict:
    """GET with retry. Raises RuntimeError after all attempts fail."""
    for attempt in range(1, RETRY_ATTEMPTS + 1):
        try:
            r = session.get(url, params=params, timeout=REQUEST_TIMEOUT)
            r.raise_for_status()
            return r.json(), r.text
        except requests.exceptions.HTTPError as exc:
            if exc.response is not None and exc.response.status_code < 500:
                raise
            print(f"  [warn] HTTP {exc.response.status_code} attempt {attempt}/{RETRY_ATTEMPTS}: {url}",
                  file=sys.stderr)
        except requests.exceptions.RequestException as exc:
            print(f"  [warn] Request error attempt {attempt}/{RETRY_ATTEMPTS}: {exc}",
                  file=sys.stderr)
        if attempt < RETRY_ATTEMPTS:
            time.sleep(RETRY_DELAY_S)
    raise RuntimeError(f"All {RETRY_ATTEMPTS} attempts failed: {url}")


# ---------------------------------------------------------------------------
# Model run time inference
# ---------------------------------------------------------------------------

def infer_gfs_model_run_utc(fetch_utc: datetime) -> str:
    """
    GFS runs at 00Z, 06Z, 12Z, 18Z with ~3-4h processing lag.
    Conservative estimate: which run was available at fetch time?
    Returns ISO-8601 UTC string.

    Example: fetch at 20:00Z → 18Z run available at ~21:30Z (not yet)
             → 12Z run available at ~15:30Z (yes) → return 12Z
    """
    LAG_HOURS = 4  # conservative processing lag
    # Walk backwards from (fetch_time - lag) to find last 6h mark
    candidate = fetch_utc - timedelta(hours=LAG_HOURS)
    run_hour = (candidate.hour // 6) * 6
    run_utc = candidate.replace(hour=run_hour, minute=0, second=0, microsecond=0)
    return run_utc.strftime("%Y-%m-%dT%H:%M:%SZ")


# ---------------------------------------------------------------------------
# NWS points API
# ---------------------------------------------------------------------------

def fetch_nws_grid_info(lat: float, lon: float, session: requests.Session) -> dict | None:
    """
    Calls NWS points API for given lat/lon.
    Returns dict with gridId, gridX, gridY, timeZone, forecastHourly, or None on failure.
    """
    url = f"https://api.weather.gov/points/{lat},{lon}"
    try:
        data, _ = _get(session, url)
        props = data.get("properties", {})
        return {
            "nws_office":       props.get("gridId"),
            "nws_grid_x":       props.get("gridX"),
            "nws_grid_y":       props.get("gridY"),
            "nws_timezone":     props.get("timeZone"),
            "forecast_hourly_url": props.get("forecastHourly"),
            "source_url":       url,
        }
    except Exception as exc:
        print(f"  [warn] NWS points API failed for ({lat},{lon}): {exc}", file=sys.stderr)
        return None


# ---------------------------------------------------------------------------
# DB helpers
# ---------------------------------------------------------------------------

def get_ready_markets(conn: sqlite3.Connection) -> list[dict]:
    """
    Returns all markets with HIGH confidence parse, not blocked.
    One row per unique (condition_id, target_city, target_date_local).
    """
    rows = conn.execute("""
        SELECT DISTINCT
            m.condition_id,
            m.question_raw,
            m.end_date_utc,
            p.target_city,
            p.target_metric,
            p.threshold_value,
            p.threshold_direction,
            p.target_date_local,
            p.target_timezone,
            p.resolution_station_id
        FROM market_contract_parse p
        JOIN markets m ON m.condition_id = p.condition_id
        WHERE p.parse_confidence = 'HIGH'
          AND p.parse_blocked = 0
          AND m.active = 1
        ORDER BY p.target_city, p.target_date_local
    """).fetchall()

    cols = [
        "condition_id", "question_raw", "end_date_utc",
        "target_city", "target_metric", "threshold_value", "threshold_direction",
        "target_date_local", "target_timezone", "resolution_station_id",
    ]
    return [dict(zip(cols, row)) for row in rows]


def ensure_station(conn: sqlite3.Connection, station_id: str, lat: float, lon: float,
                   nws_info: dict | None, dry_run: bool) -> None:
    """Insert station into station_registry if not already present."""
    existing = conn.execute(
        "SELECT id FROM station_registry WHERE station_id = ?", (station_id,)
    ).fetchone()
    if existing:
        return

    source_url = (nws_info or {}).get("source_url", f"hardcoded/{station_id}")
    if not dry_run:
        conn.execute("""
            INSERT OR IGNORE INTO station_registry
                (station_id, latitude, longitude, network, nws_office,
                 nws_grid_x, nws_grid_y, source_url)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            station_id,
            lat,
            lon,
            "ASOS",
            (nws_info or {}).get("nws_office"),
            (nws_info or {}).get("nws_grid_x"),
            (nws_info or {}).get("nws_grid_y"),
            source_url,
        ))
        conn.commit()
        print(f"    Registered station: {station_id}")


def get_or_create_forecast_location(conn: sqlite3.Connection, lat: float, lon: float,
                                    label: str, station_id: str,
                                    dry_run: bool) -> int | None:
    """
    Returns forecast_location_id for this lat/lon.
    Creates a new row if not present. Returns None in dry-run mode.
    """
    # Round to 4dp to match UNIQUE constraint tolerance
    lat_r = round(lat, 4)
    lon_r = round(lon, 4)

    existing = conn.execute(
        "SELECT id FROM forecast_locations WHERE latitude = ? AND longitude = ?",
        (lat_r, lon_r)
    ).fetchone()
    if existing:
        return existing[0]

    if dry_run:
        return None

    conn.execute("""
        INSERT OR IGNORE INTO forecast_locations
            (latitude, longitude, label, nearest_station_id)
        VALUES (?, ?, ?, ?)
    """, (lat_r, lon_r, label, station_id))
    conn.commit()

    row = conn.execute(
        "SELECT id FROM forecast_locations WHERE latitude = ? AND longitude = ?",
        (lat_r, lon_r)
    ).fetchone()
    return row[0] if row else None


def insert_forecast_run(conn: sqlite3.Connection, location_id: int, model_name: str,
                        model_run_utc: str, raw_hash: str, source_url: str,
                        dry_run: bool) -> tuple[int | None, bool]:
    """
    Inserts a forecast run row. Returns (run_id, is_new).
    If the run already exists, returns (existing_id, False) — skip value insertion.
    """
    existing = conn.execute("""
        SELECT id FROM forecast_runs
        WHERE forecast_location_id = ? AND model_name = ? AND model_run_utc = ?
    """, (location_id, model_name, model_run_utc)).fetchone()

    if existing:
        return existing[0], False

    if dry_run:
        return None, True

    conn.execute("""
        INSERT INTO forecast_runs
            (forecast_location_id, model_name, model_run_utc, is_ensemble,
             raw_response_hash, source_url)
        VALUES (?, ?, ?, 0, ?, ?)
    """, (location_id, model_name, model_run_utc, raw_hash, source_url))
    conn.commit()

    row = conn.execute("""
        SELECT id FROM forecast_runs
        WHERE forecast_location_id = ? AND model_name = ? AND model_run_utc = ?
    """, (location_id, model_name, model_run_utc)).fetchone()
    return (row[0] if row else None), True


def insert_forecast_values(conn: sqlite3.Connection, run_id: int,
                           data: dict, target_date: str, dry_run: bool) -> int:
    """
    Inserts hourly temperature rows + daily summary rows for target_date.
    Returns number of rows inserted.
    """
    rows_to_insert = []

    # Hourly rows
    hourly_times = data.get("hourly", {}).get("time", [])
    hourly_temps = data.get("hourly", {}).get("temperature_2m", [])
    for t, temp in zip(hourly_times, hourly_temps):
        # Normalize: "2026-02-24T03:00" → "2026-02-24T03:00:00Z"
        valid_utc = t if t.endswith("Z") else t + ":00Z"
        rows_to_insert.append((run_id, valid_utc, "temp_2m_f", temp, None, None, None))

    # Daily summary rows
    daily_times = data.get("daily", {}).get("time", [])
    daily_max   = data.get("daily", {}).get("temperature_2m_max", [])
    daily_min   = data.get("daily", {}).get("temperature_2m_min", [])
    for d, hi, lo in zip(daily_times, daily_max, daily_min):
        if d == target_date:
            # Use noon UTC as the representative timestamp for a daily value
            rows_to_insert.append((run_id, f"{d}T12:00:00Z", "temp_daily_high_f", hi, None, None, None))
            rows_to_insert.append((run_id, f"{d}T12:00:00Z", "temp_daily_low_f",  lo, None, None, None))

    if dry_run:
        return len(rows_to_insert)

    conn.executemany("""
        INSERT INTO forecast_values
            (forecast_run_id, valid_utc, variable, value, p10, p50, p90)
        VALUES (?, ?, ?, ?, ?, ?, ?)
    """, rows_to_insert)
    conn.commit()
    return len(rows_to_insert)


# ---------------------------------------------------------------------------
# Open-Meteo fetch
# ---------------------------------------------------------------------------

def fetch_open_meteo(lat: float, lon: float, target_date: str,
                     session: requests.Session) -> tuple[dict, str, str]:
    """
    Fetches GFS forecast for lat/lon on target_date (YYYY-MM-DD).
    Returns (parsed_json, raw_text, source_url).
    """
    params = {
        "latitude":         lat,
        "longitude":        lon,
        "daily":            "temperature_2m_max,temperature_2m_min",
        "hourly":           "temperature_2m",
        "temperature_unit": "fahrenheit",
        "timezone":         "UTC",
        "start_date":       target_date,
        "end_date":         target_date,
        "models":           "gfs_seamless",
    }
    # Build a reproducible source URL
    param_str = "&".join(f"{k}={v}" for k, v in sorted(params.items()))
    source_url = f"{OPEN_METEO_URL}?{param_str}"

    data, raw_text = _get(session, OPEN_METEO_URL, params)
    return data, raw_text, source_url


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--db",      default=DB_DEFAULT, help=f"SQLite DB (default: {DB_DEFAULT})")
    parser.add_argument("--dry-run", action="store_true", help="Fetch data but do not write to DB")
    return parser.parse_args()


def main() -> None:
    args = parse_args()

    if not Path(args.db).exists():
        print(f"[error] Database not found: {args.db}")
        print("Run: python3 setup_db.py")
        sys.exit(1)

    conn = sqlite3.connect(args.db)
    conn.execute("PRAGMA foreign_keys = ON")

    markets = get_ready_markets(conn)
    if not markets:
        print("No HIGH confidence markets found in DB.")
        print("Run: python3 load_markets.py")
        conn.close()
        return

    # Deduplicate by (city, date) — multiple markets per city resolve to the same forecast
    unique_targets: dict[tuple[str, str], dict] = {}
    for m in markets:
        key = (m["target_city"], m["target_date_local"])
        if key not in unique_targets:
            unique_targets[key] = m

    print(f"Found {len(markets)} HIGH confidence markets across "
          f"{len(unique_targets)} unique (city, date) combinations.")
    if args.dry_run:
        print("[dry-run mode] No data will be written.\n")

    session   = _make_session()
    fetch_utc = datetime.now(timezone.utc)
    fetched_at = fetch_utc.strftime("%Y-%m-%dT%H:%M:%SZ")

    total_values = 0
    total_runs   = 0
    skipped_runs = 0
    errors       = []

    for (city, target_date), market in unique_targets.items():
        print(f"\n{'─' * 60}")
        print(f"City: {city.title()}  |  Date: {target_date}")

        # Resolve coordinates
        coords = CITY_COORDS.get(city)
        if coords is None:
            msg = f"  [skip] No coordinates for city: {city!r}"
            print(msg)
            errors.append(msg)
            continue

        lat, lon, station_id = coords
        print(f"  Station: {station_id}  ({lat}, {lon})")

        # Ensure station is registered (NWS grid info, cached)
        existing_station = conn.execute(
            "SELECT nws_office FROM station_registry WHERE station_id = ?", (station_id,)
        ).fetchone()

        if existing_station is None:
            print(f"  Fetching NWS grid info for {station_id} ...", end=" ", flush=True)
            nws_info = fetch_nws_grid_info(lat, lon, session)
            if nws_info:
                print(f"grid={nws_info['nws_office']}/{nws_info['nws_grid_x']},{nws_info['nws_grid_y']}")
            else:
                print("failed (non-blocking)")
                nws_info = None
            ensure_station(conn, station_id, lat, lon, nws_info, args.dry_run)
            time.sleep(0.3)  # be polite to NWS API
        else:
            print(f"  Station {station_id} already registered (office={existing_station[0]})")

        # Get or create forecast location
        location_id = get_or_create_forecast_location(
            conn, lat, lon,
            label=f"open-meteo-gfs-for-{station_id}",
            station_id=station_id,
            dry_run=args.dry_run,
        )

        # Infer GFS model run time
        model_run_utc = infer_gfs_model_run_utc(fetch_utc)
        print(f"  Inferred GFS model run: {model_run_utc} (conservative estimate)")

        # Fetch Open-Meteo forecast
        print(f"  Fetching Open-Meteo GFS forecast for {target_date} ...", end=" ", flush=True)
        try:
            om_data, raw_text, source_url = fetch_open_meteo(lat, lon, target_date, session)
        except Exception as exc:
            msg = f"  [error] Open-Meteo fetch failed for {city}: {exc}"
            print(f"\n{msg}")
            errors.append(msg)
            continue

        daily_max = om_data.get("daily", {}).get("temperature_2m_max", [None])[0]
        daily_min = om_data.get("daily", {}).get("temperature_2m_min", [None])[0]
        print(f"OK  (high={daily_max}°F  low={daily_min}°F)")

        # Hash raw response for reproducibility
        raw_hash = hashlib.sha256(raw_text.encode()).hexdigest()

        # Insert forecast run
        if not args.dry_run and location_id is not None:
            run_id, is_new = insert_forecast_run(
                conn, location_id, "gfs_seamless", model_run_utc, raw_hash, source_url,
                dry_run=False,
            )
        else:
            run_id, is_new = None, True  # dry-run: treat as new

        if not is_new:
            print(f"  Run already stored (model_run_utc={model_run_utc}) — skipped.")
            skipped_runs += 1
            continue

        # Insert forecast values
        n_values = insert_forecast_values(
            conn, run_id, om_data, target_date, dry_run=args.dry_run
        )
        print(f"  Stored: {n_values} rows "
              f"(24 hourly + 2 daily summary)  run_id={run_id or 'dry-run'}")

        total_runs   += 1
        total_values += n_values

        time.sleep(0.2)  # be polite to Open-Meteo

    # ---------------------------------------------------------------------------
    # Summary
    # ---------------------------------------------------------------------------
    print(f"\n{'=' * 60}")
    print(f"Fetch complete: {fetched_at}")
    print(f"  Forecast runs written: {total_runs}")
    print(f"  Forecast runs skipped (already stored): {skipped_runs}")
    print(f"  Forecast values written: {total_values}")
    if errors:
        print(f"  Errors ({len(errors)}):")
        for e in errors:
            print(f"    {e}")

    if not args.dry_run and total_runs > 0:
        # Quick sanity check — show what's in the DB
        print(f"\nDB check — forecast_runs by city:")
        rows = conn.execute("""
            SELECT fl.label, fr.model_name, fr.model_run_utc, COUNT(fv.id) as value_count
            FROM forecast_runs fr
            JOIN forecast_locations fl ON fl.id = fr.forecast_location_id
            LEFT JOIN forecast_values fv ON fv.forecast_run_id = fr.id
            GROUP BY fr.id
            ORDER BY fr.model_run_utc DESC
        """).fetchall()
        for label, model, run_utc, count in rows:
            print(f"  {label:<40} {model:<15} run={run_utc}  {count} values")

    conn.close()


if __name__ == "__main__":
    main()
