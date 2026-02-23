"""
Reads a Polymarket events JSON file (from fetch_polymarket_events.py),
filters to currently-open weather markets, attempts contract parsing,
and loads results into the SQLite database.

A market passes the filter if:
  - market_active = True AND market_closed = False
  - end_date_iso is in the future (relative to now)
  - condition_id and question_raw are both present

Contract parsing extracts city, metric, threshold, and date from
question_raw using regex. Resolution station ID is extracted from the
contract's resolution_source_url (e.g. Wunderground URL last path
segment) — never from a hardcoded seed list. A missing station
downgrades HIGH → LOW confidence. Per-field parse failures are logged
to parse_failures for any missing critical field.

Duplicate parse records are detected via SHA-256 hash of key fields;
if the hash matches the latest stored parse, the insert is skipped.

Usage:
    python3 load_markets.py
    python3 load_markets.py --json events_20260223T185849.json --db weather_pipeline.db
    python3 load_markets.py --dry-run     # print results, don't write to DB
"""

import argparse
import glob
import hashlib
import json
import re
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

DB_DEFAULT   = "weather_pipeline.db"
SOURCE_LABEL = "load_markets.py/events_json"
PARSE_METHOD = "regex_v2"

# ---------------------------------------------------------------------------
# Known US cities used in Polymarket weather contracts → IANA timezone
# Extend this list as new markets appear.
# ---------------------------------------------------------------------------

CITY_TIMEZONE = {
    "phoenix":       "America/Phoenix",
    "las vegas":     "America/Los_Angeles",
    "los angeles":   "America/Los_Angeles",
    "seattle":       "America/Los_Angeles",
    "portland":      "America/Los_Angeles",
    "san francisco": "America/Los_Angeles",
    "san diego":     "America/Los_Angeles",
    "denver":        "America/Denver",
    "salt lake city":"America/Denver",
    "albuquerque":   "America/Denver",
    "chicago":       "America/Chicago",
    "dallas":        "America/Chicago",
    "houston":       "America/Chicago",
    "minneapolis":   "America/Chicago",
    "new orleans":   "America/Chicago",
    "kansas city":   "America/Chicago",
    "st. louis":     "America/Chicago",
    "omaha":         "America/Chicago",
    "new york":      "America/New_York",
    "miami":         "America/New_York",
    "atlanta":       "America/New_York",
    "boston":        "America/New_York",
    "philadelphia":  "America/New_York",
    "washington":    "America/New_York",
    "charlotte":     "America/New_York",
    "detroit":       "America/New_York",
    "nashville":     "America/New_York",
    "raleigh":       "America/New_York",
    "memphis":       "America/New_York",
    "indianapolis":  "America/New_York",
    "columbus":      "America/New_York",
    "pittsburgh":    "America/New_York",
    "buffalo":       "America/New_York",
    "anchorage":     "America/Anchorage",
    "honolulu":      "Pacific/Honolulu",
}

# ---------------------------------------------------------------------------
# Contract parser
# ---------------------------------------------------------------------------

# Temperature-related keywords → metric name (ordered most-specific first)
METRIC_PATTERNS = [
    (r'\bhighest\s+temp',               'daily_high_temp_f'),   # "highest temperature"
    (r'\blowest\s+temp',                'daily_low_temp_f'),    # "lowest temperature"
    (r'\bhigh\s+temp',                  'daily_high_temp_f'),
    (r'\blow\s+temp',                   'daily_low_temp_f'),
    (r'\bmax(imum)?\s+temp',            'daily_high_temp_f'),
    (r'\bmin(imum)?\s+temp',            'daily_low_temp_f'),
    (r'\btemperature.*\bexceed',        'daily_high_temp_f'),
    (r'\btemperature.*\babove',         'daily_high_temp_f'),
    (r'\breach\s+\d+\s*°?[Ff]',        'daily_high_temp_f'),
    (r'\bsnow',                         'snowfall_in'),
    (r'\bprecip',                       'precip_in'),
    (r'\brain',                         'precip_in'),
    (r'\btemperature\b',                'daily_temp_f_ambiguous'),  # LOW confidence
]

AMBIGUOUS_METRICS = {'feels like', 'heat index', 'wind chill', 'dew point', 'humidity'}

# Direction keywords
ABOVE_WORDS = r'\b(above|exceed|exceed(s|ed)?|over|more than|at least|greater than|or higher|or above)\b'
BELOW_WORDS = r'\b(below|under|less than|at most|no more than|or below|or under)\b'

MONTH_MAP = {
    'january': 1, 'february': 2, 'march': 3, 'april': 4,
    'may': 5, 'june': 6, 'july': 7, 'august': 8,
    'september': 9, 'october': 10, 'november': 11, 'december': 12,
    'jan': 1, 'feb': 2, 'mar': 3, 'apr': 4,
    'jun': 6, 'jul': 7, 'aug': 8,
    'sep': 9, 'oct': 10, 'nov': 11, 'dec': 12,
}

# Critical fields checked when logging parse failures.
# Each entry is (parsed_dict_key, column_name_for_parse_failures).
_CRITICAL_FIELDS = [
    ('target_city',           'target_city'),
    ('target_metric',         'target_metric'),
    ('threshold_value',       'threshold_value'),
    ('threshold_direction',   'threshold_direction'),
    ('target_date_local',     'target_date_local'),
    ('target_timezone',       'target_timezone'),
    ('resolution_station_id', 'resolution_station_id'),
]


def _extract_city(question: str) -> tuple[str | None, str | None]:
    """
    Returns (city_lower, timezone) or (None, None).
    Searches question text for known city names (longest match first).

    Station ID is NOT derived here — use _extract_station_from_url()
    with the contract's resolution_source_url instead.
    """
    q = question.lower()
    for city in sorted(CITY_TIMEZONE.keys(), key=len, reverse=True):
        if city in q:
            return city, CITY_TIMEZONE[city]
    return None, None


def _extract_station_from_url(url: str | None) -> str | None:
    """
    Extract an ICAO/ASOS station ID from a resolution source URL.

    Primary: last path segment (Wunderground pattern):
      .../history/daily/us/wa/seattle/KSEA  →  'KSEA'
      .../history/daily/ar/bsas/SAEZ        →  'SAEZ'

    Fallback: ?stid= or ?station= query parameter.

    Returns uppercase station string (3–4 alpha chars) or None.
    """
    if not url:
        return None
    try:
        path = urlparse(url).path.rstrip('/')
        last_seg = (path.rsplit('/', 1)[-1] if '/' in path else path).upper()
        if re.match(r'^[A-Z]{3,4}$', last_seg):
            return last_seg
    except Exception:
        pass
    m = re.search(r'[?&](?:stid|station(?:_id)?)=([A-Za-z]{3,4})(?:[&]|$)', url, re.I)
    return m.group(1).upper() if m else None


def _extract_metric(question: str) -> tuple[str | None, str]:
    """
    Returns (metric, confidence). confidence is 'HIGH', 'LOW', or 'UNKNOWN'.
    """
    q = question.lower()
    for phrase in AMBIGUOUS_METRICS:
        if phrase in q:
            return None, 'UNKNOWN'

    for pattern, metric in METRIC_PATTERNS:
        if re.search(pattern, q):
            confidence = 'LOW' if 'ambiguous' in metric else 'HIGH'
            return metric, confidence

    return None, 'UNKNOWN'


def _extract_threshold(question: str) -> tuple[float | None, str | None]:
    """
    Returns (threshold_value, direction) or (None, None).

    Handles:
      - "69°F or below"    → (69.0, 'below')
      - "40°F or higher"   → (40.0, 'above')
      - "above 110°F"      → (110.0, 'above')
      - "between 30-31°F"  → (30.5, 'range') — LOW confidence
    """
    q = question.lower()

    # "between X-Y°F" range pattern — return midpoint, mark as range
    range_m = re.search(
        r'\bbetween\s+(\d+(?:\.\d+)?)\s*[-–]\s*(\d+(?:\.\d+)?)\s*°?([fc])\b',
        q,
    )
    if range_m:
        low  = float(range_m.group(1))
        high = float(range_m.group(2))
        return (low + high) / 2, 'range'

    # "[number]°F or below / or higher"
    bound_m = re.search(
        r'(\d+(?:\.\d+)?)\s*°?([fc])\s+(or\s+(?:below|under|higher|above))',
        q,
    )
    if bound_m:
        val = float(bound_m.group(1))
        direction = 'below' if re.search(r'below|under', bound_m.group(3)) else 'above'
        return val, direction

    # "above/below [number] °F"
    dir_first = re.search(
        r'(?P<dir>' + ABOVE_WORDS + r'|' + BELOW_WORDS + r')\s+'
        r'(?P<val>\d+(?:\.\d+)?)\s*°?[FfCc]',
        q,
    )
    if dir_first:
        val = float(dir_first.group('val'))
        direction = 'below' if re.search(BELOW_WORDS, dir_first.group('dir')) else 'above'
        return val, direction

    # Fallback: any number followed by °F, infer direction from context
    num_m = re.search(r'(\d+(?:\.\d+)?)\s*°?[Ff]\b', q)
    if num_m:
        val = float(num_m.group(1))
        if re.search(ABOVE_WORDS, q):
            return val, 'above'
        if re.search(BELOW_WORDS, q):
            return val, 'below'
        return val, 'UNKNOWN'

    return None, None


def _extract_date(question: str, end_date_iso: str | None = None) -> str | None:
    """
    Returns a YYYY-MM-DD string or None.

    If the question has no year (e.g. "on February 24"), infer the year
    from end_date_iso if available, otherwise from the current UTC year.
    """
    # ISO date — year present
    m = re.search(r'\b(\d{4}-\d{2}-\d{2})\b', question)
    if m:
        return m.group(1)

    # Written month with year
    m = re.search(
        r'\b(January|February|March|April|May|June|July|August|'
        r'September|October|November|December|'
        r'Jan|Feb|Mar|Apr|Jun|Jul|Aug|Sep|Oct|Nov|Dec)'
        r'\.?\s+(\d{1,2}),?\s+(\d{4})\b',
        question, re.IGNORECASE,
    )
    if m:
        month_str = m.group(1).lower().rstrip('.')
        month_num = MONTH_MAP.get(month_str)
        if month_num:
            return f"{int(m.group(3)):04d}-{month_num:02d}-{int(m.group(2)):02d}"

    # Written month WITHOUT year — infer year
    m2 = re.search(
        r'\b(January|February|March|April|May|June|July|August|'
        r'September|October|November|December|'
        r'Jan|Feb|Mar|Apr|Jun|Jul|Aug|Sep|Oct|Nov|Dec)'
        r'\.?\s+(\d{1,2})\b',
        question, re.IGNORECASE,
    )
    if m2:
        month_str = m2.group(1).lower().rstrip('.')
        month_num = MONTH_MAP.get(month_str)
        day = int(m2.group(2))
        if month_num and 1 <= day <= 31:
            inferred_year = datetime.now(timezone.utc).year
            if end_date_iso:
                try:
                    inferred_year = int(str(end_date_iso)[:4])
                except (ValueError, TypeError):
                    pass
            return f"{inferred_year:04d}-{month_num:02d}-{day:02d}"

    return None


def _compute_parse_hash(parsed: dict) -> str:
    """
    SHA-256 of key parse output fields joined by null bytes.
    Identical hash → parse is unchanged → skip the insert.
    """
    parts = (
        str(parsed.get('target_city') or ''),
        str(parsed.get('target_metric') or ''),
        str(parsed.get('threshold_value') or ''),
        str(parsed.get('threshold_direction') or ''),
        str(parsed.get('target_date_local') or ''),
        str(parsed.get('target_timezone') or ''),
        str(parsed.get('resolution_station_id') or ''),
        str(parsed.get('parse_confidence') or ''),
        str(parsed.get('parse_blocked') or '0'),
        PARSE_METHOD,
    )
    return hashlib.sha256('\x00'.join(parts).encode()).hexdigest()


def parse_contract(question: str, end_date_iso: str | None = None,
                   resolution_source_url: str | None = None) -> dict:
    """
    Attempt to extract structured fields from a contract question string.

    resolution_source_url: station ID is extracted from this URL (e.g. the
    last path segment of a Wunderground URL).  A missing station prevents
    HIGH confidence — all other fields correct → at most LOW.

    Returns a dict of parsed fields + confidence metadata.
    """
    city, tz             = _extract_city(question)
    station              = _extract_station_from_url(resolution_source_url)
    metric, metric_conf  = _extract_metric(question)
    threshold, direction = _extract_threshold(question)
    date                 = _extract_date(question, end_date_iso)

    # Ranges are parseable but LOW confidence (not an exact threshold)
    if direction == 'range':
        metric_conf = 'LOW'

    # Count core unknowns (station handled separately below)
    unknowns = [
        city is None,
        metric is None or metric_conf == 'UNKNOWN',
        threshold is None,
        direction is None or direction == 'UNKNOWN',
        date is None,
    ]
    unknown_count = sum(unknowns)

    # Station missing → at most LOW (prevents reliable observation lookup)
    if unknown_count == 0 and metric_conf == 'HIGH' and station is not None:
        confidence = 'HIGH'
    elif unknown_count <= 2:
        confidence = 'LOW'
    else:
        confidence = 'UNKNOWN'

    blocked = confidence == 'UNKNOWN'
    block_reason = None
    if blocked:
        missing = []
        if city is None:      missing.append('city')
        if metric is None:    missing.append('metric')
        if threshold is None: missing.append('threshold')
        if date is None:      missing.append('date')
        block_reason = f"Could not extract: {', '.join(missing)}"

    return {
        'target_city':           city,
        'target_timezone':       tz,
        'resolution_station_id': station,
        'target_metric':         metric,
        'threshold_value':       threshold,
        'threshold_direction':   direction,
        'target_date_local':     date,
        'parse_confidence':      confidence,
        'parse_blocked':         1 if blocked else 0,
        'parse_block_reason':    block_reason,
    }


def _write_parse_failures(conn: sqlite3.Connection, cid: str, parsed: dict,
                          pipeline_run_id: int | None = None) -> int:
    """
    Insert one parse_failures row for each missing or UNKNOWN critical field.
    blocking=1 for all: these gaps prevent HIGH confidence or cause a block.
    Returns the number of rows inserted.
    """
    count = 0
    for dict_key, field_name in _CRITICAL_FIELDS:
        val = parsed.get(dict_key)
        if val is None or val == 'UNKNOWN':
            conn.execute("""
                INSERT INTO parse_failures
                    (pipeline_run_id, condition_id, table_name, field_name,
                     failure_type, failure_detail, blocking, resolved)
                VALUES (?, ?, 'market_contract_parse', ?,
                        'AMBIGUOUS_CONTRACT_LANGUAGE', ?, 1, 0)
            """, (
                pipeline_run_id,
                cid,
                field_name,
                f"Could not extract {field_name} from contract question",
            ))
            count += 1
    return count


def _ensure_parse_hash_column(conn: sqlite3.Connection) -> None:
    """Add parse_hash TEXT column to market_contract_parse if not already present."""
    try:
        conn.execute("ALTER TABLE market_contract_parse ADD COLUMN parse_hash TEXT")
        conn.commit()
    except sqlite3.OperationalError:
        pass  # Column already exists


# ---------------------------------------------------------------------------
# Filter
# ---------------------------------------------------------------------------

def is_open_market(record: dict, now_utc: datetime) -> bool:
    """Return True if the market is currently open (active, not closed, future end date)."""
    if not record.get('market_active'):
        return False
    if record.get('market_closed'):
        return False
    end = record.get('end_date_iso') or record.get('event_end_date')
    if not end:
        return False
    try:
        end_dt = datetime.fromisoformat(end.replace('Z', '+00:00'))
        if end_dt.tzinfo is None:
            end_dt = end_dt.replace(tzinfo=timezone.utc)
        return end_dt > now_utc
    except (ValueError, AttributeError):
        return False


def filter_markets(records: list[dict]) -> list[dict]:
    now = datetime.now(timezone.utc)
    return [r for r in records if is_open_market(r, now) and r.get('condition_id') and r.get('question_raw')]


# ---------------------------------------------------------------------------
# DB loader
# ---------------------------------------------------------------------------

def load_into_db(db_path: str, records: list[dict], ingested_at: str) -> dict:
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = ON")
    _ensure_parse_hash_column(conn)

    inserted_markets = 0
    updated_markets  = 0
    inserted_parses  = 0
    skipped_parses   = 0   # hash unchanged — no insert needed
    blocked_count    = 0
    high_conf_count  = 0
    failures_written = 0

    for r in records:
        cid = r['condition_id']
        end = r.get('end_date_iso') or r.get('event_end_date') or ''
        resolution_source_url = r.get('resolution_source') or r.get('event_resolution_source')
        source_url  = f"events_json/{r.get('event_id', '?')}"
        active_flag = 1 if r.get('market_active') else 0

        # -- markets table --------------------------------------------------
        try:
            conn.execute("""
                INSERT INTO markets
                    (condition_id, question_raw, end_date_utc, resolution_source_url,
                     yes_token_id, no_token_id, active, first_seen_utc, last_checked_utc,
                     source_url)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                cid,
                r['question_raw'],
                end,
                resolution_source_url,
                r.get('yes_token_id'),
                r.get('no_token_id'),
                active_flag,
                ingested_at,
                ingested_at,
                source_url,
            ))
            inserted_markets += 1
        except sqlite3.IntegrityError:
            conn.execute(
                "UPDATE markets SET last_checked_utc=?, active=? WHERE condition_id=?",
                (ingested_at, active_flag, cid),
            )
            updated_markets += 1

        # -- market_contract_parse table ------------------------------------
        parsed = parse_contract(
            r['question_raw'],
            r.get('end_date_iso') or r.get('event_end_date'),
            resolution_source_url=resolution_source_url,
        )
        new_hash = _compute_parse_hash(parsed)

        existing = conn.execute("""
            SELECT parse_hash FROM market_contract_parse
            WHERE condition_id = ?
            ORDER BY id DESC LIMIT 1
        """, (cid,)).fetchone()

        if existing and existing[0] == new_hash:
            skipped_parses += 1
            conn.commit()
            continue

        conn.execute("""
            INSERT INTO market_contract_parse
                (condition_id, target_city, target_metric, threshold_value,
                 threshold_direction, target_date_local, target_timezone,
                 resolution_station_id, parse_confidence, parse_method,
                 parse_blocked, parse_block_reason, parsed_by, source_url,
                 parse_hash)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            cid,
            parsed['target_city'],
            parsed['target_metric'],
            parsed['threshold_value'],
            parsed['threshold_direction'],
            parsed['target_date_local'],
            parsed['target_timezone'],
            parsed['resolution_station_id'],
            parsed['parse_confidence'],
            PARSE_METHOD,
            parsed['parse_blocked'],
            parsed['parse_block_reason'],
            'system',
            source_url,
            new_hash,
        ))
        inserted_parses += 1

        if parsed['parse_blocked']:
            blocked_count += 1
        if parsed['parse_confidence'] == 'HIGH':
            high_conf_count += 1

        # Log per-field failures for any missing critical field
        failures_written += _write_parse_failures(conn, cid, parsed)

        conn.commit()

    conn.close()

    return {
        'inserted_markets': inserted_markets,
        'updated_markets':  updated_markets,
        'parse_records':    inserted_parses,
        'parse_skipped':    skipped_parses,
        'blocked':          blocked_count,
        'high_confidence':  high_conf_count,
        'low_confidence':   inserted_parses - blocked_count - high_conf_count,
        'failures_written': failures_written,
    }


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def find_latest_json() -> str | None:
    files = sorted(glob.glob("events_*.json"), reverse=True)
    return files[0] if files else None


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--json",    default=None,       help="Events JSON file (default: latest events_*.json)")
    parser.add_argument("--db",      default=DB_DEFAULT, help=f"SQLite DB path (default: {DB_DEFAULT})")
    parser.add_argument("--dry-run", action="store_true", help="Parse and print results without writing to DB")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    ingested_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    json_path = args.json or find_latest_json()
    if not json_path or not Path(json_path).exists():
        print("[error] No events JSON found. Run fetch_polymarket_events.py first.")
        return

    print(f"Reading: {json_path}")
    data = json.loads(Path(json_path).read_text())
    all_records = data.get('records', data) if isinstance(data, dict) else data
    print(f"Total records in file: {len(all_records)}")

    open_records = filter_markets(all_records)
    print(f"Open markets (active, not closed, future end date): {len(open_records)}")

    if not open_records:
        print("No open markets found. Re-run fetch_polymarket_events.py without --active flag"
              " to pull all markets, or check end dates.")
        return

    # Parse contracts for display
    parsed_results = []
    for r in open_records:
        resolution_source_url = r.get('resolution_source') or r.get('event_resolution_source')
        p = parse_contract(
            r['question_raw'],
            r.get('end_date_iso') or r.get('event_end_date'),
            resolution_source_url=resolution_source_url,
        )
        parsed_results.append((r, p))

    high    = [(r, p) for r, p in parsed_results if p['parse_confidence'] == 'HIGH']
    low     = [(r, p) for r, p in parsed_results if p['parse_confidence'] == 'LOW']
    blocked = [(r, p) for r, p in parsed_results if p['parse_blocked']]

    print(f"\nParse results:")
    print(f"  HIGH confidence (fully parseable): {len(high)}")
    print(f"  LOW confidence (partial parse):    {len(low)}")
    print(f"  UNKNOWN / blocked:                 {len(blocked)}")

    if high:
        print(f"\nHIGH confidence markets (ready for weather scraping):")
        for r, p in high[:10]:
            q = (r['question_raw'] or '')[:70]
            print(f"  [{p['target_date_local']}] {p['target_city']} | "
                  f"{p['threshold_direction']} {p['threshold_value']}°F | "
                  f"{p['target_metric']} | station={p['resolution_station_id']}")
            print(f"    Q: {q}")
            print(f"    condition_id: {r['condition_id']}")
        if len(high) > 10:
            print(f"  ... and {len(high) - 10} more")

    if low:
        print(f"\nLOW confidence markets (storable but need manual review):")
        for r, p in low[:5]:
            q = (r['question_raw'] or '')[:70]
            print(f"  city={p['target_city']} metric={p['target_metric']} "
                  f"thresh={p['threshold_value']} date={p['target_date_local']} "
                  f"station={p['resolution_station_id']}")
            print(f"    Q: {q}")

    if args.dry_run:
        print("\n[dry-run] No data written to DB.")
        return

    if not Path(args.db).exists():
        print(f"\n[error] Database not found: {args.db}")
        print("Run: python3 setup_db.py")
        return

    print(f"\nLoading into: {args.db}")
    stats = load_into_db(args.db, open_records, ingested_at)

    print(f"\nDone.")
    print(f"  Markets inserted:       {stats['inserted_markets']}")
    print(f"  Markets updated:        {stats['updated_markets']}")
    print(f"  Parse records written:  {stats['parse_records']}")
    print(f"  Parse records skipped:  {stats['parse_skipped']} (no change)")
    print(f"    HIGH confidence:      {stats['high_confidence']}")
    print(f"    LOW confidence:       {stats['low_confidence']}")
    print(f"    Blocked (UNKNOWN):    {stats['blocked']}")
    print(f"  Parse failures logged:  {stats['failures_written']}")

    if stats['high_confidence'] > 0:
        print(f"\nNext step: run the weather fetcher for {stats['high_confidence']} ready markets.")
    elif stats['low_confidence'] > 0:
        print(f"\nNext step: manually review LOW confidence parses before running weather fetcher.")
    else:
        print(f"\nAll markets blocked. Check parse results with --dry-run.")


if __name__ == "__main__":
    main()
