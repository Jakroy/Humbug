"""
compute_reactions.py — Materializes Section 3 forecast_reaction_events.

For each forecast update event (a new model_run_utc for a given station+model):
  1. Identifies all HIGH confidence markets associated with that forecast location
     via: forecast_runs → forecast_locations.nearest_station_id
          = market_contract_parse.resolution_station_id
  2. Computes pre-window (30min before ingested_at) and post-window (60min after)
     price snapshots for each market
  3. Measures price reaction = post_mid_mean − pre_mid_mean
  4. Evaluates statistical significance (adaptive threshold: max(0.005, 2×spread))
  5. Finds lag to first reactive trade (within 7200 seconds)
  6. Inserts rows into forecast_reaction_events (idempotent via UNIQUE index)
  7. Updates unexplained_drift for each event by comparing to the previous event
     for the same (condition_id, model_name)

Event time semantics
--------------------
event_utc = forecast_runs.ingested_at — the moment the pipeline *observed* the
new model run; this is when the information became available to market participants,
not model_run_utc (which can be hours earlier).

Drift formula (MEMORY.md)
--------------------------
  drift             = E2.pre_mid_mean − E1.pre_mid_mean
  unexplained_drift = drift − E2.price_reaction

Significance threshold (spec Section 3.2)
------------------------------------------
  threshold = max(0.005, 2 × pre_window_spread_mean)
  Adaptive noise floor: if the bid-ask spread is wide, a larger price move is
  needed to be considered significant.

Sparse data handling
--------------------
  If pre-window OR post-window has < 3 snapshots:
    is_significant = NULL
    lag_status     = 'UNKNOWN'
  The event is still recorded so the gap is auditable.

Market–forecast join gap
------------------------
  market_station_map is not populated by any current script. The working join is:
    forecast_locations.nearest_station_id = market_contract_parse.resolution_station_id
  Only HIGH confidence, unblocked markets that were open at the event time
  (end_date_utc >= ingested_at) are included.

Idempotency
-----------
  A UNIQUE index on forecast_reaction_events(condition_id, forecast_run_id) prevents
  duplicate rows. This script checks before inserting and skips already-processed pairs.
  Run setup_db.py once to create the index if upgrading from an earlier version.

Usage:
    python3 compute_reactions.py
    python3 compute_reactions.py --dry-run
    python3 compute_reactions.py --min-age 90         # minutes (default)
    python3 compute_reactions.py --since 2026-02-22T00:00:00Z
    python3 compute_reactions.py --summary            # print reaction table
"""

import argparse
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from statistics import mean

import db_compat

DB_DEFAULT       = "weather_pipeline.db"
DEFAULT_MIN_AGE  = 90    # minutes; ensures the 60min post-window has elapsed
PRE_WINDOW_MIN   = 30    # minutes before ingested_at
POST_WINDOW_MIN  = 60    # minutes after ingested_at
SIG_THRESHOLD    = 0.005 # minimum absolute price reaction to be significant
LAG_WINDOW_S     = 7200  # seconds; max lag to search for reactive trades
MIN_SNAPSHOTS    = 3     # minimum snapshots per window for significance calc

_FRE_COLS = [
    "condition_id", "forecast_run_id", "event_utc",
    "pre_mid_mean", "post_mid_mean", "price_reaction",
    "unexplained_drift",
    "is_significant", "lag_seconds", "lag_status",
    "pre_window_snapshot_count", "post_window_snapshot_count",
]


# ---------------------------------------------------------------------------
# DB connection
# ---------------------------------------------------------------------------

def _db_connect(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA journal_mode = WAL")
    conn.row_factory = sqlite3.Row
    return conn


# ---------------------------------------------------------------------------
# Unprocessed forecast runs
# ---------------------------------------------------------------------------

def get_unprocessed_runs(conn, cutoff_utc: str,
                         since_utc: str | None) -> list[sqlite3.Row]:
    """
    Return forecast_runs that:
      - ingested_at <= cutoff_utc  (min-age guard: post-window has elapsed)
      - ingested_at >= since_utc   (optional lower bound)
      - have at least one associated HIGH confidence market (pre-filter)
      - have at least one (condition_id, forecast_run_id) pair not yet in
        forecast_reaction_events

    We return all runs and let the per-market loop skip already-processed pairs;
    the DB-level UNIQUE index enforces correctness.
    """
    since_clause = "AND fr.ingested_at >= :since" if since_utc else ""
    sql = f"""
        SELECT DISTINCT fr.id, fr.forecast_location_id, fr.model_name,
               fr.model_run_utc, fr.ingested_at
        FROM forecast_runs fr
        JOIN forecast_locations fl ON fl.id = fr.forecast_location_id
        JOIN market_contract_parse mcp
             ON mcp.resolution_station_id = fl.nearest_station_id
        JOIN markets m ON m.condition_id = mcp.condition_id
        WHERE fr.ingested_at <= :cutoff
          {since_clause}
          AND mcp.parse_confidence = 'HIGH'
          AND mcp.parse_blocked = 0
        ORDER BY fr.ingested_at
    """
    params = {"cutoff": cutoff_utc}
    if since_utc:
        params["since"] = since_utc
    return conn.execute(sql, params).fetchall()


def get_markets_for_run(conn, forecast_run_id: int,
                        forecast_location_id: int,
                        event_utc: str) -> list[sqlite3.Row]:
    """
    Find HIGH confidence markets associated with this forecast location that were
    open (end_date_utc >= event_utc) and not already processed for this run.
    """
    return conn.execute("""
        SELECT DISTINCT mcp.condition_id, mcp.target_date_local,
               mcp.target_city, m.end_date_utc
        FROM market_contract_parse mcp
        JOIN markets m ON m.condition_id = mcp.condition_id
        JOIN forecast_locations fl ON fl.nearest_station_id = mcp.resolution_station_id
        WHERE fl.id = ?
          AND mcp.parse_confidence = 'HIGH'
          AND mcp.parse_blocked = 0
          AND m.end_date_utc >= ?
          AND NOT EXISTS (
              SELECT 1 FROM forecast_reaction_events fre
              WHERE fre.condition_id = mcp.condition_id
                AND fre.forecast_run_id = ?
          )
    """, (forecast_location_id, event_utc, forecast_run_id)).fetchall()


# ---------------------------------------------------------------------------
# Price window queries
# ---------------------------------------------------------------------------

def get_pre_snapshots(conn, condition_id: str,
                      pre_start: str, event_utc: str) -> list[sqlite3.Row]:
    return conn.execute("""
        SELECT mid_price, bid_ask_spread
        FROM price_snapshots
        WHERE condition_id = ?
          AND snapshot_utc >= ? AND snapshot_utc < ?
          AND mid_price IS NOT NULL
        ORDER BY snapshot_utc
    """, (condition_id, pre_start, event_utc)).fetchall()


def get_post_snapshots(conn, condition_id: str,
                       event_utc: str, post_end: str) -> list[sqlite3.Row]:
    return conn.execute("""
        SELECT mid_price
        FROM price_snapshots
        WHERE condition_id = ?
          AND snapshot_utc >= ? AND snapshot_utc <= ?
          AND mid_price IS NOT NULL
        ORDER BY snapshot_utc
    """, (condition_id, event_utc, post_end)).fetchall()


# ---------------------------------------------------------------------------
# Lag measurement
# ---------------------------------------------------------------------------

def measure_lag(conn, condition_id: str, event_utc: str,
                pre_mid_mean: float, sig_threshold: float,
                event_dt: datetime) -> tuple[int | None, str]:
    """
    Find the earliest trade after event_utc where |price - pre_mid_mean| > threshold.
    Returns (lag_seconds, lag_status).
    lag_status: 'MEASURED' | 'NO_REACTION' | 'UNKNOWN'
    """
    lag_cutoff_dt = event_dt + timedelta(seconds=LAG_WINDOW_S)
    lag_cutoff    = lag_cutoff_dt.strftime("%Y-%m-%dT%H:%M:%SZ")

    row = conn.execute("""
        SELECT trade_utc FROM trades
        WHERE condition_id = ?
          AND trade_utc > ?
          AND trade_utc <= ?
          AND ABS(price - ?) > ?
        ORDER BY trade_utc ASC
        LIMIT 1
    """, (condition_id, event_utc, lag_cutoff, pre_mid_mean, sig_threshold)).fetchone()

    if row:
        trade_dt    = datetime.fromisoformat(row["trade_utc"].replace("Z", "+00:00"))
        lag_seconds = int((trade_dt - event_dt).total_seconds())
        return lag_seconds, "MEASURED"

    return None, "NO_REACTION"


# ---------------------------------------------------------------------------
# Previous event lookup (for unexplained_drift)
# ---------------------------------------------------------------------------

def get_previous_event(conn, condition_id: str,
                       model_name: str, event_utc: str) -> sqlite3.Row | None:
    """
    Find the most recent forecast_reaction_event for this (condition_id, model_name)
    with event_utc strictly before the current event.
    """
    return conn.execute("""
        SELECT fre.pre_mid_mean, fre.price_reaction, fre.event_utc
        FROM forecast_reaction_events fre
        JOIN forecast_runs fr ON fr.id = fre.forecast_run_id
        WHERE fre.condition_id = ?
          AND fr.model_name    = ?
          AND fre.event_utc    < ?
          AND fre.pre_mid_mean IS NOT NULL
        ORDER BY fre.event_utc DESC
        LIMIT 1
    """, (condition_id, model_name, event_utc)).fetchone()


# ---------------------------------------------------------------------------
# Core computation
# ---------------------------------------------------------------------------

def compute_event(conn, run: sqlite3.Row,
                  condition_id: str) -> dict:
    """
    Compute all fields for one (forecast_run, condition_id) event row.
    Returns a dict keyed by _FRE_COLS (unexplained_drift may be updated later).
    """
    event_utc = run["ingested_at"]
    event_dt  = datetime.fromisoformat(event_utc.replace("Z", "+00:00"))
    pre_start_dt = event_dt - timedelta(minutes=PRE_WINDOW_MIN)
    post_end_dt  = event_dt + timedelta(minutes=POST_WINDOW_MIN)
    pre_start    = pre_start_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    post_end     = post_end_dt.strftime("%Y-%m-%dT%H:%M:%SZ")

    pre_snaps  = get_pre_snapshots(conn, condition_id, pre_start, event_utc)
    post_snaps = get_post_snapshots(conn, condition_id, event_utc, post_end)

    pre_n  = len(pre_snaps)
    post_n = len(post_snaps)

    # Sparse data → record event but cannot compute significance
    if pre_n < MIN_SNAPSHOTS or post_n < MIN_SNAPSHOTS:
        return {
            "condition_id":               condition_id,
            "forecast_run_id":            run["id"],
            "event_utc":                  event_utc,
            "pre_mid_mean":               None,
            "post_mid_mean":              None,
            "price_reaction":             None,
            "unexplained_drift":          None,
            "is_significant":             None,
            "lag_seconds":                None,
            "lag_status":                 "UNKNOWN",
            "pre_window_snapshot_count":  pre_n,
            "post_window_snapshot_count": post_n,
        }

    pre_mid_mean  = mean(s["mid_price"] for s in pre_snaps)
    post_mid_mean = mean(s["mid_price"] for s in post_snaps)
    price_reaction = post_mid_mean - pre_mid_mean

    # Significance threshold: adaptive on spread, floored at SIG_THRESHOLD
    spreads = [s["bid_ask_spread"] for s in pre_snaps if s["bid_ask_spread"] is not None]
    spread_mean   = mean(spreads) if spreads else 0.0
    threshold     = max(SIG_THRESHOLD, 2.0 * spread_mean)
    is_significant = abs(price_reaction) > threshold

    # Lag measurement (only meaningful when significant)
    if is_significant:
        lag_seconds, lag_status = measure_lag(
            conn, condition_id, event_utc, pre_mid_mean, threshold, event_dt)
    else:
        lag_seconds, lag_status = None, "NO_REACTION"

    return {
        "condition_id":               condition_id,
        "forecast_run_id":            run["id"],
        "event_utc":                  event_utc,
        "pre_mid_mean":               pre_mid_mean,
        "post_mid_mean":              post_mid_mean,
        "price_reaction":             price_reaction,
        "unexplained_drift":          None,   # filled in after insert
        "is_significant":             1 if is_significant else 0,
        "lag_seconds":                lag_seconds,
        "lag_status":                 lag_status,
        "pre_window_snapshot_count":  pre_n,
        "post_window_snapshot_count": post_n,
    }


def update_drift(conn, event: dict, model_name: str, dry_run: bool) -> bool:
    """
    Look up the previous event for this (condition_id, model_name) and compute
    unexplained_drift = (E2.pre_mid_mean - E1.pre_mid_mean) - E2.price_reaction.

    Returns True if drift was computed and written.
    """
    if event["pre_mid_mean"] is None or event["price_reaction"] is None:
        return False  # sparse event; no drift to compute

    prev = get_previous_event(
        conn, event["condition_id"], model_name, event["event_utc"])
    if prev is None:
        return False  # no prior event for this market+model

    drift             = event["pre_mid_mean"] - prev["pre_mid_mean"]
    unexplained_drift = drift - event["price_reaction"]

    if not dry_run:
        conn.execute("""
            UPDATE forecast_reaction_events
            SET unexplained_drift = ?
            WHERE condition_id = ? AND forecast_run_id = ?
        """, (unexplained_drift, event["condition_id"], event["forecast_run_id"]))

    return True


# ---------------------------------------------------------------------------
# Summary
# ---------------------------------------------------------------------------

def print_summary(conn) -> None:
    """Print a compact table of all forecast_reaction_events."""
    rows = conn.execute("""
        SELECT
            fre.event_utc,
            fr.model_name,
            mcp.target_city,
            mcp.target_date_local,
            fre.pre_mid_mean,
            fre.post_mid_mean,
            fre.price_reaction,
            fre.is_significant,
            fre.lag_seconds,
            fre.lag_status,
            fre.unexplained_drift,
            fre.pre_window_snapshot_count,
            fre.post_window_snapshot_count
        FROM forecast_reaction_events fre
        JOIN forecast_runs fr ON fr.id = fre.forecast_run_id
        LEFT JOIN market_contract_parse mcp ON mcp.condition_id = fre.condition_id
            AND mcp.parse_confidence = 'HIGH'
        ORDER BY fre.event_utc DESC, mcp.target_city
        LIMIT 200
    """).fetchall()

    if not rows:
        print("No forecast_reaction_events found.")
        return

    print(f"\n{'─'*118}")
    print(f"{'Event UTC':<22} {'Model':<14} {'City':<12} {'Date':<12} "
          f"{'Pre':>6} {'Post':>6} {'React':>7} {'Sig':>4} {'Lag':>6} "
          f"{'Status':<12} {'Drift':>8}  Win(pre/post)")
    print(f"{'─'*118}")

    for r in rows:
        pre   = f"{r['pre_mid_mean']:.4f}"  if r["pre_mid_mean"]   is not None else "  N/A"
        post  = f"{r['post_mid_mean']:.4f}" if r["post_mid_mean"]  is not None else "  N/A"
        react = f"{r['price_reaction']:+.4f}" if r["price_reaction"] is not None else "    N/A"
        drift = f"{r['unexplained_drift']:+.4f}" if r["unexplained_drift"] is not None else "     N/A"
        sig   = {1: "YES", 0: "no", None: "?"}.get(r["is_significant"], "?")
        lag   = str(r["lag_seconds"]) if r["lag_seconds"] is not None else "—"
        city  = (r["target_city"] or "?").title()[:11]
        date_ = r["target_date_local"] or "?"
        model = r["model_name"][:13]
        event = r["event_utc"][:19]
        win   = f"{r['pre_window_snapshot_count']}/{r['post_window_snapshot_count']}"

        print(f"{event:<22} {model:<14} {city:<12} {date_:<12} "
              f"{pre:>6} {post:>6} {react:>7} {sig:>4} {lag:>6} "
              f"{r['lag_status']:<12} {drift:>8}  {win}")


# ---------------------------------------------------------------------------
# Main compute orchestrator
# ---------------------------------------------------------------------------

def run_compute(conn,
                dry_run: bool = False,
                min_age_minutes: int = DEFAULT_MIN_AGE,
                since_utc: str | None = None) -> dict:
    """
    Full materialisation pass.  Returns stats dict for scheduler integration.

    events_processed — forecast_run × condition_id pairs examined
    reactions_written — rows inserted into forecast_reaction_events
    drifts_updated    — rows where unexplained_drift was computed
    skipped           — pairs already in forecast_reaction_events
    errors            — pairs that raised exceptions
    """
    now_utc  = datetime.now(timezone.utc)
    cutoff   = (now_utc - timedelta(minutes=min_age_minutes)).strftime("%Y-%m-%dT%H:%M:%SZ")

    runs = get_unprocessed_runs(conn, cutoff, since_utc)

    if not runs:
        print("No unprocessed forecast runs found.")
        return {"events_processed": 0, "reactions_written": 0,
                "drifts_updated": 0, "skipped": 0, "errors": 0}

    unique_runs = len(set(r["id"] for r in runs))
    print(f"Forecast runs to process: {unique_runs}"
          + (" [DRY RUN]" if dry_run else ""))

    events_processed = 0
    reactions_written = 0
    drifts_updated    = 0
    skipped           = 0
    errors            = 0

    processed_run_ids: set[int] = set()

    for run in runs:
        run_id = run["id"]

        if run_id not in processed_run_ids:
            processed_run_ids.add(run_id)

        markets = get_markets_for_run(
            conn, run_id, run["forecast_location_id"], run["ingested_at"])

        if not markets:
            skipped += 1
            continue

        for mkt in markets:
            condition_id = mkt["condition_id"]
            events_processed += 1

            try:
                event = compute_event(conn, run, condition_id)
            except Exception as exc:
                print(f"  [error] compute_event failed for run={run_id} "
                      f"cid={condition_id}: {exc}", file=sys.stderr)
                errors += 1
                continue

            if not dry_run:
                try:
                    row_tuple = tuple(event[c] for c in _FRE_COLS)
                    db_compat.execute_ignore(
                        conn, "forecast_reaction_events", _FRE_COLS, row_tuple)
                    conn.commit()
                    reactions_written += 1
                except Exception as exc:
                    print(f"  [error] insert failed for run={run_id} "
                          f"cid={condition_id}: {exc}", file=sys.stderr)
                    errors += 1
                    continue

                # Update drift against previous event for same model+market
                try:
                    wrote_drift = update_drift(
                        conn, event, run["model_name"], dry_run)
                    if wrote_drift:
                        conn.commit()
                        drifts_updated += 1
                except Exception as exc:
                    print(f"  [warn] drift update failed for run={run_id} "
                          f"cid={condition_id}: {exc}", file=sys.stderr)
            else:
                # Dry-run: count what would be written
                reactions_written += 1
                prev = get_previous_event(
                    conn, condition_id, run["model_name"], run["ingested_at"])
                if prev and event["pre_mid_mean"] is not None:
                    drifts_updated += 1

            # Human-readable progress
            sig_s = ("SIG" if event["is_significant"] == 1
                     else "no" if event["is_significant"] == 0
                     else "?")
            react_s = (f"{event['price_reaction']:+.4f}"
                       if event["price_reaction"] is not None else "N/A")
            city_s  = (mkt["target_city"] or "?").title()
            print(f"  run={run_id}  {run['model_name']:<14}  "
                  f"{city_s:<12}  {mkt['target_date_local']}  "
                  f"reaction={react_s}  {sig_s}  lag={event['lag_status']}")

    return {
        "events_processed": events_processed,
        "reactions_written": reactions_written,
        "drifts_updated":   drifts_updated,
        "skipped":          skipped,
        "errors":           errors,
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
                        help="Compute but do not write to DB")
    parser.add_argument("--min-age", type=int, default=DEFAULT_MIN_AGE,
                        help=f"Only process forecast runs older than this many "
                             f"minutes (default: {DEFAULT_MIN_AGE})")
    parser.add_argument("--since", default=None,
                        help="Only process runs ingested at or after this UTC "
                             "timestamp (e.g. 2026-02-22T00:00:00Z)")
    parser.add_argument("--summary", action="store_true",
                        help="Print forecast_reaction_events table after computing")
    return parser.parse_args()


def main() -> None:
    args = _parse_args()

    if not Path(args.db).exists():
        print(f"[error] Database not found: {args.db}")
        print("Run: python3 setup_db.py && python3 load_markets.py "
              "&& python3 fetch_forecasts.py")
        sys.exit(1)

    conn = _db_connect(args.db)

    stats = run_compute(
        conn,
        dry_run         = args.dry_run,
        min_age_minutes = args.min_age,
        since_utc       = args.since,
    )

    print(f"\nDone: {stats['events_processed']} events  "
          f"{stats['reactions_written']} written  "
          f"{stats['drifts_updated']} drifts  "
          f"{stats['skipped']} skipped  "
          f"{stats['errors']} errors")

    if args.summary:
        print_summary(conn)

    conn.close()


if __name__ == "__main__":
    main()
