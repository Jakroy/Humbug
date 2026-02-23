"""
Creates the SQLite database and all tables required for Sections 0–4.

Run once to initialize. Safe to re-run — uses CREATE TABLE IF NOT EXISTS.

Usage:
    python3 setup_db.py
    python3 setup_db.py --db my_custom.db
"""

import argparse
import sqlite3
from pathlib import Path

DB_DEFAULT = "weather_pipeline.db"

SCHEMA = """
PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;

-- -----------------------------------------------------------------------
-- Section 0: Market identity
-- -----------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS markets (
    id                      INTEGER PRIMARY KEY AUTOINCREMENT,
    condition_id            TEXT NOT NULL UNIQUE,
    question_raw            TEXT NOT NULL,
    end_date_utc            TEXT,           -- ISO-8601 UTC string
    resolution_source_url   TEXT,
    yes_token_id            TEXT,
    no_token_id             TEXT,
    minimum_tick_size       REAL,
    active                  INTEGER,        -- 0/1
    first_seen_utc          TEXT NOT NULL,
    last_checked_utc        TEXT NOT NULL,
    created_at              TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
    source_url              TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS market_contract_parse (
    id                      INTEGER PRIMARY KEY AUTOINCREMENT,
    condition_id            TEXT NOT NULL REFERENCES markets(condition_id),
    target_city             TEXT,
    target_state            TEXT,
    target_metric           TEXT,           -- 'daily_high_temp_f', 'daily_low_temp_f', 'precip_in', etc.
    threshold_value         REAL,
    threshold_direction     TEXT,           -- 'above' | 'below' | 'UNKNOWN'
    target_date_local       TEXT,           -- YYYY-MM-DD
    target_timezone         TEXT,           -- IANA tz e.g. 'America/Phoenix'
    resolution_station_id   TEXT,           -- ASOS ID e.g. 'KPHX'
    parse_confidence        TEXT NOT NULL CHECK (parse_confidence IN ('HIGH','LOW','UNKNOWN')),
    parse_method            TEXT NOT NULL,  -- 'regex_v1', 'manual_override'
    parse_blocked           INTEGER NOT NULL DEFAULT 0,  -- 0/1
    parse_block_reason      TEXT,
    parsed_by               TEXT,           -- 'system' or analyst name
    created_at              TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
    source_url              TEXT NOT NULL
);

-- -----------------------------------------------------------------------
-- Station reference data
-- -----------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS station_registry (
    id                      INTEGER PRIMARY KEY AUTOINCREMENT,
    station_id              TEXT NOT NULL UNIQUE,   -- ASOS ID e.g. 'KPHX'
    station_name            TEXT,
    latitude                REAL NOT NULL,
    longitude               REAL NOT NULL,
    elevation_m             REAL,
    network                 TEXT,                   -- 'ASOS', 'AWOS'
    nws_office              TEXT,                   -- e.g. 'PHX'
    nws_grid_x              INTEGER,
    nws_grid_y              INTEGER,
    created_at              TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
    source_url              TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS market_station_map (
    id                      INTEGER PRIMARY KEY AUTOINCREMENT,
    condition_id            TEXT NOT NULL REFERENCES markets(condition_id),
    station_id              TEXT NOT NULL REFERENCES station_registry(station_id),
    is_resolution_source    INTEGER NOT NULL,       -- 1 only if exact contract match
    distance_km             REAL,
    map_method              TEXT NOT NULL,          -- 'stated_in_contract' | 'nearest_asos' | 'manual'
    confirmed_by            TEXT,
    created_at              TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
    source_url              TEXT NOT NULL,
    UNIQUE (condition_id, station_id)
);

-- -----------------------------------------------------------------------
-- Section 1: Forecast locations (lat/lon grid, separate from ASOS stations)
-- -----------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS forecast_locations (
    id                          INTEGER PRIMARY KEY AUTOINCREMENT,
    latitude                    REAL NOT NULL,
    longitude                   REAL NOT NULL,
    label                       TEXT,               -- e.g. 'open-meteo-grid-for-KPHX'
    nearest_station_id          TEXT REFERENCES station_registry(station_id),
    distance_to_station_km      REAL,
    created_at                  TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
    UNIQUE (latitude, longitude)
);

CREATE TABLE IF NOT EXISTS forecast_runs (
    id                      INTEGER PRIMARY KEY AUTOINCREMENT,
    forecast_location_id    INTEGER NOT NULL REFERENCES forecast_locations(id),
    model_name              TEXT NOT NULL,          -- 'gfs', 'ecmwf', 'nws_hourly'
    model_run_utc           TEXT NOT NULL,          -- ISO-8601
    ingested_at             TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
    is_ensemble             INTEGER NOT NULL DEFAULT 0,
    ensemble_member_count   INTEGER,
    raw_response_hash       TEXT,                   -- SHA-256 of raw response
    created_at              TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
    source_url              TEXT NOT NULL,
    UNIQUE (forecast_location_id, model_name, model_run_utc)
);

CREATE TABLE IF NOT EXISTS forecast_values (
    id                      INTEGER PRIMARY KEY AUTOINCREMENT,
    forecast_run_id         INTEGER NOT NULL REFERENCES forecast_runs(id),
    valid_utc               TEXT NOT NULL,          -- ISO-8601 hour
    variable                TEXT NOT NULL,          -- 'temp_2m_c', 'temp_2m_f', 'precip_mm'
    value                   REAL,
    p10                     REAL,
    p50                     REAL,
    p90                     REAL,
    is_unknown              INTEGER NOT NULL DEFAULT 0,
    unknown_reason          TEXT,
    created_at              TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now'))
);

-- -----------------------------------------------------------------------
-- Section 1: Observations (ground truth)
-- -----------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS observations (
    id                      INTEGER PRIMARY KEY AUTOINCREMENT,
    station_id              TEXT NOT NULL REFERENCES station_registry(station_id),
    observation_utc         TEXT NOT NULL,          -- ISO-8601
    temp_2m_f               REAL,
    temp_2m_c               REAL,
    precip_1h_mm            REAL,
    wind_speed_mph          REAL,
    raw_metar               TEXT,
    quality_flag            TEXT,                   -- 'OK' | 'SUSPECT' | 'MISSING'
    ingested_at             TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
    created_at              TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
    source_url              TEXT NOT NULL,
    UNIQUE (station_id, observation_utc)
);

-- -----------------------------------------------------------------------
-- Section 2: Market price snapshots
-- -----------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS price_snapshots (
    id                      INTEGER PRIMARY KEY AUTOINCREMENT,
    condition_id            TEXT NOT NULL REFERENCES markets(condition_id),
    snapshot_utc            TEXT NOT NULL,
    best_bid                REAL,
    best_ask                REAL,
    mid_price               REAL,
    bid_ask_spread          REAL,
    spread_bps              REAL,
    book_depth_bid_100      REAL,
    book_depth_ask_100      REAL,
    last_trade_price        REAL,
    last_trade_utc          TEXT,
    price_staleness         TEXT,                   -- 'OK' | 'STALE'
    liquidity_status        TEXT,                   -- 'OK' | 'ILLIQUID'
    created_at              TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
    source_url              TEXT NOT NULL
);

-- -----------------------------------------------------------------------
-- Section 4: Trades + behavior
-- -----------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS trades (
    id                      INTEGER PRIMARY KEY AUTOINCREMENT,
    condition_id            TEXT NOT NULL REFERENCES markets(condition_id),
    trade_id                TEXT NOT NULL UNIQUE,
    trade_utc               TEXT NOT NULL,
    side                    TEXT,                   -- 'BUY' | 'SELL' | 'UNKNOWN'
    price                   REAL NOT NULL,
    size_usdc               REAL NOT NULL,
    ingested_at             TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
    created_at              TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
    source_url              TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS behavior_snapshots (
    id                          INTEGER PRIMARY KEY AUTOINCREMENT,
    condition_id                TEXT NOT NULL REFERENCES markets(condition_id),
    snapshot_utc                TEXT NOT NULL,
    trade_count_1h              INTEGER,
    volume_usdc_1h              REAL,
    volume_usdc_24h             REAL,
    median_trade_size_usdc_24h  REAL,
    large_trade_count_24h       INTEGER,            -- trades > $500 USDC; threshold v1
    net_buy_pressure_1h         REAL,               -- NULL if side data unavailable
    book_depth_change_bid_1h    REAL,
    book_depth_change_ask_1h    REAL,
    volume_spike_flag           INTEGER,            -- 0/1
    rolling_hourly_mean_7d      REAL,
    created_at                  TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now'))
);

-- -----------------------------------------------------------------------
-- Event detection output
-- -----------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS forecast_reaction_events (
    id                          INTEGER PRIMARY KEY AUTOINCREMENT,
    condition_id                TEXT NOT NULL REFERENCES markets(condition_id),
    forecast_run_id             INTEGER NOT NULL REFERENCES forecast_runs(id),
    event_utc                   TEXT NOT NULL,
    pre_mid_mean                REAL,
    post_mid_mean               REAL,
    price_reaction              REAL,
    unexplained_drift           REAL,               -- drift minus reaction at E2 only
    is_significant              INTEGER,            -- 0/1
    lag_seconds                 INTEGER,
    lag_status                  TEXT,               -- 'MEASURED' | 'NO_REACTION' | 'UNKNOWN'
    pre_window_snapshot_count   INTEGER,
    post_window_snapshot_count  INTEGER,
    created_at                  TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now'))
);

-- -----------------------------------------------------------------------
-- Market resolution (captures final outcome)
-- -----------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS market_resolutions (
    id                      INTEGER PRIMARY KEY AUTOINCREMENT,
    condition_id            TEXT NOT NULL REFERENCES markets(condition_id) UNIQUE,
    resolved_outcome        TEXT,                   -- 'YES' | 'NO' | 'UNKNOWN'
    resolved_at_utc         TEXT,
    resolution_price        REAL,                   -- final settlement price (1.0 or 0.0)
    resolution_notes        TEXT,
    confirmed_by            TEXT,                   -- 'system' or analyst name
    created_at              TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
    source_url              TEXT
);

-- -----------------------------------------------------------------------
-- Pipeline audit
-- -----------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS pipeline_runs (
    id                      INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id                  TEXT NOT NULL DEFAULT (lower(hex(randomblob(16)))),
    started_at              TEXT NOT NULL,
    finished_at             TEXT,
    status                  TEXT NOT NULL,          -- 'RUNNING'|'SUCCESS'|'PARTIAL'|'FAILED'
    markets_checked         INTEGER,
    markets_blocked         INTEGER,
    errors_count            INTEGER,
    error_summary           TEXT,
    created_at              TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now'))
);

-- Failures and informational pipeline events are separate tables.
CREATE TABLE IF NOT EXISTS parse_failures (
    id                      INTEGER PRIMARY KEY AUTOINCREMENT,
    pipeline_run_id         INTEGER REFERENCES pipeline_runs(id),
    condition_id            TEXT,
    table_name              TEXT NOT NULL,
    field_name              TEXT NOT NULL,
    failure_type            TEXT NOT NULL,
    failure_detail          TEXT,
    blocking                INTEGER NOT NULL,       -- 0/1
    resolved                INTEGER NOT NULL DEFAULT 0,
    resolved_by             TEXT,
    resolved_at             TEXT,
    created_at              TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now'))
);

CREATE TABLE IF NOT EXISTS pipeline_events (
    id                      INTEGER PRIMARY KEY AUTOINCREMENT,
    pipeline_run_id         INTEGER REFERENCES pipeline_runs(id),
    condition_id            TEXT,
    event_type              TEXT NOT NULL,          -- 'FORECAST_UPDATE_DETECTED', 'MARKET_RESOLVED', etc.
    event_detail            TEXT,
    created_at              TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now'))
);

-- -----------------------------------------------------------------------
-- Indexes
-- -----------------------------------------------------------------------

CREATE INDEX IF NOT EXISTS idx_forecast_values_run_valid
    ON forecast_values (forecast_run_id, valid_utc);

CREATE INDEX IF NOT EXISTS idx_price_snapshots_market_time
    ON price_snapshots (condition_id, snapshot_utc);

CREATE INDEX IF NOT EXISTS idx_trades_market_time
    ON trades (condition_id, trade_utc);

CREATE INDEX IF NOT EXISTS idx_observations_station_time
    ON observations (station_id, observation_utc);

CREATE INDEX IF NOT EXISTS idx_parse_failures_condition
    ON parse_failures (condition_id);

-- -----------------------------------------------------------------------
-- Observation day completion tracking
-- -----------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS observation_day_completions (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    station_id       TEXT NOT NULL REFERENCES station_registry(station_id),
    target_date      TEXT NOT NULL,     -- YYYY-MM-DD local date (tz of the market)
    obs_count        INTEGER NOT NULL,  -- total non-MISSING obs in the window
    distinct_hours   INTEGER NOT NULL,  -- distinct UTC hours with obs
    completed_at     TEXT NOT NULL,     -- UTC ISO-8601 when completion was declared
    completion_reason TEXT NOT NULL,    -- 'hours_complete' | 'age_fallback' | 'manual'
    created_at       TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
    UNIQUE (station_id, target_date)
);

-- Unique index on forecast_reaction_events enables idempotent materialisation
CREATE UNIQUE INDEX IF NOT EXISTS idx_fre_condition_run
    ON forecast_reaction_events (condition_id, forecast_run_id);

CREATE INDEX IF NOT EXISTS idx_fre_condition_event
    ON forecast_reaction_events (condition_id, event_utc);
"""


def setup(db_path: str) -> None:
    path = Path(db_path)
    existed = path.exists()

    conn = sqlite3.connect(db_path)
    conn.executescript(SCHEMA)
    conn.commit()
    conn.close()

    action = "Updated" if existed else "Created"
    print(f"{action}: {path.resolve()}")

    # Print table summary
    conn = sqlite3.connect(db_path)
    tables = conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name"
    ).fetchall()
    conn.close()

    print(f"Tables ({len(tables)}):")
    for (name,) in tables:
        print(f"  {name}")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--db", default=DB_DEFAULT, help=f"SQLite DB path (default: {DB_DEFAULT})")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    setup(args.db)
