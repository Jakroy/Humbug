# Polymarket Weather Market — Data Ingestion & Evaluation Pipeline Specification

**Version:** 0.1
**Status:** Draft
**Purpose:** Define the data ingestion layer that populates Sections 0–4 of the evaluation
template. No trading logic. No strategy assumptions.

---

## Table of Contents

1. [Section 0 — Market Metadata](#section-0--market-metadata)
2. [Section 1 — Forecast Reality Check](#section-1--forecast-reality-check)
3. [Section 2 — Market-Implied Belief](#section-2--market-implied-belief)
4. [Section 3 — Timing & Update Sensitivity](#section-3--timing--update-sensitivity)
5. [Section 4 — Participant Behavior Inference](#section-4--participant-behavior-inference)
6. [Database Schema](#database-schema)
7. [Event Detection Logic](#event-detection-logic)
8. [Failure Modes & Safe Handling](#failure-modes--safe-handling)
9. [Supporting Future Edge Research](#supporting-future-edge-research)

---

## Section 0 — Market Metadata

**Purpose:** Record unambiguous contract facts before any forecast data is consulted.
Parsing must be deterministic and auditable.

### Required Data Sources

| Source | Endpoint | Notes |
|---|---|---|
| Polymarket Gamma API | `https://gamma-api.polymarket.com` | Human-readable metadata |
| Polymarket CLOB API | `https://clob.polymarket.com` | Token IDs, tick size, active flag |
| Polymarket Events API | `hhttps://gamma-api.polymarket.com/markets/1392014` | Parent event, resolution source |

### Fields to Extract

- `condition_id` — canonical market identifier (hex string, immutable)
- `question_raw` — full question text, stored verbatim, never modified
- `end_date_utc` — resolution deadline in UTC, ISO-8601
- `resolution_source_url` — stated resolution authority (e.g., Weather.gov station page)
- `yes_token_id` / `no_token_id` — CLOB token identifiers
- `minimum_tick_size` — smallest tradeable price increment
- `active` — boolean; stop ingestion if false and log reason

### Contract Parsing (structured extraction)

The pipeline must attempt to extract the following fields from `question_raw`. If any
field cannot be extracted with high confidence, the pipeline writes `UNKNOWN` and
**blocks all Section 1–4 computations** for that market until manually resolved.

| Parsed Field | Example Values | Failure Condition → UNKNOWN |
|---|---|---|
| `target_city` | "Phoenix, AZ" | Multiple cities mentioned |
| `target_metric` | "daily_high_temp_f" | "feels like", "index", or ambiguous phrasing |
| `threshold_value` | 110.0 | Non-numeric or range ("90–95°F") |
| `threshold_direction` | "above" / "below" | Missing or ambiguous |
| `target_date_local` | "2024-07-04" | Multiple dates or relative dates |
| `target_timezone` | "America/Phoenix" | Not inferable from city |
| `resolution_station_id` | "KPHX" | Not stated; must be manually confirmed |

Parsing is done by regex + rule-based extraction. No LLM inference in the parse step.
Every parsed record stores `parse_confidence` ∈ {HIGH, LOW, UNKNOWN} and
`parse_method` (e.g., "regex_v2", "manual_override").

---

## Section 1 — Forecast Reality Check

**Purpose:** Establish what the objective weather state is (or is forecast to be)
at the resolution time, independent of market price.

### Required Data Sources

| Source | Type | Endpoint | Notes |
|---|---|---|---|
| Open-Meteo Forecast API | Free, open | `https://api.open-meteo.com/v1/forecast` | GFS, ECMWF deterministic |
| Open-Meteo Ensemble API | Free, open | `https://ensemble-api.open-meteo.com/v1/ensemble` | 50-member ensemble |
| Open-Meteo Archive API | Free, open | `https://archive-api.open-meteo.com/v1/archive` | Historical actuals, ~5-day lag |
| NWS Forecast API | Free, gov | `https://api.weather.gov/openapi.json` | Official US forecast |
| NWS Observations API | Free, gov | `https://api.weather.gov/stations/{stationId}/observations` | ASOS/AWOS hourly obs |

**Labeling rule:** Open-Meteo and NWS are not the same as the resolution station.
Every forecast row must carry `is_resolution_source = FALSE` unless the data comes
from the exact station cited in `resolution_station_id`. Disagreement is recorded,
not hidden.

### Fields to Populate

- `forecast_temp_high_f` — deterministic model forecast of daily max at target location
- `forecast_temp_high_f_p10/p50/p90` — ensemble percentiles (if ensemble available)
- `forecast_ensemble_spread_f` — p90 minus p10 (proxy for model uncertainty)
- `nws_forecast_temp_high_f` — NWS gridpoint forecast for same valid period
- `observation_temp_high_f` — actual observed daily max (populated after resolution date)
- `observation_source_station_id` — ASOS station that produced the observation
- `observation_station_distance_km` — distance from contract city centroid to station
- `model_run_utc` — timestamp of the model run used for each forecast value

### Key Invariant

All forecast rows are snapshots in time. The pipeline must **never overwrite** a past
forecast value. Each new model run creates a new row. This prevents hindsight bias.

---

## Section 2 — Market-Implied Belief

**Purpose:** Record what the market price implies about the event probability at each
point in time. Price is not interpreted as "correct" — it is recorded as data.

### Required Data Sources

| Source | Endpoint | Notes |
|---|---|---|
| Polymarket CLOB API — Order Book | `https://clob.polymarket.com/book?token_id={yes_token_id}` | Live L2 order book |
| Polymarket CLOB API — Trades | `https://clob.polymarket.com/trades?market={condition_id}` | Historical trade stream |
| Polymarket CLOB API — Last Trade Price | Derived from trades endpoint | Fallback if no active book |

### Fields to Populate

- `mid_price` — (best_bid + best_ask) / 2 at snapshot time
- `best_bid` / `best_ask` — top-of-book prices
- `bid_ask_spread` — best_ask minus best_bid
- `spread_bps` — spread as fraction of mid_price × 10,000
- `book_depth_bid_100` — total liquidity on bid side within 1.00 of best bid (in USDC)
- `book_depth_ask_100` — same for ask side
- `last_trade_price` — price of most recent trade
- `last_trade_utc` — timestamp of most recent trade
- `snapshot_utc` — wall-clock time this snapshot was recorded

**Staleness flag:** If `last_trade_utc` is more than 3 hours before `snapshot_utc`,
set `price_staleness = STALE`. Mid-price from a stale book is stored but flagged.

**Illiquidity flag:** If `spread_bps > 1000` (10%), set `liquidity_status = ILLIQUID`.

---

## Section 3 — Timing & Update Sensitivity

**Purpose:** Measure when forecast information enters the market and how sensitive
prices are to specific update windows.

### Required Data Sources

Same as Sections 1 and 2, joined on time. No new external sources required.

### Fields to Populate

- `market_open_utc` — time market was created on Polymarket
- `resolution_utc` — stated resolution deadline
- `days_to_resolution_at_open` — integer days from open to resolution
- `current_days_to_resolution` — computed at each snapshot
- `last_forecast_model_run_utc` — most recent forecast model run before snapshot
- `hours_since_last_model_run` — gap in hours
- `forecast_valid_window_hours` — number of hours until next scheduled model run
- `nws_next_scheduled_update_utc` — NWS issues hourly forecasts at ~00Z, 06Z, 12Z, 18Z ±15 min
- `price_change_since_last_model_run` — mid_price now minus mid_price at last model run
- `price_change_since_market_open` — mid_price now minus mid_price at open

---

## Section 4 — Participant Behavior Inference

**Purpose:** Infer aggregate participant behavior from measurable, public on-chain
signals only. No participant identity. No intent inference.

### Required Data Sources

| Source | Endpoint | Notes |
|---|---|---|
| Polymarket CLOB API — Trades | `https://clob.polymarket.com/trades?market={condition_id}` | Full trade history |
| Polymarket CLOB API — Order Book | Polled at fixed interval | Depth changes over time |

**Constraint:** All inferences are statistical aggregates from public data. The pipeline
records the raw signal (trade sizes, timing, book changes). Any interpretation is done
by the human analyst, not the pipeline.

### Fields to Populate

- `trade_count_1h` — number of trades in the last 1 hour
- `volume_usdc_1h` — USDC volume in the last 1 hour
- `volume_usdc_24h` — USDC volume in the last 24 hours
- `median_trade_size_usdc_24h` — median individual trade size
- `large_trade_count_24h` — trades above 500 USDC in last 24 hours
- `net_buy_pressure_1h` — (buy_volume - sell_volume) / total_volume in last 1 hour
  - Note: "buy" = aggressor hitting the ask; "sell" = aggressor hitting the bid
  - This requires CLOB side field; if unavailable, set to UNKNOWN
- `book_depth_change_bid_1h` — change in bid-side depth in last 1 hour
- `book_depth_change_ask_1h` — change in ask-side depth in last 1 hour
- `volume_spike_flag` — TRUE if `volume_usdc_1h` > 3× rolling 7-day hourly mean

---

## Database Schema

All tables include:
- `id` — auto-increment primary key
- `created_at` — wall-clock UTC timestamp of row insertion (set by DB, never by app)
- `source_url` — exact URL or endpoint called to produce this row

### Table: `markets`

```sql
CREATE TABLE markets (
    id                        SERIAL PRIMARY KEY,
    condition_id              TEXT NOT NULL UNIQUE,
    question_raw              TEXT NOT NULL,
    end_date_utc              TIMESTAMPTZ,
    resolution_source_url     TEXT,
    yes_token_id              TEXT,
    no_token_id               TEXT,
    minimum_tick_size         NUMERIC,
    active                    BOOLEAN,
    first_seen_utc            TIMESTAMPTZ NOT NULL,
    last_checked_utc          TIMESTAMPTZ NOT NULL,
    created_at                TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    source_url                TEXT NOT NULL
);
```

### Table: `market_contract_parse`

One row per parse attempt. Multiple rows allowed per market (manual override creates
a new row, does not delete old ones).

```sql
CREATE TABLE market_contract_parse (
    id                        SERIAL PRIMARY KEY,
    condition_id              TEXT NOT NULL REFERENCES markets(condition_id),
    target_city               TEXT,
    target_metric             TEXT,     -- e.g. 'daily_high_temp_f'
    threshold_value           NUMERIC,
    threshold_direction       TEXT,     -- 'above' | 'below' | 'UNKNOWN'
    target_date_local         DATE,
    target_timezone           TEXT,     -- IANA tz string
    resolution_station_id     TEXT,     -- ASOS station ID e.g. 'KPHX'
    parse_confidence          TEXT NOT NULL CHECK (parse_confidence IN ('HIGH','LOW','UNKNOWN')),
    parse_method              TEXT NOT NULL,  -- e.g. 'regex_v2', 'manual_override'
    parse_blocked             BOOLEAN NOT NULL DEFAULT FALSE,
    parse_block_reason        TEXT,
    parsed_by                 TEXT,     -- 'system' or analyst name
    created_at                TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    source_url                TEXT NOT NULL
);
```

### Table: `station_registry`

```sql
CREATE TABLE station_registry (
    id                        SERIAL PRIMARY KEY,
    station_id                TEXT NOT NULL UNIQUE,  -- ASOS ID e.g. 'KPHX'
    station_name              TEXT,
    latitude                  NUMERIC(9,6) NOT NULL,
    longitude                 NUMERIC(9,6) NOT NULL,
    elevation_m               NUMERIC,
    network                   TEXT,     -- 'ASOS', 'AWOS', 'MESONET'
    nws_office                TEXT,     -- e.g. 'PHX'
    nws_grid_x                INTEGER,
    nws_grid_y                INTEGER,
    created_at                TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    source_url                TEXT NOT NULL
);
```

### Table: `market_station_map`

```sql
CREATE TABLE market_station_map (
    id                        SERIAL PRIMARY KEY,
    condition_id              TEXT NOT NULL REFERENCES markets(condition_id),
    station_id                TEXT NOT NULL REFERENCES station_registry(station_id),
    is_resolution_source      BOOLEAN NOT NULL,  -- TRUE only if exact match to contract
    distance_km               NUMERIC,
    map_method                TEXT NOT NULL,  -- 'stated_in_contract', 'nearest_asos', 'manual'
    confirmed_by              TEXT,           -- NULL if unconfirmed
    created_at                TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    source_url                TEXT NOT NULL
);
```

### Table: `forecast_runs`

One row per model run, per location.

```sql
CREATE TABLE forecast_runs (
    id                        SERIAL PRIMARY KEY,
    station_id                TEXT NOT NULL REFERENCES station_registry(station_id),
    model_name                TEXT NOT NULL,   -- 'gfs', 'ecmwf', 'nws_hourly'
    model_run_utc             TIMESTAMPTZ NOT NULL,
    ingested_at               TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    is_ensemble               BOOLEAN NOT NULL DEFAULT FALSE,
    ensemble_member_count     INTEGER,         -- NULL if not ensemble
    raw_response_hash         TEXT,            -- SHA-256 of raw JSON response
    created_at                TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    source_url                TEXT NOT NULL,
    UNIQUE (station_id, model_name, model_run_utc)
);
```

### Table: `forecast_values`

One row per (forecast_run, valid_hour, variable).

```sql
CREATE TABLE forecast_values (
    id                        SERIAL PRIMARY KEY,
    forecast_run_id           INTEGER NOT NULL REFERENCES forecast_runs(id),
    valid_utc                 TIMESTAMPTZ NOT NULL,
    variable                  TEXT NOT NULL,   -- 'temp_2m_c', 'temp_2m_f', 'precip_mm', etc.
    value                     NUMERIC,         -- NULL if UNKNOWN
    p10                       NUMERIC,         -- ensemble p10, NULL if deterministic
    p50                       NUMERIC,         -- ensemble p50, NULL if deterministic
    p90                       NUMERIC,         -- ensemble p90, NULL if deterministic
    is_unknown                BOOLEAN NOT NULL DEFAULT FALSE,
    unknown_reason            TEXT,
    created_at                TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

### Table: `observations`

```sql
CREATE TABLE observations (
    id                        SERIAL PRIMARY KEY,
    station_id                TEXT NOT NULL REFERENCES station_registry(station_id),
    observation_utc           TIMESTAMPTZ NOT NULL,
    temp_2m_f                 NUMERIC,
    temp_2m_c                 NUMERIC,
    precip_1h_mm              NUMERIC,
    wind_speed_mph            NUMERIC,
    raw_metar                 TEXT,            -- verbatim METAR string if available
    quality_flag              TEXT,            -- 'OK', 'SUSPECT', 'MISSING'
    ingested_at               TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at                TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    source_url                TEXT NOT NULL,
    UNIQUE (station_id, observation_utc)
);
```

### Table: `price_snapshots`

```sql
CREATE TABLE price_snapshots (
    id                        SERIAL PRIMARY KEY,
    condition_id              TEXT NOT NULL REFERENCES markets(condition_id),
    snapshot_utc              TIMESTAMPTZ NOT NULL,
    best_bid                  NUMERIC,
    best_ask                  NUMERIC,
    mid_price                 NUMERIC,
    bid_ask_spread            NUMERIC,
    spread_bps                NUMERIC,
    book_depth_bid_100        NUMERIC,
    book_depth_ask_100        NUMERIC,
    last_trade_price          NUMERIC,
    last_trade_utc            TIMESTAMPTZ,
    price_staleness           TEXT,            -- 'OK', 'STALE'
    liquidity_status          TEXT,            -- 'OK', 'ILLIQUID'
    created_at                TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    source_url                TEXT NOT NULL
);
```

### Table: `trades`

```sql
CREATE TABLE trades (
    id                        SERIAL PRIMARY KEY,
    condition_id              TEXT NOT NULL REFERENCES markets(condition_id),
    trade_id                  TEXT NOT NULL UNIQUE,  -- Polymarket trade ID
    trade_utc                 TIMESTAMPTZ NOT NULL,
    side                      TEXT,            -- 'BUY' | 'SELL' | 'UNKNOWN'
    price                     NUMERIC NOT NULL,
    size_usdc                 NUMERIC NOT NULL,
    ingested_at               TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at                TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    source_url                TEXT NOT NULL
);
```

### Table: `behavior_snapshots`

Materialized every N minutes from `trades` and `price_snapshots`.

```sql
CREATE TABLE behavior_snapshots (
    id                        SERIAL PRIMARY KEY,
    condition_id              TEXT NOT NULL REFERENCES markets(condition_id),
    snapshot_utc              TIMESTAMPTZ NOT NULL,
    trade_count_1h            INTEGER,
    volume_usdc_1h            NUMERIC,
    volume_usdc_24h           NUMERIC,
    median_trade_size_usdc_24h NUMERIC,
    large_trade_count_24h     INTEGER,
    net_buy_pressure_1h       NUMERIC,         -- NULL if side data unavailable
    book_depth_change_bid_1h  NUMERIC,
    book_depth_change_ask_1h  NUMERIC,
    volume_spike_flag         BOOLEAN,
    rolling_hourly_mean_7d    NUMERIC,         -- denominator for spike flag
    created_at                TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

### Table: `pipeline_runs`

Execution audit log. One row per scheduled run of the ingestion loop.

```sql
CREATE TABLE pipeline_runs (
    id                        SERIAL PRIMARY KEY,
    run_id                    UUID NOT NULL DEFAULT gen_random_uuid(),
    started_at                TIMESTAMPTZ NOT NULL,
    finished_at               TIMESTAMPTZ,
    status                    TEXT NOT NULL,   -- 'RUNNING', 'SUCCESS', 'PARTIAL', 'FAILED'
    markets_checked           INTEGER,
    markets_blocked           INTEGER,
    errors_count              INTEGER,
    error_summary             TEXT,
    created_at                TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

### Table: `parse_failures`

Every UNKNOWN or blocked field must be logged here.

```sql
CREATE TABLE parse_failures (
    id                        SERIAL PRIMARY KEY,
    pipeline_run_id           INTEGER REFERENCES pipeline_runs(id),
    condition_id              TEXT,
    table_name                TEXT NOT NULL,
    field_name                TEXT NOT NULL,
    failure_type              TEXT NOT NULL,   -- see Failure Modes section
    failure_detail            TEXT,
    blocking                  BOOLEAN NOT NULL,  -- does this block downstream use?
    resolved                  BOOLEAN NOT NULL DEFAULT FALSE,
    resolved_by               TEXT,
    resolved_at               TIMESTAMPTZ,
    created_at                TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

---

## Event Detection Logic

### 3.1 Forecast Update Events

A forecast update event is defined as: a new row inserted into `forecast_runs` for a
given `(station_id, model_name)` pair where `model_run_utc` is later than the
previous maximum `model_run_utc` for that pair.

**Scheduled update windows by model:**

| Model | Schedule (UTC) | Expected lag from nominal |
|---|---|---|
| GFS (via Open-Meteo) | 00Z, 06Z, 12Z, 18Z | +90 to +180 min |
| ECMWF (via Open-Meteo) | 00Z, 12Z | +180 to +360 min |
| NWS hourly gridpoint | ~00Z, 06Z, 12Z, 18Z | +30 to +90 min |

The ingestion loop polls each source every 30 minutes. A stale detection trigger fires
if no new model run is observed within `expected_lag + 90 minutes` of the nominal
schedule time. Log as `STALE_FORECAST` in `parse_failures`.

**Event record written to `parse_failures` (type: INFO, non-blocking):**

```
table_name: forecast_runs
field_name: model_run_utc
failure_type: FORECAST_UPDATE_DETECTED
failure_detail: "New run {model_run_utc} for {model_name} at {station_id}"
blocking: FALSE
```

### 3.2 Market Price Reaction Events

For each forecast update event `E` at `event_utc`:

1. **Pre-window:** collect all `price_snapshots` in `[event_utc - 30min, event_utc)`
2. **Post-window:** collect all `price_snapshots` in `[event_utc, event_utc + 60min)`
3. Compute `pre_mid_mean` = mean of `mid_price` in pre-window
4. Compute `post_mid_mean` = mean of `mid_price` in post-window
5. Compute `price_reaction` = `post_mid_mean - pre_mid_mean`
6. Compute `abs_reaction` = absolute value of `price_reaction`

**Significance threshold:** `abs_reaction > max(0.005, 2 × pre_window_spread_mean)`
where `pre_window_spread_mean` is the mean `bid_ask_spread` in the pre-window.

This threshold is adaptive (noise floor = half the spread). It is hard-coded and
version-controlled. Do not adjust it per-market without creating a new pipeline version.

If the pre-window has fewer than 3 snapshots: event reaction = `UNKNOWN (sparse_data)`.
If the post-window has fewer than 3 snapshots: event reaction = `UNKNOWN (sparse_data)`.

### 3.3 Lag Measurement

For each significant price reaction event:

1. Find the earliest individual `trade_utc` in `trades` after `event_utc` where
   `abs(price - pre_mid_mean) > significance_threshold`
2. `lag_seconds = EXTRACT(EPOCH FROM (first_reactive_trade_utc - event_utc))`
3. If no such trade within 7200 seconds (2 hours): log `lag_seconds = NULL`,
   `lag_status = NO_REACTION`

Store in a derived table `forecast_reaction_events`:

```sql
CREATE TABLE forecast_reaction_events (
    id                        SERIAL PRIMARY KEY,
    condition_id              TEXT NOT NULL,
    forecast_run_id           INTEGER NOT NULL REFERENCES forecast_runs(id),
    event_utc                 TIMESTAMPTZ NOT NULL,
    pre_mid_mean              NUMERIC,
    post_mid_mean             NUMERIC,
    price_reaction            NUMERIC,
    is_significant            BOOLEAN,
    lag_seconds               INTEGER,
    lag_status                TEXT,   -- 'MEASURED', 'NO_REACTION', 'UNKNOWN'
    pre_window_snapshot_count INTEGER,
    post_window_snapshot_count INTEGER,
    created_at                TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

### 3.4 Drift Measurement

Drift = price movement between forecast updates not explained by a discrete event.

For each pair of consecutive forecast update events `(E1, E2)` for the same
`(condition_id, model_name)`:

- `drift = mid_price_at_E2 - mid_price_at_E1`
- `drift_not_reaction = drift - price_reaction_at_E1 - price_reaction_at_E2`

This is a residual. A non-zero residual indicates price movement from sources other
than the scheduled model updates (e.g., media coverage, liquidity rebalancing). The
pipeline records it without labeling its cause.

---

## Failure Modes & Safe Handling

### Principle

The pipeline treats any uncertain or unverifiable field as poisoned. Downstream
computations that depend on a poisoned field inherit the `UNKNOWN` status. The human
analyst must manually resolve blocking failures before any quantitative analysis
of that market proceeds.

### Enumerated Failure Modes

#### F-01: Ambiguous Contract Language

**Trigger:** Contract question cannot be mapped to a single, unambiguous value for
any field in `market_contract_parse`.

**Examples:**
- "above 90 degrees" — which unit? (F → assume Fahrenheit for US, but log as LOW confidence)
- "in Chicago" — O'Hare (KORD) or Midway (KMDW)? Station IDs differ.
- "tonight" — which hours? Not a specific date.
- "feels like" or "heat index" — not the same variable as dry-bulb temperature.

**Response:**
- Set `parse_confidence = UNKNOWN`
- Set `parse_blocked = TRUE`
- Log to `parse_failures` with `blocking = TRUE`
- **Do not proceed with Sections 1–4 for this market.**

#### F-02: Station Mismatch

**Trigger:** Nearest ASOS station is more than 50 km from the contract city centroid,
or the contract names a specific station that cannot be found in `station_registry`.

**Response:**
- Set `is_resolution_source = FALSE` on all `market_station_map` rows
- Log to `parse_failures` as `STATION_MISMATCH`, `blocking = TRUE`
- All `observation_temp_high_f` values for this market are unreliable

#### F-03: Stale Forecast

**Trigger:** No new model run detected within `expected_schedule + 90 minutes`.

**Response:**
- Continue ingesting price data
- Set `hours_since_last_model_run` to actual elapsed time
- Log to `parse_failures` as `STALE_FORECAST`, `blocking = FALSE`
- Section 1 fields that depend on current forecast are flagged `STALE`

#### F-04: Missing Ensemble Data

**Trigger:** Open-Meteo ensemble API returns an error or empty response.

**Response:**
- `forecast_temp_high_f_p10/p50/p90 = NULL`
- `forecast_ensemble_spread_f = NULL`
- Log as `MISSING_ENSEMBLE`, `blocking = FALSE`
- Only deterministic forecast retained; uncertainty fields are `UNKNOWN`

#### F-05: Illiquid Market

**Trigger:** `spread_bps > 1000` or no trade in last 3 hours.

**Response:**
- Set `liquidity_status = ILLIQUID` in `price_snapshots`
- `mid_price` is stored but all Section 2 and 4 computations carry `ILLIQUID` flag
- Section 3 reaction events during illiquid windows are tagged `UNRELIABLE`
- Do not delete or suppress these rows; they are data.

#### F-06: Observation Lag

**Trigger:** `observation_utc` for the target date is not yet available (Open-Meteo
archive has a ~5-day lag; NWS observations are near-real-time but can have QC holds).

**Response:**
- Leave `observation_temp_high_f = NULL`
- Log `OBSERVATION_PENDING`, `blocking = FALSE` (it is expected pre-resolution)
- After market resolves, re-run observation ingestion until observation is available
- After 30 days with no observation, escalate to `OBSERVATION_UNAVAILABLE`, `blocking = TRUE`

#### F-07: Polymarket API Degradation

**Trigger:** HTTP 4xx/5xx from any Polymarket endpoint.

**Response:**
- Log error to `pipeline_runs` with status `PARTIAL`
- Do not backfill or interpolate missing snapshots; leave the gap
- Log exact timestamps of gap start and end
- Gaps longer than 4 hours are flagged in `parse_failures` as `PRICE_GAP`

#### F-08: Timezone / DST Ambiguity

**Trigger:** Contract resolution date falls on a DST transition date and the contract
does not specify UTC or local time.

**Response:**
- Log as `TIMEZONE_AMBIGUOUS`, `blocking = TRUE`
- Flag both possible resolution times (standard and daylight) for manual review

---

## Supporting Future Edge Research

This ingestion layer is intentionally strategy-free. It stores facts and measurements.
The following structural decisions make future research possible without rebuilding the
pipeline:

### 9.1 Immutable Historical Record

- Forecast values are append-only. The state of forecasts at any past moment can be
  reconstructed exactly from `forecast_runs` + `forecast_values` using
  `forecast_run_id` and `created_at`.
- Price snapshots are never updated or deleted.
- `parse_failures` records every anomaly regardless of whether it was later resolved.

This allows a researcher to ask: "What did forecasts say, and what did prices say,
at exactly T-48h before resolution?" without any contamination from information
that became available after that time.

### 9.2 Separation of Measurement and Interpretation

- The pipeline stores `price_reaction` (a number).
- It does **not** store "market underreacted" or "market overreacted."
- Those labels require a reference model, which is the researcher's job.

### 9.3 Composable Event Table

`forecast_reaction_events` is a flat, joinable table. A researcher can:
- Filter by model type, lead time, or contract metric
- Join to ensemble spread to test whether uncertainty was associated with reaction size
- Join to `behavior_snapshots` to correlate reaction magnitude with volume

### 9.4 Reproducibility Fields

Every row in every table has:
- `source_url` — the exact API URL called (including query parameters)
- `created_at` — the exact insertion timestamp
- `raw_response_hash` (where applicable) — SHA-256 of the raw API response

Any computed value can be recomputed from the raw data independently.

### 9.5 What Is Not Included (and Why)

The following are explicitly absent from this pipeline:

| Omitted Element | Reason |
|---|---|
| Expected value calculations | Requires a probability model; not the pipeline's job |
| Kelly sizing or bet sizing | Trading logic; out of scope |
| "Fair value" estimates | Interpretation, not measurement |
| Sentiment from social media | Unauditable; signal quality unknown |
| Paid forecast feeds (e.g., DTN, WeatherBell) | Cost and proprietary access; use only if added explicitly with source labeling |
| Cross-market correlations | Requires multiple markets to be loaded; separate research layer |

When a researcher decides to add any of these, they build on top of this pipeline's
output tables. The pipeline itself does not change.

---

## Appendix A — Polymarket API Reference (Public Endpoints Used)

| Endpoint | Method | Auth Required | Rate Limit |
|---|---|---|---|
| `https://gamma-api.polymarket.com/markets` | GET | No | ~60 req/min |
| `https://gamma-api.polymarket.com/events` | GET | No | ~60 req/min |
| `https://clob.polymarket.com/markets` | GET | No | ~60 req/min |
| `https://clob.polymarket.com/book` | GET | No | ~120 req/min |
| `https://clob.polymarket.com/trades` | GET | No | ~120 req/min |

## Appendix B — Open-Meteo Endpoints Used

| Endpoint | Variables Used | Notes |
|---|---|---|
| `https://api.open-meteo.com/v1/forecast` | `temperature_2m_max`, `temperature_2m_min`, `precipitation_sum` | Hourly + daily; free; no auth |
| `https://ensemble-api.open-meteo.com/v1/ensemble` | `temperature_2m` (all members) | 50 members; free; include `&models=gfs_seamless` |
| `https://archive-api.open-meteo.com/v1/archive` | Same as forecast | Historical ground truth; ~5-day lag |

## Appendix C — NWS API Reference

| Endpoint | Purpose |
|---|---|
| `https://api.weather.gov/points/{lat},{lon}` | Resolve grid office + coordinates for a location |
| `https://api.weather.gov/gridpoints/{office}/{x},{y}/forecast/hourly` | Hourly NWS forecast |
| `https://api.weather.gov/stations/{stationId}/observations/latest` | Most recent ASOS observation |
| `https://api.weather.gov/stations/{stationId}/observations` | Historical observations |

**NWS rate limit:** No stated limit, but `User-Agent` header is required. Use format:
`User-Agent: (weather-pipeline/0.1, contact@yourdomain.com)`

---

*End of specification. All sections are populated by this pipeline. No trading logic
is embedded. Human analyst review is required before any Section 0 parse_blocked=TRUE
market is used in quantitative analysis.*
