"""
scheduler.py — Pipeline orchestrator for Polymarket weather data ingestion.

Runs five jobs on independent cadences. No trading logic. No order placement.

Jobs:
  orderbook     — poll_order_book.run_poll()          default: every 300s
  forecast      — Open-Meteo GFS forecast ingestion   default: every 1800s
  metadata      — Gamma API market metadata refresh   default: every 21600s
  observations  — NWS ASOS historical obs ingestion   default: every 3600s
  reactions     — Section 3 forecast_reaction_events  default: every 3600s

Each job runs in its own thread so slow forecast ingestion never blocks
frequent orderbook polling. Each thread opens its own SQLite connection
(WAL mode allows concurrent access). The main thread handles shutdown signals.

Reliability features:
  • Exponential backoff + jitter inside each HTTP call (in existing job modules)
  • Per-job circuit breaker: N consecutive failures → OPEN state → cooldown → retry
  • Graceful shutdown (SIGINT/SIGTERM): finish in-flight job, flush logs, close DB cleanly
  • Structured JSONL logging with run_id correlation across all job log entries
  • Gap detection: if a job runs >2× late, writes non-blocking entry to parse_failures
  • Idempotency: jobs are safe to restart; UNIQUE constraints prevent duplicate rows

Rate limiting: delegated to existing job modules. Each already has per-call sleeps
(0.15–0.3s). The scheduler enforces only the inter-run interval. Adding per-domain
token buckets is deferred until API throttling errors are observed in production.

Usage:
    python3 scheduler.py
    python3 scheduler.py --orderbook-interval 60 --log-format human --summary
    python3 scheduler.py --dry-run
    python3 scheduler.py --forecast-interval 1800 --metadata-interval 21600 --log-file pipeline.log

Environment variables (CLI flags override):
    PIPELINE_DB                    SQLite DB path (default: weather_pipeline.db)
    PIPELINE_ORDERBOOK_INTERVAL    seconds (default: 300)
    PIPELINE_FORECAST_INTERVAL     seconds (default: 1800)
    PIPELINE_METADATA_INTERVAL     seconds (default: 21600)
    PIPELINE_OBS_INTERVAL          seconds (default: 3600)
    PIPELINE_REACTIONS_INTERVAL    seconds (default: 3600)
"""

import argparse
import dataclasses
import hashlib
import json
import os
import signal
import sqlite3
import sys
import threading
import time
import traceback
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Optional

import requests

# ---------------------------------------------------------------------------
# Job module imports — scheduler degrades gracefully if a module is missing
# ---------------------------------------------------------------------------

try:
    import poll_order_book as _pob
    _HAS_ORDERBOOK = True
except ImportError as _e:
    _HAS_ORDERBOOK = False
    print(f"[warn] poll_order_book.py not importable ({_e}); orderbook job disabled",
          file=sys.stderr)

try:
    import fetch_forecasts as _ff
    _HAS_FORECAST = True
except ImportError as _e:
    _HAS_FORECAST = False
    print(f"[warn] fetch_forecasts.py not importable ({_e}); forecast job disabled",
          file=sys.stderr)

try:
    import fetch_polymarket_events as _fpe
    import load_markets as _lm
    _HAS_METADATA = True
except ImportError as _e:
    _HAS_METADATA = False
    print(f"[warn] fetch_polymarket_events.py or load_markets.py not importable ({_e}); "
          "metadata job disabled", file=sys.stderr)

try:
    import fetch_observations as _fo
    _HAS_OBSERVATIONS = True
except ImportError as _e:
    _HAS_OBSERVATIONS = False
    print(f"[warn] fetch_observations.py not importable ({_e}); observations job disabled",
          file=sys.stderr)

try:
    import compute_reactions as _cr
    _HAS_REACTIONS = True
except ImportError as _e:
    _HAS_REACTIONS = False
    print(f"[warn] compute_reactions.py not importable ({_e}); reactions job disabled",
          file=sys.stderr)

USER_AGENT = "weather-pipeline/0.1"


# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

@dataclasses.dataclass
class Config:
    db_path:                   str   = "weather_pipeline.db"
    orderbook_interval:        int   = 300
    forecast_interval:         int   = 1800
    metadata_interval:         int   = 21600
    observations_interval:     int   = 3600   # once per hour; obs only available for past dates
    reactions_interval:        int   = 3600   # materialize forecast_reaction_events hourly
    circuit_breaker_threshold: int   = 3      # consecutive failures before OPEN
    circuit_breaker_cooldown:  int   = 300    # seconds before retrying after OPEN
    log_format:                str   = "json" # "json" | "human"
    log_file:                  Optional[str] = None
    dry_run:                   bool  = False
    summary:                   bool  = False
    session_id:                str   = dataclasses.field(
        default_factory=lambda: uuid.uuid4().hex[:12]
    )


# ---------------------------------------------------------------------------
# JobResult — returned by every job adapter function
# ---------------------------------------------------------------------------

@dataclasses.dataclass
class JobResult:
    job_name:       str
    started_at:     datetime
    finished_at:    Optional[datetime] = None
    status:         str = "RUNNING"     # RUNNING | SUCCESS | PARTIAL | FAILED
    rows_inserted:  int = 0
    errors_count:   int = 0
    duration_s:     float = 0.0
    detail:         dict = dataclasses.field(default_factory=dict)
    error_summary:  Optional[str] = None

    def finalize(self) -> "JobResult":
        self.finished_at = self.finished_at or datetime.now(timezone.utc)
        self.duration_s  = (self.finished_at - self.started_at).total_seconds()
        return self


# ---------------------------------------------------------------------------
# Circuit Breaker
# ---------------------------------------------------------------------------

class CircuitBreaker:
    """
    Per-job circuit breaker with three states:
      CLOSED   — normal operation
      OPEN     — job paused after `threshold` consecutive failures
      HALF_OPEN — one test call allowed after `cooldown_s`

    Thread-safe. Each job has its own instance.
    """
    CLOSED    = "CLOSED"
    OPEN      = "OPEN"
    HALF_OPEN = "HALF_OPEN"

    def __init__(self, name: str, threshold: int, cooldown_s: int):
        self.name             = name
        self.threshold        = threshold
        self.cooldown_s       = cooldown_s
        self.state            = self.CLOSED
        self.failure_count    = 0
        self._last_fail_mono  = 0.0
        self._lock            = threading.Lock()

    def allow(self) -> bool:
        with self._lock:
            if self.state == self.CLOSED:
                return True
            if self.state == self.OPEN:
                if time.monotonic() - self._last_fail_mono >= self.cooldown_s:
                    self.state = self.HALF_OPEN
                    return True
                return False
            return True  # HALF_OPEN: allow one test

    def record_success(self) -> None:
        with self._lock:
            self.failure_count = 0
            self.state         = self.CLOSED

    def record_failure(self) -> None:
        with self._lock:
            self.failure_count  += 1
            self._last_fail_mono = time.monotonic()
            if self.failure_count >= self.threshold:
                self.state = self.OPEN


# ---------------------------------------------------------------------------
# Structured logger (JSONL to file or stdout; human summary to stderr)
# ---------------------------------------------------------------------------

class PipelineLogger:
    """
    Thread-safe structured logger.
    json  mode → JSONL to stdout or --log-file
    human mode → formatted lines to stderr (easier to read during development)
    Both modes can coexist (set log_format=human to also write human lines).
    """

    def __init__(self, session_id: str, fmt: str = "json",
                 log_file: Optional[str] = None):
        self.session_id = session_id
        self.fmt        = fmt
        self._lock      = threading.Lock()
        if log_file:
            self._stream = open(log_file, "a", buffering=1, encoding="utf-8")
        else:
            self._stream = sys.stdout

    def _emit(self, level: str, event: str, job: str = "scheduler", **data: Any) -> None:
        entry = {
            "ts":         datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "level":      level,
            "session_id": self.session_id,
            "job":        job,
            "event":      event,
        }
        if data:
            entry["data"] = data

        with self._lock:
            if self.fmt == "json":
                self._stream.write(json.dumps(entry, default=str) + "\n")
                self._stream.flush()
            else:
                ts      = entry["ts"][11:19]
                data_s  = "  ".join(f"{k}={v}" for k, v in data.items()) if data else ""
                line    = f"[{ts}] {level:<5} [{job:<10}] {event}"
                if data_s:
                    line += f"  {data_s}"
                print(line, file=sys.stderr)

    def info(self,    event: str, job: str = "scheduler", **kw): self._emit("INFO",  event, job, **kw)
    def warning(self, event: str, job: str = "scheduler", **kw): self._emit("WARN",  event, job, **kw)
    def error(self,   event: str, job: str = "scheduler", **kw): self._emit("ERROR", event, job, **kw)

    def close(self) -> None:
        if self._stream not in (sys.stdout, sys.stderr):
            self._stream.close()


# ---------------------------------------------------------------------------
# DB helpers — each opens its own connection (called from multiple threads)
# ---------------------------------------------------------------------------

def _db_connect(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA journal_mode = WAL")
    return conn


def _migrate_schema(db_path: str) -> None:
    """
    Adds job_name TEXT column to pipeline_runs if not already present.
    SQLite does not support IF NOT EXISTS for ALTER TABLE ADD COLUMN,
    so we catch the OperationalError for an already-existing column.
    """
    conn = _db_connect(db_path)
    try:
        conn.execute("ALTER TABLE pipeline_runs ADD COLUMN job_name TEXT")
        conn.commit()
    except sqlite3.OperationalError:
        pass  # Column already exists — safe to ignore
    finally:
        conn.close()


def _write_run_start(db_path: str, job_name: str, started_at: datetime,
                     session_id: str) -> int:
    """Inserts a RUNNING pipeline_runs row. Returns row id for later update."""
    conn = _db_connect(db_path)
    try:
        cur = conn.execute(
            """INSERT INTO pipeline_runs
               (run_id, job_name, started_at, status)
               VALUES (?, ?, ?, 'RUNNING')""",
            (session_id, job_name,
             started_at.strftime("%Y-%m-%dT%H:%M:%SZ")),
        )
        conn.commit()
        return cur.lastrowid
    finally:
        conn.close()


def _update_run(db_path: str, row_id: int, result: JobResult) -> None:
    """Updates pipeline_runs row with final status and metrics."""
    finished = (result.finished_at or datetime.now(timezone.utc)).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )
    conn = _db_connect(db_path)
    try:
        conn.execute(
            """UPDATE pipeline_runs
               SET finished_at=?, status=?, errors_count=?, error_summary=?
               WHERE id=?""",
            (finished, result.status, result.errors_count,
             result.error_summary, row_id),
        )
        conn.commit()
    finally:
        conn.close()


def _write_gap_warning(db_path: str, job_name: str, gap_s: float,
                       interval_s: int, session_id: str) -> None:
    """
    Writes a non-blocking gap entry to parse_failures when a job runs
    more than 2× its configured interval after the previous run.
    failure_type matches the PIPELINE_SPEC taxonomy.
    """
    failure_type = {
        "orderbook": "PRICE_GAP",
        "forecast":  "STALE_FORECAST",
        "metadata":  "METADATA_GAP",
    }.get(job_name, "SCHEDULE_GAP")

    detail = (
        f"Job '{job_name}' last ran {gap_s:.0f}s ago "
        f"(interval={interval_s}s, threshold={2 * interval_s}s). "
        f"session_id={session_id}"
    )
    conn = _db_connect(db_path)
    try:
        conn.execute(
            """INSERT INTO parse_failures
               (table_name, field_name, failure_type, failure_detail, blocking)
               VALUES ('pipeline_runs', 'started_at', ?, ?, 0)""",
            (failure_type, detail),
        )
        conn.commit()
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Interruptible sleep helper
# ---------------------------------------------------------------------------

def _sleep(seconds: float, shutdown: threading.Event) -> None:
    """Sleep for `seconds` but return early if shutdown is signaled."""
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline and not shutdown.is_set():
        time.sleep(min(1.0, deadline - time.monotonic()))


# ---------------------------------------------------------------------------
# Job adapter functions
# Each takes (config, logger) and returns a JobResult.
# Each opens its own DB connection and requests.Session.
# ---------------------------------------------------------------------------

def _job_orderbook(config: Config, logger: PipelineLogger) -> JobResult:
    """
    Calls poll_order_book.run_poll() for all HIGH confidence markets.
    Writes price_snapshots + trades rows.
    """
    result = JobResult(job_name="orderbook", started_at=datetime.now(timezone.utc))

    if not _HAS_ORDERBOOK:
        result.status = "FAILED"
        result.error_summary = "poll_order_book module not importable"
        return result.finalize()

    conn    = _db_connect(config.db_path)
    session = _pob._make_session()
    try:
        stats = _pob.run_poll(conn, session, dry_run=config.dry_run)
        result.rows_inserted = stats.get("snapshots", 0) + stats.get("new_trades", 0)
        result.errors_count  = stats.get("errors", 0)
        result.detail        = stats
        result.status        = "SUCCESS" if stats.get("errors", 0) == 0 else "PARTIAL"
    except Exception as exc:
        result.status        = "FAILED"
        result.error_summary = str(exc)[:500]
        result.errors_count  = 1
        logger.error("job_exception", job="orderbook",
                     error=str(exc)[:200],
                     tb=traceback.format_exc()[-400:])
    finally:
        conn.close()

    return result.finalize()


def _job_forecast(config: Config, logger: PipelineLogger) -> JobResult:
    """
    Fetches Open-Meteo GFS forecasts for all HIGH confidence markets in the DB.
    Calls fetch_forecasts functions directly (no subprocess).
    Each (city, date) pair fetches one model run; existing runs are skipped.

    Concurrency note: currently sequential across cities with 0.2s sleep.
    Parallelising city fetches with ThreadPoolExecutor is safe to add later;
    the UNIQUE constraint on forecast_runs prevents duplicate inserts.
    """
    result = JobResult(job_name="forecast", started_at=datetime.now(timezone.utc))

    if not _HAS_FORECAST:
        result.status = "FAILED"
        result.error_summary = "fetch_forecasts module not importable"
        return result.finalize()

    conn      = _db_connect(config.db_path)
    session   = requests.Session()
    session.headers.update({"User-Agent": USER_AGENT})
    fetch_utc = datetime.now(timezone.utc)

    runs_written   = 0
    values_written = 0
    skipped        = 0
    errors         = []

    try:
        markets = _ff.get_ready_markets(conn)

        # Deduplicate: one forecast fetch per (city, date) covers all contracts for that city
        unique: dict[tuple[str, str], dict] = {}
        for m in markets:
            key = (m["target_city"], m["target_date_local"])
            if key not in unique:
                unique[key] = m

        logger.info("forecast_targets", job="forecast",
                    unique_city_date_pairs=len(unique), total_markets=len(markets))

        for (city, target_date), market in unique.items():
            coords = _ff.CITY_COORDS.get(city)
            if coords is None:
                errors.append(f"no_coords:{city}")
                continue

            lat, lon, station_id = coords

            # Register station once (cached after first run)
            if not conn.execute(
                "SELECT id FROM station_registry WHERE station_id=?", (station_id,)
            ).fetchone():
                nws_info = _ff.fetch_nws_grid_info(lat, lon, session)
                _ff.ensure_station(conn, station_id, lat, lon, nws_info,
                                   config.dry_run)
                time.sleep(0.3)

            location_id = _ff.get_or_create_forecast_location(
                conn, lat, lon,
                label=f"open-meteo-gfs-for-{station_id}",
                station_id=station_id,
                dry_run=config.dry_run,
            )

            model_run_utc = _ff.infer_gfs_model_run_utc(fetch_utc)

            try:
                om_data, raw_text, source_url = _ff.fetch_open_meteo(
                    lat, lon, target_date, session
                )
            except Exception as exc:
                errors.append(f"open_meteo:{city}:{exc!s:.80}")
                logger.warning("forecast_fetch_failed", job="forecast",
                               city=city, error=str(exc)[:120])
                continue

            raw_hash = hashlib.sha256(raw_text.encode()).hexdigest()

            if not config.dry_run and location_id is not None:
                run_id, is_new = _ff.insert_forecast_run(
                    conn, location_id, "gfs_seamless", model_run_utc,
                    raw_hash, source_url, dry_run=False,
                )
                if is_new:
                    n = _ff.insert_forecast_values(
                        conn, run_id, om_data, target_date, dry_run=False
                    )
                    runs_written   += 1
                    values_written += n
                    hi = om_data.get("daily", {}).get("temperature_2m_max", [None])[0]
                    logger.info("forecast_stored", job="forecast",
                                city=city, date=target_date,
                                high_f=hi, run_id=run_id, values=n)
                else:
                    skipped += 1
                    logger.info("forecast_skipped_existing", job="forecast",
                                city=city, model_run_utc=model_run_utc)
            else:
                runs_written += 1  # dry-run counter

            time.sleep(0.2)

        result.rows_inserted = values_written
        result.errors_count  = len(errors)
        result.detail        = {
            "unique_targets":    len(unique),
            "runs_written":      runs_written,
            "values_written":    values_written,
            "skipped_existing":  skipped,
        }
        result.status = "SUCCESS" if not errors else "PARTIAL"
        if errors:
            result.error_summary = "; ".join(errors[:5])

    except Exception as exc:
        result.status        = "FAILED"
        result.error_summary = str(exc)[:500]
        result.errors_count += 1
        logger.error("job_exception", job="forecast",
                     error=str(exc)[:200],
                     tb=traceback.format_exc()[-400:])
    finally:
        conn.close()

    return result.finalize()


def _job_metadata(config: Config, logger: PipelineLogger) -> JobResult:
    """
    Refreshes market metadata from Polymarket Gamma API.
    Fetches all open weather events, filters and parses contracts,
    then upserts markets + market_contract_parse rows.

    This job is slow (full API paginate) and runs infrequently (default 6h).
    It is safe to run concurrently with orderbook/forecast because:
      - markets.INSERT uses INSERT OR IGNORE (no overwrites)
      - market_contract_parse inserts new rows (append-only parse history)
    """
    result = JobResult(job_name="metadata", started_at=datetime.now(timezone.utc))

    if not _HAS_METADATA:
        result.status = "FAILED"
        result.error_summary = "fetch_polymarket_events or load_markets not importable"
        return result.finalize()

    session     = _fpe._make_session()
    ingested_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    try:
        logger.info("metadata_fetch_start", job="metadata")

        events = _fpe.fetch_all_events(
            session,
            tag="weather",
            extra_params={"closed": "false", "archived": "false"},
        )
        records      = _fpe.flatten_events(events, ingested_at)
        open_records = _lm.filter_markets(records)

        logger.info("metadata_fetched", job="metadata",
                    total_events=len(events),
                    total_records=len(records),
                    open_records=len(open_records))

        if not config.dry_run:
            stats = _lm.load_into_db(config.db_path, open_records, ingested_at)
        else:
            stats = {
                "inserted_markets": 0, "updated_markets": 0,
                "parse_records": len(open_records), "high_confidence": 0,
                "low_confidence": 0, "blocked": 0,
            }

        result.rows_inserted = stats.get("inserted_markets", 0) + stats.get("updated_markets", 0)
        result.errors_count  = 0
        result.detail        = stats
        result.status        = "SUCCESS"

    except Exception as exc:
        result.status        = "FAILED"
        result.error_summary = str(exc)[:500]
        result.errors_count  = 1
        logger.error("job_exception", job="metadata",
                     error=str(exc)[:200],
                     tb=traceback.format_exc()[-400:])

    return result.finalize()


def _job_observations(config: Config, logger: PipelineLogger) -> JobResult:
    """
    Fetches historical NWS ASOS observations for all past HIGH confidence markets.
    Only fetches dates that have already passed (conservative: target_date < yesterday UTC).
    Skips station+date pairs with >= 20 observations already in DB.

    Runs infrequently (default 1h) — observations only become available after
    market resolution and don't change once loaded.
    """
    result = JobResult(job_name="observations", started_at=datetime.now(timezone.utc))

    if not _HAS_OBSERVATIONS:
        result.status        = "FAILED"
        result.error_summary = "fetch_observations module not importable"
        return result.finalize()

    conn    = _db_connect(config.db_path)
    session = _fo._make_session()

    try:
        stats = _fo.run_fetch(
            conn, session,
            dry_run  = config.dry_run,
            days_back = 30,   # look back 30 days to catch any gaps
        )
        result.rows_inserted = stats.get("inserted", 0)
        result.errors_count  = stats.get("errors",   0)
        result.detail        = stats
        result.status        = "SUCCESS" if stats.get("errors", 0) == 0 else "PARTIAL"
    except Exception as exc:
        result.status        = "FAILED"
        result.error_summary = str(exc)[:500]
        result.errors_count  = 1
        logger.error("job_exception", job="observations",
                     error=str(exc)[:200],
                     tb=traceback.format_exc()[-400:])
    finally:
        conn.close()

    return result.finalize()


def _job_reactions(config: Config, logger: "PipelineLogger") -> "JobResult":
    """
    Materializes forecast_reaction_events from price snapshots + forecast runs.
    Calls compute_reactions.run_compute() for all unprocessed forecast runs
    that are older than DEFAULT_MIN_AGE minutes (ensures post-window has elapsed).

    Idempotent: already-processed (condition_id, forecast_run_id) pairs are
    skipped via the UNIQUE index on forecast_reaction_events.
    """
    result = JobResult(job_name="reactions", started_at=datetime.now(timezone.utc))

    if not _HAS_REACTIONS:
        result.status        = "FAILED"
        result.error_summary = "compute_reactions module not importable"
        return result.finalize()

    conn = _db_connect(config.db_path)

    try:
        stats = _cr.run_compute(
            conn,
            dry_run = config.dry_run,
        )
        result.rows_inserted = stats.get("reactions_written", 0)
        result.errors_count  = stats.get("errors", 0)
        result.detail        = stats
        result.status        = "SUCCESS" if stats.get("errors", 0) == 0 else "PARTIAL"
    except Exception as exc:
        result.status        = "FAILED"
        result.error_summary = str(exc)[:500]
        result.errors_count  = 1
        logger.error("job_exception", job="reactions",
                     error=str(exc)[:200],
                     tb=traceback.format_exc()[-400:])
    finally:
        conn.close()

    return result.finalize()


# ---------------------------------------------------------------------------
# Job registry
# ---------------------------------------------------------------------------

_JOB_FNS: dict[str, Callable] = {
    "orderbook":    _job_orderbook,
    "forecast":     _job_forecast,
    "metadata":     _job_metadata,
    "observations": _job_observations,
    "reactions":    _job_reactions,
}


# ---------------------------------------------------------------------------
# Job loop — runs in its own thread
# ---------------------------------------------------------------------------

def _job_loop(
    job_name:      str,
    interval_s:    int,
    config:        Config,
    logger:        PipelineLogger,
    cb:            CircuitBreaker,
    shutdown:      threading.Event,
    last_runs:     dict,          # shared {job_name: datetime}, protected by last_runs_lock
    last_runs_lock: threading.Lock,
) -> None:
    """
    Thread entry point for a single job. Runs indefinitely until shutdown is set.

    Sequence per iteration:
      1. Check circuit breaker — skip if OPEN, sleep and retry
      2. Check for schedule gap — log warning if overdue
      3. Write RUNNING row to pipeline_runs
      4. Execute job function
      5. Update circuit breaker and pipeline_runs with final status
      6. Log metrics entry
      7. Sleep (interruptible) until next scheduled run
    """
    logger.info("thread_start", job=job_name, interval_s=interval_s)
    job_fn = _JOB_FNS[job_name]

    while not shutdown.is_set():

        # 1. Circuit breaker check
        if not cb.allow():
            logger.warning("circuit_open", job=job_name,
                           failures=cb.failure_count,
                           cooldown_s=cb.cooldown_s)
            _sleep(30, shutdown)
            continue

        # 2. Gap detection
        with last_runs_lock:
            last_run_dt = last_runs.get(job_name)

        if last_run_dt is not None:
            gap_s = (datetime.now(timezone.utc) - last_run_dt).total_seconds()
            if gap_s > 2 * interval_s:
                logger.warning("schedule_gap", job=job_name,
                               gap_s=round(gap_s, 1), interval_s=interval_s)
                try:
                    _write_gap_warning(config.db_path, job_name, gap_s,
                                       interval_s, config.session_id)
                except Exception:
                    pass  # Gap warning failure must never block the job

        # 3. Write RUNNING row
        run_row_id: Optional[int] = None
        run_started = datetime.now(timezone.utc)
        if not config.dry_run:
            try:
                run_row_id = _write_run_start(
                    config.db_path, job_name, run_started, config.session_id
                )
            except Exception as exc:
                logger.warning("pipeline_run_start_failed", job=job_name,
                               error=str(exc)[:120])

        # 4. Execute job
        result: Optional[JobResult] = None
        try:
            result = job_fn(config, logger)
        except Exception as exc:
            # Defensive: job_fn should catch its own exceptions and return a FAILED
            # JobResult. This outer catch handles any unexpected exception from the
            # adapter itself.
            result = JobResult(
                job_name=job_name,
                started_at=run_started,
                status="FAILED",
                error_summary=str(exc)[:500],
                errors_count=1,
            ).finalize()
            logger.error("adapter_exception", job=job_name, error=str(exc)[:200])

        # 5. Circuit breaker + pipeline_runs update
        if result.status in ("SUCCESS", "PARTIAL"):
            cb.record_success()
            with last_runs_lock:
                last_runs[job_name] = datetime.now(timezone.utc)
        else:
            cb.record_failure()
            logger.warning("circuit_state", job=job_name,
                           state=cb.state, consecutive_failures=cb.failure_count)

        if run_row_id is not None:
            try:
                _update_run(config.db_path, run_row_id, result)
            except Exception as exc:
                logger.warning("pipeline_run_update_failed", job=job_name,
                               error=str(exc)[:120])

        # 6. Metrics log entry
        logger.info("job_complete", job=job_name,
                    status=result.status,
                    duration_s=round(result.duration_s, 2),
                    rows_inserted=result.rows_inserted,
                    errors=result.errors_count,
                    circuit=cb.state,
                    **{k: v for k, v in result.detail.items()
                       if isinstance(v, (int, float, str, bool))})

        if config.summary:
            _print_summary(result, cb)

        # 7. Sleep until next run (accounts for job execution time)
        elapsed   = (datetime.now(timezone.utc) - run_started).total_seconds()
        sleep_for = max(0.0, interval_s - elapsed)
        next_utc  = (datetime.now(timezone.utc) + timedelta(seconds=sleep_for)).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )
        logger.info("job_sleeping", job=job_name,
                    sleep_s=round(sleep_for, 1), next_run_utc=next_utc)
        _sleep(sleep_for, shutdown)

    logger.info("thread_stop", job=job_name)


# ---------------------------------------------------------------------------
# Human-readable summary (only printed when --summary is set)
# ---------------------------------------------------------------------------

def _print_summary(result: JobResult, cb: CircuitBreaker) -> None:
    ts     = datetime.now(timezone.utc).strftime("%H:%M:%S")
    status = result.status
    dur    = f"{result.duration_s:.1f}s"
    rows   = result.rows_inserted
    errs   = result.errors_count
    cbs    = cb.state
    line   = (
        f"[{ts}] {result.job_name:<10} {status:<8} "
        f"dur={dur:<7} rows={rows:<6} errors={errs:<3} circuit={cbs}"
    )
    if result.detail:
        extras = " ".join(f"{k}={v}" for k, v in result.detail.items()
                          if isinstance(v, (int, float)) and k not in ("rows_inserted",))
        line += f"  [{extras}]"
    print(line, file=sys.stderr)


# ---------------------------------------------------------------------------
# Dry-run output
# ---------------------------------------------------------------------------

def _print_dry_run_plan(config: Config) -> None:
    now = datetime.now(timezone.utc)
    print(f"\nDry-run plan — session_id={config.session_id}\n")
    print(f"  DB:    {Path(config.db_path).resolve()}")
    print(f"  Time:  {now.strftime('%Y-%m-%dT%H:%M:%SZ')} UTC\n")
    print(f"  {'Job':<12} {'Interval':>12}  {'First run':>20}  {'Module available'}")
    print(f"  {'─'*12} {'─'*12}  {'─'*20}  {'─'*16}")

    jobs = [
        ("orderbook",    config.orderbook_interval,    _HAS_ORDERBOOK),
        ("forecast",     config.forecast_interval,     _HAS_FORECAST),
        ("metadata",     config.metadata_interval,     _HAS_METADATA),
        ("observations", config.observations_interval, _HAS_OBSERVATIONS),
        ("reactions",    config.reactions_interval,    _HAS_REACTIONS),
    ]
    for name, interval, available in jobs:
        interval_s = f"{interval}s ({interval // 60}m)" if interval >= 60 else f"{interval}s"
        first_run  = now.strftime("%Y-%m-%dT%H:%M:%SZ")
        avail_s    = "yes" if available else "NO — module missing"
        print(f"  {name:<12} {interval_s:>12}  {first_run:>20}  {avail_s}")

    print(f"\n  Circuit breaker: {config.circuit_breaker_threshold} failures → "
          f"OPEN → {config.circuit_breaker_cooldown}s cooldown → HALF_OPEN")
    print(f"  Log format:      {config.log_format}")
    if config.log_file:
        print(f"  Log file:        {config.log_file}")
    print()


# ---------------------------------------------------------------------------
# CLI + config
# ---------------------------------------------------------------------------

def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--db", default=None,
                        help="SQLite DB path (env: PIPELINE_DB)")
    parser.add_argument("--orderbook-interval", type=int, default=None,
                        help="Order book poll interval in seconds (env: PIPELINE_ORDERBOOK_INTERVAL)")
    parser.add_argument("--forecast-interval", type=int, default=None,
                        help="Forecast ingestion interval in seconds (env: PIPELINE_FORECAST_INTERVAL)")
    parser.add_argument("--metadata-interval", type=int, default=None,
                        help="Metadata refresh interval in seconds (env: PIPELINE_METADATA_INTERVAL)")
    parser.add_argument("--observations-interval", type=int, default=None,
                        help="Observations fetch interval in seconds (env: PIPELINE_OBS_INTERVAL)")
    parser.add_argument("--reactions-interval", type=int, default=None,
                        help="Reaction events compute interval in seconds "
                             "(env: PIPELINE_REACTIONS_INTERVAL)")
    parser.add_argument("--circuit-breaker-threshold", type=int, default=None,
                        help="Consecutive failures before circuit opens (default: 3)")
    parser.add_argument("--circuit-breaker-cooldown", type=int, default=None,
                        help="Seconds before retrying an open circuit (default: 300)")
    parser.add_argument("--log-format", choices=["json", "human"], default=None,
                        help="Log output format (default: json)")
    parser.add_argument("--log-file", default=None,
                        help="Write JSONL logs to this file instead of stdout")
    parser.add_argument("--dry-run", action="store_true",
                        help="Print schedule plan and simulate jobs without writing to DB")
    parser.add_argument("--summary", action="store_true",
                        help="Print human-readable job summary after each run (to stderr)")
    return parser.parse_args()


def _build_config(args: argparse.Namespace) -> Config:
    """CLI flags override env vars override defaults."""
    def _get(cli_val, env_key: str, default, cast=None):
        if cli_val is not None:
            return cli_val
        env_val = os.environ.get(env_key)
        if env_val is not None:
            return cast(env_val) if cast else env_val
        return default

    return Config(
        db_path                   = _get(args.db,                        "PIPELINE_DB",                    "weather_pipeline.db"),
        orderbook_interval        = _get(args.orderbook_interval,        "PIPELINE_ORDERBOOK_INTERVAL",    300,   int),
        forecast_interval         = _get(args.forecast_interval,         "PIPELINE_FORECAST_INTERVAL",     1800,  int),
        metadata_interval         = _get(args.metadata_interval,         "PIPELINE_METADATA_INTERVAL",     21600, int),
        observations_interval     = _get(args.observations_interval,     "PIPELINE_OBS_INTERVAL",          3600,  int),
        reactions_interval        = _get(args.reactions_interval,        "PIPELINE_REACTIONS_INTERVAL",    3600,  int),
        circuit_breaker_threshold = _get(args.circuit_breaker_threshold, "PIPELINE_CB_THRESHOLD",          3,     int),
        circuit_breaker_cooldown  = _get(args.circuit_breaker_cooldown,  "PIPELINE_CB_COOLDOWN",           300,   int),
        log_format                = _get(args.log_format,                "PIPELINE_LOG_FORMAT",            "json"),
        log_file                  = _get(args.log_file,                  "PIPELINE_LOG_FILE",              None),
        dry_run                   = args.dry_run,
        summary                   = args.summary,
    )


# ---------------------------------------------------------------------------
# Graceful shutdown
# ---------------------------------------------------------------------------

def _install_signal_handlers(shutdown: threading.Event, logger: PipelineLogger) -> None:
    """
    SIGINT (Ctrl-C) and SIGTERM both set the shutdown event.
    In-flight HTTP calls and DB commits complete naturally.
    Threads check the event at the top of each loop iteration and after each sleep.
    """
    def _handler(signum, _frame):
        sig_name = signal.Signals(signum).name
        logger.info("shutdown_signal_received", signal=sig_name)
        shutdown.set()

    signal.signal(signal.SIGINT,  _handler)
    signal.signal(signal.SIGTERM, _handler)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> None:
    args   = _parse_args()
    config = _build_config(args)

    # Dry-run: print plan and exit before touching anything
    if config.dry_run:
        _print_dry_run_plan(config)
        sys.exit(0)

    # Verify DB exists
    if not Path(config.db_path).exists():
        print(f"[error] Database not found: {config.db_path}", file=sys.stderr)
        print("Run: python3 setup_db.py && python3 load_markets.py", file=sys.stderr)
        sys.exit(1)

    # Schema migration: add job_name column if missing
    _migrate_schema(config.db_path)

    # Set up logger and shutdown event
    logger   = PipelineLogger(config.session_id, config.log_format, config.log_file)
    shutdown = threading.Event()
    _install_signal_handlers(shutdown, logger)

    # Shared state for gap detection (write-protected by lock)
    last_runs:      dict         = {}
    last_runs_lock: threading.Lock = threading.Lock()

    logger.info("scheduler_start",
                session_id=config.session_id,
                db=config.db_path,
                orderbook_interval_s=config.orderbook_interval,
                forecast_interval_s=config.forecast_interval,
                metadata_interval_s=config.metadata_interval,
                observations_interval_s=config.observations_interval,
                reactions_interval_s=config.reactions_interval,
                log_format=config.log_format,
                log_file=config.log_file or "stdout")

    # Build job definitions
    job_defs = [
        ("orderbook",    config.orderbook_interval),
        ("forecast",     config.forecast_interval),
        ("metadata",     config.metadata_interval),
        ("observations", config.observations_interval),
        ("reactions",    config.reactions_interval),
    ]

    circuit_breakers = {
        name: CircuitBreaker(name, config.circuit_breaker_threshold,
                             config.circuit_breaker_cooldown)
        for name, _ in job_defs
    }

    # Start job threads
    threads: list[threading.Thread] = []
    for job_name, interval_s in job_defs:
        t = threading.Thread(
            target=_job_loop,
            name=f"job-{job_name}",
            kwargs=dict(
                job_name=job_name,
                interval_s=interval_s,
                config=config,
                logger=logger,
                cb=circuit_breakers[job_name],
                shutdown=shutdown,
                last_runs=last_runs,
                last_runs_lock=last_runs_lock,
            ),
            daemon=True,  # threads exit if main thread exits
        )
        t.start()
        threads.append(t)
        logger.info("thread_launched", job=job_name, interval_s=interval_s)

    # Main thread: wait for shutdown signal
    try:
        while not shutdown.is_set():
            time.sleep(1)
    except KeyboardInterrupt:
        shutdown.set()

    logger.info("scheduler_shutdown_wait", active_threads=sum(t.is_alive() for t in threads))

    # Wait for all job threads to finish their current run (up to 2× the longest interval)
    longest = max(interval for _, interval in job_defs)
    join_timeout = min(longest * 2, 300)  # cap at 5 minutes
    for t in threads:
        t.join(timeout=join_timeout)
        if t.is_alive():
            logger.warning("thread_did_not_stop", thread=t.name, timeout_s=join_timeout)

    logger.info("scheduler_stopped", session_id=config.session_id)
    logger.close()


if __name__ == "__main__":
    main()
