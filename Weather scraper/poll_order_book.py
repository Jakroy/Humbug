"""
Section 2: CLOB order book snapshot poller.

For each HIGH confidence market in the DB:
  - Fetches the YES-token order book from Polymarket CLOB API
  - Computes snapshot fields (bid/ask, spread, depth, staleness flags)
  - Stores one price_snapshots row per market per run
  - Fetches recent trades from data-api.polymarket.com and stores new ones

Key data source facts (confirmed against live API 2026-02-23):
  - CLOB /book: public, no auth. Prices and sizes are strings.
    'timestamp' is milliseconds as a STRING. 'last_trade_price' is in YES terms.
  - CLOB /trades: 401, requires auth. Do not use.
  - data-api /trades: public, no auth. Returns both YES and NO token trades.
    Normalize to YES price using 'asset' vs yes_token_id. 'timestamp' is unix seconds int.

Market note: tail markets (below/above thresholds) often have empty bid sides.
All one-sided books are flagged ILLIQUID and stored — not suppressed.

Design: single-pass per run. Intended to be called every 5 minutes via cron
or external scheduler. Each run writes one snapshot row per market.

Usage:
    python3 poll_order_book.py
    python3 poll_order_book.py --db weather_pipeline.db --dry-run
    python3 poll_order_book.py --loop --interval 300
"""

import argparse
import sqlite3
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

DB_DEFAULT        = "weather_pipeline.db"
CLOB_BOOK_URL     = "https://clob.polymarket.com/book"
DATA_TRADES_URL   = "https://data-api.polymarket.com/trades"
USER_AGENT        = "weather-pipeline/0.1"
REQUEST_TIMEOUT   = 10
RETRY_ATTEMPTS    = 3
RETRY_DELAY_S     = 3

# How many recent trades to fetch per market per poll
TRADES_FETCH_LIMIT = 50

# Depth slice: compute depth within this distance from best price (in probability units)
# 0.05 = 5 percentage points. Also compute full-book depth per spec.
DEPTH_SLICE = 0.05

# Staleness threshold: if last trade is older than this, flag STALE
STALE_THRESHOLD_HOURS = 3

# Illiquidity threshold: spread in basis points (bps = spread / mid * 10000)
ILLIQUID_BPS = 1000  # 10%


# ---------------------------------------------------------------------------
# HTTP
# ---------------------------------------------------------------------------

def _make_session() -> requests.Session:
    s = requests.Session()
    s.headers.update({"User-Agent": USER_AGENT})
    return s


def _get(session: requests.Session, url: str,
         params: dict | None = None) -> tuple[dict | list, str]:
    """GET with retry. Returns (parsed_json, raw_text). Raises on permanent failure."""
    for attempt in range(1, RETRY_ATTEMPTS + 1):
        try:
            r = session.get(url, params=params, timeout=REQUEST_TIMEOUT)
            r.raise_for_status()
            return r.json(), r.text
        except requests.exceptions.HTTPError as exc:
            code = exc.response.status_code if exc.response is not None else 0
            if code == 401:
                raise PermissionError(f"401 Unauthorized: {url}") from exc
            if code < 500:
                raise
            print(f"    [warn] HTTP {code} attempt {attempt}/{RETRY_ATTEMPTS}: {url}",
                  file=sys.stderr)
        except requests.exceptions.RequestException as exc:
            print(f"    [warn] Request error attempt {attempt}/{RETRY_ATTEMPTS}: {exc}",
                  file=sys.stderr)
        if attempt < RETRY_ATTEMPTS:
            time.sleep(RETRY_DELAY_S)
    raise RuntimeError(f"All {RETRY_ATTEMPTS} attempts failed: {url}")


# ---------------------------------------------------------------------------
# DB queries
# ---------------------------------------------------------------------------

def get_active_markets(conn: sqlite3.Connection) -> list[dict]:
    """
    Returns all HIGH confidence, unblocked markets with token IDs.
    These are the markets we will poll each run.
    """
    rows = conn.execute("""
        SELECT
            m.condition_id,
            m.yes_token_id,
            m.no_token_id,
            p.target_city,
            p.threshold_direction,
            p.threshold_value,
            p.target_date_local
        FROM market_contract_parse p
        JOIN markets m ON m.condition_id = p.condition_id
        WHERE p.parse_confidence = 'HIGH'
          AND p.parse_blocked = 0
          AND m.active = 1
          AND m.yes_token_id IS NOT NULL
        ORDER BY p.target_city, p.threshold_value
    """).fetchall()

    cols = ["condition_id", "yes_token_id", "no_token_id",
            "target_city", "threshold_direction", "threshold_value", "target_date_local"]
    return [dict(zip(cols, row)) for row in rows]


def get_known_trade_hashes(conn: sqlite3.Connection, condition_id: str) -> set[str]:
    """Returns set of transactionHash values already stored for this market."""
    rows = conn.execute(
        "SELECT trade_id FROM trades WHERE condition_id = ?", (condition_id,)
    ).fetchall()
    return {r[0] for r in rows}


# ---------------------------------------------------------------------------
# Book snapshot computation
# ---------------------------------------------------------------------------

def _parse_levels(levels: list[dict]) -> list[tuple[float, float]]:
    """Convert [{"price": "0.01", "size": "351.53"}, ...] → [(float, float), ...]"""
    out = []
    for lvl in levels:
        try:
            out.append((float(lvl["price"]), float(lvl["size"])))
        except (KeyError, ValueError, TypeError):
            continue
    return out


def _compute_depth_usdc(levels: list[tuple[float, float]],
                         best_price: float | None,
                         threshold: float) -> float:
    """
    Total USDC value of book levels within `threshold` distance from best_price.
    USDC value of a level = price × size (price in $/share, size in shares).
    """
    if best_price is None:
        return 0.0
    return sum(p * s for p, s in levels
               if abs(p - best_price) <= threshold)


def compute_snapshot(book: dict, snapshot_utc: str) -> dict:
    """
    Derive all Section 2 fields from a raw CLOB /book response.
    All fields are typed; ambiguous values are None (never silent failures).

    Depth columns:
      book_depth_bid_100 = total bid USDC within 1.00 of best bid (= entire book per spec)
      book_depth_ask_100 = total ask USDC within 1.00 of best ask (= entire book per spec)
    These column names are inherited from the schema; the "100" refers to the spec's
    notation for "within $1.00" which covers the full 0–1 probability range.

    Also computed internally (for completeness in logs):
      5-cent depth slice = depth within 0.05 of best
    """
    bids = _parse_levels(book.get("bids", []))
    asks = _parse_levels(book.get("asks", []))

    # Top of book
    best_bid: float | None = bids[0][0] if bids else None
    best_ask: float | None = asks[0][0] if asks else None

    # Last trade from book (already in YES probability terms)
    # This is the most reliable current price for Polymarket binary option markets.
    # The book bids/asks span the full 0–1 range due to AMM liquidity, so
    # (best_bid + best_ask) / 2 is not a meaningful mid for these markets.
    raw_ltp = book.get("last_trade_price")
    last_trade_price: float | None = float(raw_ltp) if raw_ltp is not None else None

    # mid_price: use last_trade_price as the primary signal.
    # Compute book mid only for markets where spread is tight enough to be meaningful.
    if best_bid is not None and best_ask is not None:
        spread     = round(best_ask - best_bid, 6)
        book_mid   = round((best_bid + best_ask) / 2, 6)
        spread_bps = round((spread / book_mid) * 10_000, 1) if book_mid > 0 else None
    else:
        spread     = None
        book_mid   = None
        spread_bps = None

    # Use last_trade_price as mid_price. Fall back to book_mid only if ltp unavailable.
    # Rationale: Polymarket AMM provides spanning liquidity at 0.001–0.999 even for
    # near-certain markets, making (bid+ask)/2 ≈ 0.50 meaningless. last_trade_price
    # reflects the actual most-recent transaction.
    if last_trade_price is not None:
        mid_price = last_trade_price
    else:
        mid_price = book_mid  # fallback only

    # Book timestamp → last_trade_utc
    raw_ts = book.get("timestamp")
    last_trade_utc: str | None = None
    if raw_ts is not None:
        try:
            ts_ms = int(raw_ts)
            last_trade_utc = datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc).strftime(
                "%Y-%m-%dT%H:%M:%SZ"
            )
        except (ValueError, TypeError, OSError):
            last_trade_utc = None

    # Staleness: compare last_trade_utc to snapshot_utc
    price_staleness = "OK"
    if last_trade_utc is None:
        price_staleness = "STALE"
    else:
        try:
            last_dt = datetime.fromisoformat(last_trade_utc.replace("Z", "+00:00"))
            snap_dt = datetime.fromisoformat(snapshot_utc.replace("Z", "+00:00"))
            age_hours = (snap_dt - last_dt).total_seconds() / 3600
            if age_hours > STALE_THRESHOLD_HOURS:
                price_staleness = "STALE"
        except ValueError:
            price_staleness = "STALE"

    # Liquidity: ILLIQUID if spread is missing, one-sided, or wide
    if spread_bps is None or spread_bps > ILLIQUID_BPS:
        liquidity_status = "ILLIQUID"
    else:
        liquidity_status = "OK"

    # Depth: full book (within 1.00 = entire range per spec)
    depth_bid_full = _compute_depth_usdc(bids, best_bid, threshold=1.00)
    depth_ask_full = _compute_depth_usdc(asks, best_ask, threshold=1.00)

    # Depth: 5-cent slice (logged, not stored separately)
    depth_bid_5c = _compute_depth_usdc(bids, best_bid, threshold=DEPTH_SLICE)
    depth_ask_5c = _compute_depth_usdc(asks, best_ask, threshold=DEPTH_SLICE)

    return {
        "snapshot_utc":       snapshot_utc,
        "best_bid":           best_bid,
        "best_ask":           best_ask,
        "mid_price":          mid_price,
        "bid_ask_spread":     spread,
        "spread_bps":         spread_bps,
        "book_depth_bid_100": round(depth_bid_full, 4),
        "book_depth_ask_100": round(depth_ask_full, 4),
        "last_trade_price":   last_trade_price,
        "last_trade_utc":     last_trade_utc,
        "price_staleness":    price_staleness,
        "liquidity_status":   liquidity_status,
        # Internal only — for terminal display
        "_depth_bid_5c":      round(depth_bid_5c, 2),
        "_depth_ask_5c":      round(depth_ask_5c, 2),
        "_bid_levels":        len(bids),
        "_ask_levels":        len(asks),
    }


# ---------------------------------------------------------------------------
# Trade normalization
# ---------------------------------------------------------------------------

def normalize_trade(raw: dict, yes_token_id: str, no_token_id: str) -> dict | None:
    """
    Normalize a data-api trade to YES-equivalent price and side.

    data-api returns trades of whichever token was traded (YES or NO).
    We want every trade stored with:
      price = YES-equivalent price (0–1)
      side  = 'BUY' if buyer gained YES exposure, 'SELL' if they lost it

    Logic:
      If asset == yes_token_id:
        BUY YES  → side=BUY,  price=raw_price
        SELL YES → side=SELL, price=raw_price
      If asset == no_token_id:
        BUY NO   → side=SELL, price=1-raw_price  (buying NO = selling YES exposure)
        SELL NO  → side=BUY,  price=1-raw_price  (selling NO = buying YES exposure)
      If asset matches neither:
        Return None (log and skip — unexpected token)

    size_usdc = raw_price × raw_size (USDC paid regardless of token direction)
    trade_id  = transactionHash (unique per on-chain fill)
    trade_utc = ISO-8601 UTC from unix seconds integer
    """
    try:
        asset      = str(raw.get("asset", ""))
        raw_side   = str(raw.get("side", "")).upper()
        raw_price  = float(raw["price"])
        raw_size   = float(raw["size"])
        tx_hash    = str(raw.get("transactionHash", ""))
        ts_unix    = int(raw["timestamp"])
    except (KeyError, ValueError, TypeError):
        return None

    if not tx_hash:
        return None

    trade_utc = datetime.fromtimestamp(ts_unix, tz=timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )
    size_usdc = round(raw_price * raw_size, 6)

    if asset == yes_token_id:
        yes_price = raw_price
        yes_side  = raw_side  # BUY or SELL YES directly
    elif asset == no_token_id:
        yes_price = round(1.0 - raw_price, 6)
        yes_side  = "SELL" if raw_side == "BUY" else "BUY"
    else:
        return None  # Unknown token — skip

    return {
        "trade_id":  tx_hash,
        "trade_utc": trade_utc,
        "side":      yes_side,
        "price":     round(yes_price, 6),
        "size_usdc": size_usdc,
    }


# ---------------------------------------------------------------------------
# DB writes
# ---------------------------------------------------------------------------

def store_snapshot(conn: sqlite3.Connection, condition_id: str,
                   fields: dict, source_url: str, dry_run: bool) -> None:
    if dry_run:
        return
    conn.execute("""
        INSERT INTO price_snapshots
            (condition_id, snapshot_utc, best_bid, best_ask, mid_price,
             bid_ask_spread, spread_bps, book_depth_bid_100, book_depth_ask_100,
             last_trade_price, last_trade_utc, price_staleness, liquidity_status,
             source_url)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, (
        condition_id,
        fields["snapshot_utc"],
        fields["best_bid"],
        fields["best_ask"],
        fields["mid_price"],
        fields["bid_ask_spread"],
        fields["spread_bps"],
        fields["book_depth_bid_100"],
        fields["book_depth_ask_100"],
        fields["last_trade_price"],
        fields["last_trade_utc"],
        fields["price_staleness"],
        fields["liquidity_status"],
        source_url,
    ))
    conn.commit()


def store_new_trades(conn: sqlite3.Connection, condition_id: str,
                     normalized: list[dict], source_url: str,
                     dry_run: bool) -> int:
    """Insert only trades not already in DB. Returns count of new rows."""
    known = get_known_trade_hashes(conn, condition_id)
    new   = [t for t in normalized if t["trade_id"] not in known]
    if not new or dry_run:
        return len(new)  # return count even in dry-run for display

    conn.executemany("""
        INSERT OR IGNORE INTO trades
            (condition_id, trade_id, trade_utc, side, price, size_usdc, source_url)
        VALUES (?, ?, ?, ?, ?, ?, ?)
    """, [
        (condition_id, t["trade_id"], t["trade_utc"], t["side"],
         t["price"], t["size_usdc"], source_url)
        for t in new
    ])
    conn.commit()
    return len(new)


# ---------------------------------------------------------------------------
# Single poll pass
# ---------------------------------------------------------------------------

def run_poll(conn: sqlite3.Connection, session: requests.Session,
             dry_run: bool) -> dict:
    """
    One complete poll pass: snapshot + trades for every active market.
    Returns summary statistics.
    """
    snapshot_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    markets      = get_active_markets(conn)

    if not markets:
        print("No HIGH confidence markets in DB. Run load_markets.py first.")
        return {"markets": 0, "snapshots": 0, "new_trades": 0, "errors": 0}

    print(f"Polling {len(markets)} markets at {snapshot_utc}"
          + (" [DRY RUN]" if dry_run else ""))

    snapshots_ok = 0
    new_trades   = 0
    errors       = []

    for mkt in markets:
        cid        = mkt["condition_id"]
        yes_token  = mkt["yes_token_id"]
        no_token   = mkt["no_token_id"]
        label      = f"{mkt['target_city'].title()} {mkt['threshold_direction']} {mkt['threshold_value']}°F"

        # --- Order book snapshot ---
        book_url = f"{CLOB_BOOK_URL}?token_id={yes_token}"
        try:
            book_data, _ = _get(session, CLOB_BOOK_URL, params={"token_id": yes_token})
            snap = compute_snapshot(book_data, snapshot_utc)
            store_snapshot(conn, cid, snap, book_url, dry_run)
            snapshots_ok += 1

            # Terminal line
            mid  = f"{snap['mid_price']:.3f}" if snap["mid_price"] is not None else "None"
            bid  = f"{snap['best_bid']:.3f}" if snap["best_bid"] is not None else "----"
            ask  = f"{snap['best_ask']:.3f}" if snap["best_ask"] is not None else "----"
            bps  = f"{snap['spread_bps']:.0f}" if snap["spread_bps"] is not None else "  --"
            liq  = snap["liquidity_status"]
            stale= " STALE" if snap["price_staleness"] == "STALE" else ""
            print(f"  {label:<30}  mid={mid}  bid={bid}  ask={ask}  "
                  f"spread={bps}bps  {liq}{stale}"
                  f"  book={snap['_bid_levels']}×{snap['_ask_levels']} levels"
                  f"  depth5c=${snap['_depth_bid_5c']:.0f}/${snap['_depth_ask_5c']:.0f}")

        except Exception as exc:
            msg = f"  [error] Book fetch failed for {label}: {exc}"
            print(msg, file=sys.stderr)
            errors.append(msg)

        # --- Trades ---
        trades_url = f"{DATA_TRADES_URL}?market={cid}&limit={TRADES_FETCH_LIMIT}"
        try:
            raw_trades, _ = _get(session, DATA_TRADES_URL,
                                  params={"market": cid, "limit": TRADES_FETCH_LIMIT})
            if not isinstance(raw_trades, list):
                raise ValueError(f"Unexpected trades response type: {type(raw_trades)}")

            normalized = []
            skipped    = 0
            for raw in raw_trades:
                t = normalize_trade(raw, yes_token, no_token)
                if t:
                    normalized.append(t)
                else:
                    skipped += 1

            n_new = store_new_trades(conn, cid, normalized, trades_url, dry_run)
            new_trades += n_new
            if n_new > 0 or skipped > 0:
                print(f"    trades: {n_new} new  ({skipped} skipped unknown token)")

        except Exception as exc:
            msg = f"  [error] Trades fetch failed for {label}: {exc}"
            print(msg, file=sys.stderr)
            # Trades failure is non-blocking — snapshot was already stored

        time.sleep(0.15)  # be polite to APIs between markets

    return {
        "markets":    len(markets),
        "snapshots":  snapshots_ok,
        "new_trades": new_trades,
        "errors":     len(errors),
    }


# ---------------------------------------------------------------------------
# DB sanity check
# ---------------------------------------------------------------------------

def print_db_summary(conn: sqlite3.Connection) -> None:
    rows = conn.execute("""
        SELECT
            p.target_city,
            p.threshold_direction,
            p.threshold_value,
            COUNT(ps.id)           AS snapshots,
            MAX(ps.snapshot_utc)   AS latest,
            MIN(ps.mid_price)      AS min_mid,
            MAX(ps.mid_price)      AS max_mid,
            (SELECT COUNT(*) FROM trades t WHERE t.condition_id = m.condition_id) AS trade_count
        FROM market_contract_parse p
        JOIN markets m ON m.condition_id = p.condition_id
        LEFT JOIN price_snapshots ps ON ps.condition_id = m.condition_id
        WHERE p.parse_confidence = 'HIGH' AND p.parse_blocked = 0
        GROUP BY m.condition_id
        ORDER BY p.target_city, p.threshold_value
    """).fetchall()

    print(f"\n{'─'*85}")
    print(f"{'City':<14} {'Dir':<6} {'Thresh':>6}  {'Snaps':>5}  {'Latest snapshot':19}  "
          f"{'Mid range':14}  {'Trades':>6}")
    print(f"{'─'*85}")
    for city, direction, thresh, n_snaps, latest, min_mid, max_mid, n_trades in rows:
        latest_s = latest[:19] if latest else "none"
        mid_s    = f"{min_mid:.3f}–{max_mid:.3f}" if min_mid is not None else "  none"
        print(f"{city.title():<14} {direction:<6} {thresh:>6.1f}°F  {n_snaps:>5}  "
              f"{latest_s}  {mid_s:<14}  {n_trades:>6}")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--db",       default=DB_DEFAULT,
                        help=f"SQLite DB path (default: {DB_DEFAULT})")
    parser.add_argument("--dry-run",  action="store_true",
                        help="Fetch data but do not write to DB")
    parser.add_argument("--loop",     action="store_true",
                        help="Run continuously at --interval seconds")
    parser.add_argument("--interval", type=int, default=300,
                        help="Polling interval in seconds when using --loop (default: 300)")
    parser.add_argument("--summary",  action="store_true",
                        help="Print DB summary after each run")
    return parser.parse_args()


def main() -> None:
    args = parse_args()

    if not Path(args.db).exists():
        print(f"[error] Database not found: {args.db}")
        print("Run: python3 setup_db.py && python3 load_markets.py")
        sys.exit(1)

    conn    = sqlite3.connect(args.db)
    session = _make_session()

    if args.loop:
        print(f"Loop mode: polling every {args.interval}s. Ctrl-C to stop.\n")
        run_number = 0
        while True:
            run_number += 1
            print(f"\n{'━'*60}")
            print(f"Run #{run_number}")
            stats = run_poll(conn, session, args.dry_run)
            print(f"  → {stats['snapshots']}/{stats['markets']} snapshots  "
                  f"{stats['new_trades']} new trades  "
                  f"{stats['errors']} errors")
            if args.summary:
                print_db_summary(conn)
            try:
                time.sleep(args.interval)
            except KeyboardInterrupt:
                print("\nStopped.")
                break
    else:
        stats = run_poll(conn, session, args.dry_run)
        print(f"\nDone: {stats['snapshots']}/{stats['markets']} snapshots  "
              f"{stats['new_trades']} new trades  "
              f"{stats['errors']} errors")
        if args.summary:
            print_db_summary(conn)

    conn.close()


if __name__ == "__main__":
    main()
