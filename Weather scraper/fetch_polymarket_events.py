"""
Polymarket weather events ingestion — Section 0 + live price snapshot.

Pulls all weather-tagged events from the Gamma API, extracts market metadata
and current price state, and writes timestamped JSON output.

No trading logic. No interpretation. Records only.

Usage:
    python3 fetch_polymarket_events.py
    python3 fetch_polymarket_events.py --tag weather --limit 100 --out events.json
"""

import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

GAMMA_EVENTS_URL = "https://gamma-api.polymarket.com/events"
USER_AGENT       = "weather-pipeline/0.1 (research; contact: local)"
REQUEST_TIMEOUT  = 15   # seconds per HTTP call
PAGE_LIMIT       = 100  # max results per page (API max)
RETRY_ATTEMPTS   = 3
RETRY_DELAY_S    = 5


# ---------------------------------------------------------------------------
# HTTP helpers
# ---------------------------------------------------------------------------

def _make_session() -> requests.Session:
    session = requests.Session()
    session.headers.update({"User-Agent": USER_AGENT})
    return session


def _get_with_retry(session: requests.Session, url: str, params: dict) -> dict | list:
    """GET with simple retry on transient errors. Raises on permanent failure."""
    for attempt in range(1, RETRY_ATTEMPTS + 1):
        try:
            resp = session.get(url, params=params, timeout=REQUEST_TIMEOUT)
            resp.raise_for_status()
            return resp.json()
        except requests.exceptions.HTTPError as exc:
            # 4xx errors are not retryable
            if exc.response is not None and exc.response.status_code < 500:
                raise
            print(f"  [warn] HTTP error on attempt {attempt}/{RETRY_ATTEMPTS}: {exc}",
                  file=sys.stderr)
        except requests.exceptions.RequestException as exc:
            print(f"  [warn] Request error on attempt {attempt}/{RETRY_ATTEMPTS}: {exc}",
                  file=sys.stderr)
        if attempt < RETRY_ATTEMPTS:
            time.sleep(RETRY_DELAY_S)
    raise RuntimeError(f"All {RETRY_ATTEMPTS} attempts failed for {url} params={params}")


# ---------------------------------------------------------------------------
# Pagination
# ---------------------------------------------------------------------------

def fetch_all_events(session: requests.Session, tag: str, extra_params: dict) -> list[dict]:
    """
    Page through the events endpoint and return all results.
    The Gamma API uses offset-based pagination.
    """
    all_events = []
    offset = 0

    while True:
        params = {
            "tag_slug": tag,
            "limit": PAGE_LIMIT,
            "offset": offset,
            **extra_params,
        }
        print(f"  Fetching offset={offset} ...", end=" ", flush=True)
        page = _get_with_retry(session, GAMMA_EVENTS_URL, params)

        if not isinstance(page, list):
            raise ValueError(f"Unexpected response type: {type(page)} — expected list")

        print(f"{len(page)} events")

        if not page:
            break  # empty page = end of results

        all_events.extend(page)

        if len(page) < PAGE_LIMIT:
            break  # partial page = last page

        offset += PAGE_LIMIT
        time.sleep(0.2)  # be polite to the API

    return all_events


# ---------------------------------------------------------------------------
# Field extraction (Section 0 + live price state)
# ---------------------------------------------------------------------------

def _parse_clob_token_ids(raw: str | list | None) -> tuple[str | None, str | None]:
    """
    clobTokenIds arrives as a JSON string like '["abc","def"]' or as a list.
    Returns (yes_token_id, no_token_id). Returns (None, None) on failure.
    """
    if raw is None:
        return None, None
    try:
        if isinstance(raw, str):
            tokens = json.loads(raw)
        else:
            tokens = raw
        if isinstance(tokens, list) and len(tokens) >= 2:
            return tokens[0], tokens[1]
    except (json.JSONDecodeError, IndexError):
        pass
    return None, None


def _parse_outcome_prices(raw: str | list | None) -> tuple[float | None, float | None]:
    """
    outcomePrices arrives as '["0.72","0.28"]' or as a list.
    Returns (yes_price, no_price) as floats. Returns (None, None) on failure.
    """
    if raw is None:
        return None, None
    try:
        if isinstance(raw, str):
            prices = json.loads(raw)
        else:
            prices = raw
        if isinstance(prices, list) and len(prices) >= 2:
            return float(prices[0]), float(prices[1])
    except (json.JSONDecodeError, ValueError, IndexError):
        pass
    return None, None


def extract_market_record(event: dict, market: dict, ingested_at: str) -> dict:
    """
    Produce a flat, typed record for one market within one event.
    Every field is explicitly present. Unknown/missing fields are None.
    No inference or interpretation.
    """
    yes_token_id, no_token_id = _parse_clob_token_ids(market.get("clobTokenIds"))
    yes_price, no_price = _parse_outcome_prices(market.get("outcomePrices"))

    # best_bid / best_ask may be numeric or string or None
    def _to_float(v) -> float | None:
        try:
            return float(v) if v is not None else None
        except (ValueError, TypeError):
            return None

    return {
        # --- Section 0: market identity ---
        "ingested_at":            ingested_at,
        "event_id":               event.get("id"),
        "event_slug":             event.get("slug"),
        "event_title":            event.get("title"),
        "event_category":         event.get("category"),
        "event_tags":             [t.get("slug") for t in (event.get("tags") or [])],
        "event_start_date":       event.get("startDate"),
        "event_end_date":         event.get("endDate"),
        "event_active":           event.get("active"),
        "event_closed":           event.get("closed"),
        "event_archived":         event.get("archived"),
        "event_resolution_source": event.get("resolutionSource"),

        # --- Section 0: market contract ---
        "condition_id":           market.get("conditionId"),
        "question_raw":           market.get("question"),
        "market_slug":            market.get("slug"),
        "market_type":            market.get("marketType"),
        "end_date_iso":           market.get("endDateIso"),
        "start_date_iso":         market.get("startDateIso"),
        "resolution_source":      market.get("resolutionSource"),
        "market_active":          market.get("active"),
        "market_closed":          market.get("closed"),
        "market_archived":        market.get("archived"),

        # --- Section 0: token identifiers ---
        "yes_token_id":           yes_token_id,
        "no_token_id":            no_token_id,

        # --- Section 2: live price snapshot ---
        "yes_price":              yes_price,         # from outcomePrices[0]
        "no_price":               no_price,          # from outcomePrices[1]
        "best_bid":               _to_float(market.get("bestBid")),
        "best_ask":               _to_float(market.get("bestAsk")),
        "last_trade_price":       _to_float(market.get("lastTradePrice")),
        "spread":                 _to_float(market.get("spread")),
        "one_day_price_change":   _to_float(market.get("oneDayPriceChange")),
        "one_hour_price_change":  _to_float(market.get("oneHourPriceChange")),
        "one_week_price_change":  _to_float(market.get("oneWeekPriceChange")),

        # --- Section 4: volume / liquidity (behavior proxies) ---
        "liquidity":              _to_float(market.get("liquidity")),
        "volume":                 _to_float(market.get("volume")),
        "volume_24hr":            _to_float(market.get("volume24hr")),
        "volume_1wk":             _to_float(market.get("volume1wk")),
        "volume_1mo":             _to_float(market.get("volume1mo")),
    }


def flatten_events(events: list[dict], ingested_at: str) -> list[dict]:
    """
    Flatten a list of events into a list of market-level records.
    One record per market (binary market = 1 record; scalar = multiple outcomes).
    """
    records = []
    for event in events:
        markets = event.get("markets") or []
        if not markets:
            # Event with no markets — record the event shell only
            records.append({
                "ingested_at":  ingested_at,
                "event_id":     event.get("id"),
                "event_title":  event.get("title"),
                "condition_id": None,
                "question_raw": None,
                "_note":        "event has no markets",
            })
            continue
        for market in markets:
            records.append(extract_market_record(event, market, ingested_at))
    return records


# ---------------------------------------------------------------------------
# Output
# ---------------------------------------------------------------------------

def write_output(records: list[dict], out_path: Path, ingested_at: str) -> None:
    payload = {
        "ingested_at":   ingested_at,
        "record_count":  len(records),
        "source":        GAMMA_EVENTS_URL,
        "records":       records,
    }
    out_path.write_text(json.dumps(payload, indent=2, default=str))
    print(f"\nWrote {len(records)} records to {out_path}")


def print_summary(records: list[dict]) -> None:
    print("\n--- Summary ---")
    print(f"Total markets: {len(records)}")

    active   = [r for r in records if r.get("market_active") is True]
    closed   = [r for r in records if r.get("market_closed") is True]
    archived = [r for r in records if r.get("market_archived") is True]
    print(f"  Active:   {len(active)}")
    print(f"  Closed:   {len(closed)}")
    print(f"  Archived: {len(archived)}")

    priced = [r for r in records if r.get("yes_price") is not None]
    print(f"  With price data: {len(priced)}")

    if priced:
        print("\n  Sample active markets:")
        shown = 0
        for r in records:
            if r.get("market_active") and r.get("yes_price") is not None:
                q = (r.get("question_raw") or "")[:80]
                print(f"    [{r['yes_price']:.2f} YES] {q}")
                shown += 1
                if shown >= 5:
                    break


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--tag",    default="weather",
                        help="Gamma API tag_slug to filter events (default: weather)")
    parser.add_argument("--limit",  type=int, default=500,
                        help="Max total events to fetch (default: 500)")
    parser.add_argument("--active", action="store_true", default=False,
                        help="Only return active=true events")
    parser.add_argument("--open",   action="store_true", default=False,
                        help="Only return currently open markets (closed=false, archived=false)")
    parser.add_argument("--out",    default=None,
                        help="Output JSON file path (default: events_YYYYMMDD_HHMMSS.json)")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    ingested_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    out_path = Path(args.out) if args.out else Path(f"events_{ingested_at.replace(':','').replace('-','')[:15]}.json")

    extra_params: dict = {}
    if args.active:
        extra_params["active"] = "true"
    if args.open:
        extra_params["closed"]   = "false"
        extra_params["archived"] = "false"

    print(f"Polymarket events ingestion")
    print(f"  Tag:         {args.tag}")
    print(f"  Active only: {args.active}")
    print(f"  Max events:  {args.limit}")
    print(f"  Output:      {out_path}")
    print(f"  Timestamp:   {ingested_at}\n")

    session = _make_session()

    try:
        events = fetch_all_events(session, tag=args.tag, extra_params=extra_params)
    except Exception as exc:
        print(f"\n[error] Failed to fetch events: {exc}", file=sys.stderr)
        sys.exit(1)

    # Respect the user-specified limit
    if len(events) > args.limit:
        print(f"  Trimming to {args.limit} events (fetched {len(events)})")
        events = events[:args.limit]

    records = flatten_events(events, ingested_at)
    write_output(records, out_path, ingested_at)
    print_summary(records)


if __name__ == "__main__":
    main()
