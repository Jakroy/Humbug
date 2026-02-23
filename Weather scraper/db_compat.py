"""
db_compat.py — SQLite / PostgreSQL portability helpers.

Abstracts the two main dialect differences for DML:
  1. INSERT ... ON CONFLICT DO NOTHING  vs  INSERT OR IGNORE INTO  (SQLite)
  2. Parameter placeholder  %s  vs  ?  (SQLite)
  3. UTC-hour extraction from a timestamp column (strftime vs EXTRACT)

Usage
-----
    import db_compat

    db_compat.executemany_ignore(conn, "observations",
        ["station_id", "observation_utc", "temp_2m_f"],
        [("KSEA", "2026-02-22T15:00:00Z", 48.2), ...])

Notes
-----
- Does NOT handle DDL portability (CREATE TABLE syntax differs too much to abstract
  at this layer; use dialect-specific schema files if you need both).
- Postgres support requires psycopg2 (or compatible adapter) to be installed
  separately; this module does not import it.
- Connection detection is based on the class name to avoid a hard import of
  psycopg2 at the module level.
"""

import sqlite3
from datetime import datetime, timezone


# ---------------------------------------------------------------------------
# Connection dialect
# ---------------------------------------------------------------------------

def is_sqlite(conn) -> bool:
    """Return True if conn is a SQLite connection."""
    return isinstance(conn, sqlite3.Connection)


# ---------------------------------------------------------------------------
# Parameter placeholders
# ---------------------------------------------------------------------------

def ph(conn) -> str:
    """Return the single parameter placeholder for this dialect: '?' or '%s'."""
    return "?" if is_sqlite(conn) else "%s"


def phs(conn, n: int) -> str:
    """Return n comma-joined placeholders, e.g. '?,?,?' or '%s,%s,%s'."""
    p = ph(conn)
    return ", ".join([p] * n)


# ---------------------------------------------------------------------------
# Upsert helpers — INSERT ignoring conflicts
# ---------------------------------------------------------------------------

def _insert_ignore_sql(conn, table: str, cols: list[str]) -> str:
    """
    Build the correct dialect INSERT … ON CONFLICT DO NOTHING SQL.

    SQLite:   INSERT OR IGNORE INTO table (col1, col2) VALUES (?, ?)
    Postgres: INSERT INTO table (col1, col2) VALUES (%s, %s) ON CONFLICT DO NOTHING
    """
    col_list = ", ".join(cols)
    placeholders = phs(conn, len(cols))
    if is_sqlite(conn):
        return f"INSERT OR IGNORE INTO {table} ({col_list}) VALUES ({placeholders})"
    else:
        return (f"INSERT INTO {table} ({col_list}) VALUES ({placeholders}) "
                f"ON CONFLICT DO NOTHING")


def execute_ignore(conn, table: str, cols: list[str], row: tuple) -> None:
    """
    INSERT one row into table, ignoring UNIQUE/PK constraint violations.

    Compatible with both SQLite and PostgreSQL.

    Parameters
    ----------
    conn   : active database connection
    table  : table name (not parameterised; use only trusted values)
    cols   : list of column names in the same order as row
    row    : tuple of values
    """
    conn.execute(_insert_ignore_sql(conn, table, cols), row)


def executemany_ignore(conn, table: str, cols: list[str],
                       rows: list[tuple]) -> None:
    """
    INSERT multiple rows into table, ignoring UNIQUE/PK constraint violations.

    Compatible with both SQLite and PostgreSQL.

    Parameters
    ----------
    conn   : active database connection
    table  : table name (not parameterised; use only trusted values)
    cols   : list of column names in the same order as each row tuple
    rows   : list of value tuples; no-op if empty
    """
    if not rows:
        return
    conn.executemany(_insert_ignore_sql(conn, table, cols), rows)


# ---------------------------------------------------------------------------
# SQL expression helpers
# ---------------------------------------------------------------------------

def hour_utc_expr(conn, col: str) -> str:
    """
    Return a SQL expression that extracts the UTC hour (0–23) from a
    timestamp column stored as an ISO-8601 UTC string (e.g. '2026-02-22T15:30:00Z').

    SQLite:   CAST(strftime('%H', col) AS INTEGER)
    Postgres: EXTRACT(HOUR FROM col AT TIME ZONE 'UTC')::INTEGER
    """
    if is_sqlite(conn):
        return f"CAST(strftime('%H', {col}) AS INTEGER)"
    else:
        return f"EXTRACT(HOUR FROM {col} AT TIME ZONE 'UTC')::INTEGER"


# ---------------------------------------------------------------------------
# Timestamp helper (Python-side; dialect-independent)
# ---------------------------------------------------------------------------

def now_utc() -> str:
    """Return the current UTC time as an ISO-8601 string with Z suffix."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
