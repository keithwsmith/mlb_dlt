"""
DB connection helper for the MLB app.

Uses the same SQL Server instance as mlb_load.py, but reads/writes are
scoped to the `silver` schema (plus `dw.mlbplayers` for player bios,
per the spec). Connection settings (MSSQL_*) come from the shared .env
file, the same way pipeline.py reads them -- nothing is hard-coded here.
"""
import os
import struct
import datetime
import pyodbc
from contextlib import contextmanager

# ----------------------------------------------------------
# Connection settings come from a .env file (never hard-coded).
# Same pattern as pipeline.py and lineage_builder.py: one shared .env in
# SQL_ENV serves every project. Set DOTENV_PATH to point at a specific
# file instead.
# Requires: pip install python-dotenv
# ----------------------------------------------------------
from dotenv import load_dotenv, find_dotenv

#load_dotenv(os.environ.get("DOTENV_PATH") or find_dotenv(usecwd=False))
load_dotenv(os.environ.get("DOTENV_PATH") or r"C:\Users\Keith\PycharmProjects\SQL_ENV\.env")


def _env(name: str, default: str = None, required: bool = False) -> str:
    value = os.environ.get(name, default)
    if required and not value:
        raise RuntimeError(
            f"{name} is not set. Add it to your .env file (see .env.template)."
        )
    return value


MSSQL_DRIVER   = _env("MSSQL_DRIVER", "ODBC Driver 17 for SQL Server")
MSSQL_SERVER   = _env("MSSQL_SERVER", required=True)
MSSQL_DATABASE = _env("MSSQL_DATABASE", required=True)
MSSQL_TRUSTED  = _env("MSSQL_TRUSTED_CONNECTION", "no").strip().lower() in ("yes", "true", "1")
MSSQL_USERNAME = _env("MSSQL_USERNAME", required=not MSSQL_TRUSTED)
MSSQL_PASSWORD = _env("MSSQL_PASSWORD", required=not MSSQL_TRUSTED)
MSSQL_TRUST_CERT = _env("MSSQL_TRUST_SERVER_CERTIFICATE", "yes")

# Keys become "key=value" pairs in the ODBC connection string.
DB_CONNECTION = {
    "driver":   "{" + MSSQL_DRIVER + "}",
    "server":   MSSQL_SERVER,
    "database": MSSQL_DATABASE,
    "TrustServerCertificate": MSSQL_TRUST_CERT,
}
if MSSQL_TRUSTED:
    DB_CONNECTION["trusted_connection"] = "yes"
else:
    DB_CONNECTION["uid"] = MSSQL_USERNAME
    DB_CONNECTION["pwd"] = MSSQL_PASSWORD

CONNECTION_STRING = ";".join(f"{k}={v}" for k, v in DB_CONNECTION.items())


# pyodbc has no native support for SQL Server's DATETIMEOFFSET type (used by
# columns like silver.dim_game_details.first_pitch). Without this converter,
# reading a row containing one raises a low-level ODBC error mid-fetchall(),
# which breaks the HTTP response stream — the browser sees a raw network
# failure ("Failed to fetch") instead of a clean 500 with a real error message.
# https://github.com/mkleehammer/pyodbc/issues/134 — this converter is the
# standard fix.
SQL_SS_TIMESTAMPOFFSET = -155


def _handle_datetimeoffset(dto_value: bytes) -> datetime.datetime:
    # Raw bytes layout: 6 shorts (Y, M, D, h, m, s), an unsigned int
    # (nanoseconds), then 2 shorts (tz hour offset, tz minute offset).
    tup = struct.unpack("<6hI2h", dto_value)
    return datetime.datetime(
        tup[0], tup[1], tup[2], tup[3], tup[4], tup[5], tup[6] // 1000,
        datetime.timezone(datetime.timedelta(hours=tup[7], minutes=tup[8])),
    )


@contextmanager
def get_cursor():
    conn = pyodbc.connect(CONNECTION_STRING, timeout=10)
    conn.add_output_converter(SQL_SS_TIMESTAMPOFFSET, _handle_datetimeoffset)
    try:
        cursor = conn.cursor()
        yield cursor
        conn.commit()
    finally:
        conn.close()


def run_query(sql: str, params: tuple = ()) -> list[dict]:
    """Run a SELECT and return rows as a list of dicts."""
    print(f"[DB] Executing:\n{sql}\n[DB] Params: {params}")
    with get_cursor() as cursor:
        cursor.execute(sql, params)
        columns = [col[0] for col in cursor.description]
        rows = [dict(zip(columns, row)) for row in cursor.fetchall()]
        print(f"[DB] -> {len(rows)} row(s)")
        return rows


def run_query_one(sql: str, params: tuple = ()) -> dict | None:
    rows = run_query(sql, params)
    return rows[0] if rows else None