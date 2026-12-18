"""
Neo4j connection helper for the Connections tab -- the graph counterpart
of db.py.

Settings come from environment variables or backend/.env (the same file
neo4j_sync.py reads):
    NEO4J_URI       default neo4j://localhost:7687
    NEO4J_USER      default neo4j
    NEO4J_PASSWORD  required
    NEO4J_DATABASE  default neo4j

The driver is created on first use, so the rest of the app (games,
players, ...) keeps working even when Neo4j Desktop isn't running. In that
case the Connections endpoints raise GraphUnavailable, which main.py turns
into a 503 with a readable message for the frontend.
"""
from __future__ import annotations

import os
import threading
from pathlib import Path

from neo4j import GraphDatabase, Driver
from neo4j.exceptions import AuthError, ServiceUnavailable, SessionExpired

try:  # python-dotenv is in requirements.txt; .env is optional
    from dotenv import load_dotenv

    load_dotenv(Path(__file__).with_name(".env"))
except ImportError:
    pass


class GraphUnavailable(Exception):
    """Neo4j isn't reachable or isn't configured."""


_driver: Driver | None = None
_lock = threading.Lock()


def _database() -> str:
    return os.getenv("NEO4J_DATABASE", "neo4j")


def get_driver() -> Driver:
    global _driver
    if _driver is not None:
        return _driver
    with _lock:
        if _driver is None:
            password = os.getenv("NEO4J_PASSWORD")
            if not password:
                raise GraphUnavailable(
                    "NEO4J_PASSWORD isn't set. Add it to backend/.env "
                    "(copy .env.example) and restart the API.")
            _driver = GraphDatabase.driver(
                os.getenv("NEO4J_URI", "neo4j://localhost:7687"),
                auth=(os.getenv("NEO4J_USER", "neo4j"), password),
            )
    return _driver


def close_driver() -> None:
    global _driver
    with _lock:
        if _driver is not None:
            _driver.close()
            _driver = None


def _plain(value):
    """Neo4j temporal types aren't JSON-serializable; send ISO strings."""
    if hasattr(value, "iso_format"):
        return value.iso_format()
    if isinstance(value, list):
        return [_plain(v) for v in value]
    if isinstance(value, dict):
        return {k: _plain(v) for k, v in value.items()}
    return value


def run_graph(cypher: str, **params) -> list[dict]:
    """Run a read query and return rows as plain dicts."""
    print(f"[GRAPH] Executing:\n{cypher}\n[GRAPH] Params: {params}")
    try:
        records, _, _ = get_driver().execute_query(
            cypher, parameters_=params, database_=_database(), routing_="r")
    except AuthError as exc:
        close_driver()  # let a corrected password be picked up on retry
        raise GraphUnavailable(
            "Neo4j rejected the user name or password. Check NEO4J_USER and "
            "NEO4J_PASSWORD in backend/.env, then restart the API.") from exc
    except (ServiceUnavailable, SessionExpired, OSError) as exc:
        raise GraphUnavailable(
            "Can't reach Neo4j. Start your database in Neo4j Desktop "
            f"(looking for {os.getenv('NEO4J_URI', 'neo4j://localhost:7687')}).") from exc
    rows = [_plain(r.data()) for r in records]
    print(f"[GRAPH] -> {len(rows)} row(s)")
    return rows


def run_graph_one(cypher: str, **params) -> dict | None:
    rows = run_graph(cypher, **params)
    return rows[0] if rows else None
