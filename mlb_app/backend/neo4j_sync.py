"""
Load MLB relationships from SQL Server (silver schema) into Neo4j Desktop.

Reads three tables through the app's existing db.py connection:
    silver.dim_person   -> (:Person) nodes, with :Player / :Coach / :Manager labels
                           (:Person)-[:ATTENDED]->(:School)      high school + college
    silver.dim_draft    -> (:Person)-[:DRAFTED_BY]->(:Team)
                           (:Person)-[:ATTENDED]->(:School)
                           home_city / home_state / home_country on (:Person)
    silver.dim_player   -> (:Person)-[:PLAYED_FOR]->(:Team)      one edge per SCD2 version
                           (:Team)-[:AFFILIATE_OF]->(:Team)      minor-league affiliate -> MLB club
Optionally names the teams from silver.dim_teams (same query the app uses).

Graph model
-----------
(:Person {person_id, full_name, person_type, birth_date, birth_city,
          birth_state, birth_country, death_date, mlb_debut_date,
          high_school_names, college_names,
          home_city, home_state, home_country,   (where he lived when drafted)
          ...bio fields from dim_draft})
(:Team   {team_id, team_name, abbreviation})
(:School {school_key, name, city, state, country, school_type})

(:Person)-[:DRAFTED_BY {draft_key, draft_year, pick_number, round_pick_number,
                        draft_type_code, draft_type, is_latest_draft}]->(:Team)
(:Person)-[:ATTENDED   {level, school_class, draft_year}]->(:School)
                        level = 'High School' / 'College' (from dim_person)
                        school_class, draft_year            (from dim_draft)
(:Person)-[:PLAYED_FOR {version_key, season, level, jersey_number, position_code,
                        position, position_type, status_code, status,
                        affiliate_team_id, affiliate_team_name, version_number,
                        effective_date, end_date, is_current}]->(:Team)
(:Team)-[:AFFILIATE_OF {level}]->(:Team)

Every write uses MERGE on a stable key, so the script is safe to re-run:
it updates what changed and adds what's new instead of duplicating.

Usage (from the backend folder, with Neo4j Desktop's DBMS started)
-----------------------------------------------------------------
    pip install -r requirements.txt
    set NEO4J_PASSWORD=your-dbms-password        (PowerShell: $env:NEO4J_PASSWORD="...")
    python neo4j_sync.py                         load everything
    python neo4j_sync.py --only draft            just one step (people|teams|draft|players)
    python neo4j_sync.py --limit 500             quick test with 500 rows per table
    python neo4j_sync.py --current-only          dim_player: only is_current = 1 rows
    python neo4j_sync.py --reset                 delete Person/Team/School nodes first
    python neo4j_sync.py --dry-run               count source rows, write nothing

Connection settings (environment variables, or a .env file next to this script):
    NEO4J_URI       default neo4j://localhost:7687
    NEO4J_USER      default neo4j
    NEO4J_PASSWORD  prompted for if not set
    NEO4J_DATABASE  default neo4j
"""
from __future__ import annotations

import argparse
import datetime as dt
import getpass
import os
import sys
import time
from pathlib import Path
from typing import Callable, Iterable, Iterator

from neo4j import GraphDatabase, Driver

# Find the app's backend folder (where db.py and queries.py live), so this
# script works whether it sits in backend/ or in the project root.
_HERE = Path(__file__).resolve().parent
for _candidate in (_HERE, _HERE / "backend", _HERE.parent / "backend"):
    if (_candidate / "db.py").exists() and (_candidate / "queries.py").exists():
        BACKEND_DIR = _candidate
        break
else:
    sys.exit(
        f"Could not find db.py and queries.py next to {Path(__file__).name} "
        f"or in a 'backend' folder beside it. Put this script in the app's "
        f"backend folder (next to db.py)."
    )
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

import queries  # noqa: E402
from db import get_cursor  # noqa: E402

try:  # optional: python-dotenv is already in the project's .venv
    from dotenv import load_dotenv

    # .env can sit next to this script or in the backend folder.
    load_dotenv(_HERE / ".env")
    load_dotenv(BACKEND_DIR / ".env")
except ImportError:
    pass


# ---------------------------------------------------------------------------
# Source SQL
# ---------------------------------------------------------------------------

PERSON_SQL = """
    SELECT person_key, person_id, full_name, is_player, is_coach, is_manager,
           is_other, person_type, birth_date, birth_city, birth_state_province,
           birth_country, death_date, mlb_debut_date,
           high_school_name, high_school_city, high_school_state,
           college_name, college_city, college_state,
           high_school_count, high_school_names, college_count, college_names
    FROM silver.dim_person
    WHERE person_id IS NOT NULL
"""

DRAFT_SQL = """
    SELECT draft_key, draft_year, round_pick_number, pick_number,
           person_id, bis_player_id, person_full_name,
           person_birth_date, person_birth_city, person_birth_state_province,
           person_birth_country, person_height, person_weight,
           person_bat_side_code, person_pitch_hand_code,
           person_primary_position_abbreviation, person_primary_position_name,
           person_is_active, person_mlb_debut_date, headshot_link,
           is_latest_draft, team_id, team_name,
           home_city, home_state, home_country,
           school_name, school_city, school_state, school_country, school_class,
           draft_type_code, draft_type_description
    FROM silver.dim_draft
    WHERE person_id IS NOT NULL
"""

PLAYER_SQL = """
    SELECT player_version_key, player_id, full_name, team_id,
           affiliate_team_id, affiliate_team_name, [level], jersey_number,
           position__code, position__name, position__type,
           position__abbreviation, status__code, status_description,
           effective_season, version_number, effective_date, end_date,
           is_current
    FROM silver.dim_player
    WHERE player_id IS NOT NULL
"""


# ---------------------------------------------------------------------------
# Cypher
# ---------------------------------------------------------------------------

CONSTRAINTS = [
    "CREATE CONSTRAINT person_id IF NOT EXISTS FOR (p:Person) REQUIRE p.person_id IS UNIQUE",
    "CREATE CONSTRAINT team_id IF NOT EXISTS FOR (t:Team) REQUIRE t.team_id IS UNIQUE",
    "CREATE CONSTRAINT school_key IF NOT EXISTS FOR (s:School) REQUIRE s.school_key IS UNIQUE",
    "CREATE INDEX person_name IF NOT EXISTS FOR (p:Person) ON (p.full_name)",
    "CREATE INDEX team_name IF NOT EXISTS FOR (t:Team) ON (t.team_name)",
]

# Labels can't be parameters in Cypher, so the FOREACH(CASE ...) trick adds
# :Player / :Coach / :Manager only where the flag is set.
PERSON_CYPHER = """
UNWIND $rows AS row
MERGE (p:Person {person_id: row.person_id})
SET p.person_key     = row.person_key,
    p.full_name      = row.full_name,
    p.person_type    = row.person_type,
    p.is_player      = row.is_player,
    p.is_coach       = row.is_coach,
    p.is_manager     = row.is_manager,
    p.is_other       = row.is_other,
    p.birth_date     = row.birth_date,
    p.birth_city     = row.birth_city,
    p.birth_state    = row.birth_state,
    p.birth_country  = row.birth_country,
    p.death_date     = row.death_date,
    p.mlb_debut_date = row.mlb_debut_date,
    p.high_school_count = row.high_school_count,
    p.high_school_names = row.high_school_names,
    p.college_count     = row.college_count,
    p.college_names     = row.college_names
FOREACH (_ IN CASE WHEN row.is_player  THEN [1] ELSE [] END | SET p:Player)
FOREACH (_ IN CASE WHEN row.is_coach   THEN [1] ELSE [] END | SET p:Coach)
FOREACH (_ IN CASE WHEN row.is_manager THEN [1] ELSE [] END | SET p:Manager)
FOREACH (sc IN row.schools |
    MERGE (s:School {school_key: sc.school_key})
    SET s.name        = coalesce(s.name, sc.name),
        s.city        = coalesce(s.city, sc.city),
        s.state       = coalesce(s.state, sc.state),
        s.school_type = sc.level
    MERGE (p)-[a:ATTENDED]->(s)
    SET a.level = sc.level
)
"""

TEAM_CYPHER = """
UNWIND $rows AS row
MERGE (t:Team {team_id: row.team_id})
SET t.team_name    = row.team_name,
    t.abbreviation = row.abbreviation,
    t.last_season  = row.season
"""

# Draft rows carry a full bio. It only fills gaps (coalesce), so dim_person
# stays the source of truth for anything it already has.
DRAFT_CYPHER = """
UNWIND $rows AS row
MERGE (p:Person {person_id: row.person_id})
SET p.full_name       = coalesce(p.full_name, row.full_name),
    p.birth_date      = coalesce(p.birth_date, row.birth_date),
    p.birth_country   = coalesce(p.birth_country, row.birth_country),
    p.mlb_debut_date  = coalesce(p.mlb_debut_date, row.mlb_debut_date),
    p.birth_city      = coalesce(p.birth_city, row.birth_city),
    p.birth_state     = coalesce(p.birth_state, row.birth_state),
    p.height          = coalesce(row.height, p.height),
    p.weight          = coalesce(row.weight, p.weight),
    p.bats            = coalesce(row.bats, p.bats),
    p.throws          = coalesce(row.throws, p.throws),
    p.primary_position      = coalesce(row.primary_position, p.primary_position),
    p.primary_position_abbr = coalesce(row.primary_position_abbr, p.primary_position_abbr),
    p.is_active       = coalesce(row.is_active, p.is_active),
    p.bis_player_id   = coalesce(row.bis_player_id, p.bis_player_id),
    p.headshot_link   = coalesce(row.headshot_link, p.headshot_link),
    // Home town when drafted. A player drafted more than once may have moved,
    // so the latest draft wins; an older draft only fills in a missing value.
    p.home_city    = CASE WHEN row.is_latest_draft OR p.home_city IS NULL
                          THEN coalesce(row.home_city, p.home_city) ELSE p.home_city END,
    p.home_state   = CASE WHEN row.is_latest_draft OR p.home_state IS NULL
                          THEN coalesce(row.home_state, p.home_state) ELSE p.home_state END,
    p.home_country = CASE WHEN row.is_latest_draft OR p.home_country IS NULL
                          THEN coalesce(row.home_country, p.home_country) ELSE p.home_country END
FOREACH (_ IN CASE WHEN row.team_id IS NOT NULL THEN [1] ELSE [] END |
    MERGE (t:Team {team_id: row.team_id})
    SET t.team_name = coalesce(t.team_name, row.team_name)
    MERGE (p)-[d:DRAFTED_BY {draft_key: row.draft_key}]->(t)
    SET d.draft_year        = row.draft_year,
        d.pick_number       = row.pick_number,
        d.round_pick_number = row.round_pick_number,
        d.draft_type_code   = row.draft_type_code,
        d.draft_type        = row.draft_type,
        d.is_latest_draft   = row.is_latest_draft
)
FOREACH (_ IN CASE WHEN row.school_key IS NOT NULL THEN [1] ELSE [] END |
    MERGE (s:School {school_key: row.school_key})
    SET s.name    = coalesce(s.name, row.school_name),
        s.city    = coalesce(s.city, row.school_city),
        s.state   = coalesce(s.state, row.school_state),
        s.country = coalesce(row.school_country, s.country)
    MERGE (p)-[a:ATTENDED]->(s)
    SET a.school_class = row.school_class,
        a.draft_year   = row.draft_year
)
"""

PLAYER_CYPHER = """
UNWIND $rows AS row
MERGE (p:Person {person_id: row.player_id})
SET p.full_name = coalesce(p.full_name, row.full_name),
    p:Player
FOREACH (_ IN CASE WHEN row.team_id IS NOT NULL THEN [1] ELSE [] END |
    MERGE (t:Team {team_id: row.team_id})
    MERGE (p)-[r:PLAYED_FOR {version_key: row.version_key}]->(t)
    SET r.season              = row.season,
        r.level               = row.level,
        r.jersey_number       = row.jersey_number,
        r.position_code       = row.position_code,
        r.position            = row.position_name,
        r.position_type       = row.position_type,
        r.position_abbr       = row.position_abbr,
        r.status_code         = row.status_code,
        r.status              = row.status,
        r.affiliate_team_id   = row.affiliate_team_id,
        r.affiliate_team_name = row.affiliate_team_name,
        r.version_number      = row.version_number,
        r.effective_date      = row.effective_date,
        r.end_date            = row.end_date,
        r.is_current          = row.is_current
)
FOREACH (_ IN CASE WHEN row.team_id IS NOT NULL
                     AND row.affiliate_team_id IS NOT NULL
                     AND row.affiliate_team_id <> row.team_id THEN [1] ELSE [] END |
    MERGE (org:Team {team_id: row.team_id})
    MERGE (aff:Team {team_id: row.affiliate_team_id})
    SET aff.team_name = coalesce(aff.team_name, row.affiliate_team_name),
        aff.level     = coalesce(row.level, aff.level)
    MERGE (aff)-[x:AFFILIATE_OF]->(org)
    SET x.level = row.level
)
"""

# Deleted in chunks so a big graph doesn't blow the transaction memory limit.
RESET_CYPHER = """
MATCH (n) WHERE n:Person OR n:Team OR n:School
WITH n LIMIT 10000
DETACH DELETE n
RETURN count(*) AS deleted
"""


# ---------------------------------------------------------------------------
# Row transforms: SQL Server row (dict) -> Neo4j parameter (dict)
# ---------------------------------------------------------------------------

def _str(v) -> str | None:
    """Trim strings; turn blanks into None so Neo4j doesn't store empty props."""
    if v is None:
        return None
    s = str(v).strip()
    return s or None


def _int(v) -> int | None:
    if v is None or v == "":
        return None
    try:
        return int(v)
    except (TypeError, ValueError):
        return None


def _bool(v) -> bool | None:
    return None if v is None else bool(int(v))


def _date(v) -> dt.date | None:
    """dim_person stores dates as nvarchar; dim_draft/dim_player use real dates."""
    if v is None:
        return None
    if isinstance(v, dt.datetime):
        return v.date()
    if isinstance(v, dt.date):
        return v
    s = str(v).strip()
    if not s:
        return None
    try:
        return dt.date.fromisoformat(s[:10])
    except ValueError:
        return None


def person_row(r: dict) -> dict:
    return {
        "person_id": int(r["person_id"]),
        "person_key": _str(r["person_key"]),
        "full_name": _str(r["full_name"]),
        "person_type": _str(r["person_type"]),
        "is_player": _bool(r["is_player"]) or False,
        "is_coach": _bool(r["is_coach"]) or False,
        "is_manager": _bool(r["is_manager"]) or False,
        "is_other": _bool(r["is_other"]) or False,
        "birth_date": _date(r["birth_date"]),
        "birth_city": _str(r["birth_city"]),
        "birth_state": _str(r["birth_state_province"]),
        "birth_country": _str(r["birth_country"]),
        "death_date": _date(r["death_date"]),
        "mlb_debut_date": _date(r["mlb_debut_date"]),
        "high_school_count": _int(r["high_school_count"]) or 0,
        "high_school_names": _split_names(r["high_school_names"]),
        "college_count": _int(r["college_count"]) or 0,
        "college_names": _split_names(r["college_names"]),
        "schools": [s for s in (
            _school("High School", r["high_school_name"], r["high_school_city"], r["high_school_state"]),
            _school("College", r["college_name"], r["college_city"], r["college_state"]),
        ) if s],
    }


def _split_names(v) -> list[str]:
    """'School A; School B' -> ['School A', 'School B'] (Neo4j list property)."""
    s = _str(v)
    return [n.strip() for n in s.split(";") if n.strip()] if s else []


def _school(level: str, name, city, state) -> dict | None:
    key = school_key(name, city, state)
    if not key:
        return None
    return {"school_key": key, "level": level, "name": _str(name),
            "city": _str(city), "state": _str(state)}


def team_row(r: dict) -> dict:
    return {
        "team_id": int(r["team_id"]),
        "team_name": _str(r.get("team_name")),
        "abbreviation": _str(r.get("abbreviation")),
        "season": _int(r.get("season")),
    }


def school_key(name, city, state) -> str | None:
    """Schools have no id, so name + city + state is the key. Country is left
    out because dim_person doesn't have it and dim_draft does; including it
    would split the same school into two nodes."""
    name = _str(name)
    if not name:
        return None
    parts = [name, _str(city) or "", _str(state) or ""]
    return "|".join(" ".join(p.lower().split()) for p in parts)


def draft_row(r: dict) -> dict:
    person_id = int(r["person_id"])
    draft_year = _int(r["draft_year"])
    pick_number = _int(r["pick_number"])
    return {
        "person_id": person_id,
        # draft_key is nullable in the table; fall back to something stable.
        "draft_key": _str(r["draft_key"]) or f"{draft_year}-{pick_number}-{person_id}",
        "draft_year": draft_year,
        "pick_number": pick_number,
        "round_pick_number": _int(r["round_pick_number"]),
        "bis_player_id": _int(r["bis_player_id"]),
        "full_name": _str(r["person_full_name"]),
        "birth_date": _date(r["person_birth_date"]),
        "birth_city": _str(r["person_birth_city"]),
        "birth_state": _str(r["person_birth_state_province"]),
        "birth_country": _str(r["person_birth_country"]),
        "height": _str(r["person_height"]),
        "weight": _int(r["person_weight"]),
        "bats": _str(r["person_bat_side_code"]),
        "throws": _str(r["person_pitch_hand_code"]),
        "primary_position": _str(r["person_primary_position_name"]),
        "primary_position_abbr": _str(r["person_primary_position_abbreviation"]),
        "is_active": _bool(r["person_is_active"]),
        "mlb_debut_date": _date(r["person_mlb_debut_date"]),
        "headshot_link": _str(r["headshot_link"]),
        "is_latest_draft": _bool(r["is_latest_draft"]),
        "team_id": _int(r["team_id"]),
        "team_name": _str(r["team_name"]),
        "home_city": _str(r["home_city"]),
        "home_state": _str(r["home_state"]),
        "home_country": _str(r["home_country"]),
        "school_key": school_key(r["school_name"], r["school_city"], r["school_state"]),
        "school_name": _str(r["school_name"]),
        "school_city": _str(r["school_city"]),
        "school_state": _str(r["school_state"]),
        "school_country": _str(r["school_country"]),
        "school_class": _str(r["school_class"]),
        "draft_type_code": _str(r["draft_type_code"]),
        "draft_type": _str(r["draft_type_description"]),
    }


def player_row(r: dict) -> dict:
    player_id = int(r["player_id"])
    version_number = _int(r["version_number"])
    return {
        "player_id": player_id,
        "full_name": _str(r["full_name"]),
        # One PLAYED_FOR edge per SCD2 version of the player row.
        "version_key": _str(r["player_version_key"])
                       or f"{player_id}-{version_number}-{_date(r['effective_date'])}",
        "team_id": _int(r["team_id"]),
        "affiliate_team_id": _int(r["affiliate_team_id"]),
        "affiliate_team_name": _str(r["affiliate_team_name"]),
        "level": _str(r["level"]),
        "jersey_number": _str(r["jersey_number"]),
        "position_code": _str(r["position__code"]),
        "position_name": _str(r["position__name"]),
        "position_type": _str(r["position__type"]),
        "position_abbr": _str(r["position__abbreviation"]),
        "status_code": _str(r["status__code"]),
        "status": _str(r["status_description"]),
        "season": _int(r["effective_season"]),
        "version_number": version_number,
        "effective_date": _date(r["effective_date"]),
        "end_date": _date(r["end_date"]),
        "is_current": _bool(r["is_current"]) or False,
    }


# ---------------------------------------------------------------------------
# Plumbing
# ---------------------------------------------------------------------------

def stream_sql(sql: str, limit: int | None, fetch_size: int = 5000) -> Iterator[dict]:
    """Stream rows from SQL Server without loading the whole table into memory."""
    if limit:
        sql = sql.replace("SELECT", f"SELECT TOP ({int(limit)})", 1)
    with get_cursor() as cur:
        cur.execute(sql)
        cols = [c[0] for c in cur.description]
        while True:
            chunk = cur.fetchmany(fetch_size)
            if not chunk:
                break
            for row in chunk:
                yield dict(zip(cols, row))


def count_sql(sql: str) -> int:
    with get_cursor() as cur:
        cur.execute(f"SELECT COUNT(*) FROM ({sql}) AS src")
        return cur.fetchone()[0]


def batched(rows: Iterable[dict], size: int) -> Iterator[list[dict]]:
    batch: list[dict] = []
    for row in rows:
        batch.append(row)
        if len(batch) >= size:
            yield batch
            batch = []
    if batch:
        yield batch


def load(driver: Driver, database: str, label: str, sql: str, cypher: str,
         transform: Callable[[dict], dict], batch_size: int, limit: int | None) -> int:
    start = time.time()
    total = skipped = 0
    rows = stream_sql(sql, limit)

    def transformed() -> Iterator[dict]:
        nonlocal skipped
        for r in rows:
            try:
                yield transform(r)
            except (TypeError, ValueError, KeyError) as exc:
                skipped += 1
                if skipped <= 5:
                    print(f"  [{label}] skipped a row: {exc!r}")

    for batch in batched(transformed(), batch_size):
        driver.execute_query(cypher, rows=batch, database_=database)
        total += len(batch)
        print(f"  [{label}] {total:,} rows written", end="\r", flush=True)

    extra = f", {skipped:,} skipped" if skipped else ""
    print(f"  [{label}] {total:,} rows written{extra} in {time.time() - start:.1f}s")
    return total


def print_graph_counts(driver: Driver, database: str) -> None:
    print("\nGraph now contains:")
    for label in ("Person", "Player", "Coach", "Manager", "Team", "School"):
        recs, _, _ = driver.execute_query(
            f"MATCH (n:{label}) RETURN count(n) AS c", database_=database)
        print(f"  :{label:<8} {recs[0]['c']:>10,}")
    for rel in ("DRAFTED_BY", "ATTENDED", "PLAYED_FOR", "AFFILIATE_OF"):
        recs, _, _ = driver.execute_query(
            f"MATCH ()-[r:{rel}]->() RETURN count(r) AS c", database_=database)
        print(f"  [:{rel:<12}] {recs[0]['c']:>8,}")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

STEPS = ("people", "teams", "draft", "players")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="Load MLB relationships into Neo4j.")
    ap.add_argument("--only", choices=STEPS, action="append",
                    help="Run only this step (repeatable). Default: all steps.")
    ap.add_argument("--batch-size", type=int, default=2000,
                    help="Rows per Neo4j transaction (default 2000).")
    ap.add_argument("--limit", type=int, default=None,
                    help="Read at most N rows per table (for testing).")
    ap.add_argument("--current-only", action="store_true",
                    help="dim_player: load only is_current = 1 rows.")
    ap.add_argument("--reset", action="store_true",
                    help="Delete existing Person/Team/School nodes before loading.")
    ap.add_argument("--dry-run", action="store_true",
                    help="Count source rows and exit without touching Neo4j.")
    return ap.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    steps = args.only or list(STEPS)

    player_sql = PLAYER_SQL + (" AND is_current = 1" if args.current_only else "")
    sources = {
        "people": PERSON_SQL,
        "teams": queries.TEAMS,
        "draft": DRAFT_SQL,
        "players": player_sql,
    }

    if args.dry_run:
        print("Source row counts (nothing written):")
        for step in steps:
            if step == "teams":
                continue  # TEAMS has ORDER BY, which can't sit in a subquery
            print(f"  {step:<8} {count_sql(sources[step]):>10,}")
        return 0

    uri = os.getenv("NEO4J_URI", "neo4j://localhost:7687")
    user = os.getenv("NEO4J_USER", "neo4j")
    database = os.getenv("NEO4J_DATABASE", "neo4j")
    password = os.getenv("NEO4J_PASSWORD") or getpass.getpass(f"Neo4j password for {user}@{uri}: ")

    with GraphDatabase.driver(uri, auth=(user, password)) as driver:
        driver.verify_connectivity()
        print(f"Connected to {uri} (database '{database}')")

        if args.reset:
            print("Deleting existing Person/Team/School nodes...")
            while True:
                recs, _, _ = driver.execute_query(RESET_CYPHER, database_=database)
                if recs[0]["deleted"] == 0:
                    break

        for stmt in CONSTRAINTS:
            driver.execute_query(stmt, database_=database)

        for step in steps:
            print(f"\n== {step} ==")
            if step == "people":
                load(driver, database, "dim_person", sources[step], PERSON_CYPHER,
                     person_row, args.batch_size, args.limit)
            elif step == "teams":
                try:
                    rows = [team_row(r) for r in stream_sql(sources[step], None)]
                    driver.execute_query(TEAM_CYPHER, rows=rows, database_=database)
                    print(f"  [dim_teams] {len(rows):,} teams named")
                except Exception as exc:  # optional step; teams still get created from draft/player
                    print(f"  [dim_teams] skipped ({exc}). Teams will be created "
                          f"from dim_draft / dim_player without abbreviations.")
            elif step == "draft":
                load(driver, database, "dim_draft", sources[step], DRAFT_CYPHER,
                     draft_row, args.batch_size, args.limit)
            elif step == "players":
                load(driver, database, "dim_player", sources[step], PLAYER_CYPHER,
                     player_row, args.batch_size, args.limit)

        print_graph_counts(driver, database)
    print("\nDone. Open Neo4j Browser and try the queries in neo4j_queries.cypher.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
