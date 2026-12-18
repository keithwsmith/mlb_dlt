# Neo4j for mlb_app

`mlb_app` uses [Neo4j](https://neo4j.com/docs/getting-started/get-started-with-neo4j/)
for its **Connections** feature: for a player in a game, it lists the other
players on that game's roster who share a birthplace, a team, a high school or
a college with them. This page explains what Neo4j is, how to install it, how
to load the MLB data into it, and how the Connections feature uses it.

## What is Neo4j?

Neo4j is a **graph database**. Instead of tables and rows, it stores data as:

- **Nodes**: the things, such as a person, a team or a school. A node has one
  or more **labels** (`:Person`, `:Player`, `:Team`).
- **Relationships**: directed, named links between two nodes, such as
  `(:Person)-[:PLAYED_FOR]->(:Team)`.
- **Properties**: key/value data on nodes *and* relationships. A
  `PLAYED_FOR` relationship carries the season, level and dates of that stint.

You query it with **Cypher**, a pattern-matching language that reads like the
picture you would draw on a whiteboard:

```cypher
// Everyone who played for the same team as Mike Trout
MATCH (a:Person {full_name: 'Mike Trout'})-[:PLAYED_FOR]->(t:Team)<-[:PLAYED_FOR]-(b:Person)
RETURN DISTINCT b.full_name, t.team_name
```

### Why a graph for this?

"Who is connected to whom" is a relationship question. In SQL Server it means
self-joins across `dim_player`, `dim_draft` and `dim_person` for every pair of
players, with date-overlap logic on top. In Neo4j each connection is stored as
a relationship, so the query just follows them. The SQL Server warehouse stays
the source of truth; Neo4j holds a copy shaped for this one kind of question.

Read more in the official docs:
[What is a graph database](https://neo4j.com/docs/getting-started/graph-database/) ·
[Graph database concepts](https://neo4j.com/docs/getting-started/graphdb-concepts/) ·
[Cypher Manual](https://neo4j.com/docs/cypher-manual/current/introduction/)

## 1. Download and install Neo4j Desktop

[Neo4j Desktop](https://neo4j.com/docs/desktop/current/) is a free app for
running Neo4j databases on your own PC. It includes a Developer license of
Neo4j Enterprise Edition (for one person on one machine) and bundles the Java
runtime Neo4j needs, so there is nothing else to install. It runs on- or
offline, and does not need a Neo4j account or the cloud.

1. Open the [Neo4j Deployment Center](https://neo4j.com/deployment-center/)
   and download **Neo4j Desktop** (version 2.x) for **Windows** (`.exe`).
   Builds for macOS (`.dmg`) and Linux (`.AppImage`) are on the same page.
2. Double-click the downloaded file and follow the installer.
3. Start **Neo4j Desktop**.

Details, including how to keep the data in another folder
(`NEO4J_DESKTOP_DATA_PATH`): [Installation](https://neo4j.com/docs/desktop/current/installation/).

> Neo4j Desktop 1.x is out of support. Use 2.x; in 2.x the query tool is
> called **Query** (it was **Neo4j Browser** in 1.x).

## 2. Create and start a database instance

In Neo4j Desktop an **instance** is a local Neo4j server (DBMS). It holds the
`system` database and a default user database named `neo4j`.

1. Click **Create instance**.
2. Give it a name (for example `mlb`), keep the default Neo4j version, and set a
   **password**. The user name is `neo4j`. Write the password down: `mlb_app`
   needs it.
3. Press the **play** button on the instance card to start it. Only one
   instance runs at a time.

Official guide: [Instance management](https://neo4j.com/docs/desktop/current/operations/instance-management/).

The instance listens for apps on **`neo4j://localhost:7687`** (the Bolt
protocol). That is the address `mlb_app` uses.

## 3. Connect mlb_app to Neo4j

`mlb_app` talks to Neo4j with the official
[Neo4j Python Driver](https://neo4j.com/docs/python-manual/current/install/)
(`pip install neo4j`), which is already in `backend/requirements.txt`.

```bash
cd mlb_app
run_mlb_explorer.bat install       # or: pip install -r backend/requirements.txt
copy backend\.env.example backend\.env
```

Edit `backend/.env`:

```ini
NEO4J_URI=neo4j://localhost:7687
NEO4J_USER=neo4j
NEO4J_PASSWORD=the password you set in step 2
NEO4J_DATABASE=neo4j
```

`backend/.env` holds a real password: it is in `.gitignore`, and the release
script never copies it.

## 4. Load the MLB data into Neo4j

`backend/neo4j_sync.py` reads the warehouse through the app's own SQL Server
connection (`db.py`) and builds the graph. Rebuild `dim_person` in dbt first,
since the sync reads its birthplace and education columns:

```bash
cd dbt_baseball
dbt build --select +dim_person

cd ..\mlb_app\backend
python neo4j_sync.py --dry-run      # source row counts only, writes nothing
python neo4j_sync.py --limit 500    # quick trial
python neo4j_sync.py                # full load
```

It uses `MERGE` on stable keys, so it is safe to re-run after each warehouse
load: it updates what changed and adds what is new. Other options:
`--only people|teams|draft|players`, `--current-only`, `--reset` (delete the
MLB nodes first), `--batch-size N`.

### The graph it builds

| Source (SQL Server) | Graph |
|---|---|
| `silver.dim_person` | `(:Person)` with `:Player` / `:Coach` / `:Manager` labels, birth city/state/country, high school and college names; `(:Person)-[:ATTENDED {level}]->(:School)` |
| `silver.dim_draft` | `(:Person)-[:DRAFTED_BY {draft_year, pick_number, ...}]->(:Team)`; `(:Person)-[:ATTENDED]->(:School)` |
| `silver.dim_player` | `(:Person)-[:PLAYED_FOR {season, level, position, effective_date, end_date, is_current, ...}]->(:Team)` (one per SCD2 version); `(:Team)-[:AFFILIATE_OF]->(:Team)` |
| `silver.dim_teams` | team names and abbreviations |

`neo4j_sync.py` creates
[uniqueness constraints](https://neo4j.com/docs/cypher-manual/current/constraints/)
on `Person.person_id`, `Team.team_id` and `School.school_key`, which index the
lookups and stop
[`MERGE`](https://neo4j.com/docs/cypher-manual/current/clauses/merge/) from
making duplicates.

### Check it worked

In Neo4j Desktop open **Query** (sidebar, or **Connect** on the running
instance card) and run:

```cypher
CALL db.schema.visualization();
```

You should see `Person`, `Team` and `School` and the relationships between
them. `backend/neo4j_queries.cypher` has more queries to paste in (career path,
draft classes, schoolmates, birthplaces, ...).
[Query tool guide](https://neo4j.com/docs/desktop/current/query/).

## 5. The Connections feature in mlb_app

Open a game, then press **Connections** next to any player in the box score
(or on the **Players** tab while a game is selected). A pop-up lists the
**other players on that game's roster** who share something with that player:

| Connection | Rule |
|---|---|
| **Birthplace** | Same city (and state and country). Otherwise same state or province. Otherwise same country, for players born outside the USA only (a USA match would connect most of the roster). |
| **Teams** | *Teammates*: same club and same affiliate with overlapping dates (for example "Teammates on Salt Lake Bees (AAA) 2012"). *Both played for*: the same club at different times. The club both players are on **in this game** is ignored at the MLB level, since that is true for half the roster, but still counts at its minor-league affiliates. |
| **High school** | Attended the same high school. |
| **College** | Attended the same college. |

- Filter buttons show how many players match each kind of connection.
- Each player is tagged **Same team** or **Opponent**.
- Click a name to see that player's connections; **Back** returns to the
  previous player.
- If Neo4j isn't running, only this pop-up is affected. It shows the setup
  steps; the rest of the app keeps working.

### How it works

1. The roster comes from SQL Server (`queries.GAME_ROSTER`, built from
   `silver.dim_player_stats`).
2. One Cypher query (`graph_queries.GAME_ROSTER_CONNECTIONS`) collects the
   evidence for every roster player at once.
3. `game_connections.py` applies the rules above and drops players with no
   connection. Change a rule there.

API: `GET /api/games/{game_pk}/players/{player_id}/connections`
(see `http://localhost:8001/docs`).

| File | Purpose |
|---|---|
| `backend/neo4j_sync.py` | Loads the graph from SQL Server |
| `backend/neo4j_queries.cypher` | Sample queries for Neo4j's Query tool |
| `backend/graph_db.py` | Neo4j connection helper (reads `backend/.env`) |
| `backend/graph_queries.py` | All Cypher used by the app |
| `backend/game_connections.py` | Connection rules |
| `backend/.env.example` | Template for the Neo4j settings |

## Troubleshooting

| Message | Fix |
|---|---|
| *Can't reach Neo4j. Start your database in Neo4j Desktop* | Start the instance (play button). Check `NEO4J_URI`. |
| *Neo4j rejected the user name or password* | Fix `NEO4J_PASSWORD` in `backend/.env`, then restart the API. The password can be reset from the instance card's **...** menu. |
| *NEO4J_PASSWORD isn't set* | Create `backend/.env` from `.env.example`, then restart the API. |
| *... isn't in the graph yet* | Run `python neo4j_sync.py` again after the latest warehouse load. |
| `Invalid column name` from `neo4j_sync.py` | Rebuild `dim_person`: `dbt build --select +dim_person`. |

## Official Neo4j documentation

- [What is Neo4j?](https://neo4j.com/docs/getting-started/get-started-with-neo4j/)
- [What is a graph database](https://neo4j.com/docs/getting-started/graph-database/)
- [Neo4j Desktop manual](https://neo4j.com/docs/desktop/current/)
  - [Installation](https://neo4j.com/docs/desktop/current/installation/)
  - [Instance management](https://neo4j.com/docs/desktop/current/operations/instance-management/)
  - [Query](https://neo4j.com/docs/desktop/current/query/)
- [Neo4j Deployment Center (downloads)](https://neo4j.com/deployment-center/)
- [Cypher Manual](https://neo4j.com/docs/cypher-manual/current/introduction/)
  - [MERGE](https://neo4j.com/docs/cypher-manual/current/clauses/merge/)
  - [Constraints](https://neo4j.com/docs/cypher-manual/current/constraints/)
- [Neo4j Python Driver manual](https://neo4j.com/docs/python-manual/current/)
- [Operations Manual: Windows installation](https://neo4j.com/docs/operations-manual/current/installation/windows/)
  (installing Neo4j as a server instead of Desktop)

## Part of

[mlb_dlt](https://github.com/keithwsmith/mlb_dlt.git) — MLB Stats API → SQL Server data warehouse

---
*Generated 2026-12-18*
