# mlb_app

FastAPI + React (in-browser Babel, no build step) web app for exploring the MLB data warehouse — browse games, players, teams, awards, draft picks, and umpires, backed by the `silver` star schema. Its Connections feature uses a Neo4j graph to show which players in a game share a birthplace, team, high school or college.

## Structure

```
mlb_app/
├── backend/
│   ├── main.py               # FastAPI app — routes, CORS, error handling
│   ├── db.py                 # pyodbc connection helper (run_query / run_query_one)
│   ├── queries.py            # All SQL for the app, in one place
│   ├── inspect_schema.py     # Prints the real columns of every table the app uses
│   ├── graph_db.py           # Neo4j connection helper (reads backend/.env)
│   ├── graph_queries.py      # All Cypher for the Connections feature
│   ├── game_connections.py   # Connection rules: birthplace, teams, schools
│   ├── neo4j_sync.py         # Loads the Neo4j graph from SQL Server
│   ├── neo4j_queries.cypher  # Sample queries for Neo4j Desktop's Query tool
│   ├── .env.example          # Neo4j settings template (copy to .env)
│   └── requirements.txt
├── frontend/
│   ├── index.html            # SPA shell — loads React/Babel from a CDN, no build step
│   ├── app.js                # React app (JSX, transpiled in-browser by Babel)
│   └── styles.css            # App styling
├── run_mlb_explorer.bat      # Starts the API and the web app, opens the browser
├── NEO4J.md                  # Neo4j: what it is, install, setup, Connections
└── README.md
```

## Usage

On Windows, double-click `run_mlb_explorer.bat` (first time:
`run_mlb_explorer.bat install`). It starts the API on port 8001 and the
web app on port 5500, then opens <http://localhost:5500>.

Or start them yourself:

```bash
# 1. API
cd backend
uvicorn main:app --reload --port 8001

# 2. Frontend (second terminal)
cd frontend
python -m http.server 5500
# open http://localhost:5500
```

`frontend/app.js` calls the API at `API_BASE = "http://localhost:8001/api"`;
change it if the API runs elsewhere. Every endpoint is listed at
<http://localhost:8001/docs>.

## Connections (Neo4j)

Open a game and press **Connections** next to a player in the box score
(or on the Players tab while a game is selected). It lists the other
players on that game's roster who share a **birthplace**, a **team**
(teammates, or the same club in different years), a **high school** or a
**college** with them. Click a name to follow their connections.

It reads a Neo4j graph built by `backend/neo4j_sync.py`. Install Neo4j
Desktop, load the graph and connect the app by following
**[NEO4J.md](NEO4J.md)**. The rest of the app works without Neo4j.

## Setup

```bash
# 1. Create and activate a virtual environment
python -m venv .venv
.venv\Scripts\activate        # Windows
# source .venv/bin/activate    # macOS / Linux

# 2. Install dependencies
pip install -r backend/requirements.txt

# 3. Neo4j settings for the Connections feature (see NEO4J.md)
copy backend\.env.example backend\.env
```

SQL Server settings (`MSSQL_*`) come from the shared `.env` file
(`SQL_ENV\.env`, or the file `DOTENV_PATH` points to), the same one
`pipeline.py` reads. Neo4j settings come from `backend/.env`.

## Environment Variables

| Variable | Purpose |
|----------|---------|
| `DOTENV_PATH` | Optional: a different `.env` file for the `MSSQL_*` settings |
| `MSSQL_SERVER` | SQL Server hostname or IP |
| `MSSQL_DATABASE` | Target database name |
| `MSSQL_USERNAME` | SQL Server login (leave blank if using Windows auth) |
| `MSSQL_PASSWORD` | SQL Server password |
| `MSSQL_TRUSTED_CONNECTION` | Set `yes` for Windows Authentication |
| `NEO4J_URI` | Neo4j address (default `neo4j://localhost:7687`) — in `backend/.env` |
| `NEO4J_USER` | Neo4j user (default `neo4j`) |
| `NEO4J_PASSWORD` | Password set when creating the Neo4j instance |
| `NEO4J_DATABASE` | Neo4j database (default `neo4j`) |

## API Endpoints

Games, players, teams, awards, draft, umpires and game connections — see
`backend/main.py` for the full route list. All routes are read-only
(`GET`) and return JSON from `queries.py` (SQL Server) or
`graph_queries.py` (Neo4j).

## Part of

[mlb_dlt](https://github.com/keithwsmith/mlb_dlt.git) — MLB Stats API → SQL Server data warehouse

---
*Generated 2026-12-23*
