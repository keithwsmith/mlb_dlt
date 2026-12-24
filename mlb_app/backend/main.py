from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

import queries
import graph_queries
import game_connections
from db import run_query, run_query_one
from graph_db import GraphUnavailable, close_driver, run_graph, run_graph_one

app = FastAPI(title="MLB Explorer API")

# Local dev SPA on a different port than the API — wide open CORS is fine
# for a single-user local tool. Tighten this before deploying anywhere else.
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


# An *unhandled* exception (e.g. a raw pyodbc/SQL error) normally gets
# turned into a 500 by Starlette's outermost error middleware, which sits
# outside CORSMiddleware — so the response has no CORS headers, and the
# browser can't read it. fetch() then reports a generic network failure
# ("Failed to fetch") instead of the real error. Catching it here, inside
# the app, means CORSMiddleware still gets to stamp the response on its
# way out, so the frontend actually sees what went wrong.
@app.exception_handler(Exception)
async def unhandled_exception_handler(request, exc):
    return JSONResponse(status_code=500, content={"detail": str(exc)})


# Neo4j not running / not configured -> 503 with a readable message for the
# Connections popup. FastAPI picks this over the catch-all handler above
# because GraphUnavailable is the more specific exception class.
@app.exception_handler(GraphUnavailable)
async def graph_unavailable_handler(request, exc):
    return JSONResponse(status_code=503, content={"detail": str(exc), "graph_unavailable": True})


@app.on_event("shutdown")
def _close_graph_driver():
    close_driver()


def not_found(what: str):
    raise HTTPException(status_code=404, detail=f"{what} not found")


# ---------------------------------------------------------------------------
# Games
# ---------------------------------------------------------------------------

@app.get("/api/seasons")
def get_seasons():
    return run_query(queries.SEASONS)


@app.get("/api/teams")
def get_teams():
    return run_query(queries.TEAMS)


@app.get("/api/games")
def get_games(season: int | None = None, team_id: int | None = None, opponent_id: int | None = None):
    """
    Supports the three dropdown flows from the spec:
      - ?season=2024                          -> every game that season
      - ?team_id=147                          -> every game for that team
      - ?team_id=147&opponent_id=111          -> that head-to-head matchup
    """
    if team_id and opponent_id:
        return run_query(queries.GAMES_BY_TEAM_AND_OPPONENT, (team_id, opponent_id, opponent_id, team_id))
    if team_id:
        return run_query(queries.GAMES_BY_TEAM, (team_id, team_id))
    if season:
        return run_query(queries.GAMES_BY_SEASON, (season,))
    raise HTTPException(status_code=400, detail="Provide season or team_id")


@app.get("/api/games/{game_pk}/details")
def get_game_details(game_pk: int):
    row = run_query_one(queries.GAME_DETAILS, (game_pk,))
    if not row:
        not_found("Game details")
    return row


@app.get("/api/games/{game_pk}/matchup")
def get_game_matchup(game_pk: int):
    row = run_query_one(queries.GAME_MATCHUP, (game_pk,))
    if not row:
        not_found("Game")
    return row


@app.get("/api/games/{game_pk}/umpires")
def get_game_umpires(game_pk: int):
    return run_query(queries.GAME_UMPIRES, (game_pk,))


@app.get("/api/games/{game_pk}/umpire-performance")
def get_game_umpire_performance(game_pk: int):
    return run_query(queries.GAME_UMPIRE_PERFORMANCE, (game_pk,))


@app.get("/api/games/{game_pk}/venue")
def get_game_venue(game_pk: int):
    row = run_query_one(queries.GAME_VENUE, (game_pk,))
    if not row:
        not_found("Venue")
    return row


@app.get("/api/games/{game_pk}/players")
def get_game_players(game_pk: int):
    return run_query(queries.GAME_PLAYER_DETAIL, (game_pk,))


@app.get("/api/games/{game_pk}/players-stats")
def get_game_players_stats(game_pk: int):
    return run_query(queries.GAME_PLAYERS_STATS, (game_pk,))


@app.get("/api/games/{game_pk}/players/{player_id}/connections")
def get_game_player_connections(game_pk: int, player_id: int):
    """Other players on this game's roster who share a birthplace, a team,
    a high school or a college with player_id. Roster from SQL Server,
    connections from Neo4j (built by neo4j_sync.py). Rules: game_connections.py."""
    roster = run_query(queries.GAME_ROSTER, (game_pk,))
    me = next((r for r in roster if int(r["player_id"]) == player_id), None)
    if not me:
        not_found("Player in this game's box score")
    others = [r for r in roster if int(r["player_id"]) != player_id]

    player = run_graph_one(graph_queries.PLAYER_BIRTHPLACE, player_id=player_id)
    rows = []
    if player and others:
        rows = run_graph(
            graph_queries.GAME_ROSTER_CONNECTIONS,
            player_id=player_id,
            my_team=me["team_id"],
            roster=[{"id": int(r["player_id"]), "team_id": r["team_id"]} for r in others],
        )
    return game_connections.build(player, me, others, rows)



# ---------------------------------------------------------------------------
# Ballpark dimensions for the spray chart
# ---------------------------------------------------------------------------
_VENUE_DIMENSIONS = ("left_line", "left", "left_center", "center",
                     "right_center", "right", "right_line")


def _game_venue(game_pk: int):
    """Venue name and outfield distances (ft) from dim_venue's *_ft columns
    (queries.GAME_VENUE_DIMENSIONS). Missing distances are left out."""
    try:
        row = run_query_one(queries.GAME_VENUE_DIMENSIONS, (game_pk,))
    except Exception as e:
        print(f"[pitches] venue lookup failed for game {game_pk}: {e}")
        return None
    if not row:
        return None
    return {
        "venue_name": row.get("venue_name"),
        "dimensions": {k: int(row[k]) for k in _VENUE_DIMENSIONS if row.get(k)},
    }


@app.get("/api/games/{game_pk}/players/{player_id}/pitches")
def get_game_player_pitches(game_pk: int, player_id: int, role: str = "pitcher"):
    """Pitches popup on the game page: every pitch player_id threw
    (role=pitcher) or saw (role=batter) in game_pk, grouped into at-bats.
    Each at-bat carries the batter's ABS zone (the same for every pitch,
    since it comes from his height) and the at-bat result. Rows come from
    silver.mart_pitch_zone (queries.GAME_PITCHES_AS_*)."""
    sql = queries.GAME_PITCHES_AS_BATTER if role == "batter" else queries.GAME_PITCHES_AS_PITCHER
    rows = run_query(sql, (game_pk, player_id))

    at_bats = []
    for r in rows:
        if not at_bats or at_bats[-1]["at_bat_index"] != r["at_bat_index"]:
            at_bats.append({
                "at_bat_index": r["at_bat_index"],
                "pitcher_id": r["pitcher_id"], "pitcher_name": r["pitcher_name"],
                "pitcher_hand": r["pitcher_hand"],
                "batter_id": r["batter_id"], "batter_name": r["batter_name"],
                "batter_side": r["batter_side"],
                "batter_height_ft": r["batter_height_ft"],
                "abs_zone_top": r["abs_zone_top"], "abs_zone_bottom": r["abs_zone_bottom"],
                "sz_top": r["sz_top"], "sz_bot": r["sz_bot"],
                "pa_result": None, "pa_description": None, "pa_rbi": None,
                "pitches": [],
            })
        ab = at_bats[-1]
        # Statcast's zone moves with the batter's stance: keep the latest one.
        if r["sz_top"] is not None:
            ab["sz_top"], ab["sz_bot"] = r["sz_top"], r["sz_bot"]
        if r["is_last_pitch_of_pa"]:
            ab["pa_result"], ab["pa_description"], ab["pa_rbi"] = (
                r["pa_result"], r["pa_description"], r["pa_rbi"])
        ab["pitches"].append(r)

    return {"game_pk": game_pk, "player_id": player_id, "role": role,
            "pitch_count": len(rows), "at_bats": at_bats,
            # ballpark name and outfield distances, for the spray chart
            "venue": _game_venue(game_pk) if any(r["is_in_play"] for r in rows) else None}


@app.get("/api/games/{game_pk}/team-records")
def get_game_team_records(game_pk: int):
    return run_query(queries.GAME_TEAM_RECORDS, (game_pk,))


# ---------------------------------------------------------------------------
# Players
# ---------------------------------------------------------------------------

@app.get("/api/players")
def get_players():
    return run_query(queries.ALL_PLAYERS)


@app.get("/api/venues")
def get_venues():
    return run_query(queries.ALL_VENUES)


@app.get("/api/players/{player_id}")
def get_player_detail(player_id: int):
    row = run_query_one(queries.PLAYER_DETAIL, (player_id,))
    if not row:
        not_found("Player")
    return row


@app.get("/api/players/{player_id}/at-bats")
def get_player_at_bats(player_id: int, role: str = "batter"):
    """role=batter (default) or role=pitcher, per the spec's branching logic."""
    if role == "pitcher":
        return run_query(queries.PLAYER_PITCHING_AT_BATS, (player_id,))
    return run_query(queries.PLAYER_BATTING_AT_BATS, (player_id,))


@app.get("/api/players/{player_id}/draft")
def get_player_draft(player_id: int):
    """Returns the player's single most recent draft record (not a list) —
    PLAYER_DRAFT already orders by draft_year DESC and takes TOP 1, since a
    player can be drafted more than once (e.g. high school, then college)."""
    return run_query_one(queries.PLAYER_DRAFT, (player_id,)) or {}


@app.get("/api/players/{player_id}/awards")
def get_player_awards(player_id: int):
    return run_query(queries.PLAYER_AWARDS, (player_id,))


@app.get("/api/players/{player_id}/transactions")
def get_player_transactions(player_id: int):
    return run_query(queries.PLAYER_TRANSACTIONS, (player_id,))


@app.get("/api/players/{player_id}/matchups")
def get_player_matchups(player_id: int, game_pk: int, role: str = "batter"):
    """Matchup popup on the game page: the player's career head-to-head
    (gold.gold_batter_pitcher_career) against every opponent in game_pk --
    opposing pitchers who pitched (role=batter) or opposing batters who
    batted (role=pitcher). Opponents never faced come back with NULL stats.
    Params for both queries: (player_id, game_pk, player_id)."""
    sql = queries.PLAYER_MATCHUPS_AS_PITCHER if role == "pitcher" else queries.PLAYER_MATCHUPS_AS_BATTER
    return run_query(sql, (player_id, game_pk, player_id))


@app.get("/api/players/{player_id}/season-stats")
def get_player_season_stats(player_id: int):
    return run_query(queries.PLAYER_SEASON_STATS, (player_id,))


@app.get("/api/players/{player_id}/ytd")
def get_player_ytd(player_id: int, game_pk: int, role: str = "batter"):
    """YTD popup. role ("batter"/"pitcher") comes from the frontend, which
    already knows it per-row from GAME_PLAYERS_STATS' player_role.

    Both PLAYER_YTD_BATTING and PLAYER_YTD_PITCHING sum
    silver.int_player_game_stats for every game this season (same game
    type) up to and including game_pk. Their placeholders are, in order:
        cur.game_pk = ?   then   s.player_id = ?
    so the params MUST be (game_pk, player_id).
    """
    game = run_query_one(queries.GAME_SEASON, (game_pk,))
    if not game:
        not_found("Game")

    sql = queries.PLAYER_YTD_PITCHING if role == "pitcher" else queries.PLAYER_YTD_BATTING
    return run_query_one(sql, (game_pk, player_id)) or {}


# ---------------------------------------------------------------------------
# Teams
# ---------------------------------------------------------------------------

@app.get("/api/teams/{team_id}")
def get_team_detail(team_id: int):
    row = run_query_one(queries.TEAM_DETAIL, (team_id,))
    if not row:
        not_found("Team")
    return row


@app.get("/api/teams/{team_id}/venue")
def get_team_venue(team_id: int):
    row = run_query_one(queries.TEAM_VENUE, (team_id,))
    if not row:
        not_found("Venue")
    return row


@app.get("/api/teams/{team_id}/players")
def get_team_players(team_id: int, game_pk: int | None = None):
    """Players tab "Team" dropdown: everyone who appeared for this team in
    one season -- the season of game_pk when a game is selected, otherwise
    the team's most recent season with data."""
    if game_pk:
        game = run_query_one(queries.GAME_SEASON, (game_pk,))
        if not game:
            not_found("Game")
        season = game["season"]
    else:
        row = run_query_one(queries.TEAM_LATEST_SEASON, (team_id,))
        season = row["season"] if row else None
        if season is None:
            return []
    return run_query(queries.TEAM_PLAYERS, (team_id, season))


@app.get("/api/teams/{team_id}/draft")
def get_team_draft(team_id: int):
    return run_query(queries.TEAM_DRAFT, (team_id,))


# ---------------------------------------------------------------------------
# Standalone menu items
# ---------------------------------------------------------------------------

@app.get("/api/awards")
def get_awards():
    return run_query(queries.ALL_AWARDS)


@app.get("/api/draft")
def get_draft():
    return run_query(queries.ALL_DRAFT_PICKS)


@app.get("/api/umpires")
def get_umpires():
    return run_query(queries.ALL_UMPIRES)


# ---------------------------------------------------------------------------
# Matchups & Pitcher — placeholders, spec didn't define these
# ---------------------------------------------------------------------------

@app.get("/api/matchups")
def get_matchups():
    return {"status": "not_specified", "message": "Tell me what a Matchup should show and I'll build it."}


@app.get("/api/pitchers")
def get_pitchers():
    return {"status": "not_specified", "message": "Tell me what the Pitcher menu should show and I'll build it."}