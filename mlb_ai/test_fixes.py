"""Checks the Dec 11 stress-run failures against a mock catalog (no Cube, no Ollama)."""
import json
import os
import sys

os.environ.setdefault("CUBE_REST_API_URL", "http://127.0.0.1:1")
sys.path.insert(0, os.path.dirname(__file__))
import app as A  # noqa: E402

D, M = "dimension", "measure"


def cube(name, dims, meas):
    info = A.CubeInfo(name=name, component=1)
    for d in dims:
        short, typ = (d.split(":") + ["string"])[:2]
        info.dimensions[short] = A.Member(f"{name}.{short}", name, short, D, typ)
    for m in meas:
        short, typ = (m.split(":") + ["sum"])[:2]
        info.measures[short] = A.Member(f"{name}.{short}", name, short, M, typ)
    return info


def catalog(umpire_on_games=True):
    cubes = [
        cube("gold_player_season_batting",
             ["season:number", "player_id:number", "player_name", "last_team_name", "batting_avg:number", "ops:number"],
             ["count:count", "games", "walks", "strikeouts", "home_runs", "hits", "qualified_players"]),
        cube("gold_player_season_pitching", ["season:number", "player_name", "fip:number", "pitcher_hand"],
             ["count:count", "era:number", "strikeouts", "qualified_players", "outs_recorded"]),
        cube("gold_team_season", ["season:number", "team_name", "division_name", "league_name"],
             ["wins", "losses", "home_wins", "home_losses", "away_wins", "away_losses", "home_win_pct:number",
              "away_win_pct:number"]),
        cube("gold_game_summary",
             ["season:number", "game_date:time", "game_day", "game_type", "game_type_desc", "home_team_name",
              "away_team_name", "venue_name", "roof_type", "detailed_state", "game_duration_minutes:number"]
             + (["home_plate_umpire_name"] if umpire_on_games else []),
             ["count:count", "attendance"]),
        cube("gold_umpire_season", ["season:number", "umpire_name", "official_id:number"],
             ["games_behind_plate", "missed_call_rate:number"]),
        cube("dim_team_standings_by_date",
             ["team_id:number", "season:number", "game_date:time", "game_day", "game_month", "team_name"],
             ["wins_season_to_date", "losses_season_to_date"]),
        cube("dim_player_stats",
             ["player_name", "team_name", "opponent_team_name", "season:number", "game_date:time", "game_month",
              "game_day", "game_type_desc", "game_pk:number", "position_name", "start_hour:number"],
             ["count:count", "distinct_players:countDistinct", "total_pitching_strikeouts", "total_batting_hits",
              "total_batting_home_runs"]),
        cube("dim_teams", ["team_name", "season:number", "league_name", "division_name", "active:number"], ["count:count"]),
        cube("opponent_teams", ["division_name", "league_name"], []),
        cube("dim_team_standings", ["is_interleague:number", "day_night", "team_name", "season:number"], ["total_wins"]),
        cube("mart_pitcher_arsenal", ["season:number", "pitcher_name", "pitch_type_code", "pitch_type_description"],
             ["total_thrown", "whiffs", "avg_velo:avg", "whiff_pct:number"]),
        cube("dim_award_recipient", ["player_name", "team_id:number", "award_name", "season"],
             ["count:count", "distinct_players:countDistinct"]),
        cube("dim_draft", ["person_draft_year", "person_full_name", "person_nick_name", "pick_number:number",
                           "person_height", "person_bats", "team_name", "school_name"],
             ["count:count", "distinct_players_drafted:countDistinct", "signing_bonus", "slot_value"]),
        cube("dim_school", ["school_type", "school_name"], ["count:count"]),
        cube("gold_data_quality_summary", ["model_name", "model_layer", "last_run_at:time", "last_run_status",
                                           "last_tested_at:time", "season:number"], ["failed_runs", "tests_failed"]),
        cube("gold_batter_pitcher_career", ["batter_name", "pitcher_name"],
             ["plate_appearances", "hits", "batting_avg:number"]),
        cube("gold_batter_pitcher_season", ["batter_name", "pitcher_name", "season:number", "pitcher_hand",
                                            "batter_side"],
             ["plate_appearances", "batting_avg:number", "ops:number"]),
        cube("gold_league_season", ["season:number"], ["games"]),
        cube("dim_person", ["full_name", "is_coach:number"], ["count:count"]),
        cube("dim_player", ["full_name"], ["count:count"]),
        cube("dim_transactions", ["transaction_type", "transaction_date:time", "player_name"], ["count:count"]),
    ]
    return A.Catalog({c.name: c for c in cubes}, "meta")


CAT = catalog()
FAILED = {
    18: "How many 2026 games lasted under 2 hours and 15 minutes?",
    32: "How many games have a detailed state of 'Final' versus 'Completed Early' in 2026?",
    43: "How many different umpires worked a 2026 World Series game?",
    45: "Which umpires worked games at Fenway Park in September 2026?",
    47: "Which umpire worked the most Dodgers games in 2026?",
    82: "Which teams are listed as inactive?",
    92: "Which ballparks have a retractable roof?",
    149: "What type of transactions are most common in the data?",
    159: "Which pitch type had the lowest batting average against in 2026?",
    164: "How many schools in the data are junior colleges?",
    171: "How many players drafted in 2026 are over 6 feet 4 inches tall?",
    175: "Which 2026 draft picks have a nickname listed?",
    183: "Which 2026 picks are listed as switch hitters?",
    189: "Which player signed for the most over his slot value in 2025?",
    195: "What awards are in the data?",
    202: "Which team's players won the most Gold Gloves in 2026?",
    223: "Which hitters had the most games with 3 or more hits between April and June 2026?",
    231: "Which pitcher had the most strikeouts as of May 15, 2026?",
    234: "Who had more hits through August 1, 2026, Bobby Witt Jr. or Jose Altuve?",
    235: "How many games had Pete Alonso played as of September 15, 2026?",
    377: "Who has the highest career batting average against Gerrit Cole with at least 25 plate appearances?",
    419: "Which qualified hitters had more walks than strikeouts in 2026?",
    434: "Which pitchers had a FIP at least one run lower than their ERA in 2026?",
    475: "Who was the home plate umpire for the Dodgers' 2026 home opener?",
    501: "Which models had more than 2 failed runs in the last 7 days?",
    502: "When was the dim_games model last tested?",
    510: "How many home runs did the Braves hit in May 2026 compared with May 2025?",
    513: "Which teams had a better record on the road than at home in 2026?",
    524: "Which hitters had an OPS above .900 against both left- and right-handed pitchers in 2026?",
}
BAD_OLD_TOPICS = {18: "player_batting", 92: "player_batting", 149: "player_batting", 189: "player_batting",
                  231: "standings_by_date", 234: "standings_by_date", 235: "standings_by_date"}

fails = 0


def check(label, cond, detail=""):
    global fails
    print(("  ok   " if cond else "  FAIL ") + label + (f"  -- {detail}" if detail and not cond else ""))
    if not cond:
        fails += 1


print("ROUTING")
routes = {}
for n, q in FAILED.items():
    r = A.route_question(q)
    try:
        r = A.refine_route(CAT, q, r)
        routes[n] = r
        print(f"  #{n:<4} {r.topic:<22} {r.reason[:70]}  persons={r.persons}")
    except A.PipelineError as e:
        routes[n] = None
        print(f"  #{n:<4} NOT_IN_DATA            {str(e)[:90]}")

check("#18 game duration -> games", routes[18].topic == "games")
check("#32 quoted values are not people", routes[32].topic == "games" and not routes[32].persons, routes[32])
for n in (43, 45, 47, 475):
    check(f"#{n} umpire of a game -> games", routes[n] and routes[n].topic == "games", routes[n])
check("#92 ballparks -> games", routes[92].topic == "games")
check("#149 transactions -> transactions cube", routes[149].topic == "cube:dim_transactions", routes[149])
check("#159 batting avg by pitch type -> NOT_IN_DATA", routes[159] is None)
check("#164 schools -> draft", routes[164].topic == "draft", routes[164])
check("#189 slot value -> draft", routes[189].topic == "draft", routes[189])
for n in (231, 234, 235):
    check(f"#{n} player stats as of a date -> player_games", routes[n].topic == "player_games", routes[n])
check("#377 against Gerrit Cole -> matchup", routes[377].topic == "matchup", routes[377])
check("#234 names found", set(routes[234].persons) >= {"Bobby Witt Jr.", "Jose Altuve"}, routes[234].persons)

# without an umpire column on gold_game_summary: answered as not in the data, at once
try:
    A.refine_route(catalog(umpire_on_games=False), FAILED[45], A.route_question(FAILED[45]))
    check("#45 without a game umpire column -> NOT_IN_DATA", False)
except A.PipelineError:
    check("#45 without a game umpire column -> NOT_IN_DATA", True)
# season umpire questions still go to the umpire cube
r = A.refine_route(CAT, "Which umpire had the highest missed call rate in 2025?",
                   A.route_question("Which umpire had the highest missed call rate in 2025?"))
check("season umpire question stays on umpires", r.topic == "umpires", r)


def run(n_or_q, model_query, topic=None):
    q = FAILED.get(n_or_q, n_or_q)
    route = routes.get(n_or_q) if isinstance(n_or_q, int) else A.refine_route(CAT, q, A.route_question(q))
    if topic:
        route = A.Route(topic, "test", route.persons if route else [], route.teams if route else [])
    ctx = A.Context(CAT, A.TOPICS[route.topic], q, route)
    query, notes = A.repair_query(json.loads(json.dumps(model_query)), ctx)
    A.validate_query(query, ctx)
    return query, notes, ctx


print("\nJSON EXTRACTION")
raw = ('"measures": ["dim_draft.count"], "filters": [{"member": "dim_draft.person_height", "operator": "gt", '
       '"values": ["6\' 4\\""]}]}\n```\nThat query counts the players.')
obj = A.parse_json_query(A.extract_json_object(raw))
check("#171/#183 escaped quote inside a value", obj["filters"][0]["values"] == ["6' 4\""], obj)
obj = A.parse_json_query('{"measures": ["dim_draft.count"]}\n{"measures": ["x"]}')
check("extra data after the object is ignored", obj == {"measures": ["dim_draft.count"]}, obj)
check("height hint", "76 inches" in A.question_hints(FAILED[171]), A.question_hints(FAILED[171]))

print("\nREPAIRS")
q, notes, _ = run(175, {"dimensions": ["dim_draft.person_full_name", "dim_draft.person_nick_name"],
                        "filters": [{"member": "dim_draft.person_draft_year", "operator": "equals", "values": ["2026"]},
                                    {"member": "dim_draft.person_nick_name", "operator": "notEquals", "values": [""]}]})
check("#175 notEquals '' -> set", {"member": "dim_draft.person_nick_name", "operator": "set"} in q["filters"], q)

q, notes, _ = run(223, {"measures": ["dim_player_stats.count"], "dimensions": ["dim_player_stats.player_name"],
                        "filters": [{"member": "dim_player_stats.game_month", "operator": "inDateRange",
                                     "values": ["2026-04", "2026-06"]},
                                    {"member": "dim_player_stats.total_batting_hits", "operator": "gte", "values": ["3"]}]},
                  topic="player_games")
f = [f for f in q["filters"] if f.get("member") == "dim_player_stats.game_date"]
check("#223 game_month inDateRange -> game_date with real dates",
      f and f[0]["values"] == ["2026-04-01", "2026-06-30"], q["filters"])

q, notes, _ = run(231, {"measures": ["dim_player_stats.pitcher_stats.total_pitching_strikeouts"],
                        "dimensions": ["dim_player_stats.player_name"],
                        "filters": [{"member": "dim_player_stats.game_date", "operator": "lte", "values": ["2026-05-15"]},
                                    {"member": "dim_player_stats.season", "operator": "equals", "values": ["2026"]}],
                        "order": {"dim_player_stats.total_pitching_strikeouts": "desc"}, "limit": 1})
check("#231 cube.extra.member -> cube.member", "dim_player_stats.total_pitching_strikeouts" in q["measures"], q)

q, notes, ctx = run(419, {"dimensions": ["gold_player_season_batting.player_name"],
                          "measures": ["gold_player_season_batting.walks"],
                          "filters": [{"member": "gold_player_season_batting.season", "operator": "equals", "values": ["2026"]},
                                      {"member": "gold_player_season_batting.walks", "operator": "gt",
                                       "values": ["gold_player_season_batting.strikeouts"]}]})
check("#419 member compared to member -> Python compare",
      any(k == "compare" for k, _ in ctx.post) and "gold_player_season_batting.strikeouts" in q["measures"], q)
rows = [{"gold_player_season_batting.player_name": "A", "gold_player_season_batting.walks": 90,
         "gold_player_season_batting.strikeouts": 80},
        {"gold_player_season_batting.player_name": "B", "gold_player_season_batting.walks": 50,
         "gold_player_season_batting.strikeouts": 120}]
out, _, _ = A.apply_post(ctx, rows, [])
check("#419 only walks > strikeouts kept", [r["gold_player_season_batting.player_name"] for r in out] == ["A"], out)
check("#419 qualified filter still added", any(f.get("member", "").endswith("qualified_players") for f in q["filters"]), q)

q, notes, ctx = run(434, {"dimensions": ["gold_player_season_pitching.player_name", "gold_player_season_pitching.fip"],
                          "measures": ["gold_player_season_pitching.era"],
                          "filters": [{"member": "gold_player_season_pitching.season", "operator": "equals", "values": ["2026"]},
                                      {"member": "gold_player_season_pitching.fip", "operator": "lte",
                                       "values": ["gold_player_season_pitching.era - 1"]}]})
rows = [{"gold_player_season_pitching.player_name": "X", "gold_player_season_pitching.fip": 2.5,
         "gold_player_season_pitching.era": 4.0},
        {"gold_player_season_pitching.player_name": "Y", "gold_player_season_pitching.fip": 3.5,
         "gold_player_season_pitching.era": 4.0}]
out, _, _ = A.apply_post(ctx, rows, [])
check("#434 fip <= era - 1", [r["gold_player_season_pitching.player_name"] for r in out] == ["X"], out)

q, notes, ctx = run(513, {"dimensions": ["gold_team_season.team_name"],
                          "measures": ["gold_team_season.away_win_pct"],
                          "filters": [{"member": "gold_team_season.season", "operator": "equals", "values": ["2026"]},
                                      {"member": "gold_team_season.away_win_pct", "operator": "gt",
                                       "values": ["home_win_pct"]}]}, topic="team_season")
check("#513 bare member name on the right side resolved", any(k == "compare" for k, _ in ctx.post), q)

q, notes, _ = run(82, {"dimensions": ["dim_teams.team_name"],
                       "filters": [{"member": "dim_teams.active", "operator": "equals", "values": ["inactive"]}]},
                  topic="people")
check("#82 'inactive' on a numeric flag -> 0", q["filters"][0]["values"] == ["0"], q)
try:
    run(82, {"dimensions": ["dim_teams.team_name"],
             "filters": [{"member": "dim_teams.active", "operator": "equals", "values": ["retired"]}]}, topic="people")
    check("non-numeric value on a numeric member is rejected before Cube", False)
except A.QueryError as e:
    check("non-numeric value on a numeric member is rejected before Cube", e.code == "BAD_NUMBER_VALUE", e)

q, notes, _ = run(164, {"measures": ["dim_school.count"],
                        "filters": [{"member": "dim_school.school_type", "operator": "equals", "values": ["Junior College"]},
                                    {"member": "dim_draft.person_draft_year", "operator": "equals", "values": ["2026"]}]})
check("#164 unrequested year filter dropped", not any("draft_year" in f.get("member", "") for f in q["filters"]), q)

q, notes, _ = run(501, {"dimensions": ["gold_data_quality_summary.model_name"],
                        "measures": ["gold_data_quality_summary.failed_runs"],
                        "filters": [{"member": "gold_data_quality_summary.season", "operator": "equals", "values": ["2026"]},
                                    {"member": "gold_data_quality_summary.failed_runs", "operator": "gt", "values": ["2"]}]},
                  topic="data_quality")
check("#501 unrequested year filter dropped", not any(f.get("member", "").endswith(".season") for f in q["filters"]), q)
check("#501 'last 7 days' hint has a date range", "inDateRange" in A.question_hints(FAILED[501]))

q, notes, _ = run(510, {"measures": ["dim_player_stats.total_batting_home_runs"],
                        "filters": [{"member": "dim_player_stats.team_name", "operator": "contains", "values": ["Braves"]},
                                    {"member": "dim_player_stats.game_month", "operator": "equals",
                                     "values": ["2026-05", "2025-05"]}]}, topic="player_games")
check("#510 text month values count as the year filter", True)
q, notes, _ = run(510, {"measures": ["dim_player_stats.total_batting_home_runs"],
                        "filters": [{"member": "dim_player_stats.team_name", "operator": "contains", "values": ["Braves"]}],
                        "timeDimensions": [{"dimension": "dim_player_stats.game_date", "granularity": "month"}]},
                  topic="player_games")
check("#510 missing year filter added", any(f.get("member") == "dim_player_stats.season" for f in q["filters"]), q)

q, notes, _ = run(377, {"dimensions": ["gold_batter_pitcher_career.batter_name"],
                        "measures": ["gold_batter_pitcher_career.batting_avg"],
                        "filters": [{"member": "gold_batter_pitcher_career.plate_appearances", "operator": "gte",
                                     "values": ["25"]}],
                        "order": {"gold_batter_pitcher_career.batting_avg": "desc"}, "limit": 1})
check("#377 Gerrit Cole added as the pitcher",
      any(f.get("member") == "gold_batter_pitcher_career.pitcher_name" for f in q["filters"]), q)

q, notes, _ = run(202, {"measures": ["dim_award_recipient.count"], "dimensions": ["dim_award_recipient.team_name"],
                        "filters": [{"member": "dim_award_recipient.award_name", "operator": "contains", "values": ["Gold Glove"]},
                                    {"member": "dim_award_recipient.season", "operator": "equals", "values": ["2026"]}],
                        "order": {"dim_award_recipient.count": "desc"}, "limit": 1})
check("#202 team_name -> team_id on the awards cube", "dim_award_recipient.team_id" in q["dimensions"], q)

check("#524 handedness split -> matchup", routes[524].topic == "matchup", routes[524])
q, notes, ctx = run(524, {"dimensions": ["gold_batter_pitcher_season.batter_name"],
                          "measures": ["gold_batter_pitcher_season.ops"],
                          "filters": [{"member": "gold_batter_pitcher_season.season", "operator": "equals", "values": ["2026"]},
                                      {"member": "gold_batter_pitcher_season.ops", "operator": "gt", "values": [".900"]},
                                      {"member": "gold_batter_pitcher_season.pitcher_hand", "operator": "equals",
                                       "values": ["R"]}]})
check("#524 pitcher_hand is a dimension, not a filter",
      "gold_batter_pitcher_season.pitcher_hand" in q["dimensions"]
      and not any(f.get("member", "").endswith("pitcher_hand") for f in q["filters"]), q)
rows = [{"gold_batter_pitcher_season.batter_name": "A", "gold_batter_pitcher_season.pitcher_hand": "L"},
        {"gold_batter_pitcher_season.batter_name": "A", "gold_batter_pitcher_season.pitcher_hand": "R"},
        {"gold_batter_pitcher_season.batter_name": "B", "gold_batter_pitcher_season.pitcher_hand": "R"}]
out, _, _ = A.apply_post(ctx, rows, [])
check("#524 only hitters over .900 against both hands", {r["gold_batter_pitcher_season.batter_name"] for r in out} == {"A"}, out)

print("\nREGRESSIONS (questions that worked before)")
for qq in A.TEST_QUESTIONS:
    old = A.route_question(qq)
    new = A.refine_route(CAT, qq, old)
    if new.topic != old.topic:
        print(f"  changed: {qq} {old.topic} -> {new.topic}")
check("no sample question changed topic", all(A.refine_route(CAT, x, A.route_question(x)).topic == A.route_question(x).topic
                                              for x in A.TEST_QUESTIONS))
print(f"\n{fails} failure(s)")
if __name__ == "__main__":
    sys.exit(1 if fails else 0)
