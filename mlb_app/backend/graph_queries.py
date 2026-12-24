"""
All Cypher for the game Connections popup -- the graph counterpart of
queries.py. The graph is built by neo4j_sync.py:

    (:Person)-[:PLAYED_FOR {season, level, affiliate_team_id, effective_date, end_date}]->(:Team)
    (:Person)-[:ATTENDED {level}]->(:School)
    (:Person {birth_city, birth_state, birth_country,
              home_city, home_state, home_country})   home = where he lived when drafted

Pattern comprehensions are used instead of CALL/COUNT subqueries so this
runs on Neo4j 4.4 as well as 5.x and newer.
"""

# One row per OTHER player on the game roster, with the raw evidence for
# each kind of connection. main.py turns this into readable connections and
# drops players with none.
#
# Params:
#   $player_id  the player the popup is for
#   $my_team    that player's team_id in this game
#   $roster     [{id, team_id}] for everyone else in the game
#
# Teams: a club both players are on in THIS game is ignored at the MLB
# level (they're obviously teammates) but still counts at its minor-league
# affiliates, so "came up together" still shows.
GAME_ROSTER_CONNECTIONS = """
    MATCH (a:Person {person_id: $player_id})
    UNWIND $roster AS m
    MATCH (b:Person {person_id: m.id})
    WHERE b <> a
    WITH a, b, m, (m.team_id = $my_team) AS same_game_team
    RETURN
        b.person_id     AS person_id,
        b.full_name     AS full_name,
        b.birth_city    AS birth_city,
        b.birth_state   AS birth_state,
        b.birth_country AS birth_country,
        b.home_city     AS home_city,
        b.home_state    AS home_state,
        b.home_country  AS home_country,

        // Overlapping stints on the same club + same affiliate.
        [(a)-[r1:PLAYED_FOR]->(t:Team)<-[r2:PLAYED_FOR]-(b)
            WHERE coalesce(r1.affiliate_team_id, t.team_id) = coalesce(r2.affiliate_team_id, t.team_id)
              AND r1.effective_date IS NOT NULL AND r2.effective_date IS NOT NULL
              AND r1.effective_date <= coalesce(r2.end_date, date())
              AND r2.effective_date <= coalesce(r1.end_date, date())
              AND NOT (same_game_team AND t.team_id = $my_team
                       AND coalesce(r1.affiliate_team_id, t.team_id) = t.team_id)
            | {team_id: t.team_id,
               team:    coalesce(r1.affiliate_team_name, t.team_name),
               club:    t.team_name,
               abbr:    t.abbreviation,
               level:   coalesce(r1.level, r2.level),
               season:  coalesce(r2.season, r1.season)}] AS together,

        // Same club at any time (not necessarily together).
        [(a)-[:PLAYED_FOR]->(t:Team)<-[:PLAYED_FOR]-(b)
            WHERE NOT (same_game_team AND t.team_id = $my_team)
            | {team_id: t.team_id, club: t.team_name, abbr: t.abbreviation}] AS shared_clubs,

        [(a)-[x:ATTENDED]->(s:School)<-[y:ATTENDED]-(b)
            | {name: s.name, city: s.city, state: s.state,
               level: coalesce(x.level, y.level, s.school_type),
               school_class: coalesce(x.school_class, y.school_class)}] AS schools
"""

PLAYER_BIRTHPLACE = """
    MATCH (a:Person {person_id: $player_id})
    RETURN a.full_name AS full_name, a.birth_city AS birth_city,
           a.birth_state AS birth_state, a.birth_country AS birth_country,
           a.home_city AS home_city, a.home_state AS home_state,
           a.home_country AS home_country
"""
