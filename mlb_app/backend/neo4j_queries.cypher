// =====================================================================
// Sample queries for the graph built by neo4j_sync.py
// Paste any block into Neo4j Browser (Neo4j Desktop -> Open).
// Swap the example ids/names for your own.
// =====================================================================

// ---- 0. See the model ------------------------------------------------
CALL db.schema.visualization();


// ---- 1. One player's whole neighbourhood (great in the graph view) ----
MATCH (p:Person {full_name: 'Mike Trout'})-[r]-(x)
RETURN p, r, x;


// ---- 2. Every team a player has been on, in order ---------------------
MATCH (p:Person {full_name: 'Mike Trout'})-[r:PLAYED_FOR]->(t:Team)
RETURN t.team_name AS team, r.season AS season, r.level AS level,
       r.position AS position, r.status AS status,
       r.effective_date AS from, r.end_date AS to
ORDER BY r.effective_date;


// ---- 3. Current roster of a team (MLB club + its affiliates) ----------
MATCH (p:Person)-[r:PLAYED_FOR {is_current: true}]->(t:Team {abbreviation: 'LAA'})
RETURN p.full_name AS player, r.affiliate_team_name AS assigned_to,
       r.level AS level, r.position_abbr AS pos, r.jersey_number AS num
ORDER BY r.level, p.full_name;


// ---- 4. A team's minor-league system -----------------------------------
MATCH (aff:Team)-[a:AFFILIATE_OF]->(org:Team {abbreviation: 'LAA'})
RETURN aff.team_name AS affiliate, a.level AS level
ORDER BY level;


// ---- 5. Draft class: who a team drafted in a year ----------------------
MATCH (p:Person)-[d:DRAFTED_BY {draft_year: 2009}]->(t:Team {abbreviation: 'LAA'})
OPTIONAL MATCH (p)-[:ATTENDED]->(s:School)
RETURN d.pick_number AS pick, p.full_name AS player,
       p.primary_position_abbr AS pos, s.name AS school
ORDER BY pick;


// ---- 6. Drafted by one team, played for another ------------------------
MATCH (p:Person)-[d:DRAFTED_BY {is_latest_draft: true}]->(drafter:Team)
MATCH (p)-[r:PLAYED_FOR {is_current: true}]->(now:Team)
WHERE drafter <> now
RETURN p.full_name AS player, drafter.team_name AS drafted_by,
       d.draft_year AS year, now.team_name AS plays_for
ORDER BY year DESC
LIMIT 100;


// ---- 7. Players a team drafted who never reached the majors ------------
MATCH (p:Person)-[d:DRAFTED_BY {is_latest_draft: true}]->(t:Team {abbreviation: 'LAA'})
WHERE p.mlb_debut_date IS NULL AND d.draft_year <= 2018
RETURN d.draft_year AS year, count(p) AS never_debuted
ORDER BY year DESC;


// ---- 8. Schools that produce the most MLB players ----------------------
MATCH (s:School)<-[:ATTENDED]-(p:Person)
WHERE p.mlb_debut_date IS NOT NULL
RETURN s.name AS school, s.state AS state, count(DISTINCT p) AS mlb_players
ORDER BY mlb_players DESC
LIMIT 25;


// ---- 9. Players drafted more than once (e.g. out of HS, then college) --
MATCH (p:Person)-[d:DRAFTED_BY]->(t:Team)
WITH p, collect({year: d.draft_year, team: t.team_name, pick: d.pick_number}) AS drafts
WHERE size(drafts) > 1
RETURN p.full_name AS player, drafts
ORDER BY size(drafts) DESC
LIMIT 50;


// ---- 10. Teammates: overlapping stints on the same team ----------------
// Teammates = same club AND same affiliate (so an AAA call-up isn't
// counted as an MLB teammate), with overlapping PLAYED_FOR date ranges.
MATCH (a:Person {full_name: 'Mike Trout'})-[r1:PLAYED_FOR]->(t:Team)<-[r2:PLAYED_FOR]-(b:Person)
WHERE a <> b
  AND coalesce(r1.affiliate_team_id, t.team_id) = coalesce(r2.affiliate_team_id, t.team_id)
  AND r1.effective_date <= coalesce(r2.end_date, date())
  AND r2.effective_date <= coalesce(r1.end_date, date())
RETURN DISTINCT b.full_name AS teammate, t.team_name AS team, r2.season AS season
ORDER BY season DESC, teammate;


// ---- 11. Former players who became managers/coaches --------------------
MATCH (p:Player)
WHERE p:Manager OR p:Coach
OPTIONAL MATCH (p)-[d:DRAFTED_BY]->(t:Team)
RETURN p.full_name AS name, labels(p) AS roles,
       collect(DISTINCT t.team_name) AS drafted_by
ORDER BY name;


// ---- 12. Everyone from the same high school or college as a player ----
MATCH (p:Person {full_name: 'Mike Trout'})-[:ATTENDED]->(s:School)<-[a:ATTENDED]-(other:Person)
WHERE other <> p
RETURN s.name AS school, s.school_type AS type, other.full_name AS person,
       labels(other) AS roles
ORDER BY school, person;


// ---- 13. Colleges that produced the most managers and coaches ---------
MATCH (s:School {school_type: 'College'})<-[:ATTENDED]-(p:Person)
WHERE p:Manager OR p:Coach
RETURN s.name AS college, s.state AS state,
       count(DISTINCT p) AS coaches_and_managers,
       collect(DISTINCT p.full_name)[0..10] AS examples
ORDER BY coaches_and_managers DESC
LIMIT 25;


// ---- 14. Where people were born (birthplace now comes from dim_person) -
MATCH (p:Player)
WHERE p.birth_country IS NOT NULL
RETURN p.birth_country AS country, p.birth_state AS state, count(*) AS players
ORDER BY players DESC
LIMIT 25;
