{{
    config(
        materialized='incremental',
        unique_key='_dlt_id',
        on_schema_change='sync_all_columns'
    )
}}

WITH source_stats AS (
    SELECT
        -- Player and team identification
        player__id AS player_id,
        team__id AS team_id,
        season,
        
        -- The source now splits every stat into batting_stat__,
        -- pitching_stat__ and fielding_stat__ column families (the old
        -- shared stat__ columns are gone).

        -- Common fields (taken from whichever family has a value)
        COALESCE(batting_stat__age, pitching_stat__age, fielding_stat__age) AS age,
        COALESCE(batting_stat__games_played, pitching_stat__games_played,
                 fielding_stat__games_played)                               AS games_played,
        COALESCE(pitching_stat__games_started, fielding_stat__games_started) AS games_started,

        -- Batting stats
        batting_stat__at_bats AS at_bats,
        batting_stat__runs AS runs,
        batting_stat__hits AS hits,
        batting_stat__doubles AS doubles,
        batting_stat__triples AS triples,
        batting_stat__home_runs AS home_runs,
        batting_stat__rbi AS rbi,
        batting_stat__stolen_bases AS stolen_bases,
        batting_stat__caught_stealing AS caught_stealing,
        batting_stat__base_on_balls AS walks,
        batting_stat__strike_outs AS strikeouts,
        batting_stat__ground_into_double_play AS ground_into_double_play,
		TRY_CAST(batting_stat__avg AS DECIMAL(5,3)) AS batting_average,
		TRY_CAST(batting_stat__obp AS DECIMAL(5,3)) AS on_base_percentage,
		TRY_CAST(batting_stat__slg AS DECIMAL(5,3)) AS slugging_percentage,
		TRY_CAST(batting_stat__ops AS DECIMAL(5,3)) AS ops,

        -- Pitching stats
        pitching_stat__wins AS wins,
        pitching_stat__losses AS losses,
		TRY_CAST(pitching_stat__era           AS DECIMAL(6,2))  AS era,
		TRY_CAST(pitching_stat__hits_per9_inn AS DECIMAL(6,2))  AS hits_per9_inn,
		TRY_CAST(pitching_stat__whip          AS DECIMAL(6,3))  AS whip,
		TRY_CAST(fielding_stat__fielding      AS DECIMAL(5,3))  AS fielding_percentage,
        pitching_stat__games_finished AS games_finished,
        pitching_stat__saves AS saves,
        pitching_stat__save_opportunities AS save_opportunities,
        pitching_stat__holds AS holds,
        pitching_stat__innings_pitched AS innings_pitched,
        pitching_stat__earned_runs AS earned_runs,
        pitching_stat__strike_outs AS strikeouts_pitched,
        pitching_stat__ground_into_double_play AS pitching_ground_into_double_play,  -- double plays induced
        -- Formerly NULL placeholders: the pitching family has these now.
        pitching_stat__hits AS hits_allowed,
        pitching_stat__runs AS runs_allowed,
        pitching_stat__home_runs AS home_runs_allowed,
        pitching_stat__base_on_balls AS walks_allowed,

        -- Fielding stats
        fielding_position__code AS position_code,
        fielding_stat__games AS games_at_position,
        fielding_stat__put_outs AS putouts,
        fielding_stat__assists AS assists,
        fielding_stat__errors AS errors,
        fielding_stat__double_plays AS double_plays,
        
        -- Source fields
        _dlt_load_id,
        _dlt_id
        
    FROM {{ source('dw', 'player_stats') }}
    {% if is_incremental() %}
    WHERE _dlt_load_id > (SELECT MAX(_dlt_load_id) FROM {{ this }})
    {% endif %}
)

SELECT
    -- Dimension keys
    -- FIX: these were previously ps.player_id/ps.team_id/ps.season (raw
    -- natural values) despite being named like resolved surrogate keys,
    -- while the LEFT JOINs to dim_player/dim_teams/dim_season below sat
    -- completely unused. Same bug class as fact_games' home_team_key
    -- issue. Now genuinely selecting each dimension's real surrogate key.
    dp.player_version_key AS player_key,
    dt.team_key AS team_key,
    ds.season_key AS season_key,

    -- Natural key kept alongside the surrogate key, so a stale or missing
    -- player_key can always be traced (and re-resolved) from the fact row.
    ps.player_id,
    ps.team_id,

    -- Common fields
    ps.season,
    ps.age,
    ps.games_played,
    ps.games_started,
    
    -- Batting stats
    ps.at_bats,
    ps.runs,
    ps.hits,
    ps.doubles,
    ps.triples,
    ps.home_runs,
    ps.rbi,
    ps.stolen_bases,
    ps.caught_stealing,
    ps.walks,
    ps.strikeouts,
    ps.ground_into_double_play,
    ps.batting_average,
    ps.on_base_percentage,
    ps.slugging_percentage,
    ps.ops,
    
    -- Pitching stats
    ps.wins,
    ps.losses,
    ps.era,
    ps.games_finished,
    ps.saves,
    ps.save_opportunities,
    ps.holds,
    ps.innings_pitched,
    ps.hits_per9_inn,
    ps.hits_allowed,
    ps.runs_allowed,
    ps.earned_runs,
    ps.home_runs_allowed,
    ps.walks_allowed,
    ps.strikeouts_pitched,
    ps.pitching_ground_into_double_play,
    ps.whip,
    
    -- Fielding stats
    ps.position_code,
    ps.games_at_position,
    ps.putouts,
    ps.assists,
    ps.errors,
    ps.double_plays,
    ps.fielding_percentage,
    
    -- Advanced metrics (placeholder for future calculation)
    CAST(NULL AS FLOAT) AS war,
    
    -- Source fields
    ps._dlt_load_id,
    ps._dlt_id,
    
    -- Audit
    GETDATE() AS created_at,
    GETDATE() AS updated_at
    
FROM source_stats ps

-- Join to player dimension: the version in effect for THIS stat row's season,
-- not the player's current version. (Joining on is_current = 1 gave a 2019
-- stat line the player's 2026 team/position version.)
-- Picks the latest version that started in or before ps.season; if the
-- player's first version starts after ps.season, falls back to the earliest.
OUTER APPLY (
    SELECT TOP 1 d.player_version_key
    FROM {{ ref('dim_player') }} d
    WHERE d.player_id = ps.player_id
    ORDER BY
        CASE WHEN d.effective_season <= ps.season THEN 0 ELSE 1 END,
        CASE WHEN d.effective_season <= ps.season THEN d.effective_season END DESC,
        d.effective_season ASC,
        d.version_number DESC
) dp
    
-- Join to team dimension
LEFT JOIN {{ ref('dim_teams') }} dt
    ON ps.team_id = dt.team_id
    AND ps.season = dt.season
    
    
-- Join to season dimension
LEFT JOIN {{ ref('dim_season') }} ds
    ON ps.season = ds.season