{{
    config(
        materialized='table',
        unique_key='game_pk',
        indexes=[
            {'columns': ['season']},
            {'columns': ['game_date']},
            {'columns': ['home_team_id']},
            {'columns': ['away_team_id']}
        ]
    )
}}

{#
    All games are kept, whatever their status. Postponed / Cancelled games
    used to be filtered out here, but games that started and were then
    postponed still have pitches, so the marts referenced game_pks that were
    missing from this dimension (13,790 mart_batter_game rows). Use the
    is_postponed / is_cancelled / is_final flags to filter in reports instead.

    dw.games is appended to by dlt, so the same game can appear once per load
    (e.g. 'Postponed' in an early load, 'Final' later). Only the latest row
    per game_pk is kept, so this table has one row per game.
#}

WITH source AS (
    SELECT *
    FROM (
        SELECT
            *,
            ROW_NUMBER() OVER (
                PARTITION BY game_pk
                ORDER BY _dlt_load_id DESC, _dlt_id DESC
            ) AS rn
        FROM {{ source('dw', 'games') }}
        WHERE game_pk IS NOT NULL
    ) g
    WHERE rn = 1
),

typed AS (
    SELECT
        -- PK
        CAST(game_pk AS BIGINT)                    AS game_pk,

        -- Core attributes
        TRY_CAST(season AS INT)                    AS season,
        CAST(game_type AS VARCHAR(10))             AS game_type,

        -- Dates (normalize everything)
        CAST(game_date AS DATETIME2)               AS game_datetime,
        CAST(game_date AS DATE)                    AS game_date,
        TRY_CAST(official_date AS DATE)            AS official_date,

        -- Status
        status__abstract_game_state                AS abstract_game_state,
        status__coded_game_state                   AS coded_game_state,
        status__detailed_state                     AS detailed_state,
        status__status_code                        AS status_code,
        status__start_time_tbd                     AS is_start_time_tbd,

        -- Teams (flatten + normalize naming)
        teams__home__team__id                      AS home_team_id,
		COALESCE(NULLIF(LTRIM(RTRIM(teams__home__team__name)), ''), '') AS home_team_name,
        teams__home__score                         AS home_score,
        -- A tied score has no winner: force both is_winner flags to 0.
        CAST(CASE
            WHEN teams__home__score = teams__away__score THEN 0
            ELSE teams__home__is_winner
        END AS BIT)                                AS home_is_winner,

        teams__away__team__id                      AS away_team_id,
		COALESCE(NULLIF(LTRIM(RTRIM(teams__away__team__name)), ''), '') AS away_team_name,
        teams__away__score                         AS away_score,
        CAST(CASE
            WHEN teams__home__score = teams__away__score THEN 0
            ELSE teams__away__is_winner
        END AS BIT)                                AS away_is_winner,

        -- Venue
		COALESCE(NULLIF(LTRIM(RTRIM(venue__id)), ''), '') AS venue_id,
		COALESCE(NULLIF(LTRIM(RTRIM(venue__name)), ''), '') AS venue_name,
        -- Game metadata
        game_number,
        double_header,
        day_night,
        scheduled_innings,
        games_in_series,
        series_game_number,
        series_description,

        -- Flags
        -- Equal scores = tie. (NULL scores -- e.g. a game not played yet --
        -- never compare equal, so those keep the source value.)
        CAST(CASE
            WHEN teams__home__score = teams__away__score THEN 1
            ELSE is_tie
        END AS BIT)                                AS is_tie,
        public_facing,

        -- Audit
        _dlt_load_id							AS load_id,
        _dlt_id

    FROM source
),

final AS (
    SELECT
        *,

        -- Derived fields (important for analytics)
        CASE
            WHEN home_score > away_score THEN home_team_id
            WHEN away_score > home_score THEN away_team_id
            ELSE NULL
        END AS winning_team_id,

        CASE
            WHEN home_score > away_score THEN away_team_id
            WHEN away_score > home_score THEN home_team_id
            ELSE NULL
        END AS losing_team_id,

        CASE
            WHEN home_score IS NOT NULL AND away_score IS NOT NULL
            THEN home_score - away_score
            ELSE NULL
        END AS run_diff,

        CASE
            WHEN detailed_state = 'Final' THEN 1
            ELSE 0
        END AS is_final,

        CASE
            WHEN detailed_state = 'Postponed' THEN 1
            ELSE 0
        END AS is_postponed,

        CASE
            WHEN detailed_state = 'Cancelled' THEN 1
            ELSE 0
        END AS is_cancelled,

        CASE
            WHEN game_type IN ('R') THEN 'Regular Season'
            WHEN game_type IN ('S') THEN 'Spring Training'
            WHEN game_type IN ('P') THEN 'Postseason'
			WHEN game_type IN ('W') THEN 'World Series'
            WHEN game_type IN ('L') THEN 'League Championship Series'
            WHEN game_type IN ('D') THEN 'Division Series'
			WHEN game_type IN ('F') THEN 'WildCard'
            ELSE 'Other'
        END AS game_type_desc

    FROM typed
)

SELECT * FROM final