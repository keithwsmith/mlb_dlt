{{
    config(materialized='view')
}}

{#
    Minor league rosters loaded by mlb_load.py (resource milb_rosters):
    which affiliate each minor leaguer was on, per season.

    team_id in dw.milb_rosters is the minor league club; it is renamed
    affiliate_team_id here, and team_id becomes the MLB organization
    (parent_org_id), the same meaning as stg_rosters.team_id and
    stg_milb_players.team_id, so dim_player can stack them.

    One row per player per affiliate per season. If the same player/club/
    season was loaded more than once (repeat loads or several roster
    types), the latest load wins.
#}

with source as (
    select
        person_id                       as player_id,
        full_name,
        jersey_number,
        position_code                   as position__code,
        position_name                   as position__name,
        position_abbreviation           as position__abbreviation,
        status_code                     as status__code,
        status_description,
        roster_type,
        season,
        sport_id,
        level,
        parent_org_id                   as team_id,
        team_id                         as affiliate_team_id,
        team_name                       as affiliate_team_name,
        _dlt_load_id,
        _dlt_id,
        row_number() over (
            partition by person_id, season, team_id
            order by _dlt_load_id desc, _dlt_id desc
        ) as rn
    from {{ source('dw', 'milb_rosters') }}
)

select
    player_id,
    full_name,
    jersey_number,
    position__code,
    position__name,
    position__abbreviation,
    status__code,
    status_description,
    roster_type,
    season,
    sport_id,
    level,
    team_id,
    affiliate_team_id,
    affiliate_team_name,
    _dlt_load_id,
    _dlt_id
from source
where rn = 1
