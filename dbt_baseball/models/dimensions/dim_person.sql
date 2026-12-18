{{ config(materialized='table') }}

{#
    dim_person -- one row per MLB person id:
      - players (MLB and minor league, from dim_player)
      - coaches and managers (dw.team_coaches)
      - anyone else the MLB people registry knows (dw.people_details):
        executives, broadcasters, celebrities, independent / winter league
        players. Load these with:
            python mlb_load.py people_details --scope awards
    A person can be more than one of these (e.g. a former player who became
    a manager). is_other = 1 only for people who are none of player / coach.

    Use this for foreign keys that can hold anyone (award recipients).
    Keep player-only columns (batter_id, pitcher_id, ...) pointed at
    dim_player, which is the stricter check.

    People come from MLB's own registry (/api/v1/people), not from the award
    table itself, so the award relationships test still catches an id MLB
    doesn't know.

    Birthplace and education come from people_details. education_json holds
    MLB's education object:
        {"highschools": [{"name": "...", "city": "...", "state": "..."}],
         "colleges":    [{"name": "...", "city": "...", "state": "..."}]}
    A person can list several schools, so the first high school and first
    college get their own columns, and *_names lists every school.
#}

with players as (
    select
        player_id                     as person_id,
        max(full_name)                as full_name,
        1                             as is_player,
        0                             as is_coach,
        0                             as is_manager,
        0                             as in_people_registry
    from {{ ref('dim_player') }}
    group by player_id
),

coaches as (
    select
        person_id,
        max(full_name)                as full_name,
        0                             as is_player,
        1                             as is_coach,
        max(case when job_id = 'MNGR' then 1 else 0 end) as is_manager,
        0                             as in_people_registry
    from {{ source('dw', 'team_coaches') }}
    where person_id is not null
    group by person_id
),

-- Everyone fetched from /people (coaches, award recipients, and players if
-- people_details was run with --scope all)
registry as (
    select
        id                            as person_id,
        max(full_name)                as full_name,
        0                             as is_player,
        0                             as is_coach,
        0                             as is_manager,
        1                             as in_people_registry
    from {{ source('dw', 'people_details') }}
    where id is not null
    group by id
),

combined as (
    select * from players
    union all
    select * from coaches
    union all
    select * from registry
),

rolled_up as (
    select
        person_id,
        max(full_name)          as full_name,
        max(is_player)          as is_player,
        max(is_coach)           as is_coach,
        max(is_manager)         as is_manager,
        max(in_people_registry) as in_people_registry
    from combined
    group by person_id
),

-- One row per id from people_details (newest dlt load wins), so the join
-- below can never multiply a person. Invalid / empty JSON becomes NULL.
people as (
    select
        id,
        birth_date,
        birth_city,
        birth_state_province,
        birth_country,
        death_date,
        mlb_debut_date,
        case when isjson(education_json) = 1 then education_json end as education_json
    from (
        select
            pd.*,
            row_number() over (partition by pd.id order by pd._dlt_load_id desc) as rn
        from {{ source('dw', 'people_details') }} pd
        where pd.id is not null
    ) x
    where rn = 1
)

select
    {{ dbt_utils.generate_surrogate_key(['r.person_id']) }} as person_key,
    r.person_id,
    r.full_name,
    r.is_player,
    r.is_coach,
    r.is_manager,
    case when r.is_player = 0 and r.is_coach = 0 then 1 else 0 end as is_other,
    case
        when r.is_manager = 1 then 'Manager'
        when r.is_coach   = 1 then 'Coach'
        when r.is_player  = 1 then 'Player'
        else 'Other'
    end                                                       as person_type,

    -- birthplace
    p.birth_date,
    p.birth_city,
    p.birth_state_province,
    p.birth_country,
    p.death_date,
    p.mlb_debut_date,

    -- education: first high school
    json_value(p.education_json, '$.highschools[0].name')  as high_school_name,
    json_value(p.education_json, '$.highschools[0].city')  as high_school_city,
    json_value(p.education_json, '$.highschools[0].state') as high_school_state,

    -- education: first college
    json_value(p.education_json, '$.colleges[0].name')     as college_name,
    json_value(p.education_json, '$.colleges[0].city')     as college_city,
    json_value(p.education_json, '$.colleges[0].state')    as college_state,

    -- education: every school, for people who list more than one
    (select count(*)
       from openjson(p.education_json, '$.highschools'))   as high_school_count,
    (select string_agg(json_value(hs.value, '$.name'), '; ')
       from openjson(p.education_json, '$.highschools') hs) as high_school_names,
    (select count(*)
       from openjson(p.education_json, '$.colleges'))      as college_count,
    (select string_agg(json_value(c.value, '$.name'), '; ')
       from openjson(p.education_json, '$.colleges') c)    as college_names

from rolled_up r
left join people p
    on p.id = r.person_id
