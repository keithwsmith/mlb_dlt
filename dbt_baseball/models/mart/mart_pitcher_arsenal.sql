{{
    config(
        materialized='incremental',
        unique_key=['season', 'pitcher_id', 'pitch_type_code']
    )
}}

/*
    Pitcher arsenal breakdown by pitch type per season.
    How each pitch type performs: usage, velocity, movement, results.

    Grain: one row per season + pitcher_id + pitch_type_code.
    Batter columns are deliberately not included: grouping by batter split
    every pitch type into one row per batter faced, which broke this grain
    (and the unique_combination_of_columns test) and made the stats per batter.

    pitcher_hand is taken with max() rather than grouped on, so a
    switch-pitcher can't split one pitch type into two rows. Arm-side break
    is signed per pitch, using that pitch's own pitcher_hand, so
    switch-pitchers are still handled correctly.
*/

{% if is_incremental() %}
-- Pitcher-seasons that have new pitches since the last run. All of their
-- pitches are re-aggregated below (not just the new ones), because each row
-- is a season total and usage_pct needs every pitch type for that
-- pitcher-season. The unique_key merge then replaces those rows in full.
with changed_pitcher_seasons as (
    select distinct season, pitcher_id
    from {{ ref('int_pitches_enriched') }}
    where pitch_type_code is not null
      and load_id > (select max(load_id) from {{ this }})
),

pitches as (
    select p.*
    from {{ ref('int_pitches_enriched') }} p
    where p.pitch_type_code is not null
      and exists (
          select 1
          from changed_pitcher_seasons c
          where c.season = p.season
            and c.pitcher_id = p.pitcher_id
      )
),
{% else %}
with pitches as (
    select * from {{ ref('int_pitches_enriched') }}
    where pitch_type_code is not null
),
{% endif %}

pitch_types as (
    select * from {{ ref('dim_pitch_type') }}
)

select
    p.season,
    p.pitcher_id,
    -- max() rather than grouping by name, so a name spelled differently
    -- across loads can't split one pitcher into two rows
    max(p.pitcher_name)                                         as pitcher_name,
    -- 'R' / 'L'
    max(p.pitcher_hand)                                             as pitcher_hand,
    p.pitch_type_code,
    pt.pitch_type_description,
    pt.pitch_category,
    max(p.load_id)                                              as load_id,
    -- usage
    count(*)                                                    as total_thrown,
    -- velocity
    avg(p.release_speed)                                        as avg_velo,
    max(p.release_speed)                                        as max_velo,
    min(p.release_speed)                                        as min_velo,
    -- movement
    avg(p.pfx_x)                                                as avg_h_break,
    -- Horizontal break in inches, handedness-normalized:
    -- positive = arm side (toward the pitcher's throwing-arm side),
    -- negative = glove side. pfx_x is catcher's view, where a RHP's arm side
    -- is negative, so flip the sign for right-handers. NULL if pitcher_hand is
    -- missing, rather than guessing a sign. (int_pitches_enriched calls the
    -- throwing hand pitcher_hand; there is no p_throws column.)
    round(avg(p.pfx_x * 12
        * case p.pitcher_hand when 'R' then -1.0 when 'L' then 1.0 end), 1)
                                                                as avg_arm_side_break_in,
    avg(p.pfx_z)                                                as avg_v_break,
    avg(p.break_vertical_induced)                               as avg_ivb,
    -- spin
    avg(cast(p.spin_rate as float))                             as avg_spin_rate,
    avg(cast(p.spin_direction as float))                        as avg_spin_direction,
    -- release
    avg(p.release_pos_x)                                        as avg_release_x,
    avg(p.release_pos_z)                                        as avg_release_z,
    avg(p.extension)                                            as avg_extension,
    -- results
    sum(cast(p.is_swing as int))                                as swings,
    sum(cast(p.is_whiff as int))                                as whiffs,
    sum(cast(p.is_called_strike as int))                        as called_strikes,
    sum(cast(p.is_chase as int))                                as chases,
    sum(cast(p.is_in_play as int))                              as in_play,
    sum(cast(p.is_foul as int))                                 as fouls,
    sum(cast(p.is_strike as int))                               as strikes,
    -- zone
    sum(cast(p.is_in_strike_zone as int))                       as in_zone,
    -- FIX (edge case): is_in_strike_zone is NULL for untracked pitches, so
    -- count out-of-zone pitches explicitly rather than deriving them as
    -- count(*) - in_zone, which would fold untracked pitches into "out of
    -- zone" and inflate chase_pct's denominator.
    sum(case when p.is_in_strike_zone = 0 then 1 else 0 end)   as out_of_zone_pitches,
    sum(cast(p.is_edge_pitch as int))                           as edge_pitches,
    -- rates
    round(cast(sum(cast(p.is_whiff as int)) as float)
        / nullif(sum(cast(p.is_swing as int)), 0), 3)           as whiff_pct,
    round(cast(sum(cast(p.is_chase as int)) as float)
        / nullif(sum(case when p.is_in_strike_zone = 0 then 1 else 0 end), 0), 3) as chase_pct,
    round(cast(sum(cast(p.is_in_strike_zone as int)) as float)
        / nullif(count(*), 0), 3)                               as zone_pct,
    round(cast(sum(cast(p.is_strike as int)) as float)
        / nullif(count(*), 0), 3)                               as strike_pct,
    round(cast(count(*) as float)
        / nullif(sum(count(*)) over (partition by p.season, p.pitcher_id), 0), 3) as usage_pct
from pitches p
left join pitch_types pt
    on p.pitch_type_code = pt.pitch_type_code
group by
    p.season,
    p.pitcher_id,
    p.pitch_type_code,
    pt.pitch_type_description,
    pt.pitch_category
