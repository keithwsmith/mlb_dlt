{{
    config(
        materialized='incremental',
        unique_key='event_id',
        on_schema_change='append_new_columns'
    )
}}

/*
    Every tracked pitch checked against the batter's ABS (Automated Ball-Strike)
    zone, the zone the ABS Challenge System uses from the 2026 season:

      width   17 inches, the width of home plate (x = -0.708 .. +0.708 ft)
      top     53.5% of the batter's height
      bottom  27%   of the batter's height
      depth   a flat plane at the MIDDLE of the plate, 8.5 in behind the front
      strike  if ANY part of the ball touches the zone (ball radius ~1.45 in)

    Statcast's plate_x / plate_z are measured at the FRONT of the plate
    (y = 17/12 ft). The pitch is moved to mid-plate (y = 8.5/12 ft) using its
    fitted flight path: position release_pos_*, velocity vx0/vy0/vz0 and
    acceleration ax/ay/az, solving y(t) = y_target for t.

    fit_error_ft re-computes the FRONT-of-plate location the same way and
    compares it with Statcast's plate_x / plate_z. It should be about 0; if it
    isn't for most rows, release_pos_* is not the flight-path start point
    (x0/y0/z0) and stg_play_events needs checking.

    Height: MLB's measured heights (without cleats) are not published, so the
    listed height from the people API (dw.mlbplayers, e.g. 6' 2") is used, with
    dim_draft's person_height as a fallback. Treat the zone as an estimate:
    1 inch of height moves the top of the zone by about half an inch.
*/

with pitches as (

    select
        event_id, load_id, game_pk, at_bat_index, play_id, pitch_number, season,
        batter_id, batter_name, batter_side,
        pitcher_id, pitcher_name, pitcher_hand,
        pitch_type_code, release_speed,
        balls, strikes,
        pitch_result_code, call_code, call_description,
        has_review,
        plate_x, plate_z, sz_top, sz_bot,
        release_pos_x as x0, release_pos_y as y0, release_pos_z as z0,
        vx0, vy0, vz0, ax, ay, az
    from {{ ref('int_pitches_enriched') }}
    where is_pitch = 1
    {% if is_incremental() %}
      and load_id > (select max(load_id) from {{ this }})
    {% endif %}

),

-- Listed height, parsed from text like  6' 2"  into feet
heights_people as (

    select
        cast(id as bigint) as person_id,
        height             as height_text,
        'people'           as height_source
    from {{ source('dw', 'mlbplayers') }}
    where height is not null

),

heights_draft as (

    select person_id, max(person_height) as height_text, 'draft' as height_source
    from {{ ref('dim_draft') }}
    where person_height is not null
    group by person_id

),

heights as (

    select person_id, height_text, height_source,
           case when charindex('''', height_text) > 0 then
                try_cast(ltrim(rtrim(left(height_text, charindex('''', height_text) - 1))) as int)
                + coalesce(try_cast(ltrim(rtrim(replace(
                      substring(height_text, charindex('''', height_text) + 1, 10), '"', ''))) as int), 0) / 12.0
           end as height_ft
    from (
        select * from heights_people
        union all
        select d.* from heights_draft d
        where not exists (select 1 from heights_people p where p.person_id = d.person_id)
    ) h

),

timed as (

    select
        p.*,
        h.height_ft            as batter_height_ft,
        h.height_source,
        -- time from the fit's start point to the middle and to the front of the plate
        case when p.vy0 is null or p.y0 is null then null
             when p.ay = 0 then (0.708333 - p.y0) / p.vy0
             when p.vy0 * p.vy0 - 2 * p.ay * (p.y0 - 0.708333) >= 0
             then (-p.vy0 - sqrt(p.vy0 * p.vy0 - 2 * p.ay * (p.y0 - 0.708333))) / p.ay
        end as t_mid,
        case when p.vy0 is null or p.y0 is null then null
             when p.ay = 0 then (1.416667 - p.y0) / p.vy0
             when p.vy0 * p.vy0 - 2 * p.ay * (p.y0 - 1.416667) >= 0
             then (-p.vy0 - sqrt(p.vy0 * p.vy0 - 2 * p.ay * (p.y0 - 1.416667))) / p.ay
        end as t_front
    from pitches p
    left join heights h
        on h.person_id = p.batter_id

),

located as (

    select
        t.*,
        0.535 * t.batter_height_ft                               as abs_zone_top,
        0.27  * t.batter_height_ft                               as abs_zone_bottom,
        t.x0 + t.vx0 * t.t_mid   + 0.5 * t.ax * t.t_mid   * t.t_mid   as x_mid_plate,
        t.z0 + t.vz0 * t.t_mid   + 0.5 * t.az * t.t_mid   * t.t_mid   as z_mid_plate,
        t.x0 + t.vx0 * t.t_front + 0.5 * t.ax * t.t_front * t.t_front as x_front_fit,
        t.z0 + t.vz0 * t.t_front + 0.5 * t.az * t.t_front * t.t_front as z_front_fit
    from timed t

),

classified as (

    select
        l.*,
        case when l.x_mid_plate is not null and l.z_mid_plate is not null
              and l.batter_height_ft between 4.5 and 7.5
             then 1 else 0 end                                    as has_abs_location,

        -- how far the ball's nearest edge is outside the zone, in feet (0 = touching or inside)
        case when l.x_mid_plate is null then null
             else greatest_x.dx end                               as dx_outside_ft,
        case when l.z_mid_plate is null or l.batter_height_ft is null then null
             else greatest_z.dz end                               as dz_outside_ft
    from located l
    cross apply (select case when abs(l.x_mid_plate) - (0.708333 + 0.120833) > 0
                             then abs(l.x_mid_plate) - (0.708333 + 0.120833) else 0 end as dx) greatest_x
    cross apply (select case when l.z_mid_plate > 0.535 * l.batter_height_ft + 0.120833
                             then l.z_mid_plate - (0.535 * l.batter_height_ft + 0.120833)
                             when l.z_mid_plate < 0.27 * l.batter_height_ft - 0.120833
                             then (0.27 * l.batter_height_ft - 0.120833) - l.z_mid_plate
                             else 0 end as dz) greatest_z

)

select
    event_id, load_id, game_pk, at_bat_index, play_id, pitch_number, season,
    batter_id, batter_name, batter_side,
    pitcher_id, pitcher_name, pitcher_hand,
    pitch_type_code, release_speed,
    balls, strikes,
    pitch_result_code, call_code, call_description,
    has_review,

    -- batter's ABS zone
    batter_height_ft,
    height_source,
    abs_zone_top,
    abs_zone_bottom,
    -- Statcast's stance-based zone, for comparison (positive = Statcast's is higher)
    sz_top,
    sz_bot,
    (sz_top - abs_zone_top)    * 12 as sz_top_vs_abs_in,
    (sz_bot - abs_zone_bottom) * 12 as sz_bot_vs_abs_in,

    -- pitch location
    plate_x,                          -- front of plate (Statcast)
    plate_z,
    x_mid_plate,                      -- middle of plate (ABS plane)
    z_mid_plate,
    (z_mid_plate - plate_z) * 12    as drop_front_to_mid_in,
    sqrt(square(x_front_fit - plate_x) + square(z_front_fit - plate_z)) as fit_error_ft,

    has_abs_location,
    case when has_abs_location = 0 then null
         when dx_outside_ft = 0 and dz_outside_ft = 0 then 1 else 0 end            as is_in_abs_zone,
    case when has_abs_location = 0 then null
         else sqrt(square(dx_outside_ft) + square(dz_outside_ft)) * 12 end         as inches_outside_abs_zone,

    -- umpire's call on taken pitches, against the ABS zone
    case when pitch_result_code = 'C'        then 'strike'
         when pitch_result_code in ('B', '*B') then 'ball' end                     as umpire_call,
    case when has_abs_location = 0 or pitch_result_code is null
              or pitch_result_code not in ('C', 'B', '*B') then null
         when pitch_result_code = 'C' and (dx_outside_ft > 0 or dz_outside_ft > 0) then 1
         when pitch_result_code in ('B', '*B') and dx_outside_ft = 0 and dz_outside_ft = 0 then 1
         else 0 end                                                                as is_abs_missed_call,
    case when has_abs_location = 0 then null
         when pitch_result_code = 'C' and (dx_outside_ft > 0 or dz_outside_ft > 0)
              then 'strike outside ABS zone'
         when pitch_result_code in ('B', '*B') and dx_outside_ft = 0 and dz_outside_ft = 0
              then 'ball inside ABS zone' end                                      as abs_missed_call_type,

    getdate() as created_at

from classified
