{{
    config(
        materialized='incremental',
        unique_key='event_id',
        on_schema_change='append_new_columns'
    )
}}

/*
    mart_pitch_zone
    ---------------
    One row per pitch, ready for mlb_app's strike-zone chart:

      * the batter's ABS zone (fixed per batter, from his height) and
        Statcast's stance zone for comparison
      * where the pitch crossed the plate (mid-plate, where ABS judges it)
      * the call, and on the last pitch of the at-bat, the result
      * exit velocity, launch angle, distance and spray coordinates when the
        pitch was put in play

    Grain: one row per pitch (event_id), same as int_pitch_abs_zone.
    Both int_pitch_abs_zone and fact_batted_balls come from the same play
    events, so they share event_id.

    The at-bat result:
      * ball in play  -> fact_batted_balls.result_event (Single, Groundout, ...)
      * otherwise     -> worked out from the last pitch and the count:
                         strike with 2 strikes = Strikeout, ball with 3 balls
                         = Walk, H = Hit By Pitch. Rare endings (a dropped
                         third strike, catcher's interference) show as NULL.
*/

with pitches as (

    select *
    from {{ ref('int_pitch_abs_zone') }}
    {% if is_incremental() %}
    where load_id > (select max(load_id) from {{ this }})
    {% endif %}

),

-- the last pitch of each plate appearance carries the at-bat's result
last_pitch as (

    select game_pk, at_bat_index, max(pitch_number) as last_pitch_number
    from {{ ref('int_pitch_abs_zone') }}
    group by game_pk, at_bat_index

),

batted as (

    select
        event_id,
        exit_velocity,
        launch_angle,
        hit_distance,
        trajectory,
        trajectory_abbrev,
        hit_hardness,
        hit_location,
        hit_coord_x,
        hit_coord_y,
        is_hard_hit,
        is_barrel,
        is_sweet_spot,
        is_out,
        is_hit,
        total_bases,
        result_event,
        result_event_type,
        result_description,
        result_rbi
    from {{ ref('fact_batted_balls') }}

),

joined as (

    select
        p.*,
        bb.event_id as bb_event_id,
        bb.exit_velocity, bb.launch_angle, bb.hit_distance,
        bb.trajectory, bb.trajectory_abbrev, bb.hit_hardness, bb.hit_location,
        bb.hit_coord_x, bb.hit_coord_y,
        bb.is_hard_hit, bb.is_barrel, bb.is_sweet_spot,
        bb.is_out, bb.is_hit, bb.total_bases,
        bb.result_event, bb.result_event_type, bb.result_description, bb.result_rbi,
        case when p.pitch_number = lp.last_pitch_number then 1 else 0 end as is_last_pitch_of_pa,
        -- X = in play, out(s); D = in play, no out; E = in play, run(s)
        case when p.pitch_result_code in ('X', 'D', 'E') then 1 else 0 end as is_in_play
    from pitches p
    left join last_pitch lp
        on lp.game_pk = p.game_pk
       and lp.at_bat_index = p.at_bat_index
    left join batted bb
        on bb.event_id = p.event_id

)

select
    -- keys
    event_id,
    load_id,
    game_pk,
    at_bat_index,
    play_id,
    pitch_number,
    season,

    -- who
    pitcher_id,
    pitcher_name,
    pitcher_hand,
    batter_id,
    batter_name,
    batter_side,

    -- count before the pitch
    balls,
    strikes,

    -- the pitch
    pitch_type_code,
    release_speed,

    -- where it crossed the plate, in feet, from the catcher's view
    -- (x = 0 is the middle of the plate, z = height above the ground)
    x_mid_plate,                 -- middle of plate: where ABS judges it
    z_mid_plate,
    plate_x,                     -- front of plate (Statcast)
    plate_z,

    -- the batter's zones
    abs_zone_top,
    abs_zone_bottom,
    sz_top,
    sz_bot,
    batter_height_ft,
    has_abs_location,

    -- call
    pitch_result_code,
    call_code,
    call_description,
    umpire_call,
    is_in_abs_zone,
    inches_outside_abs_zone,
    is_abs_missed_call,
    abs_missed_call_type,
    has_review,

    -- at-bat result (last pitch of the plate appearance only)
    is_last_pitch_of_pa,
    case
        when is_last_pitch_of_pa = 0 then null
        when is_in_play = 1 then coalesce(result_event, 'In play')
        when pitch_result_code = 'H' then 'Hit By Pitch'
        when pitch_result_code in ('B', '*B', 'V') and balls = 3 then 'Walk'
        when pitch_result_code in ('C', 'S', 'W', 'T', 'M', 'L', 'O', 'Q')
             and strikes = 2 then 'Strikeout'
    end                                                       as pa_result,
    case when is_last_pitch_of_pa = 1 and is_in_play = 1
         then result_description end                          as pa_description,
    case when is_last_pitch_of_pa = 1 and is_in_play = 1
         then result_rbi end                                  as pa_rbi,

    -- ball in play
    is_in_play,
    case when bb_event_id is not null then 1 else 0 end       as has_batted_ball_data,
    exit_velocity,
    launch_angle,
    hit_distance,
    trajectory,
    trajectory_abbrev,
    hit_hardness,
    hit_location,
    hit_coord_x,
    hit_coord_y,
    is_hard_hit,
    is_barrel,
    is_sweet_spot,
    is_out,
    is_hit,
    total_bases,

    getdate() as created_at

from joined
