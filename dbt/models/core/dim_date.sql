-- One row per day, from the Walmart M5 calendar seed.
select
    date as date_day,
    d as m5_day,
    wm_yr_wk,
    weekday,
    wday as day_of_wm_week,
    month,
    year,
    weekday in ('Saturday', 'Sunday') as is_weekend,
    event_name_1 as event_name,
    event_type_1 as event_type,
    event_name_1 is not null as has_event,
    snap_CA = 1 as is_snap_day_ca,
    snap_TX = 1 as is_snap_day_tx,
    snap_WI = 1 as is_snap_day_wi
from {{ ref('m5_calendar') }}
