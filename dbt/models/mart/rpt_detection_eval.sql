-- How well does ShelfTruth catch planted phantoms at the configured threshold?
-- Reported separately for the tune stores (where the threshold was chosen) and the
-- test stores (never used for tuning). The test row is the honest result.
{% set tune_stores = "'" ~ var('tune_stores') | join("', '") ~ "'" %}
{% set test_stores = "'" ~ var('test_stores') | join("', '") ~ "'" %}

with answer_key as (
    select k.store_id, k.item_id, cast(substr(d.m5_day, 3) as int64) as event_day
    from {{ source('evaluation', 'phantom_answer_key') }} as k
    inner join {{ ref('dim_date') }} as d on d.date_day = k.event_date
),

daily as (
    select
        t.*,
        k.event_day,
        case
            when t.store_id in ({{ tune_stores }}) then 'tune'
            when t.store_id in ({{ test_stores }}) then 'test'
        end as store_group,
        t.phantom_score >= {{ var('phantom_score_threshold') }} as is_flagged
    from {{ ref('mart_inventory_trust') }} as t
    left join answer_key as k on k.store_id = t.store_id and k.item_id = t.item_id
),

per_item_store as (
    select
        store_group,
        store_id,
        item_id,
        max(event_day) as event_day,
        max(case when is_flagged then 1 else 0 end) = 1 as was_flagged,
        min(case when is_flagged and day_index >= event_day then day_index end) as detected_day
    from daily
    group by store_group, store_id, item_id
),

-- Online order lines that failed (nil-pick or substitution) after each phantom began,
-- and how many of those came after ShelfTruth had flagged the item
failed_lines as (
    select
        d.store_id,
        d.item_id,
        sum(d.not_found_lines) as lines_failed_after_phantom,
        sum(case when d.day_index > p.detected_day then d.not_found_lines else 0 end) as lines_protected
    from daily as d
    inner join per_item_store as p on p.store_id = d.store_id and p.item_id = d.item_id
    where d.day_index >= d.event_day
    group by d.store_id, d.item_id
)

select
    p.store_group,
    {{ var('phantom_score_threshold') }} as threshold,
    count(*) as item_stores,
    sum(case when p.event_day is not null then 1 else 0 end) as phantom_events,
    sum(case when p.was_flagged then 1 else 0 end) as flagged,
    sum(case when p.detected_day is not null then 1 else 0 end) as caught,
    round(sum(case when p.detected_day is not null then 1 else 0 end)
          / nullif(sum(case when p.event_day is not null then 1 else 0 end), 0), 3) as recall,
    round(sum(case when p.detected_day is not null then 1 else 0 end)
          / nullif(sum(case when p.was_flagged then 1 else 0 end), 0), 3) as precision,
    approx_quantiles(p.detected_day - p.event_day, 100)[offset(50)] as median_days_to_detect,
    sum(coalesce(f.lines_failed_after_phantom, 0)) as order_lines_failed_after_phantom,
    sum(coalesce(f.lines_protected, 0)) as order_lines_protected
from per_item_store as p
left join failed_lines as f on f.store_id = p.store_id and f.item_id = p.item_id
where p.store_group is not null
group by p.store_group
