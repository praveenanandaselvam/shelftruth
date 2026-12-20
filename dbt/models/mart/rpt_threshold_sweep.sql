-- Tuning: which phantom_score threshold works best? Uses ONLY the tune stores.
-- An item-store is "flagged" at a threshold if its score ever reached it, and "caught"
-- if it reached it on or after the day its planted phantom happened.
{% set thresholds = [2.0, 3.0, 4.0, 4.5, 5.0, 5.5, 6.0, 7.0, 8.0, 9.0, 10.0] %}
{% set tune_stores = "'" ~ var('tune_stores') | join("', '") ~ "'" %}

with candidates as (
    {% for t in thresholds -%}
    select {{ t }} as threshold{% if not loop.last %} union all{% endif %}
    {% endfor %}
),

answer_key as (
    select k.store_id, k.item_id, cast(substr(d.m5_day, 3) as int64) as event_day
    from {{ source('evaluation', 'phantom_answer_key') }} as k
    inner join {{ ref('dim_date') }} as d on d.date_day = k.event_date
    where k.store_id in ({{ tune_stores }})
),

per_item_store as (
    select
        t.store_id,
        t.item_id,
        max(t.phantom_score) as max_score,
        max(case when t.day_index >= k.event_day then t.phantom_score end) as max_score_after_event,
        max(k.event_day) is not null as had_phantom
    from {{ ref('mart_inventory_trust') }} as t
    left join answer_key as k on k.store_id = t.store_id and k.item_id = t.item_id
    where t.store_id in ({{ tune_stores }})
    group by t.store_id, t.item_id
),

results as (
    select
        c.threshold,
        sum(case when p.had_phantom then 1 else 0 end) as phantom_events,
        sum(case when p.max_score >= c.threshold then 1 else 0 end) as flagged,
        sum(case when p.max_score_after_event >= c.threshold then 1 else 0 end) as caught
    from candidates as c
    cross join per_item_store as p
    group by c.threshold
),

rated as (
    select
        *,
        caught / nullif(flagged, 0) as precision,
        caught / nullif(phantom_events, 0) as recall
    from results
),

with_f1 as (
    select
        *,
        2 * precision * recall / nullif(precision + recall, 0) as f1
    from rated
)

select
    threshold,
    phantom_events,
    flagged,
    caught,
    round(precision, 3) as precision,
    round(recall, 3) as recall,
    round(f1, 3) as f1,
    -- The rule: the lowest threshold that keeps precision at or above min_precision.
    -- If no threshold gets there, fall back to the one with the best F1.
    threshold = coalesce(
        min(case when precision >= {{ var('min_precision') }} then threshold end) over (),
        first_value(threshold) over (order by f1 desc, threshold desc
                                     rows between unbounded preceding and unbounded following)
    ) as is_recommended
from with_f1
order by threshold
