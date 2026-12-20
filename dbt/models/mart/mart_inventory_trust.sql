-- Can we trust the system's on-hand number? One row per store, item and business day.
--
-- Three signals:
--   1. Stuck count: the system still shows stock (on-hand above 0), so it will not reorder.
--   2. Silence: despite that, nobody has bought one for n days. If the item really were on
--      the shelf, the chance of that is P = e^(-lambda * n), where lambda comes from how
--      often it sold in the 4 weeks before it went quiet. A delivery does not reset the
--      clock: stock received but still not selling is a classic receiving phantom.
--   3. Failed picks: since the item went quiet, online pickers came back empty-handed
--      while the system still showed enough stock.
--
-- phantom_score adds up the evidence:
--   silence_score  = -log10(P), capped at 4. Silence alone is never proof: an item can go
--                    quiet because nobody wanted it this month.
--   nil_pick_score = 3 points per failed pick, up to 3 picks. A failed pick shows demand is
--                    still there and the shelf is still empty, which silence cannot.
-- So "Do not trust" at a threshold of 5 needs a failed pick backed by real silence, or two failed picks.
{{ config(
    partition_by={'field': 'business_date', 'data_type': 'date', 'granularity': 'day'},
    cluster_by=['store_id', 'item_id']
) }}

with daily as (
    select
        *,
        case when units_sold > 0 then 1 else 0 end as had_sale,
        case when system_on_hand > 0 or units_sold > 0 then 1 else 0 end as in_stock_per_system
    from {{ ref('int_item_store_daily') }}
),

running as (
    select
        *,
        max(case when had_sale = 1 then day_index end) over so_far as last_sale_day,
        sum(in_stock_per_system) over so_far as instock_days_to_date,
        sum(not_found_with_stock) over so_far as nil_picks_to_date,
        sum(in_stock_per_system) over last_28 as instock_days_28,
        sum(had_sale) over last_28 as sale_days_28,
        sum(units_sold) over last_28 as units_28,
        last_value(unit_price ignore nulls) over so_far as last_unit_price
    from daily
    window
        so_far as (partition by store_id, item_id order by day_index
                   rows between unbounded preceding and current row),
        last_28 as (partition by store_id, item_id order by day_index
                    range between 27 preceding and current row)
),

-- The baseline is frozen at the last day the item sold: "how did it sell before it went quiet?"
baseline as (
    select
        *,
        last_value(case when had_sale = 1 then instock_days_28 end ignore nulls) over so_far as base_instock_days,
        last_value(case when had_sale = 1 then sale_days_28 end ignore nulls) over so_far as base_sale_days,
        last_value(case when had_sale = 1 then units_28 end ignore nulls) over so_far as base_units,
        last_value(case when had_sale = 1 then instock_days_to_date end ignore nulls) over so_far as instock_days_at_last_sale,
        last_value(case when had_sale = 1 then nil_picks_to_date end ignore nulls) over so_far as nil_picks_at_last_sale
    from running
    window so_far as (partition by store_id, item_id order by day_index
                      rows between unbounded preceding and current row)
),

signals as (
    select
        *,
        -- Days the system said "in stock" since the last sale
        instock_days_to_date - instock_days_at_last_sale as days_silent,
        -- Failed picks (with stock showing) since the last sale
        nil_picks_to_date - coalesce(nil_picks_at_last_sale, 0) as nil_picks_since_quiet,
        -- Chance of a zero-sale day, with add-one smoothing so it is never exactly 0 or 1
        (base_instock_days - base_sale_days + 1) / (base_instock_days + 2.0) as p_zero_day,
        base_units / nullif(base_instock_days, 0) as expected_units_per_day,
        base_instock_days >= 14 as has_baseline
    from baseline
),

scored as (
    select
        *,
        -ln(p_zero_day) as lambda_sale_days,
        case
            when system_on_hand > 0 and has_baseline then least(days_silent * -log10(p_zero_day), 4)
            else 0
        end as silence_score,
        case
            when system_on_hand > 0 then 3 * least(nil_picks_since_quiet, 3)
            else 0
        end as nil_pick_score
    from signals
)

select
    business_date,
    day_index,
    store_id,
    item_id,
    system_on_hand,
    units_sold,
    units_received,
    not_found_lines,
    not_found_with_stock,
    days_silent,
    round(lambda_sale_days, 4) as lambda_sale_days,
    round(expected_units_per_day, 3) as expected_units_per_day,
    has_baseline,
    nil_picks_since_quiet,
    round(silence_score, 2) as silence_score,
    nil_pick_score,
    round(silence_score + nil_pick_score, 2) as phantom_score,
    case
        when system_on_hand = 0 then 'Out of stock'
        when silence_score + nil_pick_score >= {{ var('phantom_score_threshold') }} then 'Do not trust'
        when silence_score + nil_pick_score >= {{ var('phantom_score_threshold') }} / 2 then 'Watch'
        else 'Trusted'
    end as trust_level,
    last_unit_price
from scored
