-- What online ordering should promise, per store and item, for the latest business day.
-- Items ShelfTruth does not trust are hidden (sellable quantity 0) until a count confirms them.
select
    business_date,
    store_id,
    item_id,
    system_on_hand,
    trust_level,
    trust_level in ('Trusted', 'Watch') as safe_to_sell_online,
    case when trust_level = 'Do not trust' then 0 else system_on_hand end as sellable_qty
from {{ ref('mart_inventory_trust') }}
where business_date = (select max(business_date) from {{ ref('mart_inventory_trust') }})
