-- End-of-day on-hand the system believes each store has: one row per store,
-- item and business day (newest arrival wins). This is the number ShelfTruth questions.
select
    business_date,
    store_id,
    item_id,
    on_hand_qty as system_on_hand,
    arrival_date,
    source_file
from {{ source('landing', 'onhand_snapshot') }}
qualify row_number() over (
    partition by business_date, store_id, item_id
    order by arrival_date desc, source_file desc
) = 1
