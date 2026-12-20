-- Online pickup and delivery pick attempts: one row per pick (newest arrival wins).
-- A nil-pick means the picker went to the shelf and the item was not there.
select
    pick_id,
    order_id,
    business_date,
    store_id,
    item_id,
    quantity,
    pick_status,
    pick_status = 'NIL_PICK' as is_nil_pick,
    picked_at,
    substitute_item_id,
    schema_version,
    arrival_date,
    source_file
from {{ source('landing', 'opd_picks') }}
qualify row_number() over (
    partition by pick_id
    order by arrival_date desc, source_file desc
) = 1
