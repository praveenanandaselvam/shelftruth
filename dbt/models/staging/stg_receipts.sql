-- Deliveries received at the back door: one row per receipt (newest arrival wins).
select
    receipt_id,
    business_date,
    store_id,
    item_id,
    qty_received,
    arrival_date,
    source_file
from {{ source('landing', 'receipts') }}
qualify row_number() over (
    partition by receipt_id
    order by arrival_date desc, source_file desc
) = 1
