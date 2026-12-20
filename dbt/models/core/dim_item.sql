-- One row per item. M5 item ids carry their own hierarchy:
-- FOODS_3_090 -> department FOODS_3 -> category FOODS.
select distinct
    item_id,
    regexp_extract(item_id, r'^(.+)_[0-9]+$') as dept_id,
    regexp_extract(item_id, r'^([A-Z]+)_') as cat_id
from {{ ref('stg_onhand_snapshot') }}
