-- One row per store. The state is the first two letters of the store id (CA_1 -> CA).
select distinct
    store_id,
    left(store_id, 2) as state_id,
    case left(store_id, 2)
        when 'CA' then 'California'
        when 'TX' then 'Texas'
        when 'WI' then 'Wisconsin'
    end as state_name
from {{ ref('stg_onhand_snapshot') }}
