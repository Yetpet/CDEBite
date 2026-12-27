select
    a.restaurant_id,
    a.contract_id as contract_id_a,
    b.contract_id as contract_id_b
from {{ ref('stg_restuarant_commission_contracts') }} as a
join {{ ref('stg_restuarant_commission_contracts') }} as b
  on a.restaurant_id = b.restaurant_id
 and a.contract_id < b.contract_id
 and cast(a.effective_from as date) <= coalesce(cast(b.effective_to as date), date '9999-12-31')
 and cast(b.effective_from as date) <= coalesce(cast(a.effective_to as date), date '9999-12-31')
