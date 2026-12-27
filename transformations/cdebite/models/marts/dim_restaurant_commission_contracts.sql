{{ config(materialized='table') }}

select
    contract_id,
    restaurant_id,
    restaurant_name,
    commission_pct,
    onboarding_fee,
    cast(effective_from as date) as effective_from,
    cast(effective_to as date) as effective_to
    , cast('{{ run_started_at.strftime("%Y-%m-%d %H:%M:%S.%f") }}' as timestamp) as load_time
from {{ ref('stg_restuarant_commission_contracts') }}
