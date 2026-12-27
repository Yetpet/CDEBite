{{
    config(materialized="view")
}}

select
    contract_id,
    restaurant_id,
    restaurant_name,
    commission_pct,
    onboarding_fee,
    effective_from,
    effective_to
from {{ source('raw_google_drive', 'restuarant_commission_contracts') }}
