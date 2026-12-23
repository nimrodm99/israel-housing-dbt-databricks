-- Singular test: price_per_sqm_nis must lie within documented plausible residential market bounds [1500, 250000].
select
    transaction_id,
    deal_amount_nis,
    gross_area_sqm,
    price_per_sqm_nis
from {{ ref('fct_property_transactions') }}
where price_per_sqm_nis is null
    or price_per_sqm_nis < 1500
    or price_per_sqm_nis > 250000
