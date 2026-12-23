-- Singular test: every curated residential fact row must have strictly positive price and area.
select
    transaction_id,
    deal_amount_nis,
    gross_area_sqm
from {{ ref('fct_property_transactions') }}
where deal_amount_nis is null
    or deal_amount_nis <= 0
    or gross_area_sqm is null
    or gross_area_sqm <= 0
