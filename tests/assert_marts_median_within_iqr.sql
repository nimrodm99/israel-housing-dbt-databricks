-- Singular test: percentile ordering invariant (P25 <= Median <= P75) must hold across analytics marts.
select
    'mart_city_monthly_prices' as mart_name,
    city_month_key as record_key,
    p25_price_nis,
    median_price_nis,
    p75_price_nis
from {{ ref('mart_city_monthly_prices') }}
where p25_price_nis > median_price_nis
    or median_price_nis > p75_price_nis

union all

select
    'mart_neighborhood_prices' as mart_name,
    neighborhood_year_key as record_key,
    p25_price_nis,
    median_price_nis,
    p75_price_nis
from {{ ref('mart_neighborhood_prices') }}
where p25_price_nis > median_price_nis
    or median_price_nis > p75_price_nis
