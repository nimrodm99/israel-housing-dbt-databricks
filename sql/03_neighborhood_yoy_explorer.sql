-- Dashboard Query 3: Neighborhood Price, Price/Sqm & Year-over-Year (YoY) Explorer
-- Target table in Databricks: workspace.israel_housing_dev.mart_neighborhood_prices

select
    city_name_he,
    city_name_en,
    district_he,
    neighborhood_name_he,
    deal_year,
    transaction_count,
    new_build_share_pct,
    p25_price_nis,
    median_price_nis,
    p75_price_nis,
    median_price_per_sqm_nis,
    median_area_sqm,
    prev_year_median_price_nis,
    yoy_median_price_change_pct,
    yoy_ppsqm_change_pct,
    yoy_volume_change_pct
from {{ ref('mart_neighborhood_prices') }}
where is_reliable_sample = true
    and deal_year >= 2010
order by
    city_name_he asc,
    neighborhood_name_he asc,
    deal_year desc
