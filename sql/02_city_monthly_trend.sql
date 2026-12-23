-- Dashboard Query 2: Monthly Median Price, Price/Sqm, Volume & 12-Month YoY Trend by City
-- Target table in Databricks: workspace.israel_housing_dev.mart_city_monthly_prices

select
    city_name_he,
    city_name_en,
    district_en,
    year_month,
    deal_year,
    deal_month,
    transaction_count,
    p25_price_nis,
    median_price_nis,
    p75_price_nis,
    median_price_per_sqm_nis,
    new_build_share_pct,
    yoy_median_price_change_pct,
    yoy_ppsqm_change_pct,
    yoy_volume_change_pct
from {{ ref('mart_city_monthly_prices') }}
where is_reliable_sample = true
    and deal_year >= 2010
order by
    settlement_code asc,
    year_month asc
