-- Dashboard Query 4: Room-Count & New-Build vs. Second-Hand Price Trends Over Time
-- Target table in Databricks: workspace.israel_housing_dev.mart_rooms_price_trends

select
    city_name_he,
    city_name_en,
    district_en,
    deal_year,
    rooms_bucket,
    new_or_second_hand,
    transaction_count,
    median_price_nis,
    median_price_per_sqm_nis,
    median_area_sqm,
    yoy_median_price_change_pct,
    yoy_ppsqm_change_pct
from {{ ref('mart_rooms_price_trends') }}
where is_reliable_sample = true
    and deal_year >= 2010
order by
    city_name_he asc,
    deal_year desc,
    rooms_bucket asc,
    new_or_second_hand asc
