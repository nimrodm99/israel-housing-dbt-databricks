-- Dashboard Query 1: Annual YoY Price & Volume Leaderboard for Major Israeli Cities (2025 Full Year)
-- Target table in Databricks: workspace.israel_housing_dev.mart_city_monthly_prices

with annual_city as (
    select
        settlement_code,
        city_name_he,
        city_name_en,
        district_he,
        district_en,
        deal_year,
        sum(transaction_count) as annual_transactions,
        round(avg(median_price_nis), 0) as avg_monthly_median_price_nis,
        round(avg(median_price_per_sqm_nis), 0) as avg_monthly_median_ppsqm_nis,
        round(avg(new_build_share_pct), 1) as avg_new_build_share_pct
    from {{ ref('mart_city_monthly_prices') }}
    where deal_year in (2024, 2025)
    group by
        settlement_code,
        city_name_he,
        city_name_en,
        district_he,
        district_en,
        deal_year
)

select
    c25.city_name_he,
    c25.city_name_en,
    c25.district_en,
    c25.annual_transactions as transactions_2025,
    c24.annual_transactions as transactions_2024,
    round((c25.annual_transactions - c24.annual_transactions) * 100.0 / c24.annual_transactions, 2) as yoy_volume_pct,
    c25.avg_monthly_median_price_nis as median_price_2025_nis,
    round(
        (c25.avg_monthly_median_price_nis - c24.avg_monthly_median_price_nis)
        * 100.0 / c24.avg_monthly_median_price_nis,
        2
    ) as yoy_price_pct,
    c25.avg_monthly_median_ppsqm_nis as median_ppsqm_2025_nis,
    round(
        (c25.avg_monthly_median_ppsqm_nis - c24.avg_monthly_median_ppsqm_nis)
        * 100.0 / c24.avg_monthly_median_ppsqm_nis,
        2
    ) as yoy_ppsqm_pct,
    c25.avg_new_build_share_pct
from annual_city as c25
inner join annual_city as c24
    on c25.settlement_code = c24.settlement_code
    and c25.deal_year = 2025
    and c24.deal_year = 2024
where c25.annual_transactions >= 300
order by c25.annual_transactions desc
