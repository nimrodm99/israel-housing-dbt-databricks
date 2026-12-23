with monthly_agg as (
    select
        f.city_key,
        f.settlement_code,
        c.city_name_he,
        c.city_name_en,
        c.district_he,
        c.district_en,
        c.market_tier,
        f.year_month,
        year(f.year_month) as deal_year,
        month(f.year_month) as deal_month,
        count(*) as transaction_count,
        sum(case when f.new_or_second_hand = 'new_build' then 1 else 0 end) as new_build_count,
        round(
            sum(case when f.new_or_second_hand = 'new_build' then 1.0 else 0.0 end) / count(*) * 100.0,
            2
        ) as new_build_share_pct,
        round(percentile_cont(0.25) within group (order by f.deal_amount_nis), 0) as p25_price_nis,
        round(percentile_cont(0.50) within group (order by f.deal_amount_nis), 0) as median_price_nis,
        round(percentile_cont(0.75) within group (order by f.deal_amount_nis), 0) as p75_price_nis,
        round(percentile_cont(0.50) within group (order by f.price_per_sqm_nis), 0) as median_price_per_sqm_nis,
        round(avg(f.gross_area_sqm), 1) as avg_area_sqm
    from {{ ref('fct_property_transactions') }} as f
    inner join {{ ref('dim_city') }} as c
        on f.city_key = c.city_key
    group by
        f.city_key,
        f.settlement_code,
        c.city_name_he,
        c.city_name_en,
        c.district_he,
        c.district_en,
        c.market_tier,
        f.year_month
)

select
    {{ dbt_utils.generate_surrogate_key(['curr.settlement_code', 'curr.year_month']) }} as city_month_key,
    curr.city_key,
    curr.settlement_code,
    curr.city_name_he,
    curr.city_name_en,
    curr.district_he,
    curr.district_en,
    curr.market_tier,
    curr.year_month,
    curr.deal_year,
    curr.deal_month,
    curr.transaction_count,
    curr.new_build_count,
    curr.new_build_share_pct,
    curr.p25_price_nis,
    curr.median_price_nis,
    curr.p75_price_nis,
    curr.median_price_per_sqm_nis,
    curr.avg_area_sqm,
    prev.transaction_count as prev_year_transaction_count,
    prev.median_price_nis as prev_year_median_price_nis,
    prev.median_price_per_sqm_nis as prev_year_median_ppsqm_nis,
    case
        when prev.median_price_nis > 0
            then round((curr.median_price_nis - prev.median_price_nis) / prev.median_price_nis * 100.0, 2)
        else null
    end as yoy_median_price_change_pct,
    case
        when prev.median_price_per_sqm_nis > 0
            then round((curr.median_price_per_sqm_nis - prev.median_price_per_sqm_nis) / prev.median_price_per_sqm_nis * 100.0, 2)
        else null
    end as yoy_ppsqm_change_pct,
    case
        when prev.transaction_count > 0
            then round((curr.transaction_count - prev.transaction_count) * 100.0 / prev.transaction_count, 2)
        else null
    end as yoy_volume_change_pct,
    (curr.transaction_count >= 5) as is_reliable_sample
from monthly_agg as curr
left join monthly_agg as prev
    on curr.settlement_code = prev.settlement_code
    and prev.year_month = add_months(curr.year_month, -12)
