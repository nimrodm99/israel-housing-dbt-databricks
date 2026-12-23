with yearly_rooms as (
    select
        f.city_key,
        f.settlement_code,
        c.city_name_he,
        c.city_name_en,
        c.district_he,
        c.district_en,
        f.deal_year,
        f.rooms_bucket,
        f.new_or_second_hand,
        count(*) as transaction_count,
        round(percentile_cont(0.25) within group (order by f.deal_amount_nis), 0) as p25_price_nis,
        round(percentile_cont(0.50) within group (order by f.deal_amount_nis), 0) as median_price_nis,
        round(percentile_cont(0.75) within group (order by f.deal_amount_nis), 0) as p75_price_nis,
        round(percentile_cont(0.50) within group (order by f.price_per_sqm_nis), 0) as median_price_per_sqm_nis,
        round(percentile_cont(0.50) within group (order by f.gross_area_sqm), 1) as median_area_sqm
    from {{ ref('fct_property_transactions') }} as f
    inner join {{ ref('dim_city') }} as c
        on f.city_key = c.city_key
    where f.rooms_bucket != 'Unknown'
    group by
        f.city_key,
        f.settlement_code,
        c.city_name_he,
        c.city_name_en,
        c.district_he,
        c.district_en,
        f.deal_year,
        f.rooms_bucket,
        f.new_or_second_hand
)

select
    {{ dbt_utils.generate_surrogate_key([
        'curr.settlement_code',
        'curr.deal_year',
        'curr.rooms_bucket',
        'curr.new_or_second_hand'
    ]) }} as city_rooms_year_key,
    curr.city_key,
    curr.settlement_code,
    curr.city_name_he,
    curr.city_name_en,
    curr.district_he,
    curr.district_en,
    curr.deal_year,
    curr.rooms_bucket,
    curr.new_or_second_hand,
    curr.transaction_count,
    curr.p25_price_nis,
    curr.median_price_nis,
    curr.p75_price_nis,
    curr.median_price_per_sqm_nis,
    curr.median_area_sqm,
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
from yearly_rooms as curr
left join yearly_rooms as prev
    on curr.settlement_code = prev.settlement_code
    and curr.rooms_bucket = prev.rooms_bucket
    and curr.new_or_second_hand = prev.new_or_second_hand
    and prev.deal_year = curr.deal_year - 1
