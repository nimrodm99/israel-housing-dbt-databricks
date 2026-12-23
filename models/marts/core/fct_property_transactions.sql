{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='transaction_id',
        on_schema_change='sync_all_columns'
    )
}}

with silver as (
    select
        *,
        coalesce(deal_nature_he, 'לא צוין') as deal_nature_clean_he
    from {{ ref('int_property_transactions_cleansed') }}
    where is_clean_residential_deal = true
    {% if is_incremental() %}
        and _ingested_at >= (
            select coalesce(max(_ingested_at), timestamp '1970-01-01 00:00:00')
            from {{ this }}
        )
    {% endif %}
)

select
    transaction_id,
    cast(date_format(deal_date, 'yyyyMMdd') as int) as date_key,
    {{ dbt_utils.generate_surrogate_key(['settlement_code']) }} as city_key,
    {{ dbt_utils.generate_surrogate_key([
        'property_category',
        'property_type_en',
        'deal_nature_clean_he',
        'rooms_bucket',
        'new_or_second_hand',
        'is_hok_hamecher'
    ]) }} as property_key,
    settlement_code,
    city_name_he,
    city_name_en,
    district_he,
    district_en,
    market_tier,
    neighborhood_name_he,
    neighborhood_resolution_method,
    street_address_he,
    gush_num,
    chelka_num,
    sub_parcel_int,
    deal_date,
    cast(trunc(deal_date, 'MM') as date) as year_month,
    year(deal_date) as deal_year,
    property_type_en,
    rooms_count,
    rooms_bucket,
    new_or_second_hand,
    is_hok_hamecher,
    floor_num,
    building_floors,
    year_built,
    case
        when year_built is not null and year_built <= year(deal_date)
            then year(deal_date) - year_built
        else null
    end as property_age_at_deal,
    gross_area_sqm,
    deal_amount_nis,
    declared_amount_nis,
    price_per_sqm_nis,
    sold_portion,
    latitude,
    longitude,
    _ingested_at,
    _batch_id,
    _source_name
from silver
