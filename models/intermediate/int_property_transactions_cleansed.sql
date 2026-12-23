{{
    config(
        materialized='table'
    )
}}

with taxes_spine as (
    select
        *,
        round(deal_amount_nis, 0) as deal_amount_rounded_nis,
        row_number() over (
            partition by
                settlement_code,
                coalesce(city_name_he, ''),
                gush_num,
                chelka_num,
                sub_parcel_int,
                deal_date,
                round(coalesce(deal_amount_nis, -1), 0),
                round(coalesce(declared_amount_nis, -1), 0),
                round(coalesce(sold_portion, -1), 4),
                round(coalesce(gross_area_sqm, -1), 2),
                round(coalesce(rooms_count, -1), 1),
                coalesce(deal_nature_he, '')
            order by
                scraped_at desc nulls last,
                _ingested_at desc nulls last
        ) as spine_rn
    from {{ ref('stg_girsaot__taxes_transactions') }}
),

deduped_spine as (
    select
        {{ dbt_utils.generate_surrogate_key([
            'settlement_code',
            'city_name_he',
            'gush_num',
            'chelka_num',
            'sub_parcel_int',
            'deal_date',
            'deal_amount_rounded_nis',
            'declared_amount_nis',
            'sold_portion',
            'gross_area_sqm',
            'rooms_count',
            'deal_nature_he'
        ]) }} as transaction_id,
        {{ dbt_utils.generate_surrogate_key([
            'settlement_code',
            'gush_num',
            'chelka_num',
            'sub_parcel_int',
            'deal_date',
            'deal_amount_rounded_nis'
        ]) }} as deal_match_key,
        {{ dbt_utils.generate_surrogate_key([
            'settlement_code',
            'gush_num',
            'chelka_num'
        ]) }} as parcel_lookup_key,
        *
    from taxes_spine
    where spine_rn = 1
),

enriched as (
    select
        s.transaction_id,
        s.settlement_code,
        coalesce(d.city_name_he_canonical, s.city_name_he, 'לא ידוע') as city_name_he,
        coalesce(d.city_name_en, 'Other / Unmapped') as city_name_en,
        coalesce(d.district_he, 'לא ממופה') as district_he,
        coalesce(d.district_en, 'Unmapped') as district_en,
        coalesce(d.market_tier, 'unmapped') as market_tier,
        coalesce(e.neighborhood_name_he, p.neighborhood_name_he) as neighborhood_name_he,
        case
            when e.neighborhood_name_he is not null then 'deal_match'
            when p.neighborhood_name_he is not null then 'parcel_bridge'
            else 'unmapped'
        end as neighborhood_resolution_method,
        e.street_address_he,
        s.gush_num,
        s.chelka_num,
        s.sub_parcel_int,
        s.deal_date,
        s.deal_amount_nis,
        s.declared_amount_nis,
        s.sold_portion,
        s.deal_nature_he,
        s.property_category,
        s.property_type_en,
        s.rooms_count,
        case
            when s.rooms_count is null then 'Unknown'
            when s.rooms_count < 2.5 then '1-2 Rooms'
            when s.rooms_count < 3.5 then '3 Rooms'
            when s.rooms_count < 4.5 then '4 Rooms'
            when s.rooms_count < 5.5 then '5 Rooms'
            else '6+ Rooms'
        end as rooms_bucket,
        s.gross_area_sqm,
        {{ calculate_price_per_sqm('s.deal_amount_nis', 's.gross_area_sqm') }} as price_per_sqm_nis,
        e.floor_num,
        e.building_floors,
        s.year_built,
        coalesce(e.is_hok_hamecher, false) as is_hok_hamecher,
        case
            when e.is_hok_hamecher = true then 'new_build'
            when s.year_built is not null
                and s.deal_date is not null
                and s.year_built >= year(s.deal_date) - 1 then 'new_build'
            else 'second_hand'
        end as new_or_second_hand,
        coalesce(e.latitude, p.parcel_latitude) as latitude,
        coalesce(e.longitude, p.parcel_longitude) as longitude,
        s.scraped_at,
        s._ingested_at,
        s._source_file,
        s._batch_id,
        s._source_name
    from deduped_spine as s
    left join {{ ref('int_nadlan_gov_deal_enrichment') }} as e
        on s.deal_match_key = e.deal_match_key
    left join {{ ref('int_parcel_neighborhood_lookup') }} as p
        on s.parcel_lookup_key = p.parcel_lookup_key
    left join {{ ref('seed_city_districts') }} as d
        on s.settlement_code = d.settlement_code
),

flagged as (
    select
        *,
        case
            when deal_date is null
                or deal_date < date '1998-01-01'
                or deal_date > current_date()
                then 'invalid_or_out_of_range_date'
            when settlement_code is null
                then 'missing_settlement_code'
            when property_category != 'residential'
                then 'non_residential_property'
            when sold_portion is null
                or sold_portion < 0.99
                or sold_portion > 1.01
                then 'partial_ownership_transfer'
            when deal_amount_nis is null
                or deal_amount_nis < 100000
                or deal_amount_nis > 150000000
                then 'missing_or_implausible_price'
            when gross_area_sqm is null
                or gross_area_sqm < 15
                or gross_area_sqm > 1000
                then 'missing_or_implausible_area'
            when price_per_sqm_nis is null
                or price_per_sqm_nis < 1500
                or price_per_sqm_nis > 250000
                then 'implausible_price_per_sqm'
            else 'ok'
        end as outlier_reason
    from enriched
)

select
    *,
    (outlier_reason = 'ok') as is_clean_residential_deal
from flagged
