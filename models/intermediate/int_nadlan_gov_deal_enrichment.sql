with candidates as (
    select
        settlement_code,
        gush_num,
        chelka_num,
        sub_parcel_int,
        deal_date,
        round(deal_amount_nis, 0) as deal_amount_rounded_nis,
        neighborhood_name_he,
        street_address_he,
        floor_num,
        building_floors,
        is_hok_hamecher,
        latitude,
        longitude,
        scraped_at
    from {{ ref('stg_girsaot__nadlan_gov_transactions') }}
    where settlement_code is not null
        and gush_num is not null
        and chelka_num is not null
        and deal_date is not null
        and deal_amount_nis is not null
        and deal_amount_nis > 0
),

deduplicated as (
    select
        {{ dbt_utils.generate_surrogate_key([
            'settlement_code',
            'gush_num',
            'chelka_num',
            'sub_parcel_int',
            'deal_date',
            'deal_amount_rounded_nis'
        ]) }} as deal_match_key,
        settlement_code,
        gush_num,
        chelka_num,
        sub_parcel_int,
        deal_date,
        deal_amount_rounded_nis,
        neighborhood_name_he,
        street_address_he,
        floor_num,
        building_floors,
        is_hok_hamecher,
        latitude,
        longitude,
        row_number() over (
            partition by
                settlement_code,
                gush_num,
                chelka_num,
                sub_parcel_int,
                deal_date,
                deal_amount_rounded_nis
            order by
                case when neighborhood_name_he is not null then 0 else 1 end,
                case when street_address_he is not null then 0 else 1 end,
                case when floor_num is not null then 0 else 1 end,
                scraped_at desc nulls last
        ) as rn
    from candidates
)

select
    deal_match_key,
    settlement_code,
    gush_num,
    chelka_num,
    sub_parcel_int,
    deal_date,
    deal_amount_rounded_nis,
    neighborhood_name_he,
    street_address_he,
    floor_num,
    building_floors,
    is_hok_hamecher,
    latitude,
    longitude
from deduplicated
where rn = 1
