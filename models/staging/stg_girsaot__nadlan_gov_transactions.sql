with source as (
    select *
    from {{ source('girsaot_laam', 'bronze_property_transactions') }}
),

typed as (
    select
        coalesce(
            try_cast(trim(settlement_code) as int),
            try_cast(trim(settlment_id) as int)
        ) as settlement_code,
        coalesce(
            {{ normalize_hebrew_text('meta_setl_name') }},
            {{ normalize_hebrew_text('locality') }}
        ) as city_name_he,
        {{ normalize_hebrew_text('neighborhood_name') }} as neighborhood_name_raw_he,
        {{ normalize_hebrew_text('meta_neigh_name') }} as meta_neighborhood_name_he,
        coalesce(
            {{ normalize_hebrew_text('neighborhood_name') }},
            {{ normalize_hebrew_text('meta_neigh_name') }}
        ) as neighborhood_name_he,
        try_cast(trim(neighborhood_id) as bigint) as neighborhood_gov_id,
        {{ normalize_hebrew_text('address') }} as street_address_he,
        try_cast(trim(gush) as bigint) as gush_num,
        try_cast(trim(chelka) as int) as chelka_num,
        coalesce(
            try_cast(try_element_at(split(trim(parcel_num), '-'), 3) as int),
            0
        ) as sub_parcel_int,
        try_to_date(trim(deal_date), 'yyyy-MM-dd') as deal_date,
        try_cast(trim(deal_amount) as double) as deal_amount_nis,
        {{ normalize_hebrew_text('deal_nature') }} as deal_nature_he,
        case
            when try_cast(trim(room_num) as double) between 0.5 and 25.0
                then try_cast(trim(room_num) as double)
            else null
        end as rooms_count,
        case
            when try_cast(trim(asset_area) as double) > 0
                then try_cast(trim(asset_area) as double)
            else null
        end as gross_area_sqm,
        {{ normalize_hebrew_text('floor') }} as floor_raw_he,
        {{ parse_hebrew_floor('floor') }} as floor_num,
        case
            when try_cast(trim(building_floors) as int) between 1 and 120
                then try_cast(trim(building_floors) as int)
            else null
        end as building_floors,
        case
            when try_cast(trim(year_built) as int) between 1850 and year(current_date()) + 6
                then try_cast(trim(year_built) as int)
            else null
        end as year_built,
        case
            when trim(hok_hamecher) = '1' then true
            when trim(hok_hamecher) = '0' then false
            else null
        end as is_hok_hamecher,
        try_cast(trim(centroid_lat) as double) as latitude,
        try_cast(trim(centroid_lon) as double) as longitude,
        try_cast(scraped_at as timestamp) as scraped_at,
        _ingested_at,
        _source_file,
        _batch_id,
        _source_name
    from source
)

select *
from typed
