with source as (
    select *
    from {{ source('girsaot_laam', 'bronze_taxes_transactions') }}
),

typed as (
    select
        try_cast(trim(settlement_code) as int) as settlement_code,
        {{ normalize_hebrew_text('settlement') }} as city_name_he,
        try_cast(trim(gush) as bigint) as gush_num,
        try_cast(trim(chelka) as int) as chelka_num,
        coalesce(try_cast(trim(sub_chelka) as int), 0) as sub_parcel_int,
        try_to_date(trim(deal_date), 'dd/MM/yyyy') as deal_date,
        try_cast(trim(deal_amount) as double) as deal_amount_nis,
        try_cast(trim(declared_amount) as double) as declared_amount_nis,
        {{ normalize_hebrew_text('deal_nature') }} as deal_nature_he,
        try_cast(trim(portion) as double) as sold_portion,
        case
            when try_cast(trim(year_built) as int) between 1850 and year(current_date()) + 6
                then try_cast(trim(year_built) as int)
            else null
        end as year_built,
        case
            when try_cast(trim(asset_area) as double) > 0
                then try_cast(trim(asset_area) as double)
            else null
        end as gross_area_sqm,
        case
            when try_cast(trim(room_num) as double) between 0.5 and 25.0
                then try_cast(trim(room_num) as double)
            else null
        end as rooms_count,
        try_cast(scraped_at as timestamp) as scraped_at,
        _ingested_at,
        _source_file,
        _file_sha256,
        _batch_id,
        _source_name
    from source
),

classified as (
    select
        *,
        case
            when deal_nature_he in (
                'דירה בבית קומות',
                'דירה',
                'ד. מגורים',
                'מגורים',
                'דירת גן',
                'דירת גג',
                'פנטהאוז',
                "קוטג' חד משפחתי",
                "קוטג' דו משפחתי",
                "קוטג' טורי",
                'בית בודד',
                'דירת נופש'
            ) then 'residential'
            when deal_nature_he in (
                'קרקע',
                'קרקע למגורים',
                'ללא תיכנון',
                'לא מעובדת',
                'במשק חקלאי-נחלה'
            ) then 'land'
            when deal_nature_he in (
                'משרד',
                'חנות',
                'תעשיה',
                'מחסנים',
                'בניין',
                'מלאכה',
                'מסחרי + משרדים',
                'מסחרי + מגורים',
                'עסק'
            ) then 'commercial'
            else 'other'
        end as property_category,
        case
            when deal_nature_he in ('דירה בבית קומות', 'דירה', 'ד. מגורים') then 'apartment'
            when deal_nature_he = 'דירת גן' then 'garden_apartment'
            when deal_nature_he in ('דירת גג', 'פנטהאוז') then 'penthouse_rooftop'
            when deal_nature_he in ("קוטג' חד משפחתי", "קוטג' דו משפחתי", "קוטג' טורי") then 'cottage_townhouse'
            when deal_nature_he = 'בית בודד' then 'detached_house'
            when deal_nature_he in ('מגורים', 'דירת נופש') then 'residential_other'
            when deal_nature_he in ('קרקע', 'קרקע למגורים', 'ללא תיכנון', 'לא מעובדת', 'במשק חקלאי-נחלה') then 'land'
            when deal_nature_he in ('משרד', 'חנות', 'תעשיה', 'מחסנים', 'בניין', 'מלאכה', 'מסחרי + משרדים', 'מסחרי + מגורים', 'עסק') then 'commercial'
            else 'other'
        end as property_type_en
    from typed
)

select *
from classified
