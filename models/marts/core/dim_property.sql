with distinct_profiles as (
    select distinct
        property_category,
        property_type_en,
        coalesce(deal_nature_he, 'לא צוין') as deal_nature_he,
        rooms_bucket,
        new_or_second_hand,
        is_hok_hamecher
    from {{ ref('int_property_transactions_cleansed') }}
    where is_clean_residential_deal = true
)

select
    {{ dbt_utils.generate_surrogate_key([
        'property_category',
        'property_type_en',
        'deal_nature_he',
        'rooms_bucket',
        'new_or_second_hand',
        'is_hok_hamecher'
    ]) }} as property_key,
    property_category,
    property_type_en,
    deal_nature_he,
    rooms_bucket,
    new_or_second_hand,
    is_hok_hamecher
from distinct_profiles
