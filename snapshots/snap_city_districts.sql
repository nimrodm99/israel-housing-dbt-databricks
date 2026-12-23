{% snapshot snap_city_districts %}

{{
    config(
        target_schema=target.schema,
        unique_key='settlement_code',
        strategy='check',
        check_cols=['city_name_he_canonical', 'city_name_en', 'district_en', 'market_tier']
    )
}}

select
    settlement_code,
    city_name_he_canonical,
    city_name_en,
    district_he,
    district_en,
    market_tier
from {{ ref('seed_city_districts') }}

{% endsnapshot %}
