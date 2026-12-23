with observed_cities as (
    select
        settlement_code,
        city_name_he,
        count(*) as clean_deals_count
    from {{ ref('int_property_transactions_cleansed') }}
    where is_clean_residential_deal = true
        and settlement_code is not null
    group by
        settlement_code,
        city_name_he
),

canonical_observed as (
    select
        settlement_code,
        city_name_he,
        row_number() over (
            partition by settlement_code
            order by clean_deals_count desc, city_name_he asc
        ) as rn
    from observed_cities
),

deduped_observed as (
    select
        settlement_code,
        city_name_he
    from canonical_observed
    where rn = 1
),

seed_ref as (
    select *
    from {{ ref('seed_city_districts') }}
),

combined as (
    select
        coalesce(s.settlement_code, o.settlement_code) as settlement_code,
        coalesce(s.city_name_he_canonical, o.city_name_he) as city_name_he,
        coalesce(s.city_name_en, concat('Locality ', cast(o.settlement_code as string))) as city_name_en,
        coalesce(s.district_he, 'אחר / לא ממופה') as district_he,
        coalesce(s.district_en, 'Other') as district_en,
        coalesce(s.market_tier, 'unmapped') as market_tier,
        (s.settlement_code is not null) as is_seed_mapped
    from deduped_observed as o
    full outer join seed_ref as s
        on o.settlement_code = s.settlement_code
)

select
    {{ dbt_utils.generate_surrogate_key(['settlement_code']) }} as city_key,
    settlement_code,
    city_name_he,
    city_name_en,
    district_he,
    district_en,
    market_tier,
    is_seed_mapped
from combined
