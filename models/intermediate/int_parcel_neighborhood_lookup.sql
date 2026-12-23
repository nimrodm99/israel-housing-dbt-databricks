with nadlan_parcels as (
    select
        settlement_code,
        gush_num,
        chelka_num,
        neighborhood_name_he,
        latitude,
        longitude
    from {{ ref('stg_girsaot__nadlan_gov_transactions') }}
    where settlement_code is not null
        and gush_num is not null
        and gush_num > 0
        and chelka_num is not null
        and chelka_num > 0
        and neighborhood_name_he is not null
),

aggregated as (
    select
        settlement_code,
        gush_num,
        chelka_num,
        neighborhood_name_he,
        count(*) as evidence_rows,
        avg(latitude) as parcel_latitude,
        avg(longitude) as parcel_longitude
    from nadlan_parcels
    group by
        settlement_code,
        gush_num,
        chelka_num,
        neighborhood_name_he
),

ranked as (
    select
        {{ dbt_utils.generate_surrogate_key(['settlement_code', 'gush_num', 'chelka_num']) }} as parcel_lookup_key,
        settlement_code,
        gush_num,
        chelka_num,
        neighborhood_name_he,
        evidence_rows,
        parcel_latitude,
        parcel_longitude,
        row_number() over (
            partition by settlement_code, gush_num, chelka_num
            order by evidence_rows desc, neighborhood_name_he asc
        ) as rn
    from aggregated
)

select
    parcel_lookup_key,
    settlement_code,
    gush_num,
    chelka_num,
    neighborhood_name_he,
    evidence_rows,
    parcel_latitude,
    parcel_longitude
from ranked
where rn = 1
