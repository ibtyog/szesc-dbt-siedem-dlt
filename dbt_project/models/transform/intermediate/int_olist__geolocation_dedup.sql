with valid_geo as (
    select
        geolocation_zip_code_prefix,
        geolocation_lat,
        geolocation_lng,
        geolocation_city,
        geolocation_state
    from {{ ref('stg_olist__geolocation') }}
    where is_valid
),

coord_agg as (
    select
        geolocation_zip_code_prefix,
        median(geolocation_lat) as geolocation_lat,
        median(geolocation_lng) as geolocation_lng,
        cast(count(*) as bigint) as source_row_count
    from valid_geo
    group by geolocation_zip_code_prefix
),

city_mode as (
    select
        geolocation_zip_code_prefix,
        geolocation_city,
        row_number() over (
            partition by geolocation_zip_code_prefix
            order by count(*) desc, geolocation_city asc
        ) as rn
    from valid_geo
    where geolocation_city is not null
    group by geolocation_zip_code_prefix, geolocation_city
),

state_mode as (
    select
        geolocation_zip_code_prefix,
        geolocation_state,
        row_number() over (
            partition by geolocation_zip_code_prefix
            order by count(*) desc, geolocation_state asc
        ) as rn
    from valid_geo
    where geolocation_state is not null
    group by geolocation_zip_code_prefix, geolocation_state
)

select
    ca.geolocation_zip_code_prefix,
    ca.geolocation_lat,
    ca.geolocation_lng,
    cm.geolocation_city,
    sm.geolocation_state,
    ca.source_row_count
from coord_agg ca
left join city_mode cm
    on ca.geolocation_zip_code_prefix = cm.geolocation_zip_code_prefix
    and cm.rn = 1
left join state_mode sm
    on ca.geolocation_zip_code_prefix = sm.geolocation_zip_code_prefix
    and sm.rn = 1
