{{ config(materialized='table') }}

select
    c.customer_id,
    c.customer_unique_id,
    c.customer_zip_code_prefix,
    c.customer_city,
    c.customer_state,
    g.geolocation_lat as customer_lat,
    g.geolocation_lng as customer_lng,
    (g.geolocation_zip_code_prefix is not null) as has_geolocation,
    c._dlt_load_id
from {{ ref('stg_olist__customers') }} c
left join {{ ref('clean_geolocation') }} g
    on c.customer_zip_code_prefix = g.geolocation_zip_code_prefix
where c.is_valid
