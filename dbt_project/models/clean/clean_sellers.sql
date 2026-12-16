{{ config(materialized='table') }}

select
    s.seller_id,
    s.seller_zip_code_prefix,
    s.seller_city,
    s.seller_state,
    g.geolocation_lat as seller_lat,
    g.geolocation_lng as seller_lng,
    (g.geolocation_zip_code_prefix is not null) as has_geolocation,
    s._dlt_load_id
from {{ ref('stg_olist__sellers') }} s
left join {{ ref('clean_geolocation') }} g
    on s.seller_zip_code_prefix = g.geolocation_zip_code_prefix
where s.is_valid
