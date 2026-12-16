{{ config(materialized='table') }}

select
    geolocation_zip_code_prefix,
    geolocation_lat,
    geolocation_lng,
    geolocation_city,
    geolocation_state,
    source_row_count
from {{ ref('int_olist__geolocation_dedup') }}
