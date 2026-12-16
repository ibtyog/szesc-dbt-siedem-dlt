{{ config(materialized='table') }}

select
    product_id,
    product_category_name,
    product_category_name_english,
    is_category_missing,
    is_fallback_translation,
    product_name_length,
    product_description_length,
    product_photos_qty,
    product_weight_g,
    product_length_cm,
    product_height_cm,
    product_width_cm,
    _dlt_load_id
from {{ ref('int_olist__products_translated') }}
