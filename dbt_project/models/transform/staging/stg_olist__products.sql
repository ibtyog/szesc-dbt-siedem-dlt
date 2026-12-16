with source_data as (
    select
        nullif(trim(product_id), '') as product_id,
        coalesce(nullif(lower(trim(product_category_name)), ''), 'unknown') as product_category_name,
        (product_category_name is null or trim(product_category_name) = '') as is_category_missing,
        cast(product_name_lenght as integer) as product_name_length,
        cast(product_description_lenght as integer) as product_description_length,
        cast(product_photos_qty as integer) as product_photos_qty,
        cast(product_weight_g as integer) as product_weight_g,
        cast(product_length_cm as integer) as product_length_cm,
        cast(product_height_cm as integer) as product_height_cm,
        cast(product_width_cm as integer) as product_width_cm,
        cast(_dlt_load_id as varchar) as _dlt_load_id,
        to_json(
            struct_pack(
                product_id := product_id,
                product_category_name := product_category_name,
                product_name_lenght := product_name_lenght,
                product_description_lenght := product_description_lenght,
                product_photos_qty := product_photos_qty,
                product_weight_g := product_weight_g,
                product_length_cm := product_length_cm,
                product_height_cm := product_height_cm,
                product_width_cm := product_width_cm
            )
        ) as raw_payload
    from {{ source('raw', 'products') }}
),

validated as (
    select
        *,
        nullif(
            concat_ws(
                '|',
                case when product_id is null then 'MISSING_PRODUCT_ID' end,
                case
                    when product_weight_g is null or product_weight_g <= 0
                        or product_length_cm is null or product_length_cm <= 0
                        or product_height_cm is null or product_height_cm <= 0
                        or product_width_cm is null or product_width_cm <= 0
                        then 'INVALID_PHYSICAL_DIMENSIONS'
                end
            ),
            ''
        ) as rejection_reason
    from source_data
)

select
    product_id,
    product_category_name,
    is_category_missing,
    product_name_length,
    product_description_length,
    product_photos_qty,
    product_weight_g,
    product_length_cm,
    product_height_cm,
    product_width_cm,
    (rejection_reason is null) as is_valid,
    rejection_reason,
    raw_payload,
    _dlt_load_id
from validated
