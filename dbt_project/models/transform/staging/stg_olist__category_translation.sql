with source_data as (
    select
        nullif(lower(trim(product_category_name)), '') as product_category_name,
        nullif(lower(trim(product_category_name_english)), '') as product_category_name_english,
        cast(_dlt_load_id as varchar) as _dlt_load_id,
        to_json(
            struct_pack(
                product_category_name := product_category_name,
                product_category_name_english := product_category_name_english
            )
        ) as raw_payload
    from {{ source('raw', 'category_translation') }}
),

validated as (
    select
        *,
        nullif(
            concat_ws(
                '|',
                case when product_category_name is null then 'MISSING_CATEGORY_NAME' end,
                case when product_category_name_english is null then 'MISSING_ENGLISH_NAME' end
            ),
            ''
        ) as rejection_reason
    from source_data
)

select
    product_category_name,
    product_category_name_english,
    (rejection_reason is null) as is_valid,
    rejection_reason,
    raw_payload,
    _dlt_load_id
from validated
