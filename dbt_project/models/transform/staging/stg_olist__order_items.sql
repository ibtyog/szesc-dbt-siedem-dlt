with source_data as (
    select
        nullif(trim(order_id), '') as order_id,
        cast(order_item_id as integer) as order_item_id,
        nullif(trim(product_id), '') as product_id,
        nullif(trim(seller_id), '') as seller_id,
        {{ utc_timestamp('shipping_limit_date') }} as shipping_limit_date,
        cast(price as decimal(12, 2)) as price,
        cast(freight_value as decimal(12, 2)) as freight_value,
        cast(_dlt_load_id as varchar) as _dlt_load_id,
        to_json(
            struct_pack(
                order_id := order_id,
                order_item_id := order_item_id,
                product_id := product_id,
                seller_id := seller_id,
                shipping_limit_date := {{ utc_timestamp('shipping_limit_date') }},
                price := price,
                freight_value := freight_value
            )
        ) as raw_payload
    from {{ source('raw', 'order_items') }}
),

validated as (
    select
        *,
        nullif(
            concat_ws(
                '|',
                case when order_id is null or order_item_id is null then 'MISSING_PRIMARY_KEY' end,
                case when price is null or price <= 0 then 'INVALID_PRICE' end,
                case when freight_value is null or freight_value < 0 then 'NEGATIVE_FREIGHT' end
            ),
            ''
        ) as rejection_reason
    from source_data
)

select
    order_id,
    order_item_id,
    product_id,
    seller_id,
    shipping_limit_date,
    price,
    freight_value,
    (rejection_reason is null) as is_valid,
    rejection_reason,
    raw_payload,
    _dlt_load_id
from validated
