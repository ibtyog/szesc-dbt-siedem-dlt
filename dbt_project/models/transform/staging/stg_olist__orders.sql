with source_data as (
    select
        nullif(trim(order_id), '') as order_id,
        nullif(trim(customer_id), '') as customer_id,
        lower(trim(order_status)) as order_status,
        {{ utc_timestamp('order_purchase_timestamp') }} as order_purchase_timestamp,
        {{ utc_timestamp('order_approved_at') }} as order_approved_at,
        {{ utc_timestamp('order_delivered_carrier_date') }} as order_delivered_carrier_date,
        {{ utc_timestamp('order_delivered_customer_date') }} as order_delivered_customer_date,
        {{ utc_timestamp('order_estimated_delivery_date') }} as order_estimated_delivery_date,
        cast(_dlt_load_id as varchar) as _dlt_load_id,
        to_json(
            struct_pack(
                order_id := order_id,
                customer_id := customer_id,
                order_status := order_status,
                order_purchase_timestamp := {{ utc_timestamp('order_purchase_timestamp') }},
                order_approved_at := {{ utc_timestamp('order_approved_at') }},
                order_delivered_carrier_date := {{ utc_timestamp('order_delivered_carrier_date') }},
                order_delivered_customer_date := {{ utc_timestamp('order_delivered_customer_date') }},
                order_estimated_delivery_date := {{ utc_timestamp('order_estimated_delivery_date') }}
            )
        ) as raw_payload
    from {{ source('raw', 'orders') }}
),

validated as (
    select
        *,
        coalesce(order_delivered_carrier_date < order_approved_at, false) as is_carrier_before_approved,
        coalesce(
            order_status = 'delivered'
            and (order_approved_at is null or order_delivered_carrier_date is null),
            false
        ) as is_missing_intermediate_timestamp,
        nullif(
            concat_ws(
                '|',
                case when order_id is null then 'MISSING_ORDER_ID' end,
                case
                    when order_status = 'delivered' and order_delivered_customer_date is null
                        then 'DELIVERED_WITHOUT_DELIVERY_DATE'
                end,
                case
                    when order_delivered_customer_date < order_purchase_timestamp
                        then 'DELIVERED_BEFORE_PURCHASE'
                end,
                case
                    when order_delivered_customer_date < order_delivered_carrier_date
                        then 'DELIVERED_BEFORE_CARRIER'
                end
            ),
            ''
        ) as rejection_reason
    from source_data
)

select
    order_id,
    customer_id,
    order_status,
    order_purchase_timestamp,
    order_approved_at,
    order_delivered_carrier_date,
    order_delivered_customer_date,
    order_estimated_delivery_date,
    is_carrier_before_approved,
    is_missing_intermediate_timestamp,
    (rejection_reason is null) as is_valid,
    rejection_reason,
    raw_payload,
    _dlt_load_id
from validated
