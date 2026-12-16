with source_data as (
    select
        nullif(trim(order_id), '') as order_id,
        cast(payment_sequential as integer) as payment_sequential,
        nullif(lower(trim(payment_type)), '') as payment_type,
        cast(payment_installments as integer) as payment_installments,
        cast(payment_value as decimal(12, 2)) as payment_value,
        cast(_dlt_load_id as varchar) as _dlt_load_id,
        to_json(
            struct_pack(
                order_id := order_id,
                payment_sequential := payment_sequential,
                payment_type := payment_type,
                payment_installments := payment_installments,
                payment_value := payment_value
            )
        ) as raw_payload
    from {{ source('raw', 'order_payments') }}
),

validated as (
    select
        *,
        nullif(
            concat_ws(
                '|',
                case when order_id is null or payment_sequential is null then 'MISSING_PRIMARY_KEY' end,
                case when payment_type is null or payment_type = 'not_defined' then 'UNDEFINED_PAYMENT_TYPE' end,
                case when payment_value is null or payment_value <= 0 then 'NON_POSITIVE_PAYMENT' end,
                case when payment_installments is null or payment_installments <= 0 then 'INVALID_PAYMENT_INSTALLMENTS' end
            ),
            ''
        ) as rejection_reason
    from source_data
)

select
    order_id,
    payment_sequential,
    payment_type,
    payment_installments,
    payment_value,
    (rejection_reason is null) as is_valid,
    rejection_reason,
    raw_payload,
    _dlt_load_id
from validated
