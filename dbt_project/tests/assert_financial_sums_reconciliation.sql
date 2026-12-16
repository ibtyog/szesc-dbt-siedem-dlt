with raw_items as (
    select
        coalesce(sum(cast(price as decimal(12, 2))), cast(0 as decimal(12, 2))) as total_price,
        coalesce(sum(cast(freight_value as decimal(12, 2))), cast(0 as decimal(12, 2))) as total_freight
    from {{ source('raw', 'order_items') }}
),

clean_items as (
    select
        coalesce(sum(cast(price as decimal(12, 2))), cast(0 as decimal(12, 2))) as total_price,
        coalesce(sum(cast(freight_value as decimal(12, 2))), cast(0 as decimal(12, 2))) as total_freight
    from {{ ref('clean_order_items') }}
),

quarantined_items as (
    select
        coalesce(
            sum(coalesce(cast(raw_payload->>'price' as decimal(12, 2)), cast(0 as decimal(12, 2)))),
            cast(0 as decimal(12, 2))
        ) as total_price,
        coalesce(
            sum(coalesce(cast(raw_payload->>'freight_value' as decimal(12, 2)), cast(0 as decimal(12, 2)))),
            cast(0 as decimal(12, 2))
        ) as total_freight
    from {{ ref('quarantine_records') }}
    where source_table = 'raw.order_items'
),

raw_payments as (
    select
        coalesce(sum(cast(payment_value as decimal(12, 2))), cast(0 as decimal(12, 2))) as total_payment
    from {{ source('raw', 'order_payments') }}
),

clean_payments as (
    select
        coalesce(sum(cast(payment_value as decimal(12, 2))), cast(0 as decimal(12, 2))) as total_payment
    from {{ ref('clean_order_payments') }}
),

quarantined_payments as (
    select
        coalesce(
            sum(coalesce(cast(raw_payload->>'payment_value' as decimal(12, 2)), cast(0 as decimal(12, 2)))),
            cast(0 as decimal(12, 2))
        ) as total_payment
    from {{ ref('quarantine_records') }}
    where source_table = 'raw.order_payments'
),

checks as (
    select
        'order_items.price' as metric,
        r.total_price as raw_total,
        (c.total_price + q.total_price) as accounted_total
    from raw_items r
    cross join clean_items c
    cross join quarantined_items q

    union all

    select
        'order_items.freight_value' as metric,
        r.total_freight as raw_total,
        (c.total_freight + q.total_freight) as accounted_total
    from raw_items r
    cross join clean_items c
    cross join quarantined_items q

    union all

    select
        'order_payments.payment_value' as metric,
        r.total_payment as raw_total,
        (c.total_payment + q.total_payment) as accounted_total
    from raw_payments r
    cross join clean_payments c
    cross join quarantined_payments q
)

select
    metric,
    raw_total,
    accounted_total,
    (raw_total - accounted_total) as diff
from checks
where raw_total != accounted_total
