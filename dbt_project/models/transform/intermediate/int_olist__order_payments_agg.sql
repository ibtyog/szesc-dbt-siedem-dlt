with valid_payments as (
    select
        order_id,
        payment_sequential,
        payment_type,
        payment_installments,
        payment_value
    from {{ ref('stg_olist__order_payments') }}
    where is_valid
),

payment_ranked as (
    select
        order_id,
        payment_type,
        row_number() over (
            partition by order_id
            order by payment_value desc, payment_sequential asc
        ) as rn
    from valid_payments
),

payment_agg as (
    select
        order_id,
        cast(sum(payment_value) as decimal(12, 2)) as total_payment_value,
        cast(count(*) as integer) as payment_count,
        cast(max(payment_installments) as integer) as payment_installments_max,
        cast(count(distinct payment_type) as integer) as payment_types_count
    from valid_payments
    group by order_id
)

select
    pa.order_id,
    pa.total_payment_value,
    pa.payment_count,
    pa.payment_installments_max,
    pa.payment_types_count,
    pr.payment_type as primary_payment_type
from payment_agg pa
inner join payment_ranked pr
    on pa.order_id = pr.order_id
    and pr.rn = 1
