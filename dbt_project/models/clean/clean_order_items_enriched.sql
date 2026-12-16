-- depends_on: {{ ref('clean_order_payments') }}
-- depends_on: {{ ref('clean_order_reviews') }}
{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key=['order_id', 'order_item_id']
    )
}}

{% if is_incremental() %}
with existing_loads as (
    select distinct _dlt_load_id
    from {{ this }}
    where _dlt_load_id is not null
),

affected_orders as (
    select distinct order_id
    from {{ ref('clean_order_items') }}
    where _dlt_load_id not in (select _dlt_load_id from existing_loads)
    union
    select distinct order_id
    from {{ ref('clean_orders') }}
    where _dlt_load_id not in (select _dlt_load_id from existing_loads)
    union
    select distinct order_id
    from {{ ref('clean_order_payments') }}
    where _dlt_load_id not in (select _dlt_load_id from existing_loads)
    union
    select distinct order_id
    from {{ ref('clean_order_reviews') }}
    where _dlt_load_id not in (select _dlt_load_id from existing_loads)
),

scoped_items as (
    select i.*
    from {{ ref('clean_order_items') }} i
    inner join affected_orders ao
        on i.order_id = ao.order_id
)
{% else %}
with scoped_items as (
    select *
    from {{ ref('clean_order_items') }}
)
{% endif %}

select
    i.order_id,
    i.order_item_id,
    i.product_id,
    i.seller_id,
    i.shipping_limit_date,
    i.price,
    i.freight_value,
    cast(i.price + i.freight_value as decimal(12, 2)) as item_total_value,
    o.customer_id,
    o.order_status,
    o.order_purchase_timestamp,
    o.order_approved_at,
    o.order_delivered_carrier_date,
    o.order_delivered_customer_date,
    o.order_estimated_delivery_date,
    o.is_carrier_before_approved,
    o.is_missing_intermediate_timestamp,
    p.product_category_name,
    p.product_category_name_english,
    p.is_category_missing,
    p.is_fallback_translation,
    p.product_weight_g,
    p.product_length_cm,
    p.product_height_cm,
    p.product_width_cm,
    c.customer_unique_id,
    c.customer_zip_code_prefix,
    c.customer_city,
    c.customer_state,
    cg.geolocation_lat as customer_lat,
    cg.geolocation_lng as customer_lng,
    s.seller_zip_code_prefix,
    s.seller_city,
    s.seller_state,
    sg.geolocation_lat as seller_lat,
    sg.geolocation_lng as seller_lng,
    pa.total_payment_value as order_total_payment_value,
    pa.payment_count as order_payment_count,
    pa.payment_installments_max as order_payment_installments_max,
    pa.payment_types_count as order_payment_types_count,
    pa.primary_payment_type as order_primary_payment_type,
    ra.avg_review_score as order_avg_review_score,
    ra.review_count as order_review_count,
    ra.latest_review_creation_date as order_latest_review_creation_date,
    i._dlt_load_id
from scoped_items i
inner join {{ ref('clean_orders') }} o
    on i.order_id = o.order_id
inner join {{ ref('clean_products') }} p
    on i.product_id = p.product_id
inner join {{ ref('clean_customers') }} c
    on o.customer_id = c.customer_id
inner join {{ ref('clean_sellers') }} s
    on i.seller_id = s.seller_id
left join {{ ref('clean_geolocation') }} cg
    on c.customer_zip_code_prefix = cg.geolocation_zip_code_prefix
left join {{ ref('clean_geolocation') }} sg
    on s.seller_zip_code_prefix = sg.geolocation_zip_code_prefix
left join {{ ref('int_olist__order_payments_agg') }} pa
    on i.order_id = pa.order_id
left join {{ ref('int_olist__order_reviews_agg') }} ra
    on i.order_id = ra.order_id
