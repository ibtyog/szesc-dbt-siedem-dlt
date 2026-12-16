{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key=['order_id', 'order_item_id']
    )
}}

select
    i.order_id,
    i.order_item_id,
    i.product_id,
    i.seller_id,
    i.shipping_limit_date,
    i.price,
    i.freight_value,
    i._dlt_load_id
from {{ ref('stg_olist__order_items') }} i
inner join {{ ref('clean_orders') }} o
    on i.order_id = o.order_id
inner join {{ ref('clean_products') }} p
    on i.product_id = p.product_id
inner join {{ ref('clean_sellers') }} s
    on i.seller_id = s.seller_id
where i.is_valid
{% if is_incremental() %}
  and i._dlt_load_id not in (
      select distinct _dlt_load_id
      from {{ this }}
      where _dlt_load_id is not null
  )
{% endif %}
