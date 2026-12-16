{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='order_id'
    )
}}

select
    o.order_id,
    o.customer_id,
    o.order_status,
    o.order_purchase_timestamp,
    o.order_approved_at,
    o.order_delivered_carrier_date,
    o.order_delivered_customer_date,
    o.order_estimated_delivery_date,
    o.is_carrier_before_approved,
    o.is_missing_intermediate_timestamp,
    o._dlt_load_id
from {{ ref('stg_olist__orders') }} o
inner join {{ ref('clean_customers') }} c
    on o.customer_id = c.customer_id
where o.is_valid
{% if is_incremental() %}
  and o._dlt_load_id not in (
      select distinct _dlt_load_id
      from {{ this }}
      where _dlt_load_id is not null
  )
{% endif %}
