{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key=['order_id', 'payment_sequential']
    )
}}

select
    p.order_id,
    p.payment_sequential,
    p.payment_type,
    p.payment_installments,
    p.payment_value,
    p._dlt_load_id
from {{ ref('stg_olist__order_payments') }} p
inner join {{ ref('clean_orders') }} o
    on p.order_id = o.order_id
where p.is_valid
{% if is_incremental() %}
  and p._dlt_load_id not in (
      select distinct _dlt_load_id
      from {{ this }}
      where _dlt_load_id is not null
  )
{% endif %}
