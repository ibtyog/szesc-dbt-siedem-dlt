{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key=['review_id', 'order_id']
    )
}}

select
    r.review_id,
    r.order_id,
    r.review_score,
    r.review_comment_title,
    r.review_comment_message,
    r.has_comment,
    r.review_creation_date,
    r.review_answer_timestamp,
    r._dlt_load_id
from {{ ref('stg_olist__order_reviews') }} r
inner join {{ ref('clean_orders') }} o
    on r.order_id = o.order_id
where r.is_valid
{% if is_incremental() %}
  and r._dlt_load_id not in (
      select distinct _dlt_load_id
      from {{ this }}
      where _dlt_load_id is not null
  )
{% endif %}
