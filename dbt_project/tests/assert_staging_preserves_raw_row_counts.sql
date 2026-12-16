{% set tables = [
    'orders',
    'order_items',
    'products',
    'customers',
    'category_translation',
    'geolocation',
    'order_payments',
    'order_reviews',
    'sellers'
] %}

with comparison as (
    {% for t in tables %}
    select
        '{{ t }}' as table_name,
        (select count(*) from {{ source('raw', t) }}) as raw_count,
        (select count(*) from {{ ref('stg_olist__' ~ t) }}) as stg_count
    {% if not loop.last %}union all{% endif %}
    {% endfor %}
)

select
    table_name,
    raw_count,
    stg_count
from comparison
where raw_count != stg_count
