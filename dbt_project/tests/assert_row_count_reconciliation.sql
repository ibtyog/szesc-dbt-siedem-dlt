{% set entity_tables = [
    ('orders', 'clean_orders'),
    ('order_items', 'clean_order_items'),
    ('products', 'clean_products'),
    ('customers', 'clean_customers'),
    ('sellers', 'clean_sellers'),
    ('order_payments', 'clean_order_payments'),
    ('order_reviews', 'clean_order_reviews')
] %}

with reconciliation as (
    {% for raw_name, clean_model in entity_tables %}
    select
        'raw.{{ raw_name }}' as source_table,
        (select count(*) from {{ source('raw', raw_name) }}) as raw_count,
        (select count(*) from {{ ref(clean_model) }}) as clean_count,
        (
            select count(*)
            from {{ ref('quarantine_records') }}
            where source_table = 'raw.{{ raw_name }}'
        ) as quarantine_count
    union all
    {% endfor %}
    select
        'raw.geolocation' as source_table,
        (select count(*) from {{ source('raw', 'geolocation') }}) as raw_count,
        (
            select coalesce(sum(source_row_count), 0)
            from {{ ref('clean_geolocation') }}
        ) as clean_count,
        (
            select count(*)
            from {{ ref('quarantine_records') }}
            where source_table = 'raw.geolocation'
        ) as quarantine_count
    union all
    select
        'raw.category_translation' as source_table,
        (select count(*) from {{ source('raw', 'category_translation') }}) as raw_count,
        (
            select count(*)
            from {{ ref('stg_olist__category_translation') }}
            where is_valid
        ) as clean_count,
        (
            select count(*)
            from {{ ref('quarantine_records') }}
            where source_table = 'raw.category_translation'
        ) as quarantine_count
)

select
    source_table,
    raw_count,
    clean_count,
    quarantine_count,
    (clean_count + quarantine_count) as accounted_count
from reconciliation
where raw_count != clean_count + quarantine_count
