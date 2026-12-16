{{ config(materialized='table') }}

with quarantined_customers as (
    select
        'raw.customers' as source_table,
        coalesce(
            customer_id,
            'NULL_' || cast(row_number() over (order by _dlt_load_id, cast(raw_payload as varchar)) as varchar)
        ) as record_key,
        rejection_reason,
        raw_payload,
        _dlt_load_id
    from {{ ref('stg_olist__customers') }}
    where not is_valid
),

quarantined_sellers as (
    select
        'raw.sellers' as source_table,
        coalesce(
            seller_id,
            'NULL_' || cast(row_number() over (order by _dlt_load_id, cast(raw_payload as varchar)) as varchar)
        ) as record_key,
        rejection_reason,
        raw_payload,
        _dlt_load_id
    from {{ ref('stg_olist__sellers') }}
    where not is_valid
),

quarantined_products as (
    select
        'raw.products' as source_table,
        coalesce(
            product_id,
            'NULL_' || cast(row_number() over (order by _dlt_load_id, cast(raw_payload as varchar)) as varchar)
        ) as record_key,
        rejection_reason,
        raw_payload,
        _dlt_load_id
    from {{ ref('stg_olist__products') }}
    where not is_valid
),

quarantined_category_translation as (
    select
        'raw.category_translation' as source_table,
        coalesce(
            product_category_name,
            'NULL_' || cast(row_number() over (order by _dlt_load_id, cast(raw_payload as varchar)) as varchar)
        ) as record_key,
        rejection_reason,
        raw_payload,
        _dlt_load_id
    from {{ ref('stg_olist__category_translation') }}
    where not is_valid
),

quarantined_geolocation as (
    select
        'raw.geolocation' as source_table,
        concat_ws(
            '|',
            coalesce(geolocation_zip_code_prefix, 'NULL'),
            coalesce(cast(geolocation_lat as varchar), 'NULL'),
            coalesce(cast(geolocation_lng as varchar), 'NULL'),
            cast(
                row_number() over (
                    partition by geolocation_zip_code_prefix, geolocation_lat, geolocation_lng
                    order by _dlt_load_id, cast(raw_payload as varchar)
                ) as varchar
            )
        ) as record_key,
        rejection_reason,
        raw_payload,
        _dlt_load_id
    from {{ ref('stg_olist__geolocation') }}
    where not is_valid
),

quarantined_orders as (
    select
        'raw.orders' as source_table,
        coalesce(
            o.order_id,
            'NULL_' || cast(row_number() over (order by o._dlt_load_id, cast(o.raw_payload as varchar)) as varchar)
        ) as record_key,
        case
            when not o.is_valid then o.rejection_reason
            else 'PARENT_CUSTOMER_QUARANTINED'
        end as rejection_reason,
        o.raw_payload,
        o._dlt_load_id
    from {{ ref('stg_olist__orders') }} o
    left join {{ ref('clean_customers') }} c
        on o.customer_id = c.customer_id
    where not o.is_valid
       or c.customer_id is null
),

quarantined_order_items as (
    select
        'raw.order_items' as source_table,
        case
            when i.order_id is not null and i.order_item_id is not null
                then i.order_id || '|' || cast(i.order_item_id as varchar)
            else 'NULL_' || cast(row_number() over (order by i._dlt_load_id, cast(i.raw_payload as varchar)) as varchar)
        end as record_key,
        case
            when not i.is_valid then i.rejection_reason
            else concat_ws(
                '|',
                case when o.order_id is null then 'PARENT_ORDER_QUARANTINED' end,
                case when p.product_id is null then 'PARENT_PRODUCT_QUARANTINED' end,
                case when s.seller_id is null then 'PARENT_SELLER_QUARANTINED' end
            )
        end as rejection_reason,
        i.raw_payload,
        i._dlt_load_id
    from {{ ref('stg_olist__order_items') }} i
    left join {{ ref('clean_orders') }} o
        on i.order_id = o.order_id
    left join {{ ref('clean_products') }} p
        on i.product_id = p.product_id
    left join {{ ref('clean_sellers') }} s
        on i.seller_id = s.seller_id
    where not i.is_valid
       or o.order_id is null
       or p.product_id is null
       or s.seller_id is null
),

quarantined_order_payments as (
    select
        'raw.order_payments' as source_table,
        case
            when p.order_id is not null and p.payment_sequential is not null
                then p.order_id || '|' || cast(p.payment_sequential as varchar)
            else 'NULL_' || cast(row_number() over (order by p._dlt_load_id, cast(p.raw_payload as varchar)) as varchar)
        end as record_key,
        case
            when not p.is_valid then p.rejection_reason
            else 'PARENT_ORDER_QUARANTINED'
        end as rejection_reason,
        p.raw_payload,
        p._dlt_load_id
    from {{ ref('stg_olist__order_payments') }} p
    left join {{ ref('clean_orders') }} o
        on p.order_id = o.order_id
    where not p.is_valid
       or o.order_id is null
),

quarantined_order_reviews as (
    select
        'raw.order_reviews' as source_table,
        case
            when r.review_id is not null and r.order_id is not null
                then r.review_id || '|' || r.order_id
            else 'NULL_' || cast(row_number() over (order by r._dlt_load_id, cast(r.raw_payload as varchar)) as varchar)
        end as record_key,
        case
            when not r.is_valid then r.rejection_reason
            else 'PARENT_ORDER_QUARANTINED'
        end as rejection_reason,
        r.raw_payload,
        r._dlt_load_id
    from {{ ref('stg_olist__order_reviews') }} r
    left join {{ ref('clean_orders') }} o
        on r.order_id = o.order_id
    where not r.is_valid
       or o.order_id is null
),

all_quarantined as (
    select * from quarantined_customers
    union all
    select * from quarantined_sellers
    union all
    select * from quarantined_products
    union all
    select * from quarantined_category_translation
    union all
    select * from quarantined_geolocation
    union all
    select * from quarantined_orders
    union all
    select * from quarantined_order_items
    union all
    select * from quarantined_order_payments
    union all
    select * from quarantined_order_reviews
)

select
    q.source_table || ':' || q.record_key as quarantine_id,
    q.source_table,
    q.record_key,
    q.rejection_reason,
    q.raw_payload,
    {{ utc_timestamp('dl.inserted_at') }} as loaded_at
from all_quarantined q
left join {{ source('raw', '_dlt_loads') }} dl
    on q._dlt_load_id = cast(dl.load_id as varchar)
