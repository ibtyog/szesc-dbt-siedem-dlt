with item_totals as (
    select
        count(*) as row_count,
        coalesce(sum(cast(price as decimal(12, 2))), cast(0 as decimal(12, 2))) as total_price,
        coalesce(sum(cast(freight_value as decimal(12, 2))), cast(0 as decimal(12, 2))) as total_freight
    from {{ ref('clean_order_items') }}
),

enriched_totals as (
    select
        count(*) as row_count,
        coalesce(sum(cast(price as decimal(12, 2))), cast(0 as decimal(12, 2))) as total_price,
        coalesce(sum(cast(freight_value as decimal(12, 2))), cast(0 as decimal(12, 2))) as total_freight
    from {{ ref('clean_order_items_enriched') }}
)

select
    i.row_count as clean_items_count,
    e.row_count as enriched_count,
    i.total_price as clean_items_price,
    e.total_price as enriched_price,
    i.total_freight as clean_items_freight,
    e.total_freight as enriched_freight
from item_totals i
cross join enriched_totals e
where i.row_count != e.row_count
   or i.total_price != e.total_price
   or i.total_freight != e.total_freight
