with valid_products as (
    select *
    from {{ ref('stg_olist__products') }}
    where is_valid
),

valid_translations as (
    select
        product_category_name,
        product_category_name_english
    from {{ ref('stg_olist__category_translation') }}
    where is_valid
)

select
    p.product_id,
    p.product_category_name,
    case
        when t.product_category_name_english is not null then t.product_category_name_english
        when p.product_category_name = 'unknown' then 'unknown'
        when p.product_category_name = 'pc_gamer' then 'pc_gamer'
        when p.product_category_name = 'portateis_cozinha_e_preparadores_de_alimentos'
            then 'kitchen_appliances_and_food_preparers'
        else p.product_category_name
    end as product_category_name_english,
    p.is_category_missing,
    (
        t.product_category_name_english is null
        and p.product_category_name in (
            'pc_gamer',
            'portateis_cozinha_e_preparadores_de_alimentos'
        )
    ) as is_fallback_translation,
    p.product_name_length,
    p.product_description_length,
    p.product_photos_qty,
    p.product_weight_g,
    p.product_length_cm,
    p.product_height_cm,
    p.product_width_cm,
    p._dlt_load_id
from valid_products p
left join valid_translations t
    on p.product_category_name = t.product_category_name
