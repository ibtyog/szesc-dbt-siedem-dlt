-- Diagnostyka kontekstu biznesowego i jakości danych dla warstwy RAW (Zadanie 1)

with orders_by_status as (
    select
        'orders_status_nulls' as check_category,
        order_status as dimension_key,
        metric_name,
        metric_value,
        'Rozkład braków dat i anomalii chronologii wg order_status' as notes
    from (
        select
            order_status,
            count(*)::bigint as total_orders,
            sum(case when order_approved_at is null then 1 else 0 end)::bigint as missing_approved_at,
            sum(case when order_delivered_carrier_date is null then 1 else 0 end)::bigint as missing_carrier_date,
            sum(case when order_delivered_customer_date is null then 1 else 0 end)::bigint as missing_customer_delivery_date,
            sum(case when order_estimated_delivery_date is null then 1 else 0 end)::bigint as missing_estimated_delivery_date,
            sum(case when order_delivered_customer_date is not null and order_delivered_customer_date < order_purchase_timestamp then 1 else 0 end)::bigint as delivered_before_purchase,
            sum(case when order_delivered_customer_date is not null and order_delivered_carrier_date is not null and order_delivered_customer_date < order_delivered_carrier_date then 1 else 0 end)::bigint as delivered_before_carrier,
            sum(case when order_delivered_carrier_date is not null and order_approved_at is not null and order_delivered_carrier_date < order_approved_at then 1 else 0 end)::bigint as carrier_before_approved,
            sum(case when order_approved_at is not null and order_approved_at < order_purchase_timestamp then 1 else 0 end)::bigint as approved_before_purchase
        from {{ source('raw', 'orders') }}
        group by order_status
    ) s
    unpivot (
        metric_value for metric_name in (
            total_orders,
            missing_approved_at,
            missing_carrier_date,
            missing_customer_delivery_date,
            missing_estimated_delivery_date,
            delivered_before_purchase,
            delivered_before_carrier,
            carrier_before_approved,
            approved_before_purchase
        )
    )
),

full_row_duplicates as (
    select 'full_row_duplicates' as check_category, 'orders' as dimension_key, 'exact_duplicate_rows' as metric_name,
        (select count(*) from {{ source('raw', 'orders') }}) - (select count(*) from (select distinct * exclude (_dlt_load_id) from {{ source('raw', 'orders') }})) as metric_value,
        'Pełne duplikaty wierszy w raw.orders' as notes
    union all
    select 'full_row_duplicates', 'order_items', 'exact_duplicate_rows',
        (select count(*) from {{ source('raw', 'order_items') }}) - (select count(*) from (select distinct * exclude (_dlt_load_id) from {{ source('raw', 'order_items') }})),
        'Pełne duplikaty wierszy w raw.order_items'
    union all
    select 'full_row_duplicates', 'products', 'exact_duplicate_rows',
        (select count(*) from {{ source('raw', 'products') }}) - (select count(*) from (select distinct * exclude (_dlt_load_id) from {{ source('raw', 'products') }})),
        'Pełne duplikaty wierszy w raw.products'
    union all
    select 'full_row_duplicates', 'customers', 'exact_duplicate_rows',
        (select count(*) from {{ source('raw', 'customers') }}) - (select count(*) from (select distinct * exclude (_dlt_load_id) from {{ source('raw', 'customers') }})),
        'Pełne duplikaty wierszy w raw.customers'
    union all
    select 'full_row_duplicates', 'category_translation', 'exact_duplicate_rows',
        (select count(*) from {{ source('raw', 'category_translation') }}) - (select count(*) from (select distinct * exclude (_dlt_load_id) from {{ source('raw', 'category_translation') }})),
        'Pełne duplikaty wierszy w raw.category_translation'
    union all
    select 'full_row_duplicates', 'geolocation', 'exact_duplicate_rows',
        (select count(*) from {{ source('raw', 'geolocation') }}) - (select count(*) from (select distinct * exclude (_dlt_load_id) from {{ source('raw', 'geolocation') }})),
        'Pełne duplikaty wierszy w raw.geolocation'
    union all
    select 'full_row_duplicates', 'order_payments', 'exact_duplicate_rows',
        (select count(*) from {{ source('raw', 'order_payments') }}) - (select count(*) from (select distinct * exclude (_dlt_load_id) from {{ source('raw', 'order_payments') }})),
        'Pełne duplikaty wierszy w raw.order_payments'
    union all
    select 'full_row_duplicates', 'order_reviews', 'exact_duplicate_rows',
        (select count(*) from {{ source('raw', 'order_reviews') }}) - (select count(*) from (select distinct * exclude (_dlt_load_id) from {{ source('raw', 'order_reviews') }})),
        'Pełne duplikaty wierszy w raw.order_reviews'
    union all
    select 'full_row_duplicates', 'sellers', 'exact_duplicate_rows',
        (select count(*) from {{ source('raw', 'sellers') }}) - (select count(*) from (select distinct * exclude (_dlt_load_id) from {{ source('raw', 'sellers') }})),
        'Pełne duplikaty wierszy w raw.sellers'
),

customers_repeat as (
    select
        'customers_cardinality' as check_category,
        'customers' as dimension_key,
        metric_name,
        metric_value,
        'customer_id (per zamówienie) vs customer_unique_id (unikalny klient)' as notes
    from (
        select
            count(*)::bigint as total_rows,
            count(distinct customer_id)::bigint as distinct_customer_id,
            count(distinct customer_unique_id)::bigint as distinct_customer_unique_id,
            (count(*) - count(distinct customer_unique_id))::bigint as repeat_order_customer_rows,
            (select count(*) from (select customer_unique_id from {{ source('raw', 'customers') }} group by customer_unique_id having count(*) > 1))::bigint as repeat_customers_count
        from {{ source('raw', 'customers') }}
    ) c
    unpivot (
        metric_value for metric_name in (
            total_rows,
            distinct_customer_id,
            distinct_customer_unique_id,
            repeat_order_customer_rows,
            repeat_customers_count
        )
    )
),

payments_context as (
    select
        'payments_context' as check_category,
        'order_payments' as dimension_key,
        metric_name,
        metric_value,
        'Wielokrotne płatności (vouchery/raty) i nietypowe wartości' as notes
    from (
        select
            count(*)::bigint as total_rows,
            count(distinct order_id)::bigint as distinct_orders_with_payment,
            (select count(*) from (select order_id from {{ source('raw', 'order_payments') }} group by order_id having count(*) > 1))::bigint as orders_with_multiple_payments,
            max(payment_sequential)::bigint as max_payment_sequential,
            sum(case when payment_value <= 0 then 1 else 0 end)::bigint as non_positive_payment_value,
            sum(case when payment_type = 'not_defined' then 1 else 0 end)::bigint as not_defined_payment_type,
            sum(case when payment_installments < 1 then 1 else 0 end)::bigint as zero_installments
        from {{ source('raw', 'order_payments') }}
    ) p
    unpivot (
        metric_value for metric_name in (
            total_rows,
            distinct_orders_with_payment,
            orders_with_multiple_payments,
            max_payment_sequential,
            non_positive_payment_value,
            not_defined_payment_type,
            zero_installments
        )
    )
),

reviews_context as (
    select
        'reviews_context' as check_category,
        'order_reviews' as dimension_key,
        metric_name,
        metric_value,
        'Zduplikowane review_id (recenzje wielozamówieniowe) vs opcjonalne komentarze' as notes
    from (
        select
            count(*)::bigint as total_rows,
            count(distinct review_id)::bigint as distinct_review_id,
            (count(*) - count(distinct review_id))::bigint as duplicate_review_id_excess_rows,
            (select count(*) from (select review_id from {{ source('raw', 'order_reviews') }} group by review_id having count(*) > 1))::bigint as review_ids_appearing_multiple_times,
            (select count(*) from (select review_id, order_id from {{ source('raw', 'order_reviews') }} group by review_id, order_id having count(*) > 1))::bigint as duplicate_review_order_pairs,
            sum(case when review_comment_title is null or trim(review_comment_title) = '' then 1 else 0 end)::bigint as missing_comment_title,
            sum(case when review_comment_message is null or trim(review_comment_message) = '' then 1 else 0 end)::bigint as missing_comment_message,
            sum(case when (review_comment_title is null or trim(review_comment_title) = '') and (review_comment_message is null or trim(review_comment_message) = '') then 1 else 0 end)::bigint as missing_both_title_and_message,
            sum(case when review_answer_timestamp < review_creation_date then 1 else 0 end)::bigint as answer_before_creation
        from {{ source('raw', 'order_reviews') }}
    ) r
    unpivot (
        metric_value for metric_name in (
            total_rows,
            distinct_review_id,
            duplicate_review_id_excess_rows,
            review_ids_appearing_multiple_times,
            duplicate_review_order_pairs,
            missing_comment_title,
            missing_comment_message,
            missing_both_title_and_message,
            answer_before_creation
        )
    )
),

products_context as (
    select
        'products_context' as check_category,
        'products' as dimension_key,
        metric_name,
        metric_value,
        'Braki kategorii, nieprzetłumaczone kategorie i wymiary produktów' as notes
    from (
        select
            count(*)::bigint as total_products,
            sum(case when p.product_category_name is null or trim(p.product_category_name) = '' then 1 else 0 end)::bigint as missing_category_name,
            sum(case when p.product_category_name is not null and ct.product_category_name is null then 1 else 0 end)::bigint as products_with_untranslated_category,
            count(distinct case when p.product_category_name is not null and ct.product_category_name is null then p.product_category_name end)::bigint as distinct_untranslated_categories,
            sum(case when p.product_weight_g is null or p.product_length_cm is null or p.product_height_cm is null or p.product_width_cm is null then 1 else 0 end)::bigint as missing_weight_or_dimensions,
            sum(case when p.product_weight_g <= 0 or p.product_length_cm <= 0 or p.product_height_cm <= 0 or p.product_width_cm <= 0 then 1 else 0 end)::bigint as non_positive_weight_or_dimensions
        from {{ source('raw', 'products') }} p
        left join {{ source('raw', 'category_translation') }} ct
            on p.product_category_name = ct.product_category_name
    ) pr
    unpivot (
        metric_value for metric_name in (
            total_products,
            missing_category_name,
            products_with_untranslated_category,
            distinct_untranslated_categories,
            missing_weight_or_dimensions,
            non_positive_weight_or_dimensions
        )
    )
),

geo_context as (
    select
        'geolocation_context' as check_category,
        'geolocation' as dimension_key,
        metric_name,
        metric_value,
        'Współrzędne poza Brazylią, warianty pisowni miast i pokrycie kodów pocztowych' as notes
    from (
        select
            count(*)::bigint as total_rows,
            count(distinct geolocation_zip_code_prefix)::bigint as distinct_zip_prefixes,
            sum(case when geolocation_lat < -34.0 or geolocation_lat > 5.5 or geolocation_lng < -74.0 or geolocation_lng > -34.0 then 1 else 0 end)::bigint as outside_brazil_bbox,
            (select count(*) from (
                select geolocation_zip_code_prefix
                from {{ source('raw', 'geolocation') }}
                group by geolocation_zip_code_prefix
                having count(distinct geolocation_city) > 1
            ))::bigint as zip_prefixes_with_multiple_city_spellings,
            sum(case when regexp_matches(geolocation_city, '[^a-z0-9 ]') then 1 else 0 end)::bigint as geo_cities_with_diacritics_or_special_chars,
            (select count(*) from {{ source('raw', 'customers') }} c where not exists (select 1 from {{ source('raw', 'geolocation') }} g where g.geolocation_zip_code_prefix = c.customer_zip_code_prefix))::bigint as customers_zip_missing_in_geo,
            (select count(*) from {{ source('raw', 'sellers') }} s where not exists (select 1 from {{ source('raw', 'geolocation') }} g where g.geolocation_zip_code_prefix = s.seller_zip_code_prefix))::bigint as sellers_zip_missing_in_geo
        from {{ source('raw', 'geolocation') }}
    ) g
    unpivot (
        metric_value for metric_name in (
            total_rows,
            distinct_zip_prefixes,
            outside_brazil_bbox,
            zip_prefixes_with_multiple_city_spellings,
            geo_cities_with_diacritics_or_special_chars,
            customers_zip_missing_in_geo,
            sellers_zip_missing_in_geo
        )
    )
),

fk_and_items_context as (
    select
        'fk_and_items_context' as check_category,
        'cross_table' as dimension_key,
        metric_name,
        metric_value,
        'Spójność kluczy obcych oraz zakresy cen/transportu w order_items' as notes
    from (
        select
            (select count(*) from {{ source('raw', 'orders') }} o where not exists (select 1 from {{ source('raw', 'customers') }} c where c.customer_id = o.customer_id))::bigint as orphan_orders_customer_id,
            (select count(*) from {{ source('raw', 'order_items') }} oi where not exists (select 1 from {{ source('raw', 'orders') }} o where o.order_id = oi.order_id))::bigint as orphan_order_items_order_id,
            (select count(*) from {{ source('raw', 'order_items') }} oi where not exists (select 1 from {{ source('raw', 'products') }} p where p.product_id = oi.product_id))::bigint as orphan_order_items_product_id,
            (select count(*) from {{ source('raw', 'order_items') }} oi where not exists (select 1 from {{ source('raw', 'sellers') }} s where s.seller_id = oi.seller_id))::bigint as orphan_order_items_seller_id,
            (select count(*) from {{ source('raw', 'order_payments') }} op where not exists (select 1 from {{ source('raw', 'orders') }} o where o.order_id = op.order_id))::bigint as orphan_payments_order_id,
            (select count(*) from {{ source('raw', 'order_reviews') }} orv where not exists (select 1 from {{ source('raw', 'orders') }} o where o.order_id = orv.order_id))::bigint as orphan_reviews_order_id,
            (select count(*) from {{ source('raw', 'orders') }} o where not exists (select 1 from {{ source('raw', 'order_items') }} oi where oi.order_id = o.order_id))::bigint as orders_without_items,
            (select count(*) from {{ source('raw', 'orders') }} o where not exists (select 1 from {{ source('raw', 'order_payments') }} op where op.order_id = o.order_id))::bigint as orders_without_payments,
            (select count(*) from {{ source('raw', 'order_items') }} where price <= 0)::bigint as items_non_positive_price,
            (select count(*) from {{ source('raw', 'order_items') }} where freight_value < 0)::bigint as items_negative_freight,
            (select count(*) from {{ source('raw', 'order_items') }} where freight_value = 0)::bigint as items_zero_freight
    ) fk
    unpivot (
        metric_value for metric_name in (
            orphan_orders_customer_id,
            orphan_order_items_order_id,
            orphan_order_items_product_id,
            orphan_order_items_seller_id,
            orphan_payments_order_id,
            orphan_reviews_order_id,
            orders_without_items,
            orders_without_payments,
            items_non_positive_price,
            items_negative_freight,
            items_zero_freight
        )
    )
)

select * from orders_by_status
union all
select * from full_row_duplicates
union all
select * from customers_repeat
union all
select * from payments_context
union all
select * from reviews_context
union all
select * from products_context
union all
select * from geo_context
union all
select * from fk_and_items_context
order by check_category, dimension_key, metric_name
