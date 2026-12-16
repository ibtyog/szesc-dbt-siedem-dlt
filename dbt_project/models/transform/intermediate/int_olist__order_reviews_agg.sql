with valid_reviews as (
    select
        order_id,
        review_score,
        review_creation_date
    from {{ ref('stg_olist__order_reviews') }}
    where is_valid
)

select
    order_id,
    cast(avg(cast(review_score as double)) as double) as avg_review_score,
    cast(count(*) as integer) as review_count,
    max(review_creation_date) as latest_review_creation_date
from valid_reviews
group by order_id
