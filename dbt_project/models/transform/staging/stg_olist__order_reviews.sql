with source_data as (
    select
        nullif(trim(review_id), '') as review_id,
        nullif(trim(order_id), '') as order_id,
        cast(review_score as integer) as review_score,
        nullif(trim(review_comment_title), '') as review_comment_title,
        nullif(trim(review_comment_message), '') as review_comment_message,
        {{ utc_timestamp('review_creation_date') }} as review_creation_date,
        {{ utc_timestamp('review_answer_timestamp') }} as review_answer_timestamp,
        cast(_dlt_load_id as varchar) as _dlt_load_id,
        to_json(
            struct_pack(
                review_id := review_id,
                order_id := order_id,
                review_score := review_score,
                review_comment_title := review_comment_title,
                review_comment_message := review_comment_message,
                review_creation_date := {{ utc_timestamp('review_creation_date') }},
                review_answer_timestamp := {{ utc_timestamp('review_answer_timestamp') }}
            )
        ) as raw_payload
    from {{ source('raw', 'order_reviews') }}
),

validated as (
    select
        *,
        (review_comment_title is not null or review_comment_message is not null) as has_comment,
        nullif(
            concat_ws(
                '|',
                case when review_id is null or order_id is null then 'MISSING_PRIMARY_KEY' end,
                case when review_score is null or review_score not between 1 and 5 then 'INVALID_REVIEW_SCORE' end,
                case when review_answer_timestamp < review_creation_date then 'ANSWER_BEFORE_CREATION' end
            ),
            ''
        ) as rejection_reason
    from source_data
)

select
    review_id,
    order_id,
    review_score,
    review_comment_title,
    review_comment_message,
    has_comment,
    review_creation_date,
    review_answer_timestamp,
    (rejection_reason is null) as is_valid,
    rejection_reason,
    raw_payload,
    _dlt_load_id
from validated
