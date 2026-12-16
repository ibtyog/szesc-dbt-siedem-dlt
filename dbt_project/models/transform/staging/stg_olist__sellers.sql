with source_data as (
    select
        nullif(trim(seller_id), '') as seller_id,
        trim(seller_zip_code_prefix) as seller_zip_code_prefix,
        seller_city as seller_city_raw,
        {{ normalize_city('seller_city') }} as seller_city,
        upper(trim(seller_state)) as seller_state,
        cast(_dlt_load_id as varchar) as _dlt_load_id,
        to_json(
            struct_pack(
                seller_id := seller_id,
                seller_zip_code_prefix := seller_zip_code_prefix,
                seller_city := seller_city,
                seller_state := seller_state
            )
        ) as raw_payload
    from {{ source('raw', 'sellers') }}
),

validated as (
    select
        *,
        nullif(
            concat_ws(
                '|',
                case when seller_id is null then 'MISSING_SELLER_ID' end,
                case
                    when seller_zip_code_prefix is null
                        or not regexp_matches(seller_zip_code_prefix, '^[0-9]{5}$')
                        then 'INVALID_ZIP_CODE_PREFIX'
                end,
                case
                    when seller_state is null
                        or not regexp_matches(seller_state, '^[A-Z]{2}$')
                        then 'INVALID_STATE'
                end
            ),
            ''
        ) as rejection_reason
    from source_data
)

select
    seller_id,
    seller_zip_code_prefix,
    seller_city_raw,
    seller_city,
    seller_state,
    (rejection_reason is null) as is_valid,
    rejection_reason,
    raw_payload,
    _dlt_load_id
from validated
