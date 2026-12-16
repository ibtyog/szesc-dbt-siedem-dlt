with source_data as (
    select
        nullif(trim(customer_id), '') as customer_id,
        nullif(trim(customer_unique_id), '') as customer_unique_id,
        trim(customer_zip_code_prefix) as customer_zip_code_prefix,
        customer_city as customer_city_raw,
        {{ normalize_city('customer_city') }} as customer_city,
        upper(trim(customer_state)) as customer_state,
        cast(_dlt_load_id as varchar) as _dlt_load_id,
        to_json(
            struct_pack(
                customer_id := customer_id,
                customer_unique_id := customer_unique_id,
                customer_zip_code_prefix := customer_zip_code_prefix,
                customer_city := customer_city,
                customer_state := customer_state
            )
        ) as raw_payload
    from {{ source('raw', 'customers') }}
),

validated as (
    select
        *,
        nullif(
            concat_ws(
                '|',
                case when customer_id is null then 'MISSING_CUSTOMER_ID' end,
                case
                    when customer_zip_code_prefix is null
                        or not regexp_matches(customer_zip_code_prefix, '^[0-9]{5}$')
                        then 'INVALID_ZIP_CODE_PREFIX'
                end,
                case
                    when customer_state is null
                        or not regexp_matches(customer_state, '^[A-Z]{2}$')
                        then 'INVALID_STATE'
                end
            ),
            ''
        ) as rejection_reason
    from source_data
)

select
    customer_id,
    customer_unique_id,
    customer_zip_code_prefix,
    customer_city_raw,
    customer_city,
    customer_state,
    (rejection_reason is null) as is_valid,
    rejection_reason,
    raw_payload,
    _dlt_load_id
from validated
