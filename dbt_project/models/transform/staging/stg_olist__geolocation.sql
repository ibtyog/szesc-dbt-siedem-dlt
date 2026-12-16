with source_data as (
    select
        trim(geolocation_zip_code_prefix) as geolocation_zip_code_prefix,
        cast(geolocation_lat as double) as geolocation_lat,
        cast(geolocation_lng as double) as geolocation_lng,
        geolocation_city as geolocation_city_raw,
        {{ normalize_city('geolocation_city') }} as geolocation_city,
        upper(trim(geolocation_state)) as geolocation_state,
        cast(_dlt_load_id as varchar) as _dlt_load_id,
        to_json(
            struct_pack(
                geolocation_zip_code_prefix := geolocation_zip_code_prefix,
                geolocation_lat := geolocation_lat,
                geolocation_lng := geolocation_lng,
                geolocation_city := geolocation_city,
                geolocation_state := geolocation_state
            )
        ) as raw_payload
    from {{ source('raw', 'geolocation') }}
),

validated as (
    select
        *,
        nullif(
            concat_ws(
                '|',
                case
                    when geolocation_lat is null
                        or geolocation_lng is null
                        or geolocation_lat not between -34.0 and 5.5
                        or geolocation_lng not between -74.0 and -34.0
                        then 'OUTSIDE_BRAZIL_BBOX'
                end,
                case
                    when geolocation_zip_code_prefix is null
                        or not regexp_matches(geolocation_zip_code_prefix, '^[0-9]{5}$')
                        then 'INVALID_ZIP_CODE_PREFIX'
                end,
                case
                    when geolocation_state is null
                        or not regexp_matches(geolocation_state, '^[A-Z]{2}$')
                        then 'INVALID_STATE'
                end
            ),
            ''
        ) as rejection_reason
    from source_data
)

select
    geolocation_zip_code_prefix,
    geolocation_lat,
    geolocation_lng,
    geolocation_city_raw,
    geolocation_city,
    geolocation_state,
    (rejection_reason is null) as is_valid,
    rejection_reason,
    raw_payload,
    _dlt_load_id
from validated
