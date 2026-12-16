{% macro latest_dlt_load_id() -%}
    (
        select cast(load_id as varchar)
        from {{ source('raw', '_dlt_loads') }}
        where status = 0
        order by inserted_at desc
        limit 1
    )
{%- endmacro %}
