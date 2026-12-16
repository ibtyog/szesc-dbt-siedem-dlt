{% macro utc_timestamp(col_expr) -%}
    cast({{ col_expr }} at time zone 'UTC' as timestamp)
{%- endmacro %}
