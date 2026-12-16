{% macro profile_relation(relation, exclude_columns=[]) %}
{%- if execute -%}
  {%- set cols_sql -%}
    select
      column_name,
      lower(data_type) as data_type
    from information_schema.columns
    where lower(table_schema) = lower('{{ relation.schema }}')
      and lower(table_name) = lower('{{ relation.identifier }}')
    order by ordinal_position asc
  {%- endset -%}

  {%- set cols_res = run_query(cols_sql) -%}
  {%- set col_names = cols_res.columns['column_name'].values() | list -%}
  {%- set col_types = cols_res.columns['data_type'].values() | list -%}

  {%- set profile_cols = [] -%}
  {%- for idx in range(col_names | length) -%}
    {%- if col_names[idx] not in exclude_columns and not col_names[idx].startswith('_dlt_') -%}
      {%- do profile_cols.append({'name': col_names[idx], 'dtype': col_types[idx]}) -%}
    {%- endif -%}
  {%- endfor -%}

with source_data as (
  select * from {{ relation }}
),

column_profiles as (
  {%- for col in profile_cols %}
    {%- set cname = col['name'] -%}
    {%- set dtype = col['dtype'] -%}
    {%- set qcol = adapter.quote(cname) -%}
    {%- set is_num = (
      dtype.startswith('int')
      or dtype.startswith('bigint')
      or dtype.startswith('smallint')
      or dtype.startswith('tinyint')
      or dtype.startswith('hugeint')
      or dtype.startswith('double')
      or dtype.startswith('float')
      or 'decimal' in dtype
      or 'numeric' in dtype
    ) -%}
    {%- set is_tz = ('timestamp with time zone' in dtype or 'timestamptz' in dtype) -%}
    {%- set is_dt = (dtype.startswith('timestamp') or dtype.startswith('date')) -%}
    {%- set is_bool = dtype.startswith('bool') -%}

  select
    lower('{{ cname }}') as column_name,
    '{{ dtype }}' as data_type,
    cast(count(*) as bigint) as row_count,
    case
      when count(*) > 0 then sum(case when {{ qcol }} is null then 0 else 1 end)::double / count(*)::double
      else null::double
    end as not_null_proportion,
    case
      when count(*) > 0 then count(distinct {{ qcol }})::double / count(*)::double
      else null::double
    end as distinct_proportion,
    cast(count(distinct {{ qcol }}) as bigint) as distinct_count,
    case
      when count(*) > 0 then count(distinct {{ qcol }}) = count(*)
      else null::boolean
    end as is_unique,
    {%- if is_tz %}
    cast(min({{ qcol }} at time zone 'UTC') as varchar) as min,
    cast(max({{ qcol }} at time zone 'UTC') as varchar) as max,
    {%- elif is_num or is_dt %}
    cast(min({{ qcol }}) as varchar) as min,
    cast(max({{ qcol }}) as varchar) as max,
    {%- else %}
    cast(null as varchar) as min,
    cast(null as varchar) as max,
    {%- endif %}
    {%- if is_num %}
    avg({{ qcol }})::double as avg,
    median({{ qcol }})::double as median,
    stddev_pop({{ qcol }})::double as std_dev_population,
    stddev_samp({{ qcol }})::double as std_dev_sample,
    {%- elif is_bool %}
    avg(case when {{ qcol }} then 1 else 0 end)::double as avg,
    cast(null as double) as median,
    cast(null as double) as std_dev_population,
    cast(null as double) as std_dev_sample,
    {%- else %}
    cast(null as double) as avg,
    cast(null as double) as median,
    cast(null as double) as std_dev_population,
    cast(null as double) as std_dev_sample,
    {%- endif %}
    cast(current_timestamp at time zone 'UTC' as varchar) as profiled_at,
    {{ loop.index }} as _column_position
  from source_data
  {% if not loop.last %}
  union all
  {% endif %}
  {% endfor %}
)

select
  column_name,
  data_type,
  row_count,
  not_null_proportion,
  distinct_proportion,
  distinct_count,
  is_unique,
  min,
  max,
  avg,
  median,
  std_dev_population,
  std_dev_sample,
  profiled_at
from column_profiles
order by _column_position asc
{%- else -%}
select 1 as placeholder where false
{%- endif -%}
{% endmacro %}
