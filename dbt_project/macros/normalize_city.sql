{% macro normalize_city(column_expr) -%}
    nullif(
        trim(
            regexp_replace(
                regexp_replace(
                    regexp_replace(
                        regexp_replace(
                            regexp_replace(
                                strip_accents(lower(trim({{ column_expr }}))),
                                '[´`’‘]',
                                '''',
                                'g'
                            ),
                            ',\s*.*$',
                            '',
                            'g'
                        ),
                        '\s*[/\\]\s*.*$',
                        '',
                        'g'
                    ),
                    '\s*-\s*(ac|al|am|ap|ba|ce|df|es|go|ma|mg|ms|mt|pa|pb|pe|pi|pr|rj|rn|ro|rr|rs|sc|se|sp|to)$',
                    '',
                    'g'
                ),
                '\s+',
                ' ',
                'g'
            )
        ),
        ''
    )
{%- endmacro %}
