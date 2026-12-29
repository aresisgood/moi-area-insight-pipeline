{% macro is_valid_code(column_expr, code_list) -%}
    (
        {{ column_expr }} IS NOT NULL
        AND {{ column_expr }} IN (
            {%- for code in code_list -%}
                '{{ code }}'{% if not loop.last %}, {% endif %}
            {%- endfor -%}
        )
    )
{%- endmacro %}
