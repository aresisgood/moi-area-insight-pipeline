{% macro safe_ratio(numerator_expr, denominator_expr) -%}
    CASE
        WHEN ({{ denominator_expr }}) > 0
            THEN CAST(({{ numerator_expr }}) AS DOUBLE) / CAST(({{ denominator_expr }}) AS DOUBLE)
        ELSE NULL
    END
{%- endmacro %}
