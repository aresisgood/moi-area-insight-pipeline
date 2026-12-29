{% macro ratio_mismatch(ratio_expr, numerator_expr, denominator_expr) -%}
    (
        (({{ denominator_expr }}) = 0 AND ({{ ratio_expr }}) IS NOT NULL)
        OR (
            ({{ denominator_expr }}) > 0
            AND (
                ({{ ratio_expr }}) IS NULL
                OR ({{ ratio_expr }}) < 0.0
                OR ({{ ratio_expr }}) > 1.0
                OR ABS(
                    ({{ ratio_expr }})
                    - CAST(({{ numerator_expr }}) AS DOUBLE)
                      / CAST(({{ denominator_expr }}) AS DOUBLE)
                ) > 1e-12
            )
        )
    )
{%- endmacro %}
