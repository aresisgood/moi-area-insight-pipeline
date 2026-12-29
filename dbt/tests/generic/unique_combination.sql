{% test unique_combination(model, combination_of_columns) %}
SELECT
    {% for col in combination_of_columns %}
    {{ col }}{% if not loop.last %}, {% endif %}
    {% endfor %}
FROM {{ model }}
GROUP BY
    {% for col in combination_of_columns %}
    {{ col }}{% if not loop.last %}, {% endif %}
    {% endfor %}
HAVING COUNT(*) > 1
{% endtest %}
