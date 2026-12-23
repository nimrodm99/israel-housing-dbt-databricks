{% macro calculate_price_per_sqm(price_expr, area_expr) %}
    case
        when {{ price_expr }} is not null
            and {{ area_expr }} is not null
            and {{ price_expr }} > 0
            and {{ area_expr }} > 0
        then round(cast({{ price_expr }} as double) / cast({{ area_expr }} as double), 2)
        else null
    end
{% endmacro %}
