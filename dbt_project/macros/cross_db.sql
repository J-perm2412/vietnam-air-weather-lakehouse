{% macro iso_day_of_week(date_col) %}
    {%- if target.type == 'trino' -%}
DAY_OF_WEEK({{ date_col }})
    {%- else -%}
EXTRACT(ISODOW FROM {{ date_col }})
    {%- endif -%}
{% endmacro %}

{% macro rolling_24h_avg(val_col, part_col, ts_col) %}
    {%- if target.type == 'trino' -%}
AVG({{ val_col }}) OVER (
                PARTITION BY {{ part_col }}
                ORDER BY TO_UNIXTIME({{ ts_col }})
                RANGE BETWEEN 82800 PRECEDING AND CURRENT ROW
            )
    {%- else -%}
AVG({{ val_col }}) OVER (
                PARTITION BY {{ part_col }}
                ORDER BY {{ ts_col }}
                RANGE BETWEEN INTERVAL 23 HOUR PRECEDING AND CURRENT ROW
            )
    {%- endif -%}
{% endmacro %}

{% macro safe_corr(x_col, y_col) %}
    {%- if target.type == 'trino' -%}
CASE
            WHEN IS_NAN(CORR({{ x_col }}, {{ y_col }})) THEN NULL
            ELSE ROUND(CORR({{ x_col }}, {{ y_col }}), 4)
        END
    {%- else -%}
ROUND(CORR({{ x_col }}, {{ y_col }}), 4)
    {%- endif -%}
{% endmacro %}
