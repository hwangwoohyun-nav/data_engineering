{#- DB 에 있는 status 값 목록. parse 단계(execute=False)에서는 run_query 가 None 이므로 guard 가 필요하다. -#}
{% macro statuses() %}
    {% if execute %}
        {% set rows = run_query("select distinct status from " ~ ref('orders') ~ " order by 1") %}
        {{ return(rows.columns[0].values() | list) }}
    {% else %}
        {{ return(['parse_time']) }}
    {% endif %}
{% endmacro %}
