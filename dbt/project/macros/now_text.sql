{#- adapter.dispatch: 어댑터 이름 접두(duckdb__)가 붙은 구현이 있으면 그것을, 없으면 default__ 를 고른다. -#}
{% macro now_text() -%}
    {{ return(adapter.dispatch('now_text')()) }}
{%- endmacro %}

{% macro default__now_text() -%}
    cast(current_timestamp as varchar)
{%- endmacro %}

{% macro duckdb__now_text() -%}
    strftime(now(), '%Y-%m-%d %H:%M:%S')
{%- endmacro %}
