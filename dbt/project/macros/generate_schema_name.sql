{#- 기본 구현은 custom schema 를 <target.schema>_<custom> 으로 붙인다 (dev 끼리 충돌 방지).
    prod 에서는 custom 이름만 쓰도록 덮어쓴다. -#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- set default_schema = target.schema -%}
    {%- if custom_schema_name is none -%}
        {{ default_schema }}
    {%- elif target.name == 'prod' -%}
        {{ custom_schema_name | trim }}
    {%- else -%}
        {{ default_schema }}_{{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
