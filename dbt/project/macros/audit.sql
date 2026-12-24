{#- 10장. on-run-start 에서 감사 테이블을 보장하고, on-run-end 에서 results 를 기록한다. -#}
{% macro ensure_audit_tables() %}
    {% if target.type == 'duckdb' %}     {# 14장: Spark 타깃에는 main 스키마도 varchar 타입도 없다 #}
        {% do run_query("create table if not exists main.model_audit (model varchar, phase varchar, logged_at timestamp)") %}
        {% do run_query("create table if not exists main.run_log (invocation_id varchar, node varchar, status varchar, execution_time double)") %}
    {% endif %}
{% endmacro %}

{% macro log_run_results(results) %}
    {% if target.type == 'duckdb' %}
        {% for r in results %}
            {% do run_query("insert into main.run_log values ('" ~ invocation_id ~ "', '" ~ r.node.name ~ "', '" ~ r.status ~ "', " ~ r.execution_time ~ ")") %}
        {% endfor %}
    {% endif %}
{% endmacro %}

{# dbt run-operation create_marker --args '{name: x}' #}
{% macro create_marker(name) %}
    {% do run_query("create table if not exists main.marker_" ~ name ~ " as select now() as created_at") %}
    {{ log("marker_" ~ name ~ " created", info=True) }}
{% endmacro %}
