{{ config(schema='mart', alias='renamed_cfg') }}
select
    '{{ target.name }}' as target_name,
    '{{ target.schema }}' as target_schema,
    '{{ target.type }}' as target_type,
    {{ target.threads }} as target_threads,
    '{{ this.schema }}' as this_schema,
    '{{ this.identifier }}' as this_identifier
