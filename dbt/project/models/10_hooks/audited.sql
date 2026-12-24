{{ config(
    materialized='table',
    pre_hook=["insert into main.model_audit values ('{{ this.identifier }}', 'pre', now())"],
    post_hook=["insert into main.model_audit values ('{{ this.identifier }}', 'post', now())"],
) }}

select now()::timestamp as built_at
