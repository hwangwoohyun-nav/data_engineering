{{ config(materialized='table') }}

select id, upper(greeting) as greeting
from {{ ref('hello') }}
