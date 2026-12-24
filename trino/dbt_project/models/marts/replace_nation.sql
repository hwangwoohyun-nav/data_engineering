{{ config(on_table_exists='replace') }}
select nationkey, nation from {{ ref('stg_nation') }}
