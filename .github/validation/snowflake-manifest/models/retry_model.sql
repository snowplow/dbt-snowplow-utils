{{ config(materialized='table') }}
select cast(raw_value as integer) as id from {{ probe_relation('retry_gate') }}
