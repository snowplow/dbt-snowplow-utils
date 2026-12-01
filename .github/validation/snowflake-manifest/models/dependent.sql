{{ config(materialized='table') }}
select id from {{ ref('retry_model') }}
