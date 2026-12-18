{#
Copyright (c) 2021-present Snowplow Analytics Ltd. All rights reserved.
This program is licensed to you under the Snowplow Personal and Academic License Version 1.0,
and you may not use this file except in compliance with the Snowplow Personal and Academic License Version 1.0.
You may obtain a copy of the Snowplow Personal and Academic License Version 1.0 at https://docs.snowplow.io/personal-and-academic-license-1.0/
#}

{{ config(
    materialized='table' if target.type in ['spark'] else 'view',
    tags=['requires_script']
) }}

{% if target.type in ['bigquery', 'databricks', 'spark'] %}
  select * from {{ ref('data_incremental_expected_merge') }}
{% else %}
  select * from {{ ref('data_incremental_expected_default') }}
{% endif %}
