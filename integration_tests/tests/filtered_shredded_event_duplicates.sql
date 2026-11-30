{#
Copyright (c) 2026-present Snowplow Analytics Ltd. All rights reserved.
This program is licensed to you under the Snowplow Personal and Academic License Version 1.0,
and you may not use this file except in compliance with the Snowplow Personal and Academic License Version 1.0.
You may obtain a copy of the Snowplow Personal and Academic License Version 1.0 at https://docs.snowplow.io/personal-and-academic-license-1.0/
#}

{{ config(enabled=target.type in ['postgres', 'redshift']) }}

{% if target.type in ['postgres', 'redshift'] %}
{% set events = ref('mixed_type_duplicate_events') %}

with filtered as (
    {{ snowplow_utils.base_create_snowplow_events_this_run(
        sessions_this_run_table='snowplow_base_sessions_this_run_expected',
        session_timestamp='collector_tstamp',
        snowplow_events_database=events.database,
        snowplow_events_schema=events.schema,
        snowplow_events_table=events.identifier,
        event_filter={'event_names': ['page_view']}
    ) }}
)

-- Only the first pair has a qualifying winner. Its duplicate count feeds the shredded entity join.
select count(*) as matched_rows
from filtered
having count(*) <> 1
    or min(event_id) <> '1b4b3b57-3cb7-4df2-a7fd-526afa9e3c76'
    or min(event_id_dedupe_count) <> 2
{% endif %}
