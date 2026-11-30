{#
Copyright (c) 2026-present Snowplow Analytics Ltd. All rights reserved.
This program is licensed to you under the Snowplow Personal and Academic License Version 1.0,
and you may not use this file except in compliance with the Snowplow Personal and Academic License Version 1.0.
You may obtain a copy of the Snowplow Personal and Academic License Version 1.0 at https://docs.snowplow.io/personal-and-academic-license-1.0/
#}

-- The seed contains two copies of each of these events.
-- Give each pair different names and a deterministic winner.
select
    event_id,
    domain_sessionid,
    app_id,
    collector_tstamp,
    dvce_sent_tstamp,
    case when app_id = 'true base' then dvce_created_tstamp
         else {{ snowplow_utils.timestamp_add('second', 1, 'dvce_created_tstamp') }} end as dvce_created_tstamp,
    case when app_id = 'true base' then event_name
         when event_name = 'page_view' then 'snplow_cookies'
         else 'page_view' end as event_name
from {{ ref('snowplow_events') }}
where event_id in ('1b4b3b57-3cb7-4df2-a7fd-526afa9e3c76', '17e6ae5e-d694-4241-8663-4118e950fc38')
