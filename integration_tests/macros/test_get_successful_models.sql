{#
Copyright (c) 2021-present Snowplow Analytics Ltd. All rights reserved.
This program is licensed to you under the Snowplow Personal and Academic License Version 1.0,
and you may not use this file except in compliance with the Snowplow Personal and Academic License Version 1.0.
You may obtain a copy of the Snowplow Personal and Academic License Version 1.0 at https://docs.snowplow.io/personal-and-academic-license-1.0/
#}
{# Run from on-run-end so the successful, failed and skipped models have real dbt results. #}

{% macro test_get_successful_models(enabled) -%}

  {% if enabled and execute %}
    {# dbt v1 doesn't emit a warning status for a materialized model. Include v2 warning results
       to exercise the same manifest selection on both engines. #}
    {% set warnings = [
      {'status': 'warn', 'node': {'unique_id': 'model.example.warned_model', 'name': 'warned_model'}},
      {'status': 'warn', 'node': {'unique_id': 'test.example.warned_test', 'name': 'warned_test'}},
      {'status': 'warn', 'node': {'unique_id': 'seed.example.warned_seed', 'name': 'warned_seed'}}
    ] %}
    {% set actual_successful_models = snowplow_utils.get_successful_models(
      models=['successful_model_1', 'fail_model', 'skip_model', 'warned_model', 'warned_test', 'warned_seed'],
      run_results=(results | list) + warnings
    ) %}
    {% set expected_successful_models = ['successful_model_1', 'warned_model'] %}

    {% if actual_successful_models == expected_successful_models %}
      {%- do log("Pass: test_get_successful_models()", info=true) -%}
    {% else %}
      {%- do log("Fail: Actual successful models: "~actual_successful_models~", Expected successful models: "~expected_successful_models, info=true) -%}
    {% endif %}

  {% endif %}

{% endmacro %}
