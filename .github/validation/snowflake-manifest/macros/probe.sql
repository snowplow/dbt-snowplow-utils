{% macro probe_relation(identifier=none) %}
  {{ return(api.Relation.create(database=target.database, schema=target.schema, identifier=identifier)) }}
{% endmacro %}

{% macro assert_probe_schema() %}
  {% set expected = 'gh_sp_utils_dbt_warn_' ~ env_var('GITHUB_RUN_ID') ~ '_' ~ env_var('GITHUB_RUN_ATTEMPT') %}
  {% if target.schema | lower != expected %}
    {{ exceptions.raise_compiler_error('Expected CI schema ' ~ expected) }}
  {% endif %}
{% endmacro %}

{% macro setup_probe() %}
  {% do assert_probe_schema() %}
  {% do adapter.create_schema(probe_relation()) %}
  {% do run_query("create table " ~ probe_relation('batch_events') ~ " as select cast('2026-12-01 19:00:00' as timestamp) as load_tstamp") %}
  {% do run_query("create table " ~ probe_relation('retry_gate') ~ " as select cast('not_an_integer' as varchar(30)) as raw_value") %}
  {% do run_query("create table " ~ probe_relation('manifest') ~ " as select column1 as model, cast('2026-12-01 00:00:00' as timestamp) as last_success from values ('completed'), ('with_warning'), ('retry_model'), ('dependent')") %}
{% endmacro %}

{% materialization probe_warning_table, default %}
  {% set relation = this.incorporate(type='table') %}
  {% call statement('main') %}
    create or replace table {{ relation }} as {{ sql }}
  {% endcall %}
  {% do exceptions.warn('Probe warning after table creation') %}
  {{ return({'relations': [relation]}) }}
{% endmaterialization %}

{% macro update_probe_manifest() %}
  {% if execute %}
    {% set selected = snowplow_utils.get_successful_models() %}
    {{ snowplow_utils.update_incremental_manifest_table(probe_relation('manifest'), probe_relation('batch_events'), selected, 'load_tstamp') }}
  {% endif %}
{% endmacro %}

{% macro verify_probe(recovered=false) %}
  {% set sql %}
    select model, count(*) as n, to_char(min(last_success), 'YYYY-MM-DD HH24:MI:SS') as watermark
    from {{ probe_relation('manifest') }} group by model order by model
  {% endset %}
  {% set rows = run_query(sql).rows %}
  {% if rows|length != 4 %}
    {{ exceptions.raise_compiler_error('Expected 4 distinct manifest entries, got ' ~ rows|length) }}
  {% endif %}
  {% for name, n, watermark in rows %}
    {% set expected = '2026-12-01 19:00:00' if recovered or name in ['completed', 'with_warning'] else '2026-12-01 00:00:00' %}
    {% do log(name ~ ' last_success=' ~ watermark ~ ', rows=' ~ n, info=true) %}
    {% if n|int != 1 or watermark != expected %}
      {{ exceptions.raise_compiler_error('Unexpected manifest entry for ' ~ name ~ ', expected ' ~ expected) }}
    {% endif %}
  {% endfor %}
{% endmacro %}

{% macro repair_probe() %}
  {% do run_query("update " ~ probe_relation('retry_gate') ~ " set raw_value='1'") %}
{% endmacro %}

{% macro empty_probe() %}
  {% do run_query("delete from " ~ probe_relation('batch_events')) %}
{% endmacro %}

{% macro cleanup_probe() %}
  {% do assert_probe_schema() %}
  {% do adapter.drop_schema(probe_relation()) %}
{% endmacro %}
