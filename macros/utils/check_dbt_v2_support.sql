{#
Copyright (c) 2026-present Snowplow Analytics Ltd. All rights reserved.
This program is licensed to you under the Snowplow Personal and Academic License Version 1.0,
and you may not use this file except in compliance with the Snowplow Personal and Academic License Version 1.0.
You may obtain a copy of the Snowplow Personal and Academic License Version 1.0 at https://docs.snowplow.io/personal-and-academic-license-1.0/
#}

{% macro check_dbt_v2_support(
    package_name='snowplow_utils',
    manifest_relation=none,
    supported_warehouses=['snowflake', 'bigquery', 'databricks'],
    source_catalog=none,
    source_catalog_var='snowplow__databricks_catalog',
    check_source_catalog=true
) %}
  {{ return(adapter.dispatch('check_dbt_v2_support', 'snowplow_utils')(
      package_name,
      manifest_relation,
      supported_warehouses,
      source_catalog,
      source_catalog_var,
      check_source_catalog
  )) }}
{% endmacro %}

{% macro default__check_dbt_v2_support(
    package_name='snowplow_utils',
    manifest_relation=none,
    supported_warehouses=['snowflake', 'bigquery', 'databricks'],
    source_catalog=none,
    source_catalog_var='snowplow__databricks_catalog',
    check_source_catalog=true
) %}

  {% set dbt_major_version = dbt_version.split('.')[0] | int %}

  {% if dbt_major_version < 2 %}
    {{ return('') }}
  {% endif %}

  {% set normalized_warehouses = [] %}
  {% set warehouse_labels = [] %}
  {% set label_map = {
    'snowflake': 'Snowflake',
    'bigquery': 'BigQuery',
    'databricks': 'Databricks (Unity Catalog only)',
    'redshift': 'Redshift',
    'postgres': 'PostgreSQL',
    'spark': 'Spark'
  } %}

  {% for wh in supported_warehouses %}
    {% set wh_clean = wh | string | trim | lower %}
    {% if wh_clean != '' and wh_clean not in normalized_warehouses %}
      {% do normalized_warehouses.append(wh_clean) %}
      {% do warehouse_labels.append(label_map.get(wh_clean, wh_clean)) %}
    {% endif %}
  {% endfor %}

  {% if warehouse_labels | length == 0 %}
    {% set formatted_warehouses = 'none' %}
  {% elif warehouse_labels | length == 1 %}
    {% set formatted_warehouses = warehouse_labels[0] %}
  {% elif warehouse_labels | length == 2 %}
    {% set formatted_warehouses = warehouse_labels[0] ~ ' and ' ~ warehouse_labels[1] %}
  {% else %}
    {% set formatted_warehouses = (warehouse_labels[:-1] | join(', ')) ~ ', and ' ~ warehouse_labels[-1] %}
  {% endif %}

  {% set target_type = (target.type if target.type is defined and target.type is not none else '') | string | trim | lower %}

  {% if target_type not in normalized_warehouses %}
    {{ exceptions.raise_compiler_error(
      "Snowplow Error: dbt v2 (Fusion) is not currently supported by " ~ package_name ~ " on '"
      ~ (target_type if target_type else 'unknown')
      ~ "'. Supported warehouses on dbt v2 are " ~ formatted_warehouses ~ ". "
      ~ "Please run " ~ package_name ~ " on dbt Core 1.x for '"
      ~ (target_type if target_type else 'unknown')
      ~ "'."
    ) }}
  {% endif %}

  {% if target_type == 'databricks' %}
    {% if target.catalog is defined and target.catalog is not none and (target.catalog | string | trim) != '' %}
      {% set raw_target_catalog = target.catalog %}
    {% elif target.database is defined and target.database is not none %}
      {% set raw_target_catalog = target.database %}
    {% else %}
      {% set raw_target_catalog = '' %}
    {% endif %}

    {% set target_catalog = raw_target_catalog | string | trim | replace('`', '') | replace('"', '') | trim | lower %}
    {% set unsupported_catalogs = ['', 'none', 'hive_metastore', 'spark_catalog'] %}
    {% set source_var_name = (source_catalog_var if source_catalog_var is defined and source_catalog_var is not none else '') | string | trim %}

    {% if check_source_catalog %}
      {% set cleaned_source_catalog = (source_catalog if source_catalog is defined and source_catalog is not none else '') | string | trim | replace('`', '') | replace('"', '') | trim | lower %}
      {% set display_source_var = source_var_name if source_var_name != '' else 'snowplow__databricks_catalog' %}

      {% if target_catalog in unsupported_catalogs or cleaned_source_catalog in unsupported_catalogs %}
        {{ exceptions.raise_compiler_error(
          "Snowplow Error: dbt v2 (Fusion) is only supported on Databricks with Unity Catalog in " ~ package_name ~ " "
          ~ "(legacy hive_metastore and spark_catalog are not supported on dbt v2 due to incremental manifest lookup limitations). "
          ~ "Detected target catalog '" ~ (target_catalog if target_catalog else 'unset')
          ~ "' and var('" ~ display_source_var ~ "')='" ~ (cleaned_source_catalog if cleaned_source_catalog else 'unset') ~ "'. "
          ~ "To use dbt v2 on Databricks, migrate to Unity Catalog and set both `catalog` in your Databricks profile and `" ~ display_source_var ~ "` in dbt_project.yml to your Unity Catalog name. "
          ~ "If you are using legacy hive_metastore or spark_catalog, please continue running " ~ package_name ~ " on dbt Core 1.x."
        ) }}
      {% endif %}
    {% elif target_catalog in unsupported_catalogs %}
      {{ exceptions.raise_compiler_error(
        "Snowplow Error: dbt v2 (Fusion) is only supported on Databricks with Unity Catalog in " ~ package_name ~ " "
        ~ "(legacy hive_metastore and spark_catalog are not supported on dbt v2 due to incremental manifest lookup limitations). "
        ~ "Detected target catalog '" ~ (target_catalog if target_catalog else 'unset') ~ "'. "
        ~ "To use dbt v2 on Databricks, migrate to Unity Catalog and set `catalog` in your Databricks profile to your Unity Catalog name. "
        ~ "If you are using legacy hive_metastore or spark_catalog, please continue running " ~ package_name ~ " on dbt Core 1.x."
      ) }}
    {% endif %}

    {# Validate the resolved destination catalog of the incremental manifest and all enabled models
       belonging to package_name, catching model-level +database overrides or custom generate_database_name
       macros routing relations to legacy catalogs. #}
    {% set invalid_model_catalogs = [] %}

    {% if manifest_relation is not none %}
      {% set raw_manifest_catalog = manifest_relation.database if manifest_relation.database is defined and manifest_relation.database is not none else '' %}
      {% set manifest_catalog = raw_manifest_catalog | string | trim | replace('`', '') | replace('"', '') | trim | lower %}
      {% if manifest_catalog in unsupported_catalogs %}
        {% set manifest_label = manifest_relation.identifier if manifest_relation.identifier is defined and manifest_relation.identifier is not none and (manifest_relation.identifier | string | trim) != '' else 'incremental_manifest' %}
        {% do invalid_model_catalogs.append(manifest_label ~ ' (' ~ (manifest_catalog if manifest_catalog else 'unset') ~ ')') %}
      {% endif %}
    {% endif %}

    {% if execute and graph is defined and graph.nodes is defined %}
      {% for node in graph.nodes.values() | selectattr("resource_type", "equalto", "model") %}
        {% if node.package_name == package_name and node.config.enabled %}
          {% set raw_node_catalog = node.database if node.database is defined and node.database is not none else '' %}
          {% set node_catalog = raw_node_catalog | string | trim | replace('`', '') | replace('"', '') | trim | lower %}
          {% if node_catalog in unsupported_catalogs %}
            {% set entry = node.name ~ ' (' ~ (node_catalog if node_catalog else 'unset') ~ ')' %}
            {% if entry not in invalid_model_catalogs %}
              {% do invalid_model_catalogs.append(entry) %}
            {% endif %}
          {% endif %}
        {% endif %}
      {% endfor %}
    {% endif %}

    {% if invalid_model_catalogs | length > 0 %}
      {{ exceptions.raise_compiler_error(
        "Snowplow Error: dbt v2 (Fusion) is only supported on Databricks with Unity Catalog in " ~ package_name ~ " "
        ~ "(legacy hive_metastore and spark_catalog are not supported on dbt v2 due to incremental manifest lookup limitations). "
        ~ "One or more enabled " ~ package_name ~ " models resolve to an unsupported catalog: "
        ~ (invalid_model_catalogs | sort | join(', ')) ~ ". "
        ~ "Update any model-level `+database` overrides or custom `generate_database_name` logic to resolve to a Unity Catalog name, "
        ~ "or continue running " ~ package_name ~ " on dbt Core 1.x."
      ) }}
    {% endif %}
  {% endif %}

{% endmacro %}
