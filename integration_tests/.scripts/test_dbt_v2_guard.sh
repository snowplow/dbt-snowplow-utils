#!/usr/bin/env bash
set -euo pipefail

# Verifies snowplow_utils.check_dbt_v2_support() across warehouse allowlists, Databricks UC/Hive/Spark
# catalogs, resolved source_catalog arguments, manifest_relation & on-run-start hook registration,
# legacy dispatch collision safety, ephemeral & model-level +database overrides, and zero macro schema
# warnings on dbt v2 (Fusion) and (when DBT_V1_BIN is provided) dbt Core 1.x — without requiring
# warehouse credentials or mutating caller's target/ directory.
DBT_BIN="${DBT_BIN:-dbt}"
DBT_V1_BIN="${DBT_V1_BIN:-}"
DBT_V1_TARGET="${DBT_V1_TARGET:-databricks_hive_explicit}"
SKIP_DEPS="${SKIP_DEPS:-false}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
INTEGRATION_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
REPO_ROOT="$(cd "$INTEGRATION_DIR/.." && pwd)"
cd "$INTEGRATION_DIR"

TMP_DIR=$(mktemp -d)
trap 'rm -rf "$TMP_DIR"' EXIT

cat <<'EOF' > "$TMP_DIR/profiles.yml"
integration_tests:
  target: snowflake_valid
  outputs:
    postgres_target:
      type: postgres
      host: localhost
      user: dummy_user
      pass: dummy_pass
      port: 5432
      dbname: dummy_db
      schema: dummy_schema
      threads: 1

    redshift_target:
      type: redshift
      host: localhost
      user: dummy_user
      pass: dummy_pass
      port: 5439
      dbname: dummy_db
      schema: dummy_schema
      threads: 1

    databricks_hive_default:
      type: databricks
      host: dummy.cloud.databricks.com
      http_path: /sql/1.0/warehouses/dummy
      token: dummy_token
      schema: dummy_schema
      threads: 1

    databricks_hive_explicit:
      type: databricks
      catalog: hive_metastore
      host: dummy.cloud.databricks.com
      http_path: /sql/1.0/warehouses/dummy
      token: dummy_token
      schema: dummy_schema
      threads: 1

    databricks_hive_mixed_case:
      type: databricks
      catalog: "  HIVE_METASTORE  "
      host: dummy.cloud.databricks.com
      http_path: /sql/1.0/warehouses/dummy
      token: dummy_token
      schema: dummy_schema
      threads: 1

    databricks_spark_catalog:
      type: databricks
      catalog: spark_catalog
      host: dummy.cloud.databricks.com
      http_path: /sql/1.0/warehouses/dummy
      token: dummy_token
      schema: dummy_schema
      threads: 1

    databricks_uc:
      type: databricks
      catalog: unity_dest_catalog
      host: dummy.cloud.databricks.com
      http_path: /sql/1.0/warehouses/dummy
      token: dummy_token
      schema: dummy_schema
      threads: 1

    snowflake_valid:
      type: snowflake
      account: dummy_account
      user: dummy_user
      password: dummy_password
      role: dummy_role
      database: dummy_db
      warehouse: dummy_wh
      schema: dummy_schema
      threads: 1

    bigquery_valid:
      type: bigquery
      method: oauth
      project: dummy_project
      location: US
      schema: dummy_schema
      threads: 1
EOF

if [ "$SKIP_DEPS" != "true" ]; then
  "$DBT_BIN" deps --profiles-dir "$TMP_DIR"
fi

CASE_NUM=0

assert_fails_with() {
  local label="$1"
  local target_name="$2"
  local experimental_env="$3"
  local macro_args="$4"
  local expected_substring="$5"
  local project_dir="${6:-$INTEGRATION_DIR}"
  local op_name="${7:-snowplow_utils.check_dbt_v2_support}"
  local dbt_bin="${8:-$DBT_BIN}"

  CASE_NUM=$((CASE_NUM + 1))
  local target_dir="$TMP_DIR/target_$CASE_NUM"
  local cmd=(
    "$dbt_bin" run-operation "$op_name"
    --project-dir "$project_dir"
    --profiles-dir "$TMP_DIR"
    --target-path "$target_dir"
    --target "$target_name"
  )
  if [ -n "$macro_args" ]; then
    cmd+=(--args "$macro_args")
  fi

  echo "=== Guard test (expect fail): $label ==="
  set +e
  output=$(DBT_ALLOW_EXPERIMENTAL_ADAPTERS="$experimental_env" "${cmd[@]}" 2>&1)
  status=$?
  set -e

  if [ "$status" -eq 0 ]; then
    echo "FAIL [$label]: expected guard to fail, but it exited 0"
    echo "$output"
    exit 1
  fi

  if [[ "$output" != *"$expected_substring"* ]]; then
    echo "FAIL [$label]: expected error containing: $expected_substring"
    echo "Actual output:"
    echo "$output"
    exit 1
  fi

  echo "PASS [$label]"
}

assert_passes() {
  local label="$1"
  local target_name="$2"
  local macro_args="$3"
  local project_dir="${4:-$INTEGRATION_DIR}"
  local op_name="${5:-snowplow_utils.check_dbt_v2_support}"
  local dbt_bin="${6:-$DBT_BIN}"
  local experimental_env="${7:-false}"

  CASE_NUM=$((CASE_NUM + 1))
  local target_dir="$TMP_DIR/target_$CASE_NUM"
  local cmd=(
    "$dbt_bin" run-operation "$op_name"
    --project-dir "$project_dir"
    --profiles-dir "$TMP_DIR"
    --target-path "$target_dir"
    --target "$target_name"
  )
  if [ -n "$macro_args" ]; then
    cmd+=(--args "$macro_args")
  fi

  echo "=== Guard test (expect pass): $label ==="
  set +e
  output=$(DBT_ALLOW_EXPERIMENTAL_ADAPTERS="$experimental_env" "${cmd[@]}" 2>&1)
  status=$?
  set -e

  if [ "$status" -ne 0 ]; then
    echo "FAIL [$label]: expected guard to pass, exited $status"
    echo "$output"
    exit 1
  fi

  echo "PASS [$label]"
}

make_override_project() {
  local override_dir="$1"
  local model_block="$2"

  mkdir -p "$override_dir/dbt_packages"
  for item in models macros data tests; do
    if [ -e "$INTEGRATION_DIR/$item" ]; then
      ln -s "$INTEGRATION_DIR/$item" "$override_dir/$item"
    fi
  done
  for pkg in "$INTEGRATION_DIR"/dbt_packages/*; do
    if [ -e "$pkg" ]; then
      pkg_name="$(basename "$pkg")"
      pkg_target="$(cd "$pkg" && pwd -P)"
      ln -s "$pkg_target" "$override_dir/dbt_packages/$pkg_name"
    fi
  done
  python3 - "$INTEGRATION_DIR/dbt_project.yml" "$override_dir/dbt_project.yml" "$model_block" <<'PY'
import pathlib, sys
src, dst, block = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2]), sys.argv[3]
text = src.read_text()
anchor = "    base:\n      +bind: false\n      +materialized: table\n"
assert text.count(anchor) == 1, f"Expected unique anchor in {src}, found {text.count(anchor)}"
updated = text.replace(anchor, anchor + block + "\n", 1)
assert updated != text
dst.write_text(updated)
PY
}

# Build a self-contained consumer project that registers snowplow_utils.check_dbt_v2_support
# in on-run-start with manifest_relation=ref('dummy_manifest'), defines a legacy 1-arg
# default__check_dbt_v2_support override (matching snowplow_unified 1.1.0), and includes
# both a physical manifest model and an ephemeral model.
make_consumer_project() {
  local consumer_dir="$1"
  local manifest_db_line="${2:-}"
  local ephemeral_db_line="${3:-}"

  mkdir -p "$consumer_dir/models" "$consumer_dir/macros" "$consumer_dir/dbt_packages"
  ln -s "$REPO_ROOT" "$consumer_dir/dbt_packages/snowplow_utils"

  cat <<EOF > "$consumer_dir/packages.yml"
packages:
  - local: "$REPO_ROOT"
EOF

  cat <<EOF > "$consumer_dir/dbt_project.yml"
name: 'consumer_guard_test'
version: '1.0.0'
config-version: 2
profile: 'integration_tests'
model-paths: ["models"]
macro-paths: ["macros"]
vars:
  consumer_guard_test:
    snowplow__databricks_catalog: 'unity_source_catalog'
on-run-start:
  - "{{ snowplow_utils.check_dbt_v2_support(package_name='consumer_guard_test', manifest_relation=ref('dummy_manifest'), supported_warehouses=['snowflake', 'bigquery', 'databricks', 'redshift'], source_catalog=var('snowplow__databricks_catalog', 'hive_metastore')) }}"
models:
  consumer_guard_test:
    dummy_manifest:
      +materialized: table
${manifest_db_line}
    dummy_ephemeral:
      +materialized: ephemeral
${ephemeral_db_line}
EOF

  cat <<'EOF' > "$consumer_dir/models/dummy_manifest.sql"
select 1 as id
EOF

  cat <<'EOF' > "$consumer_dir/models/dummy_ephemeral.sql"
select 1 as id
EOF

  cat <<'EOF' > "$consumer_dir/macros/guard_test_helpers.sql"
{# Legacy 1-arg dispatch macro matching snowplow_unified 1.1.0; must NOT collide with snowplow_utils.check_dbt_v2_support #}
{% macro default__check_dbt_v2_support(manifest_relation=none) %}
  {{ exceptions.raise_compiler_error("LEGACY_DISPATCH_COLLISION_BUG") }}
{% endmacro %}

{% macro run_guard_with_manifest(source_catalog='unity_source_catalog', check_source_catalog=true) %}
  {{ return(snowplow_utils.check_dbt_v2_support(
      package_name='consumer_guard_test',
      manifest_relation=ref('dummy_manifest'),
      supported_warehouses=['snowflake', 'bigquery', 'databricks', 'redshift'],
      source_catalog=source_catalog,
      check_source_catalog=check_source_catalog
  )) }}
{% endmacro %}

{% macro run_guard_with_synthetic_manifest(manifest_db=none, manifest_ident='custom_manifest') %}
  {% set rel = api.Relation.create(database=manifest_db, schema='dummy_schema', identifier=manifest_ident) %}
  {{ return(snowplow_utils.check_dbt_v2_support(
      package_name='consumer_guard_test',
      manifest_relation=rel,
      supported_warehouses=['snowflake', 'bigquery', 'databricks', 'redshift'],
      source_catalog='unity_source_catalog'
  )) }}
{% endmacro %}
EOF
}

# 1. Warehouse allowlist & input validation tests
assert_fails_with \
  "Postgres unsupported with default allowlist" \
  "postgres_target" "true" \
  '{"package_name": "snowplow_unified"}' \
  "Snowplow Error: dbt v2 (Fusion) is not currently supported by snowplow_unified on 'postgres'. Supported warehouses on dbt v2 are Snowflake, BigQuery, and Databricks (Unity Catalog only)."

assert_fails_with \
  "Redshift unsupported when omitted from allowlist" \
  "redshift_target" "false" \
  '{"package_name": "snowplow_identities", "supported_warehouses": ["snowflake", "bigquery", "databricks"]}' \
  "Snowplow Error: dbt v2 (Fusion) is not currently supported by snowplow_identities on 'redshift'"

assert_passes \
  "Redshift supported when included in allowlist" \
  "redshift_target" \
  '{"package_name": "snowplow_ecommerce", "supported_warehouses": ["snowflake", "bigquery", "databricks", "redshift"]}'

assert_fails_with \
  "Reject string passed as supported_warehouses" \
  "snowflake_valid" "false" \
  '{"package_name": "snowplow_ecommerce", "supported_warehouses": "snowflake"}' \
  "must be a list of warehouse adapter names"

assert_fails_with \
  "Reject string false passed as check_source_catalog" \
  "snowflake_valid" "false" \
  '{"package_name": "snowplow_ecommerce", "check_source_catalog": "false"}' \
  "must be a boolean"

# 2. Databricks profile & source catalog checks
assert_fails_with \
  "Databricks omitted target catalog with valid UC source" \
  "databricks_hive_default" "false" \
  '{"package_name": "snowplow_ecommerce", "source_catalog": "unity_source_catalog"}' \
  "Snowplow Error: dbt v2 (Fusion) is only supported on Databricks with Unity Catalog in snowplow_ecommerce"

assert_fails_with \
  "Databricks explicit hive_metastore target with UC source" \
  "databricks_hive_explicit" "false" \
  '{"package_name": "snowplow_ecommerce", "source_catalog": "unity_source_catalog"}' \
  "Snowplow Error: dbt v2 (Fusion) is only supported on Databricks with Unity Catalog in snowplow_ecommerce"

assert_fails_with \
  "Databricks mixed-case/whitespace HIVE_METASTORE target" \
  "databricks_hive_mixed_case" "false" \
  '{"package_name": "snowplow_ecommerce", "source_catalog": "unity_source_catalog"}' \
  "Snowplow Error: dbt v2 (Fusion) is only supported on Databricks with Unity Catalog in snowplow_ecommerce"

assert_fails_with \
  "Databricks spark_catalog target" \
  "databricks_spark_catalog" "false" \
  '{"package_name": "snowplow_ecommerce", "source_catalog": "unity_source_catalog"}' \
  "Snowplow Error: dbt v2 (Fusion) is only supported on Databricks with Unity Catalog in snowplow_ecommerce"

assert_fails_with \
  "Databricks UC target with hive_metastore source" \
  "databricks_uc" "false" \
  '{"package_name": "snowplow_ecommerce", "source_catalog": "hive_metastore"}' \
  "Snowplow Error: dbt v2 (Fusion) is only supported on Databricks with Unity Catalog in snowplow_ecommerce"

assert_fails_with \
  "Databricks UC target with spark_catalog source" \
  "databricks_uc" "false" \
  '{"package_name": "snowplow_ecommerce", "source_catalog": "spark_catalog"}' \
  "Snowplow Error: dbt v2 (Fusion) is only supported on Databricks with Unity Catalog in snowplow_ecommerce"

assert_fails_with \
  "Databricks UC target with unset/null source" \
  "databricks_uc" "false" \
  '{"package_name": "snowplow_ecommerce", "source_catalog": null}' \
  "Snowplow Error: dbt v2 (Fusion) is only supported on Databricks with Unity Catalog in snowplow_ecommerce"

assert_fails_with \
  "Databricks UC target with literal none source" \
  "databricks_uc" "false" \
  '{"package_name": "snowplow_ecommerce", "source_catalog": "none"}' \
  "Snowplow Error: dbt v2 (Fusion) is only supported on Databricks with Unity Catalog in snowplow_ecommerce"

assert_fails_with \
  "Databricks UC target with literal null source" \
  "databricks_uc" "false" \
  '{"package_name": "snowplow_ecommerce", "source_catalog": "null"}' \
  "Snowplow Error: dbt v2 (Fusion) is only supported on Databricks with Unity Catalog in snowplow_ecommerce"

# 3. Alternative source_catalog_var naming (e.g. snowplow_agent_analytics using snowplow__database)
assert_fails_with \
  "Custom source_catalog_var name surfaced in error message" \
  "databricks_uc" "false" \
  '{"package_name": "snowplow_agent_analytics", "source_catalog": "hive_metastore", "source_catalog_var": "snowplow__database"}' \
  "var('snowplow__database')='hive_metastore'"

assert_passes \
  "Databricks UC target with check_source_catalog=false" \
  "databricks_uc" \
  '{"package_name": "snowplow_ecommerce", "check_source_catalog": false}'

# 4. Model-level +database override detection
make_override_project "$TMP_DIR/override_hive_model" \
"      +database: hive_metastore"

assert_fails_with \
  "Databricks UC profile + UC source with +database: hive_metastore on package model" \
  "databricks_uc" "false" \
  '{"package_name": "snowplow_utils_integration_tests", "source_catalog": "unity_source_catalog"}' \
  "snowplow_incremental_manifest_actual (hive_metastore)" \
  "$TMP_DIR/override_hive_model"

make_override_project "$TMP_DIR/override_spark_model" \
"      +database: spark_catalog"

assert_fails_with \
  "Databricks UC profile + UC source with +database: spark_catalog on package model" \
  "databricks_uc" "false" \
  '{"package_name": "snowplow_utils_integration_tests", "source_catalog": "unity_source_catalog"}' \
  "snowplow_incremental_manifest_actual (spark_catalog)" \
  "$TMP_DIR/override_spark_model"

# 5. Consumer hook registration, ref() manifest_relation, legacy dispatch collision, & ephemeral handling
make_consumer_project "$TMP_DIR/consumer_valid" "" "      +database: hive_metastore"

echo "=== Guard test: consumer on-run-start parse on unsupported target is parse-safe and records ref() ==="
CONSUMER_PARSE_TARGET="$TMP_DIR/target_consumer_parse"
set +e
CONSUMER_PARSE_OUT=$(DBT_ALLOW_EXPERIMENTAL_ADAPTERS=true "$DBT_BIN" parse --project-dir "$TMP_DIR/consumer_valid" --profiles-dir "$TMP_DIR" --target-path "$CONSUMER_PARSE_TARGET" --target postgres_target 2>&1)
CONSUMER_PARSE_STATUS=$?
set -e
if [ "$CONSUMER_PARSE_STATUS" -ne 0 ]; then
  echo "FAIL [consumer parse on unsupported target]: dbt parse exited $CONSUMER_PARSE_STATUS"
  echo "$CONSUMER_PARSE_OUT"
  exit 1
fi
python3 - "$CONSUMER_PARSE_TARGET/manifest.json" <<'PY'
import json, pathlib, sys
manifest = json.loads(pathlib.Path(sys.argv[1]).read_text())
ops = [
    node for key, node in manifest.get("nodes", {}).items()
    if key.startswith("operation.consumer_guard_test.consumer_guard_test-on-run-start-")
]
assert len(ops) == 1, f"Expected 1 on-run-start op, got {len(ops)}"
deps = ops[0].get("depends_on", {}).get("nodes", [])
assert "model.consumer_guard_test.dummy_manifest" in deps, f"Expected ref('dummy_manifest') dependency, got {deps}"
print("PASS [consumer on-run-start hook registered with ref('dummy_manifest') dependency]")
PY

assert_passes \
  "Consumer with legacy default__check_dbt_v2_support & ephemeral hive_metastore passes with UC manifest ref()" \
  "databricks_uc" \
  '{"source_catalog": "unity_source_catalog"}' \
  "$TMP_DIR/consumer_valid" \
  "run_guard_with_manifest"

assert_fails_with \
  "Consumer rejects synthetic manifest_relation with unset database" \
  "databricks_uc" "false" \
  '{"manifest_db": null, "manifest_ident": "custom_manifest"}' \
  "custom_manifest (unset)" \
  "$TMP_DIR/consumer_valid" \
  "run_guard_with_synthetic_manifest"

assert_fails_with \
  "Consumer rejects synthetic manifest_relation with quoted hive_metastore" \
  "databricks_uc" "false" \
  '{"manifest_db": "`HIVE_METASTORE`", "manifest_ident": "custom_manifest"}' \
  "custom_manifest (hive_metastore)" \
  "$TMP_DIR/consumer_valid" \
  "run_guard_with_synthetic_manifest"

make_consumer_project "$TMP_DIR/consumer_hive_manifest" "      +database: hive_metastore" ""

assert_fails_with \
  "Consumer rejects manifest_relation ref() routed to hive_metastore" \
  "databricks_uc" "false" \
  '{"source_catalog": "unity_source_catalog"}' \
  "dummy_manifest (hive_metastore)" \
  "$TMP_DIR/consumer_hive_manifest" \
  "run_guard_with_manifest"

# 6. Verify zero dbt1506 macro schema warnings on Fusion
echo "=== Guard test: verify zero dbt1506 macro schema warnings ==="
set +e
PARSE_OUT=$("$DBT_BIN" parse --profiles-dir "$TMP_DIR" --target-path "$TMP_DIR/target_schema_check" --target snowflake_valid 2>&1)
PARSE_STATUS=$?
set -e
if [ "$PARSE_STATUS" -ne 0 ]; then
  echo "FAIL [dbt1506 schema check]: dbt parse exited $PARSE_STATUS"
  echo "$PARSE_OUT"
  exit 1
fi
if [[ "$PARSE_OUT" == *"dbt1506"* ]]; then
  echo "FAIL [dbt1506 schema check]: found macro schema validation warning:"
  echo "$PARSE_OUT"
  exit 1
fi
echo "PASS [zero dbt1506 macro schema warnings]"

# 7. Valid supported warehouse passes
assert_passes \
  "Databricks UC target with distinct UC source" \
  "databricks_uc" \
  '{"package_name": "snowplow_ecommerce", "source_catalog": "unity_source_catalog"}'

assert_passes \
  "Databricks UC target with identical UC source" \
  "databricks_uc" \
  '{"package_name": "snowplow_ecommerce", "source_catalog": "unity_dest_catalog"}'

assert_passes \
  "Snowflake supported on dbt v2" \
  "snowflake_valid" \
  '{"package_name": "snowplow_ecommerce"}'

assert_passes \
  "BigQuery supported on dbt v2" \
  "bigquery_valid" \
  '{"package_name": "snowplow_ecommerce"}'

# 8. Optional dbt Core 1.x validation (no-op + zero macro schema warnings + zero dispatch collision)
if [ -n "$DBT_V1_BIN" ]; then
  echo "=== Guard test: dbt Core 1.x zero macro schema warnings ($DBT_V1_TARGET) ==="
  set +e
  V1_PARSE_OUT=$("$DBT_V1_BIN" parse --project-dir "$TMP_DIR/consumer_valid" --profiles-dir "$TMP_DIR" --target-path "$TMP_DIR/target_v1_parse" --target "$DBT_V1_TARGET" 2>&1)
  V1_PARSE_STATUS=$?
  set -e
  if [ "$V1_PARSE_STATUS" -ne 0 ]; then
    echo "FAIL [dbt Core 1.x parse]: exited $V1_PARSE_STATUS"
    echo "$V1_PARSE_OUT"
    exit 1
  fi
  if [[ "$V1_PARSE_OUT" == *"not a valid type"* ]] || [[ "$V1_PARSE_OUT" == *"Invalid value for"* ]] || [[ "$V1_PARSE_OUT" == *"[WARNING]"* ]]; then
    echo "FAIL [dbt Core 1.x parse]: unexpected schema warning found:"
    echo "$V1_PARSE_OUT"
    exit 1
  fi
  echo "PASS [dbt Core 1.x zero macro schema warnings]"

  assert_passes \
    "dbt Core 1.x is a no-op on $DBT_V1_TARGET even with legacy default__check_dbt_v2_support present" \
    "$DBT_V1_TARGET" \
    '{"source_catalog": "hive_metastore"}' \
    "$TMP_DIR/consumer_valid" \
    "run_guard_with_manifest" \
    "$DBT_V1_BIN"
fi

echo "All shared snowplow_utils.check_dbt_v2_support guard checks passed."
