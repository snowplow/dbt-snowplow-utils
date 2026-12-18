#!/usr/bin/env bash
set -euo pipefail

# Verifies snowplow_utils.check_dbt_v2_support() across warehouse allowlists, Databricks UC/Hive/Spark
# catalogs, resolved source_catalog arguments, model-level +database overrides, and zero dbt1506 schema
# warnings on dbt v2 (Fusion) without requiring warehouse credentials or touching caller's target/.
DBT_BIN="${DBT_BIN:-dbt}"
SKIP_DEPS="${SKIP_DEPS:-false}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
INTEGRATION_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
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

  CASE_NUM=$((CASE_NUM + 1))
  local target_dir="$TMP_DIR/target_$CASE_NUM"
  local cmd=(
    "$DBT_BIN" run-operation snowplow_utils.check_dbt_v2_support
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

  if ! echo "$output" | grep -Fq "$expected_substring"; then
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

  CASE_NUM=$((CASE_NUM + 1))
  local target_dir="$TMP_DIR/target_$CASE_NUM"
  local cmd=(
    "$DBT_BIN" run-operation snowplow_utils.check_dbt_v2_support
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
  output=$("${cmd[@]}" 2>&1)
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
anchor = "    base:\n"
assert anchor in text
updated = text.replace(anchor, anchor + block + "\n", 1)
dst.write_text(updated)
PY
}

# 1. Warehouse allowlist tests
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

# 5. Verify zero dbt1506 macro schema warnings on check_dbt_v2_support
echo "=== Guard test: verify zero dbt1506 macro schema warnings ==="
PARSE_OUT=$("$DBT_BIN" parse --profiles-dir "$TMP_DIR" --target-path "$TMP_DIR/target_schema_check" --target snowflake_valid 2>&1)
if echo "$PARSE_OUT" | grep -Fq "dbt1506"; then
  echo "FAIL [dbt1506 schema check]: found macro schema validation warning:"
  echo "$PARSE_OUT"
  exit 1
fi
echo "PASS [zero dbt1506 macro schema warnings]"

# 6. Valid supported warehouse passes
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

echo "All shared snowplow_utils.check_dbt_v2_support guard checks passed."
