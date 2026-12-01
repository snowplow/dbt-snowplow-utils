#!/usr/bin/env bash
set -euo pipefail

admin() {
  dbt run-operation "$@" --target snowflake --target-path target_admin
}

dbt deps --target snowflake
admin setup_probe
if dbt run --target snowflake; then
  echo "Expected retry_model to fail on its invalid input" >&2
  exit 1
fi
jq -e '[.results[] | select(.unique_id | startswith("model.manifest_probe.")) | {key: (.unique_id | split(".")[-1]), value: .status}] | from_entries == {"completed":"success", "with_warning":"warn", "retry_model":"error", "dependent":"skipped"}' target/run_results.json
admin verify_probe
admin repair_probe
dbt retry --target snowflake
admin verify_probe --args '{recovered: true}'
admin empty_probe
dbt run --target snowflake
admin verify_probe --args '{recovered: true}'
