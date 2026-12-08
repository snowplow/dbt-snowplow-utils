# Redshift CI

Use this action on an Ubuntu x64 GitHub-hosted runner in a Snowplow dbt
repository allowed by the Redshift CI role. Give the job `id-token: write`
and `contents: read`, and restrict it to same-repository pull requests.

Add the step before the first dbt command that connects to Redshift, including
schema cleanup. Pin the action to a reviewed commit when calling it from
another repository.

```yaml
- name: Set up Redshift
  if: matrix.warehouse == 'redshift'
  uses: snowplow/dbt-snowplow-utils/.github/actions/setup-redshift@<commit-sha>
```

Keep the existing `REDSHIFT_TEST_*` environment variables in the calling
workflow. The profile connects to `localhost:5439` with the database credentials.
The action uses GitHub OIDC only to open the tunnel. Run dbt in the same job
so it can use the local port. GitHub cleans up the tunnel when the job ends.
