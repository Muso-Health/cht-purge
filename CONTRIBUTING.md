# Contributing

Contributions are welcome: bug reports, documentation, new adapters, fixes.

## Setup

```sh
python3.12 -m venv .venv
.venv/bin/pip install -e '.[dev]'
make check        # format check, lint, strict type check, tests
```

`make format` applies the formatter and safe lint fixes.

The PostgreSQL adapter tests need a disposable database and are skipped
without one. With Docker:

```sh
make pg-up        # throwaway PostgreSQL on 127.0.0.1:55432, data in memory
make test-pg      # the whole suite, PostgreSQL tests included
make pg-down
```

Any other server works: point `CHT_PURGE_TEST_DATABASE_URL` at a database the
tests may create and drop schemas in. CI always runs them.

The Cloud Storage adapter tests need an emulator and are skipped without one:

```sh
make gcs-up       # fake-gcs-server on 127.0.0.1:54443
make test-all     # every test, none skipped (with pg-up as well)
make gcs-down
```

`release.sh` and `import-bigquery.sh` are linted with `shellcheck` and tested in
`tests/deploy` against fakes of `gcloud`, `bq` and `cloud-sql-proxy`; no test
reaches Google Cloud. After changing runtime
dependencies, run `make lock` to regenerate the hash-locked
`requirements/*.txt` the container image installs, and commit them.

## Rules of the code base

- **Tests first.** Write a failing test, make it pass, then clean up. Domain and
  use cases are tested with the in-memory adapters in
  `cht_purge.adapters.memory`. HTTP adapters are tested against the mocked
  CouchDB in `tests/adapters/fake_couch.py`, which encodes the documented API
  behaviour. PostgreSQL adapters are tested against a real PostgreSQL. No test
  may reach any other network service.
- **Dependencies point inwards.** The domain uses the standard library only.
  The application depends on the domain only. HTTP clients appear in adapters
  only, and the PostgreSQL driver in `adapters/postgresql` only.
  `tests/test_architecture.py` and the linter enforce this.
- **No deployment specifics in code.** Organisation names, hosts, databases,
  forms, dates and index names belong in configuration.
- **Strict typing.** `mypy --strict` must pass, tests included.
- **Few dependencies.** Every runtime dependency needs a reason. Currently:
  `httpx` (HTTP client with a mock transport for tests), `PyYAML`
  (configuration), `tzdata` on Windows only (time zones for operating windows),
  and, as the optional `postgresql` extra, `psycopg` (PostgreSQL driver with
  `COPY` support).
- **No secret in the repository, the image or the logs.** Secrets come from the
  environment at run time; `.dockerignore` and `.gcloudignore` are allowlists.
- **Minimal comments.** Explain why, not what. Names and types should say the rest.
- **English** everywhere.

## Adding an adapter

- *Another CouchDB version:* add a package next to `adapters/couchdb3`
  implementing `DocumentStore`, `IndexMonitor` and `ClusterHealthProbe`, with
  contract tests built from that version's API, and select it in
  `cli/composition.py` from a configuration key.
- *Another candidate source* (a database, an analytical store): implement
  `CandidateSource`. It hands out pending candidates one partition at a time in
  a stable order, records outcomes so that only pending candidates ever change,
  and honours a target's prerequisite. `fingerprint()` must change whenever
  already-handed-out content changes.
- *A schema change for PostgreSQL:* add the next numbered file in
  `adapters/postgresql/migrations`. Never edit an applied migration.
- *A reporting view or dashboard panel:* reporting views are a public contract:
  add views or columns, never rename or remove them, and add the new view to the
  scale test in `tests/adapters/postgresql/test_reporting_views.py`. The
  dashboard is generated: change `tools/grafana_dashboard.py`, run
  `make grafana-dashboard`, and look at it in `make grafana-preview`. Keep every
  data source reference as `${datasource}`. `tests/deploy/test_grafana.py`
  fails when the committed JSON differs from the generator's, runs every panel
  and alert query against PostgreSQL and refuses any query outside the
  reporting views.
- *A source of candidate files:* a new `CandidateFiles` adapter (for example
  another object store), chosen by location in `cli/composition.py`.

## Changes

- Keep commits focused, with messages in the imperative mood.
- Update `docs/` and the example configurations with any behaviour or
  configuration change, and `BACKLOG.md` with anything you deliberately leave out.
- Never commit credentials, candidate lists, audit logs or data dumps;
  `.gitignore` excludes the usual locations.
