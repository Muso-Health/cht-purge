# Contributing

Contributions are welcome: bug reports, documentation, new adapters, fixes.

## Setup

```sh
python3.12 -m venv .venv
.venv/bin/pip install -e '.[dev]'
make check        # format check, lint, strict type check, tests
```

`make format` applies the formatter and safe lint fixes.

## Rules of the code base

- **Tests first.** Write a failing test, make it pass, then clean up. Domain and
  use cases are tested with the in-memory adapters in
  `cht_purge.adapters.memory`. HTTP adapters are tested against the mocked
  CouchDB in `tests/adapters/fake_couch.py`, which encodes the documented API
  behaviour. No test may reach the network.
- **Dependencies point inwards.** The domain uses the standard library only.
  The application depends on the domain only. HTTP clients appear in adapters
  only. `tests/test_architecture.py` and the linter enforce this.
- **No deployment specifics in code.** Organisation names, hosts, databases,
  forms, dates and index names belong in configuration.
- **Strict typing.** `mypy --strict` must pass, tests included.
- **Few dependencies.** Every runtime dependency needs a reason. Currently:
  `httpx` (HTTP client with a mock transport for tests) and `PyYAML`
  (configuration).
- **Minimal comments.** Explain why, not what. Names and types should say the rest.
- **English** everywhere.

## Adding an adapter

- *Another CouchDB version:* add a package next to `adapters/couchdb3`
  implementing `DocumentStore`, `IndexMonitor` and `ClusterHealthProbe`, with
  contract tests built from that version's API, and select it in
  `cli/composition.py` from a configuration key.
- *Another candidate source* (a database, an analytical store): implement
  `CandidateSource`. Partitions must keep a stable order and content for the
  whole purge, and `fingerprint()` must change whenever the content changes.

## Changes

- Keep commits focused, with messages in the imperative mood.
- Update `docs/` and `config/example.yaml` with any behaviour or configuration
  change, and `BACKLOG.md` with anything you deliberately leave out.
- Never commit credentials, candidate lists, audit logs or data dumps;
  `.gitignore` excludes the usual locations.
