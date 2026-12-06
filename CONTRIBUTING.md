# Contributing to nodus-events

## Setup

```bash
git clone https://github.com/Masterplanner25/nodus-events.git
cd nodus-events
pip install -e ".[dev]"
```

The `dev` extra includes `fakeredis` so Redis paths can be tested without
a live Redis server.

## Running tests

```bash
pytest tests/ -q -rs
```

`tests/test_events.py` skips itself entirely when `fakeredis` isn't installed,
and pytest still exits 0. Check that the summary says `passed`, not `skipped`.
CI fails on any skip.

## Code style

- Python 3.11+
- No required external dependencies (Redis is optional)
- `AuditStore` is a protocol — custom backends satisfy it by structure
- Call `reset_event_bus()` between tests to clear the singleton

## Changing exports, config or the message

nodus-sdk imports `EventBus`, `EventBusConfig` and `get_event_bus` from the
package root. Processes on different releases share a Redis channel, so the JSON
message is a contract between them. Read [Compatibility](README.md#compatibility)
in the README before changing either, and in the PR say what existing code or
older instances will see.

## Submitting changes

`main` is protected. Every change goes through a pull request, including the
maintainer's.

1. Fork the repo, or create a branch from `main`.
2. Add tests for any new behaviour.
3. Add an entry under `## [Unreleased]` in `CHANGELOG.md`, in the same PR.
4. Open a pull request saying what changes and why.
5. CI (`.github/workflows/ci.yml`) runs two jobs:
   - **`test`**:
     - pytest on Python 3.11, 3.12 and 3.13, failing on any skip;
     - builds the wheel and sdist and checks them with `twine check`;
     - installs the wheel without extras and records an event locally.
   - **`dependents`**: nodus-sdk's nodus-events tests against your branch.

   The PR can merge only when `test` passes and the branch is up to date with
   `main`. Use "Update branch" on the PR if it falls behind. `dependents` isn't
   required, but a failure there usually means a broken export.
