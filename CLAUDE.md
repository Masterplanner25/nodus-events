# nodus-events — Claude instructions

## What this is, and where it sits

A distributed event bus: `EventBus` records events locally (an `AuditStore`) and, with
the `[redis]` extra, broadcasts them over Redis pub/sub with source-instance dedup and a
pre-rehydration buffer. `get_event_bus()` is a process-level singleton and
`publish_event()` a one-line wrapper. No required dependencies. Published to **PyPI** as
`nodus-events` (module `nodus_events`).

- It does **not** depend on `nodus-lang` and is **not** a registered dependent (not in
  `tools/nodus_lang_dependents.json` in the language repo, `C:\dev\Coding Language`).
- **nodus-sdk depends on it** (`[workflow]` and `[redis]` extras):
  - `C:\dev\nodus-sdk\nodus_sdk\runtime.py` does `_require("nodus_events",
    "EventBusConfig")` and `_require("nodus_events", "get_event_bus")`, then calls
    `get_event_bus(config)`.
  - `nodus_sdk/bridges/redis.py` does `from nodus_events import EventBus, EventBusConfig`,
    then `EventBusConfig(redis_url=..., channel=...)` and `EventBus(config)`.

  So **`EventBus`, `EventBusConfig` and `get_event_bus` must stay exported from the
  package root**, `EventBusConfig` must keep its `redis_url` and `channel` fields, and
  `EventBus`/`get_event_bus` must keep taking the config as the first positional
  argument. Renaming or removing one breaks nodus-sdk. nodus-sdk through 0.1.3 imported
  `get_event_bus` from `nodus_events.bus`, which never exported it, and a swallowed
  `ImportError` hid that (nodus-sdk#9); the name lives in `nodus_events/__init__.py`.
- `C:\dev\claw` declares `nodus-events>=0.1.0`.
- **Not to be confused with two things in the language repo**: the scaffold
  `packages/nodus-events/`, now `nodus-events-spec` / module `nodus_events_spec` (renamed
  under Masterplanner25/Nodus #1154 so it no longer shadows this package), and
  `docs/ecosystem/NODUS_EVENTS.md`, which describes the scaffold, not this API. This repo
  is the authority.

## Running and testing

```powershell
cd C:\dev\nodus-events
& "C:/dev/Coding Language/.venv/Scripts/python.exe" -m pytest -q
```

No live Redis is needed: the Redis paths use `fakeredis` (in the `[dev]` extra).
**`tests/test_events.py` calls `pytest.importorskip("fakeredis")` at module level**, so
in a venv without it the whole file is skipped and pytest still exits 0. Read the summary
line: it must say `passed`, not `skipped`. The language repo's `.venv` has `fakeredis`
and this package editable.

**There is no CI in this repo.** A local run is the only check. `ruff check .` is not
clean today and there is no ruff config here, so it is not a gate.

## Gotchas

- **`get_event_bus(config)` ignores `config` after the first call** in a process; it
  returns the cached bus. Tests that need a different config call `reset_event_bus()`.
- **`EventBusConfig` reads the environment by default**: `REDIS_URL` (falling back to
  `redis://localhost:6379/0`), `NODUS_EVENT_BUS_CHANNEL`, `NODUS_EVENT_BUS_ENABLED`. The
  0.1.0 CHANGELOG entry describes `redis_url` as defaulting to local-only and names a
  `reconnect_delay_secs` field; the dataclass in `nodus_events/config.py` has
  `reconnect_base_delay` and `reconnect_max_delay`. Trust the code.

## Version: one place

`pyproject.toml` (`version =`). No `__version__`, no test pins it. The status lines in
`README.md` and `llms.txt` name it as prose (`llms.txt` still says "not yet published";
it is on PyPI).

## Release

1. `CHANGELOG.md` `[Unreleased]` → `[X.Y.Z] — date`; bump `pyproject.toml` and the status
   lines.
2. Run the suite and confirm it passed rather than skipped. PR to `main` and merge it
   (`main` requires a PR).
3. Clear `dist/` (it holds older builds), then from a clean tree `python -m build` →
   `python -m twine check dist/*`.
4. `python -m twine upload dist/nodus_events-X.Y.Z*` (account-scoped token in
   `~/.pypirc`). **Never write a token into any file in any repo.**
5. Tag `vX.Y.Z` and create the GitHub release **only after** the upload succeeds (none
   exist yet; 0.1.0 was PyPI-only).
6. `pip install nodus-events==X.Y.Z` in a fresh venv to confirm. PyPI's JSON API and
   simple index lag for minutes after an upload; that is not a failed upload.
7. If a root export or `EventBusConfig` field changed, run `C:\dev\nodus-sdk`'s suite
   against it.

## Repo mechanics

- Default branch `main`. Branch, PR, the user merges. Commit with the
  `Co-Authored-By: Claude <model you are running> <noreply@anthropic.com>` trailer.
- A commit or PR body with `fix`/`close`/`resolve` before `#N` closes issue N on merge,
  even after "not". Only use them for issues the change resolves.
- `CHANGELOG.md` entries go in `[Unreleased]` in the same PR as the change.
- `Session Handoff Summary.md` at the root is gitignored: local notes on where work
  stopped, never committed.
- Write files containing backslashes with the editor tools, not shell heredocs.
