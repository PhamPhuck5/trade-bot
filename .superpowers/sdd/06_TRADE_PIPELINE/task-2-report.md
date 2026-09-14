# Phase 06 Task 2 Report

## Status

Implemented the Binance public aggregate-trade archive catalog and adaptive archive planner.

## TDD Evidence

- Initial RED: `uv run pytest tests/unit/test_archive_planner.py -q` failed during collection
  with `ModuleNotFoundError: historian.exchanges.binance.archive`.
- Catalog missing-state RED: the focused suite failed because a terminal daily 404 returned
  `None`; the catalog now raises stable `archive_missing` while terminal monthly absence returns
  `None` for daily fallback.
- GREEN: `uv run pytest tests/unit/test_archive_planner.py -q` passed 18 tests.

## Verification

- `uv run pytest tests/unit/test_archive_planner.py -q` — 18 passed.
- `uv run pytest -q` — 240 passed, 44 skipped.
- `uv run ruff format --check src tests` — reports four pre-existing Task 1 integration test
  files that Ruff would reformat; all Task 2 files pass the focused format check.
- `uv run ruff format --check src/historian/exchanges/binance/archive tests/unit/test_archive_planner.py`
  — passed.
- `uv run ruff check src tests` — passed.
- `uv run mypy src` — no issues in 46 source files.

## Files

- `historian/src/historian/exchanges/binance/archive/__init__.py`
- `historian/src/historian/exchanges/binance/archive/catalog.py`
- `historian/src/historian/exchanges/binance/archive/planner.py`
- `historian/tests/unit/test_archive_planner.py`
- `.superpowers/sdd/06_TRADE_PIPELINE/task-2-report.md`

## Assumptions and Behavior

- Catalog I/O is injected through `httpx.AsyncClient`; probes use streamed responses and always
  close response bodies.
- A terminal monthly 404 returns `None` so the planner can select daily archives. A terminal daily
  404 raises `SourceUnavailable("archive_missing")`; a 404 still inside the configured grace raises
  `SourceUnavailable("archive_not_yet_published")`.
- Rolling finalization and checksum repair use closed daily archives only. Cold bootstrap considers
  monthly archives only when the request includes the complete closed calendar month and the known
  size is within the configured limit.
- Retention desirability is based on whether the last intersecting aligned bucket remains inside
  the duration's retention horizon. `P1D` is absent when expired and is not added as a merge-only
  duration.

## Remaining Concern

The locked `ArchivePlanRequest`, `ArchiveObject`, and `ArchivePlanner(catalog)` interfaces expose
neither fetched checksum values nor archive-ledger/output state. Therefore checksum equality,
retention-expansion rebuilds, and completed-daily-versus-later-monthly decisions cannot be made by
this planner without inventing an incompatible state interface or moving checksum retrieval out of
the later downloader/worker task. Those decisions remain for the Task 4 worker/repository seam,
where both the verified checksum and persisted namespace state are available.
