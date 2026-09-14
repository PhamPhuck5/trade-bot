# Task 3 report

Implemented bounded checksum-verified archive downloads and safe streaming aggregate-trade ZIP parsing.

Verification:

- Focused archive tests: 7 passed
- Full test suite: 252 passed, 44 skipped
- `ruff check src tests`: passed
- `mypy src`: passed
- `ruff format --check` on Task 3 files: passed after formatting

The downloader enforces a 2 GiB cap, dynamic scratch floor, checksum-first retrieval, `.part` cleanup, and serialized downloads. The parser validates ZIP member safety, expected names, period bounds, and deterministic timestamp units while reusing Phase 5 normalization.

Follow-up compatibility fix: aligned the downloader and verified-file public interfaces exactly with the plan (`fetch_checksum`, `fetch`, `discard`, `actual_sha256`, and `byte_count`), and made the parser consume `VerifiedArchive` directly. Regression tests observed five failures against the original implementation before the fix.

Stable-error follow-up: canonical `SourceContractError` values now propagate unchanged while non-contract parsing failures remain normalized to `archive_row_invalid`; malformed-decimal and out-of-period regressions cover both paths.
