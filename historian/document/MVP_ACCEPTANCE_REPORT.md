# Historian MVP Acceptance Report

Date: 2026-09-29 UTC
Branch: `feature/historian-phase-10-operations-soak`
Phase 10 verification head: post-review remediation on this branch
Source of truth: `Taget.md`, section 9, “MVP acceptance”

## Verdict

All nine MVP acceptance requirements are covered by owning-phase tests and the eight
deterministic Phase 10 Compose scenarios. Every evidence command below completed with
exit code 0. Final reviewer findings were reproduced, fixed at their owning boundaries,
and covered by the final full regression and Compose gates below.

## Verification environment

- Python: lock-resolved Python 3.13 virtualenv; local executable path redacted.
- Worktree: isolated Phase 10 Git worktree; local path redacted.
- Database: Docker container `historian-timescaledb-1`, database
  `historian_test_phase10`; `docker inspect` reported `healthy` before owner gates.
- Common test environment: `PYTHONPATH=<worktree>\historian\src` and a redacted
  `TEST_DATABASE_URL` targeting the isolated `historian_test_phase10` database.
- Commands C0–C5 ran from `<worktree>\historian` with `python -m pytest
  -p no:cacheprovider ... -q`. Commands using `tmp_path` also used a dedicated
  `--basetemp <worktree>\.pytest-task7-*-admin`.
- C6 ran through Docker CLI from the worktree with
  `PYTHONPATH=<worktree>\historian\src;<worktree>\historian`.

## Actual command evidence

| ID | Exact pytest selection | Exit | Actual result | UTC evidence time |
|---|---|---:|---|---|
| C0 | `tests/unit/test_health_policy.py tests/unit/test_readiness.py tests/unit/test_supervisor.py tests/unit/test_logging.py tests/integration/test_health_routes.py tests/integration/test_runtime_gates.py tests/integration/test_startup_lifecycle.py tests/integration/test_migrations.py` | 0 | 64 passed in 10.38s | 2026-09-29T10:09:49Z |
| C1 | `tests/unit/test_metadata_normalization.py tests/unit/test_gap_state.py tests/integration/test_ingestion_foundation.py` | 0 | 63 passed in 16.46s | 2026-09-29T10:02Z |
| C2 | `tests/unit/test_archive_planner.py tests/unit/exchanges/binance/archive/test_archive_download.py tests/unit/exchanges/binance/archive/test_archive_parser.py tests/unit/test_statistics_math.py tests/unit/test_statistics_retention.py tests/integration/test_trade_pipeline.py tests/integration/test_retention_gate.py tests/integration/test_statistics_eol.py` | 0 | 92 passed in 38.37s | 2026-09-29T10:05:42Z |
| C3 | `tests/unit/test_archive_selection.py tests/unit/test_kline_archive_parser.py tests/unit/test_series_precedence.py tests/unit/test_statistics_coverage.py tests/unit/test_candle_statistics.py tests/unit/test_sparse_statistics.py tests/integration/test_candle_pipeline.py tests/integration/test_funding_oi_pipeline.py tests/integration/test_market_statistics.py` | 0 | 192 passed in 30.91s | 2026-09-29T10:06:17Z |
| C4 | `tests/unit/test_cursor.py tests/unit/test_query_coverage.py tests/unit/test_public_serialization.py tests/unit/test_settings.py tests/integration/test_query_repositories.py tests/integration/test_query_plans.py tests/integration/test_query_interfaces.py tests/integration/test_transport_parity.py tests/integration/test_mcp_mount.py tests/integration/test_mcp_auth_readiness.py tests/integration/test_mcp_protocol.py` | 0 | 262 passed in 33.44s | 2026-09-29T10:07:18Z |
| C5 | `tests/unit/test_export_domain.py tests/unit/test_export_schemas.py tests/unit/test_export_writer.py tests/unit/test_export_manifest.py tests/integration/test_export_repository.py tests/integration/test_export_snapshot.py tests/integration/test_exports.py tests/integration/test_export_interfaces.py tests/integration/test_transport_parity.py tests/integration/test_mcp_protocol.py` | 0 | 85 passed in 27.02s | 2026-09-29T10:08:09Z |
| C6 | `-m e2e tests/e2e/test_compose_mvp.py` | 0 | 8 passed in 488.35s | 2026-09-29T12:38Z |

The first two C2 attempts were not acceptance evidence: pytest could not read its own
user-specific temporary directory under the restricted Windows sandbox (`WinError 5`).
The unchanged selection was rerun outside that sandbox with an explicit `--basetemp`;
the final C2 row is that clean run.

## Requirement traceability matrix

| ID | Exact target statement | Owning phase | Named tests | Command |
|---|---|---|---|---|
| MVP-01 | Compose/auth/MCP/lifecycle smoke pass. | 03, 04, 10 | `test_fresh_database_auto_migrates_and_live_precedes_ready`; `test_authenticated_rest_and_mcp_query_parity`; `test_sigterm_shutdown_leaves_zero_pending_tasks`; `test_mcp_authentication_precedes_readiness_and_protocol` | C0, C4, C6 |
| MVP-02 | Metadata observation không giả validity interval. | 05 | `test_metadata_first_insert_and_unchanged_replay_are_idempotent`; `test_identity_drift_is_rejected_without_rewriting_as_known_history`; `test_as_known_at_uses_latest_observation_not_after_cutoff` | C1 |
| MVP-03 | Rolling-daily/cold-adaptive archive, dynamic scratch floor, checksum/timestamp/retry/cleanup đúng; raw aggTrade archive chỉ phục vụ statistics ingestion, không đi qua training-export subsystem. | 06, 09 | `test_rolling_finalization_uses_only_closed_utc_days`; `test_complete_cold_month_uses_monthly_at_or_below_size_limit`; `test_scratch_budget_uses_dynamic_floor_and_hard_cap`; `test_fetch_rejects_mismatch_and_removes_part`; `test_parser_uses_microseconds_for_new_spot_archives`; `test_archive_retry_is_sanitized_due_and_stale_claims_recover`; `test_archive_worker_writes_only_retained_verified_statistics`; `test_empty_and_raw_trade_selections_are_rejected` | C2, C5 |
| MVP-04 | Bootstrap 2020 không đưa raw trades hoặc expired fine statistics vào DB; live/recent repair không duplicate và archive replacement không double-count. | 06, 10 | `test_eol_children_rebuild_from_aligned_archive_without_raw`; `test_archive_worker_writes_only_retained_verified_statistics`; `test_recent_contiguous_batch_does_not_invent_gap`; `test_provisional_never_replaces_verified_archive_or_old_minutes`; `test_archive_statistics_reconciliation_and_replay_idempotency`; `test_restart_reconciles_checkpoint_without_duplicates` | C2, C6 |
| MVP-05 | Statistics math/alignment/coverage đúng, gồm Monday UTC và calendar month/year. | 06, 07 | `test_bucket_alignment`; `test_child_buckets_exactly_cover_parent`; `test_candle_namespace_replaces_exactly_and_folds_full_duration_hierarchy`; `test_archive_parent_crossing_sources_is_not_published_until_complete` | C2, C3 |
| MVP-06 | Funding/OI option-C sparse semantics đúng. | 07 | `test_build_funding_namespace_preserves_carry_and_field_availability`; `test_open_interest_full_slot_recompute_replaces_winner_without_future_leak`; `test_coordinator_marks_provider_unavailable_old_oi_history_terminal`; `test_sparse_pipelines_commit_raw_dirty_and_checkpoint_atomically` | C3 |
| MVP-07 | Raw retention blocked khi coverage/gap unsafe; statistics EOL mặc định off, blocked khi row/required parent chưa final, và atomic `eol_through` không giả ingestion gap. | 06, 07 | `test_retention_requires_archive_final_minutes_and_resolved_gaps`; `test_retention_failure_after_chunk_drop_rolls_back_rows_and_floor`; `test_eol_stops_at_missing_bucket_and_advances_atomically`; `test_eol_requires_final_parent_and_rechecks_archive_repair`; `test_default_eol_worker_deletes_nothing`; `test_raw_worker_reports_blockers_without_advancing_state` | C2 |
| MVP-08 | REST/MCP parity; export durable/atomic; restart reconcile đúng. | 08, 09, 10 | `test_rest_and_official_mcp_exact_unaligned_bounds_membership_and_empty_pages`; `test_publication_atomically_moves_staging_and_recovers`; `test_restart_recovers_renamed_directory_with_original_snapshot`; `test_worker_recovers_and_reclaims_an_abandoned_job`; `test_authenticated_rest_and_mcp_query_parity`; `test_db_backed_mixed_export_manifest_artifacts_and_sha256`; `test_restart_reconciles_checkpoint_without_duplicates` | C4, C5, C6 |
| MVP-09 | Required provider failure/staleness làm ready 503 nhưng live 200; optional provider failure chỉ degraded. DB/schema/migration failure chặn hoặc hạ readiness. | 03, 05, 10 | `test_runtime_gate_matrix`; `test_checksum_failure_is_fatal_before_provider_io`; `test_failed_migration_transaction_does_not_record_history`; `test_required_source_failure_is_retryable_and_closes_both_markets`; `test_optional_source_failure_remains_failed_after_consumer_progress`; `test_required_provider_stale_revokes_and_recovers_readiness` | C0, C1, C6 |

## Failure ownership (no duplicate controller tests)

| Failure class | Owner and named evidence | Command |
|---|---|---|
| DB loss during transaction/checkpoint | Phase 05: `test_batch_and_checkpoint_roll_back_together`, `test_checkpoint_write_failure_rolls_back_already_written_rows`; Phase 06: `test_recent_conflict_records_gap_and_rollback_keeps_raw_checkpoint` | C1, C2 |
| Archive checksum missing/corrupt | Phase 06: `test_public_checksum_then_fetch_contract`, `test_fetch_rejects_mismatch_and_removes_part`, `test_changed_checksum_schedules_checksum_repair_for_all_desired_outputs` | C2 |
| Archive ENOSPC/dynamic scratch floor | Phase 06: `test_scratch_budget_uses_dynamic_floor_and_hard_cap` | C2 |
| Retention rollback/blocked watermark | Phase 06/07: `test_retention_failure_after_chunk_drop_rolls_back_rows_and_floor`, `test_eol_keeps_raw_dependency_and_rollback_keeps_boundary`, `test_raw_worker_reports_blockers_without_advancing_state` | C2 |
| Metadata identity conflict | Phase 05: `test_identity_drift_is_rejected_without_rewriting_as_known_history`, `test_same_timestamp_with_different_metadata_is_rejected_without_current_update` | C1 |
| Parquet write/crash/publication recovery | Phase 09: `test_stream_failure_closes_partial_parquet_file`, `test_publication_atomically_moves_staging_and_recovers`, `test_restart_recovers_renamed_directory_with_original_snapshot` | C5 |
| Invalid export range/non-final row | Phase 09: `test_request_range_must_be_aware_and_increasing`, `test_snapshot_cutoff_finality_and_ordered_closed_candles`, `test_worker_retries_finality_race_without_publishing` | C5 |
| Cursor/auth/protocol parity failures | Phase 08: `test_cursor_rejects_tamper_and_rotated_key_without_leaking_token`, `test_mcp_authentication_precedes_readiness_and_protocol`, `test_rest_and_mcp_auth_readiness_reject_before_facade_call`, `test_mcp_transport_security_and_body_limit` | C4 |

## Compose scenario evidence

C6 used one isolated ephemeral Compose project per test, named
`historian-e2e-<12-hex-id>`, and removed its containers, network and volumes in fixture
cleanup. The eight scenarios were:

1. `test_fresh_database_auto_migrates_and_live_precedes_ready`
2. `test_provider_catchup_transitions_to_ready`
3. `test_authenticated_rest_and_mcp_query_parity`
4. `test_archive_statistics_reconciliation_and_replay_idempotency`
5. `test_db_backed_mixed_export_manifest_artifacts_and_sha256`
6. `test_required_provider_stale_revokes_and_recovers_readiness`
7. `test_restart_reconciles_checkpoint_without_duplicates`
8. `test_sigterm_shutdown_leaves_zero_pending_tasks`

Successful runs intentionally retain no container log bundle. On failure the Compose
driver captures sanitized `docker compose ps` and bounded log tails, redacts configured
secrets, then performs cleanup even after the suite deadline. The successful C6 stdout
summary and command are recorded in the Phase 10 execution ledger at
`.superpowers/sdd/10_OPERATIONS_SOAK/progress.md`; no failure artifact was produced.

Peak RSS is report-only evidence in C6: `143515648` bytes (about 136.9 MiB), observed
in `test_archive_statistics_reconciliation_and_replay_idempotency`. Hard limits are
assertions: live buffer depth, database pool checkout, supervisor pending tasks,
archive reducer bucket count and export writer Arrow/part rows must remain within
configuration for the suite to pass. These values are peak counters measured at the
owning queue, reducer, pool, supervisor and writer boundaries, not inferred from final
artifacts or clamped to configured limits.

## Post-review remediation evidence

- Production periodic jobs now receive a narrow transient classifier for provider,
  transport and database-connection failures. A DB-backed lifespan test proves one
  `SourceUnavailable` iteration recovers without a fatal worker.
- Optional time-staleness and the real `refresh_health` storage shape project correctly;
  unresolved gap counts include concrete reasons and archive pressure is read from the
  archive ledger aggregate.
- The Compose driver cleans a partially-created project when `up` fails, captures
  sanitized `compose ps` plus a 200-line log tail, and attaches diagnostics to the
  original failure.
- E2E archive input now receives a deterministic computed SHA-256 and passes through
  `ArchiveImportRepository` plus `ArchiveWorker`. Gap state changes go through
  `RepairScheduler` only after checkpoint/range (and agg-trade sequence) verification.
- The E2E overlay publishes both API and database ports on `127.0.0.1` only.

## Final Phase 10 gate

Final recorded gate results are below. Static checks, the DB suite and Compose suite were
rerun after the last test-contract correction. The default offline run preceded that
correction, which touched only a DB-marked test that the offline command skips.

| Gate | Exit | Actual result | UTC |
|---|---:|---|---|
| `ruff format --check .` | 0 | 191 files already formatted | 2026-09-29T12:38Z |
| `ruff check .` | 0 | All checks passed | 2026-09-29T12:38Z |
| `mypy src` | 0 | No issues in 104 source files | 2026-09-29T12:38Z |
| Default offline `pytest -q` without DB URL | 0 | 794 passed, 177 skipped, 8 E2E deselected in 29.86s | 2026-09-29T12:38Z |
| Full regression suite with isolated test DB | 0 | 971 passed, 8 E2E deselected in 168.93s | 2026-09-29T12:38Z |
| Dedicated Compose C6 | 0 | 8 passed in 488.35s; peak RSS 143515648 bytes | 2026-09-29T12:38Z |
| `docker compose --profile app config --quiet` | 0 | Production and E2E Compose configs valid; E2E API/DB loopback-only | 2026-09-29T12:38Z |
| Production image import probe | 0 | `tests` package absent | 2026-09-29T12:38Z |
| `docker compose ls --all` / `docker volume ls` | 0 | No E2E projects or volumes remain; development project/volume remain | 2026-09-29T12:38Z |

The final post-review run includes the production retry recovery test, owner-shape health
tests, startup-failure cleanup test, direct peak-counter tests, archive ledger/coverage
assertions and verified gap-range assertions. The complete 971-test DB gate and the
eight-scenario Compose gate both passed afterward.
