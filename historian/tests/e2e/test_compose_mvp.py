"""Eight isolated Compose scenarios for Phase-10 MVP acceptance."""

import asyncio
import hashlib
import time
from pathlib import Path
from urllib.parse import urlencode
from uuid import uuid4

import httpx2
import pytest
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client

from tests.e2e.compose_driver import ComposeProject

pytestmark = pytest.mark.e2e
ROOT = Path(__file__).parents[2]
SUITE_DEADLINE = time.monotonic() + 15 * 60


def project() -> ComposeProject:
    return ComposeProject(ROOT, suite_deadline=SUITE_DEADLINE)


def ready(runtime: ComposeProject) -> None:
    runtime.wait_live()
    assert runtime.post_control("/_e2e/reconnect")[0] == 200
    runtime.wait_ready()


def locked(runtime: ComposeProject, *, reconcile: bool = False) -> dict[str, object]:
    status, workload = runtime.post_control("/_e2e/workload/locked", timeout=600)
    assert status == 200
    if reconcile:
        archive_status, archive = runtime.post_control("/_e2e/archive", timeout=600)
        assert archive_status == 200
        assert archive["records"] == 1
    return workload


def market_query_path(resource: str, *, limit: int = 5) -> str:
    return f"/v1/{resource}?" + urlencode(
        {
            "exchange": "e2e_primary",
            "market_type": "usd_m_perpetual",
            "symbol": "BTCUSDT",
            "start": "2025-12-31T23:59:00Z",
            "end": "2026-01-02T00:00:00Z",
            "limit": limit,
        }
    )


async def mcp_trades(runtime: ComposeProject) -> dict[str, object]:
    async with httpx2.AsyncClient(headers={"Authorization": f"Bearer {runtime.api_key}"}) as client:
        async with streamable_http_client(f"{runtime.api_url}/mcp", http_client=client) as streams:
            async with ClientSession(*streams) as session:
                await session.initialize()
                result = await session.call_tool(
                    "get_trades",
                    {
                        "exchange": "e2e_primary",
                        "market_type": "usd_m_perpetual",
                        "symbol": "BTCUSDT",
                        "start": "2025-12-31T23:59:00Z",
                        "end": "2026-01-02T00:00:00Z",
                        "limit": 5,
                    },
                )
                assert result.is_error is False
                assert isinstance(result.structured_content, dict)
                return result.structured_content


def wait_export(runtime: ComposeProject, export_id: str) -> dict[str, object]:
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        status, body = runtime.get_json(f"/v1/datasets/exports/{export_id}", authenticated=True)
        assert status == 200
        if body["status"] in {"completed", "failed"}:
            return body
        time.sleep(0.2)
    raise AssertionError("export_timeout")


def test_fresh_database_auto_migrates_and_live_precedes_ready() -> None:
    with project() as runtime:
        assert runtime.wait_live()["status"] == "alive"
        status, readiness = runtime.get_json("/health/ready")
        assert status == 503
        assert readiness["status"] == "not_ready"
        assert runtime.psql_scalar("SELECT count(*) FROM schema_migrations") == "10"


def test_provider_catchup_transitions_to_ready() -> None:
    with project() as runtime:
        runtime.wait_live()
        assert runtime.get_json("/health/ready")[0] == 503
        assert runtime.post_control("/_e2e/reconnect")[0] == 200
        readiness = runtime.wait_ready()
        assert readiness["status"] == "ready"
        assert readiness["required_streams"] == {"current": 1, "total": 1}


def test_authenticated_rest_and_mcp_query_parity() -> None:
    with project() as runtime:
        ready(runtime)
        assert runtime.post_control("/_e2e/workload/smoke", timeout=120)[0] == 200
        status, rest = runtime.get_json(market_query_path("trades"), authenticated=True)
        assert status == 200
        assert rest["data"]
        assert asyncio.run(mcp_trades(runtime))["data"] == rest["data"]


def test_archive_statistics_reconciliation_and_replay_idempotency() -> None:
    with project() as runtime:
        ready(runtime)
        workload = locked(runtime)
        assert workload == {
            "emitted": 12_023,
            "trade_attempts": 9_999,
            "unique_trades": 10_000,
            "candle_updates": 2_000,
            "funding_settlements": 4,
            "open_interest_observations": 20,
        }
        assert runtime.psql_scalar("SELECT count(*) FROM market_trades") == "10000"
        assert runtime.psql_scalar("SELECT count(*) FROM market_candles") == "21"
        assert runtime.psql_scalar("SELECT count(*) FROM funding_rates") == "5"
        assert runtime.psql_scalar("SELECT count(*) FROM open_interest") == "22"

        archive_status, archive = runtime.post_control("/_e2e/archive", timeout=600)
        assert archive_status == 200
        assert archive["records"] == 1
        assert archive["statistics_rows_changed"] > 0
        assert (
            runtime.psql_scalar(
                "SELECT count(*) FROM archive_imports WHERE status='completed' "
                "AND actual_sha256 ~ '^[0-9a-f]{64}$' AND row_count=9999"
            )
            == "1"
        )
        assert (
            int(
                runtime.psql_scalar(
                    "SELECT count(*) FROM market_statistics "
                    "WHERE coverage->'trades'->>'state'='verified' "
                    "AND coverage->'trades'->>'source'='binance_archive' "
                    "AND jsonb_array_length(coverage->'trades'->'archive_import_ids')=1"
                )
            )
            > 0
        )
        statistics_count = runtime.psql_scalar("SELECT count(*) FROM market_statistics")
        statistics_digest = runtime.psql_scalar(
            "SELECT md5(string_agg(features::text || coverage::text, '' "
            "ORDER BY duration_code,start_time)) FROM market_statistics"
        )
        assert int(statistics_count) > 0
        assert int(runtime.psql_scalar("SELECT count(*) FROM market_statistics WHERE is_final")) > 0

        assert runtime.post_control("/_e2e/archive", timeout=600)[0] == 200
        assert runtime.psql_scalar("SELECT count(*) FROM market_statistics") == statistics_count
        assert (
            runtime.psql_scalar(
                "SELECT md5(string_agg(features::text || coverage::text, '' "
                "ORDER BY duration_code,start_time)) FROM market_statistics"
            )
            == statistics_digest
        )

        counter_status, counters = runtime.get_json("/_e2e/counters", control=True)
        assert counter_status == 200
        limits = {
            "live_buffer_items": 2_000,
            "archive_reducer_bucket_count": 5_000,
            "arrow_batch_rows": 10_000,
            "parquet_part_rows": 250_000,
            "db_pool_checked_out": 10,
            "supervisor_pending_tasks": 32,
        }
        assert all(0 <= counters[name] <= limit for name, limit in limits.items())
        assert counters["live_buffer_items"] > 0
        assert counters["archive_reducer_bucket_count"] > 0
        assert counters["db_pool_checked_out"] > 0
        assert counters["supervisor_pending_tasks"] > 0
        assert counters["peak_rss_bytes"] > 0
        print(f"phase10_peak_rss_bytes={counters['peak_rss_bytes']}")


def test_db_backed_mixed_export_manifest_artifacts_and_sha256() -> None:
    with project() as runtime:
        ready(runtime)
        locked(runtime, reconcile=True)
        instrument = {
            "exchange": "e2e_primary",
            "market_type": "usd_m_perpetual",
            "symbol": "BTCUSDT",
        }
        status, pending = runtime.post_json(
            "/v1/datasets/exports",
            {
                "version": 1,
                "start": "2026-01-01T00:00:00Z",
                "end": "2026-01-01T00:01:00Z",
                "selections": [
                    {"data_type": "candles", "instrument": instrument, "interval_seconds": 60},
                    {"data_type": "funding", "instrument": instrument},
                    {
                        "data_type": "open_interest",
                        "instrument": instrument,
                        "resolution_seconds": 60,
                    },
                    {
                        "data_type": "market_statistics",
                        "instrument": instrument,
                        "duration_code": "PT1M",
                        "feature_schema_version": 1,
                    },
                ],
            },
        )
        assert status == 202
        export_id = str(pending["export_id"])
        completed = wait_export(runtime, export_id)
        assert completed["failure_code"] is None
        assert completed["status"] == "completed", completed
        assert (
            runtime.psql_scalar("SELECT count(*) FROM dataset_exports WHERE status='completed'")
            == "1"
        )

        manifest_status, manifest = runtime.get_json(
            f"/v1/datasets/exports/{export_id}/manifest", authenticated=True
        )
        assert manifest_status == 200
        artifacts = manifest["artifacts"]
        assert isinstance(artifacts, list)
        assert {item["schema_name"] for item in artifacts} == {
            "candles.v1",
            "funding.v1",
            "open_interest.v1",
            "market_statistics.v1",
        }
        assert all("trade" not in item["relative_path"] for item in artifacts)
        assert (
            sum(item["row_count"] for item in artifacts)
            == completed["manifest_summary"]["row_count"]
        )
        for artifact in artifacts:
            artifact_status, content = runtime.get_bytes(
                f"/v1/datasets/exports/{export_id}/artifacts/{artifact['id']}"
            )
            assert artifact_status == 200
            assert len(content) == artifact["byte_size"]
            assert hashlib.sha256(content).hexdigest() == artifact["sha256"]
        assert runtime.get_bytes(f"/v1/datasets/exports/{export_id}/artifacts/{uuid4()}")[0] == 404
        counter_status, counters = runtime.get_json("/_e2e/counters", control=True)
        assert counter_status == 200
        assert 0 < counters["arrow_batch_rows"] <= 10_000
        assert 0 < counters["parquet_part_rows"] <= 250_000


def test_required_provider_stale_revokes_and_recovers_readiness() -> None:
    with project() as runtime:
        ready(runtime)
        assert runtime.post_control("/_e2e/disconnect")[0] == 200
        assert (
            int(
                runtime.psql_scalar(
                    "SELECT count(*) FROM ingestion_gaps WHERE status <> 'resolved'"
                )
            )
            > 0
        )
        assert runtime.post_control("/_e2e/clock/advance", {"seconds": 6})[0] == 200
        assert runtime.wait_status("/health/ready", 503, timeout=15)["status"] == "not_ready"
        assert runtime.post_control("/_e2e/reconnect")[0] == 200
        runtime.wait_ready(timeout=30)
        assert (
            runtime.psql_scalar("SELECT count(*) FROM ingestion_gaps WHERE status <> 'resolved'")
            == "0"
        )
        assert (
            int(runtime.psql_scalar("SELECT count(*) FROM ingestion_gaps WHERE status='resolved'"))
            > 0
        )
        assert runtime.psql_scalar(
            "SELECT count(*) FROM ingestion_gaps WHERE status='resolved' "
            "AND gap_start < gap_end AND resolved_at IS NOT NULL"
        ) == runtime.psql_scalar("SELECT count(*) FROM ingestion_gaps WHERE status='resolved'")


def test_restart_reconciles_checkpoint_without_duplicates() -> None:
    with project() as runtime:
        ready(runtime)
        for _ in range(3):
            assert runtime.post_control("/_e2e/disconnect")[0] == 200
            assert runtime.post_control("/_e2e/clock/advance", {"seconds": 6})[0] == 200
            runtime.wait_status("/health/ready", 503, timeout=15)
            assert runtime.post_control("/_e2e/reconnect")[0] == 200
            runtime.wait_ready(timeout=30)
        locked(runtime)
        checkpoint = runtime.psql_scalar(
            "SELECT last_event_time::text || '|' || last_native_sequence::text "
            "FROM collector_checkpoints WHERE feed_type='agg_trade'"
        )
        counts = runtime.psql_scalar(
            "SELECT (SELECT count(*) FROM market_trades) || '|' || "
            "(SELECT count(*) FROM market_candles) || '|' || "
            "(SELECT count(*) FROM funding_rates) || '|' || "
            "(SELECT count(*) FROM open_interest)"
        )
        runtime.restart_historian()
        runtime.wait_live(timeout=60)
        assert runtime.wait_status("/health/ready", 503, timeout=15)["status"] == "not_ready"
        assert runtime.post_control("/_e2e/reconnect")[0] == 200
        runtime.wait_ready(timeout=60)
        locked(runtime)
        assert (
            runtime.psql_scalar(
                "SELECT last_event_time::text || '|' || last_native_sequence::text "
                "FROM collector_checkpoints WHERE feed_type='agg_trade'"
            )
            == checkpoint
        )
        assert (
            runtime.psql_scalar(
                "SELECT (SELECT count(*) FROM market_trades) || '|' || "
                "(SELECT count(*) FROM market_candles) || '|' || "
                "(SELECT count(*) FROM funding_rates) || '|' || "
                "(SELECT count(*) FROM open_interest)"
            )
            == counts
        )


def test_sigterm_shutdown_leaves_zero_pending_tasks() -> None:
    with project() as runtime:
        ready(runtime)
        status, counters = runtime.get_json("/_e2e/counters", control=True)
        assert status == 200
        assert 0 < counters["supervisor_pending_tasks"] <= 32
        runtime.stop_historian()
        assert "startup_shutdown_completed" in runtime.logs()
        assert (
            runtime.psql_scalar(
                "SELECT pending_tasks FROM e2e_shutdown_evidence ORDER BY recorded_at DESC LIMIT 1"
            )
            == "0"
        )
        assert runtime.psql_scalar("SELECT count(*) FROM schema_migrations") == "10"
