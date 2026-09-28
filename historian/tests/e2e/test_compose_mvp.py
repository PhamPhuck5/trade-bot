"""Eight isolated Compose scenarios for Phase-10 MVP acceptance."""

from pathlib import Path

import pytest

from tests.e2e.compose_driver import ComposeProject

pytestmark = pytest.mark.e2e
ROOT = Path(__file__).parents[2]


def project() -> ComposeProject:
    return ComposeProject(ROOT)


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


@pytest.mark.skip(reason="Task 6 completes workload-backed parity assertions")
def test_authenticated_rest_and_mcp_query_parity() -> None:
    with project() as runtime:
        runtime.wait_live()


@pytest.mark.skip(reason="Task 6 completes archive/statistics assertions")
def test_archive_statistics_reconciliation_and_replay_idempotency() -> None:
    with project() as runtime:
        runtime.wait_live()


@pytest.mark.skip(reason="Task 6 completes mixed export assertions")
def test_db_backed_mixed_export_manifest_artifacts_and_sha256() -> None:
    with project() as runtime:
        runtime.wait_live()


@pytest.mark.skip(reason="Task 6 completes stale/recovery assertions")
def test_required_provider_stale_revokes_and_recovers_readiness() -> None:
    with project() as runtime:
        runtime.wait_live()


@pytest.mark.skip(reason="Task 6 completes restart/checkpoint assertions")
def test_restart_reconciles_checkpoint_without_duplicates() -> None:
    with project() as runtime:
        runtime.wait_live()


@pytest.mark.skip(reason="Task 6 completes graceful-shutdown assertions")
def test_sigterm_shutdown_leaves_zero_pending_tasks() -> None:
    with project() as runtime:
        runtime.wait_live()
