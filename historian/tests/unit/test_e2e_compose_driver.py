from __future__ import annotations

import re
import subprocess
from pathlib import Path
from typing import Any
from urllib.error import HTTPError

import pytest

from tests.e2e.compose_driver import ComposeCommandError, ComposeProject


class FakeResponse:
    def __init__(self, status: int, body: bytes = b"{}") -> None:
        self.status = status
        self._body = body

    def __enter__(self) -> FakeResponse:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def read(self) -> bytes:
        return self._body


def test_project_name_is_strict_and_generated_name_has_twelve_hex() -> None:
    project = ComposeProject(Path("/repo"), api_port=18001, db_port=55431)

    assert re.fullmatch(r"historian-e2e-[0-9a-f]{12}", project.name)
    for unsafe in ("historian", "historian-e2e-xyz", "HISTORIAN-e2e-123456789abc"):
        with pytest.raises(ValueError, match="unsafe_compose_project_name"):
            ComposeProject(Path("/repo"), name=unsafe, api_port=18001, db_port=55431)


def test_ports_are_unique_and_loopback_urls_are_explicit() -> None:
    ports = iter((18001, 55431))
    project = ComposeProject(Path("/repo"), port_factory=lambda: next(ports))

    assert project.api_port == 18001
    assert project.db_port == 55431
    assert project.api_url == "http://127.0.0.1:18001"


def test_up_uses_exact_compose_files_argument_list_and_shell_false() -> None:
    calls: list[tuple[list[str], dict[str, Any]]] = []

    def run(args: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        calls.append((args, kwargs))
        return subprocess.CompletedProcess(args, 0, "", "")

    root = Path("C:/repo/historian")
    project = ComposeProject(
        root,
        name="historian-e2e-0123456789ab",
        api_port=18001,
        db_port=55431,
        api_key="api-secret",
        control_token="control-secret",
        runner=run,
    )

    project.up()

    args, kwargs = calls[0]
    assert args == [
        "docker",
        "compose",
        "-f",
        "compose.yaml",
        "-f",
        "compose.e2e.yaml",
        "-p",
        "historian-e2e-0123456789ab",
        "--profile",
        "app",
        "up",
        "-d",
        "--build",
    ]
    assert kwargs["shell"] is False
    assert kwargs["cwd"] == root
    assert kwargs["env"]["HISTORIAN_E2E_API_PORT"] == "18001"
    assert kwargs["env"]["HISTORIAN_DB_PORT"] == "55431"


def test_command_timeout_is_stable_and_contains_no_secret() -> None:
    def timeout(args: list[str], **_kwargs: Any) -> subprocess.CompletedProcess[str]:
        raise subprocess.TimeoutExpired(args, 1, output="api-secret")

    project = ComposeProject(
        Path("/repo"),
        name="historian-e2e-0123456789ab",
        api_port=18001,
        db_port=55431,
        api_key="api-secret",
        control_token="control-secret",
        runner=timeout,
    )

    with pytest.raises(ComposeCommandError, match="compose_command_timeout") as raised:
        project.up(timeout=1)
    assert "api-secret" not in str(raised.value)


def test_context_captures_sanitized_logs_and_always_downs_volumes() -> None:
    calls: list[list[str]] = []

    def run(args: list[str], **_kwargs: Any) -> subprocess.CompletedProcess[str]:
        calls.append(args)
        output = "api-secret control-secret C:\\repo\\historian" if "logs" in args else "running"
        return subprocess.CompletedProcess(args, 0, output, "")

    project = ComposeProject(
        Path("/repo"),
        name="historian-e2e-0123456789ab",
        api_port=18001,
        db_port=55431,
        api_key="api-secret",
        control_token="control-secret",
        runner=run,
    )

    with pytest.raises(RuntimeError):
        with project:
            raise RuntimeError("scenario failed")

    assert "compose ps" in project.diagnostics
    assert "compose logs (tail 200)" in project.diagnostics
    assert "[REDACTED] [REDACTED]" in project.diagnostics
    assert "C:\\repo\\historian" not in project.diagnostics
    assert "[REDACTED_PATH]" in project.diagnostics
    assert any(args[-4:] == ["ps", "--all", "--format", "json"] for args in calls)
    log_call = next(args for args in calls if "logs" in args)
    assert log_call[-4:] == ["logs", "--no-color", "--tail", "200"]
    assert calls[-1][-3:] == ["down", "--volumes", "--remove-orphans"]


def test_partial_startup_failure_captures_diagnostics_and_cleans_project() -> None:
    calls: list[list[str]] = []

    def run(args: list[str], **_kwargs: Any) -> subprocess.CompletedProcess[str]:
        calls.append(args)
        if "up" in args:
            return subprocess.CompletedProcess(args, 1, "", "startup failed")
        output = "api-secret" if "logs" in args else "created container"
        return subprocess.CompletedProcess(args, 0, output, "")

    project = ComposeProject(
        Path("/repo"),
        name="historian-e2e-0123456789ab",
        api_port=18001,
        db_port=55431,
        api_key="api-secret",
        runner=run,
    )

    with pytest.raises(ComposeCommandError, match="compose_command_failed") as raised:
        with project:
            pass

    assert calls[-1][-3:] == ["down", "--volumes", "--remove-orphans"]
    assert "[REDACTED]" in project.diagnostics
    assert "compose ps" in project.diagnostics
    assert any("Phase-10 Compose diagnostics" in note for note in raised.value.__notes__)


def test_wait_live_polls_http_errors_until_success() -> None:
    responses: list[object] = [
        HTTPError("url", 503, "not ready", {}, None),
        FakeResponse(200, b'{"version":1,"status":"alive"}'),
    ]
    clock_values = iter((0.0, 0.0, 0.1, 0.1))

    def open_url(*_args: Any, **_kwargs: Any) -> FakeResponse:
        response = responses.pop(0)
        if isinstance(response, BaseException):
            raise response
        return response  # type: ignore[return-value]

    project = ComposeProject(
        Path("/repo"),
        name="historian-e2e-0123456789ab",
        api_port=18001,
        db_port=55431,
        opener=open_url,
        clock=lambda: next(clock_values),
        sleep=lambda _seconds: None,
    )

    body = project.wait_live(timeout=1)

    assert body == {"version": 1, "status": "alive"}
    assert responses == []


def test_authenticated_json_post_and_binary_download_use_explicit_requests() -> None:
    requests: list[Any] = []
    responses = [FakeResponse(202, b'{"status":"pending"}'), FakeResponse(200, b"parquet")]

    def open_url(request: Any, **_kwargs: Any) -> FakeResponse:
        requests.append(request)
        return responses.pop(0)

    project = ComposeProject(
        Path("/repo"),
        name="historian-e2e-0123456789ab",
        api_port=18001,
        db_port=55431,
        api_key="api-secret",
        opener=open_url,
    )

    assert project.post_json("/v1/datasets/exports", {"version": 1}) == (
        202,
        {"status": "pending"},
    )
    assert project.get_bytes("/v1/datasets/exports/id/artifacts/part") == (200, b"parquet")
    assert requests[0].method == "POST"
    assert requests[0].headers["Authorization"] == "Bearer api-secret"
    assert requests[0].headers["Content-type"] == "application/json"
    assert requests[0].data == b'{"version": 1}'
    assert requests[1].method == "GET"
    assert requests[1].headers["Authorization"] == "Bearer api-secret"


def test_suite_deadline_stops_commands_before_they_start() -> None:
    called = False

    def run(*_args: Any, **_kwargs: Any) -> subprocess.CompletedProcess[str]:
        nonlocal called
        called = True
        raise AssertionError("runner_must_not_start")

    project = ComposeProject(
        Path("/repo"),
        name="historian-e2e-0123456789ab",
        api_port=18001,
        db_port=55431,
        runner=run,
        clock=lambda: 901.0,
        suite_deadline=900.0,
    )

    with pytest.raises(ComposeCommandError, match="compose_suite_timeout"):
        project.up()
    assert called is False
