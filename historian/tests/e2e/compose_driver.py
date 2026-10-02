"""Safe Docker Compose lifecycle for isolated deterministic E2E scenarios."""

from __future__ import annotations

import json
import os
import re
import secrets
import socket
import subprocess
import time
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

_PROJECT = re.compile(r"^historian-e2e-[0-9a-f]{12}$")
_DATABASE_URL = re.compile(
    r"\b(?:postgres(?:ql)?|mysql|mariadb|mongodb(?:\+srv)?|redis)://[^\s\"']+",
    re.IGNORECASE,
)
_HTTP_QUERY = re.compile(r"(https?://[^\s?\"']+)\?[^\s\"']+", re.IGNORECASE)
_BEARER = re.compile(r"\bBearer\s+[^\s\"']+", re.IGNORECASE)
_WINDOWS_PATH = re.compile(r"\b[A-Za-z]:\\+(?:[^\s\"']+\\+)*[^\s\"']+")
_DIAGNOSTIC_LIMIT = 32_000


class ComposeCommandError(RuntimeError):
    pass


class ComposeProject:
    def __init__(
        self,
        root: Path,
        *,
        name: str | None = None,
        api_port: int | None = None,
        db_port: int | None = None,
        api_key: str | None = None,
        control_token: str | None = None,
        port_factory: Callable[[], int] | None = None,
        runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
        opener: Callable[..., Any] = urlopen,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
        suite_deadline: float | None = None,
    ) -> None:
        self.root = root
        self.name = name or f"historian-e2e-{secrets.token_hex(6)}"
        _require_safe_project(self.name)
        choose_port = port_factory or _free_loopback_port
        self.api_port = api_port or choose_port()
        self.db_port = db_port or choose_port()
        if self.api_port == self.db_port:
            raise ValueError("e2e_ports_must_be_unique")
        self.api_key = api_key or secrets.token_urlsafe(24)
        self.control_token = control_token or secrets.token_urlsafe(24)
        self.api_url = f"http://127.0.0.1:{self.api_port}"
        self.diagnostics = ""
        self._runner = runner
        self._opener = opener
        self._clock = clock
        self._sleep = sleep
        self._suite_deadline = suite_deadline

    def __enter__(self) -> ComposeProject:
        try:
            self.up()
        except BaseException as error:
            self._attach_diagnostics(error)
            try:
                self.down()
            except ComposeCommandError as cleanup_error:
                error.add_note(f"Phase-10 cleanup failed: {cleanup_error}")
            raise
        return self

    def __exit__(
        self,
        exception_type: type[BaseException] | None,
        exception: BaseException | None,
        traceback: object,
    ) -> None:
        del exception_type, traceback
        if exception is not None:
            self._attach_diagnostics(exception)
            try:
                self.down()
            except ComposeCommandError as cleanup_error:
                exception.add_note(f"Phase-10 cleanup failed: {cleanup_error}")
            return
        self.down()

    def up(self, *, timeout: float = 600) -> None:
        self._compose("up", "-d", "--build", timeout=timeout)

    def restart_historian(self, *, timeout: float = 120) -> None:
        self._compose("restart", "historian", timeout=timeout)

    def stop_historian(self, *, timeout: float = 60) -> None:
        self._compose("stop", "--timeout", "30", "historian", timeout=timeout)

    def down(self, *, timeout: float = 120) -> None:
        _require_safe_project(self.name)
        self._compose(
            "down",
            "--volumes",
            "--remove-orphans",
            timeout=timeout,
            enforce_deadline=False,
        )

    def logs(self, *, timeout: float = 30) -> str:
        result = self._compose(
            "logs", "--no-color", "--tail", "200", timeout=timeout, enforce_deadline=False
        )
        return self._sanitize(f"{result.stdout}\n{result.stderr}".strip())

    def _attach_diagnostics(self, error: BaseException) -> None:
        sections: list[str] = []
        try:
            status = self._compose(
                "ps", "--all", "--format", "json", timeout=30, enforce_deadline=False
            )
            sections.append(
                "compose ps\n" + self._sanitize(f"{status.stdout}\n{status.stderr}".strip())
            )
        except ComposeCommandError:
            sections.append("compose ps\ncompose_status_unavailable")
        try:
            sections.append("compose logs (tail 200)\n" + self.logs())
        except ComposeCommandError:
            sections.append("compose logs (tail 200)\ncompose_logs_unavailable")
        self.diagnostics = "\n\n".join(sections)[-_DIAGNOSTIC_LIMIT:]
        error.add_note("Phase-10 Compose diagnostics:\n" + self.diagnostics)

    def psql_scalar(self, sql: str, *, timeout: float = 30) -> str:
        result = self._compose(
            "exec",
            "-T",
            "timescaledb",
            "psql",
            "-U",
            "historian",
            "-d",
            "historian",
            "-Atc",
            sql,
            timeout=timeout,
        )
        return result.stdout.strip()

    def wait_live(self, *, timeout: float = 120) -> dict[str, object]:
        return self._wait_json("/health/live", timeout=timeout, expected_status=200)

    def wait_ready(self, *, timeout: float = 120) -> dict[str, object]:
        body = self._wait_json("/health/ready", timeout=timeout, expected_status=200)
        if body.get("status") != "ready":
            raise ComposeCommandError("compose_ready_invalid_response")
        return body

    def wait_status(self, path: str, status: int, *, timeout: float = 120) -> dict[str, object]:
        return self._wait_json(path, timeout=timeout, expected_status=status)

    def get_json(
        self,
        path: str,
        *,
        authenticated: bool = False,
        control: bool = False,
        timeout: float = 5,
    ) -> tuple[int, dict[str, object]]:
        headers: dict[str, str] = {}
        if authenticated:
            headers["Authorization"] = f"Bearer {self.api_key}"
        if control:
            headers["X-E2E-Token"] = self.control_token
        return self._request_json(path, method="GET", headers=headers, timeout=timeout)

    def post_control(
        self,
        path: str,
        body: Mapping[str, object] | None = None,
        *,
        timeout: float = 120,
    ) -> tuple[int, dict[str, object]]:
        encoded = None if body is None else json.dumps(dict(body)).encode("utf-8")
        headers = {"X-E2E-Token": self.control_token}
        if encoded is not None:
            headers["Content-Type"] = "application/json"
        return self._request_json(
            path,
            method="POST",
            headers=headers,
            data=encoded,
            timeout=timeout,
        )

    def post_json(
        self,
        path: str,
        body: Mapping[str, object],
        *,
        timeout: float = 30,
    ) -> tuple[int, dict[str, object]]:
        return self._request_json(
            path,
            method="POST",
            headers={
                "Authorization": f"Bearer {self.api_key}",
                "Content-Type": "application/json",
            },
            data=json.dumps(dict(body)).encode("utf-8"),
            timeout=timeout,
        )

    def get_bytes(self, path: str, *, timeout: float = 30) -> tuple[int, bytes]:
        return self._request_bytes(
            path,
            method="GET",
            headers={"Authorization": f"Bearer {self.api_key}"},
            timeout=timeout,
        )

    def _wait_json(self, path: str, *, timeout: float, expected_status: int) -> dict[str, object]:
        deadline = self._clock() + self._bounded_timeout(timeout)
        last_status = 0
        while self._clock() < deadline:
            try:
                status, body = self._request_json(path, method="GET", timeout=2)
                last_status = status
                if status == expected_status:
                    return body
            except (OSError, TimeoutError, URLError, json.JSONDecodeError):
                pass
            self._sleep(0.2)
        if self._suite_deadline is not None and self._clock() >= self._suite_deadline:
            raise ComposeCommandError("compose_suite_timeout")
        raise ComposeCommandError(f"compose_http_timeout:{last_status}")

    def _request_json(
        self,
        path: str,
        *,
        method: str,
        headers: Mapping[str, str] | None = None,
        data: bytes | None = None,
        timeout: float,
    ) -> tuple[int, dict[str, object]]:
        status, raw = self._request_bytes(
            path,
            method=method,
            headers=headers,
            data=data,
            timeout=timeout,
        )
        decoded = json.loads(raw or b"{}")
        if not isinstance(decoded, dict):
            raise ComposeCommandError("compose_http_invalid_json")
        return status, decoded

    def _request_bytes(
        self,
        path: str,
        *,
        method: str,
        headers: Mapping[str, str] | None = None,
        data: bytes | None = None,
        timeout: float,
    ) -> tuple[int, bytes]:
        timeout = self._bounded_timeout(timeout)
        request = Request(
            f"{self.api_url}{path}",
            method=method,
            headers=dict(headers or {}),
            data=data,
        )
        try:
            with self._opener(request, timeout=timeout) as response:
                status = response.status
                raw = response.read()
        except HTTPError as error:
            status = error.code
            raw = error.read() if error.fp is not None else b"{}"
        return status, raw

    def _compose(
        self,
        *arguments: str,
        timeout: float,
        enforce_deadline: bool = True,
    ) -> subprocess.CompletedProcess[str]:
        if enforce_deadline:
            timeout = self._bounded_timeout(timeout)
        command = [
            "docker",
            "compose",
            "-f",
            "compose.yaml",
            "-f",
            "compose.e2e.yaml",
            "-p",
            self.name,
            "--profile",
            "app",
            *arguments,
        ]
        try:
            result = self._runner(
                command,
                cwd=self.root,
                env=self._environment(),
                shell=False,
                capture_output=True,
                text=True,
                timeout=timeout,
                check=False,
            )
        except subprocess.TimeoutExpired as error:
            raise ComposeCommandError("compose_command_timeout") from error
        if result.returncode != 0:
            raise ComposeCommandError("compose_command_failed")
        return result

    def _bounded_timeout(self, requested: float) -> float:
        if self._suite_deadline is None:
            return requested
        remaining = self._suite_deadline - self._clock()
        if remaining <= 0:
            raise ComposeCommandError("compose_suite_timeout")
        return min(requested, remaining)

    def _environment(self) -> dict[str, str]:
        return {
            **os.environ,
            "HISTORIAN_API_KEY": self.api_key,
            "HISTORIAN_E2E_CONTROL_TOKEN": self.control_token,
            "HISTORIAN_E2E_API_PORT": str(self.api_port),
            "HISTORIAN_DB_PORT": str(self.db_port),
        }

    def _sanitize(self, value: str) -> str:
        sanitized = value
        root = str(self.root.resolve())
        for rendered in (root, root.replace("\\", "\\\\"), Path(root).as_posix()):
            sanitized = sanitized.replace(rendered, "[REDACTED_PATH]")
        for secret in sorted((self.api_key, self.control_token), key=len, reverse=True):
            sanitized = sanitized.replace(secret, "[REDACTED]")
        sanitized = _DATABASE_URL.sub("[REDACTED_DSN]", sanitized)
        sanitized = _HTTP_QUERY.sub(r"\1?[REDACTED]", sanitized)
        sanitized = _BEARER.sub("[REDACTED]", sanitized)
        return _WINDOWS_PATH.sub("[REDACTED_PATH]", sanitized)


def _require_safe_project(name: str) -> None:
    if _PROJECT.fullmatch(name) is None:
        raise ValueError("unsafe_compose_project_name")


def _free_loopback_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as candidate:
        candidate.bind(("127.0.0.1", 0))
        return int(candidate.getsockname()[1])
