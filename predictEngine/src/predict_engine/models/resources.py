from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path
from threading import Event, Thread
from typing import Any
from uuid import uuid4

import psutil  # type: ignore[import-untyped]

from predict_engine.experiments.contracts import ExperimentError
from predict_engine.models.contracts import ResourceConfig


def run_process(arguments: list[str], cwd: Path, config: ResourceConfig) -> dict[str, Any]:
    environment = dict(os.environ)
    for name in (
        "OMP_NUM_THREADS",
        "OPENBLAS_NUM_THREADS",
        "MKL_NUM_THREADS",
        "NUMEXPR_NUM_THREADS",
    ):
        environment[name] = "1"
    started, peak, job = time.monotonic(), 0, None
    log = cwd / "worker.log"
    with log.open("wb") as stream:
        child = subprocess.Popen(
            [sys.executable, *arguments],
            cwd=Path(sys.executable).parent,
            env=environment,
            stdout=stream,
            stderr=subprocess.STDOUT,
            creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
        )
        try:
            if os.name == "nt":
                import win32api  # type: ignore[import-untyped]
                import win32job  # type: ignore[import-untyped]

                job = win32job.CreateJobObject(None, "PredictEngine-" + uuid4().hex)
                limits = win32job.QueryInformationJobObject(
                    job, win32job.JobObjectExtendedLimitInformation
                )
                limits["BasicLimitInformation"]["LimitFlags"] = (
                    win32job.JOB_OBJECT_LIMIT_PROCESS_MEMORY
                    | win32job.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
                )
                limits["ProcessMemoryLimit"] = config.max_process_bytes
                win32job.SetInformationJobObject(
                    job, win32job.JobObjectExtendedLimitInformation, limits
                )
                process_handle = win32api.OpenProcess(0x0101, False, child.pid)
                try:
                    win32job.AssignProcessToJobObject(job, process_handle)
                finally:
                    process_handle.Close()
            observed = psutil.Process(child.pid)
            while child.poll() is None:
                if time.monotonic() - started > config.trial_timeout_seconds:
                    raise ExperimentError("RESOURCE_BUDGET_EXCEEDED")
                try:
                    # Windows virtualenv launchers delegate to descendant Python processes.
                    rss = 0
                    for process in [observed, *observed.children(recursive=True)]:
                        try:
                            rss += process.memory_info().rss
                        except psutil.NoSuchProcess:
                            continue
                    peak = max(peak, rss)
                except psutil.NoSuchProcess:
                    break
                if peak > config.max_process_bytes:
                    raise ExperimentError("RESOURCE_BUDGET_EXCEEDED")
                time.sleep(0.05)
            return_code = child.wait()
            if return_code != 0:
                result_path = cwd / "result.json"
                if result_path.is_file() and result_path.stat().st_size <= 65536:
                    payload = json.loads(result_path.read_bytes())
                    if payload.get("status") == "FATAL_CONTRACT_VIOLATION":
                        raise ExperimentError(str(payload["reason"]))
                raise ExperimentError("TRIAL_FAILED")
        finally:
            if child.poll() is None:
                child.kill()
            child.wait()
            if job is not None:
                job.Close()
    return {
        "elapsed_seconds": time.monotonic() - started,
        "peak_rss_bytes": peak,
        "threads": 1,
        "memory_enforcement": "windows_job_process_commit_and_sampled_rss"
        if os.name == "nt"
        else "sampled_rss",
    }


class PeakMemory:
    """Sample the coordinator RSS during native loading and runtime benchmarks."""

    def __init__(self) -> None:
        self.process = psutil.Process()
        self.peak = int(self.process.memory_info().rss)
        self.stopped = Event()
        self.thread = Thread(target=self._observe, daemon=True)
        self.thread.start()

    def _observe(self) -> None:
        while not self.stopped.wait(0.02):
            self.peak = max(self.peak, int(self.process.memory_info().rss))

    def stop(self) -> int:
        self.peak = max(self.peak, int(self.process.memory_info().rss))
        self.stopped.set()
        self.thread.join()
        return self.peak
