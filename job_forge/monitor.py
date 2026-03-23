"""Monitor: check running jobs, detect hung processes, kill and mark as failed."""

from __future__ import annotations

import os
import signal
import sys
from datetime import datetime, timezone, timedelta
from typing import Any

from .queue import JobQueue, JobStatus


def check_running_jobs(queue: JobQueue) -> list[dict[str, Any]]:
    """Check all running jobs and detect issues.

    Returns list of problematic jobs with diagnostic info.
    """
    running = queue.list_jobs(status=JobStatus.RUNNING)
    issues = []

    for job in running:
        pid = job.get("pid")
        timeout = job.get("timeout", 300)
        started_at = job.get("started_at")

        issue: dict[str, Any] = {"job_id": job["id"], "name": job["name"]}

        # Check if process is still alive
        if pid:
            if not _is_process_alive(pid):
                issue["problem"] = "process_dead"
                issue["detail"] = f"PID {pid} is no longer running"
                issues.append(issue)
                continue

        # Check for timeout
        if started_at:
            started = datetime.fromisoformat(started_at)
            if started.tzinfo is None:
                started = started.replace(tzinfo=timezone.utc)
            elapsed = (datetime.now(timezone.utc) - started).total_seconds()
            if elapsed > timeout:
                issue["problem"] = "timeout"
                issue["detail"] = f"Running for {elapsed:.0f}s (timeout: {timeout}s)"
                issue["elapsed"] = elapsed
                issues.append(issue)

    return issues


def kill_hung_jobs(queue: JobQueue) -> list[str]:
    """Kill jobs that have exceeded their timeout.

    Returns list of killed job IDs.
    """
    issues = check_running_jobs(queue)
    killed = []

    for issue in issues:
        job_id = issue["job_id"]
        job = queue.get(job_id)
        if not job:
            continue

        pid = job.get("pid")
        problem = issue.get("problem")

        if problem == "timeout" and pid:
            # Try graceful kill first
            _kill_process(pid)
            queue.update_status(
                job_id, JobStatus.FAILED,
                exit_code=-1,
                error_message=f"Killed: {issue.get('detail', 'timeout')}",
            )
            killed.append(job_id)
        elif problem == "process_dead":
            # Process died without updating status
            queue.update_status(
                job_id, JobStatus.FAILED,
                exit_code=-1,
                error_message="Process died unexpectedly",
            )
            killed.append(job_id)

    return killed


def get_system_info() -> dict[str, Any]:
    """Get system resource info relevant to job running."""
    import shutil

    info: dict[str, Any] = {
        "platform": sys.platform,
        "python": sys.version,
    }

    # Disk space
    usage = shutil.disk_usage("/")
    info["disk_total_gb"] = round(usage.total / (1024**3), 1)
    info["disk_free_gb"] = round(usage.free / (1024**3), 1)

    # CPU count
    info["cpu_count"] = os.cpu_count()

    return info


def _is_process_alive(pid: int) -> bool:
    """Check if a process with the given PID is alive."""
    try:
        os.kill(pid, 0)  # Signal 0 = test existence
        return True
    except OSError:
        return False


def _kill_process(pid: int) -> None:
    """Kill a process gracefully, then forcefully."""
    try:
        if sys.platform != "win32":
            os.killpg(os.getpgid(pid), signal.SIGTERM)
        else:
            os.kill(pid, signal.SIGTERM)
    except (OSError, ProcessLookupError):
        return

    # Wait a bit then force kill
    import time
    time.sleep(2)

    try:
        if sys.platform != "win32":
            os.killpg(os.getpgid(pid), signal.SIGKILL)
        else:
            os.kill(pid, signal.SIGKILL)
    except (OSError, ProcessLookupError):
        pass
