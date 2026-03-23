"""Job runner: execute scripts/commands as background processes with output capture."""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from typing import Any

from .queue import JobQueue, JobStatus


def run_job(queue: JobQueue, job_id: str) -> dict[str, Any]:
    """Execute a single job synchronously, capturing output.

    Returns the final job state.
    """
    job = queue.get(job_id)
    if not job:
        raise ValueError(f"Job {job_id} not found")

    command = job["command"]
    command_type = job["command_type"]
    timeout = job["timeout"]

    # Prepare command
    if command_type == "python":
        cmd = [sys.executable, command]
    else:
        cmd = command  # shell=True for shell commands

    # Open log files
    stdout_path = job["stdout_path"]
    stderr_path = job["stderr_path"]

    os.makedirs(os.path.dirname(stdout_path), exist_ok=True)

    try:
        with open(stdout_path, "w") as stdout_f, open(stderr_path, "w") as stderr_f:
            process = subprocess.Popen(
                cmd,
                shell=isinstance(cmd, str),
                stdout=stdout_f,
                stderr=stderr_f,
                text=True,
                preexec_fn=os.setsid if sys.platform != "win32" else None,
            )

            # Update status to running with PID
            queue.update_status(job_id, JobStatus.RUNNING, pid=process.pid)

            try:
                exit_code = process.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                # Kill the process group
                if sys.platform != "win32":
                    os.killpg(os.getpgid(process.pid), signal.SIGTERM)
                    time.sleep(2)
                    try:
                        os.killpg(os.getpgid(process.pid), signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                else:
                    process.kill()
                exit_code = -1
                queue.update_status(
                    job_id, JobStatus.FAILED,
                    exit_code=exit_code,
                    error_message=f"Timeout after {timeout}s",
                )
                return queue.get(job_id)  # type: ignore

        if exit_code == 0:
            queue.update_status(job_id, JobStatus.COMPLETED, exit_code=0)
        else:
            # Check if we should retry
            if queue.increment_retry(job_id):
                queue.update_status(
                    job_id, JobStatus.RETRYING,
                    exit_code=exit_code,
                    error_message=f"Exit code {exit_code}, will retry",
                )
            else:
                # Read last line of stderr for error message
                error_msg = ""
                try:
                    with open(stderr_path) as f:
                        lines = f.readlines()
                        error_msg = lines[-1].strip() if lines else f"Exit code {exit_code}"
                except OSError:
                    error_msg = f"Exit code {exit_code}"

                queue.update_status(
                    job_id, JobStatus.FAILED,
                    exit_code=exit_code,
                    error_message=error_msg,
                )

    except Exception as e:
        queue.update_status(
            job_id, JobStatus.FAILED,
            exit_code=-1,
            error_message=str(e),
        )

    return queue.get(job_id)  # type: ignore


def run_background(queue: JobQueue, job_id: str) -> int:
    """Launch a job runner as a background process.

    Returns the PID of the background runner process.
    """
    cmd = [sys.executable, "-m", "job_forge.runner", "--job-id", job_id, "--db-dir", queue.db_dir]
    process = subprocess.Popen(
        cmd,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
    )
    return process.pid


def get_job_logs(queue: JobQueue, job_id: str, stream: str = "stdout", tail: int = 50) -> str:
    """Read log output for a job."""
    job = queue.get(job_id)
    if not job:
        raise ValueError(f"Job {job_id} not found")

    log_path = job["stdout_path"] if stream == "stdout" else job["stderr_path"]
    if not log_path or not os.path.isfile(log_path):
        return ""

    with open(log_path) as f:
        lines = f.readlines()

    if tail:
        lines = lines[-tail:]
    return "".join(lines)


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("--job-id", required=True)
    parser.add_argument("--db-dir", required=True)
    args = parser.parse_args()

    q = JobQueue(db_dir=args.db_dir)
    run_job(q, args.job_id)
    q.close()
