"""Scheduler: cron-like scheduling for recurring jobs and dependency chains."""

from __future__ import annotations

import time
import threading
from datetime import datetime, timezone, timedelta
from typing import Any

from .queue import JobQueue, JobStatus
from .runner import run_job


def parse_cron(expr: str) -> dict[str, Any]:
    """Parse a simple cron expression: 'minute hour day month weekday'.

    Supports: *, */N, N, N-M, N,M
    Returns dict with sets of valid values for each field.
    """
    fields = expr.strip().split()
    if len(fields) != 5:
        raise ValueError(f"Invalid cron expression: {expr}. Expected 5 fields.")

    names = ["minute", "hour", "day", "month", "weekday"]
    ranges = [(0, 59), (0, 23), (1, 31), (1, 12), (0, 6)]
    result: dict[str, set[int]] = {}

    for name, field, (low, high) in zip(names, fields, ranges):
        values: set[int] = set()
        for part in field.split(","):
            if part == "*":
                values = set(range(low, high + 1))
                break
            elif part.startswith("*/"):
                step = int(part[2:])
                values.update(range(low, high + 1, step))
            elif "-" in part:
                start, end = part.split("-", 1)
                values.update(range(int(start), int(end) + 1))
            else:
                values.add(int(part))
        result[name] = values

    return result


def matches_cron(cron: dict[str, set[int]], dt: datetime) -> bool:
    """Check if a datetime matches the parsed cron schedule."""
    return (
        dt.minute in cron["minute"]
        and dt.hour in cron["hour"]
        and dt.day in cron["day"]
        and dt.month in cron["month"]
        and dt.weekday() in cron["weekday"]
    )


def next_cron_time(cron_expr: str, after: datetime | None = None) -> datetime:
    """Calculate the next time a cron expression will fire."""
    cron = parse_cron(cron_expr)
    dt = after or datetime.now(timezone.utc)
    dt = dt.replace(second=0, microsecond=0) + timedelta(minutes=1)

    # Search forward up to 1 year
    max_iterations = 525960  # ~365.25 days in minutes
    for _ in range(max_iterations):
        if matches_cron(cron, dt):
            return dt
        dt += timedelta(minutes=1)

    raise ValueError(f"No matching time found for cron expression: {cron_expr}")


class Scheduler:
    """Background scheduler that processes the job queue."""

    def __init__(self, queue: JobQueue, poll_interval: float = 2.0):
        self.queue = queue
        self.poll_interval = poll_interval
        self._running = False
        self._thread: threading.Thread | None = None

    def start(self, background: bool = True) -> None:
        """Start the scheduler loop."""
        self._running = True
        if background:
            self._thread = threading.Thread(target=self._loop, daemon=True)
            self._thread.start()
        else:
            self._loop()

    def stop(self) -> None:
        """Stop the scheduler."""
        self._running = False
        if self._thread:
            self._thread.join(timeout=5)

    def _loop(self) -> None:
        """Main scheduler loop."""
        while self._running:
            try:
                self._process_retries()
                self._process_cron_jobs()
                self._run_next()
            except Exception:
                pass  # Keep running even on errors
            time.sleep(self.poll_interval)

    def _run_next(self) -> None:
        """Pick up and run the next pending job."""
        job = self.queue.next_pending()
        if not job:
            return
        run_job(self.queue, job["id"])

    def _process_retries(self) -> None:
        """Re-queue jobs that are in retrying state and ready."""
        jobs = self.queue.list_jobs(status=JobStatus.RETRYING)
        now = datetime.now(timezone.utc)

        for job in jobs:
            completed = job.get("completed_at")
            if completed:
                completed_dt = datetime.fromisoformat(completed)
                if completed_dt.tzinfo is None:
                    completed_dt = completed_dt.replace(tzinfo=timezone.utc)
                delay = timedelta(seconds=job["retry_delay"])
                if now >= completed_dt + delay:
                    self.queue.update_status(job["id"], JobStatus.PENDING)

    def _process_cron_jobs(self) -> None:
        """Check for cron jobs that need to run."""
        jobs = self.queue.list_jobs(status=JobStatus.COMPLETED)
        now = datetime.now(timezone.utc)

        for job in jobs:
            if not job.get("cron_expr"):
                continue

            next_run = job.get("next_run_at")
            if next_run:
                next_dt = datetime.fromisoformat(next_run)
                if next_dt.tzinfo is None:
                    next_dt = next_dt.replace(tzinfo=timezone.utc)
                if now < next_dt:
                    continue

            # Create a new job instance for the next run
            new_id = self.queue.add(
                command=job["command"],
                name=job["name"],
                command_type=job["command_type"],
                priority=job["priority"],
                max_retries=job["max_retries"],
                retry_delay=job["retry_delay"],
                timeout=job["timeout"],
                cron_expr=job["cron_expr"],
            )

            # Calculate next run
            try:
                next_time = next_cron_time(job["cron_expr"], after=now)
                self.queue.conn.execute(
                    "UPDATE jobs SET next_run_at = ? WHERE id = ?",
                    (next_time.isoformat(), new_id),
                )
                self.queue.conn.commit()
            except ValueError:
                pass
