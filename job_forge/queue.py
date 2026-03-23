"""Job queue: SQLite-backed FIFO queue with priority, retries, and status tracking."""

from __future__ import annotations

import os
import sqlite3
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any


class JobStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    RETRYING = "retrying"
    CANCELLED = "cancelled"


class Priority(int, Enum):
    LOW = 0
    NORMAL = 5
    HIGH = 10
    CRITICAL = 20


DEFAULT_DB_DIR = os.path.join(
    os.environ.get("XDG_DATA_HOME", os.path.expanduser("~/.local/share")),
    "job-forge",
)


class JobQueue:
    """SQLite-backed job queue with priority and retry support."""

    def __init__(self, db_dir: str | None = None):
        self.db_dir = db_dir or DEFAULT_DB_DIR
        Path(self.db_dir).mkdir(parents=True, exist_ok=True)
        self.db_path = os.path.join(self.db_dir, "jobs.db")
        self.conn = sqlite3.connect(self.db_path)
        self.conn.row_factory = sqlite3.Row
        self._init_db()

    def _init_db(self) -> None:
        self.conn.executescript("""
            CREATE TABLE IF NOT EXISTS jobs (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                command TEXT NOT NULL,
                command_type TEXT DEFAULT 'shell',
                status TEXT DEFAULT 'pending',
                priority INTEGER DEFAULT 5,
                max_retries INTEGER DEFAULT 3,
                retry_count INTEGER DEFAULT 0,
                retry_delay INTEGER DEFAULT 5,
                timeout INTEGER DEFAULT 300,
                created_at TEXT NOT NULL,
                started_at TEXT DEFAULT NULL,
                completed_at TEXT DEFAULT NULL,
                pid INTEGER DEFAULT NULL,
                exit_code INTEGER DEFAULT NULL,
                stdout_path TEXT DEFAULT NULL,
                stderr_path TEXT DEFAULT NULL,
                depends_on TEXT DEFAULT NULL,
                cron_expr TEXT DEFAULT NULL,
                next_run_at TEXT DEFAULT NULL,
                error_message TEXT DEFAULT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_jobs_status ON jobs(status);
            CREATE INDEX IF NOT EXISTS idx_jobs_priority ON jobs(priority DESC);
            CREATE INDEX IF NOT EXISTS idx_jobs_next_run ON jobs(next_run_at);
        """)
        self.conn.commit()

    def add(
        self,
        command: str,
        name: str | None = None,
        command_type: str = "shell",
        priority: int = Priority.NORMAL,
        max_retries: int = 3,
        retry_delay: int = 5,
        timeout: int = 300,
        depends_on: str | None = None,
        cron_expr: str | None = None,
    ) -> str:
        """Add a job to the queue. Returns job ID."""
        import uuid

        job_id = uuid.uuid4().hex[:12]
        now = datetime.now(timezone.utc).isoformat()
        job_name = name or command.split()[0] if command else "unnamed"

        # Create log directory for this job
        log_dir = os.path.join(self.db_dir, "logs", job_id)
        Path(log_dir).mkdir(parents=True, exist_ok=True)

        self.conn.execute(
            """INSERT INTO jobs (id, name, command, command_type, priority, max_retries,
                               retry_delay, timeout, depends_on, cron_expr, created_at,
                               stdout_path, stderr_path)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                job_id, job_name, command, command_type, priority,
                max_retries, retry_delay, timeout, depends_on, cron_expr, now,
                os.path.join(log_dir, "stdout.log"),
                os.path.join(log_dir, "stderr.log"),
            ),
        )
        self.conn.commit()
        return job_id

    def get(self, job_id: str) -> dict[str, Any] | None:
        """Get a job by ID."""
        row = self.conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        return dict(row) if row else None

    def next_pending(self) -> dict[str, Any] | None:
        """Get the next pending job (highest priority, oldest first).

        Respects dependencies: won't return a job whose depends_on job hasn't completed.
        """
        rows = self.conn.execute(
            """SELECT * FROM jobs WHERE status = 'pending'
               ORDER BY priority DESC, created_at ASC"""
        ).fetchall()

        for row in rows:
            job = dict(row)
            # Check dependency
            if job["depends_on"]:
                dep = self.get(job["depends_on"])
                if dep and dep["status"] != JobStatus.COMPLETED:
                    continue  # Skip, dependency not met
            return job

        return None

    def update_status(
        self,
        job_id: str,
        status: str,
        pid: int | None = None,
        exit_code: int | None = None,
        error_message: str | None = None,
    ) -> None:
        """Update a job's status and related fields."""
        now = datetime.now(timezone.utc).isoformat()
        updates: dict[str, Any] = {"status": status}

        if status == JobStatus.RUNNING:
            updates["started_at"] = now
            if pid is not None:
                updates["pid"] = pid
        elif status in (JobStatus.COMPLETED, JobStatus.FAILED, JobStatus.CANCELLED):
            updates["completed_at"] = now
            updates["pid"] = None
            if exit_code is not None:
                updates["exit_code"] = exit_code
            if error_message:
                updates["error_message"] = error_message

        set_clause = ", ".join(f"{k} = ?" for k in updates)
        values = list(updates.values()) + [job_id]
        self.conn.execute(f"UPDATE jobs SET {set_clause} WHERE id = ?", values)
        self.conn.commit()

    def increment_retry(self, job_id: str) -> bool:
        """Increment retry count. Returns True if retries remain."""
        job = self.get(job_id)
        if not job:
            return False

        new_count = job["retry_count"] + 1
        if new_count > job["max_retries"]:
            return False

        self.conn.execute(
            "UPDATE jobs SET retry_count = ?, status = 'pending' WHERE id = ?",
            (new_count, job_id),
        )
        self.conn.commit()
        return True

    def list_jobs(
        self,
        status: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        """List jobs with optional status filter."""
        query = "SELECT * FROM jobs"
        params: list[Any] = []
        if status:
            query += " WHERE status = ?"
            params.append(status)
        query += " ORDER BY created_at DESC LIMIT ?"
        params.append(limit)

        rows = self.conn.execute(query, params).fetchall()
        return [dict(row) for row in rows]

    def get_stats(self) -> dict[str, int]:
        """Get job count by status."""
        rows = self.conn.execute(
            "SELECT status, COUNT(*) as count FROM jobs GROUP BY status"
        ).fetchall()
        stats = {s.value: 0 for s in JobStatus}
        for row in rows:
            stats[row["status"]] = row["count"]
        stats["total"] = sum(stats.values())
        return stats

    def cancel(self, job_id: str) -> bool:
        """Cancel a pending job."""
        job = self.get(job_id)
        if not job or job["status"] not in (JobStatus.PENDING, JobStatus.RETRYING):
            return False
        self.update_status(job_id, JobStatus.CANCELLED)
        return True

    def cleanup(self, keep_days: int = 7) -> int:
        """Remove old completed/failed jobs."""
        from datetime import timedelta
        cutoff = (datetime.now(timezone.utc) - timedelta(days=keep_days)).isoformat()
        cursor = self.conn.execute(
            "DELETE FROM jobs WHERE status IN ('completed', 'failed', 'cancelled') AND completed_at < ?",
            (cutoff,),
        )
        self.conn.commit()
        return cursor.rowcount

    def close(self) -> None:
        self.conn.close()
