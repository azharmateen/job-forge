"""Web dashboard for job monitoring using Flask."""

from __future__ import annotations

import os
from pathlib import Path

from flask import Flask, jsonify, render_template, request

from .queue import JobQueue, JobStatus
from .runner import get_job_logs


def create_app(db_dir: str | None = None) -> Flask:
    """Create the Flask dashboard app."""
    template_dir = os.path.join(os.path.dirname(__file__), "templates")
    app = Flask(__name__, template_folder=template_dir)
    app.config["DB_DIR"] = db_dir

    def _get_queue() -> JobQueue:
        return JobQueue(db_dir=app.config["DB_DIR"])

    @app.route("/")
    def index():
        queue = _get_queue()
        jobs = queue.list_jobs(limit=100)
        stats = queue.get_stats()
        queue.close()
        return render_template("dashboard.html", jobs=jobs, stats=stats)

    @app.route("/api/jobs")
    def api_jobs():
        queue = _get_queue()
        status_filter = request.args.get("status")
        limit = request.args.get("limit", 50, type=int)
        jobs = queue.list_jobs(status=status_filter, limit=limit)
        queue.close()
        return jsonify(jobs)

    @app.route("/api/jobs/<job_id>")
    def api_job(job_id: str):
        queue = _get_queue()
        job = queue.get(job_id)
        queue.close()
        if not job:
            return jsonify({"error": "Job not found"}), 404
        return jsonify(job)

    @app.route("/api/jobs/<job_id>/logs")
    def api_logs(job_id: str):
        queue = _get_queue()
        stream = request.args.get("stream", "stdout")
        tail = request.args.get("tail", 100, type=int)
        try:
            output = get_job_logs(queue, job_id, stream=stream, tail=tail)
        except ValueError as e:
            queue.close()
            return jsonify({"error": str(e)}), 404
        queue.close()
        return jsonify({"job_id": job_id, "stream": stream, "output": output})

    @app.route("/api/jobs/<job_id>/retry", methods=["POST"])
    def api_retry(job_id: str):
        queue = _get_queue()
        job = queue.get(job_id)
        if not job:
            queue.close()
            return jsonify({"error": "Job not found"}), 404

        # Reset the job to pending
        queue.conn.execute(
            "UPDATE jobs SET status = 'pending', retry_count = 0, error_message = NULL WHERE id = ?",
            (job_id,),
        )
        queue.conn.commit()
        queue.close()
        return jsonify({"status": "queued", "job_id": job_id})

    @app.route("/api/jobs/<job_id>/cancel", methods=["POST"])
    def api_cancel(job_id: str):
        queue = _get_queue()
        if queue.cancel(job_id):
            queue.close()
            return jsonify({"status": "cancelled", "job_id": job_id})
        queue.close()
        return jsonify({"error": "Cannot cancel job"}), 400

    @app.route("/api/stats")
    def api_stats():
        queue = _get_queue()
        stats = queue.get_stats()
        queue.close()
        return jsonify(stats)

    return app


def run_dashboard(db_dir: str | None = None, port: int = 5555, debug: bool = False) -> None:
    """Run the dashboard web server."""
    app = create_app(db_dir=db_dir)
    app.run(host="127.0.0.1", port=port, debug=debug)
