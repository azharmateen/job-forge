"""Job Forge CLI - Local background job runner."""

from __future__ import annotations

import sys

import click
from rich.console import Console
from rich.table import Table

from . import __version__
from .queue import JobQueue, JobStatus, Priority

console = Console()


@click.group()
@click.version_option(__version__, prog_name="job-forge")
@click.option("--db-dir", default=None, envvar="JOB_FORGE_DB", help="Path to job database directory.")
@click.pass_context
def cli(ctx: click.Context, db_dir: str | None) -> None:
    """Job Forge - Local background job runner with queues and retries.

    Run scripts, queue jobs, schedule recurring tasks, and monitor
    everything from a web dashboard.
    """
    ctx.ensure_object(dict)
    ctx.obj["db_dir"] = db_dir


@cli.command()
@click.argument("command")
@click.option("--name", "-n", default=None, help="Job name.")
@click.option("--type", "cmd_type", default="shell", type=click.Choice(["shell", "python"]), help="Command type.")
@click.option("--priority", "-p", default=5, type=int, help="Priority (0=low, 5=normal, 10=high, 20=critical).")
@click.option("--timeout", "-t", default=300, type=int, help="Timeout in seconds.")
@click.option("--retries", "-r", default=3, type=int, help="Max retries.")
@click.option("--bg/--fg", "background", default=True, help="Run in background (default) or foreground.")
@click.pass_context
def run(ctx: click.Context, command: str, name: str | None, cmd_type: str,
        priority: int, timeout: int, retries: int, background: bool) -> None:
    """Run a command as a job.

    Examples:

        job-forge run "python train.py --epochs 100"

        job-forge run "make build" --name build --priority 10

        job-forge run "pytest" --fg
    """
    queue = JobQueue(db_dir=ctx.obj["db_dir"])
    job_id = queue.add(
        command=command,
        name=name,
        command_type=cmd_type,
        priority=priority,
        timeout=timeout,
        max_retries=retries,
    )

    if background:
        from .runner import run_background
        pid = run_background(queue, job_id)
        console.print(f"[green]Job queued:[/] {job_id} (PID: {pid})")
        console.print(f"  Command: {command}")
        console.print(f"  View: job-forge logs {job_id}")
    else:
        console.print(f"[blue]Running job {job_id}...[/]")
        from .runner import run_job
        result = run_job(queue, job_id)
        status_color = "green" if result["status"] == "completed" else "red"
        console.print(f"[{status_color}]Status: {result['status']}[/]")
        if result.get("error_message"):
            console.print(f"  Error: {result['error_message']}")

    queue.close()


@cli.group(name="queue")
def queue_group() -> None:
    """Manage the job queue."""
    pass


@queue_group.command(name="add")
@click.argument("command")
@click.option("--name", "-n", default=None, help="Job name.")
@click.option("--priority", "-p", default=5, type=int, help="Priority level.")
@click.option("--depends-on", default=None, help="Job ID this depends on.")
@click.option("--cron", default=None, help="Cron expression for recurring (e.g. '*/5 * * * *').")
@click.pass_context
def queue_add(ctx: click.Context, command: str, name: str | None,
              priority: int, depends_on: str | None, cron: str | None) -> None:
    """Add a job to the queue without running it immediately."""
    queue = JobQueue(db_dir=ctx.obj["db_dir"])
    job_id = queue.add(
        command=command,
        name=name,
        priority=priority,
        depends_on=depends_on,
        cron_expr=cron,
    )
    console.print(f"[green]Queued:[/] {job_id}")
    if depends_on:
        console.print(f"  Depends on: {depends_on}")
    if cron:
        console.print(f"  Schedule: {cron}")
    queue.close()


@queue_group.command(name="list")
@click.option("--status", "-s", default=None, help="Filter by status.")
@click.option("--limit", "-l", default=50, type=int, help="Max results.")
@click.pass_context
def queue_list(ctx: click.Context, status: str | None, limit: int) -> None:
    """List jobs in the queue."""
    queue = JobQueue(db_dir=ctx.obj["db_dir"])
    jobs = queue.list_jobs(status=status, limit=limit)
    queue.close()

    if not jobs:
        console.print("[yellow]No jobs found.[/]")
        return

    table = Table(title="Job Queue")
    table.add_column("ID", style="cyan", no_wrap=True)
    table.add_column("Name", style="white")
    table.add_column("Status")
    table.add_column("Pri", justify="right")
    table.add_column("Retries", justify="center")
    table.add_column("Created", style="dim")

    status_colors = {
        "pending": "yellow",
        "running": "blue",
        "completed": "green",
        "failed": "red",
        "cancelled": "dim",
        "retrying": "magenta",
    }

    for job in jobs:
        color = status_colors.get(job["status"], "white")
        table.add_row(
            job["id"],
            job["name"][:30],
            f"[{color}]{job['status']}[/]",
            str(job["priority"]),
            f"{job['retry_count']}/{job['max_retries']}",
            job["created_at"][:19] if job["created_at"] else "",
        )

    console.print(table)


@cli.command()
@click.pass_context
def status(ctx: click.Context) -> None:
    """Show queue statistics."""
    queue = JobQueue(db_dir=ctx.obj["db_dir"])
    stats = queue.get_stats()
    queue.close()

    console.print("\n[bold]Job Forge Status[/]\n")
    console.print(f"  Total:     {stats.get('total', 0)}")
    console.print(f"  [yellow]Pending:   {stats.get('pending', 0)}[/]")
    console.print(f"  [blue]Running:   {stats.get('running', 0)}[/]")
    console.print(f"  [green]Completed: {stats.get('completed', 0)}[/]")
    console.print(f"  [red]Failed:    {stats.get('failed', 0)}[/]")
    console.print(f"  [dim]Cancelled: {stats.get('cancelled', 0)}[/]")
    console.print()


@cli.command()
@click.argument("job_id")
@click.option("--stream", "-s", default="stdout", type=click.Choice(["stdout", "stderr"]))
@click.option("--tail", "-n", default=50, type=int, help="Number of lines.")
@click.option("--follow", "-f", is_flag=True, help="Follow log output.")
@click.pass_context
def logs(ctx: click.Context, job_id: str, stream: str, tail: int, follow: bool) -> None:
    """View logs for a job."""
    from .runner import get_job_logs

    queue = JobQueue(db_dir=ctx.obj["db_dir"])

    if follow:
        import time
        last_len = 0
        try:
            while True:
                output = get_job_logs(queue, job_id, stream=stream, tail=0)
                if len(output) > last_len:
                    sys.stdout.write(output[last_len:])
                    sys.stdout.flush()
                    last_len = len(output)
                # Check if job finished
                job = queue.get(job_id)
                if job and job["status"] in ("completed", "failed", "cancelled"):
                    break
                time.sleep(0.5)
        except KeyboardInterrupt:
            pass
    else:
        try:
            output = get_job_logs(queue, job_id, stream=stream, tail=tail)
            if output:
                click.echo(output)
            else:
                console.print("[yellow]No logs yet.[/]")
        except ValueError as e:
            console.print(f"[red]{e}[/]")
            sys.exit(1)

    queue.close()


@cli.command()
@click.argument("job_id")
@click.pass_context
def retry(ctx: click.Context, job_id: str) -> None:
    """Retry a failed job."""
    queue = JobQueue(db_dir=ctx.obj["db_dir"])
    job = queue.get(job_id)

    if not job:
        console.print(f"[red]Job {job_id} not found.[/]")
        queue.close()
        sys.exit(1)

    if job["status"] not in ("failed", "cancelled"):
        console.print(f"[red]Can only retry failed/cancelled jobs (current: {job['status']}).[/]")
        queue.close()
        sys.exit(1)

    # Reset to pending
    queue.conn.execute(
        "UPDATE jobs SET status = 'pending', retry_count = 0, error_message = NULL WHERE id = ?",
        (job_id,),
    )
    queue.conn.commit()

    from .runner import run_background
    pid = run_background(queue, job_id)
    console.print(f"[green]Retrying job {job_id}[/] (PID: {pid})")
    queue.close()


@cli.command()
@click.option("--port", "-p", default=5555, type=int, help="Dashboard port.")
@click.option("--debug", is_flag=True, help="Enable debug mode.")
@click.pass_context
def dashboard(ctx: click.Context, port: int, debug: bool) -> None:
    """Launch the web monitoring dashboard."""
    from .dashboard import run_dashboard

    console.print(f"[bold blue]Job Forge Dashboard[/] at http://127.0.0.1:{port}")
    run_dashboard(db_dir=ctx.obj["db_dir"], port=port, debug=debug)


if __name__ == "__main__":
    cli()
