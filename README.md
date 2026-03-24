# Job Forge

[![Built with Claude Code](https://img.shields.io/badge/Built%20with-Claude%20Code-blue?logo=anthropic&logoColor=white)](https://claude.ai/code)


**Run background jobs, queue tasks, schedule recurring work, and monitor everything from a web dashboard.** No Redis, no Celery, no infrastructure -- just SQLite and Python.

```
$ job-forge run "python train.py --epochs 100"
Job queued: a3f8b2c1d4e5 (PID: 42891)
  Command: python train.py --epochs 100
  View: job-forge logs a3f8b2c1d4e5

$ job-forge status
  Total:     12
  Pending:   2
  Running:   1
  Completed: 8
  Failed:    1

$ job-forge dashboard
Job Forge Dashboard at http://127.0.0.1:5555
```

## Why Job Forge?

- **Zero infrastructure** - SQLite-backed queue, no Redis/RabbitMQ needed
- **Background execution** - fire and forget, check results later
- **Retries with backoff** - configurable max retries and delay
- **Priority queue** - critical jobs run first
- **Dependency chains** - "run B after A succeeds"
- **Cron scheduling** - recurring jobs with standard cron expressions
- **Web dashboard** - real-time job status, log viewer, retry button
- **Timeout detection** - automatically kills hung processes

## Install

```bash
pip install job-forge
```

## Quick Start

```bash
# Run a command in background
job-forge run "make build"

# Run with options
job-forge run "pytest -x" --name tests --priority 10 --timeout 600

# Run in foreground
job-forge run "echo hello" --fg

# Queue without running
job-forge queue add "python etl.py" --name etl
job-forge queue add "python report.py" --depends-on <etl-job-id>

# Schedule recurring
job-forge queue add "python backup.py" --cron "0 2 * * *"

# Monitor
job-forge status
job-forge logs <job-id> -f
job-forge dashboard
```

## Commands

| Command | Description |
|---------|-------------|
| `job-forge run <cmd>` | Run a job (background by default) |
| `job-forge queue add <cmd>` | Add to queue without running |
| `job-forge queue list [-s status]` | List queued jobs |
| `job-forge status` | Queue statistics |
| `job-forge logs <id> [-f]` | View/follow job logs |
| `job-forge retry <id>` | Retry a failed job |
| `job-forge dashboard [-p port]` | Launch web dashboard |

## Dashboard

The web dashboard at `http://127.0.0.1:5555` shows:

- Real-time job status with color-coded badges
- Queue statistics (pending, running, completed, failed)
- Log viewer with stdout/stderr toggle
- Retry and cancel buttons
- Auto-refresh every 5 seconds

## License

MIT
