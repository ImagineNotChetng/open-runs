from datetime import datetime


def parse_time(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def calculate_duration(started_at, completed_at):

    if not started_at or not completed_at:
        return None

    # PARSE ISO 8601 TIMESTAMPS (NORMALIZE "Z" TO "+00:00")
    start = parse_time(started_at)

    end = parse_time(completed_at)

    duration = (end - start).total_seconds()

    if duration < 0:
        return None

    return int(duration)


def transform_build(run):

    return {
        "run_id": run["id"],
        "workflow": run.get("name") or run.get("path") or str(run.get("workflow_id") or "Unnamed"),
        "run_attempt": run.get("run_attempt", 1),
        "event": run.get("event"),
        "branch": run.get("head_branch"),
        "head_sha": run.get("head_sha"),
        "status": run.get("status"),
        "conclusion": run.get("conclusion"),
        "created_at": run.get("created_at"),
        "started_at": run.get("run_started_at"),
        "updated_at": run.get("updated_at"),
        "duration_s": None,
    }


def transform_job(job, run, attempt_number=None):

    started_at = job.get("started_at")
    completed_at = job.get("completed_at")

    duration = None

    if job.get("status") == "completed" and job.get("conclusion") != "skipped":
        duration = calculate_duration(started_at, completed_at)

    return {
        "job_id": job["id"],
        "run_id": run["id"],
        "run_attempt": (
            attempt_number if attempt_number is not None else run.get("run_attempt", 1)
        ),
        "head_sha": run.get("head_sha"),
        "job_name": job.get("name") or "Unnamed job",
        "status": job.get("status"),
        "conclusion": job.get("conclusion"),
        "started_at": started_at,
        "completed_at": completed_at,
        "duration_s": duration,
    }


def transform_deployment(deployment, statuses):

    ordered = sorted(
        statuses, key=lambda s: (s.get("created_at") or "", s.get("id") or 0)
    )

    latest = ordered[-1] if ordered else None

    status_history = [
        {
            "status_id": status.get("id"),
            "state": status.get("state"),
            "created_at": status.get("created_at"),
        }
        for status in ordered
    ]

    return {
        "deployment_id": deployment["id"],
        "environment": deployment.get("environment"),
        "production_environment": deployment.get("production_environment"),
        "ref": deployment.get("ref"),
        "sha": deployment.get("sha"),
        "created_at": deployment.get("created_at"),
        "updated_at": deployment.get("updated_at"),
        "latest_status": (latest.get("state") if latest else None),
        "latest_status_at": (latest.get("created_at") if latest else None),
        "status_history": status_history,
    }
