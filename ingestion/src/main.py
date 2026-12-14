"""Run the GitHub Actions collector from the command line or notebook."""

import argparse
import calendar
import logging
import os
import sys
import time
from contextlib import closing, redirect_stdout
from datetime import date, datetime, timedelta, timezone

import github_client as github
import producer
import state
from transformer import parse_time, transform_build, transform_deployment, transform_job

logger = logging.getLogger(__name__)
UTC = timezone.utc
OVERLAP = timedelta(minutes=15)
TERMINAL = {"success", "failure", "error", "inactive"}


def workflow_messages(run):
    """Keep every attempt and the original Kafka keys used by Spark."""
    run_id = run["id"]
    latest = run.get("run_attempt") or 1
    messages = []
    for attempt in range(1, latest + 1):
        source = run
        if attempt != latest:
            source, _ = github.get_workflow_run_attempt(run_id, attempt)
        build = transform_build(source)
        build["run_attempt"] = attempt
        messages.append(("builds", f"{run_id}:{attempt}", build))
    for attempt in range(1, latest + 1):
        for job in github.iter_jobs(run_id, attempt):
            messages.append(("tests", str(job["id"]), transform_job(job, run, attempt)))
    return messages


def deployment_message(deployment):
    statuses = github.get_all_statuses(deployment["id"])
    return (
        "deployments",
        str(deployment["id"]),
        transform_deployment(deployment, statuses),
    )


def publish_changes(db, messages):
    pending = [msg for msg in messages if state.needs_publishing(db, *msg)]
    if pending:
        producer.publish_messages(pending)
        # Only checkpoint after Kafka acknowledges the entire batch.
        state.remember_published(db, pending)
    return len(pending)


def scan_window(db, stream, now, lookback):
    previous = state.get_last_poll(db, stream)
    if previous and previous >= now:
        raise RuntimeError(f"{stream}: system clock did not advance")
    baseline = now - lookback
    cutoff = previous - OVERLAP if previous else baseline
    return min(baseline, cutoff), cutoff


def poll_workflows(db, now):
    state.ensure_unfinished_table(db)
    start, cutoff = scan_window(db, "workflows", now, timedelta(hours=48))
    tracked = state.list_unfinished_run_ids(db)
    runs = github.collect_runs_between(start, now)
    candidates = {}
    with db:
        for run in runs:
            if run["status"] != "completed":
                state.remember_unfinished(db, run)
            elif (
                max(parse_time(run["created_at"]), parse_time(run["updated_at"]))
                < cutoff
            ):
                continue
            candidates[run["id"]] = run
    for run_id in tracked:
        candidates[run_id] = github.fetch_run_by_id(run_id)

    delivered = 0
    for run in sorted(candidates.values(), key=lambda r: (r["created_at"], r["id"])):
        delivered += publish_changes(db, workflow_messages(run))
        with db:
            if run["status"] == "completed":
                state.forget_unfinished(db, run["id"])
            else:
                state.remember_unfinished(db, run)
    return delivered


def poll_deployments(db, now):
    state.ensure_watch_table(db)
    lookback = timedelta(days=7)
    start, _ = scan_window(db, "deployments", now, lookback)
    candidates = state.load_watched_deployments(db)
    candidates.update(github.discover_deployments(start, now))
    if len(candidates) > 150:
        raise RuntimeError("More than 150 deployments to check. Checkpoint unchanged.")
    delivered = 0
    for item in sorted(candidates.values(), key=lambda d: (d["created_at"], d["id"])):
        message = deployment_message(item)
        delivered += publish_changes(db, [message])
        latest = message[2]["latest_status"]
        with db:
            if (
                parse_time(item["created_at"]) >= now - lookback
                or latest not in TERMINAL
            ):
                state.remember_watched(db, item, latest, now)
            else:
                state.forget_watched(db, item["id"])
        time.sleep(0.2)
    return delivered


def poll_once():
    """Handle each stream independently, including its failure and recovery."""
    success = True
    for stream, collect in (
        ("workflows", poll_workflows),
        ("deployments", poll_deployments),
    ):
        try:
            now = datetime.now(UTC)
            with closing(state.open_state()) as db:
                state.ensure_polling_table(db)
                count = collect(db, now)
                with db:
                    state.record_successful_poll(db, stream, now)
            print(
                f"{stream}: {count} delivered, checkpoint {now.isoformat()}", flush=True
            )
        except Exception:
            logger.exception("%s failed. Its checkpoint was not advanced.", stream)
            success = False
    return success


def subtract_months(today, months):
    year, month = divmod(today.year * 12 + today.month - 1 - months, 12)
    return date(
        year, month + 1, min(today.day, calendar.monthrange(year, month + 1)[1])
    )


def midnight(day):
    return datetime.combine(day, datetime.min.time(), tzinfo=UTC)


def backfill(args):
    """Process complete UTC days in resumable batches without moving live checkpoints."""
    start = args.start
    batch = 0
    with closing(state.open_state()) as db:
        while start <= args.end:
            if args.max_batches and batch >= args.max_batches:
                print(f"Batch limit reached. Resume with --start {start}")
                return
            end = min(args.end, start + timedelta(days=args.batch_days - 1))
            log = state.DB_PATH.parent / f"backfill_{start}_{end}.log"
            print(f"Processing {start} through {end}. Log: {log}", flush=True)
            count = 0
            with log.open("a", encoding="utf-8") as output, redirect_stdout(output):
                day = start
                while day <= end:
                    first = midnight(day)
                    last = first + timedelta(days=1) - timedelta(microseconds=1)
                    for run in github.collect_runs_between(first, last):
                        count += publish_changes(db, workflow_messages(run))
                    day += timedelta(days=1)
                deployments = github.discover_deployments(midnight(start), last)
                for item in deployments.values():
                    count += publish_changes(db, [deployment_message(item)])
                    time.sleep(0.5)
            print(f"Messages delivered: {count}")
            start = end + timedelta(days=1)
            batch += 1


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--once", action="store_true", help="Run one incremental scan")
    mode.add_argument("--live", action="store_true", help="Repeat scans until Ctrl+C")
    mode.add_argument(
        "--backfill", action="store_true", help="Collect completed UTC days"
    )
    parser.add_argument("--start", type=date.fromisoformat)
    parser.add_argument("--end", type=date.fromisoformat)
    parser.add_argument("--batch-days", type=int)
    parser.add_argument("--max-batches", type=int)
    args = parser.parse_args(argv)
    if args.backfill:
        today = datetime.now(UTC).date()
        if not args.start:
            months = os.getenv("BACKFILL_MONTHS", "2")
            if not months.isdecimal() or not 1 <= int(months) < today.year * 12 - 12:
                parser.error("Invalid BACKFILL_MONTHS")
            args.start = subtract_months(today, int(months))
        args.end = args.end or today - timedelta(days=1)
        if not args.start <= args.end < today:
            parser.error("Use ordered, completed UTC dates")
        if args.batch_days is None:
            args.batch_days = 3
        if args.batch_days < 1 or (
            args.max_batches is not None and args.max_batches < 1
        ):
            parser.error("Batch sizes and limits must be positive")
    elif any(
        v is not None for v in (args.start, args.end, args.batch_days, args.max_batches)
    ):
        parser.error("Date and batch options require --backfill")
    if args.live:
        interval = os.getenv("POLL_INTERVAL_SECONDS", "300")
        if not interval.isdecimal() or int(interval) < 1:
            parser.error("POLL_INTERVAL_SECONDS must be positive")
        args.interval = int(interval)
    return args


def main(argv=None):
    args = parse_args(argv)
    try:
        with state.polling_lock():
            if args.backfill:
                backfill(args)
                return 0
            while True:
                started = time.monotonic()
                success = poll_once()
                if args.once:
                    return 0 if success else 1
                time.sleep(max(0, args.interval - (time.monotonic() - started)))
    except BlockingIOError:
        print("Another collector is running.", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    sys.exit(main())
