"""Offline regression tests. Run with python -m unittest discover -s ingestion/tests."""

import os
import sys
import tempfile
import unittest
from contextlib import closing, redirect_stdout
from datetime import date, datetime, timedelta
from io import StringIO
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
import main
import state


class LiveTests(unittest.TestCase):
    def test_calendar_and_interval(self):
        with patch.dict(os.environ, {}, clear=True):
            args = main.parse_args(["--live"])
            self.assertEqual(args.interval, 300)
            self.assertEqual(
                args.start, main.subtract_months(datetime.now(main.UTC).date(), 2)
            )
        self.assertEqual(main.subtract_months(date(2024, 4, 30), 2), date(2024, 2, 29))

    def test_interrupted_history(self):
        start = main.midnight(datetime.now(main.UTC).date() - timedelta(days=6))
        retry_day = start + timedelta(days=2)
        with (
            tempfile.TemporaryDirectory() as directory,
            patch.object(state, "DB_PATH", Path(directory) / "collector.db"),
            patch.object(main.github, "collect_runs_between") as runs,
            patch.object(main.github, "discover_deployments", return_value={}) as deps,
            patch.object(main.github, "iter_jobs", return_value=[]),
            patch.object(main.producer, "publish_messages") as send,
            redirect_stdout(StringIO()),
        ):
            stamp = retry_day.isoformat()
            run = {
                "id": 1,
                "created_at": stamp,
                "updated_at": stamp,
                "status": "completed",
            }
            runs.side_effect = [[], [], [run]]
            send.side_effect = RuntimeError("Kafka unavailable")
            with self.assertLogs(main.logger, level="ERROR"):
                self.assertFalse(main.poll_once(start))
            self.assertEqual(runs.call_args_list[0].args[0], start)
            self.assertEqual(deps.call_args.args[0], start)
            with closing(state.open_state()) as db:
                self.assertEqual(state.get_last_poll(db, "workflows"), retry_day)
                self.assertIsNotNone(state.get_last_poll(db, "deployments"))
                self.assertEqual(
                    db.execute("SELECT count(*) FROM published_events").fetchone()[0], 0
                )

            runs.reset_mock()
            runs.side_effect = lambda first, last: (
                [run] if first <= retry_day <= last else []
            )
            send.side_effect = None
            self.assertTrue(main.poll_once(start))
            self.assertEqual(runs.call_args_list[0].args[0], retry_day)
            self.assertEqual(send.call_count, 2)
            runs.reset_mock()
            self.assertTrue(main.poll_once(start))
            self.assertEqual(runs.call_count, 1)
            self.assertEqual(send.call_count, 2)
