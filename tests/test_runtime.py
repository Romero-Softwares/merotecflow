import importlib.util
import os
from datetime import datetime, timezone, timedelta
from pathlib import Path
import sys
from threading import Barrier, Event
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from autoflow import Flow, StepFailedError


def worker_pid(ctx):
    return {"pid": os.getpid(), "value": 10 / ctx["n"]}


class ParallelTests(unittest.TestCase):
    def test_concurrent_ordered_and_isolated(self):
        barrier = Barrier(2, timeout=5)

        def append(ctx):
            barrier.wait()
            ctx["items"].append(ctx["n"])

        items = []
        results = Flow().add(append).run_many(
            [{"items": items, "n": n} for n in range(2)], max_workers=2
        )
        self.assertEqual([r.get("items") for r in results], [[0], [1]])
        self.assertEqual(items, [])

    def test_process_result_and_retry_error(self):
        flow = Flow().add(worker_pid, retries=1)
        result, = flow.run_many([{"n": 2}], executor="process", max_workers=1)
        self.assertNotEqual(result.get("pid"), os.getpid())
        with self.assertRaises(StepFailedError) as failed:
            flow.run_many([{"n": 0}], executor="process", max_workers=1)
        self.assertEqual(failed.exception.attempts, 2)
        self.assertIsInstance(failed.exception.original, ZeroDivisionError)
        self.assertEqual(failed.exception.events[-1].name, "flow_failed")


@unittest.skipUnless(importlib.util.find_spec("croniter"), "requires cron extra")
class ScheduleTests(unittest.TestCase):
    def test_schedule(self):
        from autoflow.scheduler import Scheduler

        now = datetime(2026, 1, 1, tzinfo=timezone.utc)
        scheduler = Scheduler(clock=lambda: now)
        with self.assertRaises(ValueError):
            scheduler.add("bad", "61 * * * *", lambda: None)
        scheduler.add("broken", "* * * * *", lambda: 1 / 0)
        scheduler.add_flow("*/5 * * * *", Flow("ok").add(lambda ctx: 42))
        self.assertEqual(scheduler.run_pending(), {})
        now += timedelta(minutes=11)
        with self.assertLogs("autoflow.scheduler", "ERROR"):
            self.assertEqual(scheduler.run_pending()["ok"].get("_"), 42)
        self.assertEqual(scheduler.run_pending(), {})
        scheduler.remove("broken")
        scheduler.remove("ok")
        stop = Event()
        scheduler.add("stop", "* * * * *", stop.set)
        now += timedelta(minutes=1)
        scheduler.run_forever(stop)
        self.assertTrue(stop.is_set())


@unittest.skipUnless(importlib.util.find_spec("celery"), "requires queue extra")
class QueueTests(unittest.TestCase):
    def test_worker(self):
        from celery.contrib.testing.worker import start_worker
        from autoflow.queue import FlowQueue

        queue = FlowQueue("memory://", "cache+memory://")
        self.addCleanup(queue.app.close)
        queue.register(Flow("calc").add(worker_pid), queue="math")
        with self.assertRaises(TypeError):
            queue.enqueue("calc", {"x": object()})
        worker = FlowQueue("memory://", "cache+memory://")
        self.addCleanup(worker.app.close)
        worker.register(Flow("calc").add(worker_pid), queue="math")
        with start_worker(worker.app, pool="solo", queues=["math"], perform_ping_check=False):
            task = queue.enqueue("calc", {"n": 2})
            self.assertEqual(queue.result(task.id).get(timeout=10)["value"], 5)
            self.assertTrue(task.successful())
