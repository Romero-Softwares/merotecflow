"""Single-owner, minute-resolution UTC scheduler."""

from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime, timezone
import logging
from threading import Event
from typing import Any, Callable, Optional

from croniter import croniter

from .core import Flow


@dataclass
class _Job:
    expression: str
    callback: Callable[[], Any]
    due: datetime


class Scheduler:
    """Register jobs before starting the loop. Missed runs are coalesced."""

    def __init__(self, *, clock=lambda: datetime.now(timezone.utc)):
        self._clock = clock
        self._jobs = {}

    def _now(self):
        now = self._clock()
        if now.utcoffset() is None:
            raise ValueError("clock must return a timezone-aware datetime")
        return now.astimezone(timezone.utc)

    def add(self, name: str, expression: str, callback: Callable[[], Any]) -> datetime:
        if not name or name in self._jobs:
            raise ValueError("job name must be nonempty and unique")
        if not callable(callback):
            raise TypeError("callback must be callable")
        if len(expression.split()) != 5:
            raise ValueError("expected five cron fields")
        due = croniter(expression, self._now()).get_next(datetime)
        self._jobs[name] = _Job(expression, callback, due)
        return due

    def add_flow(self, expression: str, flow: Flow, initial=None) -> datetime:
        snapshot = deepcopy(initial)
        return self.add(flow.name, expression, lambda: flow.run(deepcopy(snapshot)))

    def remove(self, name: str) -> None:
        del self._jobs[name]

    def run_pending(self):
        """Return successful results by job name and log individual failures."""
        now = self._now()
        results = {}
        for name, job in list(self._jobs.items()):
            if job.due > now or self._jobs.get(name) is not job:
                continue
            job.due = croniter(job.expression, now).get_next(datetime)
            try:
                results[name] = job.callback()
            except Exception:
                logging.getLogger(__name__).exception("Scheduled job %s failed", name)
        return results

    def run_forever(self, stop: Optional[Event] = None) -> None:
        stop = stop or Event()
        while not stop.is_set():
            self.run_pending()
            stop.wait(1)
