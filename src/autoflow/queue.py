"""Optional Celery adapter. Flow code stays on the worker."""

import json

from celery import Celery

from .core import Flow
from .errors import StepFailedError


class FlowQueue:
    """Register the same named flows on producers and workers."""

    def __init__(self, broker: str, backend: str, *, namespace: str = "autoflow"):
        if not broker or not backend or not namespace:
            raise ValueError("broker, backend and namespace are required")
        self.app = Celery(namespace, broker=broker, backend=backend, set_as_current=False)
        self.app.conf.update(
            accept_content=["json"],
            task_serializer="json",
            result_serializer="json",
            task_track_started=True,
            task_default_queue=namespace,
            worker_prefetch_multiplier=1,
        )
        self._tasks = {}

    def register(self, flow: Flow, *, queue: str = "default") -> None:
        if flow.name in self._tasks or not queue:
            raise ValueError("flow name must be unique and queue must be nonempty")

        @self.app.task(
            name=f"{self.app.main}.{flow.name}", shared=False, lazy=False, acks_late=True
        )
        def execute(initial):
            try:
                context = flow.run(initial).context
            except StepFailedError as exc:
                # Avoid transporting the event graph or arbitrary exception types.
                raise RuntimeError(str(exc)) from None
            json.dumps(context, allow_nan=False)
            return context

        self._tasks[flow.name] = execute, queue

    def enqueue(self, name: str, initial=None, *, countdown: int = 0):
        """Return a Celery AsyncResult with the task id."""
        if countdown < 0:
            raise ValueError("countdown must be nonnegative")
        task, queue = self._tasks[name]
        payload = {} if initial is None else dict(initial)
        json.dumps(payload, allow_nan=False)
        return task.apply_async(args=(payload,), queue=queue, countdown=countdown)

    def result(self, task_id: str):
        return self.app.AsyncResult(task_id)

    def cancel(self, task_id: str) -> None:
        """Request revocation without killing an already running worker."""
        self.result(task_id).revoke(terminate=False)
