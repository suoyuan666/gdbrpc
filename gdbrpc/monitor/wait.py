# SPDX-License-Identifier: Apache-2.0
"""Client-side wait policy. No GDB imports or extra server messages."""

import time
from concurrent.futures import CancelledError, TimeoutError as FutureTimeout
from dataclasses import dataclass

from . import Activity, GDBMonitor, Snapshot, _diagnose
from .logfile import RequestTrace


@dataclass(frozen=True)
class RequestStatus:
    elapsed: float
    diagnosis: str
    activity: Activity
    trace: RequestTrace | None
    snapshot: Snapshot
    last_activity_at: float | None
    inactive_for: float | None
    execution_time: float | None

    @property
    def phase(self):
        return self.trace.phase if self.trace else "UNKNOWN"

    def __str__(self):
        cpu = self.activity.main_cpu_percent
        usage = "unknown" if cpu is None else f"{cpu:.1f}%"
        fields = [f"elapsed={self.elapsed:.2f}s"]
        if self.snapshot.pid is not None:
            fields.append(f"pid={self.snapshot.pid}")
        if self.trace:
            fields.extend((f"req={self.trace.req}", self.phase))
        if self.execution_time is not None:
            fields.append(f"execution={self.execution_time:.2f}s")
        if self.diagnosis != "UNKNOWN" or not self.trace:
            fields.append(self.diagnosis)
        if cpu is not None:
            fields.append(f"main CPU={usage}")
        if self.snapshot.process.wchan:
            fields.append(f"wchan={self.snapshot.process.wchan}")
        return " ".join(fields)


def as_monitor(source):
    if isinstance(source, GDBMonitor):
        return source
    if isinstance(source, int):
        return GDBMonitor(pid=source)
    if hasattr(source, "poll"):
        return GDBMonitor(process=source)
    return GDBMonitor(log_path=source)


def wait_for_response(future, monitor, request, timeout, on_status, stop_when):
    """Wake immediately on response. Sample on the caller thread between replies."""
    start = time.monotonic()
    deadline = None if timeout is None else start + timeout
    inactive_since = None
    last_activity_at = None
    previous = None
    previous_trace = None
    while True:
        delay = monitor.interval
        if deadline is not None:
            delay = min(delay, max(0, deadline - time.monotonic()))
        try:
            return future.result(timeout=delay)
        except FutureTimeout:
            if deadline is not None and time.monotonic() >= deadline:
                raise

        sample = monitor.sample()
        trace = sample.request(request.session_uuid, request.req_seq)
        diagnosis = monitor.diagnose()
        activity = monitor.activity()
        # Use adjacent samples for inactivity. The rolling CPU average may
        # still contain work from a previous request.
        recent = _diagnose((previous, sample), float("inf")) if previous else "UNKNOWN"
        if recent in ("MAIN_CPU_ACTIVE", "PROCESS_CPU_ACTIVE", "IO_ACTIVE") or (
            previous is not None and trace is not None and trace != previous_trace
        ):
            last_activity_at = sample.timestamp
            inactive_since = None
        elif recent == "NO_OBSERVED_ACTIVITY":
            if inactive_since is None:
                inactive_since = previous.timestamp
        else:
            inactive_since = None
        previous, previous_trace = sample, trace
        execution_time = None
        if trace and trace.started_at is not None:
            end = trace.returned_at if trace.returned else time.time()
            if end is not None:
                execution_time = max(0.0, end - trace.started_at)
        status = RequestStatus(
            time.monotonic() - start, diagnosis, activity, trace, sample, last_activity_at,
            None if inactive_since is None else sample.timestamp - inactive_since,
            execution_time,
        )
        if on_status is not None:
            on_status(status)
        if diagnosis in ("EXITED", "PID_REUSED"):
            raise ChildProcessError(f"GDB pid={sample.pid} {diagnosis}, exit={sample.returncode}")
        if stop_when is not None and stop_when(status):
            raise CancelledError(f"Stopped waiting for request {request.req_seq}")
