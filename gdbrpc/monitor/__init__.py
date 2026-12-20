# SPDX-License-Identifier: Apache-2.0
"""Passive GDB monitoring. No RPC connection or GDB Python API required."""

import logging
import math
import sys
import threading
import time
from collections import deque
from dataclasses import dataclass
from subprocess import Popen

from .logfile import LogObserver, RequestTrace
from .procfs import ProcessSample, ProcfsObserver


@dataclass(frozen=True)
class Snapshot:
    timestamp: float
    pid: int | None
    returncode: int | None
    process: ProcessSample
    requests: tuple[RequestTrace, ...] | None

    def request(self, session, req):
        return next((r for r in self.requests or ()
                     if (r.session, r.req) == (session, req)), None)


@dataclass(frozen=True)
class Activity:
    seconds: float = 0
    cpu_percent: float | None = None
    main_cpu_percent: float | None = None
    rchar_per_second: float | None = None
    wchar_per_second: float | None = None
    read_bytes_per_second: float | None = None
    write_bytes_per_second: float | None = None


def _activity(samples, window):
    if len(samples) < 2:
        return Activity()
    last = samples[-1]
    first = next(s for s in samples if last.timestamp - s.timestamp <= window)
    seconds = last.timestamp - first.timestamp
    if seconds <= 0:
        return Activity()

    def rate(field, scale=1):
        before = getattr(first.process, field)
        after = getattr(last.process, field)
        if before is None or after is None or after < before:
            return None
        return scale * (after - before) / seconds

    return Activity(seconds, rate("cpu_seconds", 100), rate("main_cpu_seconds", 100),
                    rate("rchar"), rate("wchar"), rate("read_bytes"), rate("write_bytes"))


def _diagnose(samples, window):
    last = samples[-1]
    p = last.process
    if last.returncode is not None or p.state in ("Z", "X"):
        return "EXITED"
    if p.identity_changed:
        return "PID_REUSED"
    if p.state in ("T", "t"):
        return "STOPPED"
    activity = _activity(samples, window)
    if activity.main_cpu_percent:
        return "MAIN_CPU_ACTIVE"
    if activity.read_bytes_per_second or activity.write_bytes_per_second:
        return "IO_ACTIVE"
    if activity.cpu_percent:
        return "PROCESS_CPU_ACTIVE"
    if activity.rchar_per_second or activity.wchar_per_second:
        return "IO_ACTIVE"
    if activity.main_cpu_percent is not None:
        return "NO_OBSERVED_ACTIVITY"
    return "UNKNOWN"


class GDBMonitor:
    """Sample manually or run one external sampler thread. Never owns the target."""

    def __init__(self, pid: int | None = None, *, process: Popen | None = None,
                 log_path=None, interval=1.0, history=60, proc_root=None):
        if process is not None:
            if pid is not None and pid != process.pid:
                raise ValueError("pid and process disagree")
            pid = process.pid
        if pid is None and log_path is None:
            raise ValueError("provide pid, process or log_path")
        if (pid is not None and pid <= 0) or history < 2 or not (0 < interval <= threading.TIMEOUT_MAX):
            raise ValueError("expected positive pid and interval, history >= 2")
        self.pid = pid
        self.process = process
        self.interval = interval
        self._proc = None
        if pid is not None and (sys.platform == "linux" or proc_root is not None):
            self._proc = ProcfsObserver(pid, proc_root or "/proc")
        self._log = LogObserver(log_path) if log_path is not None else None
        self._history = deque(maxlen=history)
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread = None
        self._callbacks = []
        self._sample_callbacks = []
        self._last_state = None

    def sample(self) -> Snapshot:
        with self._lock:
            code = self.process.poll() if self.process is not None else None
            proc = self._proc.sample() if self._proc and code is None else ProcessSample()
            snapshot = Snapshot(time.monotonic(), self.pid, code, proc,
                                self._log.sample() if self._log else None)
            self._history.append(snapshot)
            state = (_diagnose(self._history, 10), snapshot.requests)
            callbacks = tuple(self._callbacks) if state != self._last_state else ()
            callbacks += tuple(self._sample_callbacks)
            self._last_state = state
        for callback in callbacks:
            try:
                callback(snapshot)
            except Exception:
                logging.getLogger(__name__).exception("Monitor callback failed")
        return snapshot

    def on_sample(self, callback):
        """Notify on every sample, including unchanged state."""
        with self._lock:
            self._sample_callbacks.append(callback)

    def on_change(self, callback):
        """Notify on initial sample, diagnosis change or new request state."""
        with self._lock:
            self._callbacks.append(callback)

    @property
    def history(self):
        with self._lock:
            return tuple(self._history)

    def snapshot(self) -> Snapshot:
        samples = self.history
        return samples[-1] if samples else self.sample()

    def activity(self, window=10) -> Activity:
        if not math.isfinite(window) or window <= 0:
            raise ValueError("window must be positive")
        return _activity(self.history, window)

    def diagnose(self, window=10) -> str:
        if not math.isfinite(window) or window <= 0:
            raise ValueError("window must be positive")
        self.snapshot()
        return _diagnose(self.history, window)

    def _run(self):
        while not self._stop.is_set():
            try:
                self.sample()
            except Exception:
                logging.getLogger(__name__).exception("Monitor sample failed")
            self._stop.wait(self.interval)

    def start(self):
        with self._lock:
            if self._thread is None or not self._thread.is_alive():
                self._stop.clear()
                self._thread = threading.Thread(target=self._run, daemon=True)
                self._thread.start()
        return self

    def stop(self):
        self._stop.set()
        thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join()

    __enter__ = start

    def __exit__(self, *exc):
        self.stop()
