############################################################################
# gdbrpc/monitor/emitter.py
#
# SPDX-License-Identifier: Apache-2.0
#
# GDB-side dumb emitter: accounting APIs + transparent gdb.execute wrapper
# + sampler thread + file output (live.json / reports.jsonl).
#
# Threading invariants:
#   - One RLock; critical sections touch dicts only - no IO, no gdb.*.
#     Threads other than the main thread never call gdb APIs.
#   - The emitter thread is catch-all per tick; it must never die.
#   - track() never changes AsyncExec queue/timeout/result semantics.
#   - The execute wrapper is catch-all and ABSOLUTELY silent: anything it
#     prints on stderr would leak into a concurrent gdb.execute(...,
#     to_string=True) capture on the main thread.
#   - TrackedAsyncExec holds a strong reference to the wrapped callable:
#     gdb.post_event() only stores the callable itself, so relying on the
#     caller's local variable would let the request be GC'd before it
#     runs (request silently lost).
#   - reports.jsonl: every writer os.open(O_APPEND) + one os.write of the
#     full line. Never share a buffered file object across threads.
#
############################################################################

import json
import os
import shutil
import threading
import time

try:
    import gdb
except ImportError:
    # reader / CLI import this module outside GDB; start() refuses to
    # run there.
    gdb = None

from .sampler import Sampler, process_start_epoch

DEFAULT_ROOT = "/tmp/gdbrpc-monitor"
INFLIGHT_LIMIT = 64
BUSY_INTERVAL_S = 0.2
IDLE_INTERVAL_S = 1.0
FRESH_GUARD_S = 1.0
STOP_CLEANUP_DELAY_S = 5.0

ENV_DIR = "GDBRPC_MONITOR_DIR"
ENV_INTERVAL_MS = "GDBRPC_MONITOR_INTERVAL_MS"
ENV_F_THRESHOLD_S = "GDBRPC_MONITOR_F_THRESHOLD_S"


def _gettid():
    return getattr(os, "gettid", lambda: threading.get_ident())()


class _Accounting:
    """Shared accounting state guarded by one RLock."""

    def __init__(self):
        self._lock = threading.RLock()
        # tag -> entry dict; entry keys:
        #   tag, type, req_seq, session, has_callback, state
        #   t_recv/t_submit/t_start/t_done  (time.time(), wall)
        #   m_recv/m_submit/m_start/m_done  (time.monotonic())
        #   cmds: [{"cmd": str, "ms": float}]
        self._inflight = {}
        self._cmd_stack = []  # [{"cmd": str, "m_start": float}]

    def reset(self):
        with self._lock:
            self._inflight.clear()
            self._cmd_stack.clear()

    # -- request pipeline -------------------------------------------------
    def note_recv(self, request, t_recv=None):
        wall, mono = t_recv if t_recv is not None else (time.time(), time.monotonic())
        with self._lock:
            if request.tag in self._inflight:
                return
            self._inflight[request.tag] = {
                "tag": request.tag,
                "type": request.__class__.__name__,
                "req_seq": getattr(request, "req_seq", None),
                "session": getattr(request, "session_uuid", None),
                "has_callback": False,
                "state": "recv",
                "t_recv": wall,
                "m_recv": mono,
                "t_submit": None,
                "m_submit": None,
                "t_start": None,
                "m_start": None,
                "t_done": None,
                "m_done": None,
                "cmds": [],
            }

    def note_submitted(self, request, has_callback=False):
        with self._lock:
            entry = self._inflight.get(request.tag)
            if entry is None:
                # Emitter started mid-request: re-anchor with recv = now.
                self.note_recv(request)
                entry = self._inflight.get(request.tag)
                if entry is None:
                    return None
            entry["t_submit"] = time.time()
            entry["m_submit"] = time.monotonic()
            entry["has_callback"] = has_callback
            entry["state"] = "fire_and_forget" if has_callback else "queued"
            return entry

    def start_entry(self, request):
        """Main thread: mark running, return the entry for TrackedAsyncExec."""
        with self._lock:
            entry = self._inflight.get(request.tag)
            if entry is None:
                self.note_recv(request)
                self.note_submitted(request)
                entry = self._inflight.get(request.tag)
                if entry is None:
                    return None
            entry["t_start"] = time.time()
            entry["m_start"] = time.monotonic()
            entry["state"] = "running"
            return entry

    def pop_entry(self, tag):
        with self._lock:
            return self._inflight.pop(tag, None)

    # -- gdb.execute command stack ----------------------------------------
    def note_cmd_start(self, command, m_start=None):
        with self._lock:
            self._cmd_stack.append(
                {"cmd": command, "m_start": m_start or time.monotonic()}
            )

    def note_cmd_end(self, command, duration_ms):
        """Pop the command stack; cmds[] association is done by the wrapper
        (main thread only)."""
        with self._lock:
            if self._cmd_stack:
                self._cmd_stack.pop()

    # -- snapshot ----------------------------------------------------------
    def snapshot(self):
        """Return (rpc_dict, cmd_dict). Counts exclude fire_and_forget."""
        now_mono = time.monotonic()
        with self._lock:
            inflight = list(self._inflight.values())
            queued = running = fnd = 0
            for entry in inflight:
                if entry["state"] == "fire_and_forget":
                    fnd += 1
                elif entry["state"] == "running":
                    running += 1
                elif entry["state"] == "queued":
                    queued += 1
            visible = []
            for entry in inflight[:INFLIGHT_LIMIT]:
                copy = dict(entry)
                copy.pop("cmds", None)
                for key in ("m_recv", "m_submit", "m_start", "m_done"):
                    copy.pop(key, None)
                m_start = entry.get("m_start")
                copy["duration_ms"] = (
                    (now_mono - m_start) * 1000.0 if m_start is not None else None
                )
                visible.append(copy)
            stack = [item["cmd"] for item in self._cmd_stack]
            current = stack[-1] if stack else None
            current_ms = (
                (now_mono - self._cmd_stack[-1]["m_start"]) * 1000.0
                if stack else None
            )
        rpc = {
            "queued": queued,
            "running": running,
            "fire_and_forget": fnd,
            "inflight_truncated": max(0, len(inflight) - INFLIGHT_LIMIT),
            "inflight": visible,
        }
        cmd = {"stack": stack, "current": current, "current_ms": current_ms}
        return rpc, cmd

    def is_idle(self):
        with self._lock:
            return not self._inflight


# Module-level shared state (GDB process has one event loop and one server)
_accounting = _Accounting()
_active_entry_lock = threading.Lock()
_active_entry = None  # entry of the request currently executing on main thread


def _set_active_entry(entry):
    global _active_entry
    with _active_entry_lock:
        _active_entry = entry


def _get_active_entry():
    with _active_entry_lock:
        return _active_entry


def _classify_payload_error(payload):
    """Classify a finished request's payload for the report error field.

    Request.__call__ never raises: failures come back as Exception /
    RemoteError instances, and GdbCommandBatch puts a dict with a non-empty
    "error" key on partial failure. Without this check a batch
    failure would be reported as completed with error=null.
    """
    try:
        if isinstance(payload, Exception):
            return {"type": type(payload).__name__, "str": str(payload)}
        if isinstance(payload, dict):
            error = payload.get("error")
            if error:
                return {"type": "error_key", "str": str(error)}
    except Exception:
        pass
    return None


def _peek_payload(async_exec):
    """Read the queued payload without consuming it (the dispatch thread's
    get_result() owns the dequeue)."""
    try:
        q = async_exec._queue
        with q.mutex:
            if q.queue:
                return q.queue[0]
    except Exception:
        pass
    return None


class TrackedAsyncExec:
    """Transparent wrapper posted to the GDB main thread.

    Holds a strong reference to async_exec and records t_start/t_done
    plus the terminal report. Queue/timeout/result semantics are untouched.
    """

    def __init__(self, async_exec):
        self.async_exec = async_exec  # strong reference, keeps it alive
        self.entry = None

    def __call__(self):
        try:
            self.entry = _accounting.start_entry(self.async_exec.request)
        except Exception:
            self.entry = None
        try:
            _set_active_entry(self.entry)
            self.async_exec()
        finally:
            _set_active_entry(None)
            try:
                self._finish()
            except Exception:
                pass  # the wrapper is absolutely silent

    def _finish(self):
        entry = self.entry
        if entry is None:
            return
        entry["t_done"] = time.time()
        entry["m_done"] = time.monotonic()
        # Remove from the registry: the request is settled, the running
        # count must drop (wait_until_idle / idle classification depend on
        # it). If note_terminal() popped it first (dispatch timeout fired
        # earlier), this is a no-op and we still write the completed report
        # from the entry object we hold - "late completion" is a legal
        # second record for the same tag.
        _accounting.pop_entry(entry.get("tag"))
        payload = _peek_payload(self.async_exec)
        error = _classify_payload_error(payload)
        _write_report_entry(entry, "completed", error)


# ---------------------------------------------------------------------------
# gdb.execute transparent wrapper
# ---------------------------------------------------------------------------

_original_execute = None


def _wrapped_execute(command, *args, **kwargs):
    started = time.monotonic()
    pushed = False
    try:
        _accounting.note_cmd_start(command, started)
        pushed = True
    except Exception:
        pushed = False
    try:
        return _original_execute(command, *args, **kwargs)
    finally:
        if pushed:
            try:
                duration_ms = (time.monotonic() - started) * 1000.0
                with _active_entry_lock:
                    entry = _active_entry
                # Recording is main-thread-only (same thread as the wrapper),
                # so this association cannot race with other requests.
                if entry is not None:
                    entry.setdefault("cmds", []).append(
                        {"cmd": command, "ms": duration_ms}
                    )
                _accounting.note_cmd_end(command, duration_ms)
            except Exception:
                pass


def _install_execute_wrapper():
    global _original_execute
    if gdb is None or _original_execute is not None:
        return  # outside GDB (reader-only start) or already installed
    if getattr(gdb.execute, "__gdbrpc_monitor_wrapped__", False):
        return  # double-wrap guard
    _original_execute = gdb.execute
    gdb.execute = _wrapped_execute
    _wrapped_execute.__gdbrpc_monitor_wrapped__ = True


def _uninstall_execute_wrapper():
    global _original_execute
    if _original_execute is None:
        return
    if getattr(gdb.execute, "__gdbrpc_monitor_wrapped__", False):
        gdb.execute = _original_execute
    _original_execute = None


# ---------------------------------------------------------------------------
# Report / live.json writers
# ---------------------------------------------------------------------------

def _write_report_entry(entry, state, error):
    record = {
        "v": 1,
        "tag": entry.get("tag"),
        "type": entry.get("type"),
        "req_seq": entry.get("req_seq"),
        "session": entry.get("session"),
        "state": state,
        "t_recv": entry.get("t_recv"),
        "t_submit": entry.get("t_submit"),
        "t_start": entry.get("t_start"),
        "t_done": entry.get("t_done"),
        "deserialize_ms": _seg(entry, "m_recv", "m_submit"),
        "queue_ms": _seg(entry, "m_submit", "m_start"),
        "total_ms": _seg(entry, "m_recv", "m_done"),
    }
    cmds = entry.get("cmds") or []
    cmds_ms = sum(item.get("ms", 0.0) for item in cmds)
    record["cmds_ms"] = cmds_ms
    if record["total_ms"] is not None:
        # python_ms = total - sum(cmds); small negatives are legal, clamp 0
        record["python_ms"] = max(0.0, record["total_ms"] - cmds_ms)
    else:
        record["python_ms"] = None
    record["cmds"] = cmds
    record["error"] = error
    try:
        line = json.dumps(record, ensure_ascii=False, separators=(",", ":"))
        _append_line(_emitter_paths()[1], line)
    except Exception:
        pass  # silent on the business path


def _seg(entry, begin_key, end_key):
    begin, end = entry.get(begin_key), entry.get(end_key)
    if begin is None or end is None:
        return None
    return (end - begin) * 1000.0


def _append_line(path, line):
    """Append one line: O_APPEND + a single os.write, safe across threads."""
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    try:
        os.write(fd, (line + "\n").encode("utf-8"))
    finally:
        os.close(fd)


# ---------------------------------------------------------------------------
# Emitter
# ---------------------------------------------------------------------------

class _EmitterThread(threading.Thread):
    """Independent daemon sampler thread; reuses the GdbThread
    gdb.blocked_signals() pattern."""

    def __init__(self, emitter):
        super().__init__(daemon=True, name="gdbrpc-monitor-emitter")
        self._emitter = emitter

    def run(self):
        self._emitter._run()

    def start(self):
        started = False
        if gdb is not None and hasattr(gdb, "blocked_signals"):
            try:
                with gdb.blocked_signals():
                    super().start()
                started = True
            except Exception:
                started = False
        if not started:
            super().start()


class Emitter:
    def __init__(self, monitor_dir=None, interval_s=None, f_threshold_s=None):
        self.pid = os.getpid()
        self.main_tid = self.pid  # kernel tid of the main thread == pid
        self.monitor_dir = monitor_dir or os.environ.get(ENV_DIR) or os.path.join(
            DEFAULT_ROOT, str(self.pid)
        )
        if interval_s is None:
            try:
                interval_s = float(os.environ.get(ENV_INTERVAL_MS, "200")) / 1000.0
            except ValueError:
                interval_s = BUSY_INTERVAL_S
        self.interval_s = max(0.05, interval_s)
        if f_threshold_s is None:
            try:
                f_threshold_s = float(os.environ.get(ENV_F_THRESHOLD_S, "3"))
            except ValueError:
                f_threshold_s = 3.0
        self.f_threshold_s = f_threshold_s
        self.live_path = os.path.join(self.monitor_dir, "live.json")
        self.reports_path = os.path.join(self.monitor_dir, "reports.jsonl")
        self.seq = 0
        self.emitter_tid = None
        self.start_time = time.time()
        # Process /proc start epoch, converted once at the writer side:
        # the reader compares this against /proc/<pid>/stat directly -
        # emitter.start_time alone is the emitter's start wall clock and
        # legitimately differs from the process start by the uptime.
        self.proc_start_time = process_start_epoch(self.pid)
        self.dir_degraded = False
        self.last_error = None
        self._last_sample_source = None
        self._stopped_flag = False
        self._stop_event = threading.Event()
        self._thread = None
        self._sampler = None

    # -- lifecycle ---------------------------------------------------------
    def is_running(self):
        return self._thread is not None and self._thread.is_alive()

    def start(self, allow_no_gdb=False):
        if gdb is None and not allow_no_gdb:
            raise RuntimeError(
                "gdbrpc.monitor emitter requires gdb; "
                "outside GDB only the reader (gdbrpc.monitor.HealthReader) is usable"
            )
        self._guard_stale_emitter()
        # Drop leftovers of a previous emitter incarnation in this process
        # (server restarted in the same GDB): their terminal reports were
        # either written or the requests are long gone.
        _accounting.reset()
        self._prepare_directory()
        _install_execute_wrapper()
        self._sampler = Sampler(self.pid, self.main_tid)
        self._write_live()
        self._thread = _EmitterThread(self)
        self._thread.start()

    def _guard_stale_emitter(self):
        """Reject start while another emitter's seq is still fresh:
        survives crashes of a previous emitter and half-dead servers."""
        try:
            with open(self.live_path) as f:
                previous = json.load(f)
            age = time.time() - previous["now"]
            if (
                age < FRESH_GUARD_S
                and previous.get("pid") == self.pid
                and not previous.get("stopped")
            ):
                raise RuntimeError(
                    "gdbrpc monitor already running (live.json seq is fresh)"
                )
        except FileNotFoundError:
            pass
        except (OSError, ValueError, KeyError):
            pass

    def _prepare_directory(self):
        root = os.path.dirname(self.monitor_dir)
        try:
            os.makedirs(self.monitor_dir, mode=0o700, exist_ok=True)
        except PermissionError:
            # Root dir owned by another user: degrade to a per-uid root,
            # visibly annotated.
            fallback = os.path.join(
                f"{DEFAULT_ROOT}-{os.getuid()}", str(self.pid)
            )
            os.makedirs(fallback, mode=0o700, exist_ok=True)
            self.monitor_dir = fallback
            self.live_path = os.path.join(fallback, "live.json")
            self.reports_path = os.path.join(fallback, "reports.jsonl")
            self.dir_degraded = True
        except OSError:
            pass  # cleanup failure must not block startup
        try:
            os.chmod(self.monitor_dir, 0o700)
        except OSError:
            pass
        self._cleanup_dead_dirs(root)

    def _cleanup_dead_dirs(self, root):
        """Remove sibling pid dirs of confirmed-dead processes.
        Never use a 'keep last N' heuristic; skip unreadable entries."""
        try:
            names = os.listdir(root)
        except OSError:
            return
        for name in names:
            if not name.isdigit() or int(name) == self.pid:
                continue
            path = os.path.join(root, name)
            dead_pid = int(name)
            if not os.path.isdir(f"/proc/{dead_pid}"):
                shutil.rmtree(path, ignore_errors=True)
                continue
            try:
                with open(os.path.join(path, "live.json")) as f:
                    previous = json.load(f)
                emitter_info = previous.get("emitter", {})
                recorded = emitter_info.get("proc_start_time")
                if recorded is None:
                    # fallback: emitter start wall clock, only usable with
                    # a generous tolerance
                    recorded = emitter_info.get("start_time")
                    tolerance = 60.0
                else:
                    tolerance = 1.0
            except (OSError, ValueError):
                continue  # unreadable: skip, do not delete
            if recorded is None:
                continue
            actual = _start_epoch_of(dead_pid)
            if actual is None:
                continue
            if abs(actual - recorded) > tolerance:
                # pid reuse: the dir belongs to a dead process
                shutil.rmtree(path, ignore_errors=True)

    def stop(self):
        """Clean shutdown: write stopped:true + final seq, then
        remove the pid dir after a delay so polling readers can observe the
        stopped flag first. ENOENT + live pid is read as monitor_stopped."""
        self._stopped_flag = True
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=2.0)
        self.seq += 1
        try:
            self._write_live()
        except Exception:
            pass
        try:
            _uninstall_execute_wrapper()
        except Exception:
            pass
        timer = threading.Timer(
            STOP_CLEANUP_DELAY_S,
            lambda: shutil.rmtree(self.monitor_dir, ignore_errors=True),
        )
        timer.daemon = True
        timer.start()
        _clear_emitter(self)

    # -- sampling loop ------------------------------------------------------
    def _run(self):
        self.emitter_tid = _gettid()
        while not self._stop_event.is_set():
            try:
                self._tick()
            except Exception as e:
                # Never die: the heartbeat goes on and the failure stays
                # visible in live.json.
                self.last_error = f"{type(e).__name__}: {e}"
                try:
                    self._write_live()
                except Exception:
                    pass
            target = IDLE_INTERVAL_S if _accounting.is_idle() else self.interval_s
            # Wait in slices so a request arriving during an idle backoff is
            # picked up within ~50ms instead of the full idle interval.
            waited = 0.0
            while waited < target and not self._stop_event.is_set():
                self._stop_event.wait(min(0.05, target - waited))
                waited += 0.05
                if not _accounting.is_idle():
                    break

    def _tick(self):
        self.seq += 1
        self._write_live()

    def _write_live(self):
        rpc, cmd = _accounting.snapshot()
        sample = {"interval_ms": self.interval_s * 1000.0}
        try:
            sample.update(self._sampler.sample())
        except Exception as e:
            # single-tick sample failure, heartbeat continues
            sample["source"] = "none"
            sample["error"] = f"{type(e).__name__}: {e}"
        self._last_sample_source = sample.get("source")
        live = {
            "v": 1,
            "pid": self.pid,
            "main_tid": self.main_tid,
            "now": time.time(),
            "stopped": self._stopped_flag,
            "emitter": {
                "seq": self.seq,
                "start_time": self.start_time,
                "proc_start_time": self.proc_start_time,
                "emitter_tid": self.emitter_tid,
                "dir_degraded": self.dir_degraded,
                "f_threshold_s": self.f_threshold_s,
                "last_error": self.last_error,
            },
            "rpc": rpc,
            "cmd": cmd,
            "sample": sample,
        }
        tmp = self.live_path + ".tmp"
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        try:
            os.write(fd, json.dumps(live, ensure_ascii=False).encode("utf-8"))
        finally:
            os.close(fd)
        os.replace(tmp, self.live_path)

    def status_summary(self):
        """In-memory summary for `gdbrpc status` (main thread, no file IO)."""
        rpc, cmd = _accounting.snapshot()
        return {
            "running": self.is_running(),
            "dir": self.monitor_dir,
            "seq": self.seq,
            "rpc_queued": rpc["queued"],
            "rpc_running": rpc["running"],
            "rpc_fire_and_forget": rpc["fire_and_forget"],
            "current_cmd": cmd["current"],
            "current_ms": cmd["current_ms"],
            "sample_source": getattr(self, "_last_sample_source", None),
        }


def _start_epoch_of(pid):
    from .sampler import process_start_epoch

    try:
        return process_start_epoch(pid)
    except Exception:
        return None


def _emitter_paths():
    """(live_path, reports_path) of the running emitter."""
    emitter = _g_emitter()
    if emitter is None:
        raise RuntimeError("emitter is not running")
    return emitter.live_path, emitter.reports_path


# Module-level singleton with running flag, isomorphic to
# commands.g_socket_server.running.
_emitter_instance = None


def _g_emitter():
    return _emitter_instance


def _set_emitter(instance):
    global _emitter_instance
    _emitter_instance = instance


def _clear_emitter(instance):
    global _emitter_instance
    if _emitter_instance is instance:
        _emitter_instance = None


# ---------------------------------------------------------------------------
# Facade used by gdbrpc.server: all no-ops when the emitter is not running
# ---------------------------------------------------------------------------

def start(monitor_dir=None, interval_s=None, f_threshold_s=None, allow_no_gdb=False):
    emitter = _g_emitter()
    if emitter is not None and emitter.is_running():
        return emitter  # idempotent
    emitter = Emitter(
        monitor_dir=monitor_dir,
        interval_s=interval_s,
        f_threshold_s=f_threshold_s,
    )
    emitter.start(allow_no_gdb=allow_no_gdb)
    _set_emitter(emitter)
    return emitter


def stop():
    emitter = _g_emitter()
    if emitter is not None:
        emitter.stop()


def is_running():
    emitter = _g_emitter()
    return emitter is not None and emitter.is_running()


def track(async_exec):
    """Wrap a callable posted to the GDB main thread."""
    if not is_running():
        return async_exec
    return TrackedAsyncExec(async_exec)


def pre_recv():
    """Capture (wall, monotonic) before pickle.loads - the sole source of
    t_recv so deserialize_ms includes deserialization time."""
    if not is_running():
        return None
    return time.time(), time.monotonic()


def note_recv(request, t_recv=None):
    if not is_running():
        return
    try:
        _accounting.note_recv(request, t_recv)
    except Exception:
        pass


def note_submitted(request, has_callback=False):
    if not is_running():
        return
    try:
        _accounting.note_submitted(request, has_callback)
    except Exception:
        pass


def note_terminal(request, reason, detail=None):
    """Terminal report from a dispatch thread.

    Requests that never complete on the main thread - the ones attribution
    needs most - would otherwise never reach reports.jsonl. Also clears the
    live.json inflight entry. detail becomes the error summary for
    dispatch_error; dispatch_timeout carries no command error.
    """
    if not is_running():
        return
    try:
        entry = _accounting.pop_entry(request.tag)
        if entry is None:
            return  # main thread finished it first: completed report exists
        error = None
        if reason == "dispatch_error":
            error = {"type": "dispatch_error", "str": detail or reason}
        _write_report_entry(entry, reason, error)
    except Exception:
        pass


def status_summary():
    emitter = _g_emitter()
    if emitter is None:
        return None
    try:
        return emitter.status_summary()
    except Exception:
        return None
