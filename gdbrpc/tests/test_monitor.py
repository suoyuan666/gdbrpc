############################################################################
# gdbrpc/tests/test_monitor.py
#
# SPDX-License-Identifier: Apache-2.0
#
# gdbrpc monitor regression tests.
#
# Runs without gdb: the emitter is started with allow_no_gdb=True and a
# fake gdb module is injected for the execute-wrapper tests; the reader
# tests fabricate live.json / reports.jsonl in a temporary directory.
#
############################################################################

import contextlib
import json
import os
import queue
import tempfile
import threading
import time
import unittest

from gdbrpc import monitor
from gdbrpc.monitor import emitter as emitter_module
from gdbrpc.monitor.emitter import (
    Emitter,
    TrackedAsyncExec,
    _accounting,
    _append_line,
    _classify_payload_error,
)
from gdbrpc.monitor.reader import (
    HealthReader,
    MonitorTimeout,
    SignatureRow,
    Verdict,
)
from gdbrpc.utils import Request


class FakeAsyncExec:
    """Shaped like server.AsyncExec without importing server (which
    requires gdb at module import)."""

    def __init__(self, request):
        self.request = request
        self._queue = queue.Queue()

    def __call__(self):
        self.request(self._queue)


class SlowRequest(Request):
    def __init__(self, duration, command=None):
        super().__init__()
        self.duration = duration
        self.command = command

    def __call__(self, result):
        # sleep first so tests can observe the command window deterministically
        time.sleep(self.duration)
        if self.command:
            # goes through the (possibly wrapped) gdb.execute so the
            # monitor wrapper observes it exactly like real requests do
            import gdbrpc.monitor.emitter as em

            if em.gdb is not None:
                result.put(em.gdb.execute(self.command))
            else:
                result.put(self.command)
        else:
            result.put("done")


class EmitterTestBase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.dir = os.path.join(self._tmp.name, str(os.getpid()))
        self.emitter = Emitter(monitor_dir=self.dir, interval_s=0.05)
        self.emitter.start(allow_no_gdb=True)
        emitter_module._set_emitter(self.emitter)

    def tearDown(self):
        # skip the delayed directory cleanup of a full stop()
        self.emitter._stop_event.set()
        if self.emitter._thread is not None:
            self.emitter._thread.join(timeout=2)
        emitter_module._clear_emitter(self.emitter)
        self._tmp.cleanup()

    def read_live(self):
        with open(self.emitter.live_path) as f:
            return json.load(f)

    def wait_live(self):
        """Let the emitter thread write a fresh snapshot before reading."""
        time.sleep(0.12)
        return self.read_live()

    def read_reports(self):
        try:
            with open(self.emitter.reports_path) as f:
                return [json.loads(line) for line in f if line.strip()]
        except FileNotFoundError:
            return []


class TestEmitterLifecycle(EmitterTestBase):
    def test_live_json_contract(self):
        time.sleep(0.15)  # a few ticks
        live = self.read_live()
        self.assertEqual(live["v"], 1)
        self.assertEqual(live["pid"], os.getpid())
        self.assertFalse(live["stopped"])
        emitter = live["emitter"]
        self.assertGreater(emitter["seq"], 0)
        self.assertIn("emitter_tid", emitter)
        self.assertIn("start_time", emitter)
        self.assertIn("rpc", live)
        self.assertIn("cmd", live)
        self.assertIn("sample", live)
        self.assertEqual(live["sample"]["source"], "procfs")

    def test_seq_advances(self):
        seq1 = self.read_live()["emitter"]["seq"]
        time.sleep(0.2)
        seq2 = self.read_live()["emitter"]["seq"]
        self.assertGreater(seq2, seq1)

    def test_fresh_seq_guard_rejects_double_start(self):
        emitter = Emitter(monitor_dir=self.dir, interval_s=0.05)
        with self.assertRaises(RuntimeError):
            emitter.start(allow_no_gdb=True)

    def test_stop_writes_stopped_flag(self):
        emitter = self.emitter
        emitter._stop_event.set()
        if emitter._thread is not None:
            emitter._thread.join(timeout=2)
        emitter._stopped_flag = True
        emitter.seq += 1
        emitter._write_live()
        live = self.read_live()
        self.assertTrue(live["stopped"])

    def test_status_summary(self):
        summary = emitter_module.status_summary()
        self.assertIsNotNone(summary)
        self.assertTrue(summary["running"])
        self.assertIn("rpc_queued", summary)


class TestAccounting(EmitterTestBase):
    def test_completed_request_report_segments(self):
        request = SlowRequest(0.2)
        monitor.note_recv(request)
        monitor.note_submitted(request)
        tracked = TrackedAsyncExec(FakeAsyncExec(request))
        started = time.monotonic()
        tracked()
        wall_s = time.monotonic() - started

        reports = self.read_reports()
        self.assertEqual(len(reports), 1)
        record = reports[0]
        self.assertEqual(record["state"], "completed")
        self.assertEqual(record["type"], "SlowRequest")
        self.assertIsNotNone(record["t_done"])
        # total_ms matches the wall clock within 5%
        self.assertAlmostEqual(
            record["total_ms"] / 1000.0, wall_s, delta=wall_s * 0.05 + 0.02
        )
        self.assertAlmostEqual(
            record["cmds_ms"], 0.0, delta=50
        )  # no gdb.execute in this request
        self.assertEqual(record["error"], None)
        self.assertEqual(record["req_seq"], request.req_seq)

    def test_live_inflight_and_counts(self):
        request = SlowRequest(0.5)
        monitor.note_recv(request)
        monitor.note_submitted(request)

        live = self.wait_live()
        inflight = live["rpc"]["inflight"]
        self.assertEqual(len(inflight), 1)
        self.assertEqual(inflight[0]["tag"], request.tag)
        self.assertEqual(inflight[0]["state"], "queued")
        self.assertEqual(live["rpc"]["queued"], 1)
        self.assertEqual(live["rpc"]["running"], 0)

        tracked = TrackedAsyncExec(FakeAsyncExec(request))
        thread = threading.Thread(target=tracked)
        thread.start()
        time.sleep(0.1)
        live = self.read_live()
        self.assertEqual(live["rpc"]["queued"], 0)
        self.assertEqual(live["rpc"]["running"], 1)
        self.assertEqual(live["rpc"]["inflight"][0]["state"], "running")
        thread.join(timeout=3)

    def test_fire_and_forget_excluded_from_counts(self):
        request = SlowRequest(0.4)
        monitor.note_recv(request)
        monitor.note_submitted(request, has_callback=True)

        live = self.wait_live()
        self.assertEqual(live["rpc"]["inflight"][0]["state"], "fire_and_forget")
        self.assertEqual(live["rpc"]["queued"], 0)
        self.assertEqual(live["rpc"]["running"], 0)
        self.assertEqual(live["rpc"]["fire_and_forget"], 1)

        tracked = TrackedAsyncExec(FakeAsyncExec(request))
        tracked()  # completes: report written with t_done
        reports = self.read_reports()
        self.assertEqual(len(reports), 1)
        self.assertEqual(reports[0]["state"], "completed")

    def test_inflight_truncation(self):
        overflow = [Request() for _ in range(70)]
        for request in overflow:
            monitor.note_recv(request)
        live = self.wait_live()
        self.assertEqual(len(live["rpc"]["inflight"]), 64)
        self.assertEqual(live["rpc"]["inflight_truncated"], 6)
        for request in overflow:
            _accounting.pop_entry(request.tag)

    def test_dispatch_timeout_terminal_report_and_late_completion(self):
        request = SlowRequest(0.3)
        monitor.note_recv(request)
        monitor.note_submitted(request)

        # dispatch thread gives up (timeout) while the main thread is slow
        monitor.note_terminal(request, "dispatch_timeout", detail="Timeout after 300s")
        reports = self.read_reports()
        self.assertEqual(len(reports), 1)
        self.assertEqual(reports[0]["state"], "dispatch_timeout")
        self.assertIsNone(reports[0]["t_done"])

        # late completion from the main thread: second record, same tag
        tracked = TrackedAsyncExec(FakeAsyncExec(request))
        tracked()
        reports = self.read_reports()
        self.assertEqual(len(reports), 2)
        states = [record["state"] for record in reports]
        self.assertEqual(states, ["dispatch_timeout", "completed"])
        self.assertEqual(reports[1]["tag"], request.tag)

    def test_dispatch_error_terminal_report(self):
        request = SlowRequest(0)
        monitor.note_recv(request)
        monitor.note_submitted(request)
        monitor.note_terminal(request, "dispatch_error", detail="boom")
        reports = self.read_reports()
        self.assertEqual(reports[0]["state"], "dispatch_error")
        self.assertEqual(reports[0]["error"]["type"], "dispatch_error")

    def test_batch_error_payload_classified(self):
        self.assertIsNone(_classify_payload_error("ok"))
        error = {"index": 1, "command": "x", "output": "", "error": "No stack."}
        self.assertEqual(
            _classify_payload_error(error)["str"], "No stack."
        )
        remote = ValueError("bad")
        classified = _classify_payload_error(remote)
        self.assertEqual(classified["type"], "ValueError")

    def test_concurrent_report_writes_no_interleaving(self):
        # O_APPEND + one os.write of the full line, from multiple threads
        lines = 200

        def writer(base):
            for i in range(lines):
                _append_line(
                    self.emitter.reports_path,
                    json.dumps({"writer": base, "i": i}),
                )

        threads = [threading.Thread(target=writer, args=(w,)) for w in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        with open(self.emitter.reports_path) as f:
            records = [json.loads(line) for line in f]
        self.assertEqual(len(records), lines * 8)

    def test_strong_reference_keeps_request_alive(self):
        # post_event only stores the callable; TrackedAsyncExec
        # must hold the wrapped object itself
        request = SlowRequest(0)
        tracked = TrackedAsyncExec(FakeAsyncExec(request))
        ref = tracked.async_exec
        del request
        import gc

        gc.collect()
        self.assertIsNot(ref.request, None)


class FakeGdb:
    """Minimal gdb surface for wrapper tests: execute + blocked_signals."""

    calls = []

    @staticmethod
    def execute(command, *args, **kwargs):
        FakeGdb.calls.append(command)
        time.sleep(0.05)
        return f"out:{command}"

    @staticmethod
    def blocked_signals():
        return contextlib.nullcontext()


# The wrapper install mutates the class attribute; keep the pristine
# function so every test can restore it.
_PRISTINE_FAKE_EXECUTE = FakeGdb.execute


class TestExecuteWrapper(EmitterTestBase):
    def setUp(self):
        self._previous_gdb = emitter_module.gdb
        FakeGdb.execute = _PRISTINE_FAKE_EXECUTE
        emitter_module.gdb = FakeGdb
        emitter_module._original_execute = None
        super().setUp()

    def tearDown(self):
        emitter_module.gdb = self._previous_gdb
        emitter_module._original_execute = None
        FakeGdb.execute = _PRISTINE_FAKE_EXECUTE
        super().tearDown()

    def test_wrapper_captures_cmds_and_stack(self):
        request = SlowRequest(0.1, command="gcore /tmp/x.core")
        monitor.note_recv(request)
        monitor.note_submitted(request)
        tracked = TrackedAsyncExec(FakeAsyncExec(request))
        tracked()

        reports = self.read_reports()
        self.assertEqual(len(reports), 1)
        record = reports[0]
        self.assertEqual(len(record["cmds"]), 1)
        self.assertEqual(record["cmds"][0]["cmd"], "gcore /tmp/x.core")
        self.assertGreater(record["cmds"][0]["ms"], 40)
        # cmds_ms sums the command durations; python_ms clamped at 0
        self.assertAlmostEqual(record["cmds_ms"], record["cmds"][0]["ms"], delta=5)
        self.assertGreaterEqual(record["python_ms"], 0)

    def test_wrapper_marker_prevents_double_wrap(self):
        from gdbrpc.monitor.emitter import _install_execute_wrapper

        first = _PRISTINE_FAKE_EXECUTE  # pristine, pre-install
        _install_execute_wrapper()
        wrapped = emitter_module.gdb.execute
        self.assertTrue(getattr(wrapped, "__gdbrpc_monitor_wrapped__", False))
        _install_execute_wrapper()  # second install must be a no-op
        self.assertIs(emitter_module.gdb.execute, wrapped)
        # uninstall restores the original
        from gdbrpc.monitor.emitter import _uninstall_execute_wrapper

        _uninstall_execute_wrapper()
        self.assertIs(emitter_module.gdb.execute, first)

    def test_current_cmd_visible_in_live(self):
        request = SlowRequest(0.15, command="info threads")
        monitor.note_recv(request)
        monitor.note_submitted(request)
        tracked = TrackedAsyncExec(FakeAsyncExec(request))
        thread = threading.Thread(target=tracked)
        thread.start()
        time.sleep(0.17)  # inside the command execution window
        live = self.read_live()
        self.assertEqual(live["cmd"]["current"], "info threads")
        thread.join(timeout=3)


def _write_monitor_dir(directory, live=None, reports=None):
    os.makedirs(directory, exist_ok=True)
    if live is not None:
        with open(os.path.join(directory, "live.json"), "w") as f:
            json.dump(live, f)
    if reports is not None:
        with open(os.path.join(directory, "reports.jsonl"), "w") as f:
            for record in reports:
                f.write(json.dumps(record) + "\n")
    return directory


def _proc_start():
    try:
        from gdbrpc.monitor.sampler import process_start_epoch
        return process_start_epoch(os.getpid())
    except Exception:
        return None


def _base_live(pid=None, seq=100, stopped=False, running=0):
    return {
        "v": 1,
        "pid": pid or os.getpid(),
        "main_tid": os.getpid(),
        "now": time.time(),
        "stopped": stopped,
        "emitter": {
            "seq": seq,
            "start_time": time.time(),
            "proc_start_time": _proc_start(),
            "emitter_tid": None,
            "f_threshold_s": 3.0,
        },
        "rpc": {
            "queued": 0,
            "running": running,
            "fire_and_forget": 0,
            "inflight_truncated": 0,
            "inflight": [
                {
                    "tag": 0,
                    "type": "GdbCommand",
                    "req_seq": "0001",
                    "session": "sess-x",
                    "state": "running" if running else "queued",
                    "t_recv": time.time(),
                    "t_submit": time.time(),
                    "t_start": time.time() if running else None,
                    "duration_ms": 100.0,
                }
            ] if running else [],
        },
        "cmd": {"stack": [], "current": None, "current_ms": None},
        "sample": {
            "interval_ms": 200,
            "source": "procfs",
            "state": "S",
            "syscall_nr": None,
            "syscall": None,
            "wchan": "ptrace_stop",
            "read_rate_MB_s": 0.0,
            "write_rate_MB_s": 0.0,
            "read_storage_rate_MB_s": 0.0,
            "write_storage_rate_MB_s": 0.0,
            "rchar_total": 0,
            "wchar_total": 0,
            "read_bytes_total": 0,
            "write_bytes_total": 0,
            "io_scope": "thread",
            "io_available": True,
        },
    }


class ReaderTestBase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = self._tmp.name
        self.pid = os.getpid()

    def tearDown(self):
        self._tmp.cleanup()

    def make_reader(self, directory, **kwargs):
        cls = _FreshReader if kwargs.pop("fresh", True) else HealthReader
        return cls(dir=directory, f_threshold_s=kwargs.pop(
            "f_threshold_s", 0.3
        ))


class _FreshReader(HealthReader):
    """F probe pinned fresh: fabricated live.json files are static by
    construction, which would otherwise be (correctly) reported as stale
    before the per-sample IO rules can be evaluated."""

    def is_fresh(self, max_age=None, polls=2):
        return True


class TestClassify(ReaderTestBase):
    def test_idle(self):
        directory = _write_monitor_dir(
            os.path.join(self.root, str(self.pid)), live=_base_live()
        )
        reader = self.make_reader(directory)
        self.assertEqual(str(reader.classify()), "idle")

    def test_writing_storage(self):
        live = _base_live(running=1)
        sample = live["sample"]
        sample.update(
            {
                "state": "D",
                "syscall": "write",
                "wchan": "",
                "write_rate_MB_s": 340.0,
                "write_storage_rate_MB_s": 339.0,
            }
        )
        directory = _write_monitor_dir(
            os.path.join(self.root, str(self.pid)), live=live
        )
        reader = self.make_reader(directory)
        result = reader.classify()
        self.assertEqual(result.kind, "writing_storage")
        self.assertEqual(result.detail["state"], "D")

    def test_writing_socket_is_not_storage(self):
        live = _base_live(running=1)
        sample = live["sample"]
        sample.update(
            {
                "state": "R",
                "syscall": "write",
                "write_rate_MB_s": 200.0,
                "write_storage_rate_MB_s": 0.0,
            }
        )
        directory = _write_monitor_dir(
            os.path.join(self.root, str(self.pid)), live=live
        )
        reader = self.make_reader(directory)
        self.assertEqual(reader.classify().kind, "writing_socket")

    def test_reading_inferior(self):
        live = _base_live(running=1)
        sample = live["sample"]
        sample.update(
            {
                "state": "R",
                "syscall": "process_vm_readv",
                "read_rate_MB_s": 50.0,
            }
        )
        directory = _write_monitor_dir(
            os.path.join(self.root, str(self.pid)), live=live
        )
        reader = self.make_reader(directory)
        self.assertEqual(reader.classify().kind, "reading_inferior")

    def test_waiting_inferior(self):
        live = _base_live(running=1)  # S + ptrace_stop in the base sample
        directory = _write_monitor_dir(
            os.path.join(self.root, str(self.pid)), live=live
        )
        reader = self.make_reader(directory)
        self.assertEqual(reader.classify().kind, "waiting_inferior")

    def test_cpu_busy(self):
        live = _base_live(running=1)
        sample = live["sample"]
        sample.update({"state": "R", "wchan": "", "syscall": None})
        directory = _write_monitor_dir(
            os.path.join(self.root, str(self.pid)), live=live
        )
        reader = self.make_reader(directory)
        self.assertEqual(reader.classify().kind, "cpu_busy")

    def test_stopped_marker_skips_f(self):
        live = _base_live(stopped=True)
        directory = _write_monitor_dir(
            os.path.join(self.root, str(self.pid)), live=live
        )
        reader = self.make_reader(directory)
        self.assertEqual(reader.classify().kind, "monitor_stopped")

    def test_missing_dir_with_live_pid_is_monitor_stopped(self):
        directory = os.path.join(self.root, str(self.pid))
        reader = self.make_reader(directory)
        self.assertEqual(reader.classify().kind, "monitor_stopped")

    def test_missing_dir_with_dead_pid_is_stale(self):
        directory = _write_monitor_dir(os.path.join(self.root, "999999999"))
        reader = self.make_reader(directory)
        self.assertEqual(reader.classify().kind, "stale")

    @unittest.skipIf(os.geteuid() == 0, "root ignores file permissions")
    def test_permission_denied(self):
        directory = _write_monitor_dir(
            os.path.join(self.root, str(self.pid)), live=_base_live()
        )
        os.chmod(os.path.join(directory, "live.json"), 0)
        reader = self.make_reader(directory)
        self.assertEqual(reader.classify().kind, "permission_denied")
        os.chmod(os.path.join(directory, "live.json"), 0o644)

    def test_fresh_seq_not_stale(self):
        directory = _write_monitor_dir(
            os.path.join(self.root, str(self.pid)), live=_base_live(seq=1)
        )
        reader = self.make_reader(directory, fresh=False)
        # our fabricated file never updates its seq, so with a small
        # threshold this must be detected as a stale F signal
        self.assertFalse(reader.is_fresh(max_age=0.3, polls=2))

    def test_stale_emitter_dead_form(self):
        live = _base_live(seq=1)
        live["emitter"]["emitter_tid"] = 999999999  # kernel tid that cannot exist
        directory = _write_monitor_dir(
            os.path.join(self.root, str(self.pid)), live=live
        )
        reader = self.make_reader(directory, fresh=False)
        result = reader.classify()
        self.assertEqual(result.kind, "stale_emitter_dead")

    def test_stale_gil_blocked_form(self):
        # a real thread parked on a futex (queue.get) provides a tid whose
        # wchan contains "futex"
        gate = queue.Queue()
        thread = threading.Thread(target=gate.get, daemon=True)
        thread.start()
        time.sleep(0.05)
        live = _base_live(seq=1)
        live["emitter"]["emitter_tid"] = thread.native_id
        directory = _write_monitor_dir(
            os.path.join(self.root, str(self.pid)), live=live
        )
        reader = self.make_reader(directory, fresh=False)
        result = reader.classify()
        gate.put(None)
        thread.join(timeout=1)
        self.assertEqual(result.kind, "stale_gil_blocked")


class TestAssess(ReaderTestBase):
    def _completed(self, tag, req_seq="0017", session="sess-1"):
        return {
            "v": 1,
            "tag": tag,
            "type": "GdbCommand",
            "req_seq": req_seq,
            "session": session,
            "state": "completed",
            "t_recv": 1.0,
            "t_submit": 1.1,
            "t_start": 1.2,
            "t_done": 6.2,
            "deserialize_ms": 0.4,
            "queue_ms": 12.7,
            "total_ms": 5230.1,
            "cmds_ms": 5225.3,
            "python_ms": 4.8,
            "cmds": [{"cmd": "gcore /tmp/x.core", "ms": 5225.3}],
            "error": None,
        }

    def test_completed_report_is_healthy(self):
        request = Request()
        request.req_seq = "0017"
        request.session_uuid = "sess-1"
        directory = _write_monitor_dir(
            os.path.join(self.root, str(self.pid)),
            live=_base_live(),
            reports=[self._completed(request.tag)],
        )
        reader = self.make_reader(directory)
        verdict = reader.assess(request=request)
        self.assertEqual(verdict.level, "healthy")
        self.assertEqual(verdict.evidence[0]["rule"], "completed_report")

    def test_dispatch_timeout_is_abnormal(self):
        request = Request()
        request.req_seq = "0018"
        request.session_uuid = "sess-1"
        terminal = self._completed(request.tag, req_seq="0018")
        terminal.update({"state": "dispatch_timeout", "t_done": None})
        directory = _write_monitor_dir(
            os.path.join(self.root, str(self.pid)),
            live=_base_live(),
            reports=[terminal],
        )
        reader = self.make_reader(directory)
        verdict = reader.assess(request=request)
        self.assertEqual(verdict.level, "abnormal")
        self.assertEqual(verdict.evidence[0]["rule"], "terminal_report")

    def test_binding_before_call_raises(self):
        reader = self.make_reader(
            _write_monitor_dir(os.path.join(self.root, str(self.pid)))
        )
        request = Request()  # req_seq is None: call() not yet invoked
        with self.assertRaises(ValueError):
            reader.assess(request=request)

    def test_gil_ok_below_threshold_rejected(self):
        reader = self.make_reader(
            _write_monitor_dir(os.path.join(self.root, str(self.pid))),
            f_threshold_s=3.0,
        )
        with self.assertRaises(ValueError):
            reader.register_profile(
                [SignatureRow(type="MyDumpCommand", gil_ok=1.0)]
            )
        reader.register_profile(
            [SignatureRow(type="MyDumpCommand", gil_ok=3.0)]
        )  # >= threshold is legal

    def test_request_profile_segments(self):
        request = Request()
        request.req_seq = "0017"
        request.session_uuid = "sess-1"
        directory = _write_monitor_dir(
            os.path.join(self.root, str(self.pid)),
            live=_base_live(),
            reports=[self._completed(request.tag)],
        )
        reader = self.make_reader(directory)
        profile = reader.request_profile(request=request)
        self.assertAlmostEqual(profile["queue_ms"], 12.7)
        self.assertAlmostEqual(profile["total_ms"], 5230.1)
        self.assertEqual(profile["cmds"][0]["cmd"], "gcore /tmp/x.core")

    def test_wait_until_idle_returns_and_times_out_with_verdict(self):
        request = Request()
        request.req_seq = "0019"
        request.session_uuid = "sess-1"
        busy_live = _base_live()
        busy_live["rpc"]["queued"] = 2
        directory = _write_monitor_dir(
            os.path.join(self.root, str(self.pid)), live=busy_live
        )
        reader = self.make_reader(directory)
        with self.assertRaises(MonitorTimeout) as ctx:
            reader.wait_until_idle(timeout=0.5, poll=0.1)
        self.assertIsInstance(ctx.exception.verdict, Verdict)

        idle_dir = _write_monitor_dir(
            os.path.join(self.root + "2", str(self.pid)),
            live=_base_live(),
        )
        os.makedirs(self.root + "2", exist_ok=True)
        reader2 = self.make_reader(idle_dir)
        self.assertTrue(reader2.wait_until_idle(timeout=1))

    def test_reports_dedup_by_t_done_presence(self):
        request = Request()
        request.req_seq = "0020"
        request.session_uuid = "sess-1"
        late = self._completed(request.tag, req_seq="0020")
        terminal = dict(late)
        terminal.update({"state": "dispatch_timeout", "t_done": None})
        directory = _write_monitor_dir(
            os.path.join(self.root, str(self.pid)),
            live=_base_live(),
            reports=[terminal, late],
        )
        reader = self.make_reader(directory)
        records = list(reader.reports())
        self.assertEqual(len(records), 2)
        completed = [r for r in records if r["t_done"] is not None]
        self.assertEqual(len(completed), 1)
        verdict = reader.assess(request=request)
        self.assertEqual(verdict.level, "healthy")


class TestImportSafety(unittest.TestCase):
    def test_import_monitor_without_gdb(self):
        # gdbrpc.monitor must import cleanly without gdb;
        # this test process has no gdb module at all.
        import importlib

        module = importlib.import_module("gdbrpc.monitor")
        self.assertIsNone(module._emitter.gdb)
        self.assertTrue(hasattr(module, "HealthReader"))

    def test_top_level_import_exports_reader(self):
        import gdbrpc

        self.assertTrue(hasattr(gdbrpc, "HealthReader"))
        self.assertIn("HealthReader", gdbrpc.__all__)


if __name__ == "__main__":
    unittest.main()
