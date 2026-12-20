# SPDX-License-Identifier: Apache-2.0

import importlib
import os
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import gdbrpc
from gdbrpc.monitor import GDBMonitor, LogObserver, ProcfsObserver
from gdbrpc.utils import TraceEvent


class MonitorTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.pid = self.root / "42"
        self.main = self.pid / "task/42"
        self.main.mkdir(parents=True)
        self.log = self.root / "server.log"

    def stat(self, cpu, state="R", start=123):
        for path, ticks in ((self.pid, cpu * 2), (self.main, cpu)):
            fields = [state] + [0] * 10 + [ticks, 0] + [0] * 6 + [start]
            (path / "stat").write_text("42 (gdb ) test) " + " ".join(map(str, fields)))

    def test_proc_activity_and_pid_reuse(self):
        m = GDBMonitor(42, proc_root=self.root, history=2)
        ticks = os.sysconf("SC_CLK_TCK")
        self.stat(ticks)
        (self.pid / "status").write_text("VmRSS: 1234 kB\nThreads: 4\n")
        (self.pid / "io").write_text("read_bytes: 0\nwchar: 10\n")
        (self.main / "wchan").write_text("do_poll\n")
        with patch("gdbrpc.monitor.time.monotonic", side_effect=[1, 3, 5]):
            p = m.sample().process
            self.assertEqual((p.rss_kib, p.threads, p.wchan), (1234, 4, "do_poll"))
            self.stat(2 * ticks)
            m.sample()
            self.assertEqual(m.activity().main_cpu_percent, 50)
            self.assertEqual(m.activity().cpu_percent, 100)
            self.assertEqual(m.diagnose(), "MAIN_CPU_ACTIVE")
            (self.pid / "io").write_text("read_bytes: 200\n")
            m.sample()
            self.assertEqual(m.activity().read_bytes_per_second, 100)
            self.assertEqual(m.diagnose(), "IO_ACTIVE")
            self.assertEqual(len(m.history), 2)
        self.stat(1000, start=456)
        self.assertIsNone(m.sample().process.cpu_seconds)
        self.assertEqual(m.diagnose(), "PID_REUSED")

    def test_missing_counters_stop_and_exit(self):
        m = GDBMonitor(42, proc_root=self.root)
        self.assertEqual(m.diagnose(), "UNKNOWN")
        (self.pid / "stat").write_text("bad record")
        self.assertIsNone(m.sample().process.cpu_seconds)
        self.stat(1, "T")
        self.assertIsNone(m.sample().process.read_bytes)
        self.assertEqual(m.diagnose(), "STOPPED")
        self.stat(1, "Z")
        m.sample()
        self.assertEqual(m.diagnose(), "EXITED")

    @unittest.skipUnless(sys.platform == "linux", "Linux procfs")
    def test_live_proc(self):
        p = ProcfsObserver(os.getpid()).sample()
        self.assertIsNotNone(p.main_cpu_seconds)
        self.assertGreaterEqual(p.cpu_seconds, p.main_cpu_seconds)

    def write(self, event, session="s", suffix="\n"):
        with self.log.open("a") as f:
            f.write(f"2026-12-20 15:00:00,123 gdbrpc_server: peer=localhost:1 "
                    f"session={session} req=0001 event={event}{suffix}")

    def test_concurrent_requests_and_out_of_order_events(self):
        m = gdbrpc.GDBMonitor(log_path=self.log)
        self.assertIsNone(m.sample().requests)
        self.write("exec_start")
        self.write("dispatch")
        self.write("timeout")
        self.write("recv", "other", " dump=event=done\n")
        self.write("reply", "other")
        s = m.sample()
        self.assertEqual(s.request("other", "0001").phase, "RECEIVED")
        self.assertTrue(s.request("s", "0001").timed_out)
        self.assertEqual(s.request("s", "0001").phase, "EXECUTING")
        self.write("done")
        t = m.sample().request("s", "0001")
        self.assertTrue(t.result_seen)
        self.assertFalse(t.returned)
        self.write("exec_end")
        self.assertEqual(m.sample().request("s", "0001").phase, "RESULT_SEEN")
        self.assertFalse(s.request("s", "0001").returned)

    def test_partial_truncated_rotated_and_unknown_log(self):
        reader = LogObserver(self.log)
        self.write("dispatch", suffix=" dump=" + "x" * 200000)
        self.assertEqual(reader.sample(), ())
        with self.log.open("a") as f:
            f.write("\ninvalid line\n")
        self.write("future_event")
        self.assertEqual(reader.sample()[0].phase, "DISPATCHED")
        self.log.write_text("")
        self.write("exec_end", "new")
        self.assertEqual(reader.sample()[0].phase, "RETURNED")
        self.log.rename(self.root / "old")
        self.write("error", "third")
        self.assertEqual(reader.sample()[0].phase, "ERROR")
        self.assertEqual(len(reader.sample()), 1)

    def test_poll_and_background_shutdown(self):
        event = threading.Event()
        with subprocess.Popen([sys.executable, "-c", "raise SystemExit(7)"]) as child:
            child.wait(timeout=10)
            m = GDBMonitor(process=child, interval=60)
            m.on_change(lambda snapshot: event.set())
            with m:
                self.assertTrue(event.wait(2))
                self.assertEqual(m.snapshot().returncode, 7)
                self.assertEqual(m.diagnose(), "EXITED")
            self.assertFalse(m._thread.is_alive())

    def test_trace_boundaries_and_failure_isolation(self):
        with patch.dict(sys.modules, {"gdb": Mock()}):
            server = importlib.import_module("gdbrpc.server")
        events = []

        def request(q):
            events.append("inside")
            raise ValueError("request failed")

        failing = server.AsyncExec(request, timeout=1, trace=events.append)
        failing()
        self.assertEqual(failing.get_result().error_type, "ValueError")
        self.assertEqual(events, [TraceEvent.EXEC_START, "inside", TraceEvent.EXEC_END])
        task = server.AsyncExec(lambda q: q.put(42), trace=Mock(side_effect=OSError))
        task()
        self.assertEqual(task.get_result(), 42)
