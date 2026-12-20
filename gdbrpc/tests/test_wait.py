# SPDX-License-Identifier: Apache-2.0
import importlib
import os
import socket
import subprocess
import sys
import tempfile
import threading
import unittest
from concurrent.futures import CancelledError
from pathlib import Path
from unittest.mock import Mock, patch

import cloudpickle as pickle

from gdbrpc import Client, GdbCommand, GDBMonitor, PacketStatus, PostRequest, RemoteError, Response
from gdbrpc.utils import socket_recv, socket_send


class WaitTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.log = Path(self.temp.name) / "server.log"
        self.monitor = GDBMonitor(log_path=self.log, interval=0.01)
        self.client = Client(log_path=os.devnull, human_log_path=os.devnull,
                             monitor=self.monitor)
        self.peer, sock = socket.socketpair()
        self.peer.settimeout(2)
        self.client._socket = sock
        self.client._connected = True
        self.client._session_uuid = "test"
        self.client._local_peer = "local"
        self.thread = threading.Thread(target=self.client._listen_responses,
                                       args=(sock,), daemon=True)
        self.thread.start()
        self.addCleanup(self.close)
        # Bound a test failure even if an unlimited call never wakes up.
        self.guard = threading.Timer(3, self.client.disconnect)
        self.guard.start()
        self.addCleanup(self.guard.cancel)

    def close(self):
        self.peer.close()
        self.thread.join(2)
        self.client.disconnect()
        self.assertFalse(self.thread.is_alive())

    def receive(self):
        return pickle.loads(socket_recv(self.peer))["request"]

    def reply(self, request, payload):
        socket_send(self.peer, pickle.dumps((Response(request.tag, payload),
                                              PacketStatus.NO_CALLBACK)))

    def test_continuous_status_without_timeout(self):
        self.assertIsNone(self.client._timeout)
        self.log.write_text("2026-12-20 15:00:00,123 gdbrpc_server: peer=local "
                            "session=test req=0001 event=exec_start\n")
        samples, changes, statuses = [], [], []
        self.monitor.on_sample(samples.append)
        self.monitor.on_change(changes.append)

        def report(status):
            statuses.append(status)
            if len(statuses) == 3:
                self.reply(self.receive(), "done")

        result = self.client.call(GdbCommand("bt"), on_status=report)
        self.assertEqual(result, "done")
        self.assertGreaterEqual(len(samples), 3)
        self.assertEqual(len(changes), 1)
        self.assertEqual(statuses[0].phase, "EXECUTING")
        self.assertIsNotNone(statuses[0].execution_time)
        self.assertGreater(statuses[2].elapsed, statuses[0].elapsed)
        self.assertTrue(self.client.no_pending_requests())

    def test_quiet_samples_do_not_cancel_and_activity_resumes(self):
        from gdbrpc.monitor import ProcessSample

        source = Mock()
        source.sample.side_effect = [
            ProcessSample(main_cpu_seconds=1),
            ProcessSample(main_cpu_seconds=1),
            ProcessSample(main_cpu_seconds=2),
        ]
        self.monitor._proc = source
        statuses = []

        def record(status):
            statuses.append(status)
            if len(statuses) == 3:
                self.reply(self.receive(), "done")

        result = self.client.call(GdbCommand("bt"), on_status=record)
        self.assertEqual(result, "done")
        self.assertGreater(statuses[1].inactive_for, 0)
        self.assertIsNone(statuses[2].inactive_for)
        self.assertEqual(statuses[2].last_activity_at, statuses[2].snapshot.timestamp)

    def test_cancel_retry_and_late_response(self):
        command = GdbCommand("bt")
        with self.assertRaises(CancelledError):
            self.client.call(command, stop_when=lambda status: True)
        old = self.receive()
        self.assertTrue(self.client.no_pending_requests())

        def send_both(status):
            new = self.receive()
            self.assertNotEqual(old.tag, new.tag)
            self.reply(old, "late")
            self.reply(new, "current")

        self.assertEqual(self.client.call(command, on_status=send_both), "current")

    def test_monitored_retry_preserves_original_request(self):
        request = GdbCommand("bt")
        original = vars(request).copy()
        callback = PostRequest()
        with self.assertRaises(CancelledError):
            self.client.call(request, callback, stop_when=lambda status: True)
        self.assertEqual(vars(request), original)
        self.assertIsInstance(callback.error, CancelledError)
        self.assertTrue(callback.finish.is_set())
        self.assertTrue(self.client.no_pending_requests())

    def test_timeout_is_opt_in_and_cleans_callback(self):
        callback = PostRequest()
        with self.assertRaises(TimeoutError):
            self.client.call(GdbCommand("bt"), callback, timeout=0.001)
        self.assertIsInstance(callback.error, TimeoutError)
        self.assertTrue(callback.finish.is_set())
        self.assertTrue(self.client.no_pending_requests())

    def test_process_exit_wakes_wait(self):
        with subprocess.Popen([sys.executable, "-c", "raise SystemExit(5)"]) as child:
            child.wait(timeout=2)
            self.client.monitor = GDBMonitor(process=child, interval=0.01)
            with self.assertRaisesRegex(ChildProcessError, "exit=5"):
                self.client.call(GdbCommand("bt"))

    def test_unmonitored_default_and_disconnect_during_send(self):
        self.client.monitor = None
        with patch("gdbrpc.client.socket_send", side_effect=lambda *_: self.client.disconnect()):
            with self.assertRaisesRegex(RemoteError, "Connection closed"):
                self.client.call(GdbCommand("bt"))

    def test_client_timeout_and_per_call_override(self):
        self.client.monitor = None
        self.client._timeout = 0.001
        with self.assertRaises(TimeoutError):
            self.client.call(GdbCommand("bt"))
        old = self.receive()

        def respond():
            new = self.receive()
            self.reply(old, "stale")
            self.reply(new, "ok")

        worker = threading.Thread(target=respond)
        worker.start()
        self.assertEqual(self.client.call(GdbCommand("bt"), timeout=1), "ok")
        worker.join(2)
        self.assertFalse(worker.is_alive())

    def test_process_shorthand_and_log_shorthand(self):
        for value in (os.getpid(), self.log):
            client = Client(monitor=value)
            self.assertIsInstance(client.monitor, GDBMonitor)
        with subprocess.Popen([sys.executable, "-c", "pass"]) as process:
            client = Client(monitor=process)
            self.assertIs(client.monitor.process, process)

    def test_server_defaults_and_explicit_deadline(self):
        with patch.dict(sys.modules, {"gdb": Mock()}):
            server = importlib.import_module("gdbrpc.server")
        instance = server.Server(log_path=os.devnull, human_log_path=os.devnull)
        self.assertIsNone(instance._timeout)
        task = server.AsyncExec(GdbCommand("bt"))
        self.assertIsNone(task._timeout)
        with self.assertRaises(TimeoutError):
            server.AsyncExec(GdbCommand("bt"), timeout=0.001).get_result()
