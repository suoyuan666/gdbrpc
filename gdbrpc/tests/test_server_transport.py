# SPDX-License-Identifier: Apache-2.0

import os
import sys
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest import mock

import cloudpickle as pickle

from gdbrpc.utils import FRAME_HEADER_SIZE, PacketStatus, Request


class TestServerTransport(unittest.TestCase):
    def test_response_writes_are_serialized_per_connection(self):
        with mock.patch.dict(sys.modules, {"gdb": mock.Mock(spec=["post_event"])}):
            import gdbrpc.server as server

        rpc = server.Server(log_path=os.devnull, human_log_path=os.devnull)
        rpc.running = True
        slow, other = mock.Mock(), mock.Mock()
        writing = threading.Event()
        release = threading.Event()
        second_ready = threading.Event()
        payload = pickle.dumps((Request(), PacketStatus.NO_CALLBACK))

        def block_first_write(frame):
            if not writing.is_set():
                writing.set()
                release.wait(timeout=5)

        def second_frame():
            if not writing.wait(timeout=2):
                raise ConnectionError()
            second_ready.set()
            raise ValueError("version mismatch")

        slow.recv_frame.side_effect = [payload, second_frame, ConnectionError()]
        other.recv_frame.side_effect = [ValueError("version mismatch"), ConnectionError()]

        def receive(client):
            frame = client.recv_frame()
            return frame() if callable(frame) else frame

        slow.sendall.side_effect = block_first_write
        with (
            mock.patch.object(server, "socket_recv", side_effect=receive),
            mock.patch.object(server.gdb, "post_event"),
            mock.patch.object(server.AsyncExec, "get_result", return_value="ok"),
            ThreadPoolExecutor(max_workers=2) as pool,
        ):
            first = pool.submit(rpc._process_requests, slow, ("localhost", 1))
            try:
                self.assertTrue(second_ready.wait(timeout=2))
                # A second connection can finish while the first is blocked.
                pool.submit(rpc._process_requests, other, ("localhost", 2)).result(2)
                other.sendall.assert_called_once()
                self.assertEqual(slow.sendall.call_count, 1)
            finally:
                release.set()
            first.result(timeout=2)

        statuses = [
            pickle.loads(call.args[0][FRAME_HEADER_SIZE:])[1]
            for call in slow.sendall.call_args_list
        ]
        self.assertEqual(
            statuses, [PacketStatus.NO_CALLBACK, PacketStatus.PYTHON_VERSION_MISMATCH]
        )
