############################################################################
# gdbrpc/tests/test_client_response_matching.py
#
# SPDX-License-Identifier: Apache-2.0
#
# Regression tests for cross-request response mixing in Client.
#
# The legacy client consumed a single FIFO response queue in arrival
# order: the late response of a timed-out request was handed to the next
# call() as its own result, and _pending_requests[tag] was never cleared
# on timeout. Responses are now routed to per-tag mailboxes.
#
############################################################################

import logging
import os
import pickle
import threading
import time
import unittest
from unittest import mock

from gdbrpc.client import Client
from gdbrpc.utils import PacketStatus, Request, Response


def _frame(response, status=PacketStatus.NO_CALLBACK):
    return pickle.dumps((response, status))


class FakeSocket:
    def sendall(self, data):
        pass


def _connected_client():
    client = Client(log_level=logging.ERROR, log_path=os.devnull,
                    human_log_path=os.devnull)
    client._connected = True
    client._session_uuid = "sess-test"
    client._local_peer = "127.0.0.1:12345"
    client._socket = FakeSocket()
    return client


class TestResponseMatching(unittest.TestCase):
    @mock.patch("gdbrpc.client.socket_send")
    def test_late_response_never_reaches_next_call(self, _send):
        client = _connected_client()

        request_a = Request()
        with self.assertRaises(TimeoutError):
            client.call(request_a, timeout=0.2)

        # request A's late response arrives after the client timed out
        client._handle_frame(_frame(Response(request_a.tag, "late-of-A")))
        self.assertEqual(client._response.qsize(), 1)  # parked, not lost

        request_b = Request()
        result = {}
        thread = threading.Thread(
            target=lambda: result.__setitem__("b", client.call(request_b, timeout=5))
        )
        thread.start()
        time.sleep(0.05)
        client._handle_frame(_frame(Response(request_b.tag, "result-of-B")))
        thread.join(timeout=2)

        self.assertEqual(result.get("b"), "result-of-B")

    @mock.patch("gdbrpc.client.socket_send")
    def test_timeout_clears_pending_and_mailbox(self, _send):
        client = _connected_client()
        request = Request()
        with self.assertRaises(TimeoutError):
            client.call(request, timeout=0.1)

        self.assertNotIn(request.tag, client._pending_requests)
        self.assertNotIn(request.tag, client._mailboxes)
        self.assertTrue(client.no_pending_requests())

    @mock.patch("gdbrpc.client.socket_send")
    def test_concurrent_calls_receive_own_responses(self, _send):
        client = _connected_client()
        requests = [Request() for _ in range(4)]
        results = {}
        threads = [
            threading.Thread(
                target=lambda i=i, r=r: results.__setitem__(
                    i, client.call(r, timeout=5)
                )
            )
            for i, r in enumerate(requests)
        ]
        for thread in threads:
            thread.start()
        time.sleep(0.05)
        # responses arrive in reverse order
        for i, request in reversed(list(enumerate(requests))):
            client._handle_frame(
                _frame(Response(request.tag, f"payload-{i}"))
            )
        for thread in threads:
            thread.join(timeout=2)

        for i in range(4):
            self.assertEqual(results.get(i), f"payload-{i}")

    @mock.patch("gdbrpc.client.socket_send")
    def test_disconnect_wakes_mailbox_waiters(self, _send):
        client = _connected_client()
        errors = []

        def call():
            try:
                client.call(Request(), timeout=5)
            except Exception as error:
                errors.append(error)

        threads = [threading.Thread(target=call) for _ in range(3)]
        for thread in threads:
            thread.start()
        time.sleep(0.05)
        client.disconnect()
        for thread in threads:
            thread.join(timeout=2)

        self.assertEqual(len(errors), 3)
        self.assertTrue(
            all(isinstance(error, Exception) for error in errors)
        )
        self.assertTrue(client._response.empty())

    @mock.patch("gdbrpc.client.socket_send")
    def test_version_mismatch_reaches_all_waiters(self, _send):
        client = _connected_client()
        results = {}

        def call(i):
            try:
                results[i] = client.call(Request(), timeout=5)
            except Exception as error:
                results[i] = error

        threads = [threading.Thread(target=call, args=(i,)) for i in range(2)]
        for thread in threads:
            thread.start()
        time.sleep(0.05)
        client._handle_frame(
            _frame(Response(0, "server python version"), PacketStatus.PYTHON_VERSION_MISMATCH)
        )
        for thread in threads:
            thread.join(timeout=2)

        self.assertEqual(len(results), 2)
        for value in results.values():
            self.assertIn("server python version", str(value))


if __name__ == "__main__":
    unittest.main()
