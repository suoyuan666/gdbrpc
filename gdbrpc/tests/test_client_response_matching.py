# SPDX-License-Identifier: Apache-2.0

import logging
import os
import queue
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest import mock

import cloudpickle as pickle

from gdbrpc.client import Client
from gdbrpc.utils import PacketStatus, PostRequest, RemoteError, Request, Response


class TestResponseMatching(unittest.TestCase):
    def setUp(self):
        self.client = Client(
            log_level=logging.ERROR, log_path=os.devnull,
            human_log_path=os.devnull, timeout=2,
        )
        self.client._connected = True
        self.client._session_uuid = "sess-test"
        self.client._local_peer = "127.0.0.1:12345"
        self.client._socket = mock.Mock()
        self.sent = queue.Queue()
        patch = mock.patch("gdbrpc.client.socket_send")
        self.send = patch.start()
        self.addCleanup(patch.stop)
        self.send.side_effect = lambda sock, data: self.sent.put(
            pickle.loads(data)["request"]
        )
        self.pool = ThreadPoolExecutor(max_workers=4)
        self.addCleanup(self.pool.shutdown)
        self.addCleanup(self.client.disconnect)

    def receive(self, tag, value, status=PacketStatus.NO_CALLBACK):
        self.client._handle_frame(pickle.dumps((Response(tag, value), status)))

    def test_retry_ignores_late_response(self):
        request = Request()
        with self.assertRaises(TimeoutError):
            self.client.call(request, timeout=0)
        first = self.sent.get(timeout=1)
        self.assertTrue(self.client.no_pending_requests())
        retry = self.pool.submit(self.client.call, request)
        second = self.sent.get(timeout=1)
        self.assertNotEqual(first.tag, second.tag)
        self.receive(first.tag, "late")
        self.receive(second.tag, "fresh")
        self.assertEqual(retry.result(timeout=1), "fresh")
        self.assertTrue(self.client.no_pending_requests())

    def test_reverse_order(self):
        calls = []
        for _ in range(4):
            call = self.pool.submit(self.client.call, Request())
            calls.append((call, self.sent.get(timeout=1).tag))
        for call, tag in reversed(calls):
            self.receive(tag, tag)
        for call, tag in calls:
            self.assertEqual(call.result(timeout=1), tag)

    def test_callback_survives_ack(self):
        callback = PostRequest()
        with mock.patch.object(PostRequest, "__call__") as invoke:
            call = self.pool.submit(self.client.call, Request(), callback)
            tag = self.sent.get(timeout=1).tag
            self.receive(tag, tag)
            self.assertEqual(call.result(timeout=1), tag)
            self.assertFalse(callback.finish.is_set())
            self.assertFalse(self.client.no_pending_requests())
            self.receive(tag, "done", PacketStatus.HAS_CALLBACK)
            self.receive(tag, "duplicate", PacketStatus.HAS_CALLBACK)
            invoke.assert_called_once_with("done")
        self.assertTrue(callback.finish.is_set())
        self.assertTrue(self.client.no_pending_requests())

    def test_callback_timeout_ignores_both_frames(self):
        callback = PostRequest()
        with self.assertRaises(TimeoutError):
            self.client.call(Request(), callback, timeout=0)
        tag = self.sent.get(timeout=1).tag
        self.receive(tag, tag)
        self.receive(tag, "late", PacketStatus.HAS_CALLBACK)
        self.assertTrue(callback.finish.is_set())
        self.assertIsInstance(callback.error, TimeoutError)
        self.assertTrue(self.client.no_pending_requests())

    def test_dispatch_failure_before_ack(self):
        callback = PostRequest()
        call = self.pool.submit(self.client.call, Request(), callback)
        tag = self.sent.get(timeout=1).tag
        self.receive(tag, "Error: dispatch failed", PacketStatus.HAS_CALLBACK)
        with self.assertRaisesRegex(RemoteError, "dispatch failed"):
            call.result(timeout=1)
        self.assertTrue(callback.finish.is_set())
        self.assertIsInstance(callback.error, RemoteError)
        self.assertTrue(self.client.no_pending_requests())

    def test_disconnect_after_ack(self):
        callback = PostRequest()
        call = self.pool.submit(self.client.call, Request(), callback)
        tag = self.sent.get(timeout=1).tag
        self.receive(tag, tag)
        self.assertEqual(call.result(timeout=1), tag)
        self.client.disconnect()
        self.assertTrue(callback.finish.is_set())
        self.assertIsInstance(callback.error, ConnectionError)
        self.assertTrue(self.client.no_pending_requests())

    def test_serialization_failure(self):
        with mock.patch("gdbrpc.client.pickle.dumps", side_effect=TypeError):
            with self.assertRaises(TypeError):
                self.client.call(Request())
        self.assertTrue(self.client.no_pending_requests())

    def test_send_failure(self):
        self.send.side_effect = OSError("send failed")
        with self.assertRaises(OSError):
            self.client.call(Request())
        self.assertTrue(self.client.no_pending_requests())

    def test_version_mismatch_wakes_all_waiters(self):
        calls = [self.pool.submit(self.client.call, Request()) for _ in range(2)]
        for _ in calls:
            self.sent.get(timeout=1)
        self.receive(0, "server python version", PacketStatus.PYTHON_VERSION_MISMATCH)
        for call in calls:
            with self.assertRaisesRegex(RemoteError, "server python version"):
                call.result(timeout=1)
        self.assertTrue(self.client.no_pending_requests())
