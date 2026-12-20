############################################################################
# gdbrpc/client.py
#
# SPDX-License-Identifier: Apache-2.0
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.  The
# ASF licenses this file to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance with the
# License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
# WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.  See the
# License for the specific language governing permissions and limitations
# under the License.
#
############################################################################

import json
import logging
import socket
import sys
import threading
import time
from concurrent.futures import Future, TimeoutError as FutureTimeout
from copy import copy
from dataclasses import dataclass, field
from typing import Any, Dict, Optional, Tuple
from uuid import uuid4

import cloudpickle as pickle
from gdbrpc.utils import (
    FRAME_HEADER_SIZE,
    HUMAN_ONLY_FIELDS,
    TraceEvent,
    PacketStatus,
    PostRequest,
    RemoteError,
    Request,
    format_endpoint,
    format_human_event,
    make_session_uuid,
    setup_file_logging,
    socket_recv,
    socket_send,
    truncate_text,
)


@dataclass
class PendingRequest:
    request: Request
    callback: Optional[PostRequest]
    future: Future = field(default_factory=Future)

    def fail_callback(self, error: Exception):
        if self.callback is not None:
            self.callback.error = error
            self.callback.finish.set()


class Client:
    def __init__(
        self,
        host: str = "localhost",
        port: int = 20819,
        log_level: int = logging.INFO,
        log_path: Optional[str] = None,
        timeout: Optional[float] = None,
        human_log_path: Optional[str] = None,
        *, monitor=None,
    ):
        self._host = host
        self._port = port
        self._timeout = timeout
        if monitor is not None:
            from .monitor.wait import as_monitor

            monitor = as_monitor(monitor)
        self.monitor = monitor
        self._socket: socket.socket
        self._connected = False
        self._session_uuid: Optional[str] = None
        self._local_peer: Optional[str] = None
        self._next_req_seq = 0
        self._pending: Dict[int, PendingRequest] = {}
        self._send_lock = threading.Lock()
        self._request_lock = threading.Lock()

        self._logger, self._human_logger = setup_file_logging(
            __name__, "gdbrpc_client", log_level, log_path, human_log_path
        )

    def _log_human_event(
        self, event: TraceEvent, request: Optional[Request] = None, **fields
    ) -> None:
        message = format_human_event("client", event, request, **fields)
        if message is not None:
            self._human_logger.info(message)

    def _log_event(
        self, event: TraceEvent, request: Optional[Request] = None, **fields
    ) -> None:
        parts = [f"peer={self._local_peer or 'unknown'}"]
        parts.append(f"session={self._session_uuid or 'unknown'}")
        if request is not None:
            parts.append(f"req={request.req_seq or 'unknown'}")
        parts.append(f"event={event.value}")
        for key, value in fields.items():
            if value is None or key in HUMAN_ONLY_FIELDS:
                continue
            parts.append(f"{key}={value}")
        self._logger.info(" ".join(parts))
        self._log_human_event(event, request, **fields)

    def _payload_text(self, payload: Any, limit: Optional[int] = 256) -> str:
        text = payload if isinstance(payload, str) else str(payload)
        return json.dumps(truncate_text(text, limit))

    def _counts(self) -> Tuple[int, int]:
        with self._request_lock:
            return len(self._pending), sum(
                item.callback is not None for item in self._pending.values()
            )

    def connect(self):
        try:
            self._socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self._socket.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            self._socket.connect((self._host, self._port))
            self._connected = True
            self._session_uuid = make_session_uuid()
            self._next_req_seq = 0
            self._local_peer = format_endpoint(self._socket.getsockname())
            self._log_event(
                TraceEvent.CONNECT, target=format_endpoint((self._host, self._port))
            )

            threading.Thread(
                target=self._listen_responses, daemon=True, args=(self._socket,)
            ).start()

            return True
        except Exception as e:
            self._logger.error(f"Failed to connect {self._host}:{self._port}: {e}")
            return False

    def _listen_responses(self, socket: socket.socket):
        try:
            while self._connected:
                data_bytes = socket_recv(socket)
                self._handle_frame(data_bytes)
        except ConnectionError:
            self._logger.info("Connection closed by server")
            self.disconnect()
        except OSError as e:
            if self._connected:
                self._logger.error(f"Error receiving data: {e}")
            else:
                self._logger.debug(f"Socket closed during client shutdown: {e}")
            self.disconnect()
        except Exception as e:
            self._logger.error(f"Error receiving data: {e}")
            self.disconnect()

    def _handle_frame(self, data_bytes: bytes):
        response, status = pickle.loads(data_bytes)
        
        if status == PacketStatus.PYTHON_VERSION_MISMATCH:
            message = f"{response.payload}\nclient python version: {sys.version}"
            self._fail_pending("PythonVersionMismatch", message)
            self._log_event(
                TraceEvent.RECV, stage="error", status="python_version_mismatch",
                payload=self._payload_text(message),
                payload_full=self._payload_text(message, limit=None),
            )
            return

        # Claim completion under the same lock as timeout and disconnect.
        # A callback request stays registered after its ACK.
        with self._request_lock:
            pending = self._pending.get(response.tag)
            if pending is None:
                self._logger.debug("Ignoring stale response tag=%s", response.tag)
                return
            request, callback = pending.request, pending.callback
            if status == PacketStatus.HAS_CALLBACK:
                if callback is None:
                    raise ValueError("Unexpected callback")
                # Dispatch can fail before the server sends an ACK.
                if not pending.future.done():
                    if not isinstance(response.payload, RemoteError):
                        response.payload = RemoteError("DispatchError", str(response.payload))
                    pending.future.set_exception(response.payload)
                del self._pending[response.tag]
            else:
                if isinstance(response.payload, RemoteError):
                    pending.future.set_exception(response.payload)
                    pending.fail_callback(response.payload)
                    del self._pending[response.tag]
                else:
                    pending.future.set_result(response.payload)
                    if callback is None:
                        del self._pending[response.tag]
        
        self._log_event(
            TraceEvent.TRANSPORT_RECV_LEN,
            request,
            bytes=FRAME_HEADER_SIZE,
            frame_bytes=len(data_bytes),
            source=format_endpoint((self._host, self._port)),
        )
        self._log_event(
            TraceEvent.TRANSPORT_RECV_BODY,
            request,
            bytes=len(data_bytes),
            source=format_endpoint((self._host, self._port)),
        )

        if status == PacketStatus.HAS_CALLBACK:
            assert callback is not None
            try:
                if isinstance(response.payload, RemoteError):
                    callback.error = response.payload
                else:
                    callback(response.payload)
                self._log_event(
                    TraceEvent.CALLBACK,
                    request,
                    stage="result",
                    status="ok",
                    callback=f"{callback.__class__.__name__}",
                    callback_dump=callback.callback_dump(),
                    payload=self._payload_text(response.payload),
                    payload_full=self._payload_text(response.payload, limit=None),
                )
            except Exception as e:
                callback.error = e
                self._log_event(
                    TraceEvent.ERROR,
                    request,
                    stage="callback",
                    status="error",
                    callback=f"{callback.__class__.__name__}",
                    callback_dump=callback.callback_dump(),
                    error=self._payload_text(str(e)),
                )
            finally:
                callback.finish.set()
        else:
            self._log_event(
                TraceEvent.RECV,
                request,
                stage="ack" if callback is not None else "result",
                status="ok",
                payload=self._payload_text(response.payload),
                payload_full=self._payload_text(response.payload, limit=None),
            )

    def _fail_pending(self, kind: str, message: str):
        with self._request_lock:
            for item in self._pending.values():
                error = RemoteError(kind, message)
                if not item.future.done():
                    item.future.set_exception(error)
                item.fail_callback(
                    ConnectionError(message) if kind == "ConnectionError" else error
                )
            self._pending.clear()

    def disconnect(self):
        with self._request_lock:
            self._connected = False
        self._fail_pending("ConnectionError", "Connection closed before request completed")
        self._log_event(
            TraceEvent.DISCONNECT, target=format_endpoint((self._host, self._port))
        )
        if hasattr(self, "_socket"):
            try:
                self._socket.close()
            except Exception as e:
                self._logger.error(f"Error closing socket: {e}")

    def no_pending_requests(self) -> bool:
        with self._request_lock:
            return not self._pending

    def call(
        self,
        request: Request,
        post_request: Optional[PostRequest] = None,
        timeout: Optional[float] = None,
        *, on_status=None, stop_when=None,
    ):
        """Wait for a result (or callback ACK). A stop policy abandons only this wait."""
        if not isinstance(request, Request):
            raise TypeError("request must be a Request instance")
        if post_request is not None and not isinstance(post_request, PostRequest):
            raise TypeError("post_request must be a PostRequest instance or None")

        actual_timeout = self._timeout if timeout is None else timeout
        if actual_timeout is not None and not (0 <= actual_timeout <= threading.TIMEOUT_MAX):
            raise ValueError("timeout must be non-negative and finite")
        if self.monitor is None and (on_status is not None or stop_when is not None):
            raise ValueError("on_status and stop_when require Client(monitor=...)")

        # Each invocation needs a stable wire identity, including retries
        # and concurrent submissions of the same Request instance.
        request = copy(request)
        request.tag = uuid4().int
        pending = PendingRequest(request, post_request)
        with self._request_lock:
            if not self._connected:
                raise ConnectionError("Not connected to server")
            if self._session_uuid is None or self._local_peer is None:
                raise ConnectionError("Session is not initialized")
            connection = self._socket
            self._next_req_seq += 1
            request.req_seq = f"{self._next_req_seq:04d}"
            request.session_uuid = self._session_uuid
            request.peer = self._local_peer
            self._pending[request.tag] = pending

        try:
            self._send_request(connection, request, post_request)
        except Exception as error:
            with self._request_lock:
                removed = self._pending.pop(request.tag, None)
            if removed is not None:
                pending.fail_callback(error)
            raise

        started_at = time.monotonic()
        try:
            if self.monitor is not None:
                from .monitor.wait import wait_for_response

                return wait_for_response(
                    pending.future, self.monitor, request, actual_timeout, on_status, stop_when
                )
            return pending.future.result(timeout=actual_timeout)
        except FutureTimeout:
            with self._request_lock:
                # A result or ACK may have won the race with the timeout.
                if pending.future.done():
                    return pending.future.result()
                del self._pending[request.tag]
            error = TimeoutError("Request timed out")
            pending.fail_callback(error)
            requests, callbacks = self._counts()
            self._log_event(
                TraceEvent.TIMEOUT,
                request,
                stage="waiting_result",
                target="transport_recv",
                timeout_s=actual_timeout,
                elapsed_s=f"{time.monotonic() - started_at:.3f}",
                dump=request.dump(),
                callback=type(post_request).__name__ if post_request else None,
                callback_dump=post_request.callback_dump() if post_request else None,
                pending_requests=requests,
                pending_callbacks=callbacks,
                note="Client did not receive response within timeout",
            )
            raise error from None
        except BaseException as error:
            # Abandon only this wait. A completed ACK still owns its callback.
            with self._request_lock:
                if not pending.future.done():
                    self._pending.pop(request.tag, None)
                    pending.fail_callback(error)
            raise

    def _send_request(self, connection, request, post_request):
        has_callback = post_request is not None
        callback_type = type(post_request).__name__ if has_callback else None
        callback_dump = post_request.callback_dump() if has_callback else None
        payload = {
            "request": request,
            "status": PacketStatus.HAS_CALLBACK if has_callback else PacketStatus.NO_CALLBACK,
            "callback_type": callback_type,
            "callback_dump": callback_dump,
        }

        self._log_event(
            TraceEvent.SEND,
            request,
            type=request.__class__.__name__,
            dump=request.dump(),
            **(
                {"callback": callback_type, "callback_dump": callback_dump}
                if post_request is not None
                else {}
            ),
            target=format_endpoint((self._host, self._port)),
        )

        data = pickle.dumps(payload)
        with self._send_lock:
            socket_send(connection, data)
        self._log_event(
            TraceEvent.TRANSPORT_SEND_LEN,
            request,
            bytes=FRAME_HEADER_SIZE,
            frame_bytes=len(data),
            target=format_endpoint((self._host, self._port)),
        )
        self._log_event(
            TraceEvent.TRANSPORT_SEND_BODY,
            request,
            bytes=len(data),
            target=format_endpoint((self._host, self._port)),
        )
