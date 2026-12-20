# SPDX-License-Identifier: Apache-2.0
"""Incremental reader for the structured (non-human) server log."""

import os
import re
from collections import OrderedDict
from dataclasses import dataclass, replace
from datetime import datetime
from pathlib import Path

from ..utils import TraceEvent


_HEADER = re.compile(
    rb"^[0-9-]+ [0-9:,]+ gdbrpc_server: peer=\S+ session=(\S+) req=(\d+) event=(\w+)\b"
)


@dataclass(frozen=True)
class RequestTrace:
    session: str
    req: str
    started_at: float | None = None
    returned_at: float | None = None
    dispatched: bool = False
    started: bool = False
    returned: bool = False
    result_seen: bool = False
    timed_out: bool = False
    error: bool = False

    @property
    def phase(self):
        if self.started and not self.returned:
            return "EXECUTING"
        if self.result_seen:
            return "RESULT_SEEN"
        if self.error:
            return "ERROR"
        if self.returned:
            return "RETURNED"
        if self.dispatched:
            return "DISPATCHED"
        return "RECEIVED"


_FLAGS = {
    TraceEvent.RECV: {},
    TraceEvent.DISPATCH: {"dispatched": True},
    TraceEvent.EXEC_START: {"started": True},
    TraceEvent.EXEC_END: {"returned": True},
    TraceEvent.DONE: {"result_seen": True},
    TraceEvent.TIMEOUT: {"timed_out": True},
    TraceEvent.ERROR: {"error": True},
}


class LogObserver:
    def __init__(self, path, limit=256):
        self.path = Path(path)
        self._requests = OrderedDict()
        self._limit = limit
        self._identity = None
        self._offset = 0
        self._anchor = b""
        self._prefix = b""

    def sample(self):
        try:
            with self.path.open("rb") as stream:
                self._read(stream)
        except OSError:
            return None
        return tuple(self._requests.values())

    def _read(self, stream):
        stat = os.fstat(stream.fileno())
        identity = stat.st_dev, stat.st_ino
        stream.seek(self._offset - len(self._anchor))
        if (identity != self._identity or stat.st_size < self._offset
                or stream.read(len(self._anchor)) != self._anchor):
            self._offset = 0
            self._identity = identity
            self._requests.clear()
            self._prefix = b""
        stream.seek(self._offset)
        while stream.tell() < stat.st_size:
            # Payloads may contain entire scripts. Only retain the header,
            # including when a line spans several samples.
            chunk = stream.readline(min(65536, stat.st_size - stream.tell()))
            if not chunk:
                break
            self._offset = stream.tell()
            self._prefix += chunk[:1024 - len(self._prefix)]
            if not chunk.endswith(b"\n"):
                continue
            match = _HEADER.match(self._prefix)
            self._prefix = b""
            if not match:
                continue
            session, req, event = (s.decode(errors="replace") for s in match.groups())
            if session == "unknown" or event not in _FLAGS:
                continue
            key = (session, req)
            trace = self._requests.pop(key, RequestTrace(session, req))
            fields = _FLAGS[event].copy()
            if event in (TraceEvent.EXEC_START, TraceEvent.EXEC_END):
                try:
                    stamp = datetime.strptime(
                        match[0][:23].decode("ascii"), "%Y-%m-%d %H:%M:%S,%f"
                    ).timestamp()
                except (ValueError, OverflowError, OSError):
                    stamp = None
                fields["started_at" if event == TraceEvent.EXEC_START else "returned_at"] = stamp
            self._requests[key] = replace(trace, **fields)
            if len(self._requests) > self._limit:
                self._requests.popitem(last=False)
        stream.seek(max(0, self._offset - 64))
        self._anchor = stream.read(min(64, self._offset))
