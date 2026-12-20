# SPDX-License-Identifier: Apache-2.0
"""Read Linux counters from the observer's local PID namespace."""

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class ProcessSample:
    state: str | None = None
    cpu_seconds: float | None = None
    main_cpu_seconds: float | None = None
    main_state: str | None = None
    wchan: str | None = None
    rchar: int | None = None
    wchar: int | None = None
    read_bytes: int | None = None
    write_bytes: int | None = None
    rss_kib: int | None = None
    threads: int | None = None
    identity_changed: bool = False


def _read(path):
    try:
        return path.read_text(errors="replace").strip()
    except OSError:
        return ""


def _fields(path):
    values = {}
    for line in _read(path).splitlines():
        key, _, value = line.partition(":")
        parts = value.split()
        if parts and parts[0].isdigit():
            values[key] = int(parts[0])
    return values


class ProcfsObserver:
    def __init__(self, pid: int, root="/proc", ticks=None):
        self.path = Path(root) / str(pid)
        self.main = self.path / "task" / str(pid)
        self.ticks = ticks or os.sysconf("SC_CLK_TCK")
        self.starttime = None

    def _stat(self, path):
        # comm may contain spaces and ')' characters. Index zero is field 3.
        fields = _read(path / "stat").rpartition(")")[2].split()
        try:
            cpu = (int(fields[11]) + int(fields[12])) / self.ticks
            return fields[0], cpu, int(fields[19])
        except (IndexError, ValueError):
            return None, None, None

    def sample(self):
        state, cpu, start = self._stat(self.path)
        if start is None:
            return ProcessSample()
        if self.starttime is None:
            self.starttime = start
        if self.starttime != start:
            return ProcessSample(identity_changed=True)
        main_state, main_cpu, _ = self._stat(self.main)
        io = _fields(self.path / "io")
        status = _fields(self.path / "status")
        wchan = _read(self.main / "wchan")
        # Reject a mixed sample if the PID disappeared or was reused mid-read.
        end = self._stat(self.path)[2]
        if end != start:
            return ProcessSample(identity_changed=end is not None)
        return ProcessSample(
            state, cpu, main_cpu, main_state, wchan if wchan not in ("", "0") else None,
            io.get("rchar"), io.get("wchar"), io.get("read_bytes"),
            io.get("write_bytes"), status.get("VmRSS"), status.get("Threads"),
        )
