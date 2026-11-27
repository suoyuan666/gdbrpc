############################################################################
# gdbrpc/monitor/sampler.py
#
# SPDX-License-Identifier: Apache-2.0
#
# Process/thread samplers for the gdbrpc monitor.
#
# psutil is the main path (cross-platform); Linux procfs direct reads
# enhance it with fields psutil does not expose (current syscall, wchan,
# per-thread io accounting). Both paths produce the same output contract
# Never imports gdb.
#
############################################################################

import os
import platform
import time

MB = 1024 * 1024

# syscall number -> name, per architecture (x86_64 table and
# asm-generic/unistd.h for aarch64/riscv64; arm32 EABI numbers). Only the
# syscalls the classification matrix needs are named; unknown numbers pass
# through as ints.
SYSCALL_TABLES = {
    "x86_64": {
        0: "read", 1: "write", 2: "open", 3: "close",
        17: "pread64", 18: "pwrite64", 19: "readv", 20: "writev",
        202: "futex", 232: "epoll_wait", 257: "openat",
        310: "process_vm_readv", 311: "process_vm_writev",
    },
    # asm-generic/unistd.h
    "aarch64": {
        63: "read", 64: "write", 65: "readv", 66: "writev",
        67: "pread64", 68: "pwrite64", 98: "futex",
        270: "process_vm_readv", 271: "process_vm_writev",
    },
    "riscv64": {
        63: "read", 64: "write", 65: "readv", 66: "writev",
        67: "pread64", 68: "pwrite64", 98: "futex",
        270: "process_vm_readv", 271: "process_vm_writev",
    },
    "armv7l": {
        3: "read", 4: "write", 145: "readv", 146: "writev",
        328: "pread64", 329: "pwrite64", 240: "futex",
        376: "process_vm_readv", 377: "process_vm_writev",
    },
}

WRITE_SYSCALLS = frozenset({"write", "writev", "pwrite64"})
READ_SYSCALLS = frozenset({"read", "pread64", "readv", "process_vm_readv"})

_IO_FIELDS = ("rchar", "wchar", "read_bytes", "write_bytes")


def _syscall_table():
    machine = platform.machine()
    return SYSCALL_TABLES.get(machine, {})


def syscall_name(nr):
    """Map a syscall number to a name using the table for this arch."""
    if nr is None:
        return None
    return _syscall_table().get(nr, nr)


def process_start_epoch(pid):
    """Return the process start time as an epoch float, or None.

    /proc/<pid>/stat field 22 (starttime) is ticks since boot; convert with
    btime(/proc/stat) + ticks / CLK_TCK. Never compare ticks against an
    epoch wall-clock directly.
    """
    try:
        with open(f"/proc/{pid}/stat", "rb") as f:
            stat = f.read().decode("utf-8", "replace")
        # field 22 (1-based) lies after comm which may contain spaces/parens
        rest = stat[stat.rindex(")") + 2:].split()
        ticks = float(rest[19])  # field 22 overall = 3 state + 19 -> index 19
        clk_tck = os.sysconf("SC_CLK_TCK")
        with open("/proc/stat") as f:
            for line in f:
                if line.startswith("btime"):
                    btime = float(line.split()[1])
                    return btime + ticks / clk_tck
    except (OSError, ValueError, IndexError):
        pass
    return None


def _read_thread_file(pid, tid, name):
    try:
        with open(f"/proc/{pid}/task/{tid}/{name}") as f:
            return f.read().strip()
    except OSError:
        return None


def thread_exists(pid, tid):
    return os.path.isdir(f"/proc/{pid}/task/{tid}")


def thread_wchan(pid, tid):
    """Kernel wchan symbol of a thread, or None (kptr_restrict=1 yields '0')."""
    text = _read_thread_file(pid, tid, "wchan")
    if not text:
        return None
    return text


def thread_state(pid, tid):
    text = _read_thread_file(pid, tid, "stat")
    if not text:
        return None
    try:
        rest = text[text.rindex(")") + 2:].split()
        return rest[0]
    except (ValueError, IndexError):
        return None


def thread_syscall_nr(pid, tid):
    """Current syscall number, or None when running in userspace/dead."""
    text = _read_thread_file(pid, tid, "syscall")
    if not text:
        return None
    first = text.split()[0]
    if not first.lstrip("-").isdigit():
        return None  # e.g. "running": no syscall context
    try:
        return int(first)
    except ValueError:
        return None


def _read_io_file(path):
    """Parse a procfs io file into the four counters, or None."""
    try:
        values = {}
        with open(path) as f:
            for line in f:
                key, _, value = line.partition(":")
                key = key.strip()
                if key in _IO_FIELDS:
                    values[key] = int(value)
        if len(values) == len(_IO_FIELDS):
            return values
    except (OSError, ValueError):
        pass
    return None


def nspid_chain(pid):
    """NSpid chain from /proc/<pid>/status, or None when not present."""
    try:
        with open(f"/proc/{pid}/status") as f:
            for line in f:
                if line.startswith("NSpid:"):
                    return [int(x) for x in line.split()[1:] if x.isdigit()]
    except (OSError, ValueError):
        pass
    return None


class Sampler:
    """Stateful sampler: computes rates from the previous counters.

    One instance per emitter. Progress evidence is the monotonic *_total
    counters; rates only attribute the current IO layer (bursty IO often
    shows zero rate at a poll point).
    """

    def __init__(self, pid, main_tid=None):
        self.pid = pid
        self.main_tid = main_tid or pid
        self._prev = None  # (monotonic_ts, counters dict, io_scope)

    def sample(self):
        result = {
            "source": "none",
            "state": None,
            "syscall_nr": None,
            "syscall": None,
            "wchan": None,
            "read_rate_MB_s": 0.0,
            "write_rate_MB_s": 0.0,
            "read_storage_rate_MB_s": 0.0,
            "write_storage_rate_MB_s": 0.0,
            "rchar_total": None,
            "wchar_total": None,
            "read_bytes_total": None,
            "write_bytes_total": None,
            "io_scope": None,
            "io_available": False,
        }
        if os.path.isdir("/proc/self/task"):
            self._sample_procfs(result)
        else:
            self._sample_psutil(result)
        return result

    # ------------------------------------------------------------------
    # Linux procfs path (source: "procfs")
    # ------------------------------------------------------------------
    def _sample_procfs(self, result):
        result["source"] = "procfs"
        result["state"] = thread_state(self.pid, self.main_tid)
        result["wchan"] = thread_wchan(self.pid, self.main_tid)
        nr = thread_syscall_nr(self.pid, self.main_tid)
        result["syscall_nr"] = nr
        result["syscall"] = syscall_name(nr)

        counters = _read_io_file(f"/proc/{self.pid}/task/{self.main_tid}/io")
        scope = "thread"
        if counters is None:
            # Kernel without per-thread io accounting: degrade to process
            # scope (includes monitor's own writes; lower confidence).
            counters = _read_io_file(f"/proc/{self.pid}/io")
            scope = "process"
        if counters is None:
            return
        result["io_available"] = True
        result["io_scope"] = scope
        now = time.monotonic()
        if self._prev is not None:
            prev_ts, prev, prev_scope = self._prev
            dt = now - prev_ts
            if dt > 0 and prev_scope == scope:
                for key, rate_key in (
                    ("rchar", "read_rate_MB_s"),
                    ("wchar", "write_rate_MB_s"),
                    ("read_bytes", "read_storage_rate_MB_s"),
                    ("write_bytes", "write_storage_rate_MB_s"),
                ):
                    result[rate_key] = max(
                        0.0, (counters[key] - prev[key]) / dt / MB
                    )
        self._prev = (now, counters, scope)
        result["rchar_total"] = counters["rchar"]
        result["wchar_total"] = counters["wchar"]
        result["read_bytes_total"] = counters["read_bytes"]
        result["write_bytes_total"] = counters["write_bytes"]

    # ------------------------------------------------------------------
    # psutil path for non-Linux hosts (source: "psutil")
    # ------------------------------------------------------------------
    def _sample_psutil(self, result):
        try:
            import psutil
        except ImportError:
            return  # source stays "none": accounting-only, visibly degraded
        result["source"] = "psutil"
        try:
            process = psutil.Process(self.pid)
            result["state"] = process.status()
            io = process.io_counters()
        except Exception:
            return
        counters = {
            "rchar": io.read_count if hasattr(io, "read_count") else io.read_bytes,
            "wchar": io.write_count if hasattr(io, "write_count") else io.write_bytes,
            "read_bytes": getattr(io, "read_bytes", 0),
            "write_bytes": getattr(io, "write_bytes", 0),
        }
        result["io_available"] = True
        result["io_scope"] = "process"
        now = time.monotonic()
        if self._prev is not None:
            prev_ts, prev, _ = self._prev
            dt = now - prev_ts
            if dt > 0:
                for key, rate_key in (
                    ("rchar", "read_rate_MB_s"),
                    ("wchar", "write_rate_MB_s"),
                    ("read_bytes", "read_storage_rate_MB_s"),
                    ("write_bytes", "write_storage_rate_MB_s"),
                ):
                    result[rate_key] = max(
                        0.0, (counters[key] - prev[key]) / dt / MB
                    )
        self._prev = (now, counters, "process")
        result["rchar_total"] = counters["rchar"]
        result["wchar_total"] = counters["wchar"]
        result["read_bytes_total"] = counters["read_bytes"]
        result["write_bytes_total"] = counters["write_bytes"]
