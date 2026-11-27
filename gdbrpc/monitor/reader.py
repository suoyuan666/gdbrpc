############################################################################
# gdbrpc/monitor/reader.py
#
# SPDX-License-Identifier: Apache-2.0
#
# GDB-outside reader: live/reports reading, freshness, classification and
# verdicts. Must be importable from any plain Python process (test
# framework, CI, remote) and NEVER touches gdb.
#
############################################################################

import json
import os
import re
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from .sampler import (
    nspid_chain,
    process_start_epoch,
    thread_exists,
    thread_wchan,
)

DEFAULT_ROOT = "/tmp/gdbrpc-monitor"
ENV_F_THRESHOLD_S = "GDBRPC_MONITOR_F_THRESHOLD_S"

HIGH_RATE_MB_S = 1.0
ZERO_RATE_MB_S = 0.05


class MonitorTimeout(Exception):
    """Raised by wait_* helpers; carries the last assess() Verdict."""

    def __init__(self, message, verdict=None):
        super().__init__(message)
        self.verdict = verdict


@dataclass
class Verdict:
    """Three-level conclusion with an evidence chain."""

    level: str  # "healthy" | "watch" | "abnormal"
    subject: str  # "(session, req_seq, tag)" or "event-loop" / "emitter" / "process"
    evidence: List[Dict[str, Any]] = field(default_factory=list)

    def add(self, coord, reading, rule):
        self.evidence.append(
            {"coord": coord, "reading": reading, "rule": rule}
        )
        return self

    def __str__(self):
        return f"[{self.level}] {self.subject}: " + "; ".join(
            f"{item['rule']}={item['reading']}" for item in self.evidence
        ) or self.level


@dataclass
class Classification:
    """IO-layer fact + confidence; str() is the semantic token."""

    kind: str
    detail: Dict[str, Any] = field(default_factory=dict)

    def __str__(self):
        return self.kind


@dataclass
class SignatureRow:
    """One expectation row of the signature profile.

    All fields optional; rows are matched by (type, cmd_re). io is a
    classify() semantic token; gil_ok is the per-stall upper bound and must
    be >= the F threshold (unexecutable rows raise ValueError).
    """

    type: str
    cmd_re: Optional[str] = None
    io: Optional[str] = None
    time_bound: Optional[float] = None
    gil_ok: Optional[float] = None


# Default profile covering common workloads; new command types only add
# rows, no code changes. Unmatched types fall through to the
# implicit default row (no signature requirement).
DEFAULT_PROFILE = [
    SignatureRow(type="GdbCommand", cmd_re=r"^(gcore|nxgcore)", io="writing_storage"),
    SignatureRow(
        type="GdbCommand",
        cmd_re=r"^(c|continue|s|step|next|finish|wait)$",
        io="waiting_inferior",
    ),
    SignatureRow(type="GdbCommandBatch"),
    SignatureRow(type="ShellExec"),
    SignatureRow(type="PythonExec"),
]


class HealthReader:
    def __init__(self, dir=None, pid=None, root=None, f_threshold_s=None):
        self.root = root or DEFAULT_ROOT
        if dir is None and pid is not None:
            dir = os.path.join(self.root, str(pid))
        if dir is None:
            dir = self._discover_dir()
        self.dir = dir
        self.live_path = os.path.join(dir, "live.json")
        self.reports_path = os.path.join(dir, "reports.jsonl")
        if f_threshold_s is None:
            try:
                f_threshold_s = float(os.environ.get(ENV_F_THRESHOLD_S, "3"))
            except ValueError:
                f_threshold_s = 3.0
        self.f_threshold_s = f_threshold_s
        self._offset = 0
        self._profiles = list(DEFAULT_PROFILE)
        # first observation time per F form, for gil_ok style durations
        self._f_since: Dict[str, float] = {}
        self._last_io_totals: Optional[Dict[str, int]] = None

    # -- discovery ----------------------------------------------------------
    def _discover_dir(self):
        try:
            names = os.listdir(self.root)
        except OSError as e:
            raise FileNotFoundError(f"monitor root not found: {self.root}") from e
        dirs = sorted(n for n in names if n.isdigit())
        if not dirs:
            raise FileNotFoundError(f"no monitor dirs under {self.root}")
        if len(dirs) > 1:
            raise ValueError(
                f"multiple GDB instances monitor under {self.root} ({dirs}); "
                "specify pid= or dir="
            )
        return os.path.join(self.root, dirs[0])

    # -- raw reads ----------------------------------------------------------
    def snapshot(self) -> dict:
        """live.json content (last-value snapshot)."""
        with open(self.live_path) as f:
            return json.load(f)

    def reports(self, since=None):
        """Iterate completed-request reports incrementally.

        Consumers keep their own offset (``since``); rotation (size <
        offset) resets it. A same tag may appear twice: dispatch_timeout
        plus late completed - that is normal, dedup by (session, req_seq,
        tag) + t_done presence is the caller's business.
        """
        offset = self._offset if since is None else since
        if since is None:
            self._offset = offset
        try:
            size = os.path.getsize(self.reports_path)
        except OSError:
            return
        if size < offset:
            offset = 0  # rotated (rename + recreate)
            if since is None:
                self._offset = 0
        try:
            with open(self.reports_path) as f:
                f.seek(offset)
                data = f.read()
        except OSError:
            return
        if not data:
            return
        lines = data.split("\n")
        # keep only complete lines; a half-written tail is skipped and
        # re-read next time
        consumed = sum(len(line) + 1 for line in lines[:-1])
        if since is None:
            self._offset = offset + consumed
        for line in lines[:-1]:
            if not line.strip():
                continue
            try:
                yield json.loads(line)
            except ValueError:
                continue  # skip corrupt lines, keep going

    # -- freshness / F detection ---------------------------------------------
    def is_fresh(self, max_age=None, polls=2) -> bool:
        """F detection: seq unchanged across `polls` consecutive reads
        spanning ~max_age seconds means stale. A stopped marker always
        counts as fresh."""
        threshold = max_age if max_age is not None else self.f_threshold_s
        try:
            first = self.snapshot()
        except (OSError, ValueError):
            return False
        if first.get("stopped"):
            return True
        seq = first.get("emitter", {}).get("seq")
        for _ in range(max(1, polls)):
            time.sleep(threshold / max(1, polls))
            try:
                current = self.snapshot()
            except (OSError, ValueError):
                return False
            if current.get("stopped"):
                return True
            if current.get("emitter", {}).get("seq") != seq:
                return True
            seq = current.get("emitter", {}).get("seq")
        return False

    def _pid(self, snap):
        return snap.get("pid") or self._dir_pid()

    def _dir_pid(self):
        name = os.path.basename(os.path.normpath(self.dir))
        return int(name) if name.isdigit() else None

    def _process_state(self, pid):
        """'alive' | 'exited' | 'pid_reused' | 'namespace_mismatch'."""
        if pid is None:
            return "unknown"
        if not os.path.isdir(f"/proc/{pid}"):
            return "exited"
        chain = nspid_chain(pid)
        if chain and len(chain) > 1 and chain[0] != pid:
            # reader is in a different pid namespace than the writer
            return "namespace_mismatch"
        actual = process_start_epoch(pid)
        try:
            emitter_info = self.snapshot().get("emitter", {})
        except (OSError, ValueError):
            emitter_info = {}
        recorded = emitter_info.get("proc_start_time")
        if actual is not None and recorded is not None:
            if abs(actual - recorded) > 1.0:
                return "pid_reused"
        elif actual is not None:
            # no proc_start_time recorded (older emitter): fall back to the
            # emitter start wall clock with an uptime-tolerant bound
            recorded = emitter_info.get("start_time")
            if recorded is not None and abs(actual - recorded) > 60.0:
                return "pid_reused"
        return "alive"

    # -- classification matrix -----------------------------------------------
    def classify(self) -> Classification:
        try:
            snap = self.snapshot()
        except PermissionError:
            return Classification(
                "permission_denied",
                {"reason": "EACCES/EPERM: ownership mismatch, not process exit"},
            )
        except FileNotFoundError:
            state = self._process_state(self._dir_pid())
            if state in ("alive", "unknown"):
                return Classification(
                    "monitor_stopped",
                    {"reason": "monitor dir cleaned, pid still alive"},
                )
            return Classification(
                "stale", {"reason": f"monitor dir missing, process {state}"}
            )
        except ValueError as e:
            return Classification("stale", {"reason": f"unreadable live.json: {e}"})

        if snap.get("stopped"):
            return Classification(
                "monitor_stopped", {"reason": "emitter shut down cleanly"}
            )

        pid = self._pid(snap)
        state = self._process_state(pid)
        if state == "pid_reused":
            return Classification("stale", {"reason": "pid reused, stale dir"})
        if state == "namespace_mismatch":
            return Classification(
                "namespace_mismatch",
                {"reason": "reader and GDB live in different pid namespaces"},
            )

        if not self.is_fresh():
            # F triggered: discriminate the three forms via emitter_tid
            return self._classify_stale(snap)

        rpc = snap.get("rpc", {})
        if not rpc.get("queued") and not rpc.get("running"):
            inflight = rpc.get("inflight") or []
            if not any(item.get("state") != "fire_and_forget" for item in inflight):
                return Classification("idle", {"reason": "no inflight requests"})

        sample = snap.get("sample", {})
        return self._classify_sample(sample, snap.get("cmd", {}))

    def _classify_stale(self, snap):
        emitter = snap.get("emitter", {})
        pid, tid = snap.get("pid"), emitter.get("emitter_tid")
        if tid and not thread_exists(pid, tid):
            return Classification(
                "stale_emitter_dead",
                {"reason": "emitter tid gone from /proc: sampling thread died"},
            )
        wchan = thread_wchan(pid, tid) if tid else None
        if wchan and "futex" in wchan:
            return Classification(
                "stale_gil_blocked",
                {"reason": "emitter blocked on futex: main thread holds the GIL"},
            )
        if wchan:
            return Classification(
                "stale_emitter_stuck",
                {"reason": f"emitter stuck itself (wchan={wchan}), "
                           "not attributable to the main thread"},
            )
        return Classification("stale", {"reason": "seq stale, out-of-band probe "
                                                  "unavailable on this host"})

    def _classify_sample(self, sample, cmd):
        state = sample.get("state")
        syscall = sample.get("syscall")
        wchan = sample.get("wchan")
        detail = {
            "state": state,
            "syscall": syscall,
            "wchan": wchan,
            "io_scope": sample.get("io_scope"),
            "current_cmd": cmd.get("current"),
        }
        read_rate = sample.get("read_rate_MB_s") or 0.0
        write_rate = sample.get("write_rate_MB_s") or 0.0
        write_storage = sample.get("write_storage_rate_MB_s") or 0.0
        io_unavailable = not sample.get("io_available")

        if state == "S" and wchan and "ptrace" in str(wchan):
            detail["confidence"] = "high"
            return Classification("waiting_inferior", detail)
        if not io_unavailable and write_rate >= HIGH_RATE_MB_S and read_rate < HIGH_RATE_MB_S:
            if write_storage >= ZERO_RATE_MB_S:
                detail["confidence"] = (
                    "high" if sample.get("io_scope") == "thread" else "low"
                )
                return Classification("writing_storage", detail)
            detail["confidence"] = "medium"
            return Classification("writing_socket", detail)
        if not io_unavailable and read_rate >= HIGH_RATE_MB_S and write_rate < HIGH_RATE_MB_S:
            if syscall in ("process_vm_readv",):
                detail["confidence"] = "high"
                return Classification("reading_inferior", detail)
            # two-possible: procfs does not expose the fd (inferior mem fd
            # vs symbol/source file); attribute via cmd.current
            detail["confidence"] = "low"
            return Classification("reading_files", detail)
        if state == "R" and read_rate < HIGH_RATE_MB_S and write_rate < HIGH_RATE_MB_S:
            detail["confidence"] = "medium"
            return Classification("cpu_busy", detail)
        detail["confidence"] = "low"
        return Classification("unknown", detail)

    # -- signature profiles ---------------------------------------------------
    def register_profile(self, rows):
        for row in rows:
            if row.gil_ok is not None and row.gil_ok < self.f_threshold_s:
                # gil_ok is a scale marked on the F ruler; a smaller value is
                # unexecutable - fail loudly instead of silently dropping
                # violations in the (gil_ok, F threshold) gap.
                raise ValueError(
                    f"signature row {row.type!r}: gil_ok={row.gil_ok} < "
                    f"F threshold {self.f_threshold_s}; violations in that "
                    "gap are unobservable"
                )
        self._profiles.extend(rows)

    def _match_profile(self, request_type, cmds):
        for row in self._profiles:
            if row.type != request_type:
                continue
            if row.cmd_re is not None:
                joined = " ".join(cmds)
                if not any(re.search(row.cmd_re, cmd) for cmd in cmds + [joined]):
                    continue
            return row
        return None  # implicit default row

    # -- assess ------------------------------------------------------------------
    def _key(self, request=None, tag=None, req_seq=None, session=None):
        if request is not None:
            tag = request.tag
            req_seq = getattr(request, "req_seq", None)
            session = getattr(request, "session_uuid", None)
            if req_seq is None:
                # binding before call() leaves req_seq=None -> tag-only
                # matching collides across objects; fail loudly
                raise ValueError(
                    "request has no req_seq: bind after client.call() "
                    "filled the primary key"
                )
        return session, req_seq, tag

    def _find_reports(self, key):
        session, req_seq, tag = key
        completed = terminal = None
        # internal scans always read the whole file; the incremental offset
        # is reserved for the consumer-facing reports() API
        for record in self.reports(since=0):
            if record.get("tag") != tag:
                continue
            if req_seq is not None and record.get("req_seq") != req_seq:
                continue
            if session is not None and record.get("session") != session:
                continue
            if record.get("t_done") is not None:
                completed = record  # keep the latest late completion
            elif record.get("state") in ("dispatch_timeout", "dispatch_error"):
                terminal = record
        return completed, terminal

    def _find_inflight(self, key):
        session, req_seq, tag = key
        try:
            snap = self.snapshot()
        except (OSError, ValueError):
            return None, None
        for item in snap.get("rpc", {}).get("inflight") or []:
            if item.get("tag") != tag:
                continue
            if req_seq is not None and item.get("req_seq") != req_seq:
                continue
            return item, snap
        return None, snap

    def _io_progress(self, pid):
        """True when any cumulative IO counter grew since the last call
        (progress evidence - independent of rates)."""
        totals = {}
        try:
            with open(f"/proc/{pid}/io") as f:
                for line in f:
                    key, _, value = line.partition(":")
                    if key.strip() in ("rchar", "wchar", "read_bytes", "write_bytes"):
                        totals[key.strip()] = int(value)
        except (OSError, ValueError):
            return None
        previous = self._last_io_totals
        self._last_io_totals = totals
        if previous is None:
            return None  # first observation: no baseline yet
        return any(totals.get(k, 0) > previous.get(k, 0) for k in totals)

    def _f_duration(self, kind):
        now = time.monotonic()
        first = self._f_since.setdefault(kind, now)
        return now - first

    def assess(self, request=None, tag=None, req_seq=None, session=None) -> Verdict:
        """Fuse the four locating coordinates into a three-level Verdict."""
        key = self._key(request, tag, req_seq, session)
        session_id, req_seq_id, tag_id = key
        subject = f"({session_id},{req_seq_id},{tag_id})"
        verdict = Verdict("watch", subject)

        completed, terminal = self._find_reports(key)
        inflight, snap = self._find_inflight(key)

        # 1. terminal states from reports
        if completed is not None:
            verdict.level = "healthy"
            verdict.add(
                "reports",
                {
                    "state": completed.get("state"),
                    "total_ms": completed.get("total_ms"),
                    "queue_ms": completed.get("queue_ms"),
                    "cmds_ms": completed.get("cmds_ms"),
                },
                "completed_report",
            )
            return verdict
        if terminal is not None:
            verdict.level = "abnormal"
            verdict.add(
                "reports",
                {"state": terminal.get("state"), "t_start": terminal.get("t_start")},
                "terminal_report",
            )
            return verdict

        # 2. F / process-level evidence
        try:
            classification = self.classify()
        except Exception as e:
            classification = Classification("unknown", {"error": str(e)})
        kind = classification.kind
        if kind in ("stale_gil_blocked", "stale_emitter_dead", "stale_emitter_stuck"):
            gil_ok = self._gil_ok_for(inflight)
            duration = self._f_duration(kind)
            evidence = {
                "kind": kind,
                "duration_s": round(duration, 1),
                "detail": classification.detail,
            }
            verdict.add("f_signal", evidence, "freshness_stale")
            if kind == "stale_gil_blocked" and gil_ok is not None \
                    and duration > gil_ok:
                verdict.level = "abnormal"
                verdict.add("f_signal", {"gil_ok": gil_ok}, "gil_ok_exceeded")
            return verdict
        if kind == "stale":
            verdict.level = "abnormal"
            verdict.add("process", classification.detail, "process_stale")
            return verdict
        verdict.add("classify", {"kind": kind, **classification.detail}, "io_layer")

        # 3. inflight request judgment
        if inflight is None:
            verdict.add(
                "lookup",
                {"session": session_id, "req_seq": req_seq_id, "tag": tag_id},
                "no_matching_records",
            )
            return verdict

        item_state = inflight.get("state")
        if item_state == "fire_and_forget":
            verdict.add(
                "inflight",
                {"state": item_state, "duration_ms": inflight.get("duration_ms")},
                "fire_and_forget_inflight",
            )
            return verdict

        duration_ms = inflight.get("duration_ms") or 0.0
        row = self._match_profile(
            inflight.get("type"), [item.get("cmd", "") for item in inflight.get("cmds") or []]
        )
        progress = self._io_progress(self._pid(snap)) if snap else None

        if progress:
            verdict.add("progress", {"io_grew": True}, "progress_evidence")
            if row is not None and row.io is not None \
                    and kind != "unknown" and kind != row.io:
                # moving but not the way its type should (e.g. a
                # wait-inferior command burning CPU) -> watch
                verdict.add(
                    "signature",
                    {"expected": row.io, "observed": kind},
                    "signature_mismatch",
                )
            else:
                verdict.level = "healthy"
            return verdict

        time_bound = row.time_bound if row is not None else None
        if time_bound is None:
            time_bound = self._default_time_bound(inflight)
        if time_bound is not None and duration_ms > time_bound * 1000.0:
            verdict.level = "abnormal"
            verdict.add(
                "inflight",
                {"duration_ms": duration_ms, "time_bound_s": time_bound},
                "time_bound_exceeded_no_progress",
            )
            return verdict
        verdict.add(
            "inflight",
            {
                "state": item_state,
                "duration_ms": round(duration_ms, 1),
                "signature": "matched" if row is not None else "default",
                "progress": progress,
            },
            "watch_no_progress_yet",
        )
        return verdict

    def _gil_ok_for(self, inflight):
        row = None
        if inflight:
            row = self._match_profile(
                inflight.get("type"),
                [item.get("cmd", "") for item in inflight.get("cmds") or []],
            )
        return row.gil_ok if row is not None and row.gil_ok else None

    def _default_time_bound(self, inflight):
        return 300.0  # server default AsyncExec timeout

    # -- request profile --------------------------------------------------------
    def request_profile(self, request=None, tag=None, req_seq=None, session=None):
        key = self._key(request, tag, req_seq, session)
        completed, _ = self._find_reports(key)
        if completed is None:
            raise KeyError(f"no completed report for {key}")
        return {
            "deserialize_ms": completed.get("deserialize_ms"),
            "queue_ms": completed.get("queue_ms"),
            "cmds_ms": completed.get("cmds_ms"),
            "python_ms": completed.get("python_ms"),
            "total_ms": completed.get("total_ms"),
            "cmds": completed.get("cmds"),
            "state": completed.get("state"),
        }

    # -- wait helpers -------------------------------------------------------------
    def wait_until_idle(self, timeout=600, poll=0.5) -> bool:
        """Replaces blind sleeps; excludes legal long-term fire_and_forget
        inflight entries. Raises MonitorTimeout carrying the assess()
        Verdict, not a bare classify."""
        deadline = time.monotonic() + timeout
        while True:
            try:
                snap = self.snapshot()
                rpc = snap.get("rpc", {})
                idle = not rpc.get("queued") and not rpc.get("running")
            except (OSError, ValueError):
                idle = False  # cannot observe: keep waiting until timeout
            if idle:
                return True
            if time.monotonic() > deadline:
                raise MonitorTimeout(
                    f"not idle after {timeout}s", verdict=self.assess()
                )
            time.sleep(poll)

    def wait_request(
        self,
        request=None,
        tag=None,
        req_seq=None,
        session=None,
        timeout=600,
        abort_on=("abnormal",),
        poll=0.5,
    ) -> Verdict:
        """Single-request guardianship: healthy + progress -> keep waiting
        (adaptive timeout); abort_on hit -> early return with the Verdict."""
        key = self._key(request, tag, req_seq, session)
        deadline = time.monotonic() + timeout
        while True:
            verdict = self.assess(
                tag=key[2], req_seq=key[1], session=key[0]
            )
            if verdict.level in abort_on:
                return verdict
            completed, _ = self._find_reports(key)
            if completed is not None:
                return Verdict("healthy", verdict.subject).add(
                    "reports",
                    {"state": completed.get("state"),
                     "total_ms": completed.get("total_ms")},
                    "completed_report",
                )
            if time.monotonic() > deadline:
                raise MonitorTimeout(
                    f"request {verdict.subject} not settled after {timeout}s",
                    verdict=verdict,
                )
            time.sleep(poll)
