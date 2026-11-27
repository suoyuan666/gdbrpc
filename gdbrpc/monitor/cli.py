############################################################################
# gdbrpc/monitor/cli.py
#
# SPDX-License-Identifier: Apache-2.0
#
# gdbrpc-monitor CLI: watch / report / summary.
#
############################################################################

import argparse
import json
import os
import sys
import time

from .reader import HealthReader


def _colors():
    if not sys.stdout.isatty():
        return {"healthy": "", "watch": "", "abnormal": "", "reset": ""}
    return {
        "healthy": "\033[32m",
        "watch": "\033[33m",
        "abnormal": "\033[31m",
        "reset": "\033[0m",
    }


def _watch(reader, interval):
    colors = _colors()
    try:
        while True:
            line = _summary_line(reader, colors)
            print(line, flush=True)
            time.sleep(interval)
    except KeyboardInterrupt:
        pass


def _summary_line(reader, colors):
    try:
        snap = reader.snapshot()
    except FileNotFoundError:
        return f"{_now()} no live.json under {reader.dir}"
    except PermissionError:
        return (
            f"{_now()} permission_denied: check owner of {reader.dir} "
            "(0700) vs your uid"
        )
    except ValueError as e:
        return f"{_now()} unreadable live.json: {e}"

    classification = reader.classify()
    rpc = snap.get("rpc", {})
    cmd = snap.get("cmd", {})
    f_state = "fresh"
    if classification.kind.startswith("stale"):
        f_state = "F!"
    elif snap.get("stopped"):
        f_state = "stopped"
    color = colors["watch"]
    return (
        f"{_now()} seq={snap.get('emitter', {}).get('seq')} "
        f"queued={rpc.get('queued', 0)} running={rpc.get('running', 0)} "
        f"cmd={cmd.get('current') or '-'} "
        f"{f_state} classify={classification.kind}"
        f"{color if f_state == 'F!' else ''}"
    )


def _now():
    return time.strftime("%H:%M:%S")


def _report(reader, follow):
    try:
        for record in reader.reports():
            print(json.dumps(record, ensure_ascii=False), flush=True)
    except FileNotFoundError:
        print(f"no reports.jsonl under {reader.dir}", file=sys.stderr)
        return 1
    if follow:
        try:
            while True:
                for record in reader.reports():
                    print(json.dumps(record, ensure_ascii=False), flush=True)
                time.sleep(0.5)
        except KeyboardInterrupt:
            pass
    return 0


def _summary(reader, as_json):
    out = {"dir": reader.dir}
    try:
        out["live"] = reader.snapshot()
    except FileNotFoundError:
        out["live"] = None
        out["classify"] = "stale"
    except PermissionError:
        out["live"] = None
        out["classify"] = "permission_denied"
    else:
        out["classify"] = str(reader.classify())
        try:
            verdict = reader.assess()
            out["assess"] = {
                "level": verdict.level,
                "subject": verdict.subject,
                "evidence": verdict.evidence,
            }
        except ValueError:
            pass  # assess without a bound request is best-effort here
    if as_json:
        print(json.dumps(out, ensure_ascii=False, indent=2))
    else:
        live = out.get("live")
        if live is None:
            print(f"{reader.dir}: {out.get('classify')}")
            return 1
        rpc = live.get("rpc", {})
        cmd = live.get("cmd", {})
        sample = live.get("sample", {})
        emitter = live.get("emitter", {})
        print(f"dir:          {reader.dir}")
        print(f"pid:          {live.get('pid')}  seq={emitter.get('seq')}")
        print(
            f"rpc:          queued={rpc.get('queued')} "
            f"running={rpc.get('running')} "
            f"fire_and_forget={rpc.get('fire_and_forget', 0)}"
        )
        print(f"current cmd:  {cmd.get('current') or '-'}")
        print(
            f"sample:       source={sample.get('source')} state={sample.get('state')} "
            f"syscall={sample.get('syscall')} "
            f"rd={sample.get('read_rate_MB_s', 0):.1f}MB/s "
            f"wr={sample.get('write_rate_MB_s', 0):.1f}MB/s "
            f"wr_storage={sample.get('write_storage_rate_MB_s', 0):.1f}MB/s"
        )
        print(f"classify:     {out.get('classify')}")
        if "assess" in out:
            verdict = out["assess"]
            print(f"assess:       [{verdict['level']}] {verdict['subject']}")
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(
        prog="gdbrpc-monitor",
        description="Observe what the gdbrpc server inside GDB is doing "
        "(out-of-band, file based)",
    )
    parser.add_argument("--pid", type=int, help="GDB process id (auto-discovers dir)")
    parser.add_argument("--dir", help="monitor dir (default: auto-discover)")
    parser.add_argument("--root", default=None, help="monitor root directory")
    sub = parser.add_subparsers(dest="command", required=True)

    watch = sub.add_parser("watch", help="realtime one-line summary per interval")
    watch.add_argument("--interval", type=float, default=1.0)

    report = sub.add_parser("report", help="completed-request reports")
    report.add_argument("--follow", action="store_true")

    summary = sub.add_parser("summary", help="single snapshot for scripts/CI")
    summary.add_argument("--json", action="store_true")

    args = parser.parse_args(argv)

    directory = args.dir or (
        os.path.join(args.root or HealthReader(None).root, str(args.pid))
        if args.pid is not None
        else None
    )
    try:
        reader = HealthReader(dir=directory, pid=args.pid, root=args.root)
    except (FileNotFoundError, ValueError) as e:
        print(f"error: {e}", file=sys.stderr)
        return 2

    if args.command == "watch":
        _watch(reader, args.interval)
        return 0
    if args.command == "report":
        return _report(reader, args.follow)
    if args.command == "summary":
        return _summary(reader, args.json)
    parser.print_usage()
    return 2


if __name__ == "__main__":
    sys.exit(main())
