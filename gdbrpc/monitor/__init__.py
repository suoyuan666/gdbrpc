############################################################################
# gdbrpc/monitor/__init__.py
#
# SPDX-License-Identifier: Apache-2.0
#
# Facade: inside GDB the emitter is auto-exposed; without gdb the emitter
# refuses to start - `import gdbrpc.monitor` must always succeed.
#
############################################################################

from . import emitter as _emitter

# --- GDB-internal emitter API (no-ops when the emitter is not running) ---
track = _emitter.track                      # wrap callables for post_event
pre_recv = _emitter.pre_recv                # t_recv capture
note_recv = _emitter.note_recv              # request received
note_submitted = _emitter.note_submitted    # request submitted
note_terminal = _emitter.note_terminal      # terminal state
start = _emitter.start                      # bound to Server.start()
stop = _emitter.stop                        # bound to Server.stop()
is_running = _emitter.is_running
status_summary = _emitter.status_summary    # for `gdbrpc status`

__all__ = [
    "is_running",
    "note_recv",
    "note_submitted",
    "note_terminal",
    "pre_recv",
    "start",
    "status_summary",
    "stop",
    "track",
]
