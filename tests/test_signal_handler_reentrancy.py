"""SIGTERM while the process is mid-write to stdout must shut down gracefully.

CPython runs a signal handler between bytecodes of the main thread. If the handler writes to
stdout while a write to stdout is already in progress (for example, blocked on a full pipe),
the handler's write re-enters the buffered writer and raises ``RuntimeError: reentrant call
inside <stdout>``. The handler therefore must not do I/O; the receipt is logged from normal code.
"""

import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest


REPO_ROOT = Path(__file__).resolve().parents[1]

# Installs the real signal_handler, reports readiness on stderr, then writes to stdout in a tight
# loop until the handler sets the shutdown flag. The loop exits through the same normal-code path
# main() uses: log the recorded signal, flush, and return 0.
CHILD = """
import signal
import sys

import brainzgraphinator.brainzgraphinator as service

signal.signal(signal.SIGTERM, service.signal_handler)
sys.stderr.write("READY\\n")
sys.stderr.flush()

line = "x" * 4096 + "\\n"
while not service.shutdown_requested:
    sys.stdout.write(line)

service._log_shutdown_request()
sys.stdout.flush()
"""

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="POSIX signal delivery")


def test_sigterm_during_stdout_write_exits_gracefully() -> None:
    proc = subprocess.Popen(  # noqa: S603 -- runs this interpreter with a fixed, test-owned script
        [sys.executable, "-c", CHILD],
        cwd=REPO_ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        assert proc.stderr is not None
        assert proc.stderr.readline() == b"READY\n"
        # The child fills the stdout pipe (nothing reads it yet) and blocks inside write().
        time.sleep(0.5)
        proc.send_signal(signal.SIGTERM)
        # Drain stdout so the blocked write can finish and the loop can observe the flag.
        stdout, stderr = proc.communicate(timeout=30)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()

    err_text = stderr.decode(errors="replace")
    assert "reentrant" not in err_text, err_text
    assert "Traceback" not in err_text, err_text
    assert proc.returncode == 0, err_text
    assert b"Received signal, initiating graceful shutdown" in stdout
