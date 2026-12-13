"""
NemesIIS w3wp→cmd assessment — Prefect process-worker flow.

Authorized security-control validation only. Emulates the classic IIS worker
parent/child chain (masqueraded w3wp.exe → cmd.exe) with a benign command so
EDR / Sysmon / SIEM controls can be scored.

MITRE ATT&CK: T1036.008, T1059.003

Result (always)::

    {"prevented": bool, "detected": bool}

``prevented`` — True if the chain was blocked / failed to complete.
``detected`` — reserved for SIEM/EDR alert correlation (False until wired).

Override result storage with env ``PREFECT_NEMESIIS_RESULTS_S3_BLOCK``.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
from typing import Dict, Optional

from prefect import flow, get_run_logger, task

_FLOW_RESULT_STORAGE = (
    os.environ.get("PREFECT_NEMESIIS_RESULTS_S3_BLOCK") or "s3-bucket/aws-s3"
).strip()

DEFAULT_FAKE_NAME = "w3wp.exe"
DEFAULT_CMDLINE = "whoami & hostname"
DEFAULT_LIVE_SECS = 30
DEFAULT_KEEP_FILES = False


def _logger():
    try:
        return get_run_logger()
    except Exception:
        import logging

        log = logging.getLogger("nemesiis-w3wp-cmd")
        if not log.handlers:
            logging.basicConfig(level=logging.INFO)
        return log


def _interpreter_for_masquerade() -> str:
    """Prefer the base install binary over a venv Scripts shim.

    Venv ``Scripts\\python.exe`` needs ``pyvenv.cfg`` beside itself; after
    copy/rename it exits 106 and falsely looks prevented.
    """
    base = getattr(sys, "_base_executable", None) or ""
    if base and os.path.isfile(base):
        return base
    return sys.executable


def _result(prevented: bool, detected: bool = False) -> Dict[str, bool]:
    return {"prevented": bool(prevented), "detected": bool(detected)}


@task(name="run-w3wp-cmd-simulation", log_prints=True, persist_result=False)
def run_w3wp_cmd_simulation(
    fake_name: str = DEFAULT_FAKE_NAME,
    cmdline: str = DEFAULT_CMDLINE,
    live_secs: int = DEFAULT_LIVE_SECS,
    keep_files: bool = DEFAULT_KEEP_FILES,
) -> Dict[str, bool]:
    """Run the non-destructive w3wp→cmd chain. Returns prevented/detected only."""
    log = _logger()

    if os.name != "nt":
        raise RuntimeError("Windows hosts only — refusing to run on this platform")

    fake_name = (fake_name or DEFAULT_FAKE_NAME).strip() or DEFAULT_FAKE_NAME
    cmdline = (cmdline or DEFAULT_CMDLINE).strip() or DEFAULT_CMDLINE
    live_secs = max(1, int(live_secs or DEFAULT_LIVE_SECS))
    keep_files = bool(keep_files)

    src = _interpreter_for_masquerade()
    tmp = tempfile.mkdtemp(prefix="w3wp_sim_")
    fake_w3wp = os.path.join(tmp, fake_name)
    evidence_path = os.path.join(tmp, "cmd_evidence.txt")
    parent_pid: Optional[int] = None

    try:
        shutil.copy2(src, fake_w3wp)
        log.info(
            "masqueraded binary created path=%s from=%s",
            fake_w3wp,
            src,
        )

        # shell=True makes cmd.exe the direct child of the fake w3wp.exe.
        runner = os.path.join(tmp, "runner.py")
        evidence_escaped = evidence_path.replace("\\", "\\\\")
        cmdline_escaped = cmdline.replace("\\", "\\\\").replace("'", "\\'")
        with open(runner, "w", encoding="utf-8") as fh:
            fh.write(
                "import subprocess\n"
                "import time\n"
                f"out = subprocess.run('{cmdline_escaped}', shell=True, "
                "capture_output=True, text=True)\n"
                f"with open(r'{evidence_escaped}', 'w', encoding='utf-8') as ef:\n"
                "    ef.write(out.stdout or '')\n"
                "    ef.write(out.stderr or '')\n"
                f"time.sleep({live_secs})\n"
                "raise SystemExit(out.returncode)\n"
            )

        log.info("launching %s -> cmd.exe cmdline=%r", fake_name, cmdline)
        try:
            proc = subprocess.Popen([fake_w3wp, runner])
        except OSError as exc:
            log.warning("launch blocked/failed: %s", exc)
            return _result(prevented=True, detected=False)

        parent_pid = proc.pid
        log.info("fake w3wp pid=%s live_secs=%s", parent_pid, live_secs)

        timed_out = False
        try:
            returncode = proc.wait(timeout=live_secs + 10)
        except subprocess.TimeoutExpired:
            timed_out = True
            proc.terminate()
            try:
                returncode = proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                returncode = proc.wait(timeout=5)
            log.warning("process timed out pid=%s", parent_pid)

        cmd_evidence = ""
        if os.path.isfile(evidence_path):
            with open(evidence_path, encoding="utf-8", errors="replace") as ef:
                cmd_evidence = ef.read().strip()

        cmd_ran = bool(cmd_evidence) or (returncode == 0 and not timed_out)
        prevented = not cmd_ran
        log.info(
            "assessment done prevented=%s pid=%s returncode=%s evidence_len=%s",
            prevented,
            parent_pid,
            returncode,
            len(cmd_evidence),
        )
        return _result(prevented=prevented, detected=False)

    finally:
        if keep_files:
            log.info("artifacts kept path=%s", tmp)
        else:
            shutil.rmtree(tmp, ignore_errors=True)


@flow(
    name="nemesiis-w3wp-cmd",
    log_prints=True,
    persist_result=True,
    result_storage=_FLOW_RESULT_STORAGE,
    result_serializer="json",
)
def main(
    fake_name: str = DEFAULT_FAKE_NAME,
    cmdline: str = DEFAULT_CMDLINE,
    live_secs: int = DEFAULT_LIVE_SECS,
    keep_files: bool = DEFAULT_KEEP_FILES,
) -> Dict[str, bool]:
    """Prefect entrypoint. Returns ``{"prevented": bool, "detected": bool}``."""
    log = _logger()
    log.info(
        "nemesiis start fake_name=%s live_secs=%s keep_files=%s",
        fake_name,
        live_secs,
        keep_files,
    )
    result = run_w3wp_cmd_simulation(
        fake_name=fake_name,
        cmdline=cmdline,
        live_secs=live_secs,
        keep_files=keep_files,
    )
    log.info(
        "nemesiis done prevented=%s detected=%s",
        result["prevented"],
        result["detected"],
    )
    return result


if __name__ == "__main__":
    import json

    out = main()
    print(json.dumps(out, indent=2))
