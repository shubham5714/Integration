"""
NemesIIS w3wp→cmd assessment — Prefect process-worker flow.

Authorized security-control validation only. Emulates the classic IIS worker
parent/child chain (masqueraded w3wp.exe → cmd.exe) with a benign command so
EDR / Sysmon / SIEM controls can be scored as prevented or not_prevented.

MITRE ATT&CK
------------
- T1036.008  Masquerading: Match Legitimate Name or Location
- T1059.003  Command and Scripting Interpreter: Windows Command Shell

Result retrieval (same pattern as Gurucul / Vector)::

    from prefect.deployments import run_deployment
    flow_run = run_deployment(name="nemesiis-w3wp-cmd/nemesiis-w3wp-cmd", ...)
    result = flow_run.state.result()   # dict persisted via s3-bucket/aws-s3

Override result storage with env ``PREFECT_NEMESIIS_RESULTS_S3_BLOCK``.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from prefect import flow, get_run_logger, task

_FLOW_RESULT_STORAGE = (
    os.environ.get("PREFECT_NEMESIIS_RESULTS_S3_BLOCK") or "s3-bucket/aws-s3"
).strip()

ASSESSMENT_ID = "nemesiis-w3wp-cmd"
ASSESSMENT_NAME = (
    "Spawn Command Interpreter from Fake w3wp.exe "
    "(CVE-2026-142748 NemesIIS control check)"
)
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


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _base_result(**extra: Any) -> Dict[str, Any]:
    payload: Dict[str, Any] = {
        "ok": False,
        "assessment_id": ASSESSMENT_ID,
        "assessment_name": ASSESSMENT_NAME,
        "prevention_result": "error",
        "technique_ids": ["T1036.008", "T1059.003"],
        "platform": os.name,
        "hostname": os.environ.get("COMPUTERNAME") or os.environ.get("HOSTNAME"),
        "timestamp": _utc_now(),
        "messages": [],
    }
    payload.update(extra)
    return payload


@task(name="run-w3wp-cmd-simulation", log_prints=True, persist_result=False)
def run_w3wp_cmd_simulation(
    fake_name: str = DEFAULT_FAKE_NAME,
    cmdline: str = DEFAULT_CMDLINE,
    live_secs: int = DEFAULT_LIVE_SECS,
    keep_files: bool = DEFAULT_KEEP_FILES,
) -> Dict[str, Any]:
    """Run the non-destructive w3wp→cmd chain and score prevention.

    ``prevention_result``:
      - ``not_prevented`` — masqueraded parent started and child cmd completed
      - ``prevented`` — launch blocked, process killed early, or cmd failed
      - ``error`` — host/runtime failure (e.g. non-Windows)
    """
    log = _logger()
    messages: List[str] = []

    if os.name != "nt":
        msg = "Windows hosts only — refusing to run on this platform"
        log.error(msg)
        return _base_result(
            ok=False,
            prevention_result="error",
            error=msg,
            messages=[msg],
        )

    fake_name = (fake_name or DEFAULT_FAKE_NAME).strip() or DEFAULT_FAKE_NAME
    cmdline = (cmdline or DEFAULT_CMDLINE).strip() or DEFAULT_CMDLINE
    live_secs = max(1, int(live_secs or DEFAULT_LIVE_SECS))
    keep_files = bool(keep_files)

    src = sys.executable
    tmp = tempfile.mkdtemp(prefix="w3wp_sim_")
    fake_w3wp = os.path.join(tmp, fake_name)
    evidence_path = os.path.join(tmp, "cmd_evidence.txt")
    parent_pid: Optional[int] = None
    returncode: Optional[int] = None
    timed_out = False
    launch_error: Optional[str] = None
    cmd_evidence = ""

    try:
        shutil.copy2(src, fake_w3wp)
        messages.append(f"masqueraded binary created: {fake_w3wp}")
        log.info("masqueraded binary created path=%s from=%s", fake_w3wp, src)

        # shell=True makes cmd.exe the direct child of the fake w3wp.exe.
        # Evidence file lets the flow confirm the benign command ran.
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
        messages.append(f"launching {fake_name} -> cmd.exe")
        try:
            proc = subprocess.Popen([fake_w3wp, runner])
        except OSError as exc:
            launch_error = str(exc)
            messages.append(f"launch blocked/failed: {exc}")
            log.warning("launch failed: %s", exc)
            return _base_result(
                ok=True,
                prevention_result="prevented",
                chain_started=False,
                launch_error=launch_error,
                fake_path=fake_w3wp if keep_files else None,
                cmdline=cmdline,
                live_secs=live_secs,
                artifacts_kept=keep_files,
                artifacts_path=tmp if keep_files else None,
                messages=messages,
            )

        parent_pid = proc.pid
        messages.append(f"parent pid={parent_pid}")
        log.info("fake w3wp pid=%s live_secs=%s", parent_pid, live_secs)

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
            messages.append("process timed out; terminated")
            log.warning("process timed out pid=%s", parent_pid)

        if os.path.isfile(evidence_path):
            with open(evidence_path, encoding="utf-8", errors="replace") as ef:
                cmd_evidence = ef.read().strip()

        # Early death with no evidence ⇒ control likely killed the chain.
        # Completed wait with evidence ⇒ chain executed (not prevented).
        chain_started = True
        cmd_ran = bool(cmd_evidence) or (returncode == 0 and not timed_out)
        if launch_error:
            prevention = "prevented"
        elif cmd_ran:
            prevention = "not_prevented"
        else:
            prevention = "prevented"

        messages.append(f"prevention_result={prevention} returncode={returncode}")
        log.info(
            "assessment done prevention=%s pid=%s returncode=%s evidence_len=%s",
            prevention,
            parent_pid,
            returncode,
            len(cmd_evidence),
        )

        return _base_result(
            ok=True,
            prevention_result=prevention,
            chain_started=chain_started,
            parent_pid=parent_pid,
            returncode=returncode,
            timed_out=timed_out,
            cmd_evidence=cmd_evidence,
            fake_path=fake_w3wp if keep_files else None,
            cmdline=cmdline,
            live_secs=live_secs,
            artifacts_kept=keep_files,
            artifacts_path=tmp if keep_files else None,
            messages=messages,
        )

    except Exception as exc:  # noqa: BLE001
        messages.append(f"error: {exc}")
        log.exception("assessment failed")
        return _base_result(
            ok=False,
            prevention_result="error",
            error=str(exc),
            parent_pid=parent_pid,
            cmdline=cmdline,
            live_secs=live_secs,
            messages=messages,
        )
    finally:
        if keep_files:
            messages.append(f"artifacts kept: {tmp}")
            log.info("artifacts kept path=%s", tmp)
        else:
            shutil.rmtree(tmp, ignore_errors=True)
            messages.append("artifacts removed")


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
) -> Dict[str, Any]:
    """Prefect entrypoint. Returns a JSON-serializable assessment result dict.

    Deploy once against a Windows process work pool, then call via
    ``run_deployment`` and read ``flow_run.state.result()``.
    """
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
        "nemesiis done prevention_result=%s ok=%s",
        result.get("prevention_result"),
        result.get("ok"),
    )
    return result


if __name__ == "__main__":
    import json

    out = main()
    print(json.dumps(out, indent=2, default=str))
