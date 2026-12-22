"""Tox testing utilities for build process."""

import contextlib
import os
import re
import shutil
import subprocess
from pathlib import Path


def strip_ansi_codes(text: str) -> str:
    """Remove ANSI escape sequences from text"""
    ansi_escape = re.compile(r"\x1B(?:[@-Z\\-_]|\[[0-?]*[ -/]*[@-~])")
    return ansi_escape.sub("", text)


def clean_text_output(text: str) -> str:
    """Clean text for display and file output"""
    cleaned = strip_ansi_codes(text)
    cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f-\x9f]", "", cleaned)
    return cleaned


def rebuild_tox_environments(
    project_dir: Path,
    rebuild: bool = False,
    envlist: list[str] | None = None,
    log_file: Path | None = None,
) -> tuple[str, str, int]:
    """Run tox tests across Python versions

    Output is printed and, when log_file is given, written to it line by line
    as tox runs, with stderr merged into stdout in the order tox wrote them.

    Args:
        project_dir: Root directory of the project
        rebuild: If True, delete .tox directory and use --recreate flag
        envlist: Optional list of tox environments (e.g., ['py314', 'py313'])
        log_file: Optional path the cleaned output is written to as it arrives

    Returns:
        Tuple of (clean_output, "", returncode)
    """
    if rebuild:
        tox_dir = project_dir / ".tox"
        if tox_dir.exists():
            print(f"[REBUILD] Deleting {tox_dir}...")
            shutil.rmtree(tox_dir)
            print("[REBUILD] .tox directory deleted\n")
        else:
            print("[REBUILD] No .tox directory to delete\n")

    tox_cmd = ["tox"]
    if rebuild:
        tox_cmd.append("--recreate")
    if envlist:
        tox_cmd.extend(["-e", ",".join(envlist)])

    lines: list[str] = []
    with contextlib.ExitStack() as stack:
        log = (
            stack.enter_context(open(log_file, "w", encoding="utf-8"))
            if log_file
            else None
        )
        proc = stack.enter_context(
            subprocess.Popen(
                tox_cmd,
                cwd=project_dir,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                encoding="utf-8",
                errors="replace",
                bufsize=1,
                # Python buffers output to a pipe; unbuffered, each line arrives as written.
                env={**os.environ, "PYTHONUNBUFFERED": "1"},
            )
        )
        assert proc.stdout is not None
        for raw in proc.stdout:
            line = clean_text_output(raw.rstrip("\r\n"))
            lines.append(line)
            print(line, flush=True)
            if log:
                log.write(line + "\n")
                log.flush()

    return "\n".join(lines), "", proc.returncode
