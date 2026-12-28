"""Unified persistent global halt state shared across entry points.

Standard library only. Persists halt mode atomically with file locking so that
ControlPanel, DeliveryEngine, endpoint adapters, v1 queues, CLI, bridge, and
integration dispatch all observe the same halt state across processes and restarts.
Read-only inspection and reconciliation remain allowed while halted.
"""
from __future__ import annotations

import fcntl
import json
import os
import tempfile

from .delivery import atomic_write, canonical

HALT_FILENAME = ".orchestrator_halt.json"
HALT_ENV = "ORCHESTRATOR_HALT_FILE"
MODES = ("RUNNING", "HALTED")


class HaltedError(Exception):
    """Operation blocked because global halt is active."""


def _is_shared_temp_root(path):
    real = os.path.realpath(path)
    if real == os.path.dirname(real):
        return True
    try:
        if real == os.path.realpath(tempfile.gettempdir()):
            return True
    except OSError:
        pass
    return False


def domain_halt_path(panel_dir, halt_file=None):
    """Resolve the shared halt file for a ControlPanel directory."""
    if halt_file:
        return os.path.abspath(halt_file)
    env_path = os.environ.get(HALT_ENV)
    if env_path:
        return os.path.abspath(env_path)
    panel_abs = os.path.abspath(panel_dir)
    parent = os.path.dirname(panel_abs)
    if not _is_shared_temp_root(parent):
        return os.path.join(parent, HALT_FILENAME)
    return os.path.join(panel_abs, HALT_FILENAME)


def _lock_for(path):
    return path + ".lock"


def read_halt_state(path):
    """Read a persisted halt state file under a shared file lock."""
    lock_path = _lock_for(path)
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_SH)
        if not os.path.isfile(path):
            return None
        with open(path, "rb") as fh:
            state = json.loads(fh.read())
        if not isinstance(state, dict) or state.get("mode") not in MODES:
            raise ValueError("halt state corrupt")
        return state
    finally:
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


def write_halt_state(path, state):
    """Atomically persist halt state under an exclusive file lock."""
    if not isinstance(state, dict) or state.get("mode") not in MODES:
        raise ValueError("invalid halt state")
    abs_path = os.path.abspath(path)
    os.makedirs(os.path.dirname(abs_path), exist_ok=True)
    lock_path = _lock_for(abs_path)
    fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        atomic_write(abs_path, canonical(state))
    finally:
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


def candidate_halt_paths(local_dir=None, halt_file=None):
    """Return ordered halt state file paths belonging to this control domain."""
    paths = []
    if halt_file:
        paths.append(os.path.abspath(halt_file))
    env_path = os.environ.get(HALT_ENV)
    if env_path:
        paths.append(os.path.abspath(env_path))
    if local_dir:
        cur = os.path.abspath(local_dir)
        for depth in range(3):
            if _is_shared_temp_root(cur):
                break
            paths.append(os.path.join(cur, HALT_FILENAME))
            if depth == 0:
                paths.append(os.path.join(cur, "panel.json"))
            elif depth == 1:
                paths.append(os.path.join(cur, "panel", "panel.json"))
            parent = os.path.dirname(cur)
            if parent == cur:
                break
            cur = parent
    seen = set()
    unique = []
    for p in paths:
        if p not in seen:
            seen.add(p)
            unique.append(p)
    return unique


def is_halted(local_dir=None, halt_file=None):
    """Return True if global halt is active in this control domain. Fail closed on corruption."""
    if os.environ.get("ORCHESTRATOR_V1_STOP") == "1":
        return True
    for path in candidate_halt_paths(local_dir=local_dir, halt_file=halt_file):
        if not os.path.isfile(path):
            continue
        try:
            state = read_halt_state(path)
        except Exception:
            return True
        if state is not None and state.get("mode") == "HALTED":
            return True
    return False
