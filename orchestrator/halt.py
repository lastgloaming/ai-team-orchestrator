"""Unified persistent global halt state and cross-process concurrency barrier.

Standard library only. Persists halt mode atomically with cross-platform file locking
and provides a concurrency barrier so that ControlPanel, DeliveryEngine, endpoint
adapters, v1 queues, CLI, bridge, and integration dispatch all observe the same halt
state across threads, processes, deep subdirectories, and restarts.

Protocol:
- Any outbound entry point enters outbound_barrier(...) immediately before invoking
  transport/dispatch. Inside the exclusive cross-process + in-process lock, it verifies
  halt mode is RUNNING (failing closed on corruption) and atomically registers an
  in-flight token before releasing the lock.
- ControlPanel.halt() calls atomic_halt(...) under the exact same exclusive lock,
  persisting HALTED and reading the live in-flight registry before returning.
- Once halt() returns HALTED, no new outbound call can pass the barrier (eliminating
  TOCTOU races). Any call that had already entered transport before halt() finishes
  normally, is reported honestly in halt()'s in_flight_count/in_flight list, and is
  audited as IN_FLIGHT_AT_HALT without falsely claiming recall.
- Registered control domains apply to all descendant directories at any depth.
- Read-only inspection and reconciliation remain allowed while halted.
"""
from __future__ import annotations

import contextlib
import json
import os
import tempfile
import threading
import time
import uuid

from .delivery import atomic_write, canonical
from .platform_io import acquire_lock, open_lock_file, release_lock

HALT_FILENAME = ".orchestrator_halt.json"
HALT_ENV = "ORCHESTRATOR_HALT_FILE"
MODES = ("RUNNING", "HALTED")

_THREAD_LOCKS_GUARD = threading.Lock()
_THREAD_LOCKS: dict[str, threading.Lock] = {}


class HaltedError(Exception):
    """Operation blocked because global halt is active."""


class BarrierLease:
    """Handle yielded by outbound_barrier describing an active outbound call."""

    def __init__(self, token_id, paths, start_generations):
        self.token_id = token_id
        self.paths = tuple(paths)
        self.start_generations = dict(start_generations)
        self.halted_during_call = False


def _thread_lock_for(lock_path):
    key = os.path.realpath(lock_path)
    with _THREAD_LOCKS_GUARD:
        lk = _THREAD_LOCKS.get(key)
        if lk is None:
            lk = threading.Lock()
            _THREAD_LOCKS[key] = lk
        return lk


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
    """Resolve the shared halt file for a ControlPanel or component directory."""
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
    return os.path.abspath(path) + ".lock"


def _inflight_for(path):
    return os.path.abspath(path) + ".inflight.json"


def _pid_alive(pid):
    if not isinstance(pid, int) or pid <= 0:
        return False
    if pid == os.getpid():
        return True
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False


@contextlib.contextmanager
def _acquire_locks(paths, *, shared=False):
    """Acquire in-process and cross-process locks in deterministic sorted order."""
    lock_paths = sorted({_lock_for(p) for p in paths}, key=lambda p: os.path.realpath(p))
    acquired = []
    try:
        for lp in lock_paths:
            os.makedirs(os.path.dirname(lp), exist_ok=True)
            tlock = _thread_lock_for(lp)
            tlock.acquire()
            fd = None
            try:
                fd = open_lock_file(lp)
                acquire_lock(fd, shared=shared)
                acquired.append((tlock, fd))
            except Exception:
                if fd is not None:
                    try:
                        os.close(fd)
                    except OSError:
                        pass
                tlock.release()
                raise
        yield
    finally:
        for tlock, fd in reversed(acquired):
            try:
                release_lock(fd)
            finally:
                try:
                    os.close(fd)
                finally:
                    tlock.release()


def _read_state_unlocked(path):
    if not os.path.isfile(path):
        return None
    with open(path, "rb") as fh:
        state = json.loads(fh.read())
    if not isinstance(state, dict) or state.get("mode") not in MODES:
        raise ValueError("halt state corrupt")
    return state


def _read_inflight_unlocked(path):
    ip = _inflight_for(path)
    if not os.path.isfile(ip):
        return {}
    try:
        with open(ip, "rb") as fh:
            data = json.loads(fh.read())
    except (ValueError, OSError):
        return {}
    if not isinstance(data, dict):
        return {}
    live = {}
    for tok, meta in data.items():
        if isinstance(meta, dict) and _pid_alive(meta.get("pid")):
            live[tok] = meta
    return live


def _write_inflight_unlocked(path, records):
    ip = _inflight_for(path)
    atomic_write(ip, canonical(records))


def register_control_domain(root_dir, halt_file=None):
    """Explicitly register a control domain root so all descendant directories bind to it."""
    path = os.path.abspath(halt_file) if halt_file else os.path.join(os.path.abspath(root_dir), HALT_FILENAME)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with _acquire_locks([path], shared=False):
        if not os.path.isfile(path):
            initial = {"mode": "RUNNING", "reason": None, "operator": None, "generation": 0}
            atomic_write(path, canonical(initial))
    return path


def read_halt_state(path):
    """Read a persisted halt state file under a shared file lock."""
    abs_path = os.path.abspath(path)
    with _acquire_locks([abs_path], shared=True):
        return _read_state_unlocked(abs_path)


def write_halt_state(path, state):
    """Atomically persist halt state under an exclusive file lock."""
    if not isinstance(state, dict) or state.get("mode") not in MODES:
        raise ValueError("invalid halt state")
    abs_path = os.path.abspath(path)
    os.makedirs(os.path.dirname(abs_path), exist_ok=True)
    with _acquire_locks([abs_path], shared=False):
        atomic_write(abs_path, canonical(state))


def candidate_halt_paths(local_dir=None, halt_file=None):
    """Return ordered halt state file paths belonging to this control domain (arbitrary depth)."""
    paths = []
    if halt_file:
        paths.append(os.path.abspath(halt_file))
    env_path = os.environ.get(HALT_ENV)
    if env_path:
        paths.append(os.path.abspath(env_path))
    if local_dir:
        cur = os.path.abspath(local_dir)
        depth = 0
        while True:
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
            depth += 1
    seen = set()
    unique = []
    for p in paths:
        if p not in seen:
            seen.add(p)
            unique.append(p)
    return unique


def resolve_barrier_paths(local_dir=None, halt_file=None):
    """Return the active halt state paths to lock for the outbound concurrency barrier."""
    candidates = candidate_halt_paths(local_dir=local_dir, halt_file=halt_file)
    active = [p for p in candidates if os.path.isfile(p)]
    if halt_file:
        abs_hf = os.path.abspath(halt_file)
        if abs_hf not in active:
            active.insert(0, abs_hf)
    env_path = os.environ.get(HALT_ENV)
    if env_path:
        abs_ep = os.path.abspath(env_path)
        if abs_ep not in active:
            active.append(abs_ep)
    if not active and local_dir:
        active.append(domain_halt_path(local_dir))
    seen = set()
    unique = []
    for p in active:
        if p not in seen:
            seen.add(p)
            unique.append(p)
    return unique


def atomic_halt(paths, state):
    """Persist HALTED atomically under the barrier lock and return live in-flight calls."""
    if not isinstance(state, dict) or state.get("mode") != "HALTED":
        raise ValueError("atomic_halt requires HALTED state")
    abs_paths = []
    for p in paths:
        ap = os.path.abspath(p)
        if ap not in abs_paths:
            abs_paths.append(ap)
    for ap in abs_paths:
        os.makedirs(os.path.dirname(ap), exist_ok=True)
    in_flight_by_token = {}
    with _acquire_locks(abs_paths, shared=False):
        for ap in abs_paths:
            atomic_write(ap, canonical(state))
        for ap in abs_paths:
            live = _read_inflight_unlocked(ap)
            for tok, meta in live.items():
                in_flight_by_token[tok] = dict(meta, token=tok)
    in_flight = list(in_flight_by_token.values())
    return {"in_flight_count": len(in_flight), "in_flight": in_flight}


def list_in_flight(paths):
    """Return currently live in-flight outbound calls across the given halt paths."""
    abs_paths = [os.path.abspath(p) for p in paths]
    if not abs_paths:
        return []
    in_flight_by_token = {}
    with _acquire_locks(abs_paths, shared=True):
        for ap in abs_paths:
            live = _read_inflight_unlocked(ap)
            for tok, meta in live.items():
                in_flight_by_token[tok] = dict(meta, token=tok)
    return list(in_flight_by_token.values())


@contextlib.contextmanager
def outbound_barrier(*, local_dir=None, halt_file=None, action="outbound", target=None):
    """Concurrency barrier placed immediately before any simulated outbound call.

    Atomically checks halt state and registers an in-flight token under the same
    cross-process exclusive lock used by atomic_halt().
    """
    if os.environ.get("ORCHESTRATOR_V1_STOP") == "1":
        raise HaltedError("global halt active: ORCHESTRATOR_V1_STOP=1")
    paths = resolve_barrier_paths(local_dir=local_dir, halt_file=halt_file)
    token_id = uuid.uuid4().hex
    start_generations = {}
    meta = {
        "pid": os.getpid(),
        "tid": threading.get_ident(),
        "action": str(action),
        "target": str(target) if target is not None else None,
        "started_at": round(time.time(), 6),
    }

    with _acquire_locks(paths, shared=False):
        if os.environ.get("ORCHESTRATOR_V1_STOP") == "1":
            raise HaltedError("global halt active: ORCHESTRATOR_V1_STOP=1")
        for p in paths:
            if not os.path.isfile(p):
                start_generations[p] = 0
                continue
            try:
                state = _read_state_unlocked(p)
            except Exception as exc:
                raise HaltedError("halt state corrupt: failing closed") from exc
            if state is not None and state.get("mode") == "HALTED":
                raise HaltedError("global halt active")
            start_generations[p] = state.get("generation", 0) if state else 0
        for p in paths:
            live = _read_inflight_unlocked(p)
            live[token_id] = meta
            _write_inflight_unlocked(p, live)

    lease = BarrierLease(token_id=token_id, paths=paths, start_generations=start_generations)
    try:
        yield lease
    finally:
        with _acquire_locks(paths, shared=False):
            halted_now = os.environ.get("ORCHESTRATOR_V1_STOP") == "1"
            for p in paths:
                live = _read_inflight_unlocked(p)
                if token_id in live:
                    del live[token_id]
                    _write_inflight_unlocked(p, live)
                if os.path.isfile(p):
                    try:
                        st = _read_state_unlocked(p)
                        if st is not None and (
                            st.get("mode") == "HALTED"
                            or st.get("generation", 0) > start_generations.get(p, 0)
                        ):
                            halted_now = True
                    except Exception:
                        halted_now = True
            lease.halted_during_call = halted_now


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
