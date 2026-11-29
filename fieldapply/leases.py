"""Local lease directory coordinating recoverable publisher succession.

Each publication channel owns one local directory.  Succession first writes a
prepared lease under a unique name, then atomically replaces ``current.json``.
The atomic replacement is the durable selection point: once it survives, the
standby lease is the queryable fact that may commit the succession even if the
process dies before the ledger receipt is written.

During journal replay (audit) lease paths are redirected into an isolated
replay root so reconstruction never mutates a live lease directory.
"""

import hashlib
import json
import os
from contextvars import ContextVar
from pathlib import Path

from .store import replay_mode
from .validation import Rejected, encode, need

# Fault injection points used by the recovery exercises.  Each flag fires once
# and then clears, mirroring a single real disk failure or process exit.
fail_before_replace = ContextVar("fail_before_replace", default=False)
crash_after_replace = ContextVar("crash_after_replace", default=False)

# Isolated root used while replaying the journal against an empty database.
replay_root = ContextVar("replay_root", default=None)

CURRENT = "current.json"


class LeaseCrash(RuntimeError):
    """Raised to simulate a process exit after the lease was selected."""


def validate_dir(value):
    need(isinstance(value, str) and value.strip() == value and 0 < len(value) <= 4096,
         "invalid_lease_dir")
    return value


def _place(directory):
    if replay_mode.get():
        root = replay_root.get()
        need(root is not None, "missing_replay_root")
        token = hashlib.sha256(str(Path(directory).resolve()).encode()).hexdigest()[:32]
        return Path(root) / token
    return Path(directory)


def _current(directory):
    return _place(directory) / CURRENT


def _prepared(directory, request_id):
    return _place(directory) / f"prepared.{request_id}.json"


def prepared_exists(directory, request_id):
    return _prepared(directory, request_id).exists()


def initialize(directory, lease):
    """Create the channel directory and its genesis lease or reconcile it."""
    validate_dir(directory)
    target = _current(directory)
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.exists():
        current = read(directory)
        need(current == lease, "lease_dir_in_use", lease_dir=directory)
        return
    _atomic_write(target, lease)


def read(directory):
    with _current(directory).open("r", encoding="utf-8") as handle:
        return json.load(handle)


def select(directory, lease):
    """Prepare the standby lease and atomically promote it to current."""
    target = _current(directory)
    prepared = _prepared(directory, lease["request_id"])
    prepared.write_text(encode(lease) + "\n", encoding="utf-8")
    with prepared.open("r+", encoding="utf-8") as handle:
        handle.flush()
        os.fsync(handle.fileno())
    if fail_before_replace.get() and not replay_mode.get():
        fail_before_replace.set(False)
        raise OSError("injected replacement failure")
    os.replace(prepared, target)
    target_fs = os.open(target, os.O_RDONLY)
    try:
        os.fsync(target_fs)
    finally:
        os.close(target_fs)
    directory_fs = os.open(_place(directory), os.O_RDONLY)
    try:
        os.fsync(directory_fs)
    finally:
        os.close(directory_fs)
    if crash_after_replace.get() and not replay_mode.get():
        crash_after_replace.set(False)
        raise LeaseCrash("injected exit after lease selection")


def adopt(directory, lease):
    """Reconcile an already-selected lease after an interrupted succession."""
    current = read(directory)
    if current != lease:
        return None
    directory_fs = os.open(_place(directory), os.O_RDONLY)
    try:
        os.fsync(directory_fs)
    finally:
        os.close(directory_fs)
    prepared = _prepared(directory, lease["request_id"])
    if prepared.exists():
        prepared.unlink()
    return current


def _atomic_write(target, lease):
    target.write_text(encode(lease) + "\n", encoding="utf-8")
    with target.open("r+", encoding="utf-8") as handle:
        handle.flush()
        os.fsync(handle.fileno())
