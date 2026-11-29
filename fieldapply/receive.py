"""Controlled local receive directories for chunked, crash-safe consume delivery.

A plain ``consume`` command builds the pinned release payload in Python memory
several times (row text, parsed fields, encoded outcome, CLI print).  A receive
directory instead streams the release to a single work slot file in bounded
chunks while holding no database lock, then journals exactly the command record
a plain consume would.  The journaled payload and stored outcome are
byte-identical either way, so replay and audit are unaffected, and a call
without a directory keeps the original in-memory result.

Completion promise: a receive claim does **not** grant exclusive completion.
A delivery becomes fact when a request journals its consume, i.e. the first
request to form complete evidence wins.  A crashed request leaves its claim
open and may resume with the same request id; if another request delivered
first, the late continuation is refused, publishes nothing, and leaves the
winner's receipt untouched.  The subscription cursor and the command journal
are the only arbiters; files are evidence, never receipts on their own.

Slot discipline: a directory has one writable work slot (``incoming.part``).
At most one claim per directory is open at a time; the open claim row is the
persistent identity of the request holding the slot.  A normally closed claim
releases the slot for reuse, and cleanup recycles a closed claim's leftover
payload only after re-checking, under the ledger write lock, that no active
claim is using the slot again.
"""

import json
import os
import uuid
from pathlib import Path

from .store import dispatch, fingerprint, many, one, transaction
from .validation import Rejected, encode, fields, identifier, number

SLOT = "incoming.part"
CHUNK = 32768
SCHEMA = """
CREATE TABLE IF NOT EXISTS receive_claims (
    directory TEXT NOT NULL, request_id TEXT NOT NULL,
    channel TEXT NOT NULL, consumer TEXT NOT NULL, serial INTEGER NOT NULL,
    token TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('open','closed','completed')),
    PRIMARY KEY (directory, request_id)
);
CREATE UNIQUE INDEX IF NOT EXISTS receive_claims_open ON receive_claims(directory) WHERE state='open';
"""


class ReceiveAborted(Exception):
    """The write phase stopped early; the claim stays open for a later resume."""

    def __init__(self, written):
        super().__init__(f"receive aborted after {written} bytes")
        self.written = written


def ensure_schema(db):
    for statement in SCHEMA.split(";"):
        if statement.strip():
            db.execute(statement)


def receipt_name(serial):
    return f"receipt-{serial:08d}.json"


def receive(db, directory, request_id, payload, observer=None, abort_after=None, abort_exit=False):
    """Consume the next serial into DIRECTORY, journaling the usual consume record.

    Returns a small receipt; the complete result JSON lives at the receipt file
    and in the command_outputs row, both byte-identical to a plain consume.
    ``observer(written, total)`` runs after each chunk while no lock is held.
    ``abort_after``/``abort_exit`` inject a real write failure for drills.
    """
    directory = Path(directory).resolve()
    if not directory.is_dir():
        raise Rejected("receive_directory_missing", directory=str(directory))
    identifier(request_id, "request_id")
    try:
        fields(payload, ("channel", "consumer", "serial"))
        name = identifier(payload["channel"], "channel")
        consumer = identifier(payload["consumer"], "consumer")
        serial = number(payload["serial"], "serial", 1)
    except Rejected:
        return dispatch(db, request_id, "consume", payload)
    if one(db, "SELECT 1 FROM command_journal WHERE request_id=?", (request_id,)) is not None:
        return dispatch(db, request_id, "consume", payload)
    key = str(directory)
    claim = _claim(db, key, request_id, name, consumer, serial)
    if claim is None:
        return dispatch(db, request_id, "consume", payload)
    prefix = '{"channel":%s,"consumer":%s,"fields":' % (json.dumps(name), json.dumps(consumer))
    suffix = ',"revision":%d,"serial":%d,"status":"delivered"}' % (claim["revision"], serial)
    incoming = directory / SLOT
    total = len(prefix) + claim["size"] + len(suffix)
    _write_product(db, name, serial, incoming, prefix.encode("ascii"), suffix.encode("ascii"),
                   total, observer, abort_after, abort_exit)
    return _finalize(db, key, request_id, payload, name, consumer, serial, claim["revision"],
                     prefix, suffix, incoming, directory / receipt_name(serial), total, claim["resumed"])


def close(db, directory, request_id=None):
    """Normally close the directory's open incomplete claim, releasing the work slot."""
    key = str(Path(directory).resolve())
    with transaction(db, write=True):
        ensure_schema(db)
        claim = one(db, "SELECT * FROM receive_claims WHERE directory=? AND state='open'", (key,))
        if claim is None:
            return {"status": "no_open_claim", "directory": key}
        if request_id is not None and claim["request_id"] != request_id:
            raise Rejected("receive_claim_mismatch", directory=key, request_id=request_id)
        db.execute("UPDATE receive_claims SET state='closed' WHERE directory=? AND request_id=?",
                   (key, claim["request_id"]))
    return {"status": "closed", "directory": key, "request_id": claim["request_id"],
            "channel": claim["channel"], "consumer": claim["consumer"], "serial": claim["serial"]}


def cleanup(db, directory, hook=None):
    """Recycle leftover payloads of closed claims without touching active evidence.

    Candidacy is decided from the claim table; the actual unlink re-checks
    under the ledger write lock that the claim is still closed and no open
    claim has since reused the slot, so a stale decision cannot delete a file
    an active receive is writing, even under the same name and prefix.
    """
    directory = Path(directory).resolve()
    key = str(directory)
    incoming = directory / SLOT
    with transaction(db, write=True):
        ensure_schema(db)
    candidates = many(db, "SELECT request_id FROM receive_claims WHERE directory=? AND state='closed'"
                          " ORDER BY request_id", (key,))
    if hook is not None:
        hook(candidates)
    recycled, skipped = [], []
    for candidate in candidates:
        rid = candidate["request_id"]
        with transaction(db, write=True):
            still = one(db, "SELECT state FROM receive_claims WHERE directory=? AND request_id=?",
                        (key, rid))
            busy = one(db, "SELECT request_id FROM receive_claims WHERE directory=? AND state='open'", (key,))
            if still is None or still["state"] != "closed" or busy is not None:
                skipped.append(rid)
                continue
            try:
                os.unlink(incoming)
            except FileNotFoundError:
                pass
            db.execute("DELETE FROM receive_claims WHERE directory=? AND request_id=?", (key, rid))
            recycled.append(rid)
    return {"status": "cleaned", "directory": key, "recycled": recycled, "skipped": skipped}


def status(db, directory):
    """Report the directory's claims and on-disk slot/receipt files."""
    directory = Path(directory).resolve()
    key = str(directory)
    with transaction(db, write=True):
        ensure_schema(db)
    claims = many(db, "SELECT request_id,channel,consumer,serial,token,state FROM receive_claims"
                      " WHERE directory=? ORDER BY request_id", (key,))
    slot = directory / SLOT
    receipts = sorted(p.name for p in directory.glob("receipt-*.json")) if directory.is_dir() else []
    return {"directory": key, "claims": claims,
            "slot_file": slot.name if slot.exists() else None,
            "slot_bytes": slot.stat().st_size if slot.exists() else 0,
            "receipts": receipts}


def _claim(db, key, request_id, name, consumer, serial):
    """Register or resume this request's open claim, or retire a superseded one.

    Returns release metadata when the caller holds the slot and the delivery is
    still possible; returns None when the ordinary consume must journal the
    business outcome (rejection) instead.
    """
    with transaction(db, write=True):
        ensure_schema(db)
        record = one(db, "SELECT cursor FROM subscriptions WHERE channel=? AND consumer=?",
                     (name, consumer))
        release = one(db, "SELECT revision,length(content) AS size FROM releases"
                          " WHERE channel=? AND serial=?", (name, serial))
        current = record is not None and record["cursor"] + 1 == serial and release is not None
        claim = one(db, "SELECT * FROM receive_claims WHERE directory=? AND state='open'", (key,))
        if claim is not None and claim["request_id"] != request_id:
            raise Rejected("receive_slot_busy", directory=key, occupying=claim["request_id"])
        if not current:
            if claim is not None:
                # Our own earlier claim can never complete now; retire it and
                # let the ordinary consume journal the business rejection.
                db.execute("UPDATE receive_claims SET state='closed' WHERE directory=? AND request_id=?",
                           (key, request_id))
            return None
        if claim is None:
            db.execute(
                "INSERT INTO receive_claims VALUES (?,?,?,?,?,?,'open') "
                "ON CONFLICT(directory, request_id) DO UPDATE SET channel=excluded.channel, "
                "consumer=excluded.consumer, serial=excluded.serial, token=excluded.token, state='open'",
                (key, request_id, name, consumer, serial, uuid.uuid4().hex))
            resumed = False
        else:
            if (claim["channel"], claim["consumer"], claim["serial"]) != (name, consumer, serial):
                raise Rejected("receive_claim_mismatch", directory=key, request_id=request_id)
            resumed = True
        return {"revision": release["revision"], "size": release["size"], "resumed": resumed}


def _write_product(db, name, serial, path, prefix, suffix, total, observer, abort_after, abort_exit):
    """Stream prefix + release content + suffix to the slot file in CHUNK bytes.

    Each chunk is read with its own short autocommit select; no database lock
    is held across the write, so other connections keep transacting, and the
    full body never resides in Python memory.
    """
    written = 0

    def emit(fh, data):
        nonlocal written
        if abort_after is not None and written + len(data) > abort_after:
            fh.write(data[:abort_after - written])
            written = abort_after
            fh.flush()
            os.fsync(fh.fileno())
            if abort_exit:
                os._exit(2)
            raise ReceiveAborted(written)
        fh.write(data)
        written += len(data)
        if observer is not None:
            observer(written, total)

    size = total - len(prefix) - len(suffix)
    with open(path, "wb") as fh:
        emit(fh, prefix)
        offset = 1
        while offset <= size:
            part = one(db, "SELECT substr(content, ?, ?) AS part FROM releases"
                           " WHERE channel=? AND serial=?", (offset, CHUNK, name, serial))["part"]
            emit(fh, part.encode("ascii"))
            offset += CHUNK
        emit(fh, suffix)
        fh.flush()
        os.fsync(fh.fileno())
    return written


def _finalize(db, key, request_id, payload, name, consumer, serial, revision,
              prefix, suffix, incoming, receipt, total, resumed):
    """Journal the consume and promote the slot file, or stand down if superseded."""
    raw = encode(payload)
    with transaction(db, write=True):
        claim = one(db, "SELECT * FROM receive_claims WHERE directory=? AND state='open'", (key,))
        if claim is None or claim["request_id"] != request_id:
            raise Rejected("receive_claim_not_open", directory=key, request_id=request_id)
        record = one(db, "SELECT cursor FROM subscriptions WHERE channel=? AND consumer=?",
                     (name, consumer))
        release = one(db, "SELECT 1 AS ok FROM releases WHERE channel=? AND serial=?", (name, serial))
        stale = record is None or record["cursor"] + 1 != serial or release is None
        if stale:
            # Another request completed the delivery while we wrote: our
            # product is never published and their receipt stays untouched.
            db.execute("UPDATE receive_claims SET state='closed' WHERE directory=? AND request_id=?",
                       (key, request_id))
            try:
                os.unlink(incoming)
            except FileNotFoundError:
                pass
        else:
            tip = one(db, "SELECT * FROM command_tip WHERE singleton=1")
            seq = tip["last_seq"] + 1
            db.execute("INSERT INTO deliveries SELECT ?,?,?,content FROM releases"
                       " WHERE channel=? AND serial=?", (name, consumer, serial, name, serial))
            db.execute("UPDATE subscriptions SET cursor=? WHERE channel=? AND consumer=?",
                       (serial, name, consumer))
            digest = fingerprint(tip["digest"], seq, request_id, "consume", raw)
            db.execute("INSERT INTO command_journal VALUES (?,?,?,?,?)",
                       (seq, request_id, "consume", raw, digest))
            db.execute("INSERT INTO command_outputs SELECT ?, ? || content || ? FROM releases"
                       " WHERE channel=? AND serial=?", (seq, prefix, suffix, name, serial))
            db.execute("UPDATE command_tip SET last_seq=?, digest=? WHERE singleton=1", (seq, digest))
            db.execute("UPDATE receive_claims SET state='completed' WHERE directory=? AND request_id=?",
                       (key, request_id))
            os.replace(incoming, receipt)
    if stale:
        return dispatch(db, request_id, "consume", payload)
    return {"status": "delivered", "channel": name, "consumer": consumer, "serial": serial,
            "revision": revision, "request_id": request_id, "file": str(receipt), "bytes": total,
            "resumed": resumed}
