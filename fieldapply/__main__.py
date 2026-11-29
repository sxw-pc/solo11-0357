"""Run a command, replay the ledger, or inspect a local projection."""

import argparse
import json
import os
import sqlite3
from contextlib import closing

from .audit import audit, snapshot
from .demo import demo
from .receive import cleanup as receive_cleanup
from .receive import close as receive_close
from .receive import receive, status as receive_status
from .store import connect, dispatch, initialize
from .validation import Rejected, loads


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True)
    sub = parser.add_subparsers(dest="action", required=True)
    sub.add_parser("demo")
    sub.add_parser("audit")
    snap = sub.add_parser("snapshot")
    snap.add_argument("projection", nargs="?")
    cmd = sub.add_parser("command")
    cmd.add_argument("request_id")
    cmd.add_argument("kind")
    cmd.add_argument("--receive-dir", metavar="DIR",
                     help="stream a consume result into DIR's work slot in bounded chunks")
    args_input = cmd.add_mutually_exclusive_group(required=True)
    args_input.add_argument("--json")
    args_input.add_argument("--file", type=argparse.FileType("r", encoding="utf-8"))
    close_parser = sub.add_parser("receive-close")
    close_parser.add_argument("directory")
    close_parser.add_argument("--request", default=None)
    clean_parser = sub.add_parser("receive-clean")
    clean_parser.add_argument("directory")
    status_parser = sub.add_parser("receive-status")
    status_parser.add_argument("directory")
    args = parser.parse_args(argv)
    try:
        if args.action == "audit":
            result = audit(args.db)
            status = 0 if result["verified"] else 1
        elif args.action == "snapshot":
            result, status = snapshot(args.db, args.projection), 0
        else:
            with closing(connect(args.db)) as db:
                initialize(db)
                if args.action == "demo":
                    result, status = demo(db), 0
                elif args.action == "receive-close":
                    result, status = receive_close(db, args.directory, args.request), 0
                elif args.action == "receive-clean":
                    result, status = receive_cleanup(db, args.directory), 0
                elif args.action == "receive-status":
                    result, status = receive_status(db, args.directory), 0
                else:
                    if args.file:
                        with args.file:
                            raw = args.file.read(262_145)
                    else:
                        raw = args.json
                    payload = loads(raw)
                    if args.receive_dir is not None:
                        if args.kind != "consume":
                            raise Rejected("receive_dir_requires_consume", command=args.kind)
                        # Failure-injection hook for receive drills: really stop
                        # the process after this many bytes reached the slot file.
                        abort = os.environ.get("FIELDAPPLY_RECEIVE_ABORT_BYTES")
                        result = receive(db, args.receive_dir, args.request_id, payload,
                                         abort_after=int(abort) if abort is not None else None,
                                         abort_exit=abort is not None)
                    else:
                        result = dispatch(db, args.request_id, args.kind, payload)
                    status = int(result.get("status") == "rejected")
    except Rejected as error:
        result, status = error.result, 1
    except (OSError, sqlite3.Error, ValueError) as error:
        result, status = {"status": "error", "message": str(error)}, 1
    print(json.dumps(result, ensure_ascii=True, sort_keys=True))
    return status


if __name__ == "__main__":
    raise SystemExit(main())
