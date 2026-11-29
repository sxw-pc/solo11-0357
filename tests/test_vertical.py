import contextlib
import io
import json
import os
import shutil
import subprocess
import sys
import threading
import tracemalloc
from contextlib import closing
from pathlib import Path

from fieldapply import receive
from fieldapply.__main__ import main
from fieldapply.audit import audit, snapshot
from fieldapply.demo import CPU, IMAGE, REPLICAS, declare, propose, setup
from fieldapply.store import connect, initialize
from fieldapply.validation import Rejected
from tests.support import LedgerCase

REPO = Path(__file__).resolve().parents[1]
CONSUME = {"channel": "stable", "consumer": "runner", "serial": 1}


def by_path(result):
    return {tuple(row["path"]): (row["value"], row["managers"]) for row in result["fields"]}


class FieldOutcomes(LedgerCase):
    def setUp(self):
        super().setUp()
        self.setup_object()

    def channel(self, call):
        call("channel-open", channel="stable", object_id="checkout", gate_manager="release", gate_path=IMAGE)
        call("subscribe", channel="stable", consumer="runner")

    def release(self, call, revision):
        return call("publish", channel="stable", publisher="release", revision=revision)

    def deliver(self, call, serial):
        return call("consume", channel="stable", consumer="runner", serial=serial)

    def test_atomic_conflict_then_scoped_transfer_is_observed(self):
        call = self.call
        declare(call, "one", "app", 0, {"spec": {"containers": [{"name": "checkout", "image": "blue", "cpu": 200}]}})
        self.channel(call)
        candidate = {"units": [{"id": "checkout", "artifact": "green", "millicores": 400}]}
        failed = declare(call, "two", "release", 1, candidate, "operator")
        self.assertCode(failed, "ownership_conflict")
        self.assertEqual({tuple(row["path"]) for row in failed["conflicts"]}, {tuple(IMAGE), tuple(CPU)})
        self.assertCode(self.release(call, 1), "exclusive_gate_required")
        self.assertCode(self.deliver(call, 1), "release_unavailable")
        propose(call, "image", 1)
        call("transfer-approve", plan="image", donor="app", path=IMAGE)
        self.assertCode(declare(call, "three", "release", 1, candidate, "operator", transfer="image"), "ownership_conflict")
        result = declare(call, "four", "release", 1, {"units": [{"id": "checkout", "artifact": "green"}]},
                         "operator", transfer="image")
        self.assertEqual(result["revision"], 2)
        self.assertEqual(self.release(call, 2)["status"], "published")
        self.assertEqual(by_path(self.deliver(call, 1)), {tuple(IMAGE): ("green", ["release"]), tuple(CPU): (200, ["app"])})
        self.assertEqual(len(snapshot(self.path, "field_claims")["field_claims"]), 2)

    def test_keyed_omission_prunes_only_unclaimed_leaves_and_old_receipt_stays_pinned(self):
        call = self.call
        self.channel(call)
        declare(call, "one", "release", 0, {"spec": {"replicas": 2, "containers": [
            {"name": "checkout", "image": "blue"}, {"name": "sidecar", "image": "metrics", "cpu": 100}]}})
        declare(call, "two", "app", 1, {"count": 2, "units": [{"id": "sidecar", "artifact": "metrics"}]}, "operator")
        self.release(call, 2)
        candidate = {"spec": {"containers": [{"name": "checkout", "image": "blue"}]}}
        self.assertCode(declare(call, "stale", "release", 1, candidate), "stale_revision")
        merged = declare(call, "three", "release", 2, candidate)
        self.assertEqual(merged["revision"], 3)
        self.release(call, 3)
        self.assertCode(self.deliver(call, 2), "delivery_out_of_order")
        old = by_path(self.deliver(call, 1))
        new = by_path(self.deliver(call, 2))
        self.assertEqual(old[("list", "containers", "sidecar", "cpu")], (100, ["release"]))
        self.assertNotIn(("list", "containers", "sidecar", "cpu"), new)
        self.assertEqual(new[("list", "containers", "sidecar", "image")], ("metrics", ["app"]))
        self.assertEqual(new[tuple(REPLICAS)], (2, ["app"]))

    def test_same_structured_intent_under_separately_authorized_handoffs(self):
        outcomes = {}
        payload = {"units": [{"id": "checkout", "artifact": "blue"}]}
        for mode in ("shared", "exclusive"):
            _, path, call = self.open_ledger()
            setup(call)
            self.channel(call)
            declare(call, "one", "app", 0, {"spec": {"containers": [{"name": "checkout", "image": "blue"}]}})
            propose(call, "handoff", 1, mode=mode)
            self.assertCode(declare(call, "blocked", "release", 1, payload, "operator", transfer="handoff"), "approvals_missing")
            call("transfer-approve", plan="handoff", donor="app", path=IMAGE)
            merged = declare(call, "same", "release", 1, payload, "operator", transfer="handoff")
            outcomes[mode] = by_path(merged)[tuple(IMAGE)]
            self.assertEqual(merged["revision"], 2)
            published = self.release(call, 2)
            if mode == "shared":
                self.assertCode(published, "exclusive_gate_required")
                self.assertCode(self.deliver(call, 1), "release_unavailable")
                declare(call, "withdraw", "app", 2, {})
                self.assertEqual(self.release(call, 3)["status"], "published")
            else:
                self.assertEqual(published["status"], "published")
                self.assertEqual(snapshot(path, "objects")["objects"][0]["revision"], 2)
            self.assertEqual(by_path(self.deliver(call, 1))[tuple(IMAGE)], ("blue", ["release"]))
        self.assertEqual(outcomes, {"shared": ("blue", ["app", "release"]), "exclusive": ("blue", ["release"])})

    def test_stale_plan_requires_reauthorization_after_new_co_owner(self):
        call = self.call
        self.channel(call)
        doc = {"spec": {"containers": [{"name": "checkout", "image": "blue"}]}}
        declare(call, "one", "app", 0, doc)
        propose(call, "old", 1)
        call("transfer-approve", plan="old", donor="app", path=IMAGE)
        declare(call, "two", "ops", 1, doc)
        self.assertCode(declare(call, "old-try", "release", 2, doc, transfer="old"), "stale_plan")
        self.assertCode(propose(call, "partial", 2), "invalid_donor_scope")
        propose(call, "new", 2, donors=("ops", "app"))
        call("transfer-approve", plan="new", donor="ops", path=IMAGE)
        call("transfer-approve", plan="new", donor="app", path=IMAGE)
        call("transfer-revoke", plan="new", donor="ops", path=IMAGE)
        self.assertCode(declare(call, "revoked", "release", 2, doc, transfer="new"), "approvals_missing")
        call("transfer-approve", plan="new", donor="ops", path=IMAGE)
        self.assertEqual(declare(call, "accepted", "release", 2, doc, transfer="new")["status"], "applied")
        self.assertCode(self.release(call, 2), "publication_stale")
        self.release(call, 3)
        self.assertEqual(by_path(self.deliver(call, 1))[tuple(IMAGE)], ("blue", ["release"]))


def sidecar_argv(n, site):
    return [f"{n:02d}:{site:02d}:{k:02d}:" + "x" * 210 for k in range(32)]


def build_release_sample(call):
    """One checkout, eight operator applies, one published release (~695 KB result)."""
    setup(call)
    declare(call, "release-blue", "release", 0, {"units": [{"id": "checkout", "artifact": "blue"}]}, "operator")
    call("channel-open", channel="stable", object_id="checkout", gate_manager="release", gate_path=IMAGE)
    call("subscribe", channel="stable", consumer="runner")
    for n in range(8):
        document = {"units": [{"id": f"sidecar-{n:02d}-{site:02d}", "argv": sidecar_argv(n, site)}
                              for site in range(12)]}
        result = declare(call, f"apply-{n:02d}", f"operator-{n:02d}", n + 1, document, "operator")
        if result["status"] != "applied":
            raise AssertionError(result)
    result = call("publish", channel="stable", revision=9, publisher="release")
    if result["status"] != "published":
        raise AssertionError(result)


def run_cli(db_path, *args, env_extra=None):
    env = dict(os.environ)
    if env_extra:
        env.update(env_extra)
    return subprocess.run([sys.executable, "-B", "-m", "fieldapply", "--db", str(db_path), *args],
                          capture_output=True, text=True, cwd=REPO, env=env, timeout=120)


class ReceiveDirectory(LedgerCase):
    def sample(self):
        db, path, call = self.open_ledger()
        build_release_sample(call)
        return db, path

    def measure_cli(self, argv):
        """Peak Python memory of one real CLI command in this process."""
        printed = io.StringIO()
        tracemalloc.start()
        try:
            with contextlib.redirect_stdout(printed):
                status = main(argv)
            peak = tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()
        return status, printed.getvalue(), peak

    def outcome(self, path, request_id):
        journal = snapshot(path, "command_journal")["command_journal"]
        outputs = {row["seq"]: row["outcome"] for row in
                   snapshot(path, "command_outputs")["command_outputs"]}
        for row in journal:
            if row["request_id"] == request_id:
                return outputs[row["seq"]]
        raise AssertionError(f"{request_id} not journaled")

    def consume_outcomes(self, path):
        journal = snapshot(path, "command_journal")["command_journal"]
        return [(row["request_id"], json.loads(self.outcome(path, row["request_id"])))
                for row in journal if row["kind"] == "consume"]

    def test_chunked_receive_matches_normal_delivery_with_bounded_memory(self):
        _, base_path = self.sample()
        _, cli_path = self.sample()
        _, opt_path = self.sample()
        payload = json.dumps(CONSUME)

        # Baseline: the original CLI command, measured in this process.
        status, out, normal_peak = self.measure_cli(
            ["--db", str(base_path), "command", "req-normal", "consume", "--json", payload])
        self.assertEqual(status, 0)
        normal = json.loads(out)
        self.assertEqual(normal["status"], "delivered")

        # The original CLI single-claim output is ~695 KB.
        proc = run_cli(cli_path, "command", "req-cli", "consume", "--json", payload)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        cli_bytes = len(proc.stdout.encode("utf-8"))
        self.assertEqual(proc.stdout, out)
        self.assertGreater(cli_bytes, 600_000)

        # Optimized: the same command with a receive directory.
        inbox = opt_path.parent / "inbox"
        inbox.mkdir()
        status, out, opt_peak = self.measure_cli(
            ["--db", str(opt_path), "command", "req-receive", "consume", "--json", payload,
             "--receive-dir", str(inbox)])
        self.assertEqual(status, 0)
        receipt = json.loads(out)
        self.assertEqual(receipt["status"], "delivered")
        self.assertLessEqual(opt_peak, 512 * 1024)
        self.assertGreater(normal_peak, 512 * 1024)

        # The product is parsed only after the measurement ends.
        product = Path(receipt["file"]).read_bytes()
        self.assertEqual(len(product), receipt["bytes"])
        self.assertEqual(json.loads(product), normal)
        base_outcome = self.outcome(base_path, "req-normal")
        opt_outcome = self.outcome(opt_path, "req-receive")
        self.assertEqual(product.decode("utf-8"), opt_outcome)
        self.assertEqual(base_outcome, opt_outcome)
        for projection in ("deliveries", "subscriptions"):
            self.assertEqual(snapshot(base_path, projection), snapshot(opt_path, projection))
        self.assertTrue(audit(base_path)["verified"])
        self.assertTrue(audit(opt_path)["verified"])
        print(f"\nmetrics: cli_output={cli_bytes}B product={len(product)}B "
              f"peak_normal={normal_peak}B peak_receive={opt_peak}B (limit=524288B)")

    def test_suspended_write_allows_independent_registration_to_commit(self):
        db, path = self.sample()
        inbox = path.parent / "inbox"
        inbox.mkdir()
        suspended = threading.Event()
        resume = threading.Event()
        done = {}

        def observer(written, total):
            if written >= 32768 and not suspended.is_set():
                suspended.set()
                if not resume.wait(60):
                    raise RuntimeError("resume signal never arrived")

        def worker():
            try:
                with closing(connect(path)) as other:
                    initialize(other)
                    done["receipt"] = receive.receive(other, inbox, "req-suspended", dict(CONSUME),
                                                      observer=observer)
            except BaseException as error:  # reported to the test body
                done["error"] = error

        thread = threading.Thread(target=worker)
        thread.start()
        try:
            self.assertTrue(suspended.wait(60), "write never reached the suspension point")
            # While the chunk write is really suspended, another connection
            # commits an ordinary object-register against the same ledger.
            proc = run_cli(path, "command", "req-independent", "object-register",
                           "--json", json.dumps({"object_id": "checkout-shadow", "contract": "workload"}))
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertEqual(json.loads(proc.stdout),
                             {"object_id": "checkout-shadow", "revision": 0, "status": "registered"})
        finally:
            resume.set()
        thread.join(60)
        self.assertFalse(thread.is_alive())
        if "error" in done:
            raise done["error"]
        self.assertEqual(done["receipt"]["status"], "delivered")
        journal = snapshot(path, "command_journal")["command_journal"]
        order = [row["request_id"] for row in journal]
        self.assertLess(order.index("req-independent"), order.index("req-suspended"))
        objects = snapshot(path, "objects")["objects"]
        self.assertEqual({row["object_id"] for row in objects}, {"checkout", "checkout-shadow"})
        self.assertTrue(audit(path)["verified"])
        print(f"\nsuspension: object-register committed at seq={order.index('req-independent') + 1} "
              f"while receive write suspended; receive journaled at seq={order.index('req-suspended') + 1}")

    def test_crashed_receive_yields_to_plain_consume_and_late_continuation_is_refused(self):
        db, path = self.sample()
        inbox = path.parent / "inbox"
        bypass = path.parent / "bypass"
        inbox.mkdir()
        bypass.mkdir()
        payload = json.dumps(CONSUME)

        # The original process really lands 32,768 bytes and then exits.
        proc = run_cli(path, "command", "req-first", "consume", "--json", payload,
                       "--receive-dir", str(inbox),
                       env_extra={"FIELDAPPLY_RECEIVE_ABORT_BYTES": "32768"})
        self.assertEqual(proc.returncode, 2, proc.stderr)
        slot = inbox / receive.SLOT
        self.assertEqual(slot.stat().st_size, 32768)
        observed = json.loads(run_cli(path, "receive-status", str(inbox)).stdout)
        self.assertEqual([(row["request_id"], row["state"]) for row in observed["claims"]],
                         [("req-first", "open")])

        # The duty officer moves the prefix aside as evidence only.
        preserved = bypass / "prefix-32768.bin"
        shutil.move(str(slot), preserved)
        self.assertEqual(preserved.stat().st_size, 32768)

        # A different request id takes the same serial through plain consume.
        proc = run_cli(path, "command", "req-second", "consume", "--json", payload)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(json.loads(proc.stdout)["status"], "delivered")

        # The first request's late continuation is refused and publishes nothing.
        proc = run_cli(path, "command", "req-first", "consume", "--json", payload,
                       "--receive-dir", str(inbox))
        self.assertEqual(proc.returncode, 1)
        late = json.loads(proc.stdout)
        self.assertEqual((late["status"], late["code"]), ("rejected", "delivery_out_of_order"))

        # The ledger decides: exactly one real claim, by req-second.
        consumes = dict(self.consume_outcomes(path))
        self.assertEqual(consumes["req-second"]["status"], "delivered")
        self.assertEqual(consumes["req-first"]["code"], "delivery_out_of_order")
        delivered = [rid for rid, outcome in consumes.items() if outcome["status"] == "delivered"]
        self.assertEqual(delivered, ["req-second"])
        self.assertEqual(len(snapshot(path, "deliveries")["deliveries"]), 1)
        self.assertEqual(snapshot(path, "subscriptions")["subscriptions"][0]["cursor"], 1)

        # The preserved prefix matches the ledger receipt but proves nothing by
        # itself; no product file is left in the receive directory.
        canonical = self.outcome(path, "req-second").encode("utf-8")
        self.assertEqual(preserved.read_bytes(), canonical[:32768])
        self.assertEqual(list(inbox.glob("receipt-*.json")), [])
        self.assertFalse(slot.exists())
        observed = json.loads(run_cli(path, "receive-status", str(inbox)).stdout)
        self.assertEqual([(row["request_id"], row["state"]) for row in observed["claims"]],
                         [("req-first", "closed")])
        self.assertTrue(audit(path)["verified"])
        print(f"\ncrash drill: real_claim=req-second receipt=ledger outcome ({len(canonical)}B); "
              f"req-first prefix preserved at bypass, no directory product")

    def test_crashed_receive_resumes_with_persistent_identity_when_unopposed(self):
        db, path = self.sample()
        inbox = path.parent / "inbox"
        bypass = path.parent / "bypass"
        inbox.mkdir()
        bypass.mkdir()
        payload = json.dumps(CONSUME)
        proc = run_cli(path, "command", "req-first", "consume", "--json", payload,
                       "--receive-dir", str(inbox),
                       env_extra={"FIELDAPPLY_RECEIVE_ABORT_BYTES": "32768"})
        self.assertEqual(proc.returncode, 2, proc.stderr)
        preserved = bypass / "prefix-32768.bin"
        shutil.move(str(inbox / receive.SLOT), preserved)

        proc = run_cli(path, "command", "req-first", "consume", "--json", payload,
                       "--receive-dir", str(inbox))
        self.assertEqual(proc.returncode, 0, proc.stderr)
        receipt = json.loads(proc.stdout)
        self.assertEqual(receipt["status"], "delivered")
        self.assertTrue(receipt["resumed"])
        product = Path(receipt["file"]).read_bytes()
        self.assertEqual(preserved.read_bytes(), product[:32768])
        self.assertEqual(product.decode("utf-8"), self.outcome(path, "req-first"))
        self.assertEqual(len(snapshot(path, "deliveries")["deliveries"]), 1)
        self.assertEqual(snapshot(path, "subscriptions")["subscriptions"][0]["cursor"], 1)
        self.assertTrue(audit(path)["verified"])
        print(f"\nrecovery drill: real_claim=req-first receipt={receipt['file']} ({len(product)}B)")

    def test_closed_claim_releases_the_slot_for_another_receive(self):
        db, path = self.sample()
        inbox = path.parent / "inbox"
        inbox.mkdir()
        with self.assertRaises(receive.ReceiveAborted):
            receive.receive(db, inbox, "req-stalled", dict(CONSUME), abort_after=32768)
        # While the claim is open, a different request is refused, un-journaled.
        with self.assertRaises(Rejected) as error:
            receive.receive(db, inbox, "req-other", dict(CONSUME))
        self.assertEqual(error.exception.result["code"], "receive_slot_busy")
        journaled = [row["request_id"] for row in snapshot(path, "command_journal")["command_journal"]]
        self.assertNotIn("req-other", journaled)
        # A normal close releases the slot; another actual receive reuses it.
        closed = receive.close(db, inbox)
        self.assertEqual((closed["status"], closed["request_id"]), ("closed", "req-stalled"))
        receipt = receive.receive(db, inbox, "req-other", dict(CONSUME))
        self.assertEqual(receipt["status"], "delivered")
        self.assertEqual(len(snapshot(path, "deliveries")["deliveries"]), 1)
        self.assertEqual(json.loads(self.outcome(path, "req-other"))["status"], "delivered")
        self.assertTrue(audit(path)["verified"])

    def test_cleanup_spares_active_evidence_and_recycles_closed_payloads(self):
        db, path = self.sample()
        inbox = path.parent / "inbox"
        inbox.mkdir()
        with self.assertRaises(receive.ReceiveAborted):
            receive.receive(db, inbox, "req-old", dict(CONSUME), abort_after=32768)
        receive.close(db, inbox)
        prefix = (inbox / receive.SLOT).read_bytes()
        self.assertEqual(len(prefix), 32768)

        def pause(candidates):
            self.assertEqual([row["request_id"] for row in candidates], ["req-old"])
            # Meanwhile a normal process claims the freed slot, writes the same
            # prefix, and persistently registers its own in-progress receive.
            proc = run_cli(path, "command", "req-active", "consume", "--json", json.dumps(CONSUME),
                           "--receive-dir", str(inbox),
                           env_extra={"FIELDAPPLY_RECEIVE_ABORT_BYTES": "32768"})
            self.assertEqual(proc.returncode, 2, proc.stderr)

        result = receive.cleanup(db, inbox, hook=pause)
        self.assertEqual(result["recycled"], [])
        self.assertEqual(result["skipped"], ["req-old"])
        # The stale cleanup decision must not delete the active application's evidence.
        self.assertEqual((inbox / receive.SLOT).read_bytes(), prefix)
        observed = json.loads(run_cli(path, "receive-status", str(inbox)).stdout)
        claims = {row["request_id"]: row["state"] for row in observed["claims"]}
        self.assertEqual(claims, {"req-active": "open", "req-old": "closed"})
        # The active receive completes and registers its exact delivery.
        proc = run_cli(path, "command", "req-active", "consume", "--json", json.dumps(CONSUME),
                       "--receive-dir", str(inbox))
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(json.loads(proc.stdout)["status"], "delivered")
        self.assertEqual(json.loads(self.outcome(path, "req-active"))["status"], "delivered")
        result = receive.cleanup(db, inbox)
        self.assertEqual(result["recycled"], ["req-old"])
        self.assertTrue(audit(path)["verified"])

        # Second drill, no new registration: cleanup really recycles the closed payload.
        db2, path2 = self.sample()
        inbox2 = path2.parent / "inbox"
        inbox2.mkdir()
        with self.assertRaises(receive.ReceiveAborted):
            receive.receive(db2, inbox2, "req-stale", dict(CONSUME), abort_after=32768)
        receive.close(db2, inbox2)
        self.assertTrue((inbox2 / receive.SLOT).exists())
        result = receive.cleanup(db2, inbox2)
        self.assertEqual(result["recycled"], ["req-stale"])
        self.assertFalse((inbox2 / receive.SLOT).exists())
        observed = json.loads(run_cli(path2, "receive-status", str(inbox2)).stdout)
        self.assertEqual(observed["claims"], [])
        print("\ncleanup drills: active evidence spared under the same slot name; "
              "closed payload really recycled when no claim is active")
