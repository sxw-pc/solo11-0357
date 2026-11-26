from fieldapply.audit import snapshot
from fieldapply.demo import CPU, IMAGE, REPLICAS, declare, propose, setup
from tests.support import LedgerCase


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
