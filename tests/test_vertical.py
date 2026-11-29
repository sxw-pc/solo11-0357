import itertools

from fieldapply import leases
from fieldapply.audit import audit, snapshot
from fieldapply.demo import CPU, IMAGE, REPLICAS, declare, propose, setup
from fieldapply.store import dispatch
from tests.support import LedgerCase


def by_path(result):
    return {tuple(row["path"]): (row["value"], row["managers"]) for row in result["fields"]}


class FieldOutcomes(LedgerCase):
    def setUp(self):
        super().setUp()
        self.setup_object()

    def channel(self, call):
        call("channel-open", channel="stable", object_id="checkout", gate_manager="release",
             gate_path=IMAGE, lease_dir=self.lease_dir())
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


class PublisherSuccession(LedgerCase):
    """Recoverable publisher succession coordinated by a local lease directory."""

    channel = "stable"
    takeover_request = "req-takeover"

    def setUp(self):
        super().setUp()
        self.setup_object()
        self._uniq = itertools.count(1)

    def start(self):
        """Revision 2: image blue exclusively owned by primary, cpu 200 by ops."""
        call = self.call
        declare(call, "primary-1", "primary", 0,
                {"spec": {"containers": [{"name": "checkout", "image": "blue"}]}})
        declare(call, "ops-1", "ops", 1,
                {"spec": {"containers": [{"name": "checkout", "cpu": 200}]}})
        call("channel-open", channel=self.channel, object_id="checkout", gate_manager="primary",
             gate_path=IMAGE, lease_dir=self.lease_dir())
        call("subscribe", channel=self.channel, consumer="runner")
        first = call("publish", channel=self.channel, publisher="primary", revision=2)
        self.assertEqual((first["status"], first["serial"]), ("published", 1))
        self.assertEqual(by_path(call("consume", channel=self.channel, consumer="runner", serial=1))[
            tuple(IMAGE)], ("blue", ["primary"]))
        call("transfer-prepare", plan="take", object_id="checkout", recipient="standby",
             mode="exclusive", base=2, scope=[{"path": IMAGE, "donors": ["primary"]}])
        call("transfer-approve", plan="take", donor="primary", path=IMAGE)

    def lease(self):
        return leases.read(self.lease_dir())

    def plan_state(self, plan="take"):
        rows = snapshot(self.path, "transfer_plans")["transfer_plans"]
        return next(row["state"] for row in rows if row["plan"] == plan)

    def channel_row(self):
        return snapshot(self.path, "publication_channels")["publication_channels"][0]

    def successions(self):
        return snapshot(self.path, "publisher_successions")["publisher_successions"]

    def takeover(self, request_id=None):
        return self.named(request_id or self.takeover_request, "publisher-takeover",
                          channel=self.channel, plan="take")

    def publish(self, publisher, revision, request_id=None):
        unique = request_id or f"req-publish-{next(self._uniq)}"
        return self.named(unique, "publish", channel=self.channel,
                          publisher=publisher, revision=revision)

    def deliver(self, serial, request_id=None):
        unique = request_id or f"req-deliver-{next(self._uniq)}"
        return self.named(unique, "consume", channel=self.channel,
                          consumer="runner", serial=serial)

    def assertAuditVerified(self):
        report = audit(self.path)
        self.assertTrue(report["verified"], report)

    def test_failed_replacement_blocks_standby_and_retry_completes_the_succession(self):
        self.start()
        call = self.call
        leases.fail_before_replace.set(True)
        with self.assertRaises(OSError):
            self.takeover()
        # No receipt reached the duty officer: nothing was committed.
        self.assertEqual(self.plan_state(), "prepared")
        self.assertEqual(self.channel_row()["gate_manager"], "primary")
        self.assertEqual(self.lease()["publisher"], "primary")
        self.assertEqual(self.successions(), [])
        # Original publish with standby and the current revision is rejected on
        # publisher identity; a future revision is fenced before identity.
        self.assertCode(self.publish("standby", 2), "wrong_publisher")
        self.assertCode(self.publish("standby", 99), "publication_stale")
        # Primary remains qualified but the sealed revision cannot be republished.
        self.assertCode(self.publish("primary", 2), "revision_already_published")
        # Resending the identical request adopts the prepared lease and finishes.
        done = self.takeover()
        self.assertEqual(done["status"], "publisher_takeover")
        self.assertEqual(done["publisher"], "standby")
        self.assertEqual(done["prior_manager"], "primary")
        self.assertEqual(done["revision"], 3)
        self.assertEqual(self.plan_state(), "consumed")
        self.assertEqual(self.lease()["request_id"], self.takeover_request)
        # The recorded commitment is the queryable fact behind the new release.
        committed = self.successions()
        self.assertEqual(len(committed), 1)
        self.assertEqual(committed[0]["request_id"], self.takeover_request)
        self.assertEqual((committed[0]["prior_manager"], committed[0]["next_manager"]),
                         ("primary", "standby"))
        release = self.publish("standby", 3)
        self.assertEqual((release["status"], release["serial"]), ("published", 2))
        leaves = by_path(release)
        self.assertEqual(leaves[tuple(IMAGE)], ("blue", ["standby"]))
        self.assertEqual(leaves[tuple(CPU)], (200, ["ops"]))
        self.assertEqual(by_path(self.deliver(2))[tuple(IMAGE)], ("blue", ["standby"]))
        # Two duty officers can never hold the right to publish at once: the
        # old publisher fails the identity guard, standby cannot republish.
        self.assertCode(self.publish("primary", 3), "wrong_publisher")
        self.assertCode(self.publish("standby", 3), "revision_already_published")
        claims = {row["path"]: row["manager"]
                  for row in snapshot(self.path, "field_claims")["field_claims"]}
        self.assertNotIn("primary", claims.values())
        self.assertAuditVerified()

    def test_crash_after_lease_selection_recovers_around_an_independent_write(self):
        self.start()
        leases.crash_after_replace.set(True)
        with self.assertRaises(leases.LeaseCrash):
            self.takeover()
        # The lease really selected standby, but no journal receipt exists yet.
        self.assertEqual((self.lease()["publisher"], self.lease()["request_id"]),
                         ("standby", self.takeover_request))
        self.assertEqual(self.successions(), [])
        # Another process performs an unrelated write while no answer exists.
        cpu_write = self.named("req-cpu250", "apply", attempt="cpu-250", object_id="checkout",
                               manager="ops", base=2, view="native",
                               document={"spec": {"containers": [{"name": "checkout", "cpu": 250}]}})
        self.assertEqual((cpu_write["status"], cpu_write["revision"]), ("applied", 3))
        # Retrying the stale full declaration at the old base loses the new value.
        old_full = {"spec": {"containers": [
            {"name": "checkout", "cpu": 200, "image": "blue"}]}}
        self.assertCode(self.named("req-old-full", "apply", attempt="old-full", object_id="checkout",
                                   manager="ops", base=2, view="native", document=old_full),
                        "stale_revision")
        # Resend the original succession: it finds the selected lease and commits.
        recovered = self.takeover()
        self.assertEqual((recovered["status"], recovered["revision"], recovered["publisher"]),
                         ("publisher_takeover", 4, "standby"))
        self.assertEqual(self.plan_state(), "consumed")
        release = self.publish("standby", 4)
        leaves = by_path(release)
        self.assertEqual(leaves[tuple(CPU)], (250, ["ops"]))
        self.assertEqual(leaves[tuple(IMAGE)], ("blue", ["standby"]))
        self.assertEqual(by_path(self.deliver(2))[tuple(CPU)], (250, ["ops"]))
        # The already consumed serial 1 stays pinned to its original sealed
        # content even though the cursor now refuses to read it out of order.
        self.assertCode(self.deliver(1, request_id="req-deliver1-replay"), "delivery_out_of_order")
        first = snapshot(self.path, "releases")["releases"][0]
        self.assertEqual(first["serial"], 1)
        self.assertIn('"blue"', first["content"])
        self.assertIn('"primary"', first["content"])
        # A fresh approval lets primary take the channel back.
        self.named("req-plan-back", "transfer-prepare", plan="giveback", object_id="checkout",
                   recipient="primary", mode="exclusive", base=4,
                   scope=[{"path": IMAGE, "donors": ["standby"]}])
        self.named("req-approve-back", "transfer-approve", plan="giveback", donor="standby",
                   path=IMAGE)
        back = self.named("req-takeback", "publisher-takeover", channel=self.channel,
                          plan="giveback")
        self.assertEqual((back["status"], back["publisher"], back["revision"]),
                         ("publisher_takeover", "primary", 5))
        # The late repair of the first succession cannot send the channel back.
        self.assertCode(self.named("req-late-repair", "publisher-takeover",
                                   channel=self.channel, plan="take"), "plan_closed")
        self.assertEqual(self.channel_row()["gate_manager"], "primary")
        self.assertEqual(self.lease()["publisher"], "primary")
        self.assertAuditVerified()

    def test_prepared_lease_without_selection_never_starts_the_succession(self):
        self.start()
        leases.fail_before_replace.set(True)
        with self.assertRaises(OSError):
            self.takeover()
        self.assertEqual(self.lease()["generation"], 0)
        # The same independent ops write succeeds through the normal apply path.
        cpu_write = self.named("req-cpu250", "apply", attempt="cpu-250", object_id="checkout",
                               manager="ops", base=2, view="native",
                               document={"spec": {"containers": [{"name": "checkout", "cpu": 250}]}})
        self.assertEqual(cpu_write["revision"], 3)
        # The old approval cannot drive a takeover once the revision moved.
        self.assertCode(self.takeover(), "stale_plan")
        self.assertEqual(self.plan_state(), "prepared")
        self.assertEqual(self.channel_row()["gate_manager"], "primary")
        # Primary can still publish the new value and runner can seal it.
        release = self.publish("primary", 3)
        self.assertEqual(by_path(release)[tuple(CPU)], (250, ["ops"]))
        self.assertEqual(by_path(self.deliver(2))[tuple(CPU)], (250, ["ops"]))
        # Standby never qualified: the identity guard rejects its publish.
        self.assertCode(self.publish("standby", 3), "wrong_publisher")
        self.assertAuditVerified()

    def test_a_foreign_selected_lease_cannot_backfill_an_unanswered_request(self):
        self.start()
        # The original request only ever prepares its lease.
        leases.fail_before_replace.set(True)
        with self.assertRaises(OSError):
            self.takeover()
        self.named("req-cpu250", "apply", attempt="cpu-250", object_id="checkout", manager="ops",
                   base=2, view="native",
                   document={"spec": {"containers": [{"name": "checkout", "cpu": 250}]}})
        # A separate, fully authorized succession really selects the standby.
        self.named("req-plan-real", "transfer-prepare", plan="real", object_id="checkout",
                   recipient="standby", mode="exclusive", base=3,
                   scope=[{"path": IMAGE, "donors": ["primary"]}])
        self.named("req-approve-real", "transfer-approve", plan="real", donor="primary",
                   path=IMAGE)
        real = self.named("req-real-takeover", "publisher-takeover", channel=self.channel,
                          plan="real")
        self.assertEqual(real["status"], "publisher_takeover")
        self.assertEqual((self.lease()["publisher"], self.lease()["request_id"]),
                         ("standby", "req-real-takeover"))
        # The unanswered original request must not adopt the foreign lease.
        self.assertCode(self.takeover(), "foreign_lease")
        recorded = {row["request_id"] for row in self.successions()}
        self.assertEqual(recorded, {"req-real-takeover"})
        self.assertEqual(self.plan_state(), "prepared")
        self.assertAuditVerified()

    def test_repeated_retry_returns_the_same_commitment_and_keeps_one_publisher(self):
        self.start()
        first = self.takeover()
        second = self.takeover()
        self.assertEqual(first, second)
        self.assertEqual(len(self.successions()), 1)
        self.assertEqual(self.lease()["generation"], 1)
        # Retrying via a fresh request id against the consumed plan is refused.
        self.assertCode(self.named("req-duplicate", "publisher-takeover",
                                   channel=self.channel, plan="take"), "plan_closed")
        self.assertEqual(len(self.successions()), 1)
        self.assertAuditVerified()

