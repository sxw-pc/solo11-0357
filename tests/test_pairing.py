"""Paired frontend/route releases over two real publication chains."""

import itertools

from fieldapply.audit import audit, snapshot
from fieldapply.demo import IMAGE, shape
from tests.support import LedgerCase

PAIRING = {"channel": "route", "field": IMAGE, "values": ["route-v2", "route-v3"]}


def image_of(fields):
    return next(row["value"] for row in fields if row["path"] == IMAGE)


class PairedReleaseChain(LedgerCase):
    def setUp(self):
        super().setUp()
        self.attempts = itertools.count(1)
        call = self.call
        call("contract-create", contract="workload")
        call("view-add", contract="workload", view="native", shape=shape())
        call("contract-seal", contract="workload")
        call("object-register", object_id="app-config", contract="workload")
        call("object-register", object_id="route-config", contract="workload")
        call("channel-open", channel="frontend", object_id="app-config",
             gate_manager="app-release", gate_path=IMAGE)
        call("channel-open", channel="route", object_id="route-config",
             gate_manager="route-release", gate_path=IMAGE)

    def image(self, object_id, manager, base, value):
        return self.call("apply", attempt=f"image-{next(self.attempts)}", object_id=object_id,
                         manager=manager, base=base, view="native",
                         document={"spec": {"containers": [{"name": "checkout", "image": value}]}})

    def publish(self, channel, revision, publisher, **extra):
        return self.call("publish", channel=channel, revision=revision, publisher=publisher, **extra)

    def seal_v1_pair(self):
        self.image("app-config", "app-release", 0, "app-v1")
        self.image("route-config", "route-release", 0, "route-v1")
        self.assertEqual(self.publish("frontend", 1, "app-release")["serial"], 1)
        self.assertEqual(self.publish("route", 1, "route-release")["serial"], 1)

    def request_app_v2(self):
        # route-v2 is only the live object value here, never a sealed route release.
        self.image("app-config", "app-release", 1, "app-v2")
        self.image("route-config", "route-release", 1, "route-v2")
        self.assertCode(self.publish("frontend", 2, "app-release", pairing=PAIRING), "pairing_unavailable")
        serials = {row["channel"]: row["serial"]
                   for row in snapshot(self.path, "publication_channels")["publication_channels"]}
        self.assertEqual(serials["frontend"], 1)  # the rejection consumed no serial: next is still 2

    def seal_route_chain(self):
        self.image("route-config", "route-release", 2, "route-test")
        self.assertEqual(self.publish("route", 3, "route-release")["serial"], 2)
        self.image("route-config", "route-release", 3, "route-v2")
        self.assertEqual(self.publish("route", 4, "route-release")["serial"], 3)
        self.image("route-config", "route-release", 4, "route-v3")
        self.assertEqual(self.publish("route", 5, "route-release")["serial"], 4)
        published = self.publish("frontend", 2, "app-release", pairing=PAIRING)
        self.assertEqual(published["status"], "published")
        self.assertEqual(published["serial"], 2)
        self.assertEqual(published["pairing"], {"channel": "route", "field": IMAGE,
                                                "values": ["route-v2", "route-v3"], "range": [3, 4]})
        # A later route release carrying an allowed value never joins the frozen range.
        self.image("route-config", "route-release", 5, "route-v2")
        self.assertEqual(self.publish("route", 6, "route-release")["serial"], 5)

    def pair(self, consumer):
        for channel in ("frontend", "route"):
            self.call("subscribe", channel=channel, consumer=consumer)
        self.assertEqual(self.call("pair-subscribe", frontend="frontend", route="route",
                                   consumer=consumer)["status"], "paired")

    def cursors(self, consumer):
        return {row["channel"]: row["cursor"] for row in snapshot(self.path, "subscriptions")["subscriptions"]
                if row["consumer"] == consumer}

    def test_first_reachable_compatible_route_serves_with_frontend_v2(self):
        call = self.call
        self.seal_v1_pair()
        self.pair("edge")
        old_app = call("consume", channel="frontend", consumer="edge", serial=1)
        old_route = call("consume", channel="route", consumer="edge", serial=1)
        self.assertEqual(image_of(old_app["fields"]), "app-v1")
        self.assertEqual(image_of(old_route["fields"]), "route-v1")
        self.request_app_v2()
        self.assertEqual(self.cursors("edge"), {"frontend": 1, "route": 1})
        self.seal_route_chain()
        releases = [(row["channel"], row["serial"], row["revision"])
                    for row in snapshot(self.path, "releases")["releases"]]
        self.assertEqual(releases, [("frontend", 1, 1), ("frontend", 2, 2), ("route", 1, 1),
                                    ("route", 2, 3), ("route", 3, 4), ("route", 4, 5), ("route", 5, 6)])
        ranges = snapshot(self.path, "pairing_ranges")["pairing_ranges"]
        self.assertEqual([row["route_serial"] for row in ranges], [3, 4])
        # The old single-channel entry cannot install an incompatible pair.
        self.assertCode(call("consume", channel="frontend", consumer="edge", serial=2), "incompatible_pair")
        delivered = call("pair-consume", channel="frontend", consumer="edge", serial=2)
        self.assertEqual(delivered["status"], "delivered")
        self.assertEqual(image_of(delivered["fields"]), "app-v2")
        self.assertEqual(delivered["route"]["serial"], 3)
        self.assertTrue(delivered["route"]["delivered"])
        self.assertEqual(image_of(delivered["route"]["fields"]), "route-v2")
        self.assertEqual(delivered["skipped"], [{"serial": 2, "reason": "incompatible"}])
        self.assertEqual(self.cursors("edge"), {"frontend": 2, "route": 3})
        # The crossed route serial 2 is auditable as processed, never as served.
        self.assertEqual(snapshot(self.path, "pair_skips")["pair_skips"],
                         [{"channel": "route", "consumer": "edge", "serial": 2, "reason": "incompatible"}])
        receipts = [row["serial"] for row in snapshot(self.path, "deliveries")["deliveries"]
                    if row["channel"] == "route" and row["consumer"] == "edge"]
        self.assertEqual(receipts, [1, 3])
        # Route 4 stays inside the frozen range and remains independently receivable.
        later = call("consume", channel="route", consumer="edge", serial=4)
        self.assertEqual(image_of(later["fields"]), "route-v3")
        # Route 5 carries an allowed value but never entered the frozen range.
        self.assertCode(call("consume", channel="route", consumer="edge", serial=5), "incompatible_pair")
        self.assertEqual(self.cursors("edge"), {"frontend": 2, "route": 4})
        # Unpaired subscriptions keep plain ordered delivery on the same channel.
        call("subscribe", channel="route", consumer="plain")
        for serial in (1, 2, 3):
            self.assertEqual(call("consume", channel="route", consumer="plain", serial=serial)["status"],
                             "delivered")
        self.assertTrue(audit(self.path)["verified"])

    def test_route_cursor_never_moves_backward_for_frozen_range(self):
        call = self.call
        self.seal_v1_pair()
        self.pair("edge-free")
        call("consume", channel="frontend", consumer="edge-free", serial=1)
        call("consume", channel="route", consumer="edge-free", serial=1)
        self.request_app_v2()
        self.seal_route_chain()
        # Frontend serial 1 declared no range: the route side advances independently.
        for serial in (2, 3, 4, 5):
            self.assertEqual(call("consume", channel="route", consumer="edge-free", serial=serial)["status"],
                             "delivered")
        self.assertEqual(self.cursors("edge-free"), {"frontend": 1, "route": 5})
        # Frontend 2 needs route 3 or 4; route 5 is already beyond the frozen range.
        self.assertCode(call("pair-consume", channel="frontend", consumer="edge-free", serial=2),
                        "route_beyond_range")
        self.assertCode(call("consume", channel="frontend", consumer="edge-free", serial=2), "incompatible_pair")
        self.assertEqual(self.cursors("edge-free"), {"frontend": 1, "route": 5})
        receipts = [(row["channel"], row["serial"]) for row in snapshot(self.path, "deliveries")["deliveries"]
                    if row["consumer"] == "edge-free"]
        self.assertEqual(receipts, [("frontend", 1), ("route", 1), ("route", 2),
                                    ("route", 3), ("route", 4), ("route", 5)])
        self.assertEqual(snapshot(self.path, "pair_skips")["pair_skips"], [])
        self.assertTrue(audit(self.path)["verified"])

    def test_pairing_declaration_and_subscription_validation(self):
        call = self.call
        self.seal_v1_pair()
        call("subscribe", channel="frontend", consumer="edge")
        self.assertCode(call("pair-subscribe", frontend="frontend", route="route", consumer="edge"),
                        "unknown_subscription")
        call("subscribe", channel="route", consumer="edge")
        self.assertCode(call("pair-subscribe", frontend="frontend", route="frontend", consumer="edge"),
                        "pair_self_channel")
        self.assertEqual(call("pair-subscribe", frontend="frontend", route="route", consumer="edge")["status"],
                         "paired")
        self.assertCode(call("pair-subscribe", frontend="frontend", route="route", consumer="edge"), "pair_exists")
        self.image("app-config", "app-release", 1, "app-v2")
        bad_channel = {"channel": "missing", "field": IMAGE, "values": ["route-v2"]}
        self.assertCode(self.publish("frontend", 2, "app-release", pairing=bad_channel), "unknown_channel")
        self_channel = {"channel": "frontend", "field": IMAGE, "values": ["app-v2"]}
        self.assertCode(self.publish("frontend", 2, "app-release", pairing=self_channel), "pair_self_channel")
        bad_field = {"channel": "route", "field": ["scalar", "missing"], "values": ["x"]}
        self.assertCode(self.publish("frontend", 2, "app-release", pairing=bad_field), "unknown_canonical_path")
        # None of the rejected declarations consumed the next frontend serial.
        serials = {row["channel"]: row["serial"]
                   for row in snapshot(self.path, "publication_channels")["publication_channels"]}
        self.assertEqual(serials["frontend"], 1)
        self.assertCode(call("pair-consume", channel="frontend", consumer="ghost", serial=1), "unknown_pair")
        self.assertCode(call("pair-consume", channel="frontend", consumer="edge", serial=2),
                        "delivery_out_of_order")
        first = call("pair-consume", channel="frontend", consumer="edge", serial=1)
        self.assertEqual(first["status"], "delivered")
        self.assertEqual(first["route"], {"channel": "route", "serial": 0, "delivered": False})
        self.assertEqual(first["skipped"], [])
        self.assertCode(call("pair-consume", channel="frontend", consumer="edge", serial=2),
                        "release_unavailable")
        self.assertTrue(audit(self.path)["verified"])
