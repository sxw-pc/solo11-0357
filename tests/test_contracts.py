import copy

from fieldapply.audit import snapshot
from fieldapply.demo import IMAGE, declare, propose, shape
from fieldapply.store import dispatch
from fieldapply.validation import Rejected, loads
from tests.support import LedgerCase


class Contracts(LedgerCase):
    def test_registry_seals_only_equivalent_unambiguous_immutable_views(self):
        call = self.call
        call("contract-create", contract="workload")
        self.assertCode(call("contract-seal", contract="workload"), "no_views")
        self.assertCode(call("object-register", contract="workload", object_id="checkout"), "contract_unsealed")
        overlap = shape()
        overlap["scalars"][0]["wire"] = ["spec"]
        self.assertCode(call("view-add", contract="workload", view="bad", shape=overlap), "overlapping_wire_paths")
        self.assertEqual(call("view-add", contract="workload", view="native", shape=shape())["status"], "mapped")
        incompatible = shape(alias=True)
        incompatible["lists"][0]["fields"][0]["kind"] = "boolean"
        self.assertCode(call("view-add", contract="workload", view="operator", shape=incompatible), "incompatible_view")
        call("view-add", contract="workload", view="operator", shape=shape(alias=True))
        self.assertEqual(call("contract-seal", contract="workload")["views"], ["native", "operator"])
        self.assertCode(call("view-add", contract="workload", view="third", shape=shape()), "contract_sealed")
        self.assertEqual(len(snapshot(self.path, "schema_views")["schema_views"]), 2)

    def test_intent_rejects_duplicate_key_unknown_leaf_and_scalar_type(self):
        self.setup_object()
        cases = [
            ({"spec": {"replicas": True}}, "invalid_integer"),
            ({"spec": {"missing": 1}}, "unknown_document_fields"),
            ({"spec": {"containers": [{"name": "checkout"}]}}, "empty_entry"),
            ({"spec": {"containers": [{"image": "blue"}]}}, "missing_entry_identity"),
            ({"spec": {"containers": [{"name": "one", "extra": 1}]}}, "unknown_entry_fields"),
            ({"spec": {"containers": [{"name": "one", "image": "a"}, {"name": "one", "cpu": 4}]}},
             "duplicate_entry_identity"),
            ({"spec": []}, "expected_document_object"),
        ]
        for i, (doc, code) in enumerate(cases):
            with self.subTest(code=code):
                self.assertCode(declare(self.call, f"bad-{i}", "app", 0, doc), code)
        self.assertEqual(snapshot(self.path, "field_values")["field_values"], [])
        self.assertEqual(len(snapshot(self.path, "apply_attempts")["apply_attempts"]), len(cases))
        for raw, code in [(' {"x":1,"x":2}', "duplicate_json_key"), ('{"x":Infinity}', "invalid_json_constant"),
                          ('{"x":1.5}', "invalid_json_scalar"), ('"\\ud800"', "invalid_unicode")]:
            with self.assertRaises(Rejected) as error:
                loads(raw)
            self.assertCode(error.exception.result, code)

    def test_shared_handoff_cannot_change_value_and_preview_does_not_consume(self):
        self.setup_object()
        call = self.call
        doc = {"spec": {"containers": [{"name": "checkout", "image": "blue"}]}}
        declare(call, "one", "app", 0, doc)
        propose(call, "plan", 1, mode="shared")
        self.assertCode(call("transfer-approve", plan="plan", donor="ops", path=IMAGE), "donor_out_of_scope")
        call("transfer-approve", plan="plan", donor="app", path=IMAGE)
        self.assertCode(declare(call, "empty", "release", 1, {}, transfer="plan"), "transfer_intent_incomplete")
        new = copy.deepcopy(doc)
        new["spec"]["containers"][0]["image"] = "green"
        self.assertCode(declare(call, "two", "release", 1, new, transfer="plan"), "shared_value_change")
        preview = declare(call, "three", "release", 1, doc, transfer="plan", preview=True)
        self.assertEqual(preview["fields"][0]["managers"], ["app", "release"])
        self.assertEqual(snapshot(self.path, "transfer_plans")["transfer_plans"][0]["state"], "prepared")
        commit = declare(call, "four", "release", 1, doc, transfer="plan")
        self.assertEqual(commit["fields"], preview["fields"])
        self.assertCode(declare(call, "five", "release", 2, doc, transfer="plan"), "plan_closed")

    def test_retry_identity_and_noop_revision_boundaries(self):
        self.setup_object()
        original = {"attempt": "once", "object_id": "checkout", "view": "native", "base": 0,
                    "manager": "app", "document": {"spec": {"enabled": True, "replicas": 3}}}
        first = dispatch(self.db, "repeat", "apply", original)
        self.assertEqual(first["revision"], 1)
        self.assertEqual(dispatch(self.db, "repeat", "apply", dict(reversed(list(original.items())))), first)
        self.assertCode(dispatch(self.db, "repeat", "apply", {**original, "base": 1}), "request_id_in_use")
        second = dispatch(self.db, "next", "apply", {**original, "attempt": "later", "base": 1})
        self.assertEqual(second["revision"], 1)
        self.assertEqual(second["changes"], [])
        self.assertCode(dispatch(self.db, "third", "apply", original), "attempt_exists")
