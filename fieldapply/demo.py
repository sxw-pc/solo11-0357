"""A checkout workload with independent app and release managers."""

from .audit import demo_outputs
from .store import database_dir, dispatch, one
from .validation import need

IMAGE = ["list", "containers", "checkout", "image"]
CPU = ["list", "containers", "checkout", "cpu"]
REPLICAS = ["scalar", "replicas"]


def shape(alias=False):
    return {
        "scalars": [
            {"wire": ["count"] if alias else ["spec", "replicas"], "slot": "replicas", "kind": "integer"},
            {"wire": ["active"] if alias else ["spec", "enabled"], "slot": "enabled", "kind": "boolean"},
        ],
        "lists": [{
            "wire": ["units"] if alias else ["spec", "containers"], "slot": "containers",
            "key": "id" if alias else "name",
            "fields": [
                {"wire": "artifact" if alias else "image", "slot": "image", "kind": "string"},
                {"wire": "millicores" if alias else "cpu", "slot": "cpu", "kind": "integer"},
                {"wire": "argv" if alias else "args", "slot": "args", "kind": "string-list"},
            ],
        }],
    }


def setup(call):
    call("contract-create", contract="workload")
    call("view-add", contract="workload", view="native", shape=shape())
    call("view-add", contract="workload", view="operator", shape=shape(alias=True))
    call("contract-seal", contract="workload")
    call("object-register", object_id="checkout", contract="workload")


def declare(call, attempt, manager, base, document, view="native", **extra):
    return call("apply", attempt=attempt, object_id="checkout", manager=manager, base=base,
                view=view, document=document, **extra)


def propose(call, plan, base, mode="exclusive", donors=("app",), path=IMAGE):
    return call("transfer-prepare", plan=plan, object_id="checkout", recipient="release", mode=mode,
                base=base, scope=[{"path": path, "donors": list(donors)}])


def demo(db):
    tip = one(db, "SELECT last_seq FROM command_tip WHERE singleton=1")
    need(tip["last_seq"] == 0, "demo_requires_empty_ledger")
    serial = 0
    lease_dir = f"{database_dir(db)}/leases/stable"

    def call(kind, **payload):
        nonlocal serial
        serial += 1
        return dispatch(db, f"demo-{serial:03}", kind, payload)

    setup(call)
    declare(call, "app-1", "app", 0, {"spec": {"replicas": 2, "containers": [
        {"name": "checkout", "image": "blue", "cpu": 200}, {"name": "sidecar", "image": "metrics"},
    ]}})
    declare(call, "ops-1", "ops", 1, {"count": 2}, "operator")
    declare(call, "release-conflict", "release", 2, {"units": [{"id": "checkout", "artifact": "green"}]}, "operator")
    call("channel-open", channel="stable", object_id="checkout", gate_manager="release",
         gate_path=IMAGE, lease_dir=lease_dir)
    call("subscribe", channel="stable", consumer="runner")
    call("publish", channel="stable", revision=2, publisher="release")
    propose(call, "handoff", 2)
    candidate = {"units": [{"id": "checkout", "artifact": "green"}]}
    declare(call, "early", "release", 2, candidate, "operator", transfer="handoff")
    call("transfer-approve", plan="handoff", donor="app", path=IMAGE)
    declare(call, "accepted", "release", 2, candidate, "operator", transfer="handoff")
    call("publish", channel="stable", revision=3, publisher="release")
    declare(call, "app-2", "app", 3, {"spec": {"containers": [{"name": "checkout", "cpu": 250}]}})
    call("publish", channel="stable", revision=4, publisher="release")
    call("consume", channel="stable", consumer="runner", serial=2)
    call("consume", channel="stable", consumer="runner", serial=1)
    call("consume", channel="stable", consumer="runner", serial=2)
    return {"commands": serial, "outcomes": demo_outputs(db)}
