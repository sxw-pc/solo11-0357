"""Object versions and complete value/claim projections."""

import json
from dataclasses import dataclass, field

from . import registry
from .store import many, one
from .validation import encode, fields, identifier, need


@dataclass(eq=True)
class Leaf:
    value: object
    owners: set[str] = field(default_factory=set)


def fetch(db, object_id):
    obj = one(db, "SELECT * FROM objects WHERE object_id=?", (object_id,))
    need(obj is not None, "unknown_object", object_id=object_id)
    return obj


def register(db, data):
    fields(data, ("object_id", "contract"))
    name = identifier(data["object_id"], "object_id")
    contract = identifier(data["contract"], "contract")
    need(registry.record(db, contract)["state"] == "sealed", "contract_unsealed")
    need(one(db, "SELECT 1 FROM objects WHERE object_id=?", (name,)) is None, "object_exists")
    db.execute("INSERT INTO objects VALUES (?,?,0)", (name, contract))
    return {"status": "registered", "object_id": name, "revision": 0}


def load(db, object_id):
    values = {row["path"]: Leaf(json.loads(row["value"])) for row in many(
        db, "SELECT path,value FROM field_values WHERE object_id=? ORDER BY path", (object_id,))}
    for row in many(db, "SELECT path,manager FROM field_claims WHERE object_id=?", (object_id,)):
        values[row["path"]].owners.add(row["manager"])
    return values


def project(state):
    return [{"path": json.loads(path), "value": leaf.value, "managers": sorted(leaf.owners)}
            for path, leaf in sorted(state.items())]


def change_set(before, after):
    changes = []
    for path in sorted(before.keys() | after.keys()):
        if before.get(path) == after.get(path):
            continue
        changes.append({"path": json.loads(path), "before": project({path: before[path]})[0] if path in before else None,
                        "after": project({path: after[path]})[0] if path in after else None})
    return changes


def commit(db, obj, before, after):
    name = obj["object_id"]
    revision = obj["revision"]
    for path in sorted(before.keys() - after.keys()):
        db.execute("DELETE FROM field_values WHERE object_id=? AND path=?", (name, path))
    for path, leaf in sorted(after.items()):
        old = before.get(path)
        if old == leaf:
            continue
        need(leaf.owners, "ownerless_value")
        if old is None or old.value != leaf.value:
            db.execute("INSERT INTO field_values VALUES (?,?,?) ON CONFLICT(object_id,path) "
                       "DO UPDATE SET value=excluded.value", (name, path, encode(leaf.value)))
        existing = old.owners if old else set()
        db.executemany("DELETE FROM field_claims WHERE object_id=? AND path=? AND manager=?",
                       [(name, path, manager) for manager in sorted(existing - leaf.owners)])
        db.executemany("INSERT INTO field_claims VALUES (?,?,?)",
                       [(name, path, manager) for manager in sorted(leaf.owners - existing)])
    if before != after:
        revision += 1
        db.execute("UPDATE objects SET revision=? WHERE object_id=?", (revision, name))
    return revision
