"""Compute all conflicts and omissions before changing object state."""

import json

from . import intent, objects, registry, transfers
from .objects import Leaf
from .store import one
from .validation import Rejected, boolean, encode, fields, identifier, need, number


def calculate(current, desired, manager, takeovers):
    result = {}
    conflicts = []
    for path, leaf in sorted(current.items()):
        if path not in desired:
            owners = leaf.owners - {manager}
            if owners:
                result[path] = Leaf(leaf.value, owners)
            continue
        remaining = leaf.owners - takeovers.get(path, set())
        blockers = remaining - {manager}
        if desired[path] != leaf.value and blockers:
            conflicts.append({"path": json.loads(path), "owners": sorted(blockers),
                              "current": leaf.value, "proposed": desired[path]})
            continue
        result[path] = Leaf(desired[path], remaining | {manager})
    for path in desired.keys() - current.keys():
        result[path] = Leaf(desired[path], {manager})
    need(not conflicts, "ownership_conflict", conflicts=conflicts)
    return result


def apply(db, data):
    fields(data, ("attempt", "object_id", "manager", "base", "view", "document"), ("transfer", "preview"))
    attempt = identifier(data["attempt"], "attempt")
    obj = objects.fetch(db, identifier(data["object_id"], "object_id"))
    manager = identifier(data["manager"], "manager")
    base = number(data["base"], "base")
    view = identifier(data["view"], "view")
    transfer = identifier(data["transfer"], "transfer") if "transfer" in data else None
    preview = boolean(data.get("preview", False), "preview")
    need(one(db, "SELECT 1 FROM apply_attempts WHERE attempt=?", (attempt,)) is None, "attempt_exists")
    try:
        need(base == obj["revision"], "stale_revision", current=obj["revision"])
        mapped = intent.normalize(registry.view_for(db, obj["contract"], view), data["document"])
        before = objects.load(db, obj["object_id"])
        scope = transfers.authorize(db, transfer, obj, manager, before, mapped) if transfer else {}
        after = calculate(before, mapped, manager, scope)
    except Rejected as error:
        result = error.result
    else:
        changes = objects.change_set(before, after)
        revision = base
        if not preview:
            revision = objects.commit(db, obj, before, after)
            if transfer:
                transfers.consume(db, transfer)
        result = {"status": "preview" if preview else "applied", "object_id": obj["object_id"],
                  "revision": revision, "fields": objects.project(after), "changes": changes}
    db.execute("INSERT INTO apply_attempts VALUES (?,?,?,?,?)", (attempt, obj["object_id"], manager, base, encode(result)))
    return result
