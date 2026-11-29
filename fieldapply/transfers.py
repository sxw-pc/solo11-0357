"""Prepare and authorize bounded ownership handoffs against a known revision."""

import json
from collections import defaultdict

from . import objects, registry
from .store import many, one
from .validation import choices, fields, identifier, need, number, sequence, unique


def fetch(db, plan):
    row = one(db, "SELECT * FROM transfer_plans WHERE plan=?", (plan,))
    need(row is not None, "unknown_transfer", plan=plan)
    return row


def prepare(db, data):
    fields(data, ("plan", "object_id", "recipient", "mode", "base", "scope"))
    plan = identifier(data["plan"], "plan")
    obj = objects.fetch(db, identifier(data["object_id"], "object_id"))
    recipient = identifier(data["recipient"], "recipient")
    mode = choices(data["mode"], ("shared", "exclusive"), "mode")
    base = number(data["base"], "base")
    need(base == obj["revision"], "stale_revision", current=obj["revision"])
    need(one(db, "SELECT 1 FROM transfer_plans WHERE plan=?", (plan,)) is None, "plan_exists")
    state = objects.load(db, obj["object_id"])
    rows = []
    for item in sequence(data["scope"], "scope", 1, 64):
        fields(item, ("path", "donors"))
        path = registry.canonical_path(db, obj["contract"], item["path"])
        donors = set(unique([identifier(donor, "donor") for donor in
                            sequence(item["donors"], "donors", 1, 32)], "donors"))
        live = state[path].owners - {recipient} if path in state else set()
        need(donors <= live and (mode == "shared" or donors == live),
             "invalid_donor_scope", path=item["path"], live=sorted(live))
        rows.append((path, sorted(donors)))
    unique([row[0] for row in rows], "transfer_paths")
    db.execute("INSERT INTO transfer_plans VALUES (?,?,?,?,?,'prepared')",
               (plan, obj["object_id"], recipient, mode, base))
    db.executemany("INSERT INTO transfer_authorizations VALUES (?,?,?,0)",
                   [(plan, path, donor) for path, donors in rows for donor in donors])
    return {"status": "prepared", "plan": plan, "approval_count": sum(len(donors) for _, donors in rows)}


def approve(db, data):
    fields(data, ("plan", "donor", "path"))
    definition = fetch(db, identifier(data["plan"], "plan"))
    donor = identifier(data["donor"], "donor")
    obj = objects.fetch(db, definition["object_id"])
    path = registry.canonical_path(db, obj["contract"], data["path"])
    need(definition["state"] == "prepared", "plan_closed")
    need(definition["base"] == obj["revision"], "stale_plan", current=obj["revision"])
    cursor = db.execute("UPDATE transfer_authorizations SET approved=1 WHERE plan=? AND path=? AND donor=?",
                        (definition["plan"], path, donor))
    need(cursor.rowcount == 1, "donor_out_of_scope")
    return {"status": "approved", "plan": definition["plan"], "path": data["path"], "donor": donor}


def revoke(db, data):
    fields(data, ("plan", "donor", "path"))
    definition = fetch(db, identifier(data["plan"], "plan"))
    obj = objects.fetch(db, definition["object_id"])
    donor = identifier(data["donor"], "donor")
    path = registry.canonical_path(db, obj["contract"], data["path"])
    need(definition["state"] == "prepared", "plan_closed")
    cursor = db.execute("UPDATE transfer_authorizations SET approved=0 WHERE plan=? AND path=? AND donor=? AND approved=1",
                        (definition["plan"], path, donor))
    need(cursor.rowcount == 1, "no_active_approval")
    return {"status": "revoked", "plan": definition["plan"], "donor": donor, "path": data["path"]}


def authorize(db, plan, obj, recipient, current, desired):
    definition = fetch(db, plan)
    need(definition["object_id"] == obj["object_id"] and definition["recipient"] == recipient,
         "plan_wrong_subject")
    need(definition["state"] == "prepared", "plan_closed")
    need(definition["base"] == obj["revision"], "stale_plan", current=obj["revision"])
    scope = defaultdict(set)
    pending = []
    for item in many(db, "SELECT path,donor,approved FROM transfer_authorizations WHERE plan=? ORDER BY path,donor",
                     (plan,)):
        scope[item["path"]].add(item["donor"])
        if not item["approved"]:
            pending.append({"path": json.loads(item["path"]), "donor": item["donor"]})
    need(not pending, "approvals_missing", pending=pending)
    absent = sorted(scope.keys() - desired.keys())
    need(not absent, "transfer_intent_incomplete", missing=[json.loads(path) for path in absent])
    if definition["mode"] == "shared":
        changed = [json.loads(path) for path in sorted(scope) if current[path].value != desired[path]]
        need(not changed, "shared_value_change", paths=changed)
        return {}
    return scope


def consume(db, plan):
    db.execute("UPDATE transfer_plans SET state='consumed' WHERE plan=?", (plan,))


def authorized_scope(db, definition, gate_path):
    """Load a fully approved exclusive scope that covers the channel gate."""
    need(definition["mode"] == "exclusive", "shared_succession_unsupported")
    scope = defaultdict(set)
    pending = []
    for item in many(db, "SELECT path,donor,approved FROM transfer_authorizations WHERE plan=? "
                     "ORDER BY path,donor", (definition["plan"],)):
        scope[item["path"]].add(item["donor"])
        if not item["approved"]:
            pending.append({"path": json.loads(item["path"]), "donor": item["donor"]})
    need(not pending, "approvals_missing", pending=pending)
    need(gate_path in scope, "gate_outside_scope", gate_path=json.loads(gate_path))
    return set(scope)


def exclusive_swap(db, obj, scope_paths, prior_owner, next_owner):
    """Move every scoped exclusive claim to the successor and advance revision.

    The current owner set is re-read from the ledger at commit time, so a
    succession interrupted after lease selection cannot overwrite claims that
    changed while the request was unanswered.
    """
    name = obj["object_id"]
    for path in sorted(scope_paths):
        value = one(db, "SELECT value FROM field_values WHERE object_id=? AND path=?", (name, path))
        need(value is not None, "succession_invalidated", path=json.loads(path))
        owners = {row["manager"] for row in many(
            db, "SELECT manager FROM field_claims WHERE object_id=? AND path=?", (name, path))}
        need(owners == {prior_owner}, "succession_invalidated",
             path=json.loads(path), owners=sorted(owners))
        db.execute("DELETE FROM field_claims WHERE object_id=? AND path=? AND manager=?",
                   (name, path, prior_owner))
        db.execute("INSERT INTO field_claims VALUES (?,?,?)", (name, path, next_owner))
    revision = obj["revision"] + 1
    db.execute("UPDATE objects SET revision=? WHERE object_id=?", (revision, name))
    return revision
