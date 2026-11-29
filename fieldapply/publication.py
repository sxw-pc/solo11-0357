"""Release exact owner/value snapshots and deliver them by consumer cursor."""

import json

from . import leases, objects, registry, transfers
from .store import current_request, one, replay_mode, replay_outcome
from .validation import Rejected, encode, fields, identifier, need, number


def channel_for(db, name):
    channel = one(db, "SELECT * FROM publication_channels WHERE channel=?", (name,))
    need(channel is not None, "unknown_channel", channel=name)
    return channel


def open_channel(db, data):
    fields(data, ("channel", "object_id", "gate_manager", "gate_path", "lease_dir"))
    name = identifier(data["channel"], "channel")
    obj = objects.fetch(db, identifier(data["object_id"], "object_id"))
    manager = identifier(data["gate_manager"], "gate_manager")
    path = registry.canonical_path(db, obj["contract"], data["gate_path"])
    need(one(db, "SELECT 1 FROM publication_channels WHERE channel=?", (name,)) is None, "channel_exists")
    lease_dir = data["lease_dir"]
    genesis = {"generation": 0, "channel": name, "publisher": manager,
               "request_id": None, "gate_path": json.loads(path)}
    # The lease directory is registered in exactly one place and reused before
    # and after every failure; re-opening an identical channel only reconciles.
    leases.initialize(lease_dir, genesis)
    db.execute("INSERT INTO publication_channels VALUES (?,?,?,?,?,?,?)",
               (name, obj["object_id"], manager, path, 0, lease_dir, 0))
    return {"status": "channel_open", "channel": name, "object_id": obj["object_id"],
            "lease_dir": lease_dir, "lease": genesis}


def _lease_payload(request_id, channel, generation, publisher, gate_path):
    return {"generation": generation, "channel": channel, "publisher": publisher,
            "request_id": request_id, "gate_path": json.loads(gate_path)}


def _takeover_inputs(db, data):
    """Validate the request against ledger state and return the work order."""
    fields(data, ("channel", "plan"))
    name = identifier(data["channel"], "channel")
    item = channel_for(db, name)
    definition = transfers.fetch(db, identifier(data["plan"], "plan"))
    need(definition["object_id"] == item["object_id"], "plan_wrong_subject")
    need(definition["state"] == "prepared", "plan_closed")
    prior = item["gate_manager"]
    successor = definition["recipient"]
    need(successor != prior, "succession_noop", publisher=prior)
    scope_paths = transfers.authorized_scope(db, definition, item["gate_path"])
    obj = objects.fetch(db, item["object_id"])
    state = objects.load(db, obj["object_id"])
    gate_leaf = state.get(item["gate_path"])
    need(gate_leaf is not None and gate_leaf.owners == {prior}, "exclusive_gate_required",
         gate_path=json.loads(item["gate_path"]),
         owners=sorted(gate_leaf.owners) if gate_leaf else [])
    return item, definition, obj, prior, successor, scope_paths


def _commit_takeover(db, request_id, item, definition, obj, prior, successor, scope_paths,
                     generation):
    """Apply the durable succession: exclusive claim swap, plan and channel."""
    revision = transfers.exclusive_swap(db, obj, scope_paths, prior, successor)
    transfers.consume(db, definition["plan"])
    db.execute("UPDATE publication_channels SET gate_manager=?, lease_generation=? WHERE channel=?",
               (successor, generation, item["channel"]))
    db.execute("INSERT INTO publisher_successions VALUES (?,?,?,?,?,?,?)",
               (request_id, item["channel"], definition["plan"], prior, successor, revision,
                generation))
    return {"status": "publisher_takeover", "channel": item["channel"], "plan": definition["plan"],
            "prior_manager": prior, "publisher": successor, "revision": revision,
            "lease_generation": generation, "lease_request": request_id,
            "lease_dir": item["lease_dir"]}


def publisher_takeover(db, data):
    """Make channel publisher succession a normal, recoverable operation.

    The standby lease is atomically selected in the channel's local lease
    directory before any ledger ownership changes.  A retry of the same request
    adopts the selected lease and completes the handoff; a failed replacement
    leaves the current publisher in place and leaves the plan unspent.
    """
    request_id = current_request.get()
    need(request_id is not None, "missing_request_context")
    if replay_mode.get():
        # Audit reconstruction: the lease selection happened outside the
        # journal, so the stored outcome is the only authoritative branch.
        outcome = replay_outcome.get()
        if outcome.get("status") == "rejected":
            raise Rejected(outcome["code"], **{key: value for key, value in outcome.items()
                                               if key not in ("status", "code")})
        item, definition, obj, prior, successor, scope_paths = _takeover_inputs(db, data)
        need(outcome["channel"] == item["channel"] and outcome["plan"] == definition["plan"]
             and outcome["publisher"] == successor and outcome["prior_manager"] == prior
             and outcome["lease_request"] == request_id, "replay_outcome_mismatch")
        return _commit_takeover(db, request_id, item, definition, obj, prior, successor,
                                scope_paths, outcome["lease_generation"])
    # Live path.  First classify the durable lease fact: an already advanced
    # lease from another real succession is foreign to this plan and may never
    # be retrofitted, even when it selected the same standby and value.
    fields(data, ("channel", "plan"))
    item = channel_for(db, identifier(data["channel"], "channel"))
    definition = transfers.fetch(db, identifier(data["plan"], "plan"))
    need(definition["object_id"] == item["object_id"], "plan_wrong_subject")
    need(definition["state"] == "prepared", "plan_closed")
    current = leases.read(item["lease_dir"])
    own_generation = item["lease_generation"] + 1
    is_own_selection = (current["request_id"] == request_id
                        and current["generation"] == own_generation
                        and current["publisher"] == definition["recipient"])
    is_governing = (current["request_id"] is None
                    and current["generation"] == item["lease_generation"]
                    and current["publisher"] == item["gate_manager"])
    if is_own_selection:
        # Recovery: this exact request already selected its lease before a crash.
        pass
    elif is_governing:
        # The channel lease has not advanced.  A prepared file means this is a
        # retry after a failed replacement; otherwise it is a first attempt.
        pass
    elif leases.prepared_exists(item["lease_dir"], request_id):
        # This request attempted selection, then a different real succession
        # advanced the lease.  That lease must never be retrofitted into this
        # still-unanswered request, even with the same standby and value.
        need(False, "foreign_lease",
             lease_request=current["request_id"], publisher=current["publisher"])
    else:
        # A genuinely fresh request legitimately builds on the new governing
        # lease (e.g. a later handback after an earlier completed succession).
        pass
    # The remaining ledger checks (including the no-successor guard).
    item, definition, obj, prior, successor, scope_paths = _takeover_inputs(db, data)
    lease = _lease_payload(request_id, item["channel"], own_generation, successor,
                           item["gate_path"])
    if is_own_selection:
        # Recovering an interrupted succession that already selected its lease.
        selected = leases.adopt(item["lease_dir"], lease)
        need(selected is not None and selected["generation"] == own_generation, "foreign_lease")
        need(selected["gate_path"] == json.loads(item["gate_path"]), "succession_invalidated",
             gate_path=selected["gate_path"])
    else:
        need(definition["base"] == obj["revision"], "stale_plan", current=obj["revision"])
        leases.select(item["lease_dir"], lease)
        selected = lease
    return _commit_takeover(db, request_id, item, definition, obj, prior, successor, scope_paths,
                            selected["generation"])




def publish(db, data):
    fields(data, ("channel", "revision", "publisher"))
    name = identifier(data["channel"], "channel")
    publisher = identifier(data["publisher"], "publisher")
    item = channel_for(db, name)
    version = number(data["revision"], "revision")
    obj = objects.fetch(db, item["object_id"])
    need(version == obj["revision"], "publication_stale", current=obj["revision"])
    need(publisher == item["gate_manager"], "wrong_publisher")
    state = objects.load(db, obj["object_id"])
    gate = state.get(item["gate_path"])
    need(gate is not None and gate.owners == {publisher}, "exclusive_gate_required",
         gate_path=json.loads(item["gate_path"]), owners=sorted(gate.owners) if gate else [])
    need(one(db, "SELECT 1 FROM releases WHERE channel=? AND revision=?", (name, version)) is None,
         "revision_already_published")
    projection = objects.project(state)
    serial = item["serial"] + 1
    db.execute("INSERT INTO releases VALUES (?,?,?,?)", (name, serial, version, encode(projection)))
    db.execute("UPDATE publication_channels SET serial=? WHERE channel=?", (serial, name))
    return {"status": "published", "channel": name, "serial": serial, "revision": version, "fields": projection}


def subscribe(db, data):
    fields(data, ("channel", "consumer"))
    name = identifier(data["channel"], "channel")
    consumer = identifier(data["consumer"], "consumer")
    channel_for(db, name)
    need(one(db, "SELECT 1 FROM subscriptions WHERE channel=? AND consumer=?", (name, consumer)) is None,
         "subscription_exists")
    db.execute("INSERT INTO subscriptions VALUES (?,?,0)", (name, consumer))
    return {"status": "subscribed", "channel": name, "consumer": consumer, "cursor": 0}


def consume(db, data):
    fields(data, ("channel", "consumer", "serial"))
    name = identifier(data["channel"], "channel")
    consumer = identifier(data["consumer"], "consumer")
    serial = number(data["serial"], "serial", 1)
    selection = (name, consumer)
    record = one(db, "SELECT cursor FROM subscriptions WHERE channel=? AND consumer=?", selection)
    need(record is not None, "unknown_subscription")
    expected = record["cursor"] + 1
    need(serial == expected, "delivery_out_of_order", expected=expected)
    release = one(db, "SELECT revision,content FROM releases WHERE channel=? AND serial=?", (name, serial))
    need(release is not None, "release_unavailable")
    db.execute("INSERT INTO deliveries VALUES (?,?,?,?)", (name, consumer, serial, release["content"]))
    db.execute("UPDATE subscriptions SET cursor=? WHERE channel=? AND consumer=?", (serial, *selection))
    return {"status": "delivered", "channel": name, "serial": serial, "consumer": consumer,
            "revision": release["revision"], "fields": json.loads(release["content"])}
