"""Release exact owner/value snapshots and deliver them by consumer cursor."""

import json

from . import objects, registry
from .store import one
from .validation import encode, fields, identifier, need, number


def channel_for(db, name):
    channel = one(db, "SELECT * FROM publication_channels WHERE channel=?", (name,))
    need(channel is not None, "unknown_channel", channel=name)
    return channel


def open_channel(db, data):
    fields(data, ("channel", "object_id", "gate_manager", "gate_path"))
    name = identifier(data["channel"], "channel")
    obj = objects.fetch(db, identifier(data["object_id"], "object_id"))
    manager = identifier(data["gate_manager"], "gate_manager")
    path = registry.canonical_path(db, obj["contract"], data["gate_path"])
    need(one(db, "SELECT 1 FROM publication_channels WHERE channel=?", (name,)) is None, "channel_exists")
    db.execute("INSERT INTO publication_channels VALUES (?,?,?,?,0)", (name, obj["object_id"], manager, path))
    return {"status": "channel_open", "channel": name, "object_id": obj["object_id"]}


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
