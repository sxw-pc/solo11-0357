"""Release exact owner/value snapshots and deliver them by consumer cursor."""

import json

from . import objects, registry
from .store import many, one
from .validation import encode, fields, identifier, need, number, sequence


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


def _field_value(content, path):
    for entry in content:
        if entry["path"] == path:
            return True, entry["value"]
    return False, None


def _declare_pairing(db, name, spec):
    fields(spec, ("channel", "field", "values"))
    route_name = identifier(spec["channel"], "channel")
    need(route_name != name, "pair_self_channel")
    route = channel_for(db, route_name)
    field = registry.canonical_path(db, objects.fetch(db, route["object_id"])["contract"], spec["field"])
    values = sequence(spec["values"], "values", 1)
    allowed = {encode(value) for value in values}
    need(len(allowed) == len(values), "duplicate_value", field="values")
    path = json.loads(field)
    serials = []
    for release in many(db, "SELECT serial,content FROM releases WHERE channel=? ORDER BY serial", (route_name,)):
        found, value = _field_value(json.loads(release["content"]), path)
        if found and encode(value) in allowed:
            serials.append(release["serial"])
    need(serials, "pairing_unavailable", channel=route_name)
    return route_name, field, values, serials


def publish(db, data):
    fields(data, ("channel", "revision", "publisher"), ("pairing",))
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
    pairing = _declare_pairing(db, name, data["pairing"]) if "pairing" in data else None
    projection = objects.project(state)
    serial = item["serial"] + 1
    db.execute("INSERT INTO releases VALUES (?,?,?,?)", (name, serial, version, encode(projection)))
    db.execute("UPDATE publication_channels SET serial=? WHERE channel=?", (serial, name))
    result = {"status": "published", "channel": name, "serial": serial, "revision": version, "fields": projection}
    if pairing is not None:
        route_name, field, values, serials = pairing
        db.execute("INSERT INTO release_pairings VALUES (?,?,?,?,?)",
                   (name, serial, route_name, field, encode(values)))
        db.executemany("INSERT INTO pairing_ranges VALUES (?,?,?)",
                       [(name, serial, route_serial) for route_serial in serials])
        result["pairing"] = {"channel": route_name, "field": json.loads(field),
                             "values": values, "range": serials}
    return result


def subscribe(db, data):
    fields(data, ("channel", "consumer"))
    name = identifier(data["channel"], "channel")
    consumer = identifier(data["consumer"], "consumer")
    channel_for(db, name)
    need(one(db, "SELECT 1 FROM subscriptions WHERE channel=? AND consumer=?", (name, consumer)) is None,
         "subscription_exists")
    db.execute("INSERT INTO subscriptions VALUES (?,?,0)", (name, consumer))
    return {"status": "subscribed", "channel": name, "consumer": consumer, "cursor": 0}


def pair_subscribe(db, data):
    fields(data, ("frontend", "route", "consumer"))
    frontend = identifier(data["frontend"], "frontend")
    route = identifier(data["route"], "route")
    consumer = identifier(data["consumer"], "consumer")
    need(frontend != route, "pair_self_channel")
    channel_for(db, frontend)
    channel_for(db, route)
    for channel in (frontend, route):
        need(one(db, "SELECT 1 FROM subscriptions WHERE channel=? AND consumer=?", (channel, consumer)) is not None,
             "unknown_subscription", channel=channel)
    need(one(db, "SELECT 1 FROM pair_subscriptions WHERE frontend=? AND consumer=?", (frontend, consumer)) is None
         and one(db, "SELECT 1 FROM pair_subscriptions WHERE route=? AND consumer=?", (route, consumer)) is None,
         "pair_exists")
    db.execute("INSERT INTO pair_subscriptions VALUES (?,?,?)", (frontend, consumer, route))
    return {"status": "paired", "frontend": frontend, "route": route, "consumer": consumer}


def _range(db, channel, serial):
    return [row["route_serial"] for row in many(
        db, "SELECT route_serial FROM pairing_ranges WHERE channel=? AND serial=? ORDER BY route_serial",
        (channel, serial))]


def _in_range(db, channel, serial, route_serial):
    return one(db, "SELECT 1 FROM pairing_ranges WHERE channel=? AND serial=? AND route_serial=?",
               (channel, serial, route_serial)) is not None


def _pair_guard(db, name, consumer, serial):
    as_route = one(db, "SELECT * FROM pair_subscriptions WHERE route=? AND consumer=?", (name, consumer))
    if as_route is not None:
        front = one(db, "SELECT cursor FROM subscriptions WHERE channel=? AND consumer=?",
                    (as_route["frontend"], consumer))
        pairing = one(db, "SELECT route_channel FROM release_pairings WHERE channel=? AND serial=?",
                      (as_route["frontend"], front["cursor"])) if front and front["cursor"] else None
        if pairing is not None and pairing["route_channel"] == name:
            need(_in_range(db, as_route["frontend"], front["cursor"], serial), "incompatible_pair",
                 channel=name, serial=serial, frontend=as_route["frontend"], frontend_serial=front["cursor"])
    as_front = one(db, "SELECT * FROM pair_subscriptions WHERE frontend=? AND consumer=?", (name, consumer))
    if as_front is not None:
        pairing = one(db, "SELECT route_channel FROM release_pairings WHERE channel=? AND serial=?", (name, serial))
        if pairing is not None and pairing["route_channel"] == as_front["route"]:
            route = one(db, "SELECT cursor FROM subscriptions WHERE channel=? AND consumer=?",
                        (as_front["route"], consumer))
            need(_in_range(db, name, serial, route["cursor"]), "incompatible_pair",
                 channel=name, serial=serial, route=as_front["route"], route_serial=route["cursor"])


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
    _pair_guard(db, name, consumer, serial)
    db.execute("INSERT INTO deliveries VALUES (?,?,?,?)", (name, consumer, serial, release["content"]))
    db.execute("UPDATE subscriptions SET cursor=? WHERE channel=? AND consumer=?", (serial, *selection))
    return {"status": "delivered", "channel": name, "serial": serial, "consumer": consumer,
            "revision": release["revision"], "fields": json.loads(release["content"])}


def pair_consume(db, data):
    fields(data, ("channel", "consumer", "serial"))
    name = identifier(data["channel"], "channel")
    consumer = identifier(data["consumer"], "consumer")
    serial = number(data["serial"], "serial", 1)
    pair = one(db, "SELECT * FROM pair_subscriptions WHERE frontend=? AND consumer=?", (name, consumer))
    need(pair is not None, "unknown_pair", channel=name, consumer=consumer)
    route_name = pair["route"]
    record = one(db, "SELECT cursor FROM subscriptions WHERE channel=? AND consumer=?", (name, consumer))
    need(record is not None, "unknown_subscription")
    expected = record["cursor"] + 1
    need(serial == expected, "delivery_out_of_order", expected=expected)
    release = one(db, "SELECT revision,content FROM releases WHERE channel=? AND serial=?", (name, serial))
    need(release is not None, "release_unavailable")
    route_record = one(db, "SELECT cursor FROM subscriptions WHERE channel=? AND consumer=?", (route_name, consumer))
    need(route_record is not None, "unknown_subscription")
    pairing = one(db, "SELECT * FROM release_pairings WHERE channel=? AND serial=?", (name, serial))
    skips = []
    route_delivery = None
    effective = route_record["cursor"]
    if pairing is not None and pairing["route_channel"] == route_name:
        path = json.loads(pairing["field"])
        allowed = {encode(value) for value in json.loads(pairing["allowed"])}
        serials = _range(db, name, serial)
        if effective not in serials:
            reachable = [route_serial for route_serial in serials if route_serial > effective]
            need(reachable, "route_beyond_range", route=route_name, cursor=effective, frozen=serials)
            target = reachable[0]
            for crossed in range(effective + 1, target):
                content = one(db, "SELECT content FROM releases WHERE channel=? AND serial=?", (route_name, crossed))
                found, value = _field_value(json.loads(content["content"]), path)
                compatible = found and encode(value) in allowed
                skips.append({"serial": crossed, "reason": "not_selected" if compatible else "incompatible"})
            route_delivery = one(db, "SELECT revision,content FROM releases WHERE channel=? AND serial=?",
                                 (route_name, target))
            effective = target
    if route_delivery is not None:
        db.executemany("INSERT INTO pair_skips VALUES (?,?,?,?)",
                       [(route_name, consumer, skip["serial"], skip["reason"]) for skip in skips])
        db.execute("INSERT INTO deliveries VALUES (?,?,?,?)",
                   (route_name, consumer, effective, route_delivery["content"]))
        db.execute("UPDATE subscriptions SET cursor=? WHERE channel=? AND consumer=?",
                   (effective, route_name, consumer))
    db.execute("INSERT INTO deliveries VALUES (?,?,?,?)", (name, consumer, serial, release["content"]))
    db.execute("UPDATE subscriptions SET cursor=? WHERE channel=? AND consumer=?", (serial, name, consumer))
    result = {"status": "delivered", "channel": name, "serial": serial, "consumer": consumer,
              "revision": release["revision"], "fields": json.loads(release["content"]),
              "route": {"channel": route_name, "serial": effective, "delivered": route_delivery is not None},
              "skipped": skips}
    if route_delivery is not None:
        result["route"]["revision"] = route_delivery["revision"]
        result["route"]["fields"] = json.loads(route_delivery["content"])
    return result
