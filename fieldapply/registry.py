"""Publish immutable, equivalent wire views of canonical apply schemas."""

import json

from .store import many, one
from .validation import choices, encode, fields, identifier, need, sequence, unique

KINDS = ("string", "integer", "boolean", "string-list")


def record(db, contract):
    item = one(db, "SELECT * FROM schema_contracts WHERE contract=?", (contract,))
    need(item is not None, "unknown_contract", contract=contract)
    return item


def create_contract(db, data):
    fields(data, ("contract",))
    contract = identifier(data["contract"], "contract")
    need(one(db, "SELECT 1 FROM schema_contracts WHERE contract=?", (contract,)) is None,
         "contract_exists")
    db.execute("INSERT INTO schema_contracts VALUES (?, 'draft')", (contract,))
    return {"status": "draft", "contract": contract}


def _path(value):
    return [identifier(part, "wire_component") for part in sequence(value, "wire", 1, 5)]


def _shape(source):
    fields(source, ("scalars", "lists"))
    bindings = {}
    wires = []
    for item in sequence(source["scalars"], "scalars", high=80):
        fields(item, ("wire", "slot", "kind"))
        slot = identifier(item["slot"], "slot")
        wire = _path(item["wire"])
        name = f"scalar.{slot}"
        need(name not in bindings, "duplicate_slot", slot=slot)
        bindings[name] = {"slot": slot, "wire": wire, "kind": choices(item["kind"], KINDS, "kind")}
        wires.append(wire)
    for item in sequence(source["lists"], "lists", high=12):
        fields(item, ("wire", "slot", "key", "fields"))
        slot = identifier(item["slot"], "slot")
        wire = _path(item["wire"])
        key = identifier(item["key"], "key")
        name = f"list.{slot}"
        need(name not in bindings, "duplicate_slot", slot=slot)
        leaves = {}
        for leaf in sequence(item["fields"], "fields", 1, 30):
            fields(leaf, ("wire", "slot", "kind"))
            local = identifier(leaf["wire"], "field_wire")
            canonical = identifier(leaf["slot"], "field_slot")
            need(local != key and local not in leaves, "duplicate_entry_field", field=local)
            leaves[local] = {"slot": canonical, "kind": choices(leaf["kind"], KINDS, "kind")}
        unique([leaf["slot"] for leaf in leaves.values()], "entry_slots")
        bindings[name] = {"slot": slot, "wire": wire, "key": key, "fields": leaves}
        wires.append(wire)
    need(bool(bindings), "empty_schema")
    for i, left in enumerate(wires):
        for right in wires[i + 1:]:
            shorter = min(len(left), len(right))
            need(left[:shorter] != right[:shorter], "overlapping_wire_paths", paths=[left, right])
    return bindings


def _contract_shape(bindings):
    result = {}
    for name, item in bindings.items():
        if "fields" in item:
            result[name] = {leaf["slot"]: leaf["kind"] for leaf in item["fields"].values()}
        else:
            result[name] = item["kind"]
    return result


def _bindings(db, contract, view):
    return {row["slot"]: json.loads(row["binding"]) for row in many(
        db, "SELECT slot,binding FROM schema_bindings WHERE contract=? AND view=? ORDER BY slot", (contract, view))}


def add_view(db, data):
    fields(data, ("contract", "view", "shape"))
    contract = identifier(data["contract"], "contract")
    view = identifier(data["view"], "view")
    state = record(db, contract)["state"]
    need(state == "draft", "contract_sealed")
    need(one(db, "SELECT 1 FROM schema_views WHERE contract=? AND view=?", (contract, view)) is None,
         "view_exists")
    bindings = _shape(data["shape"])
    primary = one(db, "SELECT view FROM schema_views WHERE contract=? ORDER BY view LIMIT 1", (contract,))
    if primary:
        reference = _contract_shape(_bindings(db, contract, primary["view"]))
        actual = _contract_shape(bindings)
        mismatches = sorted(key for key in reference.keys() | actual.keys() if reference.get(key) != actual.get(key))
        need(not mismatches, "incompatible_view", slots=mismatches)
    db.execute("INSERT INTO schema_views VALUES (?,?)", (contract, view))
    db.executemany("INSERT INTO schema_bindings VALUES (?,?,?,?)",
                   [(contract, view, name, encode(item)) for name, item in bindings.items()])
    return {"status": "mapped", "contract": contract, "view": view, "slots": sorted(bindings)}


def seal(db, data):
    fields(data, ("contract",))
    contract = identifier(data["contract"], "contract")
    need(record(db, contract)["state"] == "draft", "contract_sealed")
    views = many(db, "SELECT view FROM schema_views WHERE contract=? ORDER BY view", (contract,))
    need(views, "no_views")
    db.execute("UPDATE schema_contracts SET state='sealed' WHERE contract=?", (contract,))
    return {"status": "sealed", "contract": contract, "views": [row["view"] for row in views]}


def view_for(db, contract, view):
    need(record(db, contract)["state"] == "sealed", "contract_unsealed", contract=contract)
    bindings = _bindings(db, contract, view)
    need(bindings, "unknown_view", view=view)
    return bindings


def canonical_path(db, contract, value):
    path = sequence(value, "canonical_path", 2, 4)
    kind = choices(path[0], ("scalar", "list"), "path_kind")
    need(len(path) == (2 if kind == "scalar" else 4), "invalid_canonical_path")
    for part in path[1:]:
        identifier(part, "path_component")
    view = one(db, "SELECT view FROM schema_views WHERE contract=? ORDER BY view LIMIT 1", (contract,))
    shape = _contract_shape(view_for(db, contract, view["view"]))
    slot = f"{kind}.{path[1]}"
    need(slot in shape and (kind == "scalar" or path[3] in shape[slot]),
         "unknown_canonical_path", path=path)
    return encode(path)
