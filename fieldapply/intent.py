"""Translate a structured partial declaration into canonical keyed leaves."""

from .validation import boolean, encode, identifier, need, number, sequence, text, unique


def _value(kind, value):
    if kind == "integer":
        return number(value, "field_value", -(2**31), 2**31 - 1)
    if kind == "boolean":
        return boolean(value, "field_value")
    if kind == "string":
        return text(value, "field_value")
    return [text(item, "field_value") for item in sequence(value, "field_value", high=64)]


def _entry(binding, value):
    names = binding["fields"]
    identity = binding["key"]
    found, leaves = set(), {}
    for entry in sequence(value, "keyed_list", high=64):
        need(isinstance(entry, dict) and identity in entry, "missing_entry_identity", key=identity)
        key = identifier(entry[identity], identity)
        need(key not in found, "duplicate_entry_identity", key=key)
        found.add(key)
        unknown = sorted(set(entry) - names.keys() - {identity})
        need(not unknown, "unknown_entry_fields", fields=unknown)
        need(len(entry) > 1, "empty_entry", key=key)
        for wire in sorted(set(entry) - {identity}):
            field = names[wire]
            path = encode(["list", binding["slot"], key, field["slot"]])
            leaves[path] = _value(field["kind"], entry[wire])
    return leaves


def normalize(bindings, document):
    tree = {}
    for binding in bindings.values():
        branch = tree
        for component in binding["wire"][:-1]:
            branch = branch.setdefault(component, {})
        branch[binding["wire"][-1]] = binding
    return _walk(tree, document, [])


def _walk(tree, document, prefix):
    need(isinstance(document, dict), "expected_document_object", path=prefix)
    extras = sorted(document.keys() - tree.keys())
    need(not extras, "unknown_document_fields", path=prefix, fields=extras)
    output = {}
    for name, value in document.items():
        binding = tree[name]
        if "wire" not in binding or not isinstance(binding["wire"], list):
            output.update(_walk(binding, value, [*prefix, name]))
        elif "fields" in binding:
            output.update(_entry(binding, value))
        else:
            output[encode(["scalar", binding["slot"]])] = _value(binding["kind"], value)
    return output
