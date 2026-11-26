"""Compare a model based on manager declarations with the materialized merge."""

import itertools
import json
import unittest

from fieldapply.apply import calculate
from fieldapply.objects import Leaf
from fieldapply.validation import Rejected


class MergeModel(unittest.TestCase):
    def test_partial_intent_matches_independent_per_manager_reference(self):
        paths = [json.dumps(["scalar", "count"]), json.dumps(["list", "units", "one", "image"])]
        options = [dict(zip(paths, row)) for row in itertools.product((None, 1, 2), repeat=2)]
        options = [{path: value for path, value in row.items() if value is not None} for row in options]
        for first, second, intent in itertools.product(options, repeat=3):
            if any(first[path] != second[path] for path in first.keys() & second.keys()):
                continue
            declarations = {"app": first, "ops": second}
            before = self.materialize(declarations)
            replacement = {"app": intent, "ops": second}
            with self.subTest(before=declarations, new=intent):
                try:
                    reference = self.materialize(replacement)
                except ValueError:
                    with self.assertRaises(Rejected) as error:
                        calculate(before, intent, "app", {})
                    self.assertEqual(error.exception.result["code"], "ownership_conflict")
                else:
                    self.assertEqual(calculate(before, intent, "app", {}), reference)

    @staticmethod
    def materialize(declarations):
        result = {}
        for manager, document in declarations.items():
            for path, value in document.items():
                if path in result and result[path].value != value:
                    raise ValueError(path)
                result.setdefault(path, Leaf(value)).owners.add(manager)
        return result
