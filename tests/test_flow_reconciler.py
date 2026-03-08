from __future__ import annotations

import importlib.util
import sys
import unittest
from pathlib import Path


def load_module(module_name: str, module_path: Path):
    spec = importlib.util.spec_from_file_location(module_name, module_path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Unable to load module from {module_path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


ROOT_DIR = Path(__file__).resolve().parents[1]
BOOTSTRAP_DIR = ROOT_DIR / "nifi" / "bootstrap"
sys.path.insert(0, str(BOOTSTRAP_DIR))
FLOW_RECONCILER = load_module(
    "flow_reconciler_under_test", BOOTSTRAP_DIR / "flow_reconciler.py"
)


class FlowReconcilerTests(unittest.TestCase):
    def test_resolve_descriptor_key_is_alias_tolerant(self):
        descriptors = {
            "Database Connection Pooling Service": {},
            "Record Reader": {},
            "Statement Type": {},
        }
        resolved = FLOW_RECONCILER.resolve_descriptor_key(
            descriptors, ["database connection pooling service"]
        )
        self.assertEqual(resolved, "Database Connection Pooling Service")

    def test_resolve_allowable_value_accepts_display_or_value_alias(self):
        descriptor = {
            "allowableValues": [
                {
                    "allowableValue": {
                        "displayName": "Infer Schema",
                        "value": "infer-schema",
                    }
                },
                {
                    "allowableValue": {
                        "displayName": "Use 'Schema Name' Property",
                        "value": "schema-name",
                    }
                },
            ]
        }
        resolved_from_display = FLOW_RECONCILER.resolve_allowable_value(
            descriptor, ["Infer Schema"]
        )
        resolved_from_value = FLOW_RECONCILER.resolve_allowable_value(
            descriptor, ["infer-schema"]
        )
        self.assertEqual(resolved_from_display, "infer-schema")
        self.assertEqual(resolved_from_value, "infer-schema")

    def test_controller_service_transition_helper(self):
        self.assertTrue(
            FLOW_RECONCILER.is_controller_service_transitionally_desired(
                "ENABLING", "ENABLED"
            )
        )
        self.assertTrue(
            FLOW_RECONCILER.is_controller_service_transitionally_desired(
                "DISABLING", "DISABLED"
            )
        )
        self.assertFalse(
            FLOW_RECONCILER.is_controller_service_transitionally_desired(
                "DISABLED", "ENABLED"
            )
        )

    def test_plan_connection_reconciliation_is_idempotent_for_desired_link(self):
        connections = [
            {
                "id": "c1",
                "component": {
                    "source": {"id": "listen"},
                    "destination": {"id": "sink"},
                    "selectedRelationships": ["success"],
                },
            }
        ]
        to_delete, should_create = FLOW_RECONCILER.plan_connection_reconciliation(
            connections=connections,
            source_id="listen",
            destination_id="sink",
            relationship="success",
        )
        self.assertEqual(to_delete, [])
        self.assertFalse(should_create)

    def test_plan_connection_reconciliation_replaces_wrong_destination(self):
        connections = [
            {
                "id": "legacy",
                "component": {
                    "source": {"id": "listen"},
                    "destination": {"id": "old-sink"},
                    "selectedRelationships": ["success"],
                },
            }
        ]
        to_delete, should_create = FLOW_RECONCILER.plan_connection_reconciliation(
            connections=connections,
            source_id="listen",
            destination_id="new-sink",
            relationship="success",
        )
        self.assertEqual(to_delete, ["legacy"])
        self.assertTrue(should_create)


if __name__ == "__main__":
    unittest.main()
