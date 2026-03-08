from __future__ import annotations

import importlib.util
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch


def load_module(module_name: str, module_path: Path):
    spec = importlib.util.spec_from_file_location(module_name, module_path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Unable to load module from {module_path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


ROOT_DIR = Path(__file__).resolve().parents[1]
APP_MAIN = load_module("app_main", ROOT_DIR / "app" / "main.py")


class AppMainTests(unittest.TestCase):
    def test_build_records_maps_fields_and_filters_invalid(self):
        changes = [
            {
                "rcid": 1001,
                "pageid": 10,
                "revid": 11,
                "old_revid": 9,
                "type": "edit",
                "title": "Example",
                "ns": 0,
                "user": "Alice",
                "comment": "updated",
                "timestamp": "2026-03-08T00:00:00Z",
                "oldlen": 100,
                "newlen": 110,
                "bot": "",
            },
            {"rcid": None, "title": "Invalid"},
        ]

        records = APP_MAIN.build_records(changes)
        self.assertEqual(len(records), 1)
        record = records[0]
        self.assertEqual(record["rcid"], 1001)
        self.assertEqual(record["title"], "Example")
        self.assertTrue(record["is_bot"])
        self.assertFalse(record["is_minor"])
        self.assertIn('"rcid":1001', record["raw"])

    def test_cursor_roundtrip(self):
        with tempfile.TemporaryDirectory() as tmp_dir:
            path = Path(tmp_dir) / "state.json"
            self.assertIsNone(APP_MAIN.load_cursor(path))
            APP_MAIN.save_cursor(path, 777)
            self.assertEqual(APP_MAIN.load_cursor(path), 777)

    def test_fetch_new_changes_respects_last_rcid(self):
        config = APP_MAIN.WorkerConfig(
            wiki_lang="en",
            poll_interval_seconds=30,
            recent_changes_limit=2,
            max_pages_per_poll=3,
            run_once=False,
            wikimedia_user_agent="test-agent",
            nifi_ingest_url="http://nifi:9080/wiki-recent-changes",
            state_file_path=Path("/tmp/state.json"),
        )
        pages = [
            (
                [
                    {"rcid": 103, "title": "A"},
                    {"rcid": 102, "title": "B"},
                ],
                "next-token",
            ),
            (
                [
                    {"rcid": 101, "title": "C"},
                    {"rcid": 100, "title": "D"},
                ],
                None,
            ),
        ]
        with patch.object(APP_MAIN, "fetch_recent_changes_page", side_effect=pages):
            new_changes, max_seen = APP_MAIN.fetch_new_changes(
                session=MagicMock(),
                config=config,
                last_rcid=101,
            )

        self.assertEqual([item["rcid"] for item in new_changes], [103, 102])
        self.assertEqual(max_seen, 103)


if __name__ == "__main__":
    unittest.main()
