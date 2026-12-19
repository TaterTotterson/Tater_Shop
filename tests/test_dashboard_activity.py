"""Regression tests for the local activity used by the Tater dashboard."""

import ast
import calendar
import time
from datetime import datetime
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from tests.test_memory_core_continuity import MemoryRedis
from tests.test_memory_core_history_cursor import _history_row, _load_memory_core


def helper(filename, name, **context):
    """Load a single helper without starting a scheduler or feed service."""
    path = Path(__file__).resolve().parents[1] / "cores" / filename
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    node = next(n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef) and n.name == name)
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(path), "exec"), context)
    return context[name]


class DashboardActivityTests(unittest.TestCase):
    def test_scheduler_totals_roll_over_without_recording_task_details(self):
        store = MemoryRedis()
        clock = Mock()
        clock.now.return_value = datetime(2026, 1, 1, 19)
        attempt = helper("ai_task_core.py", "_dashboard_attempt", redis_client=store,
                         datetime=clock, logger=Mock())
        attempt(False)
        attempt(True)
        attempt(True)
        self.assertEqual(store.hgetall("ai_task:dashboard"),
                         {"day": "2026-01-01", "completed": "2", "failed": "1"})
        clock.now.return_value = datetime(2026, 1, 2, 1)
        attempt(True)
        self.assertEqual(store.hgetall("ai_task:dashboard"),
                         {"day": "2026-01-02", "completed": "1", "failed": "0"})

    def test_daily_roundup_backfills_deduplicates_and_expires_at_local_midnight(self):
        context = dict(json=json, hashlib=hashlib, calendar=calendar, time=time, _RSS_RUNTIME_KEY="rss:runtime")
        extract = helper("rss_core.py", "_dashboard_entries", **context)
        headlines = helper("rss_core.py", "_dashboard_headlines", **context)
        manager = SimpleNamespace(redis=Mock())
        manager.redis.hget.return_value = None
        url = "https://example.invalid/feed?token=private"
        feeds = {url: {"enabled": True}}
        now = datetime(2026, 1, 2, 12).timestamp()
        start = datetime(2026, 1, 2, 0).timestamp()
        parsed = SimpleNamespace(feed={"title": "Daily News"}, entries=[
            {"title": title, "published_parsed": time.gmtime(ts), "link": url + title}
            for title, ts in [("Old", start - 1), ("Opening day", start), ("Latest", now - 1),
                              ("Future", now + 5000), ("Latest", now - 1)]])
        fresh = list(extract(url, parsed, now))
        first = headlines(manager, feeds, fresh, now)
        self.assertNotIn("private", first)
        self.assertEqual([r["title"] for r in json.loads(first)], ["Latest", "Opening day"])
        manager.redis.hget.return_value = first
        self.assertEqual(first, headlines(manager, feeds, fresh, now + 60))
        self.assertEqual(first, headlines(manager, feeds, [], now + 120))
        self.assertEqual(json.loads(headlines(manager, feeds, [], start + 86400)), [])
        feeds[url]["enabled"] = False
        self.assertEqual(json.loads(headlines(manager, feeds, [], now + 60)), [])

    def test_memory_distinguishes_addition_revision_and_retirement(self):
        store = MemoryRedis()
        module = _load_memory_core(store)
        key = "tater:channel:room-1:history"
        observation = {"user_id": "fred", "candidate_key": "favorite_color", "confidence": 0.99}

        def run(index, value):
            store.lists.setdefault(key, []).append(_history_row(index))
            result = {"room": [], "room_removals": [], "user": [], "user_removals": []}
            if value:
                result["user"] = [dict(observation, value=value, explicit_correction=index > 1)]
            else:
                result["user_removals"] = [observation]
            with patch.object(module, "_llm_extract_observations", return_value=result):
                counts = module._process_scope(llm_client=object(), platform="discord", history_key=key,
                                               scope_id="room-1", settings={"use_people_identities": False})
            return counts["added_facts"], counts["revised_facts"], counts["retired_facts"]

        self.assertEqual(run(1, "Blue"), (1, 0, 0))
        self.assertEqual(run(2, "Green"), (0, 1, 0))
        self.assertEqual(run(3, None), (0, 0, 1))
