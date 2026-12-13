from __future__ import annotations

import json
import time
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

from test_weather_location_sources import load_environment_core


class EnvironmentStationSourcesTests(unittest.TestCase):
    def setUp(self):
        self.core = load_environment_core()
        self.settings = {}
        self.values = {}
        self.client = Mock()
        self.client.hgetall.side_effect = lambda key: dict(self.settings) if key == self.core.SETTINGS_KEY else {}
        self.client.hset.side_effect = lambda key, field, value: self.settings.update({field: value})
        self.client.get.side_effect = self.values.get
        self.client.set.side_effect = self.values.__setitem__
        self.modules = {}
        self.core.integration_store_module.integration_module = lambda name, **kwargs: self.modules.get(name)
        self.core.integration_store_module.get_integration_enabled = self.modules.__contains__

    def test_linked_weather_underground_can_be_added_without_sensor_discovery(self):
        core = self.core
        epoch = int(time.time()) - 60
        station = SimpleNamespace(
            read_integration_settings=Mock(return_value={"api_key": "secret", "station_id": "KTEST01"}),
            integration_devices=Mock(return_value={"devices": [{
                "id": "KTEST01", "name": "Weather Underground KTEST01", "type": "sensor", "area": "Outside",
                "capabilities": ["temperature", "wind_speed"],
                "details": {"temperature": 70, "temperature_unit": "°F", "wind_speed": 4, "observed_at": epoch},
            }]}),
        )
        self.modules["wunderground"] = station
        candidate, = core._available_sensor_candidates([])
        ui = core._environment_manager_ui({}, [], self.client, {})
        self.assertIn(candidate["key"], [option["value"] for option in ui["add_form"]["fields"][0]["options"]])
        self.assertNotIn("secret", json.dumps(candidate))
        self.assertEqual(candidate["key"], "wunderground:sensor:KTEST01:sensor")
        self.assertEqual(core._candidate_options([candidate], [])[0]["value"], candidate["key"])
        station.integration_devices.assert_not_called()

        added = core._add_sensor_source({"sensor_key": candidate["key"]}, self.client)
        self.assertEqual(added["source"]["provider"], "wunderground")
        with (
            patch.object(core, "_registry_devices_for_provider", side_effect=AssertionError("stale registry")),
            patch.object(core, "_store_snapshot") as store,
        ):
            self.assertTrue(core._poll_enabled_integrations(self.client)["ok"])
        snapshot = store.call_args.args[0]
        self.assertEqual(snapshot["sample_time"], epoch)
        self.assertEqual({row["category"]: row["value"] for row in snapshot["readings"]}, {"temperature": 70, "wind": 4})
        self.values[core._provider_latest_key("wunderground")] = json.dumps(snapshot)
        self.values[core.LATEST_KEY] = json.dumps(snapshot)
        snapshots = core._load_provider_snapshots(self.client)
        self.assertEqual(core._display_snapshot_for_source(core.AUTOMATIC_SOURCE, {}, snapshots, [candidate])["provider"], "wunderground")
        core._remove_sensor_source({"id": f"source:{candidate['key']}"}, self.client)
        self.assertEqual(core._load_provider_snapshots(self.client), {})

    def test_ecowitt_removal_ignores_subsequent_uploads_and_preserves_history(self):
        core = self.core
        self.modules["ecowitt"] = SimpleNamespace()
        snapshot = {"provider": "ecowitt", "source_id": "ecowitt:station", "readings": []}
        for key in (core.LATEST_KEY, core.LATEST_ECOWITT_KEY):
            self.values[key] = json.dumps(snapshot)
        self.values[core.HISTORY_KEY] = "existing history"
        self.settings["ENVIRONMENT_CURRENT_CONDITION_LIVE_SOURCE"] = "provider:ecowitt"
        snapshots = core._load_provider_snapshots(self.client)
        self.assertIn("ecowitt", snapshots)
        ui = core._environment_manager_ui({}, [], self.client, snapshots)
        station = next(item for item in ui["item_forms"] if item["id"] == f"source:{core.ECOWITT_SOURCE_KEY}")
        self.assertEqual(station["remove_action"], "environment_remove_sensor_source")

        removed = core._remove_sensor_source({"id": f"source:{core.ECOWITT_SOURCE_KEY}"}, self.client)
        self.assertTrue(removed["ok"])
        self.values[core.LATEST_ECOWITT_KEY] = json.dumps({**snapshot, "received_at": time.time()})
        snapshots = core._load_provider_snapshots(self.client)
        self.assertNotIn("ecowitt", snapshots)
        ui = core._environment_manager_ui({}, [], self.client, snapshots)
        self.assertNotIn(station["id"], {item["id"] for item in ui["item_forms"]})
        self.assertIn(core.ECOWITT_SOURCE_KEY, [option["value"] for option in ui["add_form"]["fields"][0]["options"]])
        options = core._environment_display_source_options(snapshots, [], include_condition_only=False)
        self.assertEqual(core._display_source_value("provider:ecowitt", options), core.AUTOMATIC_SOURCE)
        self.assertEqual(self.values[core.HISTORY_KEY], "existing history")

        self.assertTrue(core._add_sensor_source({"sensor_key": core.ECOWITT_SOURCE_KEY}, self.client)["ok"])
        self.assertIn("ecowitt", core._load_provider_snapshots(self.client))
        self.modules.pop("ecowitt")
        self.assertEqual(core._load_provider_snapshots(self.client), {})
        self.assertFalse(core._available_sensor_candidates([]))


if __name__ == "__main__":
    unittest.main()
