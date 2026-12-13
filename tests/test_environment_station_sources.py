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
        self.client.lrange.return_value = []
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
        normalized = core._normalize_temperature_snapshot(snapshot, settings={"temperature_unit": "C"})
        temperature = next(row for row in normalized["readings"] if row["category"] == "temperature")
        self.assertEqual((temperature["value"], temperature["unit"]), (21.11, "C"))
        self.assertEqual((temperature["native_value"], temperature["native_unit"]), (70, "F"))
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

    def test_weather_underground_forecast_polls_separately_and_ui_and_voice_read_cache(self):
        core = self.core
        day = {"date": "2026-12-13", "condition": "Clear", "high_c": 20, "low_c": 10,
               "precip_chance": 0, "wind_kph": 10, "uv": 0}
        forecast = {"station_id": "KTEST01", "fetched_at": time.time(), "daily": [day],
                    "attribution": "Data provided by Weather Underground."}
        module = SimpleNamespace(
            fetch_daily_forecast=Mock(return_value=forecast), cached_daily_forecast=Mock(return_value=forecast),
            integration_status=Mock(return_value={"configured": True}),
        )
        self.modules["wunderground"] = module
        self.settings.update({"ENVIRONMENT_FORECAST_PROVIDER": "wunderground", "ENVIRONMENT_TEMPERATURE_UNIT": "C"})
        self.assertNotIn("wunderground", core._load_provider_snapshots(self.client))
        self.assertTrue(core._poll_enabled_integrations(self.client)["ok"])
        module.fetch_daily_forecast.assert_called_once_with()

        ui = core._environment_manager_ui({}, [], self.client, {})
        card = next(item for item in ui["item_forms"] if item["id"] == "forecast:wunderground")
        self.assertEqual([section["label"] for section in card["sections"]], ["Daily Forecast"])
        self.assertEqual(card["detail"], forecast["attribution"])
        row, = card["sections"][0]["fields"][0]["rows"]
        self.assertEqual(row["high"], "20 C")
        self.assertEqual(row["precip_chance"], "0%")
        self.assertEqual(row["snow"], "-")

        payload = {"settings": core._load_settings(self.client), "provider_snapshots": {}}
        report = core._hydra_forecast_payload({"date": day["date"], "units": "us"}, self.client, payload)
        self.assertTrue(report["ok"])
        self.assertEqual(report["forecast"]["daily"][0]["high"], "68 F")
        self.assertEqual(report["forecast"]["hourly"], [])
        self.assertIn("precipitation chance 0%", report["summary_for_user"])
        module.fetch_daily_forecast.assert_called_once_with()


    def test_workspace_keeps_forecast_details_charts_and_management_controls_reachable(self):
        core = self.core
        self.modules["ecowitt"] = SimpleNamespace()
        self.modules["wunderground"] = SimpleNamespace(fetch_daily_forecast=Mock())
        reading = {"key": "station_humidity", "label": "Humidity", "category": "humidity", "value": 60, "unit": "%", "display": "60%"}
        snapshots = {"wunderground": {"provider": "wunderground", "readings": [reading]}, "weather_api": {
            "provider": "weather_api", "raw": {"forecast": {"forecastday": [
                {"date": "2026-12-13", "day": {"condition": {"text": "Clear"}}},
            ]}},
        }}
        ui = core._environment_manager_ui(core._combined_snapshot(snapshots), [], self.client, snapshots)
        self.assertEqual([tab["label"] for tab in ui["manager_tabs"]], [
            "Overview", "Forecast", "Trends", "Sources", "Settings", "Add source",
        ])
        items = {item["id"]: item for item in ui["item_forms"]}
        picker = items["forecast:provider"]
        self.assertEqual(picker["save_action"], "environment_save_settings")
        self.assertEqual([row["value"] for row in picker["fields"][0]["options"]], ["weather_api", "wunderground"])
        self.assertEqual(items["forecast:weather_api"]["run_action"], "environment_poll_forecast")
        daily_field = items["forecast:weather_api"]["sections"][0]["fields"][0]
        self.assertEqual(daily_field["presentation"], "weather_days")
        self.assertEqual(daily_field["rows"][0]["day"], "Sun")
        self.assertEqual(daily_field["rows"][0]["date"], "2026-12-13")
        self.assertIn("wind", {column["key"] for column in daily_field["columns"]})
        self.assertTrue(ui["workspace"]["screens"]["trends"]["compact_list"])
        details = items["forecast:weatherapi_details"]
        self.assertEqual({field["key"] for section in details["sections"] for field in section["fields"]}, {
            "weatherapi_hourly_forecast", "weatherapi_air_quality", "weatherapi_alerts",
        })
        self.assertIn("forecast:weather_api:cards", items)
        self.assertIn("overview:forecast_preview", items)
        trend_items = [row for row in items.values() if row["group"] == "trend"]
        self.assertEqual(len(trend_items), 12)
        self.assertTrue(all(len(row["fields"]) == 1 for row in trend_items))
        self.assertIn("trend:ecowitt:lightning_num", items)
        self.assertIn("trend:wunderground:station_humidity", items)
        self.assertEqual(items["source:runtime"]["run_action"], "environment_poll_integrations")
        self.assertEqual(items["source:discovery"]["run_action"], "environment_discover_sensors")
        retention = items["settings:retention"]
        self.assertEqual(retention["run_action"], "environment_clear_history")
        self.assertEqual({field["key"] for field in retention["sections"][0]["fields"]}, {
            "ENVIRONMENT_INTEGRATION_POLL_SECONDS", "ENVIRONMENT_HISTORY_LIMIT", "ENVIRONMENT_STALE_AFTER_MINUTES",
        })

    def test_overview_uses_selected_observation_units_and_source_separately_from_forecast(self):
        core = self.core
        epoch = time.time() - 90
        self.settings.update({
            "ENVIRONMENT_CURRENT_CONDITION_LIVE_SOURCE": "provider:wunderground",
            "ENVIRONMENT_TEMPERATURE_UNIT": "F",
        })
        snapshots = {
            "wunderground": {"provider": "wunderground", "sample_time": epoch, "readings": [
                {"key": "station_temp", "category": "temperature", "label": "Station temperature", "value": 52,
                 "display": "52 F", "unit": "F", "area": "Outside"},
                {"key": "station_humidity", "category": "humidity", "label": "Station humidity", "value": 59,
                 "display": "59%", "unit": "%", "area": "Outside"},
            ]},
            "weather_api": {"provider": "weather_api", "sample_time": time.time(), "readings": [
                {"key": "tempf", "category": "temperature", "label": "Forecast service temperature", "value": 80,
                 "display": "80 F", "unit": "F", "area": "Forecast"},
                {"key": "weather_api_condition", "category": "condition", "label": "Weather service condition",
                 "value": "Partly cloudy", "display": "Partly cloudy", "area": "Forecast"},
            ]},
        }
        with patch.object(core, "_load_provider_snapshots", return_value=snapshots):
            payload = core.get_htmlui_tab_data(redis_client=self.client)
        stats = {row["label"]: row["value"] for row in payload["stats"]}
        self.assertEqual(stats["Outdoor Temp"], "52 F")
        self.assertEqual(stats["Humidity"], "59%")
        self.assertEqual(stats["Current readings"], "Weather Underground")
        self.assertEqual(stats["Condition"], "Partly cloudy")
        self.assertEqual(stats["Forecast provider"], "WeatherAPI.com")
        self.assertEqual(stats["Last Sample"], core._age_label(epoch))
        items = {item["id"]: item for item in payload["ui"]["item_forms"]}
        self.assertFalse(items["overview:room_preview"]["fields"][0]["rows"])
        self.assertTrue(items["overview:areas"]["sections"][0]["fields"][0]["rows"])

        self.assertEqual(payload["ui"]["workspace"], core.CORE_WORKSPACE)
        self.assertFalse(payload["ui"].get("stats_refresh_button"))
        preview = items["overview:forecast_preview"]["fields"][0]
        self.assertEqual(preview["columns"][0], {"key": "day", "label": "Day"})

        with patch.object(core, "_load_provider_snapshots", return_value={"wunderground": snapshots["wunderground"]}):
            station_payload = core.get_htmlui_tab_data(redis_client=self.client)
        station_stats = {row["label"]: row["value"] for row in station_payload["stats"]}
        self.assertEqual(station_stats["Condition"], "Station readings")
        self.assertEqual(station_stats["Outdoor Temp"], "52 F")


if __name__ == "__main__":
    unittest.main()
