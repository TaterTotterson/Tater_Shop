from __future__ import annotations

import asyncio
import importlib.util
import json
import sys
import time
import types
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from urllib.parse import unquote
from unittest.mock import Mock, patch


SHOP_ROOT = Path(__file__).resolve().parents[1]


def _load_module(path: Path, module_name: str, stubs: dict[str, types.ModuleType]):
    previous = {name: sys.modules.get(name) for name in stubs}
    sys.modules.update(stubs)
    try:
        spec = importlib.util.spec_from_file_location(module_name, path)
        if spec is None or spec.loader is None:
            raise RuntimeError(f"Could not load {path}")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module
    finally:
        for name, old_module in previous.items():
            if old_module is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = old_module


def _tateros_stub() -> types.ModuleType:
    integration_store = types.SimpleNamespace(integration_module=lambda _integration_id: None)
    module = types.ModuleType("tateros")
    module.integration_store = integration_store
    return module


def load_weather_forecast():
    dotenv = types.ModuleType("dotenv")
    dotenv.load_dotenv = lambda: None

    verba_base = types.ModuleType("verba_base")
    verba_base.ToolVerba = object

    helpers = types.ModuleType("helpers")
    async def llm_structured_chat(client, *, messages, **kwargs):
        return await client.chat(messages=messages, **kwargs)

    helpers.get_tater_name = lambda: ("Tater", "")
    helpers.llm_structured_chat = llm_structured_chat

    diagnostics = types.ModuleType("verba_diagnostics")
    diagnostics.needs_from_diagnosis = lambda *_args, **_kwargs: []

    result = types.ModuleType("verba_result")
    result.action_failure = lambda **kwargs: {"ok": False, **kwargs}
    result.action_success = lambda **kwargs: {"ok": True, **kwargs}

    return _load_module(
        SHOP_ROOT / "verba" / "weather_forecast.py",
        "weather_forecast_location_test_module",
        {
            "dotenv": dotenv,
            "verba_base": verba_base,
            "helpers": helpers,
            "tateros": _tateros_stub(),
            "verba_diagnostics": diagnostics,
            "verba_result": result,
        },
    )


def load_environment_core():
    helpers = types.ModuleType("helpers")
    async def llm_structured_chat(client, *, messages, **kwargs):
        return await client.chat(messages=messages, **kwargs)

    helpers.extract_json = lambda value: str(value or "")
    helpers.llm_structured_chat = llm_structured_chat
    helpers.redis_client = None
    return _load_module(
        SHOP_ROOT / "cores" / "environment_core.py",
        "environment_core_weather_source_test_module",
        {"helpers": helpers, "tateros": _tateros_stub()},
    )


def _reading(
    *,
    key: str,
    label: str,
    category: str,
    value: object,
    display: str,
    provider: str,
    provider_label: str,
    source_name: str,
    area: str,
) -> dict[str, object]:
    return {
        "key": key,
        "label": label,
        "category": category,
        "value": value,
        "display": display,
        "provider": provider,
        "provider_label": provider_label,
        "source_id": f"{provider}:test",
        "source_name": source_name,
        "area": area,
    }


class FakeLLM:
    def __init__(self, *responses: object) -> None:
        self.responses = list(responses)
        self.calls: list[dict[str, object]] = []

    async def chat(self, **kwargs):
        self.calls.append(kwargs)
        if not self.responses:
            raise RuntimeError("No fake AI response remains")
        response = self.responses.pop(0)
        if isinstance(response, Exception):
            raise response
        content = response if isinstance(response, str) else json.dumps(response)
        return {"message": {"content": content}}


def _weather_settings() -> dict[str, object]:
    return {
        "WEATHERAPI_KEY": "test-weather-api-key",
        "DEFAULT_LOCATION": "60614",
        "DEFAULT_DAYS": 3,
        "DEFAULT_UNITS": "us",
        "INCLUDE_AQI": False,
        "INCLUDE_POLLEN": False,
        "INCLUDE_ALERTS": False,
        "SHOW_HOURLY_PEEK": 0,
        "MAX_RESPONSE_CHARS": 650,
        "TIMEOUT_SECONDS": 12,
    }


def _weather_intent(**overrides: object) -> dict[str, object]:
    intent: dict[str, object] = {
        "request_type": "current",
        "measurement": "temperature",
        "location_scope": "local_outdoor",
        "location": None,
        "area": None,
        "sensor": None,
        "provider": None,
        "date": None,
        "day": "current",
        "days": 1,
        "hours": 0,
        "units": "us",
        "temperature_focus": "current",
    }
    intent.update(overrides)
    return intent


class WeatherForecastLocationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.module = load_weather_forecast()
        cls.plugin = cls.module.WeatherForecastPlugin()

    def test_ai_interprets_local_and_named_place_scopes(self) -> None:
        local_llm = FakeLLM(_weather_intent())
        local = asyncio.run(
            self.plugin._interpret_weather_request_ai(
                request_text="What is the temperature outside?",
                args={},
                settings=_weather_settings(),
                llm_client=local_llm,
            )
        )
        self.assertEqual(local["location_scope"], "local_outdoor")
        self.assertIsNone(local["location"])

        named_llm = FakeLLM(
            _weather_intent(location_scope="named_place", location="São Paulo")
        )
        named = asyncio.run(
            self.plugin._interpret_weather_request_ai(
                request_text="What is the temperature in São Paulo?",
                args={},
                settings=_weather_settings(),
                llm_client=named_llm,
            )
        )
        self.assertEqual(named["location_scope"], "named_place")
        self.assertEqual(named["location"], "São Paulo")

    def test_ai_is_required_and_invalid_output_does_not_fall_back(self) -> None:
        with self.assertRaises(self.module.WeatherIntentError):
            asyncio.run(
                self.plugin._interpret_weather_request_ai(
                    request_text="What is the temperature in Chicago?",
                    args={},
                    settings=_weather_settings(),
                    llm_client=None,
                )
            )
        with self.assertRaises(self.module.WeatherIntentError):
            asyncio.run(
                self.plugin._interpret_weather_request_ai(
                    request_text="What is the temperature in Chicago?",
                    args={},
                    settings=_weather_settings(),
                    llm_client=FakeLLM("not json"),
                )
            )

    def test_optional_forecast_windows_accept_null_and_use_defaults(self) -> None:
        llm = FakeLLM(_weather_intent(days=None, hours=None))
        intent = asyncio.run(
            self.plugin._interpret_weather_request_ai(
                request_text="What's the weather tomorrow?",
                args={},
                settings=_weather_settings(),
                llm_client=llm,
            )
        )

        self.assertEqual(intent["days"], 3)
        self.assertEqual(intent["hours"], 0)
        schema = llm.calls[0]["schema"]
        self.assertEqual(schema["properties"]["days"]["type"], ["integer", "null"])
        self.assertEqual(schema["properties"]["hours"]["type"], ["integer", "null"])

    def test_ai_interpretation_logs_the_underlying_failure(self) -> None:
        with self.assertLogs("weather_forecast", level="WARNING") as captured:
            with self.assertRaises(self.module.WeatherIntentError):
                asyncio.run(
                    self.plugin._interpret_weather_request_ai(
                        request_text="What's the weather tomorrow?",
                        args={},
                        settings=_weather_settings(),
                        llm_client=FakeLLM(RuntimeError("structured output rejected")),
                    )
                )

        self.assertIn("RuntimeError: structured output rejected", "\n".join(captured.output))

    def test_question_punctuation_and_mentions_use_the_ai_location(self) -> None:
        calls: list[dict[str, object]] = []

        def fake_fetch(**kwargs):
            calls.append(kwargs)
            return {
                "location": {"name": "Chicago", "region": "Illinois", "country": "United States"},
                "current": {
                    "temp_f": 70,
                    "temp_c": 21.1,
                    "feelslike_f": 70,
                    "feelslike_c": 21.1,
                    "wind_mph": 4,
                    "wind_kph": 6.4,
                    "humidity": 50,
                    "condition": {"text": "Clear"},
                },
                "forecast": {"forecastday": []},
            }, None

        old_settings = self.module.read_weatherapi_settings
        old_fetch = self.module.fetch_weatherapi_forecast
        self.module.read_weatherapi_settings = lambda: _weather_settings()
        self.module.fetch_weatherapi_forecast = fake_fetch
        try:
            llm = FakeLLM(
                _weather_intent(location_scope="named_place", location="Chicago"),
                "The temperature in Chicago is 70°F.",
            )
            answer = asyncio.run(
                self.plugin._get_weather_text(
                    {"request": "<@12345> What is the temperature in Chicago?", "units": "us"},
                    llm,
                )
            )
        finally:
            self.module.read_weatherapi_settings = old_settings
            self.module.fetch_weatherapi_forecast = old_fetch
        self.assertEqual(calls[0]["location"], "Chicago")
        self.assertEqual(answer, "The temperature in Chicago is 70°F.")
        self.assertEqual(len(llm.calls), 2)

    def test_tool_guidance_reserves_location_overrides_for_real_places(self) -> None:
        guidance = " ".join(
            (self.plugin.description, self.plugin.when_to_use, self.plugin.usage)
        ).lower()
        self.assertIn("ai", guidance)
        self.assertIn("outside", guidance)
        self.assertIn("geographic place", guidance)
        self.assertIn("regex", guidance)
        self.assertIn("current weather conditions and forecasts", guidance)
        self.assertIn("air quality", guidance)
        self.assertNotIn("environment core", guidance)
        self.assertNotIn("temperature status", guidance)


class WeatherUndergroundSourceTests(unittest.TestCase):
    def test_weather_verba_reads_a_local_station_without_weatherapi(self) -> None:
        module = load_weather_forecast()
        station = types.SimpleNamespace(
            integration_status=lambda: {"configured": True},
            fetch_current_observation=Mock(return_value={
                "station_id": "KTEST01",
                "attribution": "Data provided by Weather Underground.",
                "readings": {"temperature": {"label": "Temperature", "value": 20.3, "unit": "°C"}},
            }),
        )
        module.integration_store_module.integration_module = lambda provider: station if provider == "wunderground" else None

        answer = asyncio.run(module.verba._get_weather_text(
            {"request": "How warm is it outside?", "units": "metric"},
            FakeLLM(_weather_intent()),
        ))

        station.fetch_current_observation.assert_called_once_with(units="metric")
        self.assertIn("20.3 °C", answer)
        self.assertIn("Data provided by Weather Underground.", answer)

    def test_forecasts_and_named_places_skip_the_station(self) -> None:
        module = load_weather_forecast()
        station = types.SimpleNamespace(
            integration_status=lambda: {"configured": True},
            fetch_current_observation=Mock(),
        )
        module.integration_store_module.integration_module = lambda provider: station if provider == "wunderground" else None
        for intent in (
            _weather_intent(request_type="forecast", day="tomorrow"),
            _weather_intent(location_scope="named_place", location="Chicago"),
        ):
            response = asyncio.run(module.verba._get_weather_text({"request": "Weather?"}, FakeLLM(intent)))
            self.assertIn("WeatherAPI.com is not configured", response)
        station.fetch_current_observation.assert_not_called()

    def test_environment_core_polls_a_selected_station_without_weatherapi(self) -> None:
        core = load_environment_core()
        epoch = int(time.time()) - 60
        device = {
            "integration_id": "wunderground",
            "id": "KTEST01",
            "type": "sensor",
            "name": "Weather Underground KTEST01",
            "area": "Outside",
            "capabilities": ["temperature", "humidity", "pressure", "wind_speed", "precipitation_rate"],
            "details": {
                "temperature": 20,
                "temperature_unit": "°C",
                "humidity": 52,
                "pressure": 1011,
                "pressure_unit": "hPa",
                "wind_speed": 0,
                "wind_speed_unit": "km/h",
                "precipitation_rate": 0,
                "precipitation_rate_unit": "mm/h",
                "observed_at": epoch,
            },
        }
        with patch.object(core, "_registry_devices_for_provider", return_value=[device]):
            selection, = core._discover_generic_integration_candidates()
            core.integration_store_module.get_integration_enabled = lambda provider: provider == "wunderground"
            with (
                patch.object(core, "_load_selected_sensors", return_value=[selection]),
                patch.object(core, "_weather_api_configured", return_value=(False, "")),
                patch.object(core, "_store_snapshot") as store,
                patch.object(core, "time", wraps=core.time) as clock,
            ):
                stop = types.SimpleNamespace(is_set=Mock(side_effect=[False, True]))
                clock.sleep = Mock()
                core.run(stop)

        store.assert_called_once()
        snapshot = store.call_args.args[0]
        self.assertEqual(snapshot["sample_time"], epoch)
        rows = {row["category"]: row for row in snapshot["readings"]}
        self.assertEqual((rows["wind"]["value"], rows["wind"]["unit"]), (0, "km/h"))
        self.assertEqual((rows["rain"]["value"], rows["rain"]["unit"]), (0, "mm/h"))
        self.assertEqual(rows["pressure"]["unit"], "hPa")
        self.assertEqual(rows["temperature"]["provider_label"], "Weather Underground")


class EnvironmentKernelCurrentSourceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.core = load_environment_core()

    def _payload(self) -> dict[str, object]:
        now = time.time()
        ecowitt = {
            "provider": "ecowitt",
            "model": "Backyard Station",
            "received_at": now,
            "sample_time": now,
            "readings": [
                _reading(
                    key="tempf",
                    label="Outdoor Temperature",
                    category="temperature",
                    value=105,
                    display="105 °F",
                    provider="ecowitt",
                    provider_label="Ecowitt",
                    source_name="Backyard Station",
                    area="Outside",
                ),
                _reading(
                    key="tempinf",
                    label="Indoor Temperature",
                    category="temperature",
                    value=72,
                    display="72 °F",
                    provider="ecowitt",
                    provider_label="Ecowitt",
                    source_name="Backyard Station",
                    area="Inside",
                ),
                _reading(
                    key="humidity",
                    label="Outdoor Humidity",
                    category="humidity",
                    value=20,
                    display="20%",
                    provider="ecowitt",
                    provider_label="Ecowitt",
                    source_name="Backyard Station",
                    area="Outside",
                ),
            ],
        }
        weather_api = {
            "provider": "weather_api",
            "model": "Configured WeatherAPI Location",
            "received_at": now,
            "sample_time": now,
            "readings": [
                _reading(
                    key="weather_api_condition",
                    label="Current Condition",
                    category="condition",
                    value="Partly Cloudy",
                    display="Partly Cloudy",
                    provider="weather_api",
                    provider_label="WeatherAPI.com",
                    source_name="Configured WeatherAPI Location",
                    area="Forecast",
                ),
                _reading(
                    key="tempf",
                    label="WeatherAPI Temperature",
                    category="temperature",
                    value=78,
                    display="78 °F",
                    provider="weather_api",
                    provider_label="WeatherAPI.com",
                    source_name="Configured WeatherAPI Location",
                    area="Forecast",
                ),
            ],
        }
        home_assistant = {
            "provider": "homeassistant",
            "model": "Home Assistant Sensors",
            "received_at": now,
            "sample_time": now,
            "readings": [
                _reading(
                    key="homeassistant_sensor_bedroom_temperature_state",
                    label="Bedroom Temperature",
                    category="temperature",
                    value=69,
                    display="69 °F",
                    provider="homeassistant",
                    provider_label="Home Assistant",
                    source_name="Bedroom Temperature",
                    area="Bedroom",
                )
            ],
        }
        provider_snapshots = {
            "ecowitt": ecowitt,
            "weather_api": weather_api,
            "homeassistant": home_assistant,
        }
        combined = self.core._combined_snapshot(provider_snapshots)
        return {
            "provider_snapshots": provider_snapshots,
            "snapshot": combined,
            "settings": {
                "current_live_source": "provider:ecowitt",
                "current_condition_source": "provider:weather_api",
                "forecast_provider": "weather_api",
            },
            "selected_sensors": [],
            "provider_status": [],
            "received_at": combined["received_at"],
            "stale": False,
        }

    def test_current_temperature_matches_the_ui_readings_source(self) -> None:
        result = self.core._environment_conditions_kernel(
            {"category": "temperature", "area": "outside"},
            payload=self._payload(),
        )
        self.assertTrue(result["ok"])
        self.assertEqual([row["value"] for row in result["readings"]], ["105 °F"])
        self.assertEqual(result["readings"][0]["provider"], "Ecowitt")
        self.assertEqual(result["current_sources"]["readings"]["selection"], "provider:ecowitt")
        self.assertNotIn("area", result["filters"])

    def test_ai_intent_maps_outdoor_named_place_and_room_requests(self) -> None:
        payload = self._payload()
        outdoor = asyncio.run(
            self.core._hydra_ai_normalize_environment_args(
                {"request": "What is the temperature outside?"},
                payload,
                llm_client=FakeLLM(_weather_intent()),
            )
        )
        self.assertEqual(outdoor["category"], "temperature")
        self.assertEqual(outdoor["area"], "outside")
        self.assertEqual(outdoor["location_scope"], "local_outdoor")

        named = asyncio.run(
            self.core._hydra_ai_normalize_environment_args(
                {"request": "What is the temperature in Chicago?"},
                payload,
                llm_client=FakeLLM(
                    _weather_intent(location_scope="named_place", location="Chicago")
                ),
            )
        )
        self.assertEqual(named["location"], "Chicago")
        self.assertEqual(named["weather_intent"]["location_scope"], "named_place")

        room = asyncio.run(
            self.core._hydra_ai_normalize_environment_args(
                {"request": "What is the bedroom temperature?"},
                payload,
                llm_client=FakeLLM(
                    _weather_intent(location_scope="local_area", area="Bedroom")
                ),
            )
        )
        self.assertEqual(room["area"], "Bedroom")
        self.assertEqual(room["location_scope"], "local_area")

    def test_current_conditions_accept_null_forecast_windows(self) -> None:
        llm = FakeLLM(
            _weather_intent(
                measurement="condition",
                location="here",
                date="2026-11-06",
                day=None,
                days=None,
                hours=None,
                units=None,
                temperature_focus=None,
            )
        )
        result = asyncio.run(
            self.core._hydra_ai_normalize_environment_args(
                {"request": "What's the weather outside?"},
                self._payload(),
                llm_client=llm,
            )
        )

        self.assertEqual(result["category"], "condition")
        self.assertEqual(result["area"], "outside")
        self.assertNotIn("limit", result)
        self.assertNotIn("hours", result)
        schema = llm.calls[0]["schema"]
        self.assertEqual(schema["properties"]["days"]["type"], ["integer", "null"])
        self.assertEqual(schema["properties"]["hours"]["type"], ["integer", "null"])

    def test_compact_morning_forecast_reads_only_today_from_the_configured_cache(self):
        core = self.core
        today = datetime.now().date()
        llm = FakeLLM({
            "request_type": "forecast", "measurement": "general", "location_scope": "local_outdoor",
            "day": "today",
        })
        module = types.SimpleNamespace(
            cached_daily_forecast=Mock(return_value={
                "fetched_at": time.time(),
                "daily": [
                    {"date": str(today), "condition": "Clear"},
                    {"date": str(today + timedelta(days=1)), "condition": "Rain"},
                ],
            }),
            fetch_daily_forecast=Mock(side_effect=AssertionError("Unexpected provider fetch")),
        )
        payload = {"settings": {"forecast_provider": "wunderground"}, "snapshot": {}}
        with (
            patch.object(core, "_hydra_environment_payload", return_value=payload),
            patch.object(core.integration_store_module, "integration_module", return_value=module),
        ):
            result = asyncio.run(core.run_hydra_kernel_tool(
                tool_id="environment_conditions", redis_client=object(), llm_client=llm,
                args={"request": "Get today's weather forecast", "origin": {"scope": "private-task"}},
            ))
        self.assertTrue(result["ok"], result)
        self.assertEqual([row["condition"] for row in result["forecast"]["daily"]], ["Clear"])
        module.cached_daily_forecast.assert_called_once_with()
        module.fetch_daily_forecast.assert_not_called()
        self.assertEqual(len(llm.calls), 1)
        self.assertEqual(llm.calls[0]["schema"]["required"], ["request_type", "measurement", "location_scope"])
        self.assertNotIn("private-task", json.dumps(llm.calls[0]["messages"]))

    def test_retry_only_invalid_native_interpretation_on_both_kernel_tools(self):
        core = self.core
        for tool, handler in (
            ("environment_conditions", "_environment_conditions_kernel"),
            ("environment_sensors", "_environment_sensors_kernel"),
        ):
            error = ValueError("Native structured output for submit_environment_request did not match the supplied schema")
            if tool == "environment_sensors":
                error.schema_issue = "invalid field measurement"
            llm = FakeLLM(error, {
                "request_type": "current", "measurement": "humidity",
                "location_scope": "local_area", "area": "Office",
            })
            with (
                self.subTest(tool=tool),
                patch.object(core, "_hydra_environment_payload", return_value={}) as read,
                patch.object(core, handler, return_value={"ok": True}) as execute,
                self.assertLogs("environment_core", level="WARNING") as logs,
            ):
                result = asyncio.run(core.run_hydra_kernel_tool(
                    tool_id=tool, args={"request": "Show office humidity sensors"},
                    llm_client=llm, redis_client=object(),
                ))
                self.assertTrue(result["ok"])
                read.assert_called_once()
                execute.assert_called_once()
                self.assertEqual(execute.call_args.args[0]["area"], "Office")
                first, second = llm.calls
                self.assertEqual(first["messages"][1], second["messages"][1])
                self.assertNotEqual(first["messages"][0], second["messages"][0])
                self.assertLessEqual(second["timeout_ms"], first["timeout_ms"])
                if hasattr(error, "schema_issue"):
                    self.assertIn("invalid field measurement", logs.output[0])

    def test_interpretation_failure_stays_bounded_and_never_guesses_home(self):
        core = self.core
        mismatch = ValueError("Native structured output for submit_environment_request did not match the supplied schema")
        for responses in (
            (mismatch, mismatch),
            (TimeoutError("private-detail"),),
            (ValueError("private-detail"),),
            (_weather_intent(location_scope="named_place", location=None),),
            (_weather_intent(location_scope="local_area", area=None),),
        ):
            llm = FakeLLM(*responses)
            with (
                self.subTest(error=type(responses[0]).__name__),
                patch.object(core, "_hydra_environment_payload", return_value={}),
                patch.object(core, "_environment_conditions_kernel") as execute,
                patch.object(core, "_hydra_payload_with_weatherapi_location") as lookup,
                self.assertLogs("environment_core", level="WARNING") as logs,
            ):
                result = asyncio.run(core.run_hydra_kernel_tool(
                    tool_id="environment_conditions", args={"request": "Weather in private-detail"},
                    llm_client=llm, redis_client=object(),
                ))
                self.assertEqual(result["code"], "environment_interpretation_failed")
                self.assertEqual(len(llm.calls), len(responses))
                self.assertNotIn("private-detail", str(logs.output) + str(result))
                execute.assert_not_called()
                lookup.assert_not_called()

    def test_forecast_days_filter_hourly_data_and_respect_explicit_windows(self):
        core = self.core
        now = datetime(2026, 12, 31, 21)
        intent = {"request_type": "forecast", "measurement": "general", "location_scope": "local_outdoor",
                  "day": "tomorrow"}
        forecast = {"forecastday": [
            {"date": "2026-12-31", "hour": [{"time": "Thursday", "temp_f": 45}]},
            {"date": "2027-01-01", "hour": [{"time": "Friday", "temp_f": 51}]},
        ]}
        payload = {"settings": {"forecast_provider": "weather_api"},
                   "provider_snapshots": {"weather_api": {"raw": {"forecast": forecast}}}}
        args = core._hydra_normalized_filter_args(intent, {"units": "us"}, now=now)
        result = core._hydra_forecast_payload(args, None, payload)["forecast"]
        self.assertEqual([item["date"] for item in result["daily"]], ["2027-01-01"])
        self.assertEqual([item["time"] for item in result["hourly"]], ["Friday"])
        args = core._hydra_normalized_filter_args(intent, {"units": "us", "date": "2026-12-31", "hours": 0}, now=now)
        result = core._hydra_forecast_payload(args, None, payload)["forecast"]
        self.assertEqual([item["date"] for item in result["daily"]], ["2026-12-31"])
        self.assertEqual(result["hourly"], [])
        args = core._hydra_normalized_filter_args(dict(intent, day="today"), {"days": 2}, now=now)
        self.assertNotIn("date", args)
        self.assertEqual(args["limit"], 2)

    def test_named_place_lookup_includes_the_requested_future_day(self):
        core = self.core
        tomorrow = datetime.now().date() + timedelta(days=1)
        module = types.SimpleNamespace(
            read_weatherapi_settings=Mock(return_value={"DEFAULT_DAYS": 1}),
            fetch_weatherapi_forecast=Mock(return_value=({"location": {"name": "Chicago"}}, "")),
        )
        with (
            patch.object(core, "_weather_api_configured", return_value=(True, "")),
            patch.object(core, "_integration_module", return_value=module),
            patch.object(core, "_normalize_weatherapi_forecast", return_value=[]),
            patch.object(core, "_snapshot_from_readings", return_value={}),
        ):
            _, error = core._weather_api_snapshot_for_location("Chicago", {"date": str(tomorrow), "limit": 1})
        self.assertFalse(error)
        module.fetch_weatherapi_forecast.assert_called_once()
        self.assertEqual(module.fetch_weatherapi_forecast.call_args.kwargs["days"], 2)

    def test_environment_ai_is_required(self) -> None:
        with self.assertRaises(self.core.EnvironmentIntentError):
            asyncio.run(
                self.core._hydra_ai_normalize_environment_args(
                    {"request": "What is the temperature outside?"},
                    self._payload(),
                    llm_client=None,
                )
            )

    def test_weather_components_use_the_same_intent_schema_version(self) -> None:
        weather_module = load_weather_forecast()
        self.assertEqual(
            self.core.WEATHER_INTENT_SCHEMA_VERSION,
            weather_module.WEATHER_INTENT_SCHEMA_VERSION,
        )

    def test_named_place_uses_an_on_demand_weatherapi_snapshot(self) -> None:
        payload = self._payload()
        named_snapshot = dict(payload["provider_snapshots"]["weather_api"])
        named_snapshot["model"] = "Chicago, Illinois, United States"
        for row in named_snapshot["readings"]:
            row["source_name"] = named_snapshot["model"]
        calls: list[str] = []

        def fake_lookup(location, args, client):
            del args, client
            calls.append(location)
            return named_snapshot, ""

        old_lookup = self.core._weather_api_snapshot_for_location
        self.core._weather_api_snapshot_for_location = fake_lookup
        try:
            args = self.core._hydra_normalized_filter_args(
                _weather_intent(location_scope="named_place", location="Chicago"),
                {},
            )
            updated, error = self.core._hydra_payload_with_weatherapi_location(
                args,
                payload,
                None,
            )
        finally:
            self.core._weather_api_snapshot_for_location = old_lookup
        self.assertEqual(error, "")
        self.assertEqual(calls, ["Chicago"])
        result = self.core._environment_conditions_kernel(args, payload=updated)
        self.assertEqual([row["value"] for row in result["readings"]], ["78 °F"])
        self.assertEqual(result["readings"][0]["source"], "Chicago, Illinois, United States")

    def test_broad_current_weather_combines_configured_readings_and_artwork_sources(self) -> None:
        result = self.core._environment_conditions_kernel(
            {"category": "weather", "location": "home"},
            payload=self._payload(),
        )
        values = {row["value"] for row in result["readings"]}
        self.assertIn("105 °F", values)
        self.assertIn("Partly Cloudy", values)
        self.assertNotIn("78 °F", values)
        self.assertNotIn("72 °F", values)
        self.assertEqual(result["current_sources"]["conditions"]["selection"], "provider:weather_api")

    def test_explicit_provider_or_room_still_searches_all_sources(self) -> None:
        weather_api = self.core._environment_conditions_kernel(
            {"category": "temperature", "provider": "weather_api"},
            payload=self._payload(),
        )
        self.assertEqual([row["value"] for row in weather_api["readings"]], ["78 °F"])
        self.assertEqual(weather_api["current_sources"], {})

        bedroom = self.core._environment_conditions_kernel(
            {"category": "temperature", "area": "Bedroom"},
            payload=self._payload(),
        )
        self.assertEqual([row["value"] for row in bedroom["readings"]], ["69 °F"])
        self.assertEqual(bedroom["readings"][0]["provider"], "Home Assistant")

    def test_stale_configured_source_falls_back_with_truthful_provenance(self) -> None:
        payload = self._payload()
        payload["provider_snapshots"]["ecowitt"]["received_at"] -= 7200
        payload["provider_snapshots"]["ecowitt"]["sample_time"] -= 7200
        payload["snapshot"] = self.core._combined_snapshot(payload["provider_snapshots"])
        result = self.core._environment_conditions_kernel(
            {"category": "temperature", "area": "outside"},
            payload=payload,
        )
        self.assertEqual([row["value"] for row in result["readings"]], ["78 °F"])
        source = result["current_sources"]["readings"]
        self.assertEqual(source["selection"], "provider:ecowitt")
        self.assertEqual(source["resolved_selection"], "provider:weather_api")
        self.assertTrue(source["fallback_used"])
        self.assertFalse(result["stale"])

    def test_missing_configured_source_reports_the_resolved_fallback(self) -> None:
        payload = self._payload()
        payload["provider_snapshots"].pop("ecowitt")
        payload["snapshot"] = self.core._combined_snapshot(payload["provider_snapshots"])
        result = self.core._environment_conditions_kernel(
            {"category": "temperature", "area": "outside"},
            payload=payload,
        )
        source = result["current_sources"]["readings"]
        self.assertEqual(source["resolved_selection"], "provider:weather_api")
        self.assertEqual(source["label"], "Configured WeatherAPI Location")
        self.assertTrue(source["fallback_used"])

    def test_kernel_description_explains_current_card_source_behavior(self) -> None:
        tool = next(
            row
            for row in self.core.get_hydra_kernel_tools()
            if row["id"] == "environment_conditions"
        )
        self.assertIn("Primary tool", tool["description"])
        self.assertIn("AI-interpret", tool["description"])
        self.assertIn("named city or geographic place", tool["description"])
        self.assertIn("Pass the user's complete request unchanged", tool["description"])
        self.assertNotIn("Temperature Status", tool["description"])

    def test_temperature_status_description_is_limited_to_named_local_targets(self) -> None:
        source = (SHOP_ROOT / "verba" / "temperature_status.py").read_text(encoding="utf-8")
        self.assertIn("Use it only when the user names that local target", source)
        self.assertIn("Do not use it for outside, home weather, general weather, forecasts", source)
        self.assertNotIn("Route outside weather", source)


class EnvironmentTrendTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.core = load_environment_core()

    def _snapshot(
        self,
        timestamp: float,
        value: object,
        *,
        key: str = "tempf",
        provider: str = "ecowitt",
        source_id: str = "ecowitt:backyard",
        category: str = "temperature",
        unit: str = "F",
    ) -> dict[str, object]:
        return {
            "provider": provider,
            "source_id": source_id,
            "model": "Backyard Station" if provider == "ecowitt" else "WeatherAPI Location",
            "sample_time": timestamp,
            "received_at": timestamp,
            "readings": [
                {
                    "key": key,
                    "label": key,
                    "category": category,
                    "unit": unit,
                    "value": value,
                    "display": f"{value} {unit}",
                    "provider": provider,
                    "source_id": source_id,
                    "source_name": "Backyard Station" if provider == "ecowitt" else "WeatherAPI Location",
                }
            ],
        }

    def test_temperature_trend_keeps_one_source_and_ignores_false_dips(self) -> None:
        history = [
            self._snapshot(6, 72),
            self._snapshot(5, 39, provider="weather_api", source_id="weather_api:home"),
            self._snapshot(4, "unavailable"),
            self._snapshot(3, 0),
            self._snapshot(2, 71),
            self._snapshot(1, 70),
        ]
        points = self.core._trend_points(history, "tempf", provider="ecowitt")
        self.assertEqual([point["value"] for point in points], [70.0, 71.0, 72.0])
        self.assertEqual({point["provider"] for point in points}, {"ecowitt"})

    def test_sustained_temperature_change_is_not_smoothed_away(self) -> None:
        history = [
            self._snapshot(4, 40),
            self._snapshot(3, 41),
            self._snapshot(2, 42),
            self._snapshot(1, 70),
        ]
        points = self.core._trend_points(history, "tempf", provider="ecowitt")
        self.assertEqual([point["value"] for point in points], [70.0, 42.0, 41.0, 40.0])

    def test_real_zero_wind_reading_is_preserved(self) -> None:
        history = [
            self._snapshot(3, 6, key="windspeedmph", category="wind", unit="mph"),
            self._snapshot(2, 0, key="windspeedmph", category="wind", unit="mph"),
            self._snapshot(1, 5, key="windspeedmph", category="wind", unit="mph"),
        ]
        points = self.core._trend_points(history, "windspeedmph", provider="ecowitt")
        self.assertEqual([point["value"] for point in points], [5.0, 0.0, 6.0])

    def test_chart_artwork_is_tater_themed_and_uses_a_smooth_path(self) -> None:
        points = self.core._trend_points(
            [self._snapshot(3, 72), self._snapshot(2, 71), self._snapshot(1, 70)],
            "tempf",
            provider="ecowitt",
        )
        uri = self.core._line_chart_data_uri("Outdoor Temperature", points, unit="F")
        svg = unquote(uri.split(",", 1)[1])
        self.assertIn("Tater trend chart: Outdoor Temperature", svg)
        self.assertIn("#17130f", svg)
        self.assertIn(" C ", svg)

    def test_trend_caption_explains_that_gaps_are_ignored(self) -> None:
        field = self.core._trend_image_field(
            [self._snapshot(1, 70)],
            "tempf",
            "Outdoor Temperature",
            "Recent temperature.",
            color_token="temperature",
        )
        self.assertIn("actual reading", field["caption"])
        self.assertIn("gaps and bad samples ignored", field["caption"])
        self.assertIn("Backyard Station", field["caption"])


if __name__ == "__main__":
    unittest.main()
