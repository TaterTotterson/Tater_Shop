import importlib.util
import asyncio
import base64
import threading
import json
import os
import time
import sys
import types
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch


class FakeRedis:
    def __init__(self, values=None):
        self.values = values or {}
        self.hashes = {}

    def get(self, key):
        return self.values.get(key)

    def set(self, key, value):
        self.values[key] = value

    def hget(self, key, field):
        return self.hashes.get(key, {}).get(field)

    def hgetall(self, key):
        return dict(self.hashes.get(key) or {})

    def hset(self, key, mapping=None, **_kwargs):
        self.hashes.setdefault(key, {}).update(mapping or {})


def load_tater_tube_core():
    helpers = types.ModuleType("helpers")
    async def llm_structured_chat(client, *, messages, **kwargs):
        return await client.chat(messages=messages, **kwargs)

    helpers.extract_json = lambda value: value
    helpers.get_llm_client_from_env = lambda: None
    helpers.get_primary_llm_client_from_env = lambda: None
    helpers.llm_structured_chat = llm_structured_chat
    helpers.redis_client = FakeRedis()
    sys.modules["helpers"] = helpers
    requests = types.ModuleType("requests")
    requests.request = lambda *_args, **_kwargs: None
    requests.get = lambda *_args, **_kwargs: None
    sys.modules["requests"] = requests

    path = Path(__file__).resolve().parents[1] / "cores" / "tater_tube_core.py"
    spec = importlib.util.spec_from_file_location("tater_tube_core_test_module", path)
    module = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(module)
    return module


class TaterTubeScheduleTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.core = load_tater_tube_core()

    def setUp(self):
        self.client = FakeRedis()
        self.cfg = {"server_url": "http://fixture", "token": "private-token"}
        self.runtime = {"generation_schema_version": str(self.core.GENERATION_SCHEMA_VERSION)}
        self.client.hashes.update({self.core.SETTINGS_KEY: self.cfg, self.core.RUNTIME_KEY: self.runtime})

    def save(self, **values):
        return self.core.handle_htmlui_tab_action(
            action="tater_tube_save_settings", payload={"values": values}, redis_client=self.client
        )

    def due(self, last, now):
        self.runtime["last_recommendation_at"] = str(last.timestamp())
        return self.core._next_recommendation_at(self.cfg, self.runtime, now.timestamp())

    def test_old_six_hour_default_moves_to_two_am_and_tasks_agree(self):
        self.cfg["recommendation_interval_hours"] = "6"
        last = datetime(2026, 12, 17, 6, 7)
        now = datetime(2026, 12, 17, 16)
        expected = datetime(2026, 12, 18, 2).timestamp()
        self.assertEqual(self.due(last, now), expected)
        with patch.object(self.core.time, "time", return_value=now.timestamp()):
            sync, picks = self.core.get_core_system_tasks(redis_client=self.client)["tasks"]
            data = self.core.get_htmlui_tab_data(redis_client=self.client)
        self.assertEqual(picks["next_run_at"], expected)
        self.assertEqual(picks["interval_seconds"], 86400)
        self.assertEqual(sync["interval_seconds"], 300)
        self.assertEqual(data["stats"][0]["value"], self.core._format_time(expected))
        self.assertEqual(self.core._pick_expiry_hours(self.cfg), 26)

    def test_catch_up_once_then_stay_on_local_clock_after_restart_or_manual_run(self):
        now = datetime(2026, 12, 17, 9, 15)
        self.assertLess(self.due(datetime(2026, 12, 13, 4), now), now.timestamp())
        for finished in (now, datetime(2026, 12, 17, 2), datetime(2026, 12, 17, 23, 42)):
            self.assertEqual(self.due(finished, finished), datetime(2026, 12, 18, 2).timestamp())

    def test_legacy_custom_interval_and_explicit_six_hour_mode(self):
        self.cfg["recommendation_interval_hours"] = "12"
        last = datetime(2026, 12, 17, 9)
        self.assertEqual(self.due(last, last), last.timestamp() + 12 * 3600)
        self.save(recommendation_schedule="interval", recommendation_interval_hours="6",
                  recommendation_time="invalid hidden input")
        self.assertEqual(self.due(last, last), last.timestamp() + 6 * 3600)
        self.assertEqual(self.core._pick_expiry_hours(self.cfg), 24)

    def test_save_applies_next_occurrence_without_starting_a_daytime_job(self):
        now = datetime(2026, 12, 17, 13)
        with patch.object(self.core.time, "time", return_value=now.timestamp()):
            self.save(recommendation_schedule="daily", recommendation_time="9:15 am",
                      recommendation_interval_hours="", token="untrusted")
            self.assertEqual(self.cfg["recommendation_time"], "09:15")
            self.assertEqual(self.cfg["token"], "private-token")
            self.assertEqual(self.due(datetime(2026, 12, 17, 2), now), datetime(2026, 12, 18, 9, 15).timestamp())
            self.save(recommendation_schedule="daily", recommendation_time="14:45")
            self.assertEqual(self.due(datetime(2026, 12, 17, 2), now), datetime(2026, 12, 17, 14, 45).timestamp())
            self.save(tts_enabled=False)
            self.assertEqual(self.cfg["recommendation_time"], "14:45")

    def test_invalid_schedule_rejected_without_partial_save(self):
        before = self.cfg.copy()
        for update in ({"recommendation_schedule": "other"}, {"recommendation_time": "25:30"},
                       {"recommendation_time": ""}, {"recommendation_time": "12:67 PM"},
                       {"recommendation_interval_hours": 0}, {"recommendation_interval_hours": 169}):
            with self.subTest(update=update), self.assertRaises(ValueError):
                self.save(**update, tts_enabled=False)
        self.assertEqual(self.cfg, before)
        self.save(recommendation_schedule="daily", recommendation_time="12:00 AM")
        self.assertEqual(self.cfg["recommendation_time"], "00:00")

    @unittest.skipUnless(hasattr(time, "tzset"), "requires local timezone support")
    def test_spring_gap_and_repeated_fall_hour_only_run_once(self):
        try:
            with patch.dict(os.environ, {"TZ": "America/Chicago"}):
                time.tzset()
                spring = datetime(2026, 3, 8, 3)
                self.assertEqual(self.due(datetime(2026, 3, 7, 2), spring), spring.timestamp())
                self.assertEqual(self.due(spring, spring), datetime(2026, 3, 9, 2).timestamp())
                self.cfg["recommendation_time"] = "01:30"
                first = datetime(2026, 11, 1, 1, 30, fold=0)
                second = first.replace(fold=1)
                self.assertNotEqual(first.timestamp(), second.timestamp())
                self.assertEqual(self.due(datetime(2026, 10, 31, 1, 31), first), first.timestamp())
                self.assertEqual(self.due(first, second), datetime(2026, 11, 2, 1, 30).timestamp())
        finally:
            time.tzset()

    def test_daily_art_window_follows_publication_and_keeps_cached_art_online(self):
        now = datetime(2026, 12, 17, 12).timestamp()
        self.runtime["last_recommendation_at"] = str(now - 5 * 3600)
        stop = threading.Event()
        def claim(method, path, **kwargs):
            stop.set()
            return {}

        with patch.object(self.core.time, "time", return_value=now), \
             patch.object(self.core, "_retro_art_model", return_value="local"), \
             patch.object(self.core, "_api_request", side_effect=claim) as api:
            asyncio.run(asyncio.wait_for(self.core._retro_art_loop(stop, self.client), timeout=3))
            request = api.call_args.kwargs["payload"]
            self.assertFalse(request["ready"])
            self.assertTrue(request["model"])
            self.assertTrue(self.core._art_window_open({"recommendation_schedule": "interval"}, self.client))
            self.runtime["last_recommendation_at"] = str(now - 1)
            self.assertTrue(self.core._art_window_open(self.cfg, self.client))

    def test_worker_crosses_daily_boundary_once_and_publishes_one_batch(self):
        start = datetime(2026, 12, 17, 1, 59, 59).timestamp()
        self.runtime.update(last_sync_at=str(start), last_recommendation_at=str(start - 23 * 3600))
        self.core._save_json(self.client, self.core.CONTEXT_KEY, {"events": []})
        stop = threading.Event()
        now = [start]
        posts = []

        def tick(seconds):
            now[0] += seconds
            if now[0] >= start + 3:
                stop.set()

        def api(method, path, **kwargs):
            if method == "GET":
                return {"candidates": [{"id": "m", "title": "A comedy"}]}
            posts.append((now[0], path, kwargs["payload"]))
            return {}

        with patch.object(self.core, "redis_client", self.client), \
             patch.object(self.core, "_retro_art_worker"), \
             patch.object(self.core, "_process_tts_request"), \
             patch.object(self.core, "_api_request", side_effect=api), \
             patch.object(self.core, "_llm_json", return_value={
                 "items": [{"candidate_id": "m"}], "picks_briefing": "Watch a comedy?",
             }), \
             patch.object(self.core, "_generate_main_menu_message", return_value={}), \
             patch.object(self.core.time, "sleep", side_effect=tick), \
             patch.object(self.core.time, "time", side_effect=lambda: now[0]):
            self.core.run(stop)
        self.assertEqual(len(posts), 1)
        self.assertEqual(posts[0][:2], (start + 1, "tater/core/recommendations"))
        self.assertEqual(posts[0][2]["expires_in_hours"], 26)
        self.assertEqual(self.core._next_recommendation_at(self.cfg, self.runtime, now[0]),
                         datetime(2026, 12, 18, 2).timestamp())

    def test_worker_retries_after_failure_without_hammering_the_model(self):
        now = datetime(2026, 12, 17, 2).timestamp()
        self.runtime["last_sync_at"] = str(now)
        stop = threading.Event()
        ticks = []
        def tick(seconds):
            ticks.append(seconds)
            if len(ticks) == 3:
                stop.set()
        with patch.object(self.core, "redis_client", self.client), \
             patch.object(self.core, "_retro_art_worker"), \
             patch.object(self.core, "_process_tts_request") as voice, \
             patch.object(self.core, "_generate_recommendations", side_effect=RuntimeError("busy")) as make, \
             patch.object(self.core.time, "sleep", side_effect=tick), \
             patch.object(self.core.time, "time", return_value=now), \
             self.assertLogs(self.core.logger, "WARNING"):
            self.core.run(stop)
        make.assert_called_once()
        self.assertEqual(voice.call_count, 3)
        self.assertEqual(self.core._next_recommendation_at(self.cfg, self.runtime, now), now + 900)

    def test_second_failure_waits_for_next_scheduled_run(self):
        now = datetime(2026, 12, 17, 2, 1).timestamp()
        first = self.core._recommendation_failure(self.cfg, self.runtime, RuntimeError("busy"), now)
        self.core._save_hash(self.client, self.core.RUNTIME_KEY, first)
        second = self.core._recommendation_failure(self.cfg, self.runtime, RuntimeError("busy"), now + 900)
        self.core._save_hash(self.client, self.core.RUNTIME_KEY, second)
        self.assertEqual(self.core._next_recommendation_at(self.cfg, self.runtime, now + 3600),
                         datetime(2026, 12, 18, 2).timestamp())
        self.save(recommendation_schedule="daily", recommendation_time="9 AM")
        self.assertEqual(self.runtime["recommendation_retry_at"], "0")

    def test_workspace_groups_settings_and_preserves_actions_while_paired(self):
        self.core._save_json(self.client, self.core.RECOMMENDATIONS_KEY, {
            "items": [{"title": "A Movie", "reason": "Watch it"}],
            "game_picks": [{"title": "A Game", "reason": "Play it"}],
        })
        data = self.core.get_htmlui_tab_data(redis_client=self.client)
        ui = data["ui"]
        self.assertNotIn("private-token", json.dumps(data))
        self.assertEqual(ui["workspace"]["default_tab"], "overview")
        self.assertEqual({f["group"] for f in ui["item_forms"] if f["id"].startswith("pick:")}, {"watch", "play"})
        fields = [field["key"] for item in ui["item_forms"] if item.get("save_action") == "tater_tube_save_settings"
                  for field in item["fields"]]
        self.assertCountEqual(fields, list(self.core.CORE_SETTINGS["required"]))
        self.assertTrue(any(item.get("run_label") == "Make Fresh Picks" for item in ui["item_forms"]))
        self.cfg.pop("token")
        ui = self.core.get_htmlui_tab_data(redis_client=self.client)["ui"]
        self.assertEqual(ui["workspace"]["default_tab"], "connect")
        self.assertEqual(ui["add_form"]["action"], "tater_tube_pair")
        self.assertFalse(any(item.get("run_action") for item in ui["item_forms"]))


class TaterTubeCoreAssistantNameTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.core = load_tater_tube_core()

    def test_reads_only_the_configured_first_name(self):
        client = FakeRedis({"tater:first_name": "  Totty Totterson  "})
        self.assertEqual(self.core._assistant_first_name(client), "Totty")

    def test_voices_watch_and_play_with_installed_speech_options(self):
        async def current(*, text, voice, backend, clone_audio, managed_language):
            self.assertEqual(text, "How about watching A Movie? Or you could play A Game.")
            self.assertEqual((voice, backend, clone_audio, managed_language), ("voice", "qwen", "clip", "English"))
            return b"audio"

        async def legacy(*, text, backend, chatterbox_speed_factor):
            self.assertEqual(chatterbox_speed_factor, 1.1)
            return b"legacy"

        settings = types.ModuleType("speech_settings")
        settings.get_speech_settings = lambda: {
            "tts_voice": "voice", "tts_backend": "qwen", "tts_clone_audio": "clip",
            "qwen_tts_language": "English", "chatterbox_tts_speed_factor": 1.1,
        }
        voice = types.ModuleType("speech_tts")
        with patch.dict(sys.modules, {"speech_settings": settings, "speech_tts": voice}):
            voice.synthesize_preview_wav = current
            text = "How about watching A Movie? Or you could play A Game."
            self.assertEqual(asyncio.run(self.core._synthesize_tts_wav(text)), b"audio")
            voice.synthesize_preview_wav = legacy
            self.assertEqual(asyncio.run(self.core._synthesize_tts_wav("Play A Game.")), b"legacy")

    def test_retro_art_needs_a_generate_model_and_respects_opt_out(self):
        client = FakeRedis()
        self.assertEqual(self.core._retro_art_model({}, client), "")
        client.hashes["tater:image_generation"] = {"edit": "local"}
        self.assertEqual(self.core._retro_art_model({}, client), "")
        client.hashes["tater:image_generation"]["generate"] = "local"
        self.assertEqual(self.core._retro_art_model({"retro_pixel_art": "off"}, client), "")
        data = self.core.get_htmlui_tab_data(redis_client=client)
        self.assertIn("retro_pixel_art", json.dumps(data))

    def test_retro_art_worker_uses_local_model_and_returns_only_pixel_thumbnail(self):
        from io import BytesIO
        from PIL import Image

        client = FakeRedis()
        client.hashes[self.core.SETTINGS_KEY] = {"server_url": "http://fixture", "token": "session"}
        client.hashes["tater:image_generation"] = {"generate": "local"}
        client.hashes[self.core.RUNTIME_KEY] = {"last_recommendation_at": str(time.time())}
        stop = threading.Event()
        events = []
        removed = []
        prompts = []
        image = BytesIO()
        Image.new("RGB", (512, 512), "#f07020").save(image, "PNG")

        async def render(prompt, *, mode):
            prompts.append((prompt,mode))
            return types.SimpleNamespace(item=types.SimpleNamespace(id="our-art"), image_bytes=image.getvalue())

        def api(method, path, **kwargs):
            events.append((method, path, kwargs["payload"]))
            if path.endswith("/claim"):
                return {"job": {"id": "j1", "title": "River Escape", "kind": "game", "genre": "RPG"}}
            stop.set()
            return {}

        images = types.ModuleType("tater.images")
        images.generation = types.SimpleNamespace(
            selected_models=lambda _: {"generate": "local"}, require_model=lambda _: True,
            render_image=render,
        )
        images.library = types.SimpleNamespace(delete_image=removed.append)
        with patch.dict(sys.modules, {"tater.images": images}), patch.object(self.core, "_api_request", api):
            asyncio.run(asyncio.wait_for(self.core._retro_art_loop(stop, client), timeout=5))
        self.assertEqual(events[0][2], {"profile_id": "household", "model": "local:scene-v2", "ready": True, "preload": True,
                                       "covers": True, "edit": False, "cover_ready": True, "cover_id": ""})
        self.assertEqual(events[-1][1], "tater/core/retro-art/complete")
        self.assertEqual(events[-1][2]["id"], "j1")
        self.assertEqual(prompts[0][1], "generate")
        self.assertIn("River Escape", prompts[0][0])
        self.assertIn("pixel art", prompts[0][0])
        self.assertEqual(removed, ["our-art"])
        with Image.open(BytesIO(base64.b64decode(events[-1][2]["png"]))) as pixels:
            self.assertEqual(pixels.size, (240,124))
            self.assertEqual(pixels.mode, "P")
            self.assertLessEqual(len(pixels.getcolors()),64)
        self.assertIn("TV series", self.core._retro_art_prompt({"title":"At Sea", "kind":"show"}))

    def test_scene_director_only_sees_catalog_details_and_varies_each_title(self):
        calls = []
        subjects = {
            "Studio Hour": "A red on-air lamp above a radio microphone and a tangled pair of headphones.",
            "Frost Circuit": "A lime go-kart fishtails between two striped ice gates kicking up blue shards.",
        }

        async def chat(**kwargs):
            item = json.loads(kwargs["messages"][1]["content"])
            calls.append(item)
            return {"message": {"content": subjects[item["title"]]}}

        with patch.object(self.core, "_get_primary_llm_client_from_env",
                          return_value=types.SimpleNamespace(chat=chat)):
            for title, kind in zip(subjects, ["series", "game"]):
                job = {"title": title, "kind": kind, "description": "catalog", "genre": "comedy",
                       "id": "private", "history": "private", "prompt": "private"}
                prompt = self.core._retro_art_prompt(job, asyncio.run(self.core._scene_direction(job)))
                self.assertIn(title, prompt)
                self.assertIn(subjects[title], prompt)
                self.assertNotIn("silhouette", prompt)
                self.assertNotIn("indigo", prompt)
                self.assertNotIn("private", str(calls))
        self.assertEqual(calls[1]["kind"], "video game")
        self.assertIn("signature object", self.core._retro_art_prompt({"title": "Mystery", "kind": "movie"}))
        self.assertIn("gameplay", self.core._retro_art_prompt({"title": "Mystery", "kind": "game"}))

    def test_title_only_job_waits_for_a_scene_instead_of_caching_a_guess(self):
        images = types.ModuleType("tater.images")
        images.generation = images.library = types.SimpleNamespace()
        with patch.dict(sys.modules, {"tater.images": images}), \
             patch.object(self.core, "_get_primary_llm_client_from_env", return_value=None):
            self.assertEqual(asyncio.run(self.core._render_retro_art({"title": "Arena", "kind": "game"})), "")

    def test_cover_worker_edits_reference_outside_picks_window(self):
        from io import BytesIO
        from PIL import Image

        client = FakeRedis()
        client.hashes[self.core.SETTINGS_KEY] = {"server_url": "http://fixture", "token": "session"}
        client.hashes["tater:image_generation"] = {"generate": "local", "edit": "reference"}
        stop, calls, deleted = threading.Event(), [], []
        src, edited = BytesIO(), BytesIO()
        Image.new("RGB", (320, 480), "#aa0000").save(src, "JPEG")
        Image.new("RGB", (512, 768), "#f07020").save(edited, "PNG")

        async def render(prompt, *, mode, source):
            calls.append((prompt, mode, source))
            return types.SimpleNamespace(item=types.SimpleNamespace(id="temporary"), image_bytes=edited.getvalue())

        def api(method, path, **kwargs):
            payload = kwargs["payload"]
            calls.append(payload)
            if path.endswith("/claim"):
                return {"job": {"id": "abc", "kind": "movie", "title": "At Sea", "cover": True,
                                "reference": base64.b64encode(src.getvalue()).decode("ascii")}}
            stop.set()
            return {}

        images = types.ModuleType("tater.images")
        images.generation = types.SimpleNamespace(
            selected_models=lambda _: {"generate": "local", "edit": "reference"},
            require_model=lambda _: True, render_image=render,
        )
        images.library = types.SimpleNamespace(delete_image=deleted.append)
        with patch.dict(sys.modules, {"tater.images": images}), patch.object(self.core, "_api_request", api), \
             patch.object(self.core, "_scene_direction") as planner:
            asyncio.run(asyncio.wait_for(self.core._retro_art_loop(stop, client), timeout=5))
        planner.assert_not_called()
        self.assertFalse(calls[0]["ready"])
        self.assertTrue(calls[0]["cover_ready"] and calls[0]["edit"])
        prompt, mode, reference = calls[1]
        self.assertEqual(mode, "edit")
        with Image.open(BytesIO(reference)) as prepared:
            self.assertEqual(prepared.size, (256, 384))
            self.assertGreater(prepared.convert("RGB").getpixel((0, 0))[0], 150)
        self.assertIn("At Sea", prompt)
        self.assertIn("16-bit pixel art", prompt)
        self.assertTrue(calls[2]["cover"])
        self.assertEqual(calls[2]["id"], "abc")
        self.assertEqual(deleted, ["temporary"])
        with Image.open(BytesIO(base64.b64decode(calls[2]["png"]))) as pixels:
            self.assertEqual(pixels.size, (256, 384))
            self.assertEqual(pixels.mode, "P")

    def test_cover_without_reference_uses_picks_direction(self):
        from io import BytesIO
        from PIL import Image

        image = BytesIO()
        Image.new("RGB", (512, 512), "#006655").save(image, "PNG")
        images = types.ModuleType("tater.images")
        images.generation = images.library = object()
        with patch.dict(sys.modules, {"tater.images": images}), \
             patch.object(self.core, "_compact_render", return_value=image.getvalue()) as render, \
             patch.object(self.core, "_scene_direction", return_value="A castle underneath the waves.") as scene:
            job = {"title": "Sea Quest", "kind": "game", "cover": True, "reference": ""}
            encoded = asyncio.run(self.core._render_retro_art(job))
            scene.assert_awaited_once_with(job)
            self.assertIn("castle underneath", render.call_args.args[1])
            self.assertIn("Square game cover", render.call_args.args[1])
            self.assertIsNone(render.call_args.kwargs["source"])
            self.assertEqual((render.call_args.kwargs["width"], render.call_args.kwargs["height"]), (320, 320))
            for kind in ("movie", "show"):
                asyncio.run(self.core._render_retro_art(dict(job, kind=kind)))
                self.assertEqual((render.call_args.kwargs["width"], render.call_args.kwargs["height"]), (256, 384))
            with Image.open(BytesIO(base64.b64decode(encoded))) as pixels:
                self.assertEqual(pixels.size, (320, 320))
            with self.assertRaises(ValueError):
                asyncio.run(self.core._render_retro_art(dict(job, reference="://invalid")))

    def test_reference_resize_preserves_box_shape_and_skips_small_images(self):
        from io import BytesIO
        from PIL import Image

        for size, expected in [((800, 800), (320, 320)), ((640, 400), (320, 200)),
                               ((320, 480), (256, 384)), ((240, 320), (240, 320))]:
            original = BytesIO()
            Image.new("RGB", size, "#fe6a00").save(original, "JPEG")
            raw = original.getvalue()
            prepared = self.core._retro_cover_reference(raw)
            with Image.open(BytesIO(prepared)) as image:
                self.assertEqual(image.size, expected)
            if size == expected:
                self.assertEqual(prepared, raw)

    def test_successful_library_covers_claim_next_without_sleep(self):
        client = FakeRedis()
        client.hashes[self.core.SETTINGS_KEY] = {"server_url": "http://fixture", "token": "session"}
        stop, events = threading.Event(), []

        def api(method, path, **kwargs):
            payload = kwargs["payload"]
            if path.endswith("/claim"):
                self.assertTrue(payload["cover_ready"])
                events.append("claim")
                return {"job": {"cover": True, "id": str(len(events)), "title": "Island", "kind": "show"}}
            events.append(payload["id"])
            if len(events) == 4:
                stop.set()
            return {}

        with patch.object(self.core, "_api_request", api), \
             patch.object(self.core, "_retro_art_model", return_value="local"), \
             patch.object(self.core, "_retro_render_available", return_value=True), \
             patch.object(self.core, "_render_retro_art", return_value="image"), \
             patch.object(self.core.asyncio, "sleep") as idle:
            asyncio.run(asyncio.wait_for(self.core._retro_art_loop(stop, client), timeout=3))
        idle.assert_not_awaited()
        self.assertEqual(events, ["claim", "1", "claim", "3"])

    def test_edit_model_uses_reference_in_both_render_paths(self):
        from tempfile import TemporaryDirectory
        with TemporaryDirectory() as root:
            engine = types.SimpleNamespace(
                render_lock=threading.Lock(), compute_lock=threading.Lock(), root=lambda: Path(root),
                executable=lambda: "sd-cli", model_args=lambda model: ["-m", model],
                render_options=lambda _: [],
            )

            def prepare(data, path):
                path.write_bytes(data)
                return 320, 448

            def resident(work, prompt, width, height, source, cancel):
                self.assertEqual((width, height, source.read_bytes()), (320, 448, b"ref"))
                (work / "image.png").write_bytes(b"resident")
                return True

            async def cli(args, work):
                self.assertIn("edit", args)
                self.assertEqual(Path(args[args.index("--ref-image")+1]).read_bytes(), b"ref")
                (work / "image.png").write_bytes(b"cli")

            gen = types.SimpleNamespace(engine=engine, runtime=types.SimpleNamespace(renderer=lambda _: resident_worker),
                                        require_model=lambda mode: mode, _run_engine=cli, prepare_reference=prepare)
            resident_worker = types.SimpleNamespace(render=resident)
            self.assertEqual(asyncio.run(self.core._compact_render(gen, "cover", source=b"ref")), b"resident")
            resident_worker = None
            self.assertEqual(asyncio.run(self.core._compact_render(gen, "cover", source=b"ref")), b"cli")
            self.assertFalse(engine.render_lock.locked() or engine.compute_lock.locked())

    def test_compact_render_uses_shared_locks_and_cleans_up_after_failure(self):
        from tempfile import TemporaryDirectory
        with TemporaryDirectory() as root:
            engine = types.SimpleNamespace(
                render_lock=threading.Lock(), compute_lock=threading.Lock(), root=lambda: Path(root),
                executable=lambda: "sd-cli", model_args=lambda model: ["-m", model],
                render_options=lambda _: ["--steps", "30"],
            )

            async def render(args, work):
                self.assertTrue(engine.render_lock.locked() and engine.compute_lock.locked())
                self.assertEqual(args[args.index("--width")+1], "640")
                self.assertEqual(args[args.index("--height")+1], "320")
                self.assertEqual((work / "prompt.txt").read_text(), "arcade scene")
                self.assertIn("selected-model", args)
                (work / "image.png").write_bytes(b"image")

            gen = types.SimpleNamespace(
                engine=engine, runtime=types.SimpleNamespace(renderer=lambda _: None),
                _run_engine=render, require_model=lambda _: "selected-model",
            )
            self.assertEqual(asyncio.run(self.core._compact_render(gen, "arcade scene")), b"image")

            def resident(work, prompt, width, height, source, cancel):
                self.assertEqual((width, height, source), (640, 320, None))
                (work / "image.png").write_bytes(b"resident")
                return True

            gen.runtime.renderer = lambda _: types.SimpleNamespace(render=resident)
            self.assertEqual(asyncio.run(self.core._compact_render(gen, "arcade scene")), b"resident")
            gen.runtime.renderer = lambda _: None

            async def failed(*args):
                raise RuntimeError("failed")

            gen._run_engine = failed
            with self.assertRaisesRegex(RuntimeError, "failed"):
                asyncio.run(self.core._compact_render(gen, "arcade scene"))
            self.assertFalse(engine.render_lock.locked() or engine.compute_lock.locked())
            self.assertFalse(list(Path(root).iterdir()))

    def test_invalid_game_and_menu_replies_retry_only_the_failed_request(self):
        calls = []

        async def chat(**kwargs):
            name = kwargs["function_name"]
            calls.append((name, kwargs["temperature"]))
            if len(calls) == 1:
                raise ValueError("Native structured output did not match the supplied schema")
            if len(calls) == 2:
                body = {"games": [{"id": "g1", "reason": "Puzzle time."}]}
            else:
                title = "Unknown" if len(calls) == 3 else "Puzzle"
                body = {"message": "Want to play?", "suggestion": {"title": title, "kind": "play", "source": "game"}}
            return {"message": {"content": json.dumps(body)}}

        model = types.SimpleNamespace(chat=chat)
        loop = asyncio.new_event_loop()
        try:
            data = {"game_candidates": [{"id": "real", "title": "Puzzle"}]}
            games = self.core._select_games(loop, model, data, [], "Tater")
            self.assertEqual(games[0]["id"], "real")
            message = self.core._generate_main_menu_message(loop, model, global_events=[], picks=games, client=FakeRedis())
            self.assertEqual(message["message"], "Want to play?")
            self.assertEqual(message["suggestion"]["title"], "Puzzle")
            self.assertEqual([t for _, t in calls], [0.35, 0.1, 0.35, 0.1])
        finally:
            loop.close()

    def test_two_invalid_replies_still_publish_eligible_games_once(self):
        client = FakeRedis()
        client.hset(self.core.SETTINGS_KEY, mapping={"server_url": "http://fixture", "token": "session"})
        client.set(self.core.CONTEXT_KEY, json.dumps({"events": []}))
        published, attempts = [], []

        def api(method, path, **kwargs):
            if method == "GET":
                return {"game_candidates": [{"id":"g", "title":"Arcade"}, {"id":"h", "title":"Arcade"},
                                            {"id":"i", "title":"Puzzle"}]}
            published.append(kwargs["payload"])
            return {}

        async def chat(**kwargs):
            attempts.append(kwargs["function_name"])
            return {"message": {"content": '{"games":[{"id":"invented","reason":"invalid"}]}'}}

        loop = asyncio.new_event_loop()
        try:
            with patch.object(self.core, "_api_request", side_effect=api), \
                 patch.object(self.core, "_generate_main_menu_message", return_value={}):
                result = self.core._generate_recommendations_impl(loop, types.SimpleNamespace(chat=chat), client)
        finally:
            loop.close()
        self.assertEqual(len(attempts), 2)
        self.assertEqual(len(published), 1)
        self.assertEqual([r["id"] for r in published[0]["game_picks"]], ["g", "i"])
        self.assertEqual(len(result["game_picks"]), 2)

    def test_watch_and_play_share_a_refresh_but_not_their_prompts_or_slots(self):
        client = FakeRedis()
        client.hset(self.core.SETTINGS_KEY, mapping={"server_url": "http://tube.local", "token": "secret"})
        client.set(self.core.CONTEXT_KEY, json.dumps({"events": []}))
        history = [{"title": "River Walk", "seconds": 6400, "favorite": True, "genre": "RPG"}]
        data = {
            "candidates": [{"id": "m", "title": "At Sea", "media_type": "movie"}],
            "game_history": history,
            "game_candidates": [{"id": "opaque-a", "title": "Wild River", "genre": "RPG"},
                                {"id": "opaque-b", "title": "Sail", "genre": "Puzzle"}],
        }
        published = []
        prompts = []

        def api(method, path, **kwargs):
            if method == "GET":
                self.assertIn("include_games=1", path)
                return data
            self.assertEqual(path, "tater/core/recommendations")
            published.append(kwargs["payload"])
            return {}

        def model(loop, llm, system, payload, **kwargs):
            prompts.append(payload)
            if "game_candidates" in payload:
                self.assertEqual(payload["game_history"], history)
                self.assertNotIn("opaque-a", str(payload))
                return {"games": [{"id": "invented"}, {"id": "g1", "reason": "More RPG quests like River Walk."},
                                  {"id": "g1"}, {"id": "g2", "reason": "Try a puzzle."}]}
            self.assertNotIn("game_history", payload)
            return {"items": [{"candidate_id": "m"}], "picks_briefing": "Watch At Sea?"}

        with patch.object(self.core, "_api_request", side_effect=api), \
             patch.object(self.core, "_llm_json", side_effect=model), \
             patch.object(self.core, "_generate_main_menu_message", return_value={}):
            result = self.core._generate_recommendations_impl(None, None, client)
            self.assertEqual(len(prompts), 2)
            self.assertEqual(len(published), 1)
            self.assertEqual([r["title"] for r in result["items"]], ["At Sea"])
            self.assertEqual([r["title"] for r in result["game_picks"]], ["Wild River", "Sail"])
            self.assertEqual(published[0]["game_picks"][0], {"id": "opaque-a", "reason": "More RPG quests like River Walk."})
            self.assertEqual(published[0]["picks_briefing"], "Watch At Sea?")
            self.assertEqual(len(self.core._recommendation_forms(result)), 3)
            # A game library alone doesn't need a dummy Watch pick.
            data["candidates"] = []
            result = self.core._generate_recommendations_impl(None, None, client)
            self.assertEqual(published[-1]["items"], [])
            self.assertEqual(len(published[-1]["game_picks"]), 2)
            self.assertEqual(len(prompts), 3)
            self.assertIn("Watch · 0    Play · 2", str(self.core.get_htmlui_tab_data(redis_client=client)))
            data["game_candidates"] = []
            empty = self.core._generate_recommendations_impl(None, None, client)
            self.assertFalse(self.core._all_picks(empty))
            self.assertEqual(len(prompts), 3)
            self.assertEqual(len(published), 2)
            self.assertEqual(self.core._runtime(client)["recommendation_count"], "0")

    def test_play_uses_alternates_and_excludes_previous_choices_when_possible(self):
        data = {"game_candidates": [{"id": str(i), "title": "Game " + str(i)} for i in range(10)]}
        with patch.object(self.core, "_llm_json", return_value={"games": [{"id": f"g{i}"} for i in range(1, 11)]}) as model:
            games = self.core._select_games(None, None, data, [{"id": "0"}], "Tater")
        self.assertEqual(len(games), 6)
        self.assertNotIn("0", [g["id"] for g in games])
        self.assertEqual(model.call_args.args[3]["game_history"], [])

    def test_defaults_to_tater(self):
        self.assertEqual(self.core._assistant_first_name(FakeRedis()), "Tater")

    def test_local_moment_includes_time_day_and_holiday_context(self):
        moment = self.core._local_moment(
            datetime(2026, 12, 20, 19, 30, tzinfo=timezone.utc)
        )
        self.assertEqual(moment["weekday"], "Sunday")
        self.assertEqual(moment["time_of_day"], "evening")
        self.assertEqual(moment["day_kind"], "weekend")
        self.assertFalse(moment["weekend_morning"])
        self.assertEqual(moment["season"], "winter")
        self.assertEqual(moment["nearby_occasion"], "winter holiday season")

    def test_local_moment_marks_weekend_mornings(self):
        moment = self.core._local_moment(
            datetime(2026, 9, 13, 8, 30, tzinfo=timezone.utc)
        )
        self.assertEqual(moment["weekday"], "Sunday")
        self.assertEqual(moment["time_of_day"], "morning")
        self.assertTrue(moment["weekend_morning"])

    def test_sends_a_url_encoded_unicode_name_header(self):
        response = types.SimpleNamespace(
            ok=True,
            status_code=200,
            json=lambda: {"data": {"ok": True}},
        )
        client = FakeRedis({"tater:first_name": "José Totterson"})
        with patch.object(self.core.requests, "request", return_value=response) as request:
            self.core._api_request(
                "GET",
                "tater/core/context",
                server_url="https://tatertube.example",
                token="secret",
                redis_obj=client,
            )
        headers = request.call_args.kwargs["headers"]
        self.assertEqual(headers["X-Tater-Assistant-Name"], "Jos%C3%A9")

    def test_reloads_the_name_for_each_server_request(self):
        response = types.SimpleNamespace(
            ok=True,
            status_code=200,
            json=lambda: {"data": {"ok": True}},
        )
        client = FakeRedis({"tater:first_name": "Tater"})
        with patch.object(self.core.requests, "request", return_value=response) as request:
            self.core._api_request(
                "GET",
                "tater/core/context",
                server_url="https://tatertube.example",
                token="secret",
                redis_obj=client,
            )
            client.values["tater:first_name"] = "Totty"
            self.core._api_request(
                "GET",
                "tater/core/context",
                server_url="https://tatertube.example",
                token="secret",
                redis_obj=client,
            )
        self.assertEqual(
            request.call_args_list[-1].kwargs["headers"]["X-Tater-Assistant-Name"],
            "Totty",
        )

    def test_combines_server_and_music_activity_in_recency_order(self):
        client = FakeRedis(
            {
                self.core.SHARED_ACTIVITY_KEY: json.dumps(
                    [
                        {
                            "source": "music_core",
                            "media_id": "song-1",
                            "media_type": "music",
                            "title": "Three Little Birds",
                            "occurred_at": 200,
                            "metadata": {"artist": "Bob Marley", "action": "played"},
                        }
                    ]
                )
            }
        )
        context = {
            "events": [
                {
                    "source": "game_center",
                    "media_id": "game-1",
                    "media_type": "game",
                    "title": "Super Mario 64",
                    "occurred_at": "1970-01-01T00:01:40Z",
                }
            ]
        }
        rows = self.core._combined_activity(context, client)
        self.assertEqual([row["title"] for row in rows], ["Three Little Birds", "Super Mario 64"])

    def test_extracts_only_safe_module_capabilities(self):
        rows = [
            {
                "media_type": "session",
                "metadata_json": json.dumps(
                    {
                        "modules": [
                            {"id": "com.240mp.retro", "name": "Game Center", "configured": True}
                        ],
                        "token": "must-not-escape",
                    }
                ),
            }
        ]
        self.assertEqual(
            self.core._available_modules(rows),
            [{"id": "com.240mp.retro", "name": "Game Center", "configured": True}],
        )

    def test_main_menu_fallback_prefers_global_activity_over_tater_picks(self):
        message, suggestion = self.core._main_menu_fallback(
            [
                {
                    "source": "game_center",
                    "media_type": "game",
                    "title": "Super Mario 64",
                }
            ],
            [{"title": "Server Movie", "media_type": "movie"}],
            [],
        )
        self.assertEqual(suggestion["title"], "Super Mario 64")
        self.assertEqual(suggestion["kind"], "play")
        self.assertIn("Super Mario 64", message)

    def test_global_main_menu_message_is_separate_from_server_picks(self):
        client = FakeRedis()
        client.hset(
            self.core.SETTINGS_KEY,
            mapping={"server_url": "http://tube.local", "token": "secret"},
        )
        client.set(
            self.core.CONTEXT_KEY,
            json.dumps(
                {
                    "events": [
                        {
                            "source": "local_media",
                            "media_id": "movie-history-1",
                            "media_type": "movie",
                            "title": "Server Movie",
                            "state": "completed",
                            "occurred_at": "2026-08-09T12:00:00Z",
                        },
                        {
                            "source": "game_center",
                            "media_id": "game-1",
                            "media_type": "game",
                            "title": "Super Mario 64",
                            "state": "started",
                            "occurred_at": "2026-08-10T12:00:00Z",
                            "metadata_json": json.dumps({"action": "launched"}),
                        }
                    ]
                }
            ),
        )

        class FakeLLM:
            def __init__(self):
                self.payloads = []

            async def chat(self, **kwargs):
                payload = json.loads(kwargs["messages"][1]["content"])
                self.payloads.append(payload)
                if "server_catalog_candidates" in payload:
                    body = {
                        "summary": "I made a fresh server-library mix.",
                        "picks_briefing": (
                            "You have been returning to easygoing movies, so I grouped "
                            "together another relaxed set for your next watch."
                        ),
                        "items": [
                            {"candidate_id": "movie-1", "reason": "A good next watch."}
                        ],
                    }
                else:
                    body = {
                        "message": (
                            "You have been enjoying Super Mario 64. "
                            "My global suggestion is to play Super Mario 64 again."
                        ),
                        "suggestion": {
                            "title": "Super Mario 64",
                            "kind": "play",
                            "source": "game_center",
                        },
                    }
                return {
                    "message": {
                        "content": json.dumps(body)
                    }
                }

        published_payload = {}

        def fake_api(method, path, **kwargs):
            if path.startswith("tater/core/candidates"):
                return {
                    "candidates": [
                        {
                            "id": "movie-1",
                            "title": "A Movie",
                            "media_type": "movie",
                            "source": "local_media",
                        }
                    ]
                }
            if path == "tater/core/recommendations":
                published_payload.update(kwargs["payload"])
                return {"batch_id": "batch-1"}
            raise AssertionError((method, path))

        loop = asyncio.new_event_loop()
        llm = FakeLLM()
        try:
            with patch.object(self.core, "_api_request", side_effect=fake_api):
                result = self.core._generate_recommendations_impl(loop, llm, client)
        finally:
            loop.close()

        self.assertEqual(published_payload["expires_in_hours"], 26)
        self.assertIn("Super Mario 64", result["boot_summary"])
        self.assertEqual(published_payload["boot_summary"], result["boot_summary"])
        self.assertEqual(
            published_payload["picks_briefing"], result["picks_briefing"]
        )
        self.assertIn("easygoing movies", result["picks_briefing"])
        self.assertNotEqual(result["picks_briefing"], result["summary"])
        self.assertEqual(len(llm.payloads), 2)
        self.assertIn("local_moment", llm.payloads[0])
        self.assertIn("weekday", llm.payloads[0]["local_moment"])
        pick_titles = [row["title"] for row in llm.payloads[0]["recent_server_viewing"]]
        global_titles = [row["title"] for row in llm.payloads[1]["recent_global_activity"]]
        self.assertEqual(pick_titles, ["Server Movie"])
        self.assertIn("Super Mario 64", global_titles)
        self.assertIn("Server Movie", global_titles)
        saved_main_menu = json.loads(client.get(self.core.MAIN_MENU_MESSAGE_KEY))
        self.assertEqual(saved_main_menu["suggestion"]["kind"], "play")

    def test_recommendations_rotate_previous_picks_and_request_weekend_balance(self):
        client = FakeRedis()
        client.hset(
            self.core.SETTINGS_KEY,
            mapping={
                "server_url": "http://tube.local",
                "token": "secret",
                "recommendation_count": "1",
            },
        )
        client.set(self.core.CONTEXT_KEY, json.dumps({"events": []}))
        client.set(
            self.core.RECOMMENDATIONS_KEY,
            json.dumps(
                {
                    "items": [
                        {
                            "candidate_id": "old-movie",
                            "title": "Yesterday's Pick",
                            "media_type": "movie",
                        }
                    ]
                }
            ),
        )

        class FakeLLM:
            def __init__(self):
                self.calls = []

            async def chat(self, **kwargs):
                system = kwargs["messages"][0]["content"]
                payload = json.loads(kwargs["messages"][1]["content"])
                self.calls.append((system, payload))
                if "server_catalog_candidates" in payload:
                    return {
                        "message": {
                            "content": json.dumps(
                                {
                                    "summary": "A colorful mix is ready.",
                                    "picks_briefing": "These animated adventures and comedies make a playful mix.",
                                    "items": [
                                        {
                                            "candidate_id": "new-series",
                                            "reason": "A lively animated adventure.",
                                        }
                                    ],
                                }
                            )
                        }
                    }
                return {
                    "message": {
                        "content": json.dumps(
                            {"message": "Try New Series.", "suggestion": {"title": "New Series"}}
                        )
                    }
                }

        candidate_paths = []

        def fake_api(method, path, **kwargs):
            if path.startswith("tater/core/candidates"):
                candidate_paths.append(path)
                return {
                    "candidates": [
                        {
                            "id": "new-series",
                            "title": "New Series",
                            "media_type": "series",
                            "source": "local_media",
                            "genres": ["Animation", "Family"],
                        },
                        {
                            "id": "old-movie",
                            "title": "Yesterday's Pick",
                            "media_type": "movie",
                            "source": "local_media",
                            "genres": ["Comedy"],
                        },
                    ]
                }
            if path == "tater/core/recommendations":
                return {"batch_id": "batch-2"}
            raise AssertionError((method, path, kwargs))

        weekend_morning = {
            "local_datetime": "2026-09-13T08:30-05:00",
            "weekday": "Sunday",
            "time_of_day": "morning",
            "day_kind": "weekend",
            "weekend_morning": True,
            "season": "fall",
            "nearby_occasion": "",
        }
        loop = asyncio.new_event_loop()
        llm = FakeLLM()
        try:
            with patch.object(self.core, "_api_request", side_effect=fake_api), patch.object(
                self.core, "_local_moment", return_value=weekend_morning
            ):
                self.core._generate_recommendations_impl(loop, llm, client)
        finally:
            loop.close()

        self.assertEqual(len(candidate_paths), 1)
        self.assertIn("weekend_morning=1", candidate_paths[0])
        self.assertIn("exclude_ids=old-movie", candidate_paths[0])
        pick_system, pick_payload = llm.calls[0]
        self.assertIn("cartoons, animation, family", pick_system)
        self.assertIn("never mention a weekday", pick_system)
        self.assertEqual(
            pick_payload["previous_recommendation_picks"][0]["candidate_id"],
            "old-movie",
        )
        self.assertEqual(
            [row["id"] for row in pick_payload["server_catalog_candidates"]],
            ["new-series"],
        )
        self.assertEqual(
            pick_payload["server_catalog_candidates"][0]["genres"],
            ["Animation", "Family"],
        )

    def test_recommendation_generation_requires_a_distinct_picks_briefing(self):
        client = FakeRedis()
        client.hset(
            self.core.SETTINGS_KEY,
            mapping={"server_url": "http://tube.local", "token": "secret"},
        )
        client.set(self.core.CONTEXT_KEY, json.dumps({"events": []}))

        def fake_api(method, path, **_kwargs):
            if path.startswith("tater/core/candidates"):
                return {
                    "candidates": [
                        {
                            "id": "movie-1",
                            "title": "A Movie",
                            "media_type": "movie",
                            "source": "local_media",
                        }
                    ]
                }
            raise AssertionError((method, path))

        model_result = {
            "summary": "A fresh mix is ready.",
            "items": [{"candidate_id": "movie-1", "reason": "A good next watch."}],
        }
        loop = asyncio.new_event_loop()
        try:
            with patch.object(self.core, "_api_request", side_effect=fake_api), patch.object(
                self.core, "_llm_json", return_value=model_result
            ):
                with self.assertRaisesRegex(RuntimeError, "group briefing"):
                    self.core._generate_recommendations_impl(loop, object(), client)
        finally:
            loop.close()

    def test_core_ui_has_a_dedicated_main_menu_message_section(self):
        client = FakeRedis(
            {
                self.core.MAIN_MENU_MESSAGE_KEY: json.dumps(
                    {
                        "generated_at": 100,
                        "message": "Try Super Mario 64 next.",
                        "suggestion": {
                            "title": "Super Mario 64",
                            "kind": "play",
                            "source": "game_center",
                        },
                    }
                )
            }
        )
        data = self.core.get_htmlui_tab_data(redis_client=client)
        tabs = data["ui"]["manager_tabs"]
        self.assertIn("main_menu", [row["key"] for row in tabs])
        forms = data["ui"]["item_forms"]
        message = next(row for row in forms if row["id"] == "main_menu:current")
        self.assertEqual(message["detail"], "Try Super Mario 64 next.")
        self.assertTrue(any(row["id"] == "main_menu:context" for row in forms))


if __name__ == "__main__":
    unittest.main()
