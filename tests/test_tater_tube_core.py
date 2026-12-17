import importlib.util
import asyncio
import base64
import threading
import json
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
        self.assertEqual(events[0][2], {"profile_id": "household", "model": "local:scene-v2", "ready": True, "preload": True})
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
