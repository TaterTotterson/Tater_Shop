from __future__ import annotations

import importlib.util
import json
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch


MODULE_PATH = Path(__file__).resolve().parents[1] / "verba" / "ace_music.py"


class MusicUnavailable(RuntimeError):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code


class AceMusicTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.track = SimpleNamespace(
            audio_bytes=b"ID3demo", title="Cloud Song", track_id="a" * 32,
            filename="Cloud-Song.mp3", content_type="audio/mpeg", duration_seconds=22.5,
        )
        self.music = SimpleNamespace(
            require_music_ready=Mock(),
            MusicGenerationUnavailable=MusicUnavailable,
            generate_music=AsyncMock(return_value=self.track),
        )
        self.llm = SimpleNamespace(chat=AsyncMock(return_value={"message": {"content": json.dumps({
            "caption": "Calm acoustic guitar with a warm vocal", "lyrics": "[Verse]\nClouds drift by", "duration_seconds": 22.5,
        })}}))
        self.args = {"request": "Make a short acoustic song with the lyric ‘Clouds drift by’. Aim for 22.5 seconds."}
        self.play = Mock(return_value={"ok": True})
        self.background_client = AsyncMock()
        self.background_client.__aenter__.return_value = self.llm

        async def structured_chat(client, *, messages, **kwargs):
            return await client.chat(messages=messages, **kwargs)

        self.stubs = {
            "tater.llm.runtime": SimpleNamespace(
                get_primary_llm_client_from_env=Mock(return_value=self.background_client),
                llm_structured_chat=structured_chat,
            ),
            "tater.audio": SimpleNamespace(music_generation=self.music),
            "tater.audio.playback": SimpleNamespace(play_media_url_targets=self.play),
            "verba_base": SimpleNamespace(ToolVerba=object),
            "verba_result": SimpleNamespace(
                action_success=lambda **kwargs: {"ok": True, **kwargs},
                action_failure=lambda **kwargs: {"ok": False, **kwargs},
            ),
        }
        spec = importlib.util.spec_from_file_location("native_ace_test", MODULE_PATH)
        module = importlib.util.module_from_spec(spec)
        with patch.dict(sys.modules, self.stubs):
            spec.loader.exec_module(module)
        self.verba = module.verba

    async def test_all_chat_surfaces_return_the_generated_mp3_attachment(self):
        calls = [
            self.verba.handle_webui(self.args, self.llm),
            self.verba.handle_discord(None, self.args, self.llm),
            self.verba.handle_matrix(None, None, None, "", self.args, self.llm),
            self.verba.handle_telegram(None, self.args, self.llm),
        ]
        for call in calls:
            result = await call
            self.assertTrue(result["ok"])
            self.assertIn("https://acemusic.ai", result["flair"])
            self.assertEqual(result["facts"]["track_id"], self.track.track_id)
            self.assertEqual(result["artifacts"], [{
                "type": "audio", "bytes": self.track.audio_bytes, "mimetype": "audio/mpeg",
                "name": self.track.filename, "size": len(self.track.audio_bytes),
            }])
            self.assertEqual(self.llm.chat.call_args.kwargs["messages"][-1]["content"], self.args["request"])
            self.music.generate_music.assert_awaited_with(
                "Calm acoustic guitar with a warm vocal", lyrics="[Verse]\nClouds drift by", duration_seconds=22.5,
            )
        self.assertEqual(self.music.generate_music.await_count, 4)
        self.play.assert_not_called()

    async def test_voice_queues_and_plays_on_the_requesting_satellite(self):
        with patch.dict(sys.modules, self.stubs):
            result = await self.verba.handle_voice_core(self.args, self.llm, {"satellite_selector": "host:sat1"})
            self.assertTrue(result["facts"]["background_started"])
            self.assertNotIn("artifacts", result)
            self.music.generate_music.assert_not_awaited()
            job, = self.verba._satellite_jobs
            await job
        self.assertEqual(self.play.call_args.args, (["voice_core:host:sat1"], ""))
        self.assertFalse(self.play.call_args.kwargs["respect_reply_playback"])
        self.assertEqual(self.play.call_args.kwargs["audio_bytes"], self.track.audio_bytes)
        self.background_client.__aexit__.assert_awaited_once()

    async def test_disabled_model_and_missing_satellite_fail_before_generation(self):
        self.assertEqual((await self.verba.handle_voice_core(self.args, self.llm, {}))["code"], "missing_satellite")
        self.music.require_music_ready.side_effect = MusicUnavailable("music_disabled", "Enable ACE Music first.")
        result = await self.verba.handle_webui(self.args, self.llm)
        self.assertEqual(result["code"], "music_disabled")
        self.music.generate_music.assert_not_awaited()

    async def test_setup_blocks_chat_and_satellite_requests_before_song_planning(self):
        self.music.require_music_ready.side_effect = MusicUnavailable("music_preparing", "ACE Music is still downloading its models.")
        web = await self.verba.handle_webui(self.args, self.llm)
        voice = await self.verba.handle_voice_core(self.args, self.llm, {"satellite_selector": "host:sat1"})
        self.assertEqual(web["code"], "music_preparing")
        self.assertIn("downloading", web["message"])
        self.assertEqual(voice, web)
        self.llm.chat.assert_not_awaited()
        self.music.generate_music.assert_not_awaited()
        self.assertFalse(self.verba._satellite_jobs)
