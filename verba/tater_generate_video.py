"""Generate short clips from a description or conversation image with Tater."""

try:
    from tater.video.verba import LocalVideoVerba
except ModuleNotFoundError as exc:
    if exc.name not in {"tater.video", "tater.video.verba"}:
        raise
    from tater.extensions.base import ToolVerba
    from tater.extensions.results import action_failure

    class LocalVideoVerba(ToolVerba):
        async def _handle(self, *args, **kwargs):
            return action_failure(
                code="tater_update_required",
                message="Update Tater to a version with built-in video generation to use this Verba.",
            )

        handle_discord = handle_matrix = handle_telegram = handle_voice_core = _handle
        handle_macos = handle_tater_open_webui = handle_little_spud = _handle


class GenerateVideoVerba(LocalVideoVerba):
    name = "tater_generate_video"
    verba_name = "Generate Video"
    version = "1.0.0"
    min_tater_version = "247"
    description = "Create a short video from a description or animate a photo or chat image with Tater’s built-in video models."
    when_to_use = "Create a video clip from text or animate a still image in this chat."
    how_to_use = (
        "Pass the complete scene, motion, camera and sound request. Set use_image for a photo or previous image. "
        "For a specific image supply its artifact ID from this chat. Omit duration unless requested. "
        "Clips last 2 to 5 seconds. FastWan is silent and LTX supports sound. Do not use for editing existing videos."
    )
    usage = '{"function":"tater_generate_video","arguments":{"request":"Animate this photo so the sailboat glides past the lighthouse.","use_image":true}}'
    argument_schema = {
        "type": "object",
        "properties": {
            "request": {"type": "string", "description": "The full natural-language video request, including desired motion and any sound."},
            "use_image": {"type": "boolean", "description": "True to animate an attached or recent image, false for text only. By default only a new attachment is used."},
            "artifact_id": {"type": "string", "description": "Optional ID of a specific image in this conversation."},
            "duration_seconds": {"type": "integer", "minimum": 2, "maximum": 5, "description": "Clip length in whole seconds. Defaults to 3."},
        },
        "required": ["request"],
        "additionalProperties": False,
    }
    common_needs = ["request"]
    tags = ["video", "generation", "animation"]
    platforms = ["webui", "discord", "matrix", "telegram", "voice_core", "macos", "tater_open_webui", "little_spud"]
    waiting_prompt_template = "Briefly acknowledge the video request and say rendering can take a few minutes. Output only that message."

    async def handle_webui(self, args, llm_client, context=None, origin=None):
        return await self._handle(args, context, origin)


verba = GenerateVideoVerba()
