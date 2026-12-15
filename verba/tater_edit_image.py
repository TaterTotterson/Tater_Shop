"""Edit an existing image with Tater's built-in image engine."""

try:
    from tater.images.verba import LocalImageVerba
except ModuleNotFoundError as exc:
    if exc.name not in {"tater.images", "tater.images.verba"}:
        raise
    from tater.extensions.base import ToolVerba
    from tater.extensions.results import action_failure

    class LocalImageVerba(ToolVerba):
        async def _handle(self, *args, **kwargs):
            return action_failure(
                code="tater_update_required",
                message="Update Tater to a version with built-in image generation to use this Verba.",
            )

        handle_discord = handle_matrix = handle_telegram = handle_voice_core = _handle
        handle_macos = handle_tater_open_webui = handle_little_spud = _handle


class EditImageVerba(LocalImageVerba):
    name = "tater_edit_image"
    verba_name = "Edit Image"
    version = "1.0.0"
    min_tater_version = "247"
    mode = "edit"
    description = "Change an attached or recent chat image with Tater’s built-in image editing models."
    when_to_use = "Edit an existing photo or chat image according to the user’s instructions."
    how_to_use = "Pass the full editing request. Use the current attachment or recent image in this chat. Supply an artifact ID from the chat when the user identifies a specific image."
    usage = '{"function":"tater_edit_image","arguments":{"request":"Add a red scarf to the dog in this photo."}}'
    argument_schema = {
        "type": "object",
        "properties": {
            "request": {"type": "string", "description": "The complete natural-language description of what to change in the image."},
            "artifact_id": {"type": "string", "description": "Optional ID of the referenced image from the current conversation’s available artifacts."},
        },
        "required": ["request"],
    }
    common_needs = ["request"]
    tags = ["image", "editing"]
    platforms = ["webui", "discord", "matrix", "telegram", "voice_core", "macos", "tater_open_webui", "little_spud"]
    waiting_prompt_template = "Briefly acknowledge the request to edit the image. Output only that message."

    async def handle_webui(self, args, llm_client, context=None, origin=None):
        return await self._handle(args, context, origin)


verba = EditImageVerba()
