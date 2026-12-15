"""Generate an original image with Tater's built-in image engine."""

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


class GenerateImageVerba(LocalImageVerba):
    name = "tater_generate_image"
    verba_name = "Generate Image"
    version = "1.0.0"
    min_tater_version = "247"
    description = "Create an original image from a description with Tater’s built-in image models."
    when_to_use = "Generate a new image, illustration, poster, or artwork from text in Tater."
    how_to_use = "Pass the complete request, preserving the subject, style, and any wording to render. Use Edit Image for changes to an existing photo or image."
    usage = '{"function":"tater_generate_image","arguments":{"request":"Create a watercolor of a dog in a spaceship."}}'
    argument_schema = {
        "type": "object",
        "properties": {"request": {"type": "string", "description": "The complete natural-language request to create a new image."}},
        "required": ["request"],
    }
    common_needs = ["request"]
    tags = ["image", "generation"]
    platforms = ["webui", "discord", "matrix", "telegram", "voice_core", "macos", "tater_open_webui", "little_spud"]
    waiting_prompt_template = "Briefly acknowledge the request for an image. Output only that message."

    async def handle_webui(self, args, llm_client, context=None, origin=None):
        return await self._handle(args, context, origin)


verba = GenerateImageVerba()
