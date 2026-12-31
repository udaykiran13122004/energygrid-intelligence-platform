"""Provider-independent model interface."""

from typing import Protocol, runtime_checkable


@runtime_checkable
class ModelProvider(Protocol):
    """Minimal interface for structured investigation generation."""

    def generate_json(
        self,
        system_prompt: str,
        user_prompt: str,
        json_schema: dict | None = None,
    ) -> str:
        """Return a JSON response as text."""
        ...
