"""Bounded local Ollama model provider."""

import json

from http.client import HTTPException
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import (
    HTTPRedirectHandler,
    Request,
    build_opener,
)


DEFAULT_ENDPOINT = "http://127.0.0.1:11434/api/chat"
DEFAULT_MODEL = "qwen2.5:3b"

MAX_RESPONSE_BYTES = 65536
MAX_PROMPT_BYTES = 16384
MAX_OUTPUT_BYTES = 32768


class ProviderError(RuntimeError):
    """Base exception for model provider failures."""


class ProviderConnectionError(ProviderError):
    """The model service could not be reached."""


class ProviderResponseError(ProviderError):
    """The model service returned an invalid response."""


class ProviderResponseSizeError(ProviderResponseError):
    """The model service response exceeded its size limit."""


class ProviderIncompleteResponseError(ProviderResponseError):
    """Ollama stopped generation before completing its response."""



class NoRedirectHandler(HTTPRedirectHandler):

    def redirect_request(
        self,
        req,
        fp,
        code,
        msg,
        headers,
        newurl,
    ):
        return None


def validate_endpoint(endpoint):

    if not isinstance(endpoint, str):
        raise ValueError("Invalid Ollama endpoint.")

    parsed = urlsplit(endpoint)

    if (
        parsed.scheme != "http"
        or parsed.hostname != "127.0.0.1"
        or parsed.port != 11434
        or parsed.path != "/api/chat"
        or parsed.username is not None
        or parsed.password is not None
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError("Unapproved Ollama endpoint.")

    return endpoint


def validate_prompt(value, field):

    if (
        not isinstance(value, str)
        or not value.strip()
        or len(value.encode("utf-8")) > MAX_PROMPT_BYTES
    ):
        raise ValueError(f"Invalid {field}.")


class OllamaProvider:

    def __init__(
        self,
        model=DEFAULT_MODEL,
        endpoint=DEFAULT_ENDPOINT,
        timeout_seconds=120,
        max_response_bytes=MAX_RESPONSE_BYTES,
    ):

        if (
            not isinstance(model, str)
            or not model.strip()
            or len(model) > 128
        ):
            raise ValueError("Invalid model name.")

        if (
            type(timeout_seconds) is not int
            or not 1 <= timeout_seconds <= 300
        ):
            raise ValueError("Invalid provider timeout.")

        if (
            type(max_response_bytes) is not int
            or not 1 <= max_response_bytes <= 1_000_000
        ):
            raise ValueError("Invalid response size limit.")

        self.model = model
        self.endpoint = validate_endpoint(endpoint)
        self.timeout_seconds = timeout_seconds
        self.max_response_bytes = max_response_bytes

        self._opener = build_opener(NoRedirectHandler())

    def generate_json(
        self,
        system_prompt,
        user_prompt,
        json_schema=None,
    ):

        validate_prompt(system_prompt, "system prompt")
        validate_prompt(user_prompt, "user prompt")

        if json_schema is None:
            output_format = "json"
        else:
            if not isinstance(json_schema, dict):
                raise ValueError("Invalid JSON output schema.")

            try:
                schema_bytes = json.dumps(
                    json_schema,
                    separators=(",", ":"),
                    ensure_ascii=True,
                    allow_nan=False,
                ).encode("utf-8")
            except (TypeError, ValueError):
                raise ValueError("Invalid JSON output schema.") from None

            if len(schema_bytes) > MAX_PROMPT_BYTES:
                raise ValueError("JSON output schema exceeds its size limit.")

            output_format = json_schema

        payload = {
            "model": self.model,
            "stream": False,
            "format": output_format,
            "messages": [
                {
                    "role": "system",
                    "content": system_prompt,
                },
                {
                    "role": "user",
                    "content": user_prompt,
                },
            ],
            "options": {
                "temperature": 0,
                "num_predict": 2048,
            },
        }

        body = json.dumps(
            payload,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        ).encode("utf-8")

        request = Request(
            self.endpoint,
            data=body,
            headers={
                "Content-Type": "application/json",
                "Accept": "application/json",
            },
            method="POST",
        )

        try:

            with self._opener.open(
                request,
                timeout=self.timeout_seconds,
            ) as response:

                content = response.read(
                    self.max_response_bytes + 1
                )

        except HTTPError as error:

            status = error.code
            error.close()

            raise ProviderResponseError(
                f"Ollama HTTP error: {status}"
            ) from None

        except (
            URLError,
            TimeoutError,
            ConnectionError,
            HTTPException,
        ):

            raise ProviderConnectionError(
                "Ollama connection failed."
            ) from None

        if len(content) > self.max_response_bytes:

            raise ProviderResponseSizeError(
                "Ollama response exceeds configured limit."
            )

        try:

            response_data = json.loads(content)

        except (
            UnicodeDecodeError,
            json.JSONDecodeError,
        ):

            raise ProviderResponseError(
                "Ollama returned invalid response JSON."
            ) from None

        if not isinstance(response_data, dict):

            raise ProviderResponseError(
                "Ollama response must be an object."
            )

        if response_data.get("done_reason") == "length":
            raise ProviderIncompleteResponseError(
                "Ollama generation reached its output token limit."
            )

        message = response_data.get("message")

        if not isinstance(message, dict):

            raise ProviderResponseError(
                "Ollama response message is missing."
            )

        output = message.get("content")

        if (
            not isinstance(output, str)
            or not output.strip()
        ):

            raise ProviderResponseError(
                "Ollama returned empty model content."
            )

        if len(output.encode("utf-8")) > MAX_OUTPUT_BYTES:

            raise ProviderResponseSizeError(
                "Model output exceeds configured limit."
            )

        return output
