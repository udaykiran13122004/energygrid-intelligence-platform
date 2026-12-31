import io
import json
import unittest

from urllib.error import HTTPError, URLError
from unittest.mock import MagicMock, patch

from src.investigation.providers import ollama
from src.investigation.providers.base import ModelProvider


class OllamaProviderTests(unittest.TestCase):

    def setUp(self):

        self.provider = ollama.OllamaProvider(
            timeout_seconds=30,
            max_response_bytes=1024,
        )

        self.open = self.enterContext(
            patch.object(self.provider._opener, "open")
        )

    def response(self, content):

        response = MagicMock()
        response.__enter__.return_value = response
        response.read.return_value = content

        return response

    def test_provider_implements_interface(self):

        self.assertIsInstance(
            self.provider,
            ModelProvider,
        )

    def test_successful_generation(self):

        output = '{"observations":[]}'

        self.open.return_value = self.response(
            json.dumps({
                "message": {"content": output}
            }).encode()
        )

        result = self.provider.generate_json(
            "System prompt",
            "User prompt",
        )

        self.assertEqual(result, output)

    def test_incomplete_generation_is_rejected(self):

        self.open.return_value = self.response(
            json.dumps({
                "done": True,
                "done_reason": "length",
                "message": {
                    "content": '{"recommendations": ['
                },
            }).encode()
        )

        with self.assertRaises(
            ollama.ProviderIncompleteResponseError
        ):
            self.provider.generate_json("system", "user")

    def test_json_schema_is_forwarded_to_ollama(self):

        schema = {
            "type": "object",
            "additionalProperties": False,
            "required": ["requires_human_approval"],
            "properties": {
                "requires_human_approval": {
                    "type": "boolean",
                    "enum": [True],
                },
            },
        }

        self.open.return_value = self.response(
            b'{"message":{"content":"{}"}}'
        )

        self.provider.generate_json(
            "System prompt",
            "User prompt",
            json_schema=schema,
        )

        request = self.open.call_args.args[0]
        payload = json.loads(request.data)

        self.assertEqual(payload["format"], schema)

    def test_invalid_json_schema_rejected_before_request(self):

        invalid_schemas = [
            [],
            "not-a-schema",
            {"bad": float("nan")},
        ]

        for schema in invalid_schemas:
            with self.subTest(schema_type=type(schema).__name__):
                with self.assertRaises(ValueError):
                    self.provider.generate_json(
                        "system",
                        "user",
                        json_schema=schema,
                    )

        self.open.assert_not_called()

    def test_request_configuration(self):

        self.open.return_value = self.response(
            b'{"message":{"content":"{}"}}'
        )

        self.provider.generate_json(
            "System prompt",
            "User prompt",
        )

        request = self.open.call_args.args[0]
        payload = json.loads(request.data)

        self.assertEqual(request.method, "POST")
        self.assertEqual(
            request.full_url,
            ollama.DEFAULT_ENDPOINT,
        )
        self.assertEqual(
            self.open.call_args.kwargs["timeout"],
            30,
        )
        self.assertEqual(
            payload["model"],
            ollama.DEFAULT_MODEL,
        )
        self.assertFalse(payload["stream"])
        self.assertEqual(payload["format"], "json")
        self.assertEqual(
            payload["options"]["temperature"],
            0,
        )

    def test_prompt_not_sent_when_invalid(self):

        scenarios = [
            ("", "valid"),
            ("valid", ""),
            (None, "valid"),
            ("valid", None),
            ("x" * 16385, "valid"),
        ]

        for system, user in scenarios:

            with self.subTest(system=system):

                with self.assertRaises(ValueError):

                    self.provider.generate_json(
                        system,
                        user,
                    )

        self.open.assert_not_called()

    def test_http_error_is_sanitized(self):

        error = HTTPError(
            ollama.DEFAULT_ENDPOINT,
            503,
            "Synthetic error",
            {},
            io.BytesIO(b"secret"),
        )

        self.open.side_effect = error

        with self.assertRaises(
            ollama.ProviderResponseError
        ) as caught:

            self.provider.generate_json("system", "user")

        self.assertEqual(
            str(caught.exception),
            "Ollama HTTP error: 503",
        )

    def test_connection_error(self):

        self.open.side_effect = URLError(
            "Synthetic connection failure"
        )

        with self.assertRaises(
            ollama.ProviderConnectionError
        ):

            self.provider.generate_json("system", "user")

    def test_timeout_error(self):

        self.open.side_effect = TimeoutError()

        with self.assertRaises(
            ollama.ProviderConnectionError
        ):

            self.provider.generate_json("system", "user")

    def test_oversized_http_response(self):

        self.open.return_value = self.response(
            b"x" * 1025
        )

        with self.assertRaises(
            ollama.ProviderResponseSizeError
        ):

            self.provider.generate_json("system", "user")

    def test_invalid_response_json(self):

        self.open.return_value = self.response(
            b"not-json"
        )

        with self.assertRaises(
            ollama.ProviderResponseError
        ):

            self.provider.generate_json("system", "user")

    def test_missing_message_rejected(self):

        self.open.return_value = self.response(
            b'{"unexpected":true}'
        )

        with self.assertRaises(
            ollama.ProviderResponseError
        ):

            self.provider.generate_json("system", "user")

    def test_empty_model_content_rejected(self):

        self.open.return_value = self.response(
            b'{"message":{"content":""}}'
        )

        with self.assertRaises(
            ollama.ProviderResponseError
        ):

            self.provider.generate_json("system", "user")

    def test_unapproved_endpoint_rejected(self):

        endpoints = [
            "https://127.0.0.1:11434/api/chat",
            "http://localhost:11434/api/chat",
            "http://127.0.0.1:9999/api/chat",
            "http://127.0.0.1:11434/api/generate",
            "http://127.0.0.1:11434/api/chat?x=1",
            "http://user@127.0.0.1:11434/api/chat",
        ]

        for endpoint in endpoints:

            with self.subTest(endpoint=endpoint):

                with self.assertRaises(ValueError):

                    ollama.OllamaProvider(
                        endpoint=endpoint
                    )

    def test_invalid_configuration_rejected(self):

        scenarios = [
            {"timeout_seconds": 0},
            {"timeout_seconds": 301},
            {"timeout_seconds": True},
            {"max_response_bytes": 0},
            {"max_response_bytes": 1_000_001},
            {"max_response_bytes": True},
            {"model": ""},
        ]

        for options in scenarios:

            with self.subTest(options=options):

                with self.assertRaises(ValueError):

                    ollama.OllamaProvider(**options)

    def test_redirect_handler_refuses_redirect(self):

        handler = ollama.NoRedirectHandler()

        result = handler.redirect_request(
            None,
            None,
            302,
            "Found",
            {},
            "http://example.com",
        )

        self.assertIsNone(result)

    def test_model_output_size_limit(self):

        output = "x" * (ollama.MAX_OUTPUT_BYTES + 1)

        self.open.return_value = self.response(
            json.dumps({
                "message": {"content": output}
            }).encode()
        )

        with self.assertRaises(
            ollama.ProviderResponseSizeError
        ):

            self.provider.generate_json("system", "user")


if __name__ == "__main__":
    unittest.main()
