import io
import unittest

from urllib.error import HTTPError, URLError
from urllib.parse import urlparse, parse_qs
from unittest.mock import MagicMock, patch

from src.ingestion import http_client


ENDPOINT = (
    "https://api.eia.gov/v2/"
    "electricity/rto/region-data/data/"
)

FAKE_KEY = "synthetic-test-credential"


class HTTPClientTests(unittest.TestCase):

    def setUp(self):

        self.open = self.enterContext(
            patch.object(
                http_client._OPENER,
                "open"
            )
        )

        self.sleep = self.enterContext(
            patch.object(
                http_client.time,
                "sleep"
            )
        )

    def response(self, content):

        response = MagicMock()

        response.__enter__.return_value = response

        response.read.return_value = content

        return response

    def http_error(self, status):

        return HTTPError(
            ENDPOINT + "?api_key=" + FAKE_KEY,
            status,
            "Synthetic HTTP error",
            {},
            io.BytesIO(b"error")
        )

    def fetch(self, **options):

        return http_client.fetch_bytes(
            ENDPOINT,
            {"api_key": FAKE_KEY},
            **options
        )

    def test_successful_request(self):

        self.open.return_value = self.response(b"success")

        self.assertEqual(
            self.fetch(),
            b"success"
        )

        self.assertEqual(self.open.call_count, 1)

        self.sleep.assert_not_called()

    def test_standard_request_headers(self):

        self.open.return_value = self.response(b"success")

        self.fetch()

        request = self.open.call_args.args[0]

        self.assertIsNone(
            request.get_header("User-agent")
        )

        self.assertIsNone(
            request.get_header("Accept")
        )

    def test_request_parameters_and_timeout(self):

        self.open.return_value = self.response(b"success")

        self.fetch(timeout_seconds=30)

        request = self.open.call_args.args[0]

        parameters = parse_qs(
            urlparse(request.full_url).query
        )

        self.assertEqual(
            parameters["api_key"],
            [FAKE_KEY]
        )

        self.assertEqual(
            self.open.call_args.kwargs["timeout"],
            30
        )

    def test_retry_after_server_failure(self):

        self.open.side_effect = [
            self.http_error(503),
            self.response(b"recovered")
        ]

        self.assertEqual(
            self.fetch(),
            b"recovered"
        )

        self.assertEqual(self.open.call_count, 2)

        self.sleep.assert_called_once_with(1)

    def test_rate_limit_retry(self):

        self.open.side_effect = [
            self.http_error(429),
            self.response(b"recovered")
        ]

        self.assertEqual(
            self.fetch(),
            b"recovered"
        )

        self.assertEqual(self.open.call_count, 2)

    def test_connection_failure_recovery(self):

        self.open.side_effect = [
            URLError("Synthetic connection failure"),
            self.response(b"recovered")
        ]

        self.assertEqual(
            self.fetch(),
            b"recovered"
        )

        self.assertEqual(self.open.call_count, 2)

    def test_timeout_recovery(self):

        self.open.side_effect = [
            TimeoutError(),
            self.response(b"recovered")
        ]

        self.assertEqual(
            self.fetch(),
            b"recovered"
        )

        self.assertEqual(self.open.call_count, 2)

    def test_retry_exhaustion(self):

        self.open.side_effect = [
            self.http_error(503),
            self.http_error(503),
            self.http_error(503)
        ]

        with self.assertRaises(
            http_client.SourceRequestError
        ) as caught:

            self.fetch()

        self.assertEqual(self.open.call_count, 3)

        delays = [
            call.args[0]
            for call in self.sleep.call_args_list
        ]

        self.assertEqual(delays, [1, 2])

        self.assertNotIn(
            FAKE_KEY,
            str(caught.exception)
        )

    def test_nonretryable_client_error(self):

        self.open.side_effect = self.http_error(403)

        with self.assertRaises(
            http_client.SourceRequestError
        ) as caught:

            self.fetch()

        self.assertEqual(self.open.call_count, 1)

        self.sleep.assert_not_called()

        self.assertEqual(
            str(caught.exception),
            "Source HTTP error: 403"
        )

    def test_response_size_limit(self):

        response = self.response(b"123456")

        self.open.return_value = response

        with self.assertRaises(
            http_client.ResponseSizeError
        ):

            self.fetch(max_response_bytes=5)

        response.read.assert_called_once_with(6)

        self.sleep.assert_not_called()

    def test_exact_response_size_accepted(self):

        self.open.return_value = self.response(b"12345")

        self.assertEqual(
            self.fetch(max_response_bytes=5),
            b"12345"
        )

    def test_unapproved_endpoint_rejected(self):

        with self.assertRaises(ValueError):

            http_client.fetch_bytes(
                "https://example.com",
                {"api_key": FAKE_KEY}
            )

        self.open.assert_not_called()

    def test_redirect_handler_refuses_redirect(self):

        handler = http_client.NoRedirectHandler()

        result = handler.redirect_request(
            None,
            None,
            302,
            "Found",
            {},
            "https://example.com"
        )

        self.assertIsNone(result)

    def test_redirect_error_not_retried(self):

        self.open.side_effect = self.http_error(302)

        with self.assertRaises(
            http_client.SourceRequestError
        ):

            self.fetch()

        self.assertEqual(self.open.call_count, 1)

        self.sleep.assert_not_called()

    def test_invalid_request_configuration(self):

        scenarios = [
            {"attempts": 0},
            {"attempts": 6},
            {"attempts": True},
            {"timeout_seconds": 0},
            {"timeout_seconds": 301},
            {"max_response_bytes": 0},
            {"max_response_bytes": -1},
            {"backoff_seconds": -1},
            {"backoff_seconds": 11}
        ]

        for options in scenarios:

            with self.subTest(options=options):

                with self.assertRaises(ValueError):

                    self.fetch(**options)

        self.open.assert_not_called()

    def test_connection_error_sanitization(self):

        self.open.side_effect = URLError(
            "Sensitive request URL: " + FAKE_KEY
        )

        with self.assertRaises(
            http_client.SourceRequestError
        ) as caught:

            self.fetch(attempts=1)

        self.assertEqual(
            str(caught.exception),
            "Source connection failed"
        )

        self.assertNotIn(
            FAKE_KEY,
            str(caught.exception)
        )

        self.assertTrue(
            caught.exception.__suppress_context__
        )


if __name__ == "__main__":
    unittest.main()
