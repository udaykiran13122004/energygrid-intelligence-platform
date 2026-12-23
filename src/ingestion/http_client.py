import time

from http.client import HTTPException
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import (
    Request,
    HTTPRedirectHandler,
    build_opener
)


APPROVED_ENDPOINTS = frozenset({
    "https://api.eia.gov/v2/electricity/rto/region-data/data/",
    "https://api.eia.gov/v2/electricity/rto/fuel-type-data/data/",
    "https://mesonet.agron.iastate.edu/cgi-bin/request/asos.py"
})

RETRYABLE_STATUS_CODES = {
    408, 429, 500, 502, 503, 504
}


class SourceRequestError(RuntimeError):
    pass


class ResponseSizeError(SourceRequestError):
    pass


class NoRedirectHandler(HTTPRedirectHandler):

    def redirect_request(
        self, req, fp, code, msg, headers, newurl
    ):

        return None


_OPENER = build_opener(NoRedirectHandler())


def fetch_bytes(
    endpoint,
    parameters,
    *,
    timeout_seconds=60,
    max_response_bytes=10_000_000,
    attempts=3,
    backoff_seconds=1
):

    if endpoint not in APPROVED_ENDPOINTS:
        raise ValueError("Unapproved source endpoint")

    if type(attempts) is not int or not 1 <= attempts <= 5:
        raise ValueError("Invalid retry attempts")

    if not 1 <= timeout_seconds <= 300:
        raise ValueError("Invalid request timeout")

    if (
        type(max_response_bytes) is not int
        or max_response_bytes <= 0
    ):
        raise ValueError("Invalid response size limit")

    if not 0 <= backoff_seconds <= 10:
        raise ValueError("Invalid retry backoff")

    url = endpoint + "?" + urlencode(
        parameters,
        doseq=True
    )

    request = Request(url)

    for attempt in range(attempts):

        try:

            with _OPENER.open(
                request,
                timeout=timeout_seconds
            ) as response:

                content = response.read(
                    max_response_bytes + 1
                )

                if len(content) > max_response_bytes:

                    raise ResponseSizeError(
                        "Source response exceeds configured limit"
                    )

                return content

        except HTTPError as error:

            status = error.code

            error.close()

            if (
                status not in RETRYABLE_STATUS_CODES
                or attempt == attempts - 1
            ):

                raise SourceRequestError(
                    f"Source HTTP error: {status}"
                ) from None

        except (
            URLError,
            TimeoutError,
            ConnectionError,
            HTTPException
        ):

            if attempt == attempts - 1:

                raise SourceRequestError(
                    "Source connection failed"
                ) from None

        time.sleep(
            backoff_seconds * (2 ** attempt)
        )

    raise SourceRequestError(
        "Source request attempts exhausted"
    )
