"""REST client for the Piwik PRO API."""

from __future__ import annotations

import sys
import time
from http import HTTPStatus
from typing import TYPE_CHECKING, Any

import requests
from singer_sdk.authenticators import APIAuthenticatorBase
from singer_sdk.exceptions import FatalAPIError, RetriableAPIError
from singer_sdk.streams import RESTStream

if sys.version_info >= (3, 12):
    from typing import override
else:
    from typing_extensions import override

if TYPE_CHECKING:
    from collections.abc import Callable, Generator

    from singer_sdk import Tap
    from singer_sdk.helpers.types import Context

# refresh the token this many seconds before it expires
TOKEN_EXPIRY_MARGIN_SECONDS = 60
# wait this long after a retriable error that carries no X-Retry-After header
DEFAULT_RETRY_SECONDS = 10


def normalize_host(value: str) -> str:
    """Turn `chmedia.piwik.pro` or `https://chmedia.piwik.pro/` into a base URL."""
    host = value.strip().rstrip("/")
    if "://" not in host:
        host = f"https://{host}"
    return host


class Throttle:
    """Keeps a minimum gap between HTTP attempts.

    The analytics endpoints allow 60 POST requests per minute and IP, so the
    default gap stays just below that.
    """

    def __init__(self) -> None:
        self._last_attempt_at: float | None = None

    def wait(self, interval: float) -> None:
        """Sleep until `interval` seconds have passed since the last attempt."""
        if self._last_attempt_at is not None:
            remaining = interval - (time.monotonic() - self._last_attempt_at)
            if remaining > 0:
                time.sleep(remaining)
        self._last_attempt_at = time.monotonic()


class PiwikProAuthenticator(APIAuthenticatorBase):
    """OAuth client credentials flow against `/auth/token`.

    Tokens live 30 minutes and the token endpoint is rate limited (60 per minute
    per client and IP), so one token is shared by all streams and refreshed
    shortly before it expires.
    """

    def __init__(self, base_url: str, client_id: str, client_secret: str) -> None:
        super().__init__()
        self._token_url = f"{base_url}/auth/token"
        self._client_id = client_id
        self._client_secret = client_secret
        self._access_token: str | None = None
        self._expires_at = 0.0

    @property
    def access_token(self) -> str:
        """Return a valid access token, fetching a new one when needed."""
        token = self._access_token
        if token is None or time.monotonic() >= self._expires_at:
            token = self._refresh()
        return token

    def _refresh(self) -> str:
        response = requests.post(
            self._token_url,
            json={
                "grant_type": "client_credentials",
                "client_id": self._client_id,
                "client_secret": self._client_secret,
            },
            timeout=60,
        )
        if (
            response.status_code == HTTPStatus.TOO_MANY_REQUESTS
            or response.status_code >= HTTPStatus.INTERNAL_SERVER_ERROR
        ):
            msg = f"Token request failed with {response.status_code}"
            raise RetriableAPIError(msg, response)
        if not response.ok:
            # the body names the problem (e.g. invalid client), never the secret
            msg = f"Token request failed with {response.status_code}: {response.text}"
            raise FatalAPIError(msg)
        payload = response.json()
        token = str(payload["access_token"])
        lifetime = float(payload.get("expires_in") or 1800)
        self._access_token = token
        self._expires_at = time.monotonic() + lifetime - TOKEN_EXPIRY_MARGIN_SECONDS
        return token

    @override
    def authenticate_request(
        self,
        request: requests.PreparedRequest,
    ) -> requests.PreparedRequest:
        request.headers["Authorization"] = f"Bearer {self.access_token}"
        return request


class PiwikProStream(RESTStream):
    """Base stream with shared auth, throttling and retry handling."""

    def __init__(self, tap: Tap, *args: Any, **kwargs: Any) -> None:
        super().__init__(tap, *args, **kwargs)
        # one clock and one token for all streams of a run
        self._throttle: Throttle = getattr(tap, "throttle", None) or Throttle()
        self._authenticator: PiwikProAuthenticator = getattr(
            tap, "piwik_authenticator", None
        ) or PiwikProAuthenticator(
            self.url_base, self.config["client_id"], self.config["client_secret"]
        )

    @override
    @property
    def url_base(self) -> str:
        return normalize_host(str(self.config["account_host"]))

    @property
    def account(self) -> str:
        """Account host without scheme, e.g. `chmedia.piwik.pro`."""
        return self.url_base.split("://", 1)[1]

    @override
    @property
    def authenticator(self) -> PiwikProAuthenticator:
        return self._authenticator

    @override
    @property
    def http_headers(self) -> dict[str, str]:
        return {"User-Agent": "tap-piwik-pro", "Accept-Encoding": "gzip"}

    @override
    def _request(
        self,
        prepared_request: requests.PreparedRequest,
        context: Context | None,
    ) -> requests.Response:
        # every HTTP attempt, retries included, goes through here
        self._throttle.wait(float(self.config.get("request_interval_seconds", 1.1)))
        return super()._request(prepared_request, context)

    @override
    def backoff_wait_generator(self) -> Generator[float, None, None]:
        def wait_seconds(error: Exception) -> float:
            response = getattr(error, "response", None)
            header = response.headers.get("X-Retry-After") if response is not None else None
            try:
                return max(1.0, float(header)) if header else DEFAULT_RETRY_SECONDS
            except ValueError:
                return DEFAULT_RETRY_SECONDS

        return self.backoff_runtime(value=wait_seconds)

    def send(
        self,
        method: str,
        path: str,
        context: Context | None,
        *,
        params: dict[str, Any] | None = None,
        body: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Send one request with retries and return the decoded JSON body."""
        prepared = self.build_prepared_request(
            method=method,
            url=f"{self.url_base}{path}",
            params=params or {},
            json=body,
            headers=self.http_headers,
        )
        request: Callable[..., requests.Response] = self.request_decorator(self._request)
        response = request(prepared, context)
        return response.json()
