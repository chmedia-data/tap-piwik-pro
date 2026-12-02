"""Piwik PRO tap class."""

from __future__ import annotations

import sys
from functools import cached_property

if sys.version_info >= (3, 12):
    from typing import override
else:
    from typing_extensions import override

from singer_sdk import Tap
from singer_sdk import typing as th

from tap_piwik_pro import streams
from tap_piwik_pro.client import PiwikProAuthenticator, Throttle, normalize_host


class TapPiwikPro(Tap):
    """Singer tap for Piwik PRO raw sessions and events."""

    name = "tap-piwik-pro"

    config_jsonschema = th.PropertiesList(
        th.Property(
            "account_host",
            th.StringType(nullable=False),
            required=True,
            title="Account Host",
            description="Host of the Piwik PRO account, e.g. `example.piwik.pro`.",
        ),
        th.Property(
            "client_id",
            th.StringType(nullable=False),
            required=True,
            title="Client ID",
            description="Client ID of an API key of the account.",
        ),
        th.Property(
            "client_secret",
            th.StringType(nullable=False),
            required=True,
            secret=True,
            title="Client Secret",
            description="Client secret of the API key.",
        ),
        th.Property(
            "start_date",
            th.DateType(nullable=False),
            required=True,
            description="First day to read, in the timezone of each website.",
        ),
        th.Property(
            "website_ids",
            th.ArrayType(th.StringType),
            description="Websites or apps to read raw data for. Empty reads all of the account.",
        ),
        th.Property(
            "lookback_days",
            th.IntegerType(nullable=False),
            default=3,
            description=(
                "Re-read this many days before the bookmark, so late and still open sessions "
                "get their final values."
            ),
        ),
        th.Property(
            "window_days",
            th.IntegerType(nullable=False),
            default=7,
            description="Days per raw data request. Windows with more rows than page_size split.",
        ),
        th.Property(
            "page_size",
            th.IntegerType(nullable=False),
            default=20000,
            description="Rows per raw data request, at most 100000. Each row holds every requested column.",
        ),
        th.Property(
            "session_columns",
            th.ArrayType(th.StringType),
            description="Session columns to request. Empty uses Piwik PRO's preferred list.",
        ),
        th.Property(
            "event_columns",
            th.ArrayType(th.StringType),
            description="Event columns to request. Empty uses Piwik PRO's preferred list.",
        ),
        th.Property(
            "exclude_columns",
            th.ArrayType(th.StringType),
            description=(
                "Glob patterns of columns to leave out of both streams, e.g. "
                "`*_custom_dimension_*` for unused custom slots."
            ),
        ),
        th.Property(
            "request_interval_seconds",
            th.NumberType(nullable=False),
            default=1.1,
            description=(
                "Minimum gap between HTTP attempts, retries included. The analytics API "
                "allows 60 POST requests per minute and IP."
            ),
        ),
    ).to_dict()

    @cached_property
    def throttle(self) -> Throttle:
        """Shared request throttle for all streams of this run."""
        return Throttle()

    @cached_property
    def piwik_authenticator(self) -> PiwikProAuthenticator:
        """Shared token for all streams of this run."""
        return PiwikProAuthenticator(
            normalize_host(str(self.config["account_host"])),
            self.config["client_id"],
            self.config["client_secret"],
        )

    @override
    def discover_streams(self) -> list[streams.PiwikProStream]:
        return [
            streams.WebsitesStream(self),
            streams.SessionsStream(self),
            streams.EventsStream(self),
        ]


if __name__ == "__main__":
    TapPiwikPro.cli()
