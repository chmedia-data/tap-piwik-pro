"""Stream definitions for tap-piwik-pro."""

from __future__ import annotations

import sys
from datetime import date, datetime, time, timedelta, timezone
from fnmatch import fnmatchcase
from typing import TYPE_CHECKING, Any, ClassVar
from zoneinfo import ZoneInfo

from singer_sdk import typing as th

from tap_piwik_pro.client import PiwikProStream
from tap_piwik_pro.columns import EVENT_COLUMNS, SESSION_COLUMNS

if sys.version_info >= (3, 12):
    from typing import override
else:
    from typing_extensions import override

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

    from singer_sdk import Tap
    from singer_sdk.helpers.types import Context
    from singer_sdk.pagination import BaseAPIPaginator

APPS_PAGE_SIZE = 1000
# a window is not split below this; a smaller window over page_size pages by offset
MIN_SPLIT = timedelta(minutes=1)

# Piwik PRO column types (metrics and dimensions reference) to JSON schema types.
# Enum dimensions come back as [id, label] pairs and stay arrays.
_STRING = {"type": ["string", "null"]}
_ARRAY = {"type": ["array", "null"]}
# any JSON value; target-snowflake loads a type list with array or object as VARIANT
_ANY = {"type": ["string", "number", "integer", "boolean", "array", "object", "null"]}
PIWIK_TYPES: dict[str, dict[str, Any]] = {
    "str": _STRING,
    "str_nocase": _STRING,
    "hex": _STRING,
    "ipv4": _STRING,
    "ipv6": _STRING,
    "int": {"type": ["integer", "null"]},
    "int(0,1)": {"type": ["integer", "null"]},
    "float": {"type": ["number", "null"]},
    "date": {"type": ["string", "null"], "format": "date"},
    "[int, str]": _ARRAY,
    "[str, str]": _ARRAY,
    "array": _ARRAY,
    "array(uuid)": _ARRAY,
}


def property_name(column_id: str) -> str:
    """Name of the record property for an API column (`products.sku` -> `products_sku`)."""
    return column_id.replace(".", "_")


class WebsitesStream(PiwikProStream):
    """Websites and apps of the account, with the settings from the app details.

    Parent of the raw data streams: each website it emits becomes one partition
    of `events` and `sessions`, filtered by `website_ids` when that is set.
    """

    name = "websites"
    path = "/api/apps/v2"
    primary_keys = ("id",)
    replication_key = None
    schema = th.PropertiesList(
        th.Property("id", th.StringType, required=True),
        th.Property("account", th.StringType),
        th.Property("name", th.StringType),
        th.Property("app_type", th.StringType),
        th.Property("urls", th.ArrayType(th.StringType)),
        th.Property("timezone", th.StringType),
        th.Property("currency", th.StringType),
        th.Property("added_at", th.DateTimeType),
        th.Property("updated_at", th.DateTimeType),
        th.Property("attributes", th.ObjectType(additional_properties=True)),
    ).to_dict()

    @override
    def get_new_paginator(self) -> BaseAPIPaginator | None:
        return None

    @override
    def get_records(self, context: Context | None) -> Iterable[dict[str, Any]]:
        offset = 0
        while True:
            page = self.send(
                "GET",
                self.path,
                context,
                params={"offset": offset, "limit": APPS_PAGE_SIZE, "sort": "addedAt"},
            )
            apps = page.get("data") or []
            for app in apps:
                details = self.send("GET", f"{self.path}/{app['id']}", context)
                yield self._record(details.get("data") or app)
            offset += len(apps)
            total = int((page.get("meta") or {}).get("total") or 0)
            if not apps or offset >= total:
                return

    def _record(self, app: dict[str, Any]) -> dict[str, Any]:
        attributes = app.get("attributes") or {}
        return {
            "id": app["id"],
            "account": self.account,
            "name": attributes.get("name"),
            "app_type": attributes.get("appType"),
            "urls": attributes.get("urls"),
            "timezone": attributes.get("timezone"),
            "currency": attributes.get("currency"),
            "added_at": attributes.get("addedAt"),
            "updated_at": attributes.get("updatedAt"),
            "attributes": attributes,
        }

    @override
    def generate_child_contexts(
        self,
        record: dict[str, Any],
        context: Context | None,
    ) -> Iterable[Context | None]:
        wanted = self.config.get("website_ids")
        if wanted and record["id"] not in wanted:
            return
        yield {"website_id": record["id"], "timezone": record.get("timezone") or "UTC"}


class RawDataStream(PiwikProStream):
    """Raw sessions or events of one website, read in windows of local time.

    Windows are half-open ranges of wall time in the website's timezone, whole days
    unless split. A window that holds more rows than `page_size` is halved until it
    fits, down to `MIN_SPLIT`: the raw endpoints document no ordering, so offset
    pages over one query are not guaranteed to be disjoint. Only a window that
    cannot be split further falls back to offsets.
    """

    parent_stream_type = WebsitesStream
    replication_key = "timestamp_utc"
    # Windows are disjoint and read in ascending order, and each response is sorted by
    # time before it is emitted, so the bookmark can advance after every window and an
    # interrupted backfill resumes where it stopped. Only the offset fallback and the
    # repeated hour at the end of DST can step back a little; a bookmark that is a bit
    # low only re-reads rows the target replaces by key, so the order is not enforced.
    is_sorted = True
    check_sorted = False

    # columns the API returns without being asked for, in addition to timestamp
    id_columns: ClassVar[tuple[str, ...]]
    default_columns: ClassVar[tuple[tuple[str, str], ...]]
    columns_setting: ClassVar[str]

    def __init__(self, tap: Tap, *args: Any, **kwargs: Any) -> None:
        self.columns = self.columns_for(tap.config)
        kwargs.setdefault("schema", self.schema_for(self.columns))
        super().__init__(tap, *args, **kwargs)
        # one bookmark per website; the timezone in the context is not part of it
        self.state_partitioning_keys = ["website_id"]

    @classmethod
    def columns_for(cls, config: Mapping[str, Any]) -> tuple[tuple[str, str], ...]:
        """Columns to request, as (column_id, Piwik PRO type), without excluded ones."""
        configured = config.get(cls.columns_setting)
        columns = cls.default_columns
        if configured:
            known = dict(cls.default_columns)
            columns = tuple((column, known.get(column, "")) for column in configured)
        patterns = config.get("exclude_columns") or []
        return tuple(
            (column, piwik_type)
            for column, piwik_type in columns
            if not any(fnmatchcase(column, pattern) for pattern in patterns)
        )

    @classmethod
    def schema_for(cls, columns: tuple[tuple[str, str], ...]) -> dict[str, Any]:
        """Schema of the records for the requested columns."""
        properties: dict[str, Any] = {
            "website_id": {"type": ["string"]},
            "account": _STRING,
            **{column: _STRING for column in cls.id_columns},
            # day and time in the website's timezone, as the API returns it
            "timestamp": {"type": ["string", "null"], "format": "date-time"},
            "timestamp_utc": {"type": ["string", "null"], "format": "date-time"},
        }
        for column, piwik_type in columns:
            # unknown types (columns added through the setting) load as variants
            properties[property_name(column)] = PIWIK_TYPES.get(piwik_type, _ANY)
        return {"type": "object", "properties": properties}

    @override
    def get_new_paginator(self) -> BaseAPIPaginator | None:
        return None

    def first_day(self, context: Context | None, tz: ZoneInfo) -> date:
        """First day to read: the bookmark minus `lookback_days`, not before `start_date`."""
        start_date = date.fromisoformat(str(self.config["start_date"])[:10])
        bookmark = self.get_starting_timestamp(context)
        if bookmark is None:
            return start_date
        if bookmark.tzinfo is None:
            bookmark = bookmark.replace(tzinfo=timezone.utc)
        lookback = timedelta(days=int(self.config.get("lookback_days", 3)))
        return max(start_date, bookmark.astimezone(tz).date() - lookback)

    @override
    def get_records(self, context: Context | None) -> Iterable[dict[str, Any]]:
        if not context:
            msg = f"{self.name} needs a website context"
            raise RuntimeError(msg)
        tz = ZoneInfo(str(context.get("timezone") or "UTC"))
        first_day = self.first_day(context, tz)
        # windows are half-open ranges of local wall time, the last one ends tonight
        start = datetime.combine(first_day, time())
        stop = datetime.combine(datetime.now(tz).date() + timedelta(days=1), time())
        window = timedelta(days=max(1, int(self.config.get("window_days", 7))))
        self.logger.info(
            "Reading %s of website %s from %s to %s",
            self.name,
            context["website_id"],
            start,
            stop,
        )
        while start < stop:
            end = min(start + window, stop)
            yield from self.read_window(context, tz, start, end)
            start = end

    def request_body(self, website_id: str, start: datetime, end: datetime, offset: int) -> dict:
        """Body of one raw data request for the local time range [start, end)."""
        return {
            "website_id": website_id,
            # as datetimes, date_from is inclusive and date_to exclusive
            "date_from": start.isoformat(timespec="seconds"),
            "date_to": end.isoformat(timespec="seconds"),
            "columns": [{"column_id": column} for column, _ in self.columns],
            "offset": offset,
            "limit": int(self.config.get("page_size", 20000)),
            "format": "json",
        }

    def read_window(
        self,
        context: Context,
        tz: ZoneInfo,
        start: datetime,
        end: datetime,
    ) -> Iterable[dict[str, Any]]:
        """Read all rows of [start, end), halving the range while it holds more than a page."""
        website_id = str(context["website_id"])
        page = self.send(
            "POST", self.path, context, body=self.request_body(website_id, start, end, 0)
        )
        rows = page.get("data") or []
        total = int((page.get("meta") or {}).get("count") or 0)
        if total > len(rows) and end - start >= 2 * MIN_SPLIT:
            middle = start + (end - start) // 2
            middle = middle.replace(second=0, microsecond=0)
            self.logger.info(
                "%s of %s from %s to %s has %d rows, splitting at %s",
                self.name,
                website_id,
                start,
                end,
                total,
                middle,
            )
            yield from self.read_window(context, tz, start, middle)
            yield from self.read_window(context, tz, middle, end)
            return

        self.logger.info(
            "%s of %s from %s to %s: %d rows", self.name, website_id, start, end, total
        )
        yield from self.records(page, context, tz)
        offset = len(rows)
        if offset < total:
            self.logger.warning(
                "%s of %s from %s to %s has %d rows, more than page_size; paging by offset",
                self.name,
                website_id,
                start,
                end,
                total,
            )
        while 0 < offset < total:
            page = self.send(
                "POST", self.path, context, body=self.request_body(website_id, start, end, offset)
            )
            rows = page.get("data") or []
            if not rows:
                break
            yield from self.records(page, context, tz)
            offset += len(rows)

    def records(
        self,
        page: dict[str, Any],
        context: Context,
        tz: ZoneInfo,
    ) -> Iterable[dict[str, Any]]:
        """Turn the rows of a `format: json` response into records keyed by column."""
        names = [property_name(c) for c in (page.get("meta") or {}).get("columns") or []]
        records = []
        for row in page.get("data") or []:
            record = dict(zip(names, row, strict=False))
            record["website_id"] = context["website_id"]
            record["account"] = self.account
            record["timestamp_utc"] = to_utc(record.get("timestamp"), tz)
            records.append(record)
        records.sort(key=lambda record: record["timestamp_utc"] or "")
        yield from records


def to_utc(value: object, tz: ZoneInfo) -> str | None:
    """Convert a local `timestamp` of the website to an ISO UTC timestamp."""
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=tz)
    return parsed.astimezone(timezone.utc).isoformat()


class SessionsStream(RawDataStream):
    """Raw sessions, one row per session with session scope columns."""

    name = "sessions"
    path = "/api/analytics/v1/sessions/"
    primary_keys = ("website_id", "session_id")
    id_columns = ("session_id", "visitor_id")
    default_columns = SESSION_COLUMNS
    columns_setting = "session_columns"


class EventsStream(RawDataStream):
    """Raw events with event scope columns; session attributes join on `session_id`."""

    name = "events"
    path = "/api/analytics/v1/events/"
    primary_keys = ("website_id", "session_id", "event_id")
    id_columns = ("session_id", "event_id", "visitor_id")
    default_columns = EVENT_COLUMNS
    columns_setting = "event_columns"
