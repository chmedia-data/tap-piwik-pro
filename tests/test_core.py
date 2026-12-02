"""Unit tests for tap-piwik-pro against a fake Piwik PRO API."""

from __future__ import annotations

import io
import json
from contextlib import redirect_stdout
from datetime import date, datetime, timezone
from typing import Any
from zoneinfo import ZoneInfo

import pytest
import requests

from tap_piwik_pro import client, streams
from tap_piwik_pro.columns import EVENT_COLUMNS, SESSION_COLUMNS
from tap_piwik_pro.tap import TapPiwikPro

CONFIG: dict[str, Any] = {
    "account_host": "example.piwik.pro",
    "client_id": "id",
    "client_secret": "secret",
    "start_date": "2026-11-28",
}
SITE_A = "00000000-0000-0000-0000-00000000000a"
SITE_B = "00000000-0000-0000-0000-00000000000b"
ZURICH = ZoneInfo("Europe/Zurich")


def _response(payload: dict, status: int = 200, headers: dict | None = None) -> requests.Response:
    response = requests.Response()
    response.status_code = status
    response._content = json.dumps(payload).encode()
    response.headers.update(headers or {})
    return response


class FakePiwik:
    """Answers token, apps and raw data requests; rows are keyed by local day."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str, dict | None]] = []
        self.token_requests = 0
        # (website_id, scope) -> {day: [row, ...]}, rows as dicts of column -> value
        self.rows: dict[tuple[str, str], dict[date, list[dict]]] = {}
        self.fail_next: list[requests.Response] = []

    def add(
        self, website_id: str, scope: str, day: date, count: int, *, spread: bool = True
    ) -> None:
        """Add rows to a day, one per hour from 00:30, or all at 10:00 without spread."""
        bucket = self.rows.setdefault((website_id, scope), {}).setdefault(day, [])
        for _ in range(count):
            n = len(bucket)
            moment = f"{n % 24:02d}:30:00" if spread else "10:00:00"
            bucket.append(
                {
                    "session_id": f"{day:%m%d}{n}",
                    "event_id": f"e{day:%m%d}{n}",
                    "visitor_id": "v1",
                    "timestamp": f"{day.isoformat()}T{moment}",
                    "device_type": [1, "Smartphone"],
                    "event_type": [1, "Page view"],
                    "products.sku": ["A"],
                    "session_total_page_views": 3,
                }
            )

    def token(self, body: dict) -> requests.Response:
        self.token_requests += 1
        assert body == {
            "grant_type": "client_credentials",
            "client_id": "id",
            "client_secret": "secret",
        }
        return _response({"token_type": "Bearer", "expires_in": 1800, "access_token": "tok"})

    def send(self, request: requests.PreparedRequest) -> requests.Response:
        body = json.loads(request.body) if request.body else None
        self.calls.append((request.method or "", request.url or "", body))
        assert request.headers["Authorization"] == "Bearer tok"
        if self.fail_next:
            return self.fail_next.pop(0)
        path = (request.url or "").split("piwik.pro", 1)[1].split("?", 1)[0]
        if path == "/api/apps/v2":
            return _response(
                {
                    "meta": {"total": 2},
                    "data": [
                        {"type": "ppms/app", "id": SITE_A, "attributes": {"name": "a.ch"}},
                        {"type": "ppms/app", "id": SITE_B, "attributes": {"name": "b.ch"}},
                    ],
                }
            )
        if path.startswith("/api/apps/v2/"):
            app_id = path.rsplit("/", 1)[1]
            return _response(
                {
                    "data": {
                        "type": "ppms/app",
                        "id": app_id,
                        "attributes": {
                            "name": "a.ch" if app_id == SITE_A else "b.ch",
                            "appType": "web",
                            "urls": ["https://a.ch"],
                            "timezone": "Europe/Zurich",
                            "currency": "CHF",
                            "addedAt": "2024-01-01T00:00:00+00:00",
                            "updatedAt": "2025-01-01T00:00:00+00:00",
                        },
                    }
                }
            )
        scope = "events" if path == "/api/analytics/v1/events/" else "sessions"
        assert body is not None
        return self.raw(scope, body)

    def raw(self, scope: str, body: dict) -> requests.Response:
        # the tap always sends datetimes: date_from inclusive, date_to exclusive
        start = datetime.fromisoformat(body["date_from"])
        end = datetime.fromisoformat(body["date_to"])
        days = self.rows.get((body["website_id"], scope), {})
        matched = [
            row
            for _day, rows in sorted(days.items())
            for row in rows
            if start <= datetime.fromisoformat(row["timestamp"]) < end
        ]
        defaults = ["session_id", "visitor_id", "timestamp"]
        if scope == "events":
            defaults = ["session_id", "event_id", "visitor_id", "timestamp"]
        columns = defaults + [c["column_id"] for c in body["columns"]]
        page = matched[body["offset"] : body["offset"] + body["limit"]]
        data = [[row.get(column) for column in columns] for row in page]
        return _response(
            {"data": data, "meta": {"columns": columns, "count": len(matched), "scope": scope}}
        )


@pytest.fixture
def api(monkeypatch: pytest.MonkeyPatch) -> FakePiwik:
    fake = FakePiwik()

    def fake_post(url: str, json: dict, timeout: int) -> requests.Response:
        assert url == "https://example.piwik.pro/auth/token"
        return fake.token(json)

    monkeypatch.setattr(client.requests, "post", fake_post)
    monkeypatch.setattr(
        requests.Session, "send", lambda _session, request, **_kwargs: fake.send(request)
    )
    monkeypatch.setattr(client.time, "sleep", lambda _seconds: None)
    return fake


def _tap(config: dict | None = None, state: dict | None = None) -> TapPiwikPro:
    return TapPiwikPro(config={**CONFIG, **(config or {})}, state=state)


def _stream(name: str, config: dict | None = None) -> Any:
    return {s.name: s for s in _tap(config).discover_streams()}[name]


def _sync(tap: TapPiwikPro) -> list[dict]:
    out = io.StringIO()
    with redirect_stdout(out):
        tap.sync_all()
    return [json.loads(line) for line in out.getvalue().splitlines() if line.strip()]


def _records(messages: list[dict], stream: str) -> list[dict]:
    return [m["record"] for m in messages if m["type"] == "RECORD" and m["stream"] == stream]


def _raw_calls(api: FakePiwik, scope: str) -> list[dict]:
    return [
        body
        for method, url, body in api.calls
        if method == "POST" and f"/{scope}/" in url and body is not None
    ]


def _freeze_today(monkeypatch: pytest.MonkeyPatch, today: date) -> None:
    class FrozenDatetime(datetime):
        @classmethod
        def now(cls, tz: Any = None) -> FrozenDatetime:
            return cls(today.year, today.month, today.day, 12, tzinfo=tz)

    monkeypatch.setattr(streams, "datetime", FrozenDatetime)


def test_discovers_streams_and_keys() -> None:
    found = {s.name: s for s in _tap().discover_streams()}
    assert set(found) == {"websites", "sessions", "events"}
    assert found["events"].primary_keys == ("website_id", "session_id", "event_id")
    assert found["sessions"].primary_keys == ("website_id", "session_id")


def test_default_columns_cover_preferred_lists() -> None:
    found: dict[str, Any] = {s.name: s for s in _tap().discover_streams()}
    for stream, columns in (("sessions", SESSION_COLUMNS), ("events", EVENT_COLUMNS)):
        properties = found[stream].schema["properties"]
        assert {streams.property_name(c) for c, _ in columns} <= set(properties)
        assert all(t in streams.PIWIK_TYPES for _, t in columns)
    events = found["events"].schema["properties"]
    assert events["products_sku"] == {"type": ["array", "null"]}
    assert events["custom_event_value"] == {"type": ["number", "null"]}
    assert found["sessions"].schema["properties"]["device_type"] == {"type": ["array", "null"]}


def test_configured_columns_replace_defaults() -> None:
    events = _stream("events", {"event_columns": ["event_type", "my_new_column"]})
    assert events.columns == (("event_type", "[int, str]"), ("my_new_column", ""))
    assert "array" in events.schema["properties"]["my_new_column"]["type"]
    assert "event_url" not in events.schema["properties"]


def test_exclude_columns_drops_matching_columns() -> None:
    patterns = ["*_custom_dimension_*", "products.*", "sharepoint_*"]
    events = _stream("events", {"exclude_columns": patterns})
    names = {column for column, _ in events.columns}
    assert "event_custom_dimension_1" not in names
    assert "products.sku" not in names
    assert "sharepoint_action" not in names
    assert {"event_type", "event_url"} <= names
    assert "products_sku" not in events.schema["properties"]
    body = events.request_body(SITE_A, datetime(2026, 11, 1), datetime(2026, 11, 2), 0)
    assert {"column_id": "event_custom_dimension_7"} not in body["columns"]


def test_sync_reads_all_websites_by_window(api: FakePiwik, monkeypatch: pytest.MonkeyPatch) -> None:
    _freeze_today(monkeypatch, date(2026, 12, 2))
    api.add(SITE_A, "events", date(2026, 11, 28), 2)
    api.add(SITE_A, "events", date(2026, 12, 2), 1)
    api.add(SITE_B, "sessions", date(2026, 11, 30), 1)

    messages = _sync(_tap({"window_days": 3}))

    websites = _records(messages, "websites")
    assert [w["id"] for w in websites] == [SITE_A, SITE_B]
    assert websites[0]["timezone"] == "Europe/Zurich"
    assert websites[0]["account"] == "example.piwik.pro"

    events = _records(messages, "events")
    assert len(events) == 3
    first = events[0]
    assert first["website_id"] == SITE_A
    assert first["event_type"] == [1, "Page view"]
    assert "device_type" not in first
    assert first["products_sku"] == ["A"]
    assert first["timestamp"] == "2026-11-28T00:30:00"
    # Zurich is UTC+1 in November
    assert first["timestamp_utc"] == "2026-11-27T23:30:00+00:00"
    sessions = _records(messages, "sessions")
    assert len(sessions) == 1
    assert sessions[0]["device_type"] == [1, "Smartphone"]
    assert sessions[0]["session_total_page_views"] == 3

    windows = [(b["date_from"], b["date_to"]) for b in _raw_calls(api, "events")]
    # 28.11. to the end of 02.12. in windows of 3 days, for both websites
    assert (
        windows
        == [
            ("2026-11-28T00:00:00", "2026-12-01T00:00:00"),
            ("2026-12-01T00:00:00", "2026-12-03T00:00:00"),
        ]
        * 2
    )
    # one token for the whole run
    assert api.token_requests == 1


def test_website_ids_limit_raw_data_but_not_websites(
    api: FakePiwik, monkeypatch: pytest.MonkeyPatch
) -> None:
    _freeze_today(monkeypatch, date(2026, 11, 28))
    messages = _sync(_tap({"website_ids": [SITE_B]}))
    assert len(_records(messages, "websites")) == 2
    assert {b["website_id"] for b in _raw_calls(api, "events")} == {SITE_B}


def test_window_with_too_many_rows_splits(api: FakePiwik, monkeypatch: pytest.MonkeyPatch) -> None:
    _freeze_today(monkeypatch, date(2026, 12, 1))
    for day in (28, 29, 30):
        api.add(SITE_A, "events", date(2026, 11, day), 2)

    messages = _sync(_tap({"website_ids": [SITE_A], "window_days": 4, "page_size": 3}))

    assert len(_records(messages, "events")) == 6
    windows = [(b["date_from"], b["date_to"], b["offset"]) for b in _raw_calls(api, "events")]
    assert windows == [
        ("2026-11-28T00:00:00", "2026-12-02T00:00:00", 0),
        ("2026-11-28T00:00:00", "2026-11-30T00:00:00", 0),
        ("2026-11-28T00:00:00", "2026-11-29T00:00:00", 0),
        ("2026-11-29T00:00:00", "2026-11-30T00:00:00", 0),
        ("2026-11-30T00:00:00", "2026-12-02T00:00:00", 0),
    ]


def test_large_day_splits_into_hours(api: FakePiwik, monkeypatch: pytest.MonkeyPatch) -> None:
    _freeze_today(monkeypatch, date(2026, 11, 28))
    api.add(SITE_A, "events", date(2026, 11, 28), 24)

    messages = _sync(_tap({"website_ids": [SITE_A], "page_size": 7}))

    events = _records(messages, "events")
    assert len(events) == 24
    assert len({e["event_id"] for e in events}) == 24
    calls = _raw_calls(api, "events")
    assert all(b["offset"] == 0 for b in calls)
    assert ("2026-11-28T00:00:00", "2026-11-28T12:00:00") in [
        (b["date_from"], b["date_to"]) for b in calls
    ]


def test_same_minute_over_page_size_pages_by_offset(
    api: FakePiwik, monkeypatch: pytest.MonkeyPatch
) -> None:
    _freeze_today(monkeypatch, date(2026, 11, 28))
    api.add(SITE_A, "events", date(2026, 11, 28), 5, spread=False)

    messages = _sync(_tap({"website_ids": [SITE_A], "page_size": 2}))

    events = _records(messages, "events")
    assert sorted(e["event_id"] for e in events) == [f"e1128{n}" for n in range(5)]
    calls = _raw_calls(api, "events")
    # halved down to a range under two minutes around 10:00, then offsets
    paged = [b for b in calls if b["offset"] > 0]
    assert [b["offset"] for b in paged] == [2, 4]
    for body in paged:
        start = datetime.fromisoformat(body["date_from"])
        assert datetime.fromisoformat(body["date_to"]) - start < streams.MIN_SPLIT * 2
        assert start <= datetime(2026, 11, 28, 10) < datetime.fromisoformat(body["date_to"])


def test_bookmark_per_website_and_lookback(api: FakePiwik, monkeypatch: pytest.MonkeyPatch) -> None:
    _freeze_today(monkeypatch, date(2026, 12, 2))
    state = {
        "bookmarks": {
            "events": {
                "partitions": [
                    {
                        "context": {"website_id": SITE_A},
                        "replication_key": "timestamp_utc",
                        "replication_key_value": "2026-11-30T23:30:00+00:00",
                    }
                ]
            }
        }
    }
    api.add(SITE_A, "events", date(2026, 12, 1), 1)

    messages = _sync(_tap({"lookback_days": 2, "website_ids": [SITE_A]}, state))

    # 23:30 UTC is 01.12. in Zurich, minus two days of lookback
    assert _raw_calls(api, "events")[0]["date_from"] == "2026-11-29T00:00:00"
    # sessions has no bookmark and starts at start_date
    assert _raw_calls(api, "sessions")[0]["date_from"] == "2026-11-28T00:00:00"

    final_state = [m for m in messages if m["type"] == "STATE"][-1]["value"]
    partition = final_state["bookmarks"]["events"]["partitions"][0]
    assert partition["context"] == {"website_id": SITE_A}
    # the row at 00:30 local on 01.12.
    assert partition["replication_key_value"] == "2026-11-30T23:30:00+00:00"


def test_bookmark_advances_after_each_window(
    api: FakePiwik, monkeypatch: pytest.MonkeyPatch
) -> None:
    _freeze_today(monkeypatch, date(2026, 12, 1))
    api.add(SITE_A, "events", date(2026, 11, 28), 3)
    api.add(SITE_A, "events", date(2026, 11, 30), 2)

    messages = _sync(_tap({"website_ids": [SITE_A], "window_days": 1}))

    bookmarks = []
    for message in messages:
        if message["type"] != "STATE" or "events" not in message["value"]["bookmarks"]:
            continue
        for partition in message["value"]["bookmarks"]["events"].get("partitions", []):
            assert "progress_markers" not in partition
            if value := partition.get("replication_key_value"):
                bookmarks.append(value)
    assert bookmarks == sorted(bookmarks)
    assert bookmarks[-1] == "2026-11-30T00:30:00+00:00"
    events = _records(messages, "events")
    assert [e["timestamp_utc"] for e in events] == sorted(e["timestamp_utc"] for e in events)


def test_lookback_never_goes_before_start_date() -> None:
    stream = _stream("events", {"lookback_days": 30})
    stream.get_starting_timestamp = lambda _context: datetime(2026, 11, 30, tzinfo=timezone.utc)
    assert stream.first_day({"website_id": SITE_A}, ZURICH) == date(2026, 11, 28)


def test_request_body_shape() -> None:
    stream = _stream("sessions", {"page_size": 500})
    body = stream.request_body(SITE_A, datetime(2026, 11, 1), datetime(2026, 11, 7, 12), 0)
    assert body["date_from"] == "2026-11-01T00:00:00"
    assert body["date_to"] == "2026-11-07T12:00:00"
    assert body["limit"] == 500
    assert body["format"] == "json"
    assert {"column_id": "session_entry_url"} in body["columns"]


def test_rate_limit_waits_for_retry_after(api: FakePiwik, monkeypatch: pytest.MonkeyPatch) -> None:
    _freeze_today(monkeypatch, date(2026, 11, 28))
    sleeps: list[float] = []
    monkeypatch.setattr("time.sleep", sleeps.append)
    api.fail_next = [_response({"errors": []}, 429, {"X-Retry-After": "7"})]

    messages = _sync(_tap({"website_ids": [SITE_A]}))

    assert len(_records(messages, "websites")) == 2
    # backoff adds up to a second of jitter
    assert any(7.0 <= seconds < 8.0 for seconds in sleeps)


def test_token_is_refreshed_after_expiry(api: FakePiwik, monkeypatch: pytest.MonkeyPatch) -> None:
    clock = {"now": 1000.0}
    monkeypatch.setattr(client.time, "monotonic", lambda: clock["now"])
    auth = client.PiwikProAuthenticator("https://example.piwik.pro", "id", "secret")
    assert auth.access_token == "tok"
    clock["now"] += 1700
    assert auth.access_token == "tok"
    assert api.token_requests == 1
    clock["now"] += 100
    assert auth.access_token == "tok"
    assert api.token_requests == 2


def test_to_utc_handles_dst_and_missing_values() -> None:
    assert streams.to_utc("2026-07-01T12:00:00", ZURICH) == "2026-07-01T10:00:00+00:00"
    assert streams.to_utc(None, ZURICH) is None
    assert streams.to_utc("not a date", ZURICH) is None


def test_throttle_waits_between_attempts(monkeypatch: pytest.MonkeyPatch) -> None:
    clock = {"now": 100.0}
    sleeps: list[float] = []

    def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)
        clock["now"] += seconds

    monkeypatch.setattr(client.time, "monotonic", lambda: clock["now"])
    monkeypatch.setattr(client.time, "sleep", fake_sleep)
    throttle = client.Throttle()

    throttle.wait(1.1)
    clock["now"] += 0.5
    throttle.wait(1.1)

    assert sleeps == [pytest.approx(0.6)]


def test_streams_share_throttle_and_token() -> None:
    tap = _tap()
    found = tap.discover_streams()
    assert all(s._throttle is tap.throttle for s in found)
    assert all(s.authenticator is tap.piwik_authenticator for s in found)
