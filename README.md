# tap-piwik-pro

Singer tap for [Piwik PRO](https://developers.piwik.pro/) raw data, built with the [Meltano Singer SDK](https://sdk.meltano.com). It extracts the raw sessions and events of every website of one Piwik PRO account through the [raw data API](https://developers.piwik.pro/reference/post_api-analytics-v1-events).

## Streams

| Stream | Endpoint | Key | Notes |
| --- | --- | --- | --- |
| `websites` | `GET /api/apps/v2`, `GET /api/apps/v2/{id}` | `id` | Websites and apps of the account with their settings. `timezone` decides which day a raw row belongs to. `attributes` holds the full app details. |
| `sessions` | `POST /api/analytics/v1/sessions/` | `website_id`, `session_id` | One row per session with the session scope columns. |
| `events` | `POST /api/analytics/v1/events/` | `website_id`, `session_id`, `event_id` | One row per event with the event scope columns. Session attributes join on `session_id`. |

`sessions` and `events` are children of `websites`, so the tap always reads the website list first; its records are only emitted when the stream is selected.

Every raw row carries `website_id`, `account`, the ids the API returns by default (`session_id`, `visitor_id`, and `event_id` for events), `timestamp` (day and time in the website's timezone, as returned) and `timestamp_utc`, which the tap derives from `timestamp` and the website timezone.

### Columns

By default the tap requests Piwik PRO's preferred session and event column lists from the [Exporter reference](https://developers.piwik.pro/reference/exporter), including personal data such as IP addresses, `browser_fingerprint`, `cookie_id`, `user_id` and location. `tap_piwik_pro/columns.py` holds these lists with the types from the [metrics and dimensions reference](https://developers.piwik.pro/reference/piwik-pro-metrics-dimensions). The settings `session_columns` and `event_columns` replace them; columns the tap has no type for load as variants. `exclude_columns` drops columns by glob pattern from either list, for example the 200 custom dimension slots of an account that uses none: every requested column costs time in the API and in the target, also when it is always empty.

Columns are loaded as the API returns them:

- Enum dimensions (`device_type`, `event_type`, `browser_name`, ...) come as `[id, label]` pairs.
- Product columns (`products.sku`, ...) are arrays, one entry per product. The dot becomes an underscore (`products_sku`).
- Ids come as strings.

## Sync

Each website is one state partition with its own bookmark on `timestamp_utc`. A run reads from the bookmark minus `lookback_days` (or `start_date` without one) to the end of today in the website's timezone, `window_days` days per request. The raw data API says nothing about when a day is final, and sessions stay open for 30 minutes after their last event, so the lookback re-reads the last days and the target replaces rows by key.

Windows are half-open ranges of local wall time, sent as datetimes (`date_from` inclusive, `date_to` exclusive). A request returns at most `page_size` rows (API maximum 100000) and `meta.count`, the total for the window. The raw endpoints document no ordering, so the tap does not rely on offset pages: a window that holds more rows than one page is halved, into single days and then hours, until each part fits. Only a range under two minutes that still does not fit falls back to offset paging, with a warning. In a test over a 20k-row day, offset pages of 5000 returned exactly the rows of a single request, in the same order.

Windows are read in ascending order and each response is sorted by time, so the bookmark advances after every window and an interrupted run (for example the first backfill) resumes where it stopped.

Data volume decides the run time, not the rate limit: a request for 20k rows with the default columns takes about 10 seconds, and a page of 20k rows needs about 1 GB of memory.

## Rate limits

- The analytics endpoints allow 60 POST requests per minute and IP. All streams of a run share one throttle that keeps `request_interval_seconds` (default 1.1) between attempts.
- A 429 is retried after the `X-Retry-After` the API sends.
- The token endpoint allows 60 requests per minute per client and IP. All streams share one token, refreshed a minute before its 30 minutes run out.

## Configuration

| Setting | Default | Description |
| --- | --- | --- |
| `account_host` | | Host of the account, e.g. `example.piwik.pro` |
| `client_id` | | Client ID of an API key (Menu > Profile > API keys). The key sees what its user sees. |
| `client_secret` | | Client secret of the API key |
| `start_date` | | First day to read, in each website's timezone |
| `website_ids` | all | Websites or apps to read raw data for |
| `lookback_days` | `3` | Days before the bookmark to re-read |
| `window_days` | `7` | Days per raw data request |
| `page_size` | `20000` | Rows per raw data request, at most 100000. With the default columns a row has about 330 values, so a larger page needs a lot of memory. |
| `session_columns` | preferred list | Session columns to request |
| `event_columns` | preferred list | Event columns to request |
| `exclude_columns` | | Glob patterns of columns to leave out, e.g. `*_custom_dimension_*` |
| `request_interval_seconds` | `1.1` | Minimum gap between HTTP attempts |

Settings can come from environment variables (`TAP_PIWIK_PRO_ACCOUNT_HOST`, `TAP_PIWIK_PRO_CLIENT_ID`, ...) with `--config ENV`, see `.env.example`.

A request answered with `403 No valid license found.` means the account's plan has no raw data API access.

## Development

```bash
just sync
just test
just lint
cp .env.example .env  # fill in the key
just run
```
