# ClickHouse API

Read-only REST API for 1C event data stored in ClickHouse.

## Data source

- Database: `log_1c`
- Table: `tj_events_wms`
- Period column: `timestamp DateTime64(6, 'Europe/Moscow')`

The API filters the period as **[date_from, date_to)**: the start is inclusive and the end is exclusive. Supply ISO-8601 timestamps with an explicit timezone offset. Values are passed as typed ClickHouse parameters, not concatenated into SQL.

## Run locally

Requires Python 3.12+.

```bash
git clone https://github.com/andreynetrebin/clickhouse-api.git
cd clickhouse-api
git checkout feature/events-period-api
python -m venv .venv
# Windows: .venv\\Scripts\\activate
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```

Set ClickHouse connection details and a long random `API_KEY` in `.env`, then run:

```bash
uvicorn app.main:app --reload
```

- Swagger: http://localhost:8000/docs
- Liveness: http://localhost:8000/health
- ClickHouse connectivity: http://localhost:8000/health/clickhouse

## Events endpoint

`GET /api/v1/events`

Required query parameters:

- `date_from` — inclusive period start, ISO 8601 with timezone
- `date_to` — exclusive period end, ISO 8601 with timezone

Optional filters:

- `event_name`
- `directory_name`
- `t_connectID`
- `fields` — comma-separated allowlisted column names
- `limit` — default 1000, capped by `API_MAX_LIMIT` (default 5000)
- `offset` — default 0
- `include_total` — run an additional count query (default false)

By default the API returns commonly used event fields. Pass `fields` to request additional columns such as `context,sql,sdbl,planSQLText,exception,locks,txt,data`. The API always includes `timestamp`. Unknown column names are rejected.

Example:

```bash
curl -G "http://localhost:8000/api/v1/events" \\
  -H "X-API-Key: YOUR_API_KEY" \\
  --data-urlencode "date_from=2026-12-02T10:00:00+03:00" \\
  --data-urlencode "date_to=2026-12-02T11:00:00+03:00" \\
  --data-urlencode "event_name=CALL" \\
  --data-urlencode "fields=timestamp,event_name,duration_sec,t_connectID,context,sql" \\
  --data-urlencode "limit=500"
```

Response shape:

```json
{
  "data": [],
  "pagination": {
    "limit": 500,
    "offset": 0,
    "returned": 0,
    "total": null,
    "has_more": false
  },
  "filters": {
    "date_from": "2026-12-02T10:00:00+03:00",
    "date_to": "2026-12-02T11:00:00+03:00",
    "event_name": "CALL",
    "directory_name": null,
    "t_connectID": null
  }
}
```

## Security and operations

- Data endpoints require `X-API-Key`. If `API_KEY` is empty, the endpoint fails closed with HTTP 503.
- Queries use ClickHouse read-only mode (`readonly=1`).
- Table and column names are fixed/allowlisted; filter values are bound parameters.
- Keep `.env` out of source control. Use TLS/reverse proxy when exposing the API outside a trusted network.
- `include_total=true` can add query cost on large periods; keep it off unless required.
- Large text columns are opt-in through `fields`.

## Tests

```bash
pip install pytest httpx
pytest -q
```
