# ClickHouse API для журналов 1С и Axelot

Самостоятельный сервис чтения. Дашборд 1c-tj-analytics работает отдельно. В API нет HTML-страниц дашборда или его статических файлов. Интерактивная документация доступна на [Swagger](http://localhost:8001/docs). Все методы данных принимают X-API-Key из .env.

## Быстрый запуск из PowerShell

После установки зависимостей заполните .env по образцу .env.example. Переменные процесса имеют приоритет над .env. Если в сессии задан устаревший пароль, удалите его из окружения этой сессии командой `Remove-Item Env:CLICKHOUSE_PASSWORD -ErrorAction SilentlyContinue`.

```powershell
.\venv\Scripts\python.exe -m uvicorn app.main:app --host 127.0.0.1 --port 8001
```

Docker Compose публикует порт 8001 хоста на 8000 контейнера. Проверка готовности — /health/ready.

## Методы GET под /api/v1

| Путь | Назначение |
|---|---|
| /metadata/sources | Поля, фильтры, поисковые колонки и единицы длительности |
| /tj/ut и /tj/wms | Технологический журнал |
| /jr/wms | Полный ЖР WMS (демо) |
| /axelot | Axelot (демо) |
| /tsd/pairs и /tsd/errors | Пары и ошибки ТСД |
| /locks/{system}/events, /summary, /event | Ожидания, таймауты и взаимоблокировки для ut и wms |
| /performance/{system}/summary, /timeline, /top | Статистика ТЖ, динамика и самые долгие события |
| /diagnostics/wms/trace | Поиск по session_id и опциональному connection_id в ТЖ WMS, полном ЖР, парах и ошибках за период до часа |

Для шести журналов добавьте к базовому пути один из суффиксов.

| Суффикс | Результат |
|---|---|
| /events | Детализация с выбором fields и сортировкой sort=recent или slowest |
| /search | Тот же формат, обязательный text. Для пар search_in=request, response или both (по умолчанию) |
| /summary | Число событий и доступные метрики, опционально group_by |
| /timeline | Сводка по интервалам bucket=minute, hour или day, по умолчанию minute |
| /top и /filters | Значения обязательного group_by и их частоты по убыванию |

Общий формат — data и has_more. Передавайте date_from и date_to с часовым поясом, период [начало, конец) до 24 часов. limit от 1 до 1000, offset до 10000. Фильтры where повторяются. Для trace лимит до 200 применяется независимо к каждому источнику в sources. Совпадение идентификаторов не доказывает причинную связь. В Axelot используйте отдельный поиск по correlation_id. Демо-таблицы могут не покрывать выбранный период.

Специализированные методы /axelot/event и /jr/wms/event получают запись по составному ключу. Поля ключа можно запросить через fields, event_epoch вычисляется из event_time в секундах Unix, log_date соответствует дате записи. Для пар доступен /tsd/pairs/by-row-id/{row_id}. Курсорная выгрузка реализована для пар ТСД. Для /tsd/pairs и /tsd/errors без суффикса действует прежний формат page и page_size.

```powershell
$base = 'http://localhost:8001/api/v1'
$headers = @{'X-API-Key' = $env:API_KEY}
$period = 'date_from=2026-12-10T07:00:00Z&date_to=2026-12-10T07:05:00Z'
Invoke-RestMethod "$base/performance/ut/top?$period&min_ms=500&limit=10" -Headers $headers
Invoke-RestMethod "$base/tsd/pairs/search?$period&text=GetSerialNumber&search_in=both" -Headers $headers
Invoke-RestMethod "$base/diagnostics/wms/trace?$period&session_id=123" -Headers $headers
```

Для примеров задайте API_KEY в окружении клиента. Код маршрутов расположен в app/api/v1, модели в app/schemas, общая диагностика в app/services, построение SQL в app/repositories. Адаптеры прежних методов /api/... и специализированные запросы аналитики остаются в app/analytics. Старые адреса /api/v1/logs и /api/v1/wms/tsd/registration-events доступны без миграции. Для выгрузки также доступен /api/v1/tsd/pairs/export.


### Поиск по телам ТСД

- /api/wms/pairs?body_search=GetSerialNumber ищет в обоих телах и возвращает таблицу интерфейса (start, length).
- /api/v1/wms/tsd/registration-events/search?text=GetSerialNumber&search_in=both возвращает краткие записи (page, page_size). Без search_in ищет только в запросе.
- /api/v1/wms/tsd/registration-events/pairs/export?text=GetSerialNumber&search_in=response&page_size=100 возвращает полные записи. Для следующей страницы передайте pagination.next_cursor как cursor с теми же фильтрами. Без text выгружаются все подходящие пары, с text по умолчанию поиск в обоих телах.

Значения search_in — request, response, both. Для больших выгрузок задавайте date_from и date_to.


## Run locally

Requires Python 3.12+.

```bash
git clone https://github.com/andreynetrebin/clickhouse-api.git
cd clickhouse-api
git checkout feature/wms-tsd-registration-api
python -m venv .venv
# Windows: .venv\\Scripts\\activate
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```

Set ClickHouse connection details and a long random `API_KEY` in `.env`, then run:

```bash
uvicorn app.main:app --port 8001 --reload
```

- Swagger: http://localhost:8001/docs
- Liveness: http://localhost:8001/health
- ClickHouse connectivity: http://localhost:8001/health/clickhouse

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
curl -G "http://localhost:8001/api/v1/events" \\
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


## WMS TSD registration journal

Source tables:

- `log_1c.jr_events_wms_pairs` — request/response pairs.
- `log_1c.jr_events_wms_errors` — registration errors.

All endpoints below require the `X-API-Key` header. Date filters use an inclusive start and exclusive end and accept ISO-8601 timestamps with a timezone.

| Method | Endpoint | Purpose |
|---|---|---|
| GET | `/api/v1/wms/tsd/registration-events` | Combined pairs and errors |
| GET | `/api/v1/wms/tsd/registration-events/pairs` | Pair list, numbered pages |
| GET | `/api/v1/wms/tsd/registration-events/pairs/export` | Pair export in cursor-based pages, including request/response bodies |
| GET | `/api/v1/wms/tsd/registration-events/errors` | Error list |
| GET | `/api/v1/wms/tsd/registration-events/search` | Case-insensitive substring search in request body |
| GET | `/api/v1/wms/tsd/registration-events/pairs/by-row-id/{row_id}` | Exact pair lookup by unique UUID | 
| GET | `/api/v1/wms/tsd/registration-events/pairs/{request_id}` | Legacy lookup by request ID (returns the pair with the greatest row_id when IDs repeat) |

Common filters: `date_from`, `date_to`, `method`, `action`, `device`, `terminal`, `user_name`, `session_id`, `connection_id`.

Numbered list endpoints use `page` (default 1) and `page_size` (default 100, max 1000). The export endpoint uses `page_size` (default 5000, max 5000) and returns `next_cursor`. Pass that value as `cursor` on the next request. The cursor is signed and bound to the original filters; changing filters between pages is rejected. Pair pagination sorts by `request_ts DESC, request_id DESC, row_id DESC`; the unique ClickHouse UUID `row_id` is the final tie-breaker and is included in list/export responses. The export cursor stores all three values, so rows sharing a timestamp and request ID are not skipped or repeated.

Search example:

```http
GET /api/v1/wms/tsd/registration-events/search?text=GetSerialNumber&date_from=2026-11-25T00:00:00Z&date_to=2026-11-26T00:00:00Z&page=1&page_size=100
X-API-Key: YOUR_API_KEY
```

By default search checks `request_body_json`. It returns summary fields; use the pair details endpoint to retrieve complete request and response bodies.

The old `GET /api/v1/events` route remains available without changes. The WMS Tech Log route is also exposed as `GET /api/v1/wms/tech-log/events`. Readiness is available at `GET /health/ready`; `GET /health` remains a liveness check.

## Диагностика

Все три GET-метода требуют X-API-Key. Существующие методы остаются доступны.

- `/api/v1/logs` возвращает каталог полей, фильтров (dimensions), полей текстового поиска и метрик.
- `/api/v1/logs/{source}/events` выдаёт последние события. Задайте fields через запятую для деталей, offset до 10000 для следующей страницы, sort=slowest для самых долгих операций.
- `/api/v1/logs/{source}/summary` считает события и, где есть длительность, число измерений measured, максимум max_ms и приближённые percentiles_ms [p50, p95, p99]. Без измерений перцентили равны null. group_by принимает одну размерность, bucket принимает minute, hour или day (UTC). Сначала идут новые интервалы, внутри них группы по убыванию числа событий.

| source | Таблица | Время | Длительность |
|---|---|---|---|
| tj-wms, tj-ut | tj_events_wms, tj_events_ut | timestamp | duration_sec × 1000 |
| jr-wms | jr_events_wms_full_demo (демо) | event_time | — |
| axelot | axelot_tsd_logs (демо) | timestamp | elapsed_ms |
| pairs | jr_events_wms_pairs | request_ts | elapsed_ms |
| errors | jr_events_wms_errors | event_ts | — |

Для событий и сводок обязательны date_from и date_to с часовым поясом. Интервал [начало, конец) до 24 часов, строки без времени исключены. Повторяйте where=поле=значение для точного совпадения по нескольким полям (И). text ищет подстроку без учёта регистра, min_ms задаёт нижнюю границу длительности. Начинайте с короткого интервала, особенно для поиска по телам сообщений.

Ответ содержит data и has_more. limit по умолчанию 100, максимум 1000 с учётом API_MAX_LIMIT. В сводке limit применяется ко всем группам вместе. Если has_more=true, сузьте период или фильтры. Страницы событий могут смещаться при догрузке данных.

Примеры для Bash с ключом в переменной API_KEY

```bash
logs() {
  curl -G "http://localhost:8001/api/v1/logs/$1" -H "X-API-Key: $API_KEY" \
    --data-urlencode "date_from=2026-12-10T10:00:00+03:00" \
    --data-urlencode "date_to=2026-12-10T10:15:00+03:00" "${@:2}"
}
logs errors/summary -d group_by=device
logs pairs/summary -d group_by=method -d bucket=minute
logs tj-ut/events -d sort=slowest -d min_ms=500 -d fields=event_name,duration_sec,context,sql
logs tj-wms/events -d where=event_name=EXCP -d fields=usr,exception,context
logs jr-wms/summary -d group_by=severity
logs axelot/events --data-urlencode "where=correlation_id=$CORRELATION_ID" -d fields=message,correlation_inferred
```
