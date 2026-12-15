# mm-history-dump-go

Порт `mm-history-dump` (Mattermost → JSON/TSV/SQLite) на Go. CLI покрывает
область `--fetch-all` / `--skip-threads` оригинала: полное извлечение данных
через Mattermost API v4 со всех команд пользователя, инкрементальными
чекпоинтами, кэшем сырых ответов и досинхронизацией тредов.

## Контейнер для ctx-stack

CLI остаётся отдельным способом работы. Для приватного worker в ctx-stack используйте образ `ghcr.io/h4r7w3l1/mm-sync-worker` с закреплённым digest. [Сборка, публикация и проверка интеграции](docs/worker-image.md).

## Сборка

```powershell
go build -o mm-history-dump.exe ./cmd/mm-history-dump
```

Зависимости — только `modernc.org/sqlite` (pure-Go SQLite, без CGO).

## Использование

```powershell
.\mm-history-dump.exe --fetch-all
.\mm-history-dump.exe --fetch-all --skip-threads
.\mm-history-dump.exe --fetch-all --full
```

- `--fetch-all` — загрузить все данные через API.
- `--skip-threads` — не загружать список тредов и не досинхронизировать ответы.
- `--full` — игнорировать чекпоинты каналов и пересканировать их с самого
  нового сообщения. Обычный (инкрементальный) прогон останавливает канал на
  первой странице, где нет новых или изменённых сообщений, поэтому правки в
  старых постах надёжно подхватываются этим флагом.

При первом запуске рядом с бинарём создаётся `config.ini` — впишите туда
`api_url` (базовый URL API со слэшем на конце) и `api_token` (строка cookie
из браузера). Остальные ключи совпадают с Python-версией, плюс лимиты страниц:

```ini
[DEFAULT]
data_directory = data
output_directory = output
sqlite_path = data\messages.db
replica_paths =
last_update =
auto_update = false
api_url =
api_token =
max_pages_per_channel = 200
max_pages_per_thread = 2000
```

`max_pages_per_*` — предохранители, а не тихое усечение: достижение лимита
помечает соответствующий канал/тред статусом `page_cap_reached`, а итоговый
прогон — `partial_success`. Значение должно быть целым `> 0`; `0`, отрицательные
и нечисловые значения игнорируются с предупреждением в stderr в пользу значения
по умолчанию. Усечённый по лимиту канал сохраняет уже полученные записи, но не
сдвигает контрольную точку — следующий прогон дочитает его с начала. Лимит
списка отслеживаемых тредов помечается как `page_cap_reached` со `scope=team`.

Каталог прогресса по умолчанию — `output\progress`.

## Состояние задачи

Каждый прогон пишет `output\progress\<job_id>.json`:

- `state`: `running`, `success`, `partial_success`, `error`, `cancelled`;
- `stage`: `validate_credentials`, `discover`, `fetch_channels`,
  `fetch_messages`, `backfill_threads`, `finalize`;
- `counters`: `teams`, `users`, `channels`, `posts`, `threads`;
- `coverage`: по записи на команду/канал/тред со статусами `ok`, `error`,
  `page_cap_reached`, `deleted`;
- `last_error`, `error_code`, `started_at`, `finished_at`.

Файл не содержит cookie/токенов. Прерывание по Ctrl+C/SIGTERM даёт
`cancelled`; частичные ошибки каналов и тредов не прерывают прогон, а
переводят его в `partial_success`. Статус создаётся после успешной загрузки
`config.ini`; ошибки аргументов/конфигурации печатаются в stderr и файла
статуса не оставляют. Ошибка открытия БД даёт `error` с
`error_code=db_open_failed`.

Коды выхода: `0` — успех или `partial_success`, `1` — ошибка выполнения,
`2` — ошибка конфигурации/аргументов, `130` — отменено пользователем.

## Структура

- `cmd/mm-history-dump` — CLI (`--fetch-all`, `--skip-threads`, `--full`)
- `internal/config` — чтение/создание `config.ini`, лимиты страниц
- `internal/mm` — HTTP-клиент API v4: типизированные ошибки, повторы
  (429/5xx, `Retry-After`), отмена через `context`, таймаут на запрос
- `internal/job` — DTO статуса прогона и атомарная запись `<job_id>.json`
- `internal/store` — SQLite: схема, UPSERT с проверкой свежести, чекпоинты,
  выборка устаревших тредов и их отметка после бэкфилла
- `internal/export` — записи сообщений, JSON/TSV с побайтовой совместимостью
  формата Python (`ensure_ascii=False`, отступ 2, `\r\n`, `True`/`False`)
- `internal/sync` — оркестрация: все команды, пользователи, каналы, участники,
  посты каналов, прогресс-файлы, последовательная досинхронизация тредов
- `internal/console` — UTF-8 кодовая страница консоли Windows

## Тесты

```powershell
go test ./...
```

`internal/sync` содержит end-to-end тесты на `httptest`-сервере: полный прогон
со статусом `success`, частичный успех при ошибке канала, `page_cap_reached`,
отмена, прерывание по 401, однократная досинхронизация треда и инкрементальный
прогон без повторной загрузки старых постов. `internal/mm` проверяет повторы,
`Retry-After`, отмену и таймауты.
