# mm-history-dump-go

Порт `mm-history-dump` (Mattermost → JSON/TSV/SQLite) на Go. CLI покрывает
область `--fetch-all` / `--skip-threads` оригинала: полное извлечение данных
через Mattermost API v4 с инкрементальными чекпоинтами, кэшем сырых ответов
и досинхронизацией пропущенных тредов.

## Сборка

```powershell
go build -o mm-history-dump.exe ./cmd/mm-history-dump
```

Зависимости — только `modernc.org/sqlite` (pure-Go SQLite, без CGO).

## Использование

```powershell
.\mm-history-dump.exe --fetch-all
.\mm-history-dump.exe --fetch-all --skip-threads
```

При первом запуске рядом с бинарём создаётся `config.ini` — впишите туда
`api_url` (базовый URL API со слэшем на конце) и `api_token` (строка cookie
из браузера). Остальные ключи совпадают с Python-версией:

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
```

Каталог прогресса по умолчанию — `output\progress`.

## Структура

- `cmd/mm-history-dump` — CLI (`--fetch-all`, `--skip-threads`)
- `internal/config` — чтение/создание `config.ini`
- `internal/mm` — HTTP-клиент API v4 и типы ответов
- `internal/store` — SQLite: схема, UPSERT с проверкой свежести, чекпоинты
- `internal/export` — записи сообщений, JSON/TSV с побайтовой совместимостью
  формата Python (`ensure_ascii=False`, отступ 2, `\r\n`, `True`/`False`)
- `internal/sync` — оркестрация: команды, треды, участники, посты каналов,
  прогресс-файлы, досинхронизация тредов (8 воркеров)
- `internal/console` — UTF-8 кодовая страница консоли Windows

## Тесты

```powershell
go test ./...
```

`internal/sync` содержит end-to-end тест на `httptest`-сервере: корень треда
с `reply_count=2`, где второй ответ виден только через thread endpoint —
проверяет и файлы каналов, и досинхронизацию тредов.
