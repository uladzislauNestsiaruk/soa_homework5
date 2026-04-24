# Домашнее задание №5 — Online Cinema: Event Streaming + Analytics Pipeline

Сквозной pipeline обработки событий онлайн-кинотеатра:
**Kafka (2 брокера, KRaft) → ClickHouse (Kafka Engine + MergeTree) → Aggregation Service → PostgreSQL → S3 (MinIO)**, с дашбордами в **Grafana** и версионированием схем через **Schema Registry** (Avro).

Весь стенд поднимается одной командой `docker compose up -d --build`. Тесты запускаются одним скриптом.

---

## Быстрый старт

```bash
./run.sh          # собрать и запустить всё (docker compose up -d --build)
./run_tests.sh    # запустить полный набор проверок
```

Основные эндпоинты после старта:

| Сервис | URL | Примечания |
|---|---|---|
| Producer HTTP API | <http://localhost:8000/docs> | Swagger UI |
| Aggregator HTTP API | <http://localhost:8001/docs> | ручной пересчёт / экспорт |
| ClickHouse HTTP | <http://localhost:8123> | user `default`, без пароля |
| Schema Registry | <http://localhost:8081/subjects> | зарегистрированные Avro-схемы |
| Grafana | <http://localhost:3000> | анонимный доступ с правами admin |
| MinIO Console | <http://localhost:9002> | `minioadmin` / `minioadmin` |
| PostgreSQL | `localhost:5432` | `analytics` / `analytics` |
| Kafka | `localhost:9092`, `localhost:9093` | 2 брокера |

---

## Архитектура

```
Movie Service (Producer) ─► Kafka (movie-events, 3 партиции, RF=2)
                              │
                              ▼
                      ClickHouse Kafka Engine
                              │  (Materialized View)
                              ▼
                      ClickHouse MergeTree (raw)
                              │
                              ▼
                      Aggregation Service ──► PostgreSQL (aggregates)
                          │        │
                          │        └──► S3 / MinIO (ежедневный CSV)
                          ▼
                        Grafana (читает agg_daily из ClickHouse)
```

Schema Registry хранит Avro-схему; на неё ссылаются и продюсер, и ClickHouse. ClickHouse использует формат `AvroConfluent` и читает сообщения напрямую из Kafka.

---

## Соответствие пунктам задания (1–10 баллов)

### 1. Kafka topic + схема (1 балл)

- Avro-схема в [schemas/movie_event.avsc](schemas/movie_event.avsc) содержит все обязательные поля: `event_id (UUID)`, `user_id`, `movie_id`, `event_type (enum)`, `timestamp (logical timestamp-millis)`, `device_type (enum)`, `session_id`, `progress_seconds (nullable int)`.
- Регистрируется в **Schema Registry** при первой публикации события продюсером (AvroSerializer делает это автоматически) под subject `movie-events-value`.
- Топик `movie-events` создаётся контейнером `kafka-init` с **3 партициями**, `replication.factor=2`, `min.insync.replicas=1`.
- **Ключ партиционирования = `user_id`**. Обоснование: для аналитики критичен порядок событий одного пользователя (VIEW_STARTED должен прийти раньше VIEW_FINISHED в рамках одной сессии, а session_id привязан к user_id). Порядок на уровне фильма для задачи не нужен.

### 2. Продюсер (1 балл)

[producer/app.py](producer/app.py) — FastAPI-сервис с двумя функциями:

- **HTTP API**: `POST /events` — валидирует JSON по полям/enum-ам схемы и публикует в Kafka; возвращает `{event_id, status}`. При ошибке валидации — 400.
- **Генератор**: фоновой поток (переменная `GENERATOR_ENABLED=true`) имитирует реалистичные пользовательские сессии — VIEW_STARTED → (PAUSED/RESUMED)* → VIEW_FINISHED, LIKED, SEARCHED — с монотонно растущим `progress_seconds`.
- **Kafka-продюсер** настроен на `acks=all`, включена идемпотентность, retries с exponential backoff, сериализация в Avro через Schema Registry; каждое опубликованное событие логируется (`event_id`, `event_type`, `timestamp`).

### 3. ClickHouse: приём и хранение (1 балл)

В [clickhouse/init/01_schema.sql](clickhouse/init/01_schema.sql) описаны:

- `analytics.movie_events_kafka` — таблица с движком **Kafka Engine**, читает топик `movie-events` в формате `AvroConfluent` с `format_avro_schema_registry_url = http://schema-registry:8081`.
- `analytics.movie_events` — **MergeTree** для постоянного хранения. `PARTITION BY event_date` (материализуется из `toDate(timestamp)`), `ORDER BY (event_date, user_id, timestamp)`. Логика выбора: основные запросы фильтруют по дате и группируют по пользователю/фильму; партиционирование по дню даёт дешёвый DROP PARTITION, а ключ сортировки удобен для запросов retention.
- `analytics.movie_events_mv` — **Materialized View**, перекладывает строки из Kafka-таблицы в MergeTree и при этом приводит типы (Int64 → DateTime64, String → UUID).
- `analytics.agg_daily` — ReplacingMergeTree с материализованными метриками, используется Grafana и сервисом агрегации.

Все схемы применяются при первом старте через `/docker-entrypoint-initdb.d`, без ручных шагов.

### 4. Интеграционный тест pipeline (1 балл)

[tests/test_pipeline.py](tests/test_pipeline.py) публикует событие через HTTP API продюсера с уникальным `user_id`, затем опрашивает ClickHouse, пока событие не появится в MergeTree — то есть проверяется весь путь Kafka → Kafka Engine → MV → MergeTree. Тест идемпотентен (каждый запуск генерирует новые ID) и запускается одной командой через `./run_tests.sh` без ручных действий.

### 5. Сервис агрегации + PostgreSQL (3 балла)

[aggregator/app.py](aggregator/app.py) — отдельный контейнер, который:

- Подключён к **ClickHouse** (читает сырые события) и **PostgreSQL** (пишет агрегаты). С Kafka не связан.
- Запускает пересчёт **по расписанию** (`APScheduler`, интервал `SCHEDULE_INTERVAL_SECONDS`, по умолчанию 60 сек). В каждом цикле пересчитываются сегодня и вчера — чтобы учитывать поздние события.
- Имеет эндпоинт `POST /recompute?d=YYYY-MM-DD` для **ручного** пересчёта за конкретную дату.
- Логирует начало и окончание каждого цикла: `aggregation cycle done date=... rows=N elapsed=M.MMs`.
- Считает метрики:
  - **DAU** — `uniqExact(user_id)`,
  - **avg_view_seconds** — `avg(progress_seconds)` для `VIEW_FINISHED`,
  - **top_movie_views** — топ фильмов по количеству `VIEW_STARTED` (в dimension кладётся movie_id),
  - **view_conversion** — `VIEW_FINISHED / VIEW_STARTED`,
  - **dau_by_device** — DAU по типам устройств,
  - **retention_d1 / retention_d7** — CTE с когортой пользователей по первому дню активности и проверкой возврата на D+1 / D+7.
- Результаты материализуются **и** в ClickHouse (`agg_daily`, используется Grafana), **и** в PostgreSQL.
- Схема PostgreSQL ([postgres/init/01_schema.sql](postgres/init/01_schema.sql)): `aggregates(metric_date, metric_name, dimension, value, computed_at)` с PK `(metric_date, metric_name, dimension)`. Запись идёт через `INSERT … ON CONFLICT DO UPDATE` → **идемпотентно**; ошибки ретраятся с backoff и логируются.

### 6. Grafana-дашборд (1 балл)

Datasource и дашборд пропровижены автоматически, ручная настройка не требуется.

- [grafana/provisioning/datasources/clickhouse.yml](grafana/provisioning/datasources/clickhouse.yml) — ClickHouse datasource (`clickhouse:9000`).
- [grafana/dashboards/cinema.json](grafana/dashboards/cinema.json) — дашборд с панелями:
  - **Retention Cohort Heatmap** (обязательная). Таблица: строки — когорта (дата первого события), столбцы — Day 0..Day 7, в ячейках — процент вернувшихся пользователей. Запрос использует `dateDiff` и CTE по когорте в ClickHouse.
  - **DAU** (time series), **View Conversion** (time series), **Top movies** (bar gauge), **DAU by device** (pie chart). Все панели читают данные из `agg_daily`, а не из сырой таблицы событий.

### 7. Экспорт в S3 (1 балл)

- MinIO поднимается в `docker-compose.yml`, контейнер `minio-init` создаёт бакет `movie-analytics` при старте.
- В каждом цикле агрегации сервис дополнительно экспортирует агрегаты за **вчерашний** день в `s3://movie-analytics/daily/YYYY-MM-DD/aggregates.csv` (повторный экспорт просто перезаписывает файл по тому же ключу).
- Ручной экспорт — `POST /export?d=YYYY-MM-DD` на агрегаторе.
- CSV содержит: `metric_date, metric_name, dimension, value, computed_at` для всех метрик дня.
- Ошибки ретраятся с backoff; при падении PostgreSQL или S3 ошибка логируется, следующий запуск снова попробует экспорт.

### 8. Отказоустойчивая Kafka (1 балл)

- **2 брокера Kafka** (`kafka1`, `kafka2`) работают в режиме **KRaft** (без Zookeeper, оба одновременно и брокеры, и контроллеры).
- Топик `movie-events`: `replication.factor=2`, `min.insync.replicas=1`. Внутренние топики (`__consumer_offsets`, transaction log) также реплицированы.
- Хранилище **Schema Registry** тоже реплицировано (RF=2).
- **Health checks** настроены для всех сервисов: `kafka1`, `kafka2`, `schema-registry`, `clickhouse`, `postgres`, `minio`. Зависимые сервисы стартуют только по `condition: service_healthy` / `service_completed_successfully`.

---

## Ручные проверки

```bash
# Опубликовать одно событие через HTTP API
curl -s -X POST http://localhost:8000/events -H 'Content-Type: application/json' -d '{
  "user_id": "u1", "movie_id": "m1", "event_type": "VIEW_STARTED",
  "device_type": "DESKTOP", "session_id": "s1", "progress_seconds": 0
}'

# Посчитать события в ClickHouse
curl -s 'http://localhost:8123/?query=SELECT%20count()%20FROM%20analytics.movie_events'

# Запустить агрегацию за сегодня
curl -s -X POST http://localhost:8001/recompute

# Посмотреть агрегаты из PostgreSQL (через агрегатор)
curl -s http://localhost:8001/aggregates | python3 -m json.tool | head -40

# Выгрузить в S3 за сегодня
curl -s -X POST "http://localhost:8001/export?d=$(date -u +%F)"
```

## Остановка стенда

```bash
docker compose stop       # остановить контейнеры (можно возобновить через `docker compose start`)
docker compose down       # остановить и удалить контейнеры и сеть (volumes сохраняются)
docker compose down -v    # полностью стереть данные ClickHouse / Postgres / MinIO
```
