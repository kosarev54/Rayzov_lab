# Курсовой проект: «Хранилище данных и аналитическая отчётность»
## Лабораторные работы 4–5 (интеграция, моделирование, оркестрация)

Полный набор файлов проекта по методическим указаниям дисциплины
«Проектирование архитектуры хранилищ данных».
Среда: **Windows + Docker Desktop (Linux containers) + PowerShell**.

---

## 1. Структура папки

Скопируйте содержимое этой папки в `C:\dwh-course` (или распакуйте архив туда):

```
C:\dwh-course\
├── docker-compose.yml
├── data\                          ← сюда положите исходный CSV (см. п. 2)
├── postgres\init.sql
├── connect\Dockerfile
├── connect\Dockerfile.fallback    ← запасной вариант (см. п. 4)
├── connect\sink.json
├── producer\Dockerfile
├── producer\producer.py
├── airflow\Dockerfile
├── airflow\dags\dwh_pipeline.py
├── superset\superset_config.py
└── dbt\
    ├── dbt_project.yml
    ├── profiles.yml
    ├── macros\generate_schema_name.sql
    ├── models\
    │   ├── sources.yml
    │   ├── schema.yml
    │   ├── stg\stg_sales.sql
    │   └── dm\
    │       ├── dim_customer.sql
    │       ├── dim_product.sql
    │       ├── dim_seller.sql
    │       ├── dim_store.sql
    │       ├── dim_date.sql
    │       ├── fct_sales.sql
    │       └── bi_sales.sql
    └── tests\
        ├── check_totals.sql
        └── check_values.sql
```

Создать недостающие каталоги в PowerShell (если распаковка не создала их):

```powershell
$dirs = @(
  'data', 'postgres', 'connect', 'producer', 'airflow/dags',
  'dbt/macros', 'dbt/models/stg', 'dbt/models/dm',
  'dbt/tests', 'superset'
)
$dirs | ForEach-Object {
  New-Item -ItemType Directory -Force $_ | Out-Null
}
```

## 2. Исходный данные (важно!)

Приложенный к заданию файл данных (`MOCK_DATA_1(2).csv`) кладётся **без изменений**
в `C:\dwh-course\data\`. Это единственный файл, которого нет в методических
указаниях — его выдаёт преподаватель. Имя файла должно совпадать с
`INPUT_FILE` в `docker-compose.yml` (уже указано: `/data/MOCK_DATA_1(2).csv`).

Контроль исходного примера: 40 записей, SUM(sale_quantity) = 217,
SUM(sale_total_price) = 11 071,83, даты 04.01.2021–28.12.2021, пачка 50.

> Если используете **свой** dataset: см. раздел «Адаптация» в методичке —
> меняются `INPUT_FILE`/`DATASET_ID`/`INPUT_MODE=csv` в compose,
> `ID_COLUMN` в producer.py, JSON-пути в stg_sales.sql, фильтр `dataset_id`
> и контрольные числа. Режим `mock_export` только для учебного файла.

## 3. Адреса и учётные записи

| Интерфейс | Адрес | Вход |
|---|---|---|
| Kafka UI | http://localhost:8080 | без входа (только localhost) |
| Kafka Connect REST | http://localhost:8083 | REST API |
| pgAdmin | http://localhost:5050 | student@example.com / student |
| Airflow | http://localhost:8081 | admin / admin |
| Superset | http://localhost:8088 | admin / admin |

Подключение PostgreSQL из pgAdmin: host `postgres`, port `5432`,
maintenance DB `warehouse`, user `dwh`, password `dwh`
(порт 5433 на Windows — только для внешних клиентов; внутри Docker всегда `postgres:5432`).

## 4. Подготовка стенда (один раз)

```powershell
cd C:\dwh-course
docker version            # должны быть Client и Server
docker compose version
docker compose config --quiet
docker compose build connect producer
docker compose up -d postgres kafka pgadmin
docker compose ps         # дождаться healthy у postgres и kafka
```

Инициализация БД и Kafka может занять несколько минут. Логи при проблемах:

```powershell
docker compose logs --tail=80 postgres kafka
```

Создание топика и запуск Connect:

```powershell
docker compose exec kafka kafka-topics `
  --bootstrap-server kafka:29092 --create --if-not-exists `
  --topic pet-sales --partitions 1 --replication-factor 1
docker compose up -d connect kafka-ui
docker compose exec kafka kafka-topics `
  --bootstrap-server kafka:29092 --describe --topic pet-sales
```

Проверка плагина JDBC Sink:

```powershell
(Invoke-RestMethod http://localhost:8083/connector-plugins).class
```

В списке обязан быть `io.confluent.connect.jdbc.JdbcSinkConnector`.
**Если build connect упал** (нет доступа к Confluent Hub):
1. Скачайте `confluentinc-kafka-connect-jdbc-10.8.0.zip` со страницы
   коннектора на Confluent Hub в `C:\dwh-course\connect\` (рядом с Dockerfile).
2. Переименуйте `Dockerfile.fallback` → `Dockerfile` (перезаписав основной).
3. `docker compose build connect && docker compose up -d connect kafka-ui`.

## 5. Лабораторная работа 4 — интеграция и загрузка

**Регистрация JDBC Sink** (файл `connect\sink.json` уже создан):

```powershell
$body = Get-Content .\connect\sink.json -Raw
Invoke-RestMethod -Method Put `
  -Uri http://localhost:8083/connectors/raw-sink/config `
  -ContentType 'application/json' -Body $body
Invoke-RestMethod `
  http://localhost:8083/connectors/raw-sink/status |
  ConvertTo-Json -Depth 10
```

Ожидается `RUNNING` и у connector, и у каждого task (не только у коннектора!).

**Отправка данных**:

```powershell
docker compose run --rm -e CHECK_ONLY=1 producer   # → "INPUT OK: 40 records, unique keys"
docker compose run --rm producer                   # → "ACK batch=1 size=40"
```

**Проверки**: http://localhost:8080 → Topics → pet-sales → Messages (Earliest),
найти key `mock2:1`, посмотреть schema и payload.

**pgAdmin → Query Tool (база warehouse)**:

```sql
select count(*) as rows, count(distinct event_id) as unique_rows
from raw.events where dataset_id = 'mock2';

select event_id, payload->>'product_name' as product_name,
       payload->>'sale_date' as sale_date
from raw.events order by event_id limit 10;

select sum((payload->>'sale_quantity')::integer) as quantity,
       sum((payload->>'sale_total_price')::numeric) as revenue
from raw.events where dataset_id = 'mock2';
```

Ожидание: 40 строк / 40 уникальных, quantity = 217, revenue = 11071.83.

**Повторная доставка (идемпотентность)**:

```powershell
docker compose run --rm producer
```

Повторите SQL-снова: в Kafka станет 80 сообщений, в raw — по-прежнему 40 строк
(UPERT по `event_id`, дубликатов нет).

## 6. Лабораторная работа 5 — моделирование и оркестрация

**Первый ручной запуск dbt** (debug, затем build):

```powershell
docker compose build airflow-init
docker compose run --rm airflow-init `
  /opt/dbt-venv/bin/dbt debug `
  --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt
docker compose run --rm airflow-init `
  /opt/dbt-venv/bin/dbt build `
  --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt
```

`debug` → «All checks passed», `build` → без ERROR и FAIL.
Далее сверка в pgAdmin:

```sql
select count(*) as sales, sum(quantity) as quantity,
       sum(revenue) as revenue from dm.fct_sales;
select count(*) as bi_rows, sum(revenue) as bi_revenue
from dm.bi_sales;
select category, sum(revenue) as revenue
from dm.bi_sales group by category order by revenue desc;
```

В дереве pgAdmin: в Schemas → dm — пять измерений и факт в Tables, `bi_sales` в Views.

**Инициализация Airflow и запуск**:

```powershell
docker compose run --rm airflow-init
docker compose run --rm airflow-init airflow users create `
  --username admin --password admin --firstname Student `
  --lastname DWH --role Admin --email student@example.com
docker compose up -d airflow-webserver airflow-scheduler
docker compose logs --tail=60 airflow-scheduler
```

Создавайте пользователя **один раз** (если уже есть — пропустите).

**Запуск DAG**: http://localhost:8081 → включить переключатель DAG `dwh_pipeline`
→ **Trigger DAG** → задача `dbt_build` → Logs: успешный dbt build, статус зелёный.
Если DAG не появился:

```powershell
docker compose exec airflow-scheduler airflow dags list-import-errors
docker compose exec airflow-scheduler airflow dags list
```

Расписание `*/5 * * * *` (каждые 5 минут), `catchup=False`, таймзона Europe/Moscow.
Дождитесь автоматического запуска типа **scheduled** и сохраните его журнал.
Ручной dbt build параллельно с активным DAG не запускайте (сначала поставьте DAG на паузу).

**Проверка реакции на ошибку**: поставьте DAG на паузу → в `dbt/tests/check_values.sql`
временно замените `quantity <= 0` на `quantity > 0` → снимите паузу → Trigger DAG →
задача **failed** с провалом теста → верните исходное условие → запустите снова → успех.

## 7. Superset (BI-отчёт, критерии приёмки)

```powershell
docker compose up -d superset-init superset
docker compose up -d superset
```

1. Войти на http://localhost:8088 (admin/admin).
2. Добавить БД: PostgreSQL, SQLAlchemy URI
   `postgresql+psycopg2://bi_reader:bi_reader@postgres:5432/warehouse`
   (read-only пользователь, доступ только к схеме `dm`).
3. Dataset `dm.bi_sales` (или SQL-датасет поверх него).
4. Четыре графика + фильтры (год/месяц, категория, страна магазина и т.п.),
   сверка одной метрики с SQL из п. 6, три аналитических вывода.
5. К защите: экспорт дашборда (Dashboards → дашборд → Export).

Для первого графика убедитесь, что диапазон дат в фильтре охватывает 2021 год,
иначе график будет пустым (Force refresh при необходимости).

## 8. Остановка / перезапуск / сброс

```powershell
docker compose stop        # конец занятия (данные в named volumes сохраняются)
# следующее занятие:
docker compose up -d postgres kafka connect kafka-ui pgadmin `
  airflow-webserver airflow-scheduler superset

docker compose down        # убрать контейнеры, тома сохранить
docker compose down -v     # ПОЛНЫЙ СБРОС: удалит базы, Kafka, пользователей, дашборды!
```

Перед `down -v` экспортируйте дашборд и сохраните отчёт.
Повторно `init.sql` и создание admin после сброса — обязательно, без сброса — не нужно.

## 9. Типичные ошибки (кратко)

| Симптом | Что сделать |
|---|---|
| Cannot connect to Docker daemon | Запустить Docker Desktop, дождаться Engine running |
| Port is already allocated | Освободить порт или поменять только левый host-порт в compose |
| Файл стал директорией или .txt | Проверить расширения (Проводник → показывать расширения), пересоздать контейнер сервиса |
| Connect не видит JDBC Sink | Пересобрать connect; при сбое Confluent Hub — см. п. 4 |
| Sink RUNNING, но данных нет | Проверить tasks в /status, топик, логи connect, существование raw.events |
| dbt не подключается | В profiles.yml должны быть `postgres:5432` и `warehouse`; `dbt debug` |
| dbt создал схему dm_stg | Проверить `macros/generate_schema_name.sql` |
| Упал тест unique/totals | Противоречивые атрибуты ключа или размножение JOIN — не убирать тест, исправить модель |
| Airflow не показывает DAG | Проверить папку dags, `list-import-errors`, логи scheduler |
| Контейнер завершён с кодом 137 | Не хватает памяти Docker/WSL — увеличить выделенную память |
| Упавший Sink | Устранить причину, затем: `Invoke-RestMethod -Method Post -Uri 'http://localhost:8083/connectors/raw-sink/restart?includeTasks=true&onlyFailed=true'` |

## 10. Критерии приёмки (из методички)

| Критерий | Доказательство |
|---|---|
| Загрузка через Kafka Connect | Сообщение в Kafka, RUNNING Sink, запись в raw |
| Повторная доставка безопасна | Число строк raw и суммы не растут от повторной отправки |
| Витрина — звезда | Факт с гранулярностью, измерения, ключи, тесты связей |
| dbt проверяет качество | Успешные тесты + показанная реакция на ошибку |
| Airflow оркестрирует dbt | Scheduled-запуск, журнал dbt, обработка кода ошибки |
| BI читает DM | Read-only подключение, dataset dm.bi_sales |
| Аналитический результат | Четыре графика, фильтры, сверка SQL, три вывода |
| Конвейер работает целиком | Контролируемое новое событие дошло до дашборда |

---

*Все файлы дословно перенесены из методических указаний. Код должен совпадать
с фактически работающим вариантом при сдаче. В архив не включайте Docker volumes,
образы и каталоги `dbt/target`, `dbt/logs`.*
