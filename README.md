# 🛡️ Финансовый радар: Платформа обнаружения подозрительных операций

---
## О проекте
**Financial Radar** — это модульная платформа обнаружения мошенничества и подозрительных финансовых операций в режиме реального времени. Система использует потоковую обработку данных для проверки входящих транзакций по набору настраиваемых правил.

Основная цель MVP — предоставить единый сервис с модульной архитектурой, в котором легко:
1.  **Настраивать пороговые правила (Threshold Rules).**
2.  **Обрабатывать поток транзакций** в реальном времени.
3.  **Вести журнал подозрительных операций** с обязательным `correlation ID`.
4.  **Получать уведомления** о срабатывании правил.

---
## Быстрый старт

⚠️ Убедитесь, что **Docker** и **Docker Compose** установлены в вашей системе.

```bash
git clone https://github.com/denis-42ds/financial_radar.git
cd financial_radar
```

## Запуск всех сервисов (Kafka, Postgres, Redis, Rule Engine)
`docker compose up -d --build`, либо `make up`

**Kafka UI** (для мониторинга топиков) будет доступен по адресу: [http://localhost:9021](http://localhost:9021)

**FastAPI Swagger UI** будет доступен по адресу: [http://localhost:8080/docs](http://localhost:8080/docs)

| Команда | Назначение |
| :-- | :-- |
| `make build` | Пересобирает образы (`docker compose -f docker-compose.yml build rule-engine`) |
| `make up` | Запускает все сервисы (`docker compose -f docker-compose.yml up -d --build`) |
| `make restart` | Быстрый перезапуск контейнера rule-engine |
| `make down` | Останавливает и удаляет все контейнеры, сети и тома (`docker compose down -v`) |
| `make logs` | Показывает логи всех запущенных сервисов |
| `make produce-test` | Отправляет тестовую транзакцию в Kafka (см. секцию "Сидирование") |
| `make test` | Запуск всеч тестов в папке `tests/` в чистом, изолированном контейнере. (`docker compose run --rm rule-engine pytest`) |
| `make test-engine` | Запуск тестов и измерение покрытие кода (code coverage), чтобы определить, какие части логики остались непроверенными. (`docker compose run --rm rule-engine pytest --cov=src`) |

## Зависимости и переменные окружения
**Рекомендованные ресурсы:**
- 2 CPU cores (минимум)
- 4 GB RAM (для стабильной работы всех сервисов: Kafka, Postgres, Rule Engine)
- 5 GB Disk Space

**Используемые сервисы:**
- Kafka (Broker)
- PostgreSQL 16 (для хранения правил и журнала)
- Redis 7 (для кэширования активных правил)

**Переменные окружения (требуются в `.env`):**
<br>Переменные для подключения к сервисам определены в `docker-compose.yml` и должны быть синхронизированы в `.env` файле для сервиса `rule-engine`.

| Переменная | Назначение | Значение по умолчанию |
| :-- | :-- | :-- |
| KAFKA_BOOTSTRAP_SERVERS | Адрес Kafka Broker | kafka:9092 |
| DB_HOST, DB_PORT, DB_NAME | Параметры подключения к PostgreSQL | postgres, 5432, fraud_db |
| DB_USER, DB_PASSWORD | Учетные данные PostgreSQL | user, password |
| REDIS_HOST, REDIS_PORT | Параметры подключения к Redis | redis, 6379 |

## Сидирование
Проект использует следующие топики Kafka:

- `raw_transactions` (входящие данные)
- `alerts` (исходящие уведомления о срабатывании правил)

**1. Сидирование Правил**
Таблица `rules` (PostgreSQL) заполняется начальными пороговыми правилами (например, "Сумма транзакции > 1000") через скрипт сидирования при первом запуске контейнера `rule-engine`.

**2. Отправка Тестовой Транзакции**
Используйте команду `make produce-test` для отправки тестовой транзакции в топик `raw_transactions`:

**Пример транзакции:**
```JSON
{
  "correlation_id": "tx-123456789-test-high",
  "sender_id": 101,
  "recipient_id": 202,
  "amount": 1200.50,  // Высокая сумма для срабатывания правила
  "currency": "USD",
  "timestamp": 1730000000
}
```

## Маршруты/доступ

| Маршрут | Описание |
|:---|:---|
| `/api/rules` (GET) | Получить список всех активных правил. |
| `/api/rules` (POST) | Добавить новое пороговое правило. |
| `/api/rules/{id}` (PUT/DELETE) | Изменить/удалить правило. |
| `/api/alerts` (GET) | Получить журнал всех сработавших оповещений (Alert Log). |
| `/api/alerts/{correlationId}` (GET) | Поиск конкретной подозрительной операции по `correlation ID`. |
| `/actuator/health` | Проверка доступности сервиса и его зависимостей (Kafka, DB). |

**Примеры API**

- **Эндпоинт 1:** `POST /api/rules` (Создание порогового правила)
<br/>Создает правило: "Если поле 'amount' больше 1000".
  - Пример запроса:
```JSON
{
  "name": "High_Value_Threshold_USD",
  "type": "THRESHOLD",
  "field": "amount",
  "operator": "GREATER_THAN",
  "value": 1000.00,
  "status": "ACTIVE"
}
```
  - Пример ответа: `{"rule_id": 1}`

- **Эндпоинт 2:** `GET /api/alerts/{correlationId}` (Поиск по журналу)
  - Пример запроса: `http://localhost:8080/api/alerts/tx-123456789-test-high`
  - Пример ответа:
```JSON
{
  "log_id": 42,
  "correlation_id": "tx-123456789-test-high",
  "transaction_details": {...}, // Полный JSON транзакции
  "rule_id_triggered": 1,
  "timestamp": "2025-10-02T10:00:00Z",
  "status": "PENDING"
}
```

## Технологический стек
- Backend/Rule Engine: `Python`, `FastAPI`
- Messaging: `Apache Kafka`
- Database: `PostgreSQL`
- Caching/State: `Redis`
- Build Tool: `Maven`
- Containerization: `Docker/Docker Compose`

## Структура проекта (Rule Engine Service)

```text
.
├── Makefile
├── resources/
│   ├── models/                          # Модели для ml правила
│   │   └── fraud_model_v1.pkl
│   └── data/                            # Данные
│       └── financi...aset.csv           # Набор данных
├── rule-engine/
│   ├── src/                             # Исходный код Python-приложения
│   │   ├── api/                         # REST API (Flask/FastAPI маршруты)
│   │   │   ├── rules_routes.py          # CRUD операции для правил
│   │   │   ├── alerts_routes.py         # Маршруты для получения журнала оповещений
│   │   │   └── __init__.py              # 
│   │   ├── core/                        # Ядро бизнес-логики
│   │   │   ├── engine.py                # 
│   │   │   ├── feature_builder.py       # 
│   │   │   ├── repository.py            # 
│   │   │   ├── rules.py                 # 
│   │   │   └── __init__.py              # 
│   │   ├── consumers/                   # Потребители Kafka
│   │   │   ├── transaction_consumer.py  # Чтение из 'raw_transactions'
│   │   │   └── __init__.py              # 
│   │   ├── models/                      # Модели данных (SQLAlchemy)
│   │   │   ├── __init__.py
│   │   │   ├── db_models.py             # Классы Rule и AlertLog
│   │   │   └── schemas.py               # 
│   │   ├── schemas/                     # 
│   │   │   └── rule_schemas.py          # 
│   │   ├── services/                    # Вспомогательные сервисы
│   │   │   ├── db_service.py            # Общение с PostgreSQL (CRUD)
│   │   │   ├── cache_service.py         # Общение с Redis
│   │   │   ├── redis_client.py          # 
│   │   │   └── __init__.py              # 
│   │   ├── __init__.py                  # Инициализация приложения (app factory)
│   │   ├── app.py                       # Главный файл запуска (для Gunicorn/Uvicorn)
│   │   └── logging_config.py            # 
│   ├── requirements.txt                 # Зависимости Python (kafka-python, sqlalchemy, flask/fastapi)
│   └── Dockerfile.backend               # Dockerfile для сборки Python-образа
├── docker-compose.yml
├── README.md                            # Текущий файл
├── .env.example
├── .dockerignore
└── .gitignore
```

## База данных
Команда для входа в контейнер с БД
<br/>`docker exec -it radar-postgres psql -U user -d fraud_db`

**Структура базы данных**

```Bash
 Schema |        Name         | Type  | Owner 
--------+---------------------+-------+-------
 public | alert_log           | table | user
 public | rules               | table | user
 public | transaction_results | table | user
(3 rows)
```

