# 🛡️ Финансовый радар: Платформа обнаружения подозрительных операций

---
## О проекте
**Financial Radar** — это модульная платформа обнаружения мошенничества и подозрительных финансовых операций в режиме реального времени. Система использует потоковую обработку данных Kafka для проверки входящих транзакций по набору настраиваемых правил.

Основная цель MVP — предоставить единый сервис с модульной архитектурой, в котором легко:
1.  **Конфигурировать гибкие правила** (`THRESHOLD`, `PATTERN`, `ML`, `COMPOSITE`) через REST API.
2.  **Обрабатывать поток транзакций** в реальном времени, используя кэширование активных правил в **Redis** для высокой производительности.
3.  **Использовать ML-модели** для оценки риска.
4.  **Вести журнал подозрительных операций** (`AlertLog`) с обязательным `correlation ID` в **PostgreSQL**.
5.  **Отправлять оповещения** о срабатывании правил в отдельный топик Kafka (`fraud_alerts`) для дальнейшей обработки.

---
## Быстрый старт

⚠️ Убедитесь, что **Docker** и **Docker Compose** установлены в вашей системе.

```bash
git clone https://github.com/denis-42ds/financial_radar.git
cd financial_radar
```

## Запуск всех сервисов (Kafka, Postgres, Redis, Prometheus, Grafana, Rule Engine)
`docker compose up -d --build`, либо `make up`

**Kafka UI** (для мониторинга топиков) будет доступен по адресу: [http://localhost:9021](http://localhost:9021)

**Grafana UI** будет доступен по адресу: [http://localhost:3001](http://localhost:3001)

**Prometheus UI** будет доступен по адресу: [http://localhost:9090](http://localhost:9090)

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
- 4 GB RAM (для стабильной работы всех сервисов: Kafka, Postgres, Prometheus, Grafana, Rule Engine)
- 7 GB Disk Space

**Используемые сервисы:**
- Kafka (Broker, **Топики**: `raw_transactions`, `fraud_alerts`)
- PostgreSQL 16 (для хранения правил, журнала оповещений и результатов транзакций)
- Redis 7 (для кэширования активных правил и агрегации контекстных данных)

**Переменные окружения (требуются в `.env`):**
<br>Переменные окружения (требуются в `.env`): Переменные для подключения к сервисам определены в `docker-compose.yml` и должны быть синхронизированы в `.env` файле для сервиса `rule-engine`.

| Переменная | Назначение | Значение по умолчанию |
| :-- | :-- | :-- |
| KAFKA_BOOTSTRAP_SERVERS | Адрес Kafka Broker | kafka:9092 |
| DB_HOST, DB_PORT, DB_NAME | Параметры подключения к PostgreSQL | postgres, 5432, fraud_db |
| DB_USER, DB_PASSWORD | Учетные данные PostgreSQL | user, password |
| REDIS_HOST, REDIS_PORT | Параметры подключения к Redis | redis, 6379 |

## Сидирование и Топики Kafka
Проект использует следующие топики Kafka:

- `raw_transactions` (входящий топик для транзакций)
- `fraud_alerts` (исходящий топик для оповещений, которые затем могут быть обработаны downstream-сервисами, например, UI или системой блокировки)

**1. Сидирование Правил**
<br/>Таблица `rules` (PostgreSQL) заполняется начальными правилами (`THRESHOLD`, `PATTERN`, `ML`, `COMPOSITE`) через скрипт сидирования (`db_service.py`) при первом запуске контейнера `rule-engine`.

**2. Отправка Тестовой Транзакции**
Используйте команду `make produce-test` для отправки тестовой транзакции в топик `raw_transactions`:

**Пример транзакции:**
```JSON
{
  "correlation_id": "tx-123456789-test-high",
  "sender_id": 101,
  "recipient_id": 202,
  "amount": 9000.00,  // Достаточно высокая сумма для срабатывания THRESHOLD и ML правил
  "currency": "USD",
  "timestamp": 1730000000
}
```

## Маршруты/доступ

| Маршрут | Описание |
|:---|:---|
| `/api/rules` (GET) | Получить список всех активных правил. |
| `/api/rules` (POST) | Добавить новое правило (поддержка THRESHOLD, ML, PATTERN, COMPOSITE). |
| `/api/rules/{id}` (PUT/DELETE) | Изменить/удалить правило. |
| `/api/alerts` (GET) | Получить журнал всех сработавших оповещений (AlertLog). |
| `/api/alerts/{correlationId}` (GET) | Поиск конкретной подозрительной операции по `correlation ID`. |
| `/actuator/health` | Проверка доступности всех зависимостей: Redis, PostgreSQL, Kafka Consumer/Producer. |

**Примеры API**

- **Эндпоинт 1:** `POST /api/rules` (Создание ML-правила)
<br/>Создает ML-правило: "Если скор ML-модели превышает 0.95".   
  - Пример запроса (тип: ML):
```JSON
{
  "name": "ML_Risk_Score_High",
  "type": "ML",
  "priority": 10,
  "status": "ACTIVE",
  "params": {
    "model_version": "v1.0",
    "threshold": 0.95,
    "model_path": "/app/resources/models/fraud_model_v1.pkl",
    "features": {
      "amount_log": true,
      "hour_of_day": true
    }
  }
}
```

- **Эндпоинт 2:** `GET /api/alerts/{correlationId}` (Поиск по журналу)
  - Пример запроса: `http://localhost:8080/api/alerts/tx-123456789-test-high`
  - Пример ответа:
```JSON
{
  "id": "uuid-v4-id",
  "log_id": 42,
  "correlation_id": "tx-123456789-test-high",
  "rule_name": "High_Amount_Threshold",
  "transaction_details": {...}, // Полный JSON транзакции
  "rule_id_triggered": "uuid-rule-id",
  "created_at": "2025-10-02T10:00:00.000000Z",
  "status": "PENDING"
}
```

## Технологический стек
- Backend/Rule Engine: `Python`, `FastAPI`
- Messaging: `Apache Kafka` (`kafka-python`)
- Database: `PostgreSQL` (`SQLAlchemy 2.0`)
- Caching/State: `Redis`
- Build Tool: `Docker`/`Docker Compose`
- Data Science: `NumPy` (для ML-правил)

## Структура проекта (Rule Engine Service)

```text
.
├── Makefile                                # Автоматизация команд (build, up, test, produce-test)
├── resources/                              # Ресурсы для приложения (ML-модели, датасеты)
│   ├── ml_trainer.py                       # Скрипт для создания и сохранения ML-модели
│   ├── models/                             # Сохраненные модели машинного обучения
│   │   └── fraud_model_v1.pkl              # Пример предобученной ML-модели для оценки риска
│   └── data/                               # Исходные данные
│       └── financi...aset.csv              # Набор данных
├── rule-engine/                            # Основной сервис (Rule Engine)
│   ├── src/                                # Исходный код Python-приложения
│   │   ├── api/                            # Маршруты REST API (FastAPI)
│   │   │   ├── rules_routes.py             # Эндпоинты CRUD для управления правилами
│   │   │   ├── alerts_routes.py            # Эндпоинты для получения журнала оповещений (AlertLog)
│   │   │   ├── ingest_routes.py            # Эндпоинт для приема JSON-тела транзакции от внешних систем и отправки его в топик Kafka
│   │   │   ├── config.py                   # Константы проекта
│   │   │   └── __init__.py                 # Инициализация пакета (api)
│   │   ├── core/                           # Ядро бизнес-логики Rule Engine
│   │   │   ├── engine.py                   # Основной Rule Engine: оркестрирует выполнение правил
│   │   │   ├── feature_builder.py          # Логика создания признаков для ML-моделей
│   │   │   ├── repository.py               # Rule Repository: загрузка и кэширование правил (Hot Reload)
│   │   │   ├── rules.py                    # Определение базовых и конкретных классов правил (Threshold, ML, Composite)
│   │   │   └── __init__.py                 # Инициализация пакета (core)
│   │   ├── consumers/                      # Потребители Kafka
│   │   │   ├── transaction_consumer.py     # Поток, читающий транзакции из 'raw_transactions' и передающий их в Engine
│   │   │   └── __init__.py                 # Инициализация пакета (consumers)
│   │   ├── models/                         # Модели данных (SQLAlchemy, Pydantic для внутренних структур)
│   │   │   ├── __init__.py                 # Инициализация пакета (models)
│   │   │   ├── db_models.py                # Классы ORM для PostgreSQL: FlexibleRule, AlertLog, TransactionResult
│   │   │   └── schemas.py                  # Pydantic-схемы для валидации (например, входящих транзакций)
│   │   ├── producers/                      # Производители Kafka
│   │   │   ├── alert_producer.py           # Отправляет оповещения (Alerts) в топик 'fraud_alerts'
│   │   │   └── __init__.py                 # Инициализация пакета (producers)
│   │   ├── schemas/                        # Pydantic-схемы для API (Rule CRUD, Alert view)
│   │   │   ├── rule_schemas.py             # Схемы для создания и обновления правил
│   │   │   └── __init__.py                 # Инициализация пакета (schemas)
│   │   ├── services/                       # Вспомогательные сервисы (подключение и управление ресурсами)
│   │   │   ├── db_service.py               # Настройка соединения, инициализация (init_db, seed_initial_rules) и session_scope() для PostgreSQL
│   │   │   ├── cache_service.py            # Управление кэшем активных правил в Redis
│   │   │   ├── redis_client.py             # Инициализация глобального клиента Redis
│   │   │   └── __init__.py                 # Инициализация пакета (services)
│   │   ├── __init__.py                     # Инициализация пакета (src)
│   │   ├── app.py                          # Главный файл FastAPI: инициализация (startup_event) и Health Check
│   │   └── logging_config.py               # Настройка логирования для всего приложения
│   ├── requirements.txt                    # Зависимости Python (Kafka, SQLAlchemy, FastAPI, Redis, NumPy)
│   ├── tests                               # Тесты (например, test_rule_evaluation.py)
│   └── Dockerfile.backend                  # Инструкции для сборки Docker-образа Rule Engine
├── docker-compose.yml                      # Конфигурация всех сервисов (Kafka, Postgres, Redis, Rule Engine)
├── README.md                               # Документация проекта (данный файл)
├── .env.example                            # Пример файла с переменными окружения
├── .dockerignore                           # Файлы, исключаемые из контекста сборки Docker
└── .gitignore                              # Файлы, исключаемые из Git-репозитория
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

