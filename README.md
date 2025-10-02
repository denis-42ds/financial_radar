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
# 1. Клонирование репозитория
git clone <URL_ВАШЕГО_РЕПОЗИТОРИЯ>
cd financial-radar

## Запуск всех сервисов (Kafka, Postgres, Redis, Rule Engine)
docker compose up -d --build

**Rule Engine API** будет доступен по адресу: http://localhost:8080

**Kafka UI** (для мониторинга топиков) будет доступен по адресу: http://localhost:9021

| Команда | Назначение |
| :-- | :-- |
| make up | Запускает все сервисы (docker compose up -d --build) |
| make down | Останавливает и удаляет все контейнеры, сети и тома (docker compose down -v) |
| make build | Пересобирает образ rule-engine |
| make logs | Показывает логи всех запущенных сервисов |
| make restart | Быстрый перезапуск контейнера rule-engine |
| make produce-test | Отправляет тестовую транзакцию в Kafka (см. секцию "Сидирование") |

## Зависимости и переменные окружения
**Рекомендованные ресурсы:**
- 2 CPU cores (минимум)
- 4 GB RAM (для стабильной работы всех сервисов: Kafka, Postgres, Rule Engine)
- 5 GB Disk Space

**Используемые сервисы:**
- Kafka (Broker)
- PostgreSQL 16 (для хранения правил и журнала)
- Redis 7 (для кэширования активных правил)
- Java 21 / Spring Boot 3 (Rule Engine)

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
- Backend/Rule Engine: `Java (Spring Boot)`
- Messaging: `Apache Kafka`
- Database: `PostgreSQL`
- Caching/State: `Redis`
- Build Tool: `Maven`
- Containerization: `Docker/Docker Compose`

## Структура проекта (Rule Engine Service)

```text
.
├── Makefile
├── rule-engine/                           # Rule Engine Service (Spring Boot)
│   ├── src/
│   │   ├── main/
│   │   │   ├── java/
│   │   │   │   └── com/radar/
│   │   │   │       ├── controller/        # REST API для правил и логов
│   │   │   │       ├── model/             # Сущности БД (Rule, AlertLog)
│   │   │   │       ├── service/           # Бизнес-логика, Rule Engine Core
│   │   │   │       ├── repository/        # Spring Data JPA
│   │   │   │       └── kafka/             # Consumer/Producer (Transaction/Alert)
│   │   │   └── resources/
│   │   │       └── application.yml        # Конфигурация Spring Boot
│   └── Dockerfile
├── docker-compose.yml                     # Сборка и запуск Rule Engine, Kafka, Postgres, Redis
├── .env.example
├── README.md
└── .gitignore
```
