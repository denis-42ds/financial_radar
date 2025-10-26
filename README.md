# 🛡️ Финансовый радар: Платформа обнаружения подозрительных операций

---
## О проекте
**Financial Radar** — это модульная платформа обнаружения мошенничества и подозрительных финансовых операций в режиме реального времени. Система использует потоковую обработку данных `Kafka` для проверки входящих транзакций по набору настраиваемых правил.

Основная цель MVP — предоставить единый сервис с модульной архитектурой, в котором легко:
1.  **Конфигурировать гибкие правила** (`THRESHOLD`, `PATTERN`, `ML_MODEL`, `COMPOSITE`) через REST API.
2.  **Обрабатывать поток транзакций** в реальном времени, используя кэширование активных правил в **Redis** для высокой производительности.
3.  **Использовать ML-модели** для оценки риска.
4.  **Вести журнал подозрительных операций** (`AlertLog`) с обязательным `correlation ID` в **PostgreSQL**.
5.  **Отправлять оповещения** о срабатывании правил в отдельный топик Kafka (`fraud_alerts`) для дальнейшей обработки.
6.  **Производить выгрузку** отчётов по фродовым транзакциям в `.csv` формате.

---
## Быстрый старт

⚠️ Убедитесь, что **Docker** и **Docker Compose** установлены в вашей системе.
<br/>⚠️ **Копировать .env.example файл в .env перед запуском, либо переименовать .env.example в .env**

```bash
git clone https://git.codenrock.com/it-one-cup-code-analyst-1568/cnrprod1760717186-team-87955/repozitorij-dlya-raboty-7408.git
cd repozitorij-dlya-raboty-7408
```

## Запуск всех сервисов (Kafka, Postgres, Redis, Prometheus, Grafana, Rule Engine, NGINX)
`make up`, либо `docker compose up -d --build` 

**Admin-panel** будет доступна по адресу: [http://localhost:3000](http://localhost:3000) (NGINX выполняет роль обратного прокси и обслуживает фронтенд)

**Kafka UI** (для мониторинга топиков) будет доступен по адресу: [http://localhost:9021](http://localhost:9021)

**Grafana UI** будет доступен по адресу: [http://localhost:3001](http://localhost:3001)

**Prometheus UI** будет доступен по адресу: [http://localhost:9090](http://localhost:9090)

**FastAPI Swagger UI** будет доступен по адресу: [http://localhost:8080/docs](http://localhost:8080/docs)

**Telegram** оповещения по умолчанию поступают в настроенную группу для оперативного реагирования [fraud_reports](https://t.me/+sUlMDlcdD5tlMjMy)

| Команда | Назначение |
| :-- | :-- |
| `make build` | Пересобирает образы (`docker compose -f docker-compose.yml build rule-engine`) |
| `make up` | Запускает все сервисы (`docker compose -f docker-compose.yml up -d --build`) |
| `make restart` | Быстрый перезапуск контейнера rule-engine |
| `make down` | Останавливает и удаляет все контейнеры, сети и тома (`docker compose down -v`) |
| `make logs` | Показывает логи всех запущенных сервисов |
| `make test` | Запуск всеч тестов в папке `tests/` в чистом, изолированном контейнере. (`docker compose run --rm rule-engine pytest`) |
| `make test-engine` | Запуск тестов и измерение покрытие кода (code coverage), чтобы определить, какие части логики остались непроверенными. (`docker compose run --rm rule-engine pytest --cov=src`) |
| `make produce-high-value` | Отправляет тестовую транзакцию в Kafka для тестирования правила `ThresholdRule` |
| `make produce-low-value` | Отправляет тестовую транзакцию в Kafka для тестирования правила `PatternRule` |
| `make produce-pattern-test` | Отправляет 5 тестовых транзакций в Kafka для тестирования правила `PatternRule` |
| `make bulk-ingest` | Запуск массовой загрузки тестовых транзакций (2000 шт.) для 4-х сценариев правил |

## Зависимости и переменные окружения
**Рекомендованные ресурсы:**
- 2 CPU cores (минимум)
- 4 GB RAM (для стабильной работы всех сервисов: Kafka, Postgres, Prometheus, Grafana, Rule Engine, NGINX)
- 8 GB Disk Space

**Используемые сервисы:**
- `Kafka` (Broker, **Топики**: `raw_transactions`, `fraud_alerts`)
- `PostgreSQL 16` (Хранение правил, журнала оповещений и результатов транзакций)
- `Redis 7` (Кэширование активных правил и агрегация контекстных данных)
- `NGINX` (Веб-сервер/Обратный прокси для админ-панели и API)
- `Prometheus/Grafana` (Мониторинг)

## Архитектурная схема

[![Architecture Diagram](resources/project_architecture.png)](resources/project_architecture.png)

## Сидирование и Топики Kafka
Проект использует следующие топики Kafka:

- `raw_transactions` (входящий топик для транзакций)
- `fraud_alerts` (исходящий топик для оповещений, которые затем могут быть обработаны downstream-сервисами, например, UI или системой блокировки)

**1. Сидирование Правил**
<br/>Таблица `rules` (PostgreSQL) заполняется начальными правилами (`THRESHOLD`, `PATTERN`, `ML_MODEL`, `COMPOSITE`) через скрипт сидирования (`db_service.py`) при первом запуске контейнера `rule-engine`.

**2. Отправка Тестовой Транзакции**
Используйте команду `make bulk-ingest` для отправки тестовых транзакций в топик `raw_transactions`:

## Маршруты/доступ

| Маршрут | Описание |
|:---|:---|
| `/api/rules` (GET) | Получить список всех активных правил. |
| `/api/rules` (POST) | Добавить новое правило (поддержка THRESHOLD, ML_MODEL, PATTERN, COMPOSITE). |
| `/api/rules/{id}` (PUT/DELETE) | Изменить/удалить правило. |
| `/api/alerts` (GET) | Получить журнал всех сработавших оповещений (AlertLog). |
| `/api/alerts/{correlationId}` (GET) | Поиск конкретной подозрительной операции по `correlation ID`. |
| `/actuator/health` | Проверка доступности всех зависимостей: Redis, PostgreSQL, Kafka Consumer/Producer. |

## Технологический стек
- Backend/Rule Engine: `Python`, `FastAPI`
- Messaging: `Apache Kafka` (`kafka-python`)
- Database: `PostgreSQL` (`SQLAlchemy 2.0`)
- Caching/State: `Redis`
- Frontend/Admin Panel: `React` (Single-File App), `Tailwind CSS`, `HTML/JS`
- Web Server/Proxy: `NGINX`
- Build Tool: `Docker`/`Docker Compose`
- Data Science: `NumPy`, `pickle` (для ML-правила)
- Monitoring: `Prometheus`, `Grafana`

## Структура проекта (Rule Engine Service)

```text
.
├── Makefile                                # Автоматизация команд (build, up, down, logs)
├── admin-panel/                            # Фронтенд проекта (панель администратора)
│   └── index.html                          # Главная HTML-страница (UI для управления правилами и алертами).
├── prometheus/                             # Настройки и артефакты Prometheus
│   └── prometheus.yml                      # Конфигурация Prometheus: сбор метрик с rule-engine
├── resources/                              # Ресурсы для приложения (ML-модели, дашборды)
│   ├── ml_trainer.py                       # Скрипт для создания и сохранения ML-модели
│   ├── grafana-dashboards.yaml             # Конфигурация Provisioning Grafana (Provider YAML)
│   ├── fraudchaser_Financial Radar.pdf     # Презентация проекта
│   ├── fraud_transaction_dashbord.json     # JSON-код дашборда Grafana с аналитикой транзакций
│   └── models/                             # Сохраненные модели машинного обучения
│       └── model.pkl                       # Пример предобученной ML-модели для оценки риска
├── rule-engine/                            # Основной сервис (Rule Engine)
│   ├── src/                                # Исходный код Python-приложения
│   │   ├── api/                            # Маршруты REST API (FastAPI)
│   │   │   ├── rules_routes.py             # Эндпоинты CRUD для управления правилами
│   │   │   ├── alerts_routes.py            # Эндпоинты для получения журнала оповещений (AlertLog)
│   │   │   ├── ingest_routes.py            # Эндпоинт для приема JSON-тела транзакции от внешних систем и отправки его в топик Kafka
│   │   │   ├── reporting_routes.py         # Эндпоинт для формирования отчётов
│   │   │   └── __init__.py                 # Инициализация пакета (api)
│   │   ├── consumers/                      # Потребители Kafka
│   │   │   ├── transaction_consumer.py     # Поток, читающий транзакции из 'raw_transactions' и передающий их в Engine
│   │   │   ├── notification_service.py     # NotificationService - чтение топика с алертами и отправка уведомлений с использованием AlertDispatcher
│   │   │   └── __init__.py                 # Инициализация пакета (consumers)
│   │   ├── core/                           # Ядро бизнес-логики Rule Engine
│   │   │   ├── engine.py                   # Основной Rule Engine: оркестрирует выполнение правил
│   │   │   ├── feature_builder.py          # Логика создания признаков для ML-моделей
│   │   │   ├── repository.py               # Rule Repository: загрузка и кэширование правил (Hot Reload)
│   │   │   ├── rules.py                    # Определение базовых и конкретных классов правил (Threshold, ML, Composite)
│   │   │   └── __init__.py                 # Инициализация пакета (core)
│   │   ├── models/                         # Модели данных (SQLAlchemy, Pydantic для внутренних структур)
│   │   │   ├── __init__.py                 # Инициализация пакета (models)
│   │   │   ├── db_models.py                # Классы ORM для PostgreSQL: FlexibleRule, AlertLog, TransactionResult
│   │   │   └── schemas.py                  # Pydantic-схемы для валидации (например, входящих транзакций)
│   │   ├── producers/                      # Производители Kafka
│   │   │   ├── alert_producer.py           # Отправляет оповещения (Alerts) в топик 'fraud_alerts'
│   │   │   ├── transaction_producer.py     # TransactionProducer - публикация вхдящих транзакций в топик Kafka
│   │   │   └── __init__.py                 # Инициализация пакета (producers)
│   │   ├── schemas/                        # Pydantic-схемы для API (Rule CRUD, Alert view)
│   │   │   ├── rule_schemas.py             # Схемы для создания и обновления правил
│   │   │   └── __init__.py                 # Инициализация пакета (schemas)
│   │   ├── services/                       # Вспомогательные сервисы (подключение и управление ресурсами)
│   │   │   ├── alert_dispatcher.py         # AlertDispatcher - маршрутизация и отправка фродовых оповещей (telegram, email)
│   │   │   ├── cache_service.py            # Управление кэшем активных правил в Redis
│   │   │   ├── db_service.py               # Настройка соединения, инициализация (init_db, seed_initial_rules) и session_scope() для PostgreSQL
│   │   │   ├── redis_client.py             # Инициализация глобального клиента Redis
│   │   │   ├── reporting_service.py        # ReportingService - формирование отчётов
│   │   │   └── __init__.py                 # Инициализация пакета (services)
│   │   ├── __init__.py                     # Инициализация пакета (src)
│   │   ├── app.py                          # Главный файл FastAPI: инициализация (startup_event) и Health Check
│   │   ├── bulk_ingest.py                  # Отправка пула транзакций
│   │   ├── config.py                       # Константы проекта
│   │   ├── metrics.py                      # Метрики сервиса для Prometheus
│   │   └── logging_config.py               # Настройка логирования для всего приложения
│   ├── tests/                              # Тесты (например, test_rule_evaluation.py)
│   │   ├── __init__.py                     # Инициализация пакета (tests)
│   │   └── test_rule_evaluation.py         # Тестирование основных четырёх правил
│   ├── requirements.txt                    # Зависимости Python (Kafka, SQLAlchemy, FastAPI, Redis, NumPy)
│   └── Dockerfile.backend                  # Инструкции для сборки Docker-образа Rule Engine
├── nginx.conf                              # Конфигурационный файл веб-сервера NGINX
├── docker-compose.yml                      # Конфигурация всех сервисов (Kafka, Postgres, Redis, Rule Engine)
├── README.md                               # Документация проекта (данный файл)
├── .env.example                            # Пример файла с переменными окружения (копировать в .env перед запуском)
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

