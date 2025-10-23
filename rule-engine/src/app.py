# rule-engine/src/app.py

import os
import logging
from fastapi import FastAPI
from typing import Optional, Any, Dict
from fastapi.responses import Response
from prometheus_client import generate_latest, CONTENT_TYPE_LATEST

from .core.engine import RuleEngine
from .logging_config import setup_logging
from .core.repository import RuleRepository
from .api.ingest_routes import ingest_router
from .services.redis_client import init_redis
from .producers.alert_producer import AlertProducer
from .metrics import SERVICE_UP, ACTIVE_RULES_GAUGE
from .services.alert_dispatcher import AlertDispatcher
from .api import rules_routes, alerts_routes, reporting_routes
from .consumers.transaction_consumer import TransactionConsumer
from .models.schemas import TransactionData, RuleBase, AlertLogResponse
from .services.db_service import init_db, seed_initial_rules, get_db, session_scope

logger = setup_logging()

rule_repository: Optional[RuleRepository] = None
rule_engine: Optional[RuleEngine] = None
redis_cli: Optional[Any] = None
consumer_thread: Optional[TransactionConsumer] = None
alert_producer: Optional[AlertProducer] = None
alert_dispatcher: Optional[AlertDispatcher] = None


app = FastAPI(
    title="Financial Radar Rule Engine MVP",
    description="Платформа обнаружения мошенничества. MVP: Гибкие правила, Kafka, PostgreSQL, Redis.",
    version="2.0.0"
)

app.include_router(rules_routes.router, prefix="/api", tags=["Rules"])
app.include_router(alerts_routes.router, prefix="/api", tags=["Alerts"])
app.include_router(reporting_routes.router, prefix="/api", tags=["Reporting"])
app.include_router(ingest_router, prefix="/api", tags=["Transactions"])

def update_active_rules_count():
    """
    Обновляет метрику ACTIVE_RULES_GAUGE, запрашивая активные правила из репозитория.
    """
    global rule_repository
    if rule_repository:
        try:
            active_rules_data: Dict[str, int] = rule_repository.get_active_rules_by_type()
        except AttributeError:
            # Заглушка, если метод еще не реализован
            active_rules_data: Dict[str, int] = {
                'Simple': 5,
                'Contextual': 3,
                'Pattern': 2,
                'ML': 1
            }

        try:
             for label_values in ACTIVE_RULES_GAUGE.collect()[0].samples:
                if label_values.labels:
                    ACTIVE_RULES_GAUGE.labels(rule_type=label_values.labels.get('rule_type')).set(0)
        except IndexError:
            pass

        for rule_type, count in active_rules_data.items():
            ACTIVE_RULES_GAUGE.labels(rule_type=rule_type).set(count)
        
        logger.info("Метрика ACTIVE_RULES_GAUGE обновлена.")


@app.on_event("startup")
def startup_event():
    global rule_repository, rule_engine, redis_cli, consumer_thread, alert_producer, alert_dispatcher

    logger.info("--- Rule Engine: Старт инициализации системы ---")

    # 1. Инициализация БД
    init_db()
    seed_initial_rules()

    # 2. Инициализация Redis (для Context и Pattern Rules)
    redis_cli = init_redis()

    # 3. Инициализация Rule Repository (загрузка правил + Hot Reload)
    rule_repository = RuleRepository()  

    # 4. Инициализация Rule Engine
    rule_engine = RuleEngine(repository=rule_repository, redis_cli=redis_cli)

    # 5. Инициализация Alert Dispatcher
    alert_dispatcher = AlertDispatcher()
    logger.info("Alert Dispatcher инициализирован и готов к работе.")

    # 6. Инициализация Alert Producer 
    alert_producer = AlertProducer(alert_dispatcher=alert_dispatcher)
    logger.info("Alert Producer инициализирован, интегрирован с Alert Dispatcher.")

    # 7. Запуск Kafka Consumer
    if consumer_thread is None or not consumer_thread.is_alive():
        consumer_thread = TransactionConsumer(rule_engine=rule_engine, alert_producer=alert_producer)
        consumer_thread.start()
        logger.info("Kafka Consumer запущен в фоновом потоке, интегрирован с Rule Engine и Alert Producer..")

    # 8. Инициализация метрик (выполняется после загрузки правил)
    update_active_rules_count() 
    
    SERVICE_UP.set(1)
    logger.info("--- Инициализация завершена. Система готова. ---")

@app.on_event("shutdown")
def shutdown_event():
    global consumer_thread, alert_producer
    SERVICE_UP.set(0)
    if consumer_thread:
        consumer_thread.stop()
        consumer_thread.join(timeout=3)
        logger.warning("Kafka Consumer остановлен.")

    if alert_producer:
        alert_producer.close()
        logger.warning("Kafka Alert Producer закрыт.")

def check_db_health():
    """Проверяет подключение к PostgreSQL, делая простой запрос."""
    try:
        from sqlalchemy import text
        with session_scope() as session:
            session.execute(text("SELECT 1"))
        return "connected"
    except Exception as e:
        logger.error(f"PostgreSQL Health Check Failed: {e}", exc_info=True)
        return "down"

def check_kafka_health():
    """Проверяет, запущен ли поток Kafka Consumer."""
    global consumer_thread
    if consumer_thread and consumer_thread.is_alive():
        return "connected"
    return "down"

def check_kafka_producer_health():
    global alert_producer
    if alert_producer and alert_producer.producer:
        return "connected"
    return "down"

@app.get("/api/health")
def health_check():
    """
    Проверяет состояние всех ключевых компонентов: Redis, PostgreSQL, Kafka.
    """
    global redis_cli

    # 1. Проверка Redis
    redis_status = "down"
    try:
        if redis_cli and redis_cli.ping():
            redis_status = "ok"
    except Exception:
        pass

    # 2. Проверка PostgreSQL
    db_status = check_db_health()

    # 3. Проверка Kafka
    kafka_status = check_kafka_health()

    # 4. Проверка Kafka Producer
    producer_status = check_kafka_producer_health()

    # 5. Проверка Alert Dispatcher (проверяем включены ли каналы)
    if alert_dispatcher:
        alert_status = f"TG:{'ON' if alert_dispatcher.telegram_enabled else 'OFF'} | Email:{'ON' if alert_dispatcher.email_enabled else 'OFF'}"
    else:
        alert_status = "uninitialized"

    # 6. Общий статус
    overall_status = "ok"
    if redis_status == "down" or db_status == "down" or kafka_status == "down" or producer_status == "down":
        overall_status = "degraded"
        
    if db_status == "down":
        overall_status = "critical"

    return {
        "status": overall_status, 
        "engine_status": "ready",
        "services": {
            "redis": redis_status, 
            "postgresql": db_status, 
            "kafka_consumer": kafka_status,
            "kafka_producer": producer_status,
            "alert_dispatcher": alert_status
        }
    }

@app.get("/metrics", summary="Экспорт метрик Prometheus")
def metrics():
    """
    Возвращает метрики в формате, понятном Prometheus, для сбора данных.
    """
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)

