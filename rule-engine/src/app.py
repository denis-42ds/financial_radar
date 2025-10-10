# rule-engine/src/app.py

import logging
from typing import Optional, Any
from fastapi import FastAPI

from .services.db_service import init_db, seed_initial_rules
from .services.redis_client import init_redis
from .logging_config import setup_logging
from .api import rules_routes, alerts_routes

from .core.repository import RuleRepository
from .core.engine import RuleEngine
from .consumers.transaction_consumer import TransactionConsumer

logger = setup_logging()

rule_repository: Optional[RuleRepository] = None 
rule_engine: Optional[RuleEngine] = None         
redis_cli: Optional[Any] = None
consumer_thread: Optional[TransactionConsumer] = None 

app = FastAPI(
    title="Financial Radar Rule Engine MVP",
    description="Платформа обнаружения мошенничества. MVP: Гибкие правила, Kafka, PostgreSQL, Redis.",
    version="2.0.0"
)

app.include_router(rules_routes.router, prefix="/api", tags=["Rules"])
app.include_router(alerts_routes.router, prefix="/api", tags=["Alerts"])

@app.on_event("startup")
def startup_event():
    global rule_repository, rule_engine, redis_cli, consumer_thread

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

    # 5. Запуск Kafka Consumer (передаем Engine)
    if consumer_thread is None or not consumer_thread.is_alive():
        consumer_thread = TransactionConsumer(rule_engine=rule_engine) 
        consumer_thread.start()
        logger.info("Kafka Consumer запущен в фоновом потоке, интегрирован с Rule Engine.")

    logger.info("--- Инициализация завершена. Система готова. ---")

@app.on_event("shutdown")
def shutdown_event():
    global consumer_thread
    if consumer_thread:
        consumer_thread.stop()
        consumer_thread.join(timeout=3)
        logger.warning("Kafka Consumer остановлен.")

@app.get("/api/health")
def health_check():
    # TODO: Добавить проверку ping Redis/Kafka
    status = "ok"
    if redis_cli is None or not redis_cli.ping():
        status = "redis_down"

    return {"status": status, "db_status": "connected", "engine_status": "ready"}
