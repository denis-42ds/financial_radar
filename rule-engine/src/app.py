# rule-engine/src/app.py

import logging
import threading
from typing import Optional

from fastapi import FastAPI
from services.db_service import init_db, seed_initial_rules
from services.cache_service import rule_cache_service
from logging_config import setup_logging
import api.rules_routes
from consumers.transaction_consumer import TransactionConsumer

logger = setup_logging()
consumer_thread: Optional[TransactionConsumer] = None

app = FastAPI(
    title="Financial Radar Rule Engine MVP",
    description="API для управления правилами и просмотра журнала мошенничества.",
    version="1.0.0"
)

app.include_router(api.rules_routes.router, prefix="/api", tags=["Rules"])

@app.on_event("startup")
def startup_event():
    logger.info("Запуск Rule Engine... Выполнение стартовых задач.")

    init_db()
    seed_initial_rules()

    rule_cache_service.load_active_rules_from_db() 

    global consumer_thread
    if consumer_thread is None or not consumer_thread.is_alive():
        consumer_thread = TransactionConsumer()
        consumer_thread.start()
        logger.info("Kafka Consumer запущен в фоновом потоке.")

@app.on_event("shutdown")
def shutdown_event():
    global consumer_thread
    if consumer_thread:
        consumer_thread.stop()
        consumer_thread.join(timeout=3) 
        logger.warning("Kafka Consumer остановлен.")

@app.get("/api/health")
def health_check():
    logger.debug("Обработан запрос /api/health")
    # TODO: В будущем добавить проверку ping Redis
    return {"status": "ok", "db_status": "connected"}
