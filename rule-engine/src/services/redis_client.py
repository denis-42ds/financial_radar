# rule-engine/src/services/redis_vlient.py

import os
import redis
import logging

logger = logging.getLogger(__name__)

REDIS_HOST = os.getenv("REDIS_HOST", "radar-redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))

redis_client = None

def init_redis():
    """Инициализирует подключение к Redis."""
    global redis_client
    try:
        redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
        redis_client.ping()
        logger.info(f"Подключение к Redis успешно: {REDIS_HOST}:{REDIS_PORT}")
        return redis_client
    except Exception as e:
        logger.error(f"Ошибка при подключении к Redis: {e}", exc_info=True)
        return None
