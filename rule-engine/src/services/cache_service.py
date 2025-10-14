# rule-engine/src/services/cache_service.py

import os
import logging
import json
from typing import List, Dict, Any

import redis
from sqlalchemy.orm import Session
from sqlalchemy import select
from ..models.db_models import FlexibleRule
from .db_service import session_scope

logger = logging.getLogger(__name__)

REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = os.getenv("REDIS_PORT", "6379")
RULES_CACHE_KEY = "active_rules_cache"

class RuleCacheService:
    """Сервис для управления кэшем активных правил в Redis."""
    def __init__(self):
        try:
            self.redis_client = redis.Redis(
                host=REDIS_HOST,
                port=int(REDIS_PORT),
                decode_responses=True
                )
            self.redis_client.ping()
            logger.info("Redis: Успешное подключение к кэш-серверу.")
        except redis.exceptions.ConnectionError as e:
            logger.error(f"Redis: Ошибка подключения к {REDIS_HOST}:{REDIS_PORT}. {e}", exc_info=True)
            self.redis_client = None

    def load_active_rules_from_db(self):
        """Загружает активные правила из PostgreSQL в Redis."""
        if not self.redis_client:
            logger.warning("Кэширование пропущено: Redis недоступен.")
            return

        active_rules_list: List[Dict[str, Any]] = []

        try:
            with session_scope() as session:

                active_rules = session.scalars(
                    select(FlexibleRule)
                    .filter(FlexibleRule.status == 'ACTIVE')
                    .order_by(FlexibleRule.priority.asc())
                    ).all()

                for rule in active_rules:
                    active_rules_list.append(rule.to_dict())

            json_data = json.dumps(active_rules_list, ensure_ascii=False)

            self.redis_client.set(RULES_CACHE_KEY, json_data)
            logger.info(f"Redis: Успешно загружено {len(active_rules_list)} активных правил.")

        except Exception as e:
            logger.error(f"Redis: Ошибка при загрузке правил из БД в кэш: {e}", exc_info=True)

    def get_active_rules(self) -> List[Dict[str, Any]]:
        """Получает активные правила из Redis. Идеально для Rule Evaluator."""
        if not self.redis_client:
            logger.warning("Получение правил из кэша пропущено: Redis недоступен. Возвращаем пустой список.")
            return []

        try:
            json_data = self.redis_client.get(RULES_CACHE_KEY)

            if json_data:
                return json.loads(json_data)

            logger.warning("Redis: Ключ активных правил пуст. Попробуйте выполнить ручную загрузку.")
            return []

        except Exception as e:
            logger.error(f"Redis: Ошибка при получении правил из кэша: {e}", exc_info=True)
            return []

rule_cache_service = RuleCacheService()
