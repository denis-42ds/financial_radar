# rule-engine/src/core/rule_evaluator.py

import logging
import json
from typing import Dict, Any

logger = logging.getLogger(__name__)

# NOTE: Эта функция будет расширена для использования Redis и записи в AlertLog.
def evaluate_and_log_transaction(transaction: Dict[str, Any]):
    """
    Основная функция для оценки транзакции по всем активным правилам.

    :param transaction: Валидированная транзакция в виде словаря (Dict[str, Any]).
    """
    correlation_id = transaction.get("correlation_id", "N/A")
    amount = transaction.get("amount", 0.0)

    # 1. TODO: Получить активные правила из Redis Cache

    is_fraudulent = False
    triggered_rules = []

    # 2. PLACEHOLDER: Имитация срабатывания правила "Высокая сумма"
    if amount > 5000:
        is_fraudulent = True
        triggered_rules.append({"rule_id": 1, "name": "High_USD_Transaction"})

    if is_fraudulent:
        logger.warning(
            f"💰 ПОДОЗРИТЕЛЬНАЯ ОПЕРАЦИЯ: Correlation ID={correlation_id}, Сумма={amount}. "
            f"Сработали правила: {[r['name'] for r in triggered_rules]}"
        )
        # 3. TODO: Записать алерт в AlertLog (PostgreSQL)
        # 4. TODO: Отправить сообщение в Kafka Topic 'alerts'
    else:
        logger.info(f"Транзакция обработана успешно: Correlation ID={correlation_id}, Сумма={amount}.")

    return is_fraudulent
