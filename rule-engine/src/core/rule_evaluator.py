# rule-engine/src/core/rule_evaluator.py

import logging
from typing import Dict, Any, List
from datetime import datetime

from ..services.cache_service import rule_cache_service
from ..services.db_service import session_scope
from ..models.db_models import AlertLog

logger = logging.getLogger(__name__)

def _check_condition(transaction_value: float, operator: str, rule_value: float) -> bool:
    """Динамически проверяет условие правила."""
    if operator == 'GREATER_THAN':
        return transaction_value > rule_value
    elif operator == 'LESS_THAN':
        return transaction_value < rule_value
    elif operator == 'EQUALS':
        return transaction_value == rule_value
    # Можно добавить другие операторы по мере расширения MVP
    return False

def _save_alert(correlation_id: str, transaction: Dict[str, Any], rule_id: int):
    """Сохраняет запись о сработавшем алерте в PostgreSQL."""
    try:
        with session_scope() as session:
            new_alert = AlertLog(
                correlation_id=correlation_id,
                rule_id_triggered=rule_id,
                transaction_details=transaction,
                status='PENDING',
                timestamp=datetime.fromtimestamp(transaction.get('timestamp'))
            )
            session.add(new_alert)
            logger.warning(
                f"Алерт сохранен: Correlation ID={correlation_id}, Правило ID={rule_id}."
            )
    except Exception as e:
        logger.error(f"Критическая ошибка сохранения алерта в БД: {e}", exc_info=True)

def evaluate_and_log_transaction(transaction: Dict[str, Any]):
    """
    Основная функция для оценки транзакции по всем активным правилам (из Redis).
    """
    correlation_id = transaction.get("correlation_id", "N/A")

    # 1. Получение активных правил из Redis Cache
    active_rules = rule_cache_service.get_active_rules()

    if not active_rules:
        logger.info(f"Нет активных правил в кэше. Транзакция {correlation_id} пропущена.")
        return

    triggered_rules: List[Dict[str, Any]] = []

    for rule in active_rules:
        rule_field = rule.get('field')
        rule_operator = rule.get('operator')
        rule_value = rule.get('value')

        transaction_value = transaction.get(rule_field)

        if transaction_value is not None:
            try:
                # 2. Выполнение динамической проверки
                if _check_condition(float(transaction_value), rule_operator, rule_value):
                    triggered_rules.append(rule)
            except (ValueError, TypeError):
                # Если поле не может быть преобразовано в число (например, 'currency')
                logger.warning(
                    f"Правило {rule['name']} пропущено: Значение '{rule_field}' не является числом."
                )

    if triggered_rules:
        is_fraudulent = True

        logger.critical(
            f"🚨 МОШЕННИЧЕСТВО ОБНАРУЖЕНО: ID={correlation_id}. "
            f"Сумма={transaction.get('amount')}. Сработали: {[r['name'] for r in triggered_rules]}"
        )

        # 3. Записать алерт в AlertLog для КАЖДОГО сработавшего правила
        for rule in triggered_rules:
            _save_alert(correlation_id, transaction, rule['rule_id'])

        # 4. TODO: Отправить сообщение в Kafka Topic 'alerts' для уведомления внешних систем
    else:
        is_fraudulent = False
        logger.info(f"Транзакция обработана успешно: Correlation ID={correlation_id}.")

    return is_fraudulent
