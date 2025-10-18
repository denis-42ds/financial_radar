# rule-engine/src/core/engine.py

from typing import Dict, Any, List
from datetime import datetime
import logging
import json
import uuid

from ..services.db_service import session_scope, get_db
from ..models.db_models import TransactionResult, AlertLog
from .repository import RuleRepository
from .rules import RuleContext, RuleResult

logger = logging.getLogger(__name__)

rule_repository: RuleRepository = None 
redis_client: Any = None 

class RuleEngine:
    """
    Ядро системы: управляет порядком применения правил и сохранением вердикта.
    """
    def __init__(self, repository: RuleRepository, redis_cli: Any):
        self.repository = repository
        self.redis_client = redis_cli

#    def process_transaction(self, transaction: Dict[str, Any]) -> List[AlertLog]:
    def process_transaction(self, transaction: Dict[str, Any]) -> List[Dict[str, Any]]:
        """
        Основной метод обработки транзакции. 
        Возвращает список объектов AlertLog, которые должны быть отправлены в Kafka.
        """

        # 1. Подготовка контекста (доступ к Redis для истории)
        tx_id = transaction.get("correlation_id", str(uuid.uuid4()))
        transaction["correlation_id"] = tx_id
        context = RuleContext.from_transaction(transaction, self.redis_client)

        # 2. Получение правил (уже отсортированы по priority)
        rules_to_run = self.repository.get_active_rules() 

        # 3. Применение правил
        triggered_alerts_for_kafka: List[AlertLog] = []
        all_rule_results: Dict[str, RuleResult] = {}
        tx_timestamp_unix = transaction.get("timestamp")
        extended_transaction_details = transaction.copy()

        for rule in rules_to_run:
            context.sub_rule_results = all_rule_results
            result = rule.evaluate(transaction, context)
            all_rule_results[rule.id] = result

            if result.triggered:
                alert_log_entry = AlertLog(
                    correlation_id=tx_id,
                    rule_id_triggered=rule.id,
                    rule_name=rule.name,
                    reason=result.reason,
                    triggered_value=str(result.details.get('score', result.triggered)),
                    transaction_details=extended_transaction_details,
                    status="PENDING",
                    alert_details={
                        "execution_time_ms": round(result.execution_time_ms, 3),
                        "score": result.details.get('score'),
                        "threshold": result.details.get('threshold')
                    }
                )
                triggered_alerts_for_kafka.append(alert_log_entry)
                logger.warning(f"Правило сработало: {rule.name} (TX: {tx_id})")

            if result.execution_time_ms > 10.0:
                 logger.warning(f"ПРОФИЛИРОВАНИЕ: Правило '{rule.name}' слишком медленное: {result.execution_time_ms:.3f} мс.")

        # 4. Сохранение итогового вердикта (в Postgres)
        final_status = "ALERT" if triggered_alerts_for_kafka else "PROCESSED"

        try:
            with session_scope() as session:
                tx_datetime = datetime.fromtimestamp(tx_timestamp_unix) 

                tx_result = TransactionResult(
                    correlation_id=tx_id,
                    final_status=final_status,
                    tx_timestamp=tx_datetime
                )
                session.add(tx_result)

                if triggered_alerts_for_kafka:
#                    for alert in triggered_alerts_for_kafka:
#                        session.add(alert)
                    session.add_all(triggered_alerts_for_kafka)

        except Exception as e:
            logger.error(f"Критическая ошибка сохранения в БД для TX ID {tx_id}: {e}", exc_info=True)

        # 5. Возврат алертов для отправки в Kafka
#        return triggered_alerts_for_kafka
        alerts_for_kafka_dicts = [alert.to_dict() for alert in triggered_alerts_for_kafka]
        return alerts_for_kafka_dicts
