# rule-engine/src/core/engine.py

from typing import Dict, Any, List
from datetime import datetime
import logging
import json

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

    def process_transaction(self, transaction: Dict[str, Any]) -> Dict[str, Any]:
        """Основной метод обработки транзакции."""

        # 1. Подготовка контекста (доступ к Redis для истории)
        context = RuleContext.from_transaction(transaction, self.redis_client)

        # 2. Получение правил (уже отсортированы по priority)
        rules_to_run = self.repository.get_active_rules() 

        alerts: List[Dict[str, Any]] = []
        all_rule_results: Dict[str, RuleResult] = {}

        # 3. Применение правил
        for rule in rules_to_run:
            context.sub_rule_results = all_rule_results
            result = rule.evaluate(transaction, context)
            all_rule_results[rule.id] = result

            alert_entry = {
                "rule_id": rule.id,
                "rule_name": rule.name,
                "reason": result.reason,
                "time_ms": round(result.execution_time_ms, 3)
            }
            # Политика: COLLECT_ALL (собираем все срабатывания)
            if result.triggered:
                alerts.append(alert_entry)

            if result.execution_time_ms > 10.0:
                logger.warning(f"ПРОФИЛИРОВАНИЕ: Правило '{rule.name}' слишком медленное: {result.execution_time_ms:.3f} мс.")

        # 4. Сохранение итогового вердикта (в Postgres)
        final_status = "ALERT" if alerts else "PROCESSED"
        tx_id = transaction.get("correlation_id")

        with session_scope() as session:
            tx_datetime = datetime.fromtimestamp(transaction.get("timestamp"))

            # Сохранение финального вердикта
            tx_result = TransactionResult(
                correlation_id=tx_id,
                final_status=final_status,
                tx_timestamp=tx_datetime
            )
            session.add(tx_result)

            # Сохранение сработавших оповещений в AlertLog
            if alerts:
                extended_transaction_details = transaction.copy()
                extended_transaction_details['triggered_alerts'] = alerts
                for alert in alerts:
                    log_entry = AlertLog(
                        correlation_id=tx_id,
                        rule_id_triggered=alert["rule_id"],
                        transaction_details=extended_transaction_details,
                        status="PENDING"
                    )
                    session.add(log_entry)
        
        return {"status": final_status, "alerts": alerts}
