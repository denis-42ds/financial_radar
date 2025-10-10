# rule-engine/src/core/engine.py

from typing import Dict, Any
from datetime import datetime

from ..services.db_service import session_scope, get_db
from ..models.db_models import TransactionResult, AlertLog
from .repository import RuleRepository
from .rules import RuleContext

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

        alerts = []

        # 3. Применение правил
        for rule in rules_to_run:
            result = rule.evaluate(transaction, context)

            if result.triggered:
                alerts.append({
                    "rule_id": rule.id,
                    "reason": result.reason,
                    "time_ms": result.execution_time_ms
                })
                # Политика: COLLECT_ALL (собираем все срабатывания)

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
                for alert in alerts:
                    log_entry = AlertLog(
                        correlation_id=tx_id,
                        rule_id_triggered=alert["rule_id"],
                        transaction_details=transaction,
                        status="PENDING"
                    )
                    session.add(log_entry)
        
        return {"status": final_status, "alerts": alerts}
