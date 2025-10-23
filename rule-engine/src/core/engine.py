# rule-engine/src/core/engine.py

import json
import uuid
import logging
from datetime import datetime
from typing import Dict, Any, List, Optional

from .repository import RuleRepository
from ..services.db_service import session_scope, get_db
from ..models.db_models import TransactionResult, AlertLog
from .rules import RuleContext, RuleResult as RuleBaseResult
from ..models.schemas import RuleResult as PydanticRuleResult, AlertLogResponse

logger = logging.getLogger(__name__)

rule_repository: Optional[RuleRepository] = None 
redis_client: Optional[Any] = None 

class RuleEngine:
    """
    Ядро системы: управляет порядком применения правил и сохранением вердикта.
    """
    def __init__(self, repository: RuleRepository, redis_cli: Any):
        self.repository = repository
        self.redis_client = redis_cli

    def process_transaction(self, transaction: Dict[str, Any]) -> List[Dict[str, Any]]:
        """
        Основной метод обработки транзакции. 
        Возвращает список словарей, соответствующих схеме AlertLogResponse, для отправки в Kafka.
        """
        
        # 1. Подготовка контекста и базовых данных
        tx_id = transaction.get("correlation_id", str(uuid.uuid4()))
        transaction["correlation_id"] = tx_id
        
        context = RuleContext.from_transaction(transaction, self.redis_client)
        
        # 2. Получение правил
        rules_to_run = self.repository.get_active_rules() 

        # 3. Применение правил и сбор результатов
        db_alert_logs: List[AlertLog] = []
        triggered_rules_for_kafka: List[PydanticRuleResult] = []
        all_rule_results: Dict[str, RuleBaseResult] = {}
        total_risk_score = 0 
        
        current_time = datetime.utcnow()
#        tx_timestamp = transaction.get("transaction_time", current_time)
        timestamp_source = transaction.get("timestamp") or transaction.get("transaction_time")
        tx_timestamp = timestamp_source if timestamp_source is not None else current_time
        if isinstance(tx_timestamp, str):
            try:
                tx_timestamp = datetime.fromisoformat(tx_timestamp.replace('Z', '+00:00'))
            except ValueError:
                logger.error(f"Не удалось преобразовать строковую метку времени '{timestamp_source}'. Используем current_time.")
                tx_timestamp = current_time

        extended_transaction_details = transaction.copy()

        for rule in rules_to_run:
            context.sub_rule_results = all_rule_results
            result = rule.evaluate(transaction, context)
            all_rule_results[rule.id] = result

            if result.triggered:
                total_risk_score += rule.score

                # 3a. Создание записи для БД (AlertLog - SQLAlchemy)
                alert_log_entry = AlertLog(
                    correlation_id=tx_id,
                    rule_id_triggered=rule.id,
                    rule_name=rule.name,
                    reason=result.reason,
                    triggered_value=str(result.details.get('actual', rule.score)),
                    transaction_details=extended_transaction_details,
                    status="NEW",
                    alert_details={
                        "execution_time_ms": round(result.execution_time_ms, 3),
                        "score": rule.score,
                        "threshold": result.details.get('threshold')
                    }
                )
                db_alert_logs.append(alert_log_entry)
                
                # 3b. Создание записи для Kafka (PydanticRuleResult)
                pydantic_rule_result = PydanticRuleResult(
                    rule_id=rule.id,
                    rule_name=rule.name,
                    score_impact=rule.score,
                    description=result.reason
                )
                triggered_rules_for_kafka.append(pydantic_rule_result)
                
                logger.warning(f"Правило сработало: {rule.name} (TX: {tx_id}) - Балл: {rule.score}")

            try:
                if float(result.execution_time_ms) > 10.0:
                    logger.warning(f"ПРОФИЛИРОВАНИЕ: Правило '{rule.name}' слишком медленное: {result.execution_time_ms:.3f} мс.")
            except (ValueError, TypeError):
                logger.error(f"Некорректное значение execution_time_ms: {result.execution_time_ms}")

        # 4. Сохранение итогового вердикта (в Postgres)
        final_status = "ALERT" if triggered_rules_for_kafka else "PROCESSED"

        try:
            with session_scope() as session:
                tx_result = TransactionResult(
                    correlation_id=tx_id,
                    final_status=final_status,
                    tx_timestamp=tx_timestamp 
                )
                session.add(tx_result)

                if db_alert_logs:
                    session.add_all(db_alert_logs)
                
                logger.info(f"Вердикт TX ID {tx_id} сохранен в БД. Статус: {final_status}, Балл: {total_risk_score}")

        except Exception as e:
            logger.error(f"Критическая ошибка сохранения в БД для TX ID {tx_id}: {e}", exc_info=True)

        # 5. Возврат агрегированного алерта для Kafka (Используем Pydantic)
        alerts_for_kafka_dicts = []
        if triggered_rules_for_kafka:
            
            final_alert = AlertLogResponse(
                id=str(uuid.uuid4()),
                correlation_id=tx_id,
                timestamp=current_time,
                risk_score=total_risk_score,
                status="NEW",
                triggered_rules=triggered_rules_for_kafka,
                transaction_data=extended_transaction_details
            )
            alerts_for_kafka_dicts.append(final_alert.model_dump()) 
            
        return alerts_for_kafka_dicts

