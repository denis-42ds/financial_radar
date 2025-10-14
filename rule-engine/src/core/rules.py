# rule-engine/src/core/rules.py
from datetime import timedelta 
from abc import ABC, abstractmethod
from typing import Dict, Any
import logging
import time

logger = logging.getLogger(__name__)

def _get_value_from_tx(transaction: Dict[str, Any], field_path: str):
    """Безопасно извлекает вложенное значение из словаря (например, 'metadata.ml_score')."""
    keys = field_path.split('.')
    current_value = transaction
    for key in keys:
        if isinstance(current_value, dict) and key in current_value:
            current_value = current_value[key]
        else:
            return None
    return current_value

class RuleResult:
    """Хранит результат проверки одним правилом."""
    def __init__(self, triggered: bool, reason: str = "", execution_time_ms: float = 0.0):
        self.triggered = triggered
        self.reason = reason
        self.execution_time_ms = execution_time_ms

class RuleContext:
    """
    Контейнер для вспомогательной информации, необходимой правилам.
    Для Pattern Rules здесь будет храниться доступ к истории транзакций (Redis).
    """
    def __init__(self, tx_time: float, history_store: Any):
        self.tx_time = tx_time
        self.history_store = history_store

    @classmethod
    def from_transaction(cls, transaction: Dict[str, Any], redis_client: Any):
        """Создает контекст из входящей транзакции."""

        tx_time = transaction.get("timestamp", time.time())
        return cls(tx_time=tx_time, history_store=redis_client)

class Rule(ABC):
    """Абстрактный базовый класс для всех правил."""
    def __init__(self, id: str, name: str, type: str, params: Dict[str, Any], priority: int = 100):
        self.id = id
        self.name = name
        self.type = type
        self.params = params
        self.priority = priority

    @abstractmethod
    def evaluate(self, transaction: Dict[str, Any], context: RuleContext) -> RuleResult:
        """Метод, который должен быть реализован для каждого конкретного типа правила."""
        pass

class ThresholdRule(Rule):
    """Правило, основанное на простом сравнении поля транзакции с пороговым значением."""
    
    def evaluate(self, transaction: Dict[str, Any], context: RuleContext) -> RuleResult:
        start_time = time.perf_counter()
        
        field = self.params.get('field')
        operator = self.params.get('operator')
        value = self.params.get('value')
        
        tx_value = transaction.get(field)
        triggered = False
        exec_time = 0.0

        try:
            if tx_value is None:
                exec_time = (time.perf_counter() - start_time) * 1000
                return RuleResult(False, f"Ошибка: поле '{field}' отсутствует.", exec_time)

            numerical_value = float(value)
            numerical_tx_value = float(tx_value)
            reason = f"Порог: {field} {operator} {value}"

            # Простая реализация сравнения (можно улучшить)
            if operator == "GREATER_THAN" and tx_value > value:
                triggered = True
            elif operator == "LESS_THAN" and tx_value < value:
                triggered = True
            elif operator == "EQUALS" and tx_value == value:
                triggered = True

        except (TypeError, ValueError, KeyError) as e:
            reason = f"КРИТИЧЕСКАЯ ОШИБКА: Некорректный params/данные: {e}"
            logger.error(f"Правило {self.name} ({self.id}) не выполнено: {reason}")
            triggered = False

        exec_time = (time.perf_counter() - start_time) * 1000

        return RuleResult(triggered, reason if triggered else "", exec_time)

class PatternRule(Rule):
    """
    Правило, основанное на подсчете событий в заданном временном окне (Redis).
    (Например, 5 транзакций менее 500$ за 10 минут).
    """
    def evaluate(self, transaction: Dict[str, Any], context: RuleContext) -> RuleResult:
        start_time = time.perf_counter()

        window_minutes = self.params.get('window_minutes')
        min_count = self.params.get('min_count')
        max_amount = self.params.get('max_amount')
        group_by_field = self.params.get('group_by')

        tx_amount = transaction.get('amount', 0)

        logger.info(f"--- Проверка Pattern Rule '{self.name}' ---")
        logger.info(f"Params: min_count={min_count}, max_amount={max_amount}, window={window_minutes} min")
        logger.info(f"Tx Amount: {tx_amount}. Check: {tx_amount <= max_amount}")

        if tx_amount > max_amount:
            exec_time = (time.perf_counter() - start_time) * 1000
            return RuleResult(False, "", exec_time)

        group_id = transaction.get(group_by_field)
        if group_id is None:
            exec_time = (time.perf_counter() - start_time) * 1000
            return RuleResult(False, f"Ошибка: поле группировки '{group_by_field}' отсутствует.", exec_time)

        redis_key = f"pattern:{self.id}:{group_by_field}:{group_id}"

        redis_cli = context.history_store

        pipe = redis_cli.pipeline()

        pipe.zadd(redis_key, {str(time.time()): time.time()})

        min_score = time.time() - (window_minutes * 60)
        pipe.zremrangebyscore(redis_key, 0, min_score)

        pipe.expire(redis_key, int(window_minutes * 60 * 1.2)) 

        pipe.zcard(redis_key)

        results = pipe.execute()
        current_count = results[-1]

        logger.info(f"Redis Key: {redis_key}. Count: {current_count}. Required: {min_count}")

        triggered = current_count >= min_count

        reason = f"Обнаружен паттерн: {current_count} транзакций > $0, < ${max_amount} за {window_minutes} мин. (Порог: {min_count})." if triggered else ""

        exec_time = (time.perf_counter() - start_time) * 1000

        return RuleResult(triggered, reason, exec_time)

class MLRule(Rule):
    """
    Правило, основанное на проверке ML-скора, который находится во вложенном поле.
    """
    def evaluate(self, transaction: Dict[str, Any], context: RuleContext) -> RuleResult:
        start_time = time.perf_counter()
        exec_time = 0.0
        triggered = False
        reason = ""

        try:
            score_field = self.params.get('score_field', 'metadata.ml_score')
            threshold = self.params.get('threshold')

            tx_score = _get_value_from_tx(transaction, score_field)

            if tx_score is None:
                reason = f"Ошибка: поле '{score_field}' отсутствует в транзакции."
                exec_time = (time.perf_counter() - start_time) * 1000
                return RuleResult(False, reason, exec_time)

            numerical_threshold = float(threshold)
            numerical_tx_score = float(tx_score)

            reason = f"ML Score: {numerical_tx_score} > {numerical_threshold}"
            if numerical_tx_score > numerical_threshold:
                triggered = True

        except (TypeError, ValueError, KeyError) as e:
            reason = f"КРИТИЧЕСКАЯ ОШИБКА: Некорректный params/данные для ML Score: {e}"
            logger.error(f"Правило {self.name} ({self.id}) не выполнено: {reason}")
            triggered = False

        exec_time = (time.perf_counter() - start_time) * 1000
        return RuleResult(triggered, reason if triggered else "", exec_time)

class CompositeRule(Rule):
    """
    Правило, комбинирующее результаты других правил (подправил) с помощью
    логического оператора (AND/OR).
    
    Для корректной работы требуется, чтобы RuleEngine собирал результаты всех
    правил и передавал их в контекст (context.sub_rule_results).
    """
    def evaluate(self, transaction: Dict[str, Any], context: RuleContext) -> RuleResult:
        start_time = time.perf_counter()

        sub_rule_ids: List[str] = self.params.get('sub_rule_ids', [])
        operator: str = self.params.get('operator', 'AND').upper()
        exec_time = 0.0
        triggered = False
        final_reason = ""

        try:
            if not sub_rule_ids:
                final_reason = "Ошибка: Composite Rule не содержит подправил."
                exec_time = (time.perf_counter() - start_time) * 1000
                return RuleResult(False, final_reason, exec_time)

            sub_results = [
                context.sub_rule_results.get(rule_id)
                for rule_id in sub_rule_ids
                if context.sub_rule_results.get(rule_id) is not None 
            ]

            triggered_count = sum(1 for res in sub_results if res.triggered)
            final_reason = f"Composite Rule: {operator} ({triggered_count}/{len(sub_rule_ids)} подправил сработало)."

            if operator == 'AND':
                 if triggered_count == len(sub_rule_ids):
                     triggered = True
                     final_reason += " Условие: ВСЕ подправила сработали."
                 else:
                     final_reason += " Условие: НЕ ВСЕ подправила сработали."

            elif operator == 'OR':
                 if triggered_count > 0:
                     triggered = True
                     final_reason += " Условие: ХОТЯ БЫ ОДНО подправило сработало."
                 else:
                     final_reason += " Условие: НИ ОДНО подправило не сработало."
            else:
                final_reason = f"Ошибка: Неизвестный оператор '{operator}'."
                triggered = False

        except Exception as e:
            final_reason = f"КРИТИЧЕСКАЯ ОШИБКА в Composite Rule: {e}"
            logger.error(f"Правило {self.name} ({self.id}) не выполнено: {final_reason}")
            triggered = False

        exec_time = (time.perf_counter() - start_time) * 1000
        return RuleResult(triggered, final_reason if triggered else "", exec_time)
