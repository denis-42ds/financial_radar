# rule-engine/src/core/rules.py
from datetime import timedelta 
from abc import ABC, abstractmethod
from typing import Dict, Any
import time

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
        reason = f"Порог: {field} {operator} {value}"

        if tx_value is None:
             # Невозможно применить правило, если поля нет
            exec_time = (time.perf_counter() - start_time) * 1000
            return RuleResult(False, f"Ошибка: поле '{field}' отсутствует.", exec_time)

        # Простая реализация сравнения (можно улучшить)
        if operator == "GREATER_THAN" and tx_value > value:
            triggered = True
        elif operator == "LESS_THAN" and tx_value < value:
            triggered = True
        elif operator == "EQUALS" and tx_value == value:
            triggered = True
        
        exec_time = (time.perf_counter() - start_time) * 1000 # Время в мс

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

        triggered = current_count >= min_count

        reason = f"Обнаружен паттерн: {current_count} транзакций > $0, < ${max_amount} за {window_minutes} мин. (Порог: {min_count})." if triggered else ""

        exec_time = (time.perf_counter() - start_time) * 1000

        return RuleResult(triggered, reason, exec_time)
