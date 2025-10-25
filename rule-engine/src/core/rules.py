# rule-engine/src/core/rules.py

import time
import pickle
import logging
import numpy as np
from datetime import timedelta
from abc import ABC, abstractmethod
from typing import Dict, Any, Optional, List
from .feature_builder import FeatureBuilder
from .. import config

logger = logging.getLogger(__name__)

INFERENCE_TIMEOUT_MS = 50.0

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
    def __init__(self,
                triggered: bool,
                reason: str = "",
                execution_time_ms: float = 0.0,
                details: Dict[str, Any] = None):
        self.triggered = triggered
        self.reason = reason
        self.execution_time_ms = execution_time_ms
        self.details = details or {}

    @staticmethod
    def alert(reason: str, time_ms: float, details: Dict[str, Any] = None):
        return RuleResult(True, reason, time_ms, details)

    @staticmethod
    def processed(time_ms: float, details: Dict[str, Any] = None):
        return RuleResult(False, "", time_ms, details)

    @staticmethod
    def skip(reason: str, time_ms: float, details: Dict[str, Any] = None):
        return RuleResult(False, reason, time_ms, details) 

class RuleContext:
    """
    Контейнер для вспомогательной информации, необходимой правилам.
    Для Pattern Rules здесь будет храниться доступ к истории транзакций (Redis).
    """
    def __init__(self, tx_time: float, history_store: Any, sub_rule_results: Optional[Dict[str, 'RuleResult']] = None):
        self.tx_time = tx_time
        self.history_store = history_store
        self.sub_rule_results = sub_rule_results or {}

    @classmethod
    def from_transaction(cls, transaction: Dict[str, Any], redis_client: Any):
        """Создает контекст из входящей транзакции."""

        tx_time = transaction.get("timestamp", time.time())
        return cls(tx_time=tx_time, history_store=redis_client)

class Rule(ABC):
    """Абстрактный базовый класс для всех правил."""
    def __init__(self,
                 id: str,
                 name: str,
                 type: str,
                 params: Dict[str, Any],
                 priority: int = 100,
                 status: str = 'ACTIVE',
                 score: int = 0):
        self.id = id
        self.name = name
        self.type = type
        self.params = params
        self.priority = priority
        self.status = status
        self.score = params.get('score', score) if score == 0 else score

    @abstractmethod
    def evaluate(self, transaction: Dict[str, Any], context: RuleContext) -> RuleResult:
        """Метод, который должен быть реализован для каждого конкретного типа правила."""
        pass

    def _create_alert_result(self, reason: str, time_ms: float, details: Optional[Dict[str, Any]] = None) -> RuleResult:
        """Вспомогательный метод для создания RuleResult.alert, который гарантирует
           включение статического веса правила (self.score) в детали."""
        if details is None:
            details = {}
        details["rule_weight"] = self.score 
        return RuleResult.alert(reason, time_ms, details)

class ThresholdRule(Rule):
    """Правило, основанное на простом сравнении поля транзакции с пороговым значением."""
    
    def evaluate(self, transaction: Dict[str, Any], context: RuleContext) -> RuleResult:
        start_time = time.perf_counter()
        
        field = self.params.get('field')
        operator = self.params.get('operator')
        value = self.params.get('value')
        
        tx_value = _get_value_from_tx(transaction, field)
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
            if operator == "GREATER_THAN" and numerical_tx_value > value:
                triggered = True
            elif operator == "LESS_THAN" and numerical_tx_value < value:
                triggered = True
            elif operator == "EQUALS" and numerical_tx_value == value:
                triggered = True

        except (TypeError, ValueError, KeyError) as e:
            reason = f"КРИТИЧЕСКАЯ ОШИБКА: Некорректный params/данные: {e}"
            logger.error(f"Правило {self.name} ({self.id}) не выполнено: {reason}")
            triggered = False

        exec_time = (time.perf_counter() - start_time) * 1000

        if triggered:
            return self._create_alert_result(reason, exec_time)
        else:
            return RuleResult.processed(exec_time)

class PatternRule(Rule):
    """
    Правило, основанное на подсчете событий в заданном временном окне (Redis).
    (Например, 5 транзакций менее 500$ за 10 минут).
    
    Теперь поддерживает группировку по нескольким полям (group_fields) 
    и выбирает максимальный счетчик.
    """
    def evaluate(self, transaction: Dict[str, Any], context: RuleContext) -> RuleResult:
        start_time = time.perf_counter()
        window_minutes = self.params.get('window_minutes')
        min_count = self.params.get('min_count')
        max_amount = self.params.get('max_amount')
        group_fields = self.params.get('group_fields', []) 
        tx_id = transaction.get('correlation_id', str(context.tx_time))
        tx_amount = _get_value_from_tx(transaction, 'amount') 

        logger.info(f"--- Проверка Pattern Rule '{self.name}' (Tx ID: {tx_id}) ---")
        logger.info(f"Pattern Rule '{self.name}': Params: min_count={min_count}, max_amount={max_amount}, window_minutes={window_minutes}, group_fields='{group_fields}'")
        logger.info(f"Pattern Rule '{self.name}': Tx Amount: {tx_amount}")

        if tx_amount is None:
            exec_time = (time.perf_counter() - start_time) * 1000
            return RuleResult.skip(f"Ошибка: поле 'amount' отсутствует.", exec_time)

        try:
             float_max_amount = float(max_amount)
        except (TypeError, ValueError):
             float_max_amount = max_amount 

        if tx_amount > max_amount:
            logger.info(f"Pattern Rule '{self.name}': Пропуск. Сумма {tx_amount} > Max Amount {max_amount}.")
            exec_time = (time.perf_counter() - start_time) * 1000
            return RuleResult.processed(exec_time)
        
        max_count = 0
        group_details = {}

        if not group_fields or not isinstance(group_fields, list):
            exec_time = (time.perf_counter() - start_time) * 1000
            logger.error(f"Pattern Rule '{self.name}': КЛЮЧЕВАЯ ОШИБКА: Параметр 'group_fields' не указан или не является списком.")
            return RuleResult.skip(f"Ошибка: 'group_fields' не указан в правиле.", exec_time)

        for field in group_fields:
            group_id = _get_value_from_tx(transaction, field)

            if group_id is None or (isinstance(group_id, str) and not str(group_id).strip()):
                logger.warning(f"Pattern Rule '{self.name}': Поле группировки '{field}' отсутствует или имеет пустое значение ({group_id}). Пропуск этого поля.")
                continue

            group_id = str(group_id)
            redis_key = f"pattern:{self.id}:{field}:{group_id}"
            redis_cli = context.history_store

            pipe = redis_cli.pipeline()
            current_ts = time.time()
            min_score = current_ts - (window_minutes * 60)
            pipe.zremrangebyscore(redis_key, 0, min_score)
            pipe.zadd(redis_key, {tx_id: current_ts})
            pipe.zcard(redis_key)
            pipe.expire(redis_key, int(window_minutes * 60 * 1.2)) 

            results = pipe.execute()

            try:
                current_count = results[2]
            except (IndexError, TypeError):
                current_count = -1
                logger.error(f"Pattern Rule '{self.name}': Ошибка индексации результатов Redis для поля '{field}'.")
                continue 

            logger.info(f"Pattern Rule '{self.name}': Field '{field}', ID: {group_id}. Count: {current_count}. Required: {min_count}")

            if current_count > max_count:
                max_count = current_count
                group_details = {
                    "grouped_by_field": field,
                    "grouped_by_id": group_id,
                    "count": current_count
                }

        triggered = max_count >= min_count
        
        reason = f"Обнаружен паттерн: {max_count} транзакций <= ${max_amount} за {window_minutes} мин. Группировка по {group_details.get('grouped_by_field', 'N/A')} ID {group_details.get('grouped_by_id', 'N/A')}." if triggered else ""

        exec_time = (time.perf_counter() - start_time) * 1000

        if triggered:
            return self._create_alert_result(reason, exec_time, details=group_details)
        else:
            return RuleResult.processed(exec_time, details={"max_count": max_count, "group_details": group_details})

class MLRule(Rule):
    """
    Правило, использующее предобученную модель для оценки вероятности мошенничества.
    Модель загружается при инициализации.
    """
    def __init__(self,
                 id: str,
                 name: str,
                 type: str,
                 params: Dict[str, Any],
                 priority: int = 100,
                 status: str = 'ACTIVE',
                 score: int = 0):
        super().__init__(id, name, type, params, priority, status, score)

        self.threshold = self.params.get('threshold', 0.7)
        self.model_path = self.params.get('model_path', config.ML_MODEL_PATH)
        self.model_version = self.params.get('model_version', 'v1.0')
        self.model = self._load_model()
        feature_config = self.params.get('features', {})
        self.feature_builder = FeatureBuilder(feature_config)

    def _load_model(self: 'MLRule'):
        """Загрузка артефакта модели один раз при старте."""
        if not self.model_path:
            logger.critical(f"MLRule {self.name}: model_path не указан. Правило не будет работать.")
            return None

        try:
            with open(self.model_path, 'rb') as f:
                model = pickle.load(f)
            logger.info(f"MLRule {self.name}: Модель {self.model_version} успешно загружена из {self.model_path}.")
            # Прогрев модели (холостой инференс)
            # model.predict(np.zeros((1, len(self.feature_builder.feature_order))))
            return model
        except FileNotFoundError:
            logger.critical(f"MLRule {self.name}: Файл модели не найден по пути: {self.model_path}")
            return None
        except Exception as e:
            logger.critical(f"MLRule {self.name}: Критическая ошибка загрузки модели: {e}", exc_info=True)
            return None

    def evaluate(self, transaction: Dict[str, Any], context: RuleContext) -> RuleResult:
        """Сбор признаков -> Инференс -> Сравнение с порогом."""

        if self.model is None:
            return RuleResult.skip(
                reason="Модель не загружена или не инициализирована.", 
                time_ms=0.0
            )

        start_time = time.perf_counter()
        tx_id = transaction.get('correlation_id', str(context.tx_time))

        try:
            # 1. Сбор признаков
            feature_vector = self.feature_builder.build_features(transaction, context.history_store)
            feature_list = feature_vector[0].tolist() if isinstance(feature_vector, np.ndarray) and feature_vector.ndim == 2 else feature_vector
            logger.info(f"MLRule {self.name} (TX: {tx_id}): Feature Vector (Input to model): {str(feature_list)}")

            # 2. Инференс (предсказание)
            score = self.model.predict_proba(feature_vector)[:, 1][0]
            inference_time_ms = (time.perf_counter() - start_time) * 1000
            logger.warning(
                f"MLRule {self.name} (TX: {tx_id}): RESULT: Score={score:.4f}, Threshold={self.threshold:.4f}. Triggered={score >= self.threshold}"
            )

            # 3. Проверка таймаута
            if inference_time_ms > INFERENCE_TIMEOUT_MS:
                logger.warning(f"MLRule {self.name}: Инференс превысил таймаут ({inference_time_ms:.2f} мс). Пропуск.")
                return RuleResult.skip(
                    reason="Превышен таймаут инференса.", 
                    time_ms=inference_time_ms
                )

            # 4. Сравнение с порогом
            triggered = score >= self.threshold

            # 5. Сбор деталей для логирования и объяснимости
            details = {
                "ml_score": round(float(score), 4),
                "threshold": self.threshold,
                "model_version": self.model_version,
                "inference_time_ms": round(inference_time_ms, 2),
                "score": round(float(score), 4),
            }

            reason = f"ML Score: {details['score']} >= Threshold {self.threshold}"

            if triggered:
                logger.critical(f"MLRule {self.name} (TX: {tx_id}): *** ALERT *** Rule triggered with score {score:.4f}!")
                return self._create_alert_result(reason, inference_time_ms, details)
            else:
                return RuleResult.processed(inference_time_ms, details)

        except Exception as e:
            logger.error(f"MLRule {self.name}: Критическая ошибка инференса/сборки фичей: {e}", exc_info=True)
            return RuleResult.skip(
                reason=f"Ошибка инференса: {e}", 
                time_ms=(time.perf_counter() - start_time) * 1000
            )

class CompositeRule(Rule):
    """
    Правило, комбинирующее результаты других правил (подправил) с помощью
    логического оператора (AND/OR).
    
    """
    def evaluate(self, transaction: Dict[str, Any], context: RuleContext) -> RuleResult:
        start_time = time.perf_counter()

        sub_rule_ids: List[str] = self.params.get('sub_rule_ids', [])
        operator: str = self.params.get('operator', 'AND').upper()
        exec_time = 0.0
        triggered = False
        final_reason = ""
        details: Dict[str, Any] = {}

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
            valid_results = [res for res in sub_results if not res.reason.startswith(("Ошибка", "Модель не загружена", "Превышен таймаут"))]
            triggered_count = sum(1 for res in valid_results if res.triggered)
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

            details['sub_rule_results'] = {
                rule_id: res.details
                for rule_id, res in context.sub_rule_results.items() 
                if rule_id in sub_rule_ids
            }

        except Exception as e:
            final_reason = f"КРИТИЧЕСКАЯ ОШИБКА в Composite Rule: {e}"
            logger.error(f"Правило {self.name} ({self.id}) не выполнено: {final_reason}")
            triggered = False

        exec_time = (time.perf_counter() - start_time) * 1000

        if triggered:
            return self._create_alert_result(final_reason, exec_time, details=details)
        else:
            return RuleResult.processed(exec_time, details=details)

RULE_TYPE_MAPPING: Dict[str, type] = {
    "THRESHOLD": ThresholdRule,
    "PATTERN": PatternRule,
    "ML_MODEL": MLRule,
    "COMPOSITE": CompositeRule,
}

def get_rule_class(rule_type: str) -> Optional[type]:
    """Возвращает класс правила по его строковому типу."""
    return RULE_TYPE_MAPPING.get(rule_type)
