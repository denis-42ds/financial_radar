# rule-engine/tests/test_rule_evaluation.py

import pytest
import logging
import numpy as np
from unittest.mock import MagicMock
from typing import Dict, Any, Type, List
from src.core.engine import RuleEngine
from src.core.repository import RuleRepository
from src.core.rules import RuleContext, MLRule, ThresholdRule, RuleResult

class MLModelStub:
    def predict_proba(self, X: np.ndarray) -> np.ndarray:
        if X.ndim != 2 or X.shape[0] != 1:
             raise ValueError("Ожидается 2D массив формы (1, n_features)")
        main_feature_value = X[0, 0] 

        raw_score = 1 / (1 + np.exp(-(main_feature_value - 8) / 0.5))
        proba_class_1 = np.clip(raw_score, 0.01, 0.99)
        proba_class_0 = 1 - proba_class_1
        return np.array([[proba_class_0, proba_class_1]])

# --- ФИКСТУРЫ (Автоматическая подготовка тестовых данных и объектов) ---

@pytest.fixture
def context_stub():
    """Создает заглушку контекста (без реального Redis)."""
    return RuleContext.from_transaction({}, MagicMock())

@pytest.fixture
def high_amount_tx() -> Dict[str, Any]:
    """Транзакция, которая должна сработать на пороге и ML."""
    return {
        "correlation_id": "tx-test-high",
        "sender_id": 101,
        "recipient_id": 202,
        "amount": 9000.00,
        "currency": "USD",
        "timestamp": 1740943210
    }

@pytest.fixture
def low_amount_tx() -> Dict[str, Any]:
    """Транзакция, которая должна пройти."""
    return {
        "correlation_id": "tx-test-low",
        "sender_id": 101,
        "recipient_id": 202,
        "amount": 100.00,
        "currency": "USD",
        "timestamp": 1740943200
    }

# --- ТЕСТЫ ДЛЯ ML-ПРАВИЛА ---
def test_ml_rule_high_score_triggers(high_amount_tx, context_stub):
    """Проверяет, что ML-правило срабатывает на высокой сумме."""
    ml_rule = MLRule(
        id="ml-risk-1", name="ML_Risk_Score", type="ML", priority=10, 
        params={"model_version": "v1.0", "threshold": 0.70, "model_path": "resources/models/fraud_model_v1.pkl"}
    )

    result: RuleResult = ml_rule.evaluate(high_amount_tx, context_stub)

    # 9000.00 -> log(9000.00) = 9.1 -> Score >> 0.7
    assert result.triggered is True
    assert result.details["score"] >= ml_rule.threshold
    assert "model_version" in result.details

def test_ml_rule_low_score_passes(low_amount_tx, context_stub):
    """Проверяет, что ML-правило проходит на низкой сумме."""
    ml_rule = MLRule(
        id="ml-risk-1", name="ML_Risk_Score", type="ML", priority=10, 
        params={"model_version": "v1.0", "threshold": 0.70, "model_path": "resources/models/fraud_model_v1.pkl"}
    )
    # 100.00 -> log(100.00) = 4.6 -> Score << 0.7 (около 0.01)

    result: RuleResult = ml_rule.evaluate(low_amount_tx, context_stub)

    assert result.triggered is False
    assert result.details["score"] < ml_rule.threshold

# --- ТЕСТ ДЛЯ THRESHOLD-ПРАВИЛА ---

def test_threshold_rule_triggers(high_amount_tx, context_stub):
    """Проверяет, что Threshold-правило срабатывает."""
    th_rule = ThresholdRule(
        id="th-high-1", name="High_Amount_Threshold", type="THRESHOLD", priority=20,
        params={"field": "amount", "threshold": 5000.00, "operator": "GT"}
    )
    result: RuleResult = th_rule.evaluate(high_amount_tx, context_stub)

    assert result.triggered is True
    assert result.reason == "Поле 'amount' (9000.0) > порога 5000.0"

def test_threshold_rule_passes(low_amount_tx, context_stub):
    """Проверяет, что Threshold-правило проходит."""
    th_rule = ThresholdRule(
        id="th-high-1", name="High_Amount_Threshold", type="THRESHOLD", priority=20,
        params={"field": "amount", "threshold": 5000.00, "operator": "GT"}
    )
    result: RuleResult = th_rule.evaluate(low_amount_tx, context_stub)

    assert result.triggered is False
    assert result.reason == "Условие не выполнено: amount <= 5000.0"

# --- ТЕСТ ДЛЯ RuleEngine (Интеграция с AlertLog) ---

def test_rule_engine_produces_alert_log(high_amount_tx, context_stub):
    """Проверяет, что RuleEngine возвращает список словарей, представляющих AlertLog."""

    # 1. Заглушка RuleRepository для возврата тестовых правил
    mock_repo = MagicMock(spec=RuleRepository)
    th_rule = ThresholdRule(
        id="th-high-1", name="High_Amount_Threshold", type="THRESHOLD", priority=20,
        params={"field": "amount", "threshold": 5000.00, "operator": "GT"}
    )
    mock_repo.get_active_rules.return_value = [th_rule]

    # 2. Инициализация RuleEngine с заглушками
    engine = RuleEngine(repository=mock_repo, redis_cli=MagicMock())

    # 3. Запуск process_transaction
    alert_logs: List[Dict[str, Any]] = engine.process_transaction(high_amount_tx)

    # 4. Проверки
    assert isinstance(alert_logs, list)
    assert len(alert_logs) == 1
    alert_dict = alert_logs[0]
    assert isinstance(alert_dict, dict) 
    assert "rule_id_triggered" in alert_dict
    assert "correlation_id" in alert_dict
    assert alert_dict["rule_id_triggered"] == "th-high-1"
    assert alert_dict["correlation_id"] == "tx-test-high"
