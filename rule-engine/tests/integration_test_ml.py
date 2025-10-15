# rule-engine/tests/integration_test_ml.py
# python -m rule-engine.tests.integration_test_ml

import sys
import logging
import numpy as np
from typing import Dict, Any

from ..src.core.rules import RuleContext, MLRule, RuleResult
from ..src.core.feature_builder import FeatureBuilder
from ..src.core.repository import RuleRepository

class MLModelStub:
    """
    Класс-заглушка для имитации ML-модели, должен быть виден модулю загрузки.
    """
    def __init__(self):
        pass 

    def predict_proba(self, X: np.ndarray) -> np.ndarray:
        if X.ndim != 2 or X.shape[0] != 1:
             raise ValueError("Ожидается 2D массив формы (1, n_features)")

        main_feature_value = X[0, 0] 
        raw_score = 1 / (1 + np.exp(-(main_feature_value - 8) / 0.5))
        
        proba_class_1 = np.clip(raw_score, 0.01, 0.99)
        proba_class_0 = 1 - proba_class_1
        
        return np.array([[proba_class_0, proba_class_1]])

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

formatter = logging.Formatter('%(levelname)s: %(message)s')

if not logger.handlers:
    ch = logging.StreamHandler(sys.stdout)
    ch.setLevel(logging.INFO)
    ch.setFormatter(formatter)
    logger.addHandler(ch)

logger.info("--- Интеграционный тест ML-правила: Запуск ---")

ML_RULE_DATA: Dict[str, Any] = {
    "id": "ml-risk-score-1",
    "name": "ML_Risk_Score_High",
    "type": "ML",
    "priority": 10,
    "status": "ACTIVE",
    "params": {
        "model_version": "v1.0",
        "threshold": 0.70,
        "model_path": "resources/models/fraud_model_v1.pkl",#"/app/resources/models/fraud_model_v1.pkl",
        "features": {
            "amount_log": True,
            "hour_of_day": True,
            "use_agg_10m_cnt": False,
            "use_agg_10m_sum": False
        }
    }
}

TX_A_LOW_AMOUNT = {
    "id": "tx-123",
    "sender_id": "user-A",
    "amount": 100.00,
    "timestamp": "2025-10-15T10:00:00"
}

TX_B_HIGH_AMOUNT = {
    "id": "tx-456",
    "sender_id": "user-B",
    "amount": 5000.00,
    "timestamp": "2025-10-15T15:00:00"
}

try:
    ml_rule = MLRule(**ML_RULE_DATA)
    logger.info("ШАГ 1: MLRule успешно инициализирован и загрузил модель.")
except FileNotFoundError:
    logger.critical("ШАГ 1: ОШИБКА. Файл модели не найден. Проверьте путь и Dockerfile.")
    sys.exit(1)
except Exception as e:
    logger.critical(f"ШАГ 1: Критическая ошибка инициализации: {e}", exc_info=True)
    sys.exit(1)

#context_stub = RuleContext.from_transaction(TX_A_LOW_AMOUNT, history_store={})
context_stub = RuleContext.from_transaction(TX_A_LOW_AMOUNT, redis_client={})

logger.info("\n--- ШАГ 2: ТЕСТ A: Низкая сумма (Ожидаем Проход) ---")
result_a: RuleResult = ml_rule.evaluate(TX_A_LOW_AMOUNT, context_stub)

try:
    assert result_a.details, "ТЕСТ А ПРОВАЛЕН: RuleResult.details пуст (вероятно, ошибка инференса или загрузки)."
    assert not result_a.triggered, "ТЕСТ А ПРОВАЛЕН: Сработал на низкой сумме."
    assert result_a.details["score"] < ml_rule.threshold, "ТЕСТ А ПРОВАЛЕН: Score выше порога, но не сработал."
    logger.info(f"✅ ТЕСТ А УСПЕШЕН: Score={result_a.details['score']:.4f} < Threshold={ml_rule.threshold}. Не сработало.")
except AssertionError as e:
    logger.error(f"❌ {e}")
    sys.exit(1)

logger.info("\n--- ШАГ 3: ТЕСТ B: Высокая сумма (Ожидаем Срабатывание) ---")
result_b: RuleResult = ml_rule.evaluate(TX_B_HIGH_AMOUNT, context_stub)

try:
    assert result_b.triggered, "ТЕСТ B ПРОВАЛЕН: Не сработал на высокой сумме."
    assert result_b.details["score"] >= ml_rule.threshold, "ТЕСТ B ПРОВАЛЕН: Score ниже порога, но сработал."
    logger.info(f"✅ ТЕСТ B УСПЕШЕН: Score={result_b.details['score']:.4f} >= Threshold={ml_rule.threshold}. Сработало.")
except AssertionError as e:
    logger.error(f"❌ {e}")
    sys.exit(1)

logger.info("\n--- ШАГ 4: Проверка деталей результата ---")
try:
    assert "inference_time_ms" in result_b.details, "ОШИБКА: Отсутствует время инференса в деталях."
    assert result_b.details["model_version"] == "v1.0", "ОШИБКА: Неверная версия модели в деталях."
    logger.info(f"Проверка: Result B содержит score={result_b.details['score']} и версию={result_b.details['model_version']}")
    logger.info("✅ Проверка деталей: Все ключевые поля (score, threshold, time, version) присутствуют.")

    logger.info("\n--- Интеграционный тест ML-правила: УСПЕШНО ЗАВЕРШЕН ---")

except AssertionError as e:
    logger.error(f"❌ {e}")
    sys.exit(1)
