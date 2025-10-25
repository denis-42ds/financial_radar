# rule-engine/src/core/feature_builder.py

import math
import logging
import numpy as np
from typing import Dict, Any, List
from ..schemas.rule_schemas import MLFeatureConfig 

logger = logging.getLogger(__name__)

class FeatureBuilder:
    """
    Класс для подготовки вектора признаков для ML-модели.
    Он обеспечивает, что признаки передаются в ML-модель в ожидаемом порядке
    и формате (4 численных признака).
    """

    _MODEL_FEATURE_ORDER = ["amount", "device_risk_score", "sender_id", "recipient_id"]

    def __init__(self, feature_config: Dict[str, Any]):
        try:
            self.config = MLFeatureConfig(**feature_config)
        except Exception as e:
            logger.error(f"FeatureBuilder: Ошибка валидации MLFeatureConfig: {e}")
            self.config = MLFeatureConfig() 

        self.feature_order = self._MODEL_FEATURE_ORDER 

        logger.info(f"FeatureBuilder инициализирован. Используемый порядок признаков: {self.feature_order}")

    def _get_value(self, transaction: Dict[str, Any], field: str) -> float:
        """
        Безопасно извлекает значение из транзакции и преобразует его в float.
        Возвращает 0.0, если значение отсутствует или не может быть преобразовано.
        """
        try:
            value = transaction.get(field)

            if value is None:
                logger.warning(f"Признак '{field}' отсутствует в транзакции. Использовано 0.0.")
                return 0.0

            return float(value)
        except ValueError:
            logger.warning(f"Не удалось преобразовать признак '{field}' со значением '{value}' в число. Использовано 0.0.")
            return 0.0

    def build_features(self, tx: Dict[str, Any], history_store: Any) -> np.ndarray:
        """
        Собирает вектор признаков из транзакции в соответствии с self.feature_order.
        
        :param tx: Сырые данные транзакции.
        :param history_store: Хранилище истории (в данном случае не используется).
        :return: Вектор признаков np.ndarray (2D-массив (1, 4)).
        """
        features_list = []

        for field in self.feature_order:
            features_list.append(self._get_value(tx, field))

        if len(features_list) != len(self.feature_order):
            logger.critical(f"FeatureBuilder: Собрано {len(features_list)} признаков, ожидалось {len(self.feature_order)}.")
            raise ValueError(f"Неправильное количество признаков: {len(features_list)} (ожидалось 4).")

        feature_vector = np.array([features_list], dtype=np.float32)

        logger.debug(f"Собран вектор признаков: {feature_vector}") 

        return feature_vector

