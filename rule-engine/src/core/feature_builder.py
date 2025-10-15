# rule-engine/src/core/feature_builder.py

import numpy as np
import math
from typing import Dict, Any, List
from datetime import datetime
import logging

from ..schemas.rule_schemas import MLFeatureConfig

logger = logging.getLogger(__name__)

class FeatureBuilder:
    """
    Класс для подготовки вектора признаков для ML-модели.
    Использует конфигурацию из БД (MLFeatureConfig) и переиспользует агрегаты из контекста.
    """

    def __init__(self, feature_config: Dict[str, Any]):
        # Валидируем и сохраняем конфигурацию признаков
        self.config = MLFeatureConfig(**feature_config)
        # Определяем фиксированный порядок признаков, ожидаемый моделью
        self.feature_order = self._define_feature_order()
        logger.info(f"FeatureBuilder инициализирован. Порядок признаков: {self.feature_order}")

    def _define_feature_order(self) -> List[str]:
        """
        Определяет фиксированный порядок признаков.
        Этот порядок ДОЛЖЕН СТРОГО соответствовать порядку, использованному при обучении модели.
        """
        features = []

        # 1. Признаки из транзакции
        if self.config.amount_log:
            features.append('amount_log')
        if self.config.hour_of_day:
            features.append('hour_of_day')

        # 2. Агрегаты из контекста (переиспользуем)
        if self.config.use_agg_10m_cnt:
            features.append('cnt_10m')
        if self.config.use_agg_10m_sum:
            features.append('sum_10m')

        # Здесь можно добавить другие признаки: 'is_new_client', 'geo_match', и т.д.

        return features

    def build_features(self, tx: Dict[str, Any], context: Dict[str, Any]) -> np.ndarray:
        """
        Собирает признаки из транзакции (tx) и контекста (context) в вектор.

        :param tx: Сырые данные транзакции.
        :param context: Агрегированные данные от Window/Pattern Rules.
        :return: Вектор признаков np.ndarray (1D или 2D, в зависимости от модели).
        """
        features_dict = {}

        # -------------------- 1. Признаки из TX --------------------

        # Log-трансформация суммы
        amount = tx.get('amount', 0.0)
        if self.config.amount_log:
            # Используем np.log1p(x) = log(1+x), чтобы избежать log(0)
            features_dict['amount_log'] = np.log1p(amount)

        # Час суток
        if self.config.hour_of_day:
            try:
                # Входящая временная метка может быть UNIX (int) или ISO-строкой.
                # Предполагаем ISO-строку из логов: "timestamp": "2025-10-14T09:58:17"
                timestamp_value = tx.get('timestamp')

                if isinstance(timestamp_value, (int, float)):
                    tx_time = datetime.fromtimestamp(timestamp_value)
                elif isinstance(timestamp_value, str):
                    # Пытаемся распарсить ISO-формат
                    tx_time = datetime.fromisoformat(timestamp_value)
                else:
                    raise ValueError("Неизвестный формат timestamp")

                features_dict['hour_of_day'] = tx_time.hour
            except Exception:
                # Дефолт при ошибке парсинга времени (например, -1 или 0)
                features_dict['hour_of_day'] = 0
                logger.warning("Ошибка парсинга времени транзакции для hour_of_day. Использован дефолт 0.")

        # -------------------- 2. Признаки из Context --------------------

        # Переиспользование агрегатов (ключи должны совпадать с тем, что пишут Window Rules)
        # Предполагаем, что ключ формируется как 'sender_cnt_10m'
        sender_id = tx.get('sender_id')

        if self.config.use_agg_10m_cnt:
            # Ключ может быть: 'sender_id_101_cnt_10m' или просто 'cnt_10m' в контексте
            features_dict['cnt_10m'] = context.get(f'{sender_id}_cnt_10m', 0)

        if self.config.use_agg_10m_sum:
            features_dict['sum_10m'] = context.get(f'{sender_id}_sum_10m', 0.0)

        # -------------------- 3. Финальная сборка --------------------

        # Сборка вектора в **фиксированном** порядке, используя 0/дефолты для пропущенных
        feature_vector = [features_dict.get(name, 0) for name in self.feature_order]

        # Модель ожидает 2D массив, даже для одного примера: [[feature_1, feature_2, ...]]
        return np.array([feature_vector], dtype=np.float32)
