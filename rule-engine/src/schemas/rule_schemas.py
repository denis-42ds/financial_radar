# rule-engine/src/schemas/rule_schemas.py

from pydantic import BaseModel, Field
from .. import config

# ----------------------------------------------------------------------
# Схемы для внутренней валидации поля 'params' в сложных правилах (ML)
# ----------------------------------------------------------------------

class MLFeatureConfig(BaseModel):
    """Схема конфигурации, описывающая, какие признаки использует ML-модель."""
    amount_log: bool = Field(True, description="Использовать log1p(amount)")
    hour_of_day: bool = Field(True, description="Использовать час транзакции (0-23)")
    use_agg_10m_cnt: bool = Field(True, description="Использовать счетчик транзакций за 10 минут")
    use_agg_10m_sum: bool = Field(True, description="Использовать сумму транзакций за 10 минут")

class MLRuleParams(BaseModel):
    """
    Схема для поля 'params' ML-правила.
    Используется для документации и валидации данных внутри движка правил.
    """
    model_config = {'protected_namespaces': ()}
    model_version: str = Field('v1.0', description="Версия ML-артефакта (для логирования).")
    threshold: float = Field(0.7, ge=0.0, le=1.0, description="Порог вероятности мошенничества (score >= threshold).")
    model_path: str = Field(config.ML_MODEL_PATH, description="Абсолютный путь к файлу модели в контейнере.")
    features: MLFeatureConfig = Field(MLFeatureConfig(), description="Конфигурация признаков для FeatureBuilder.")

