# rule-engine/src/schemas/rule_schemas.py

from typing import Optional, Dict, Any, List
from pydantic import BaseModel, Field

class MLFeatureConfig(BaseModel):
    """Схема конфигурации, описывающая, какие признаки использует ML-модель."""
    amount_log: bool = Field(True, description="Использовать log1p(amount)")
    hour_of_day: bool = Field(True, description="Использовать час транзакции (0-23)")
    use_agg_10m_cnt: bool = Field(True, description="Использовать счетчик транзакций за 10 минут")
    use_agg_10m_sum: bool = Field(True, description="Использовать сумму транзакций за 10 минут")

class MLRuleParams(BaseModel):
    """
    Схема для поля 'params' ML-правила. 
    Используется для документации, хотя сам тип params остается Dict[str, Any] 
    в основных моделях RuleBase.
    """
    model_config = {'protected_namespaces': ()}
    model_version: str = Field('v1.0', description="Версия ML-артефакта (для логирования).")
    threshold: float = Field(0.7, ge=0.0, le=1.0, description="Порог вероятности мошенничества (score >= threshold).")
    model_path: str = Field("/app/resources/models/fraud_model_v1.pkl", description="Абсолютный путь к файлу модели в контейнере.")
    features: MLFeatureConfig = Field(MLFeatureConfig(), description="Конфигурация признаков для FeatureBuilder.")

class RuleBase(BaseModel):
    name: str = Field(..., description="Уникальное имя правила")
    type: str = Field(..., description="Тип правила: THRESHOLD, PATTERN, ML, COMPOSITE")
    priority: int = Field(100, ge=1, description="Приоритет выполнения (ниже число - выше приоритет)")
    params: Dict[str, Any] = Field(..., description="JSON-конфигурация (например, 'field', 'operator', 'value' для THRESHOLD или MLRuleParams для ML).")
    status: str = Field('ACTIVE', description="Статус правила: ACTIVE или INACTIVE")

    class Config:
        from_attributes = True

class RuleCreate(RuleBase):
    pass

class RuleUpdate(BaseModel):
    name: Optional[str] = None
    type: Optional[str] = None
    priority: Optional[int] = Field(None, ge=1)
    params: Optional[Dict[str, Any]] = None
    status: Optional[str] = None

class RuleOut(RuleBase):
    id: str = Field(..., description="Уникальный ID правила (UUID)")
    created_at: str
    updated_at: Optional[str] = None

