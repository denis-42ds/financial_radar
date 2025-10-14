# rule-engine/src/schemas/rule_schemas.py

from typing import Optional, Dict, Any, List
from pydantic import BaseModel, Field

# Базовая схема, используемая для создания и обновления
class RuleBase(BaseModel):
    name: str = Field(..., description="Уникальное имя правила")
    type: str = Field(..., description="Тип правила: THRESHOLD, PATTERN, ML, COMPOSITE")
    priority: int = Field(100, ge=1, description="Приоритет выполнения (ниже число - выше приоритет)")
    params: Dict[str, Any] = Field(..., description="JSON-конфигурация (например, 'field', 'operator', 'value')")
    status: str = Field('ACTIVE', description="Статус правила: ACTIVE или INACTIVE")

    class Config:
        from_attributes = True

# Схема для создания нового правила (принимает все поля RuleBase)
class RuleCreate(RuleBase):
    pass

# Схема для обновления правила (все поля опциональны)
class RuleUpdate(BaseModel):
    name: Optional[str] = None
    type: Optional[str] = None
    priority: Optional[int] = Field(None, ge=1)
    params: Optional[Dict[str, Any]] = None
    status: Optional[str] = None

# Схема для возврата данных (включает ID и временные метки)
class RuleOut(RuleBase):
    id: str = Field(..., description="Уникальный ID правила (UUID)")
    created_at: str
    updated_at: Optional[str] = None
