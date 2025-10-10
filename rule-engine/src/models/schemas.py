# rule-engine/src/models/schemas.py

from pydantic import BaseModel, Field
from datetime import datetime
from typing import Optional, Dict, Any

# --- 1. Схемы для Управления Правилами (Rule CRUD) ---

class RuleBase(BaseModel):
    """Базовая схема для гибкого правила (использует JSON-параметры)."""
    name: str = Field(..., max_length=100, description="Уникальное имя правила.")
    type: str = Field(..., description="Тип правила (THRESHOLD, PATTERN, COMPOSITE).")
    priority: int = Field(100, ge=1, description="Приоритет (меньше = выше).")

    params: Dict[str, Any] = Field(..., description="JSON-конфигурация для движка.")

class RuleCreate(RuleBase):
    """Схема для создания нового правила."""
    status: str = Field("ACTIVE", description="Статус правила: ACTIVE, INACTIVE.")

class RuleUpdate(BaseModel):
    """Схема для обновления существующего правила (все поля опциональны)."""
    name: Optional[str] = None
    priority: Optional[int] = None
    params: Optional[Dict[str, Any]] = None
    status: Optional[str] = None

class RuleResponse(RuleCreate):
    """Схема ответа для правила."""
    id: str
    created_at: datetime
    updated_at: datetime

    class Config:
        from_attributes = True

# --- 2. Схема для Входящих Транзакций (Kafka) ---

class TransactionData(BaseModel):
    """Схема для валидации входящих транзакций из Kafka."""
    correlation_id: str = Field(..., description="Уникальный ID транзакции (ключевое требование).")
    sender_id: int = Field(..., description="ID отправителя.")
    recipient_id: int = Field(..., description="ID получателя.")
    amount: float = Field(..., gt=0.0, description="Сумма транзакции.")
    currency: str = Field(..., max_length=3)
    timestamp: int = Field(..., description="Временная метка в формате Unix (секунды).")

    metadata: Optional[Dict[str, Any]] = None

# --- 3. Схема для Журнала Алерта (AlertLog Response) ---

class AlertLogResponse(BaseModel):
    """Схема ответа для записи в журнале оповещений."""
    log_id: int
    correlation_id: str
    rule_id_triggered: str
    transaction_details: Dict[str, Any]
    status: str
    timestamp: datetime

    class Config:
        from_attributes = True
