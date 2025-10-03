# rule-engine/src/models/schemas.py

from pydantic import BaseModel, Field
from datetime import datetime
from typing import Optional, Dict, Any

# --- 1. Схемы для Управления Правилами (Rule CRUD) ---

class RuleBase(BaseModel):
    """Базовая схема для правила."""
    name: str = Field(..., max_length=100, description="Уникальное имя правила.")
    type: str = Field(..., description="Тип правила (MVP: THRESHOLD).")
    field: str = Field(..., description="Поле транзакции для проверки (e.g., 'amount', 'sender_id').")
    operator: str = Field(..., description="Оператор сравнения (e.g., 'GREATER_THAN', 'EQUALS').")
    value: float = Field(..., description="Пороговое значение.")

class RuleCreate(RuleBase):
    """Схема для создания нового правила (включает статус по умолчанию)."""
    status: str = Field("ACTIVE", description="Статус правила: ACTIVE, INACTIVE.")

class RuleUpdate(BaseModel):
    """Схема для обновления существующего правила (все поля опциональны)."""
    name: Optional[str] = None
    field: Optional[str] = None
    operator: Optional[str] = None
    value: Optional[float] = None
    status: Optional[str] = None

class RuleResponse(RuleCreate):
    """Схема ответа для правила (включает ID и временные метки)."""
    rule_id: int
    created_at: datetime
    updated_at: datetime

    # Конфигурация Pydantic для работы с ORM-объектами SQLAlchemy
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
    rule_id_triggered: int
    transaction_details: Dict[str, Any]
    status: str
    timestamp: datetime

    class Config:
        from_attributes = True
