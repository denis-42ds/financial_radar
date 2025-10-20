from datetime import datetime
from pydantic import BaseModel, Field
from typing import Optional, Dict, Any, List

# --- 1. Схемы для Управления Правилами (Rule CRUD) ---

class RuleBase(BaseModel):
    """Базовая схема для гибкого правила (использует JSON-параметры)."""
    name: str = Field(..., max_length=100, description="Уникальное имя правила.")
    type: str = Field(..., description="Тип правила (THRESHOLD, PATTERN, COMPOSITE).")
    priority: int = Field(100, ge=1, description="Приоритет (меньше = выше).")
    params: Dict[str, Any] = Field(..., description="JSON-конфигурация для движка.")
    score: int = Field(0, description="Балл риска, добавляемый при срабатывании правила.")

class RuleCreate(RuleBase):
    """Схема для создания нового правила."""
    status: str = Field("ACTIVE", description="Статус правила: ACTIVE, INACTIVE.")

class RuleUpdate(BaseModel):
    """Схема для обновления существующего правила (все поля опциональны)."""
    name: Optional[str] = None
    priority: Optional[int] = None
    params: Optional[Dict[str, Any]] = None
    status: Optional[str] = None
    score: Optional[int] = None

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
    timestamp: Optional[int] = Field(None, description="Временная метка в формате Unix (секунды).")
    transaction_time: Optional[str] = Field(None, description="Временная метка в ISO формате (для Fast API).") 
    metadata: Optional[Dict[str, Any]] = None

# --- 3. Схема для Журнала Алерта (AlertLog Response) ---

class RuleResult(BaseModel):
    """Результат работы одного правила, отправляемый в Kafka."""
    rule_id: str
    rule_name: str
    score_impact: int = Field(0, description="Балл риска, добавленный этим правилом.")
    description: str = Field(..., description="Причина срабатывания.")

class AlertLogResponse(BaseModel):
    """Агрегированная схема алерта, отправляемая в топик 'fraud_alerts'."""
    id: str = Field(..., description="Уникальный ID алерта.")
    correlation_id: str = Field(..., description="ID транзакции.")
    timestamp: datetime = Field(..., description="Время создания алерта.")
    risk_score: int = Field(0, description="Суммарный балл риска.")
    status: str = Field("NEW", description="Статус алерта (NEW, IN_REVIEW, CLOSED).")
    triggered_rules: List[RuleResult] = Field(..., description="Список сработавших правил.")
    transaction_data: Dict[str, Any] = Field(..., description="Полные детали транзакции.")
    
    class Config:
        pass 

