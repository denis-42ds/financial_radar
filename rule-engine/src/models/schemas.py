# rule-engine/src/models/schemas.py

from datetime import datetime
from typing import Optional, Dict, Any, List
from pydantic import BaseModel, Field, ConfigDict

# --- 1. Схемы для Управления Правилами (Rule CRUD) ---

class RuleBase(BaseModel):
    """
    Базовая схема для гибкого правила (использует JSON-параметры).
    """
    name: str = Field(..., max_length=100, description="Уникальное имя правила.")
    type: str = Field(..., description="Тип правила (например, 'THRESHOLD', 'PATTERN', 'COMPOSITE', 'ML').")
    priority: int = Field(100, ge=1, description="Приоритет (меньше = выше).")
    params: Dict[str, Any] = Field(..., description="JSON-конфигурация для движка (зависит от поля 'type').")
    score: int = Field(0, description="Балл риска, добавляемый при срабатывании правила.")

class RuleCreate(RuleBase):
    """
    Схема для создания нового правила.
    """
    status: str = Field("ACTIVE", description="Статус правила: 'ACTIVE' или 'INACTIVE'.")

class RuleUpdate(BaseModel):
    """
    Схема для обновления существующего правила (все поля опциональны).
    """
    name: Optional[str] = None
    priority: Optional[int] = None
    params: Optional[Dict[str, Any]] = None
    status: Optional[str] = None
    score: Optional[int] = None

class RuleResponse(RuleCreate):
    """
    Схема ответа для правила.
    """
    id: str = Field(..., description="Уникальный ID правила (UUID).")
    created_at: datetime = Field(..., description="Дата и время создания правила.")
    updated_at: datetime = Field(..., description="Дата и время последнего обновления.")
    model_config = ConfigDict(from_attributes=True)

# --- 2. Схема для Входящих Транзакций (Kafka) ---

class TransactionData(BaseModel):
    """
    Схема для валидации входящих транзакций из Kafka.
    """
    correlation_id: str = Field(..., description="Уникальный ID транзакции (ключевое требование).")
    sender_id: int = Field(..., description="ID отправителя.")
    recipient_id: int = Field(..., description="ID получателя.")
    amount: float = Field(..., gt=0.0, description="Сумма транзакции.")
    currency: str = Field(..., max_length=3)
    timestamp: Optional[int] = Field(None, description="Временная метка в формате Unix (секунды).")
    transaction_time: Optional[str] = Field(None, description="Временная метка в ISO формате (для Fast API).")
    metadata: Optional[Dict[str, Any]] = None

    model_config = {
        "json_schema_extra": {
            "example": {
                "correlation_id": "tx_ABC123D",
                "sender_id": 9001,
                "recipient_id": 9002,
                "amount": 4999.50,
                "currency": "RUB",
                "timestamp": 1678886400,
                "metadata": {"channel": "mobile"}
            }
        }
    }

# --- 3. Схема для Журнала Алерта (AlertLog Response) ---

class RuleResult(BaseModel):
    """
    Результат работы одного правила, отправляемый в Kafka.
    """
    rule_id: str = Field(..., description="ID сработавшего правила.")
    rule_name: str = Field(..., description="Имя сработавшего правила.")
    score_impact: int = Field(0, description="Балл риска, добавленный этим правилом.")
    description: str = Field(..., description="Причина срабатывания и детали (например, 'Score 0.8 > Threshold 0.7').")

class AlertLogResponse(BaseModel):
    """
    Агрегированная схема алерта, отправляемая в топик 'fraud_alerts'.
    """
    id: str = Field(..., description="Уникальный ID алерта (UUID).")
    correlation_id: str = Field(..., description="ID транзакции, к которой относится алерт.")
    timestamp: datetime = Field(..., description="Время создания алерта.")
    risk_score: int = Field(0, description="Суммарный балл риска.")
    status: str = Field("NEW", description="Статус алерта (NEW, IN_REVIEW, CLOSED).")
    triggered_rules: List[RuleResult] = Field(..., description="Список сработавших правил и их деталей.")
    transaction_data: Dict[str, Any] = Field(..., description="Полные детали транзакции, вызвавшие алерт.")

    model_config = {
        "json_schema_extra": {
            "example": {
                "id": "alert_XYZ789",
                "correlation_id": "tx_ABC123D",
                "timestamp": "2025-03-15T10:00:00Z",
                "risk_score": 150,
                "status": "NEW",
                "triggered_rules": [
                    {
                        "rule_id": "ml_1",
                        "rule_name": "ML_Score_Threshold",
                        "score_impact": 100,
                        "description": "ML score 0.85 exceeded threshold 0.7."
                    }
                ],
                "transaction_data": {"amount": 4999.50, "sender_id": 9001, "currency": "RUB"}
            }
        }
    }

# --- 4. Схемы для Выгрузки Отчетов (Reporting API) ---

class TransactionResultResponse(BaseModel):
    """
    Схема для результата транзакции, возвращаемого API отчета.
    Отражает поля, выбираемые ReportingService из transaction_results.
    """
    correlation_id: str
    final_status: str
    tx_timestamp: datetime
    processed_at: Optional[datetime] = Field(None, description="Время завершения обработки транзакции.")
    is_reviewed: Optional[bool] = Field(False, description="Флаг, указывающий на ручную проверку.")
    model_config = ConfigDict(from_attributes=True)

class AlertLogReportResponse(BaseModel):
    """
    Схема для лога алерта, возвращаемого API отчета (зеркало DB-таблицы alert_log).
    Примечание: Поля 'alert_details' и 'transaction_details' являются объектами
    JSON в базе данных и будут сериализованы в строки при выгрузке в CSV.
    Поля log_id и timestamp соответствуют именам, возвращаемым SQL-запросом.
    """
    log_id: str = Field(..., description="Уникальный ID лога алерта (UUID).")
    correlation_id: str
    rule_id_triggered: str
    rule_name: str
    reason: Optional[str]
    triggered_value: Optional[str]
    alert_details: Optional[Dict[str, Any]]
    transaction_details: Dict[str, Any]
    status: str
    timestamp: datetime = Field(..., description="Время срабатывания правила.")
    model_config = ConfigDict(from_attributes=True)

