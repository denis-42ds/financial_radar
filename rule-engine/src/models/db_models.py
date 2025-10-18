# rule-engine/src/models/db_models.py

import uuid
from sqlalchemy import Column, Integer, String, Float, DateTime, JSON, Boolean, text
from sqlalchemy.orm import declarative_base, Mapped, mapped_column
from sqlalchemy.dialects.postgresql import JSONB
from datetime import datetime
from typing import Dict, Any

Base = declarative_base()

class FlexibleRule(Base):
    """
    Гибкая модель для хранения правил. 
    Использует JSON-поле 'params' для конфигурации всех типов (Threshold, Pattern, Composite).
    """
    __tablename__ = 'rules'
    id: Mapped[str] = mapped_column(String, primary_key=True, default=lambda: str(uuid.uuid4()))
    name: Mapped[str] = mapped_column(String, nullable=False, unique=True)
    type: Mapped[str] = mapped_column(String, nullable=False, default='THRESHOLD')
    priority: Mapped[int] = mapped_column(Integer, default=100, nullable=False)
    params: Mapped[Dict[str, Any]] = mapped_column(JSONB, nullable=False)
    status: Mapped[str] = mapped_column(String, nullable=False, default='ACTIVE') # 'ACTIVE', 'INACTIVE'
    created_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow, server_default=text("now()"))
    updated_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

    def to_dict(self):
        return {
            "id": self.id,
            "name": self.name,
            "type": self.type,
            "priority": self.priority,
            "params": self.params,
            "status": self.status,
            "updated_at": self.updated_at.isoformat() if self.updated_at else None
        }

class TransactionResult(Base):
    """
    Модель для хранения финального вердикта по транзакции (для админ-панели).
    """
    __tablename__ = 'transaction_results'
    correlation_id: Mapped[str] = mapped_column(String, primary_key=True, index=True)
    final_status: Mapped[str] = mapped_column(String, nullable=False, default='PROCESSED')
    tx_timestamp: Mapped[datetime] = mapped_column(DateTime, nullable=False)
    processed_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow, server_default=text("now()"))
    is_reviewed: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)

class AlertLog(Base):
    """Модель для хранения журнала всех сработавших оповещений."""
    __tablename__ = 'alert_log'
    log_id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    correlation_id: Mapped[str] = mapped_column(String, nullable=False, index=True)
    rule_id_triggered: Mapped[str] = mapped_column(String, nullable=False)
    rule_name: Mapped[str] = mapped_column(String, nullable=True)
    reason: Mapped[str] = mapped_column(String, nullable=True)
    triggered_value: Mapped[str] = mapped_column(String, nullable=True)
    alert_details: Mapped[Dict[str, Any]] = mapped_column(JSONB, nullable=True)
    transaction_details: Mapped[Dict[str, Any]] = mapped_column(JSONB, nullable=False)
    status: Mapped[str] = mapped_column(String, nullable=False, default='PENDING')
    timestamp: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow, server_default=text("now()"))

    def to_dict(self):
        """Преобразует объект SQLAlchemy в словарь для Pydantic."""
        return {
            column.key: getattr(self, column.key)
            for column in self.__table__.columns
            }
