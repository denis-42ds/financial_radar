# rule-engine/src/models/db_models.py

import uuid
from sqlalchemy import Column, Integer, String, Float, DateTime, JSON, Boolean, text
from sqlalchemy.orm import declarative_base
from datetime import datetime

Base = declarative_base()

class FlexibleRule(Base):
    """
    Гибкая модель для хранения правил. 
    Использует JSON-поле 'params' для конфигурации всех типов (Threshold, Pattern, Composite).
    """
    __tablename__ = 'rules'

    # строковый ID (UUID) для единообразия в распределенной системе
    id = Column(String, primary_key=True, default=lambda: str(uuid.uuid4()))
    
    name = Column(String, nullable=False, unique=True)
    type = Column(String, nullable=False, default='THRESHOLD')
    priority = Column(Integer, default=100, nullable=False)

    params = Column(JSON, nullable=False)

    status = Column(String, nullable=False, default='ACTIVE') # 'ACTIVE', 'INACTIVE'

    created_at = Column(DateTime, default=datetime.utcnow, server_default=text("now()"))
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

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

    # ID транзакции из входящих данных
    correlation_id = Column(String, primary_key=True, index=True) 
    
    # Итоговый вердикт движка: PROCESSED, ALERT, REVIEWED
    final_status = Column(String, nullable=False, default='PROCESSED') 
    
    # Оригинальная временная метка транзакции
    tx_timestamp = Column(DateTime, nullable=False) 
    
    # Время обработки
    processed_at = Column(DateTime, default=datetime.utcnow, server_default=text("now()"))
    
    # Флаг для админ-панели
    is_reviewed = Column(Boolean, default=False, nullable=False)

class AlertLog(Base):
    """Модель для хранения журнала всех сработавших оповещений (Остается без изменений)."""
    __tablename__ = 'alert_log'
    log_id = Column(Integer, primary_key=True, autoincrement=True)
    correlation_id = Column(String, nullable=False, index=True)
    rule_id_triggered = Column(String, nullable=False)
    transaction_details = Column(JSON, nullable=False)
    status = Column(String, nullable=False, default='PENDING')
    timestamp = Column(DateTime, default=datetime.utcnow, server_default=text("now()"))
