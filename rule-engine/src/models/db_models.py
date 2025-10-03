# rule-engine/src/models/db_models.py

from sqlalchemy import Column, Integer, String, Float, DateTime, JSON, Boolean, text
from sqlalchemy.orm import declarative_base
from datetime import datetime

Base = declarative_base()

class Rule(Base):
    """Модель для хранения правил обнаружения мошенничества (Threshold Rules)."""
    __tablename__ = 'rules'

    rule_id = Column(Integer, primary_key=True, autoincrement=True)
    name = Column(String, nullable=False, unique=True)

    type = Column(String, nullable=False, default='THRESHOLD')

    field = Column(String, nullable=False)        # Поле в транзакции (e.g., 'amount')
    operator = Column(String, nullable=False)     # Оператор (e.g., 'GREATER_THAN', 'LESS_THAN')
    value = Column(Float, nullable=False)         # Пороговое значение (e.g., 1000.00)

    status = Column(String, nullable=False, default='ACTIVE') # 'ACTIVE', 'INACTIVE'

    created_at = Column(DateTime, default=datetime.utcnow, server_default=text("now()"))
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

    def to_dict(self):
        """Преобразование объекта Rule в словарь для кэширования в Redis."""
        return {
            "rule_id": self.rule_id,
            "name": self.name,
            "type": self.type,
            "field": self.field,
            "operator": self.operator,
            "value": self.value,
            "status": self.status
        }

class AlertLog(Base):
    """Модель для хранения журнала всех сработавших оповещений."""
    __tablename__ = 'alert_log'

    log_id = Column(Integer, primary_key=True, autoincrement=True)

    correlation_id = Column(String, nullable=False, index=True)

    rule_id_triggered = Column(Integer, nullable=False)

    transaction_details = Column(JSON, nullable=False)

    status = Column(String, nullable=False, default='PENDING') # PENDING, FALSE_POSITIVE, CONFIRMED_FRAUD

    timestamp = Column(DateTime, default=datetime.utcnow, server_default=text("now()"))
