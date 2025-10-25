# rule-engine/src/services/db_service.py

import os
import logging
import time
from datetime import datetime
from sqlalchemy import create_engine
from contextlib import contextmanager
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import sessionmaker, Session
from typing import Dict, Any, List, Optional, Union
from ..models.db_models import Base, FlexibleRule, AlertLog, TransactionResult 
from ..config import DATABASE_URL

logger = logging.getLogger(__name__)

# Инициализация SQLAlchemy
engine = create_engine(DATABASE_URL, echo=False)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)

def _to_datetime(timestamp: Optional[Union[float, int, str]]) -> Optional[datetime]:
    """
    Преобразует метку времени в объект datetime. 
    Поддерживает: UNIX timestamp (float/int) и строку формата 'YYYY-MM-DD HH:MM:SS'.
    """
    if timestamp is None:
        return None

    STRING_FORMAT = "%Y-%m-%d %H:%M:%S"
    
    if isinstance(timestamp, str):
        try:
            return datetime.strptime(timestamp, STRING_FORMAT)
        except ValueError:
            logger.warning(f"Не удалось распарсить строку времени '{timestamp}' по формату '{STRING_FORMAT}'.")
            return None
    
    elif isinstance(timestamp, (int, float)):
        try:
            return datetime.fromtimestamp(timestamp)
        except ValueError:
            logger.warning(f"Некорректный UNIX timestamp: {timestamp}")
            return None

    else:
        logger.warning(f"Неподдерживаемый тип метки времени: {type(timestamp)} с значением {timestamp}")
        return None

def init_db():
    """Создает таблицы в базе данных на основе моделей Base."""
    logger.info("Инициализация базы данных: попытка создания таблиц.")
    max_retries = 5
    for i in range(max_retries):
        try:
            with engine.connect():
                pass
            Base.metadata.create_all(bind=engine)
            logger.info("Таблицы базы данных успешно созданы или уже существовали.")
            return
        except Exception as e:
            logger.warning(f"Ошибка при инициализации базы данных (попытка {i+1}/{max_retries}). Ожидание 3с...: {e}")
            time.sleep(3)
    
    logger.error("Критическая ошибка: Не удалось инициализировать базу данных после всех попыток.")
    raise

def seed_initial_rules():
    """Добавляет начальные правила (сидирование), используя гибкую модель."""
    logger.info("Начало сидирования правил в базу данных.")
    rules_to_add = []

    try:
        with session_scope() as session:
            RuleModel = FlexibleRule

            if not session.query(RuleModel).filter(RuleModel.name == "High_Amount_Threshold").first():
                params_dict_1 = {
                    "field": "amount",
                    "operator": "GREATER_THAN",
                    "value": 5000.00,
                    "score": 50
                }
                rules_to_add.append(RuleModel(
                    name="High_Amount_Threshold",
                    type="THRESHOLD",
                    priority=10,
                    status="ACTIVE",
                    score=params_dict_1["score"],
                    params=params_dict_1
                ))

            if not session.query(RuleModel).filter(RuleModel.name == "Multiple_Small_Transfers").first():
                params_dict_2 = {
                    "window_minutes": 1,
                    "min_count": 5,
                    "max_amount": 100.00,
                    "group_fields": ["sender_id", "recipient_id"],
                    "score": 30
                }
                rules_to_add.append(RuleModel(
                    name="Multiple_Small_Transfers",
                    type="PATTERN",
                    priority=50,
                    status="ACTIVE",
                    score=params_dict_2["score"],
                    params=params_dict_2
                ))
            
            if not session.query(RuleModel).filter(RuleModel.name == "ML_Score_Threshold").first():
                params_dict_3 = {
                    "score_field": "device_risk_score",
                    "threshold": 0.95,
                    "score": 70
                }
                rules_to_add.append(RuleModel(
                    name="ML_Score_Threshold",
                    type="ML_MODEL",
                    priority=30,
                    status="ACTIVE",
                    score=params_dict_3["score"],
                    params=params_dict_3
                 ))
            
            if not session.query(RuleModel).filter(RuleModel.name == "Combined_Risk").first():
                params_dict_4 = { 
                    "sub_rule_names": ["ML_Score_Threshold", "Multiple_Small_Transfers"],
                    "operator": "OR",
                    "score": 85
                }
                rules_to_add.append(RuleModel(
                    name="Combined_Risk",
                    type="COMPOSITE",
                    priority=100,
                    status="ACTIVE",
                    score=params_dict_4["score"],
                    params=params_dict_4
                ))

            if rules_to_add:
                session.add_all(rules_to_add)

                for rule in rules_to_add:
                    logger.info(f"Сидирование: Добавлено правило '{rule.name}' ({rule.type}, Приоритет: {rule.priority}).")

            else:
                logger.info("Сидирование: Начальные правила уже существуют, пропуск.")

    except Exception as e:
        logger.error(f"Ошибка при сидировании правил: {e}", exc_info=True)
        raise

@contextmanager
def session_scope():
    """Предоставляет транзакционную область для работы с БД."""
    if SessionLocal is None:
        logger.critical("База данных не инициализирована. Невозможно создать сессию.")
        raise Exception("База данных не инициализирована.")
    session: Session = SessionLocal()
    try:
        yield session
        session.commit()
    except IntegrityError as e:
        logger.error(f"Ошибка транзакции БД, откат: {e}", exc_info=True)
        session.rollback()
        raise
    except Exception as e:
        logger.error(f"Общая ошибка транзакции БД, откат: {e}", exc_info=True)
        session.rollback()
        raise
    finally:
        session.close()

def save_transaction_result(
    transaction_data: Dict[str, Any], 
    final_status: str, 
    score: int, 
    alert_logs: List[Dict[str, Any]]
):
    """
    Сохраняет окончательный результат обработки транзакции (TransactionResult) 
    и сработавшие алерты (AlertLog).
    """
    
    correlation_id = transaction_data.get('correlation_id', 'N/A')
    
    tx_timestamp_unix = transaction_data.get('timestamp')
    tx_timestamp_dt = _to_datetime(tx_timestamp_unix)

    if tx_timestamp_dt is None:
        logger.error(f"Отсутствует или некорректная метка времени в TX: {correlation_id}. Используем текущее время.")
        tx_timestamp_dt = datetime.now()


    try:
        with session_scope() as session:
            result = TransactionResult(
                correlation_id=correlation_id,
                final_status=final_status,
                final_score=score,
                tx_timestamp=tx_timestamp_dt,
                processed_at=datetime.now(),
                is_reviewed=False
            )
            session.add(result)

            for alert in alert_logs:
                alert_obj = AlertLog( 
                    correlation_id=correlation_id,
                    rule_id=alert.get('rule_id'),
                    rule_name=alert.get('rule_name'),
                    reason=alert.get('reason'),
                    details=alert.get('details', {})
                )
                session.add(alert_obj)

    except Exception as e:
        logger.error(f"Критическая ошибка сохранения результата для TX {correlation_id}: {e}", exc_info=True)
        raise

def get_db():
    """Генератор зависимостей для FastAPI (для маршрутов)."""
    with session_scope() as db:
        yield db

