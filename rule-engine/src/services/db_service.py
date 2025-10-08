# rule-engine/src/services/db_service.py

import os
import logging
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from contextlib import contextmanager
from datetime import datetime

from ..models.db_models import Base, Rule, AlertLog

logger = logging.getLogger(__name__)

DB_HOST = os.getenv("DB_HOST", "postgres")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "fraud_db")
DB_USER = os.getenv("DB_USER", "user")
DB_PASSWORD = os.getenv("DB_PASSWORD", "password")

DATABASE_URL = f"postgresql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"

engine = create_engine(DATABASE_URL, echo=False)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)

def init_db():
    """Создает таблицы в базе данных на основе моделей Base."""
    logger.info("Инициализация базы данных: попытка создания таблиц.")
    try:
        with engine.connect():
            pass
        Base.metadata.create_all(bind=engine)
        logger.info("Таблицы базы данных успешно созданы или уже существовали.")
    except Exception as e:
        logger.error(f"Ошибка при инициализации базы данных: {e}", exc_info=True)

        raise

def seed_initial_rules():
    """Добавляет начальные правила (сидирование) для MVP."""
    logger.info("Начало сидирования правил в базу данных.")
    rules_to_add = []

    try:
        with session_scope() as session:

            if not session.query(Rule).filter(Rule.name == "High_USD_Transaction").first():
                rules_to_add.append(Rule(
                    name="High_USD_Transaction",
                    type="THRESHOLD",
                    field="amount",
                    operator="GREATER_THAN",
                    value=5000.00,
                    status="ACTIVE"
                ))

            if not session.query(Rule).filter(Rule.name == "Zero_Amount_Check").first():
                rules_to_add.append(Rule(
                    name="Zero_Amount_Check",
                    type="THRESHOLD",
                    field="amount",
                    operator="EQUALS",
                    value=0.00,
                    status="ACTIVE"
                ))

            if rules_to_add:
                session.add_all(rules_to_add)

                for rule in rules_to_add:
                     logger.info(f"Сидирование: Добавлено правило '{rule.name}' ({rule.field} {rule.operator} {rule.value}).")

            else:
                logger.info("Сидирование: Начальные правила уже существуют, пропуск.")

    except Exception as e:
        logger.error(f"Ошибка при сидировании правил: {e}", exc_info=True)
        raise

@contextmanager
def session_scope():
    """Предоставляет транзакционную область для работы с БД."""
    session = SessionLocal()
    try:
        yield session
        session.commit()
    except Exception as e:
        logger.error(f"Ошибка транзакции БД, откат: {e}", exc_info=True)
        session.rollback()
        raise
    finally:
        session.close()

def get_db():
    """Генератор зависимостей для FastAPI (для маршрутов)."""
    with session_scope() as db:
        yield db
