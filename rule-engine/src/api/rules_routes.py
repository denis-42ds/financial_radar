# rule-engine/src/api/rules_routes.py

import logging
from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy.orm import Session
from typing import List

from ..models.schemas import RuleCreate, RuleUpdate, RuleResponse
from ..models.db_models import FlexibleRule
from ..services.db_service import get_db, session_scope
from ..services.cache_service import rule_cache_service

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/rules")

# --- 1. Создание нового правила ---
@router.post("/", response_model=RuleResponse, status_code=status.HTTP_201_CREATED)
def create_rule(
    rule_data: RuleCreate,
    db: Session = Depends(get_db)
):
    """Создает новое правило обнаружения мошенничества."""
    logger.info(f"Получен запрос на создание правила: {rule_data.name}")

    if db.query(FlexibleRule).filter(FlexibleRule.name == rule_data.name).first():
        logger.warning(f"Правило с именем '{rule_data.name}' уже существует.")
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Правило с таким именем уже существует."
        )

    try:
        new_rule = FlexibleRule(**rule_data.model_dump())
        db.add(new_rule)
        db.flush()
        db.refresh(new_rule)
        rule_cache_service.load_active_rules_from_db() 
        
        logger.info(f"Правило '{new_rule.name}' (ID: {new_rule.rule_id}) успешно создано и кэш обновлен.")
        return new_rule
    except Exception as e:
        logger.error(f"Ошибка при создании правила: {e}", exc_info=True)
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="Ошибка сервера при создании правила.")

# --- 2. Получение списка всех правил ---
@router.get("/", response_model=List[RuleResponse])
def read_rules(db: Session = Depends(get_db)):
    """Возвращает список всех правил."""
    rules = db.query(FlexibleRule).all()
    logger.info(f"Запрос списка правил: возвращено {len(rules)} правил.")
    return rules

# --- 3. Обновление правила по ID ---
@router.put("/{rule_id}", response_model=RuleResponse)
def update_rule(
    rule_id: int,
    rule_data: RuleUpdate,
    db: Session = Depends(get_db)
):
    """Обновляет существующее правило по ID."""
    logger.info(f"Получен запрос на обновление правила ID: {rule_id}")
    rule = db.query(FlexibleRule).filter(FlexibleRule.rule_id == rule_id).first()

    if not rule:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Правило не найдено.")

    update_data = rule_data.model_dump(exclude_unset=True)

    if not update_data:
        logger.warning(f"Обновление правила ID: {rule_id}. Нет данных для изменения.")
        return rule

    for key, value in update_data.items():
        setattr(rule, key, value)

    db.flush()
    db.refresh(rule)
    rule_cache_service.load_active_rules_from_db()
    
    logger.info(f"Правило ID: {rule_id} успешно обновлено и кэш обновлен.")
    return rule

# --- 4. Удаление правила по ID ---
@router.delete("/{rule_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_rule(rule_id: int, db: Session = Depends(get_db)):
    """Удаляет правило по ID."""
    logger.warning(f"Получен запрос на удаление правила ID: {rule_id}")

    rule = db.query(FlexibleRule).filter(FlexibleRule.rule_id == rule_id).first()

    if not rule:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Правило не найдено.")

    db.delete(rule)
    rule_cache_service.load_active_rules_from_db() 
    
    logger.info(f"Правило ID: {rule_id} успешно удалено и кэш обновлен.")
    return {"message": "Правило успешно удалено"}

