# rule-engine/src/api/alerts_routes.py

import logging
from fastapi import APIRouter, Depends, HTTPException, status, Query
from sqlalchemy.orm import Session
from typing import List, Optional

from ..models.schemas import AlertLogResponse
from ..models.db_models import AlertLog
from ..services.db_service import get_db

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/alerts")

@router.get("/", response_model=List[AlertLogResponse])
def get_alerts(
    correlation_id: Optional[str] = Query(None, description="Фильтр по уникальному ID транзакции"),
    limit: int = Query(100, ge=1, le=1000, description="Максимальное количество записей"),
    db: Session = Depends(get_db)
):
    """Возвращает журнал сработавших оповещений с возможностью фильтрации."""
    query = db.query(AlertLog).order_by(AlertLog.timestamp.desc())

    if correlation_id:
        query = query.filter(AlertLog.correlation_id == correlation_id)
        logger.info(f"Запрос журнала: фильтр по Correlation ID={correlation_id}.")

    alerts = query.limit(limit).all()

    logger.info(f"Запрос журнала: возвращено {len(alerts)} алертов.")
    return alerts

@router.get("/{alert_id}", response_model=AlertLogResponse)
def get_alert_by_id(alert_id: int, db: Session = Depends(get_db)):
    """Возвращает конкретную запись из журнала по ID."""
    alert = db.query(AlertLog).filter(AlertLog.log_id == alert_id).first()

    if not alert:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Запись об алерте не найдена.")

    logger.info(f"Запрос алерта: ID={alert_id}.")
    return alert
