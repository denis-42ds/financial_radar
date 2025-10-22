# rule-engine/src/api/reporting_routes.py

import csv
import json
import logging
from io import StringIO
from datetime import date, timedelta
from pydantic import BaseModel, Field
from typing import List, Dict, Any, Optional, Union, Type
from fastapi import APIRouter, Depends, Query, HTTPException, status, Response
from ..models.schemas import TransactionResultResponse, AlertLogReportResponse
from ..services.reporting_service import ReportingService

logger = logging.getLogger(__name__)

def get_reporting_service() -> ReportingService:
    """Dependency Injector для ReportingService."""
    return ReportingService()

router = APIRouter(
    prefix="/reports",
    responses={404: {"description": "Not found"}},
)

def generate_csv_response(
    data: List[Dict[str, Any]], 
    model: Type[BaseModel],
    filename: str
) -> Response:
    """
    Конвертирует список словарей в CSV и возвращает FastAPI Response.
    Использует поля Pydantic-модели для гарантированного порядка колонок.
    Вложенные словари и списки сериализуются в JSON-строки.
    """
    if not data:
        output = StringIO()
        header = list(model.model_fields.keys())
        writer = csv.DictWriter(output, fieldnames=header, quoting=csv.QUOTE_ALL)
        writer.writeheader()
        return Response(
            content=output.getvalue(), 
            media_type="text/csv", 
            headers={"Content-Disposition": f"attachment; filename={filename}_{date.today().isoformat()}.csv"}
        )

    output = StringIO()
    
    header = list(model.model_fields.keys()) 
    writer = csv.DictWriter(output, fieldnames=header, quoting=csv.QUOTE_ALL)

    writer.writeheader()
    for row in data:
        sanitized_row = {}
        for k in header:
            v = row.get(k)

            if isinstance(v, (dict, list)):
                sanitized_row[k] = json.dumps(v, ensure_ascii=False)
            else:
                sanitized_row[k] = v

        writer.writerow(sanitized_row)

    return Response(
        content=output.getvalue(),
        media_type="text/csv",
        headers={
            "Content-Disposition": f"attachment; filename={filename}_{date.today().isoformat()}.csv"
        }
    )

class AlertLogFilter(BaseModel):
    """
    Схема фильтрации для запросов alert_log. 
    status и rule_name возвращены к типу str для корректной работы Swagger.
    """
    start_date: Optional[date] = Query(None, description="Начальная дата (YYYY-MM-DD). По умолчанию: сегодня.")
    end_date: Optional[date] = Query(None, description="Конечная дата (YYYY-MM-DD). По умолчанию: сегодня.")
    status: str = Query('ALL', description="Статус алерта (e.g., OPEN, CLOSED). Используйте 'ALL' для всех статусов.")
    rule_name: str = Query('ALL', description="Имя сработавшего правила. Используйте 'ALL' для всех правил.")

class TransactionResultFilter(BaseModel):
    """
    Схема фильтрации для запросов transaction_results.
    status возвращен к типу str для корректной работы Swagger.
    """
    start_date: Optional[date] = Query(None, description="Начальная дата (YYYY-MM-DD). По умолчанию: сегодня.")
    end_date: Optional[date] = Query(None, description="Конечная дата (YYYY-MM-DD). По умолчанию: сегодня.")
    status: str = Query('ALL', description="Финальный статус транзакции (e.g., ACCEPTED, REJECTED). Используйте 'ALL' для всех статусов.")

@router.get(
    "/alerts", 
    response_model=List[AlertLogReportResponse],
    responses={
        200: {
            "content": {
                "application/json": {"schema": {"type": "array", "items": {"$ref": "#/components/schemas/AlertLogReportResponse"}}},
                "text/csv": {"schema": {"type": "string", "format": "binary"}}
            }
        }
    }
)
def get_alerts_report(
    filters: AlertLogFilter = Depends(),
    format: str = Query("json", description="Формат выгрузки: 'json' или 'csv'."),
    reporting_service: ReportingService = Depends(get_reporting_service)
) -> Union[List[Dict[str, Any]], Response]:
    """
    Выгружает логи алертов с фильтрацией. 
    Поддерживает форматы JSON и CSV (при format=csv).
    """
    try:
        filter_dict = filters.model_dump(by_alias=False) 
        
        current_date = date.today()
        if filter_dict.get('start_date') is None:
            filter_dict['start_date'] = current_date
        
        if filter_dict.get('end_date') is None:
            filter_dict['end_date'] = current_date

        filter_dict['end_date'] = filter_dict['end_date'] + timedelta(days=1)
        data = reporting_service.get_alert_logs(filter_dict) 
        
        if format.lower() == "csv":
            return generate_csv_response(data, AlertLogReportResponse, "alert_logs_report")

        return data

    except Exception as e:
        logger.error(f"Ошибка в роуте /alerts: {e}", exc_info=True)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Ошибка при получении отчета по алертам."
        )

@router.get(
    "/transactions", 
    response_model=List[TransactionResultResponse],
    responses={
        200: {
            "content": {
                "application/json": {"schema": {"type": "array", "items": {"$ref": "#/components/schemas/TransactionResultResponse"}}},
                "text/csv": {"schema": {"type": "string", "format": "binary"}}
            }
        }
    }
)
def get_transactions_report(
    filters: TransactionResultFilter = Depends(),
    format: str = Query("json", description="Формат выгрузки: 'json' или 'csv'."),
    reporting_service: ReportingService = Depends(get_reporting_service)
) -> Union[List[Dict[str, Any]], Response]:
    """
    Выгружает результаты обработки транзакций с фильтрацией. 
    Поддерживает форматы JSON и CSV (при format=csv).
    """
    try:
        filter_dict = filters.model_dump(by_alias=False) 
        
        current_date = date.today()
        if filter_dict.get('start_date') is None:
            filter_dict['start_date'] = current_date
        
        if filter_dict.get('end_date') is None:
            filter_dict['end_date'] = current_date

        filter_dict['end_date'] = filter_dict['end_date'] + timedelta(days=1)
        data = reporting_service.get_transaction_results(filter_dict)

        if format.lower() == "csv":
            return generate_csv_response(data, TransactionResultResponse, "transaction_results_report")

        return data 

    except Exception as e:
        logger.error(f"Ошибка в роуте /transactions: {e}", exc_info=True)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Ошибка при получении отчета по транзакциям."
        )

