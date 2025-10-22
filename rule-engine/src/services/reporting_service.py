# rule-engine/src/services/reporting_sevice.py

import logging
from sqlalchemy import text
from datetime import datetime, date
from typing import Dict, Any, List, Optional
from ..services.db_service import session_scope

logger = logging.getLogger(__name__)

class ReportingService:
    """
    Сервис для формирования отчетов, извлечения и фильтрации данных
    из таблиц alert_log и transaction_results.
    """

    def _build_where_clause(self, filters: Dict[str, Any], date_field: str) -> str:
        """
        Строит строку WHERE для SQL-запроса на основе переданных фильтров.
        
        КЛЮЧЕВОЕ ИЗМЕНЕНИЕ: Игнорирует фильтрацию, если status или rule_name 
        имеют значение 'ALL' (регистронезависимо).
        """
        clauses = []
        start_date: Optional[date] = filters.get('start_date')
        end_date: Optional[date] = filters.get('end_date')
        status: Optional[str] = filters.get('status')
        rule_name: Optional[str] = filters.get('rule_name')

        if start_date:
            dt = datetime.combine(start_date, datetime.min.time())
            clauses.append(f"{date_field} >= '{dt.isoformat()}'")

        if end_date:
            dt = datetime.combine(end_date, datetime.min.time())
            clauses.append(f"{date_field} < '{dt.isoformat()}'")
        
        if status and status.upper() != 'ALL':
            clauses.append(f"status = '{status}'")

        if rule_name and rule_name.upper() != 'ALL':
            clauses.append(f"rule_name = '{rule_name}'")

        if clauses:
            return "WHERE " + " AND ".join(clauses)
        return ""

    def get_alert_logs(self, filters: Dict[str, Any]) -> List[Dict[str, Any]]:
        """
        Выгружает записи из alert_log с фильтрацией по датам, статусу и имени правила.
        """
        date_field = "timestamp"
        where_clause = self._build_where_clause(filters, date_field)

        query = f"""
            SELECT
                log_id, correlation_id, rule_id_triggered, rule_name, reason,
                triggered_value, alert_details, transaction_details, status, timestamp
            FROM alert_log
            {where_clause}
            ORDER BY timestamp DESC
        """
        try:
            with session_scope() as session:
                result = session.execute(text(query))
                columns = result.keys()
                data = [dict(zip(columns, row)) for row in result.fetchall()]
                for row in data:
                    if 'log_id' in row and not isinstance(row['log_id'], str):
                        row['log_id'] = str(row['log_id'])
                logger.info(f"Успешно выгружено {len(data)} записей alert_log.")
                return data
        except Exception as e:
            logger.error(f"Ошибка выгрузки alert_log: {e}", exc_info=True)
            return []

    def get_transaction_results(self, filters: Dict[str, Any]) -> List[Dict[str, Any]]:
        """
        Выгружает записи из transaction_results с фильтрацией по датам и статусу.
        """
        date_field = "tx_timestamp"
        where_clause = self._build_where_clause(filters, date_field)

        query = f"""
            SELECT
                correlation_id, final_status, tx_timestamp, processed_at, is_reviewed
            FROM transaction_results
            {where_clause}
            ORDER BY tx_timestamp DESC
        """

        try:
            with session_scope() as session:
                result = session.execute(text(query))
                columns = result.keys()
                data = [dict(zip(columns, row)) for row in result.fetchall()]
                logger.info(f"Успешно выгружено {len(data)} записей transaction_results.")
                return data
        except Exception as e:
            logger.error(f"Ошибка выгрузки transaction_results: {e}", exc_info=True)
            return []

