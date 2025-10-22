# rule-engine/src/api/ingest_api.py

import logging
from datetime import datetime
from typing import Optional, Dict, Any
from fastapi import APIRouter, HTTPException, status
from ..models.schemas import TransactionData
from ..producers.transaction_producer import TransactionProducer

logger = logging.getLogger(__name__)
transaction_producer = TransactionProducer()

ingest_router = APIRouter(
    prefix="/ingest",
    responses={404: {"description": "Not found"}},
)

@ingest_router.post("/", status_code=status.HTTP_202_ACCEPTED)
async def ingest_transaction(transaction: TransactionData):
    """
    Принимает транзакцию и отправляет ее в топик Kafka (raw_transactions) для последующей обработки.
    
    Использует схему TransactionData из src/models/schemas.py.
    """
    
    transaction_data = transaction.model_dump(by_alias=True)
    
    if transaction_data.get('timestamp') is None:
        transaction_data['timestamp'] = int(datetime.utcnow().timestamp())
    
    logger.info(f"Получен входящий запрос на прием транзакции: {transaction_data['correlation_id']}")

    success = transaction_producer.send_transaction(transaction_data)

    if success:
        return {
            "status": "Accepted",
            "message": "Transaction submitted to Kafka topic 'raw_transactions' for asynchronous processing.",
            "correlation_id": transaction_data['correlation_id']
        }
    else:
        logger.error(f"Не удалось отправить транзакцию {transaction_data['correlation_id']} в Kafka. Проверьте соединение.")
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Kafka service is unavailable or transaction failed to send."
        )

@ingest_router.on_event("shutdown")
def shutdown_event():
    transaction_producer.close()
    logger.info("Закрытие Transaction Producer при выключении API.")

