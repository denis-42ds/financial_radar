# rule-engine/src/api/ingest_api.py

import logging
from typing import Dict, Any
from fastapi import APIRouter, HTTPException, Depends

from ..producers.kafka_producer import KafkaProducer, get_producer
from ..config import KAFKA_RAW_TRANSACTIONS_TOPIC
from ..models.schemas import TransactionData

logger = logging.getLogger(__name__)

router = APIRouter()

@router.post(
    "/transactions",
    status_code=202,
    response_model=Dict[str, str],
    summary="Принять и отправить новую транзакцию в Kafka"
)
async def ingest_transaction(
    transaction_data: TransactionData,
    producer: KafkaProducer = Depends(get_producer)
) -> Dict[str, str]:
    """
    Принимает транзакцию от внешнего источника, валидирует ее
    и асинхронно отправляет в топик 'raw_transactions' для обработки Rule Engine.
    """
    try:
        tx_dict = transaction_data.model_dump(mode='json')
        key = tx_dict["correlation_id"].encode('utf-8')

        producer.send_message(
            topic=KAFKA_RAW_TRANSACTIONS_TOPIC,
            value=tx_dict,
            key=key
        )

        logger.info(f"Транзакция TX ID {tx_dict['correlation_id']} успешно принята и отправлена в Kafka.")

        return {
            "correlation_id": tx_dict["correlation_id"],
            "status": "Accepted",
            "message": "Transaction submitted to Kafka for processing."
        }

    except Exception as e:
        logger.error(f"Ошибка при отправке транзакции в Kafka: {e}", exc_info=True)
        raise HTTPException(
            status_code=500,
            detail="Внутренняя ошибка сервера при отправке сообщения в Kafka."
        )
