# rule-engine/src/producers/transaction_producer.py

import json
import logging
from typing import Dict, Any, Optional
from kafka import KafkaProducer, errors
from ..config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_RAW_TRANSACTIONS_TOPIC

logger = logging.getLogger(__name__)

def json_serializer(data: Dict[str, Any]) -> bytes:
    """Сериализатор для преобразования словаря в байты JSON, безопасный для datetime."""
    return json.dumps(data, default=str).encode('utf-8')

class TransactionProducer:
    """
    Класс для публикации входящих транзакций в топик Kafka 'raw_transactions'.
    Используется API-эндпоинтом ingest_api.
    """
    def __init__(self):
        try:
            bootstrap_servers = KAFKA_BOOTSTRAP_SERVERS.split(',') if isinstance(KAFKA_BOOTSTRAP_SERVERS, str) else KAFKA_BOOTSTRAP_SERVERS

            self.producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                value_serializer=json_serializer,
                acks='all',
                retries=3,
                linger_ms=10
            )
            logger.info(f"TransactionProducer инициализирован. Топик: '{KAFKA_RAW_TRANSACTIONS_TOPIC}'") 
        except Exception as e:
            logger.critical(f"Критическая ошибка при инициализации TransactionProducer: {e}", exc_info=True)
            self.producer = None

    def send_transaction(self, transaction: Dict[str, Any]) -> bool:
        """Отправляет одну транзакцию в топик 'raw_transactions'."""
        if not self.producer:
            logger.error("Невозможно отправить транзакцию: Producer не инициализирован.")
            return False

        key = transaction.get('correlation_id', 'unknown').encode('utf-8')

        try:
            future = self.producer.send(
                topic=KAFKA_RAW_TRANSACTIONS_TOPIC,
                value=transaction,
                key=key
            )

            logger.debug(f"Транзакция (ключ: {key.decode()}) успешно отправлена в топик '{KAFKA_RAW_TRANSACTIONS_TOPIC}'.")
            return True

        except errors.KafkaError as e:
             logger.error(f"Ошибка Kafka при отправке транзакции (ключ: {key.decode()}): {e}", exc_info=True)
             return False
        except Exception as e:
            logger.error(f"Неизвестная ошибка при отправке транзакции (ключ: {key.decode()}): {e}", exc_info=True)
            return False

    def close(self):
        """Очистка ресурсов."""
        if self.producer:
            self.producer.flush(timeout=5)
            self.producer.close()
            logger.info("TransactionProducer закрыт.")

