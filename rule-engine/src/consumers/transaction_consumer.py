# rule-engine/src/consumers/transaction_consumer.py

import os
import logging
import json
from threading import Thread
from kafka import KafkaConsumer, errors
from pydantic import ValidationError

from ..models.schemas import TransactionData
from ..core.rule_evaluator import evaluate_and_log_transaction

logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC = "raw_transactions"
KAFKA_GROUP_ID = "fraud_detection_group"
KAFKA_TIMEOUT_MS = 1000

class TransactionConsumer(Thread):
    """
    Потребитель Kafka, который читает транзакции из топика 'raw_transactions'.
    Использует kafka-python.
    """
    def __init__(self):
        super().__init__()

        self.daemon = True
        self.running = True

        try:
            self.consumer = KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(','),
                group_id=KAFKA_GROUP_ID,
                auto_offset_reset='earliest',
                enable_auto_commit=True,
                session_timeout_ms=6000,
                value_deserializer=lambda v: v.decode('utf-8') if v is not None else None,
                consumer_timeout_ms=KAFKA_TIMEOUT_MS
            )
            logger.info(f"Kafka Consumer инициализирован. Серверы: {KAFKA_BOOTSTRAP_SERVERS}")
        except Exception as e:
            logger.error(f"Ошибка при инициализации KafkaConsumer: {e}", exc_info=True)
            self.running = False

    def run(self):
        """Основной цикл опроса Kafka. Перебирает сообщения напрямую."""
        if not self.running:
            return

        logger.info(f"Consumer успешно подписан на топик '{KAFKA_TOPIC}'.")

        try:
            for msg in self.consumer:
                if not self.running:
                    break

                message_value = msg.value

                if message_value is not None:
                    self._process_message(message_value)
                else:
                    logger.debug("Получено сообщение с пустым значением.")

        except errors.KafkaError as e:
            logger.error(f"Фатальная ошибка Kafka: {e}", exc_info=True)
        except Exception as e:
            logger.error(f"Непредвиденная ошибка в цикле Consumer: {e}", exc_info=True)

        finally:
            self.consumer.close()
            logger.warning("Consumer закрывается.")

    def _process_message(self, message_value: str):
        """Десериализация и валидация входящего сообщения."""
        try:
            transaction_dict = json.loads(message_value)

            validated_data = TransactionData.model_validate(transaction_dict)

            evaluate_and_log_transaction(validated_data.model_dump())

        except json.JSONDecodeError:
            logger.error(f"Ошибка десериализации JSON для сообщения: {message_value[:100]}...")
        except ValidationError as e:
            logger.error(f"Ошибка валидации Pydantic: {e.errors()}")
        except Exception as e:
            logger.error(f"Ошибка при обработке сообщения: {e}", exc_info=True)

    def stop(self):
        """Останавливает цикл опроса."""
        self.running = False
        logger.info("Получен сигнал на остановку Kafka Consumer.")
