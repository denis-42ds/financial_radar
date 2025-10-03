# rule-engine/src/consumers/transaction_consumer.py

import os
import logging
import json
from threading import Thread
from confluent_kafka import Consumer, KafkaException
from pydantic import ValidationError

from models.schemas import TransactionData
from core.rule_evaluator import evaluate_and_log_transaction

logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC = "raw_transactions"
KAFKA_GROUP_ID = "fraud_detection_group"
KAFKA_TIMEOUT = 1.0

class TransactionConsumer(Thread):
    """
    Потребитель Kafka, который читает транзакции из топика 'raw_transactions'.
    """
    def __init__(self):
        super().__init__()

        self.daemon = True
        self.running = True
        self.consumer_config = {
            'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
            'group.id': KAFKA_GROUP_ID,
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': True,
            'session.timeout.ms': 6000
        }
        self.consumer = Consumer(self.consumer_config)
        logger.info(f"Kafka Consumer инициализирован. Серверы: {KAFKA_BOOTSTRAP_SERVERS}")

    def run(self):
        """Основной цикл опроса Kafka."""
        try:
            self.consumer.subscribe([KAFKA_TOPIC])
            logger.info(f"Consumer успешно подписан на топик '{KAFKA_TOPIC}'.")

            while self.running:
                msg = self.consumer.poll(KAFKA_TIMEOUT)

                if msg is None:
                    continue
                if msg.error():
                    if msg.error().fatal():
                        raise KafkaException(msg.error())
                    logger.warning(f"Ошибка Consumer: {msg.error()}")
                    continue

                self._process_message(msg)

        except KafkaException as e:
            logger.error(f"Фатальная ошибка Kafka: {e}", exc_info=True)
        except Exception as e:
            logger.error(f"Непредвиденная ошибка в цикле Consumer: {e}", exc_info=True)
        finally:
            self.consumer.close()
            logger.warning("Consumer закрывается.")

    def _process_message(self, msg):
        """Десериализация и валидация входящего сообщения."""
        try:
            # Декодирование и десериализация JSON
            message_value = msg.value().decode('utf-8')
            transaction_dict = json.loads(message_value)

            # Валидация Pydantic
            validated_data = TransactionData.model_validate(transaction_dict)

            # Оценка транзакции ядром правил
            evaluate_and_log_transaction(validated_data.model_dump())

        except UnicodeDecodeError:
            logger.error("Ошибка декодирования: некорректная кодировка.")
        except json.JSONDecodeError:
            logger.error("Ошибка десериализации JSON.")
        except ValidationError as e:
            logger.error(f"Ошибка валидации Pydantic: {e.errors()}")
        except Exception as e:
            logger.error(f"Ошибка при обработке сообщения: {e}", exc_info=True)

    def stop(self):
        """Останавливает цикл опроса."""
        self.running = False
        logger.info("Получен сигнал на остановку Kafka Consumer.")
