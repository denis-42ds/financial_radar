# rule-engine/src/consumers/transaction_consumer.py

import os
import logging
import json
import time
from threading import Thread
from typing import Optional, Any
from kafka import KafkaConsumer, errors
from pydantic import ValidationError

from ..models.schemas import TransactionData, AlertLogResponse
from ..producers.alert_producer import AlertProducer

logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC = "raw_transactions"
KAFKA_GROUP_ID = "fraud_detection_group"
KAFKA_TIMEOUT_MS: int = -1

class TransactionConsumer(Thread):
    """
    Потребитель Kafka, который читает транзакции и передает их в RuleEngine.
    """
    def __init__(self, rule_engine: Any, alert_producer: AlertProducer): 
        super().__init__()

        self.daemon = True
        self.running = True
        self.rule_engine = rule_engine
        self.alert_producer = alert_producer
        self.consumer: Optional[KafkaConsumer] = None

        try:
            logger.info("Пауза 5 секунд, чтобы убедиться в готовности координатора Kafka.")
            time.sleep(5)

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
        """Основной цикл опроса Kafka."""
        if not self.running or not self.consumer:
            logger.error("Consumer не запущен из-за ошибки инициализации.")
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
            if self.consumer:
                self.consumer.close()
            logger.warning("Consumer закрывается.")

    def _process_message(self, message_value: str):
        """Десериализация, валидация, оценка правил и отправка оповещений."""
        try:
            transaction_dict = json.loads(message_value)
            validated_data = TransactionData.model_validate(transaction_dict)
            transaction_data = validated_data.model_dump()
            alert_logs = self.rule_engine.process_transaction(transaction_data)
            if alert_logs:
                logger.warning(f"Обнаружено {len(alert_logs)} алертов для TX ID: {transaction_data['correlation_id']}")
                for alert in alert_logs:
                    validated_alert = AlertLogResponse.model_validate(alert)  # возможно, нужно удалить
                    self.alert_producer.send_alert(
                        alert_json_string=validated_alert.model_dump_json(),  # здесь убрать validated_
                        key=transaction_data['correlation_id']
                    )
            else:
                logger.info(f"Транзакция ID {transaction_data['correlation_id']} обработана, алертов нет.")

        except json.JSONDecodeError:
            logger.error(f"Ошибка десериализации JSON для сообщения: {message_value[:100]}...")
        except ValidationError as e:
            logger.error(f"Ошибка валидации Pydantic: {e.errors()}")
        except Exception as e:
            logger.error(f"Ошибка при обработке сообщения в RuleEngine: {e}", exc_info=True)

    def stop(self):
        """Останавливает цикл опроса."""
        self.running = False
        logger.info("Получен сигнал на остановку Kafka Consumer.")

