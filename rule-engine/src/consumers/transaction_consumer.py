# rule-engine/src/consumers/transaction_consumer.py

import json
import time
import logging
from threading import Thread
from typing import Optional, Any
from pydantic import ValidationError
from kafka import KafkaConsumer, errors
from ..producers.alert_producer import AlertProducer
from ..models.schemas import TransactionData, AlertLogResponse
from ..metrics import TRANSACTION_DURATION_HISTOGRAM, TRANSACTIONS_TOTAL
from ..config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_RAW_TRANSACTIONS_TOPIC, KAFKA_GROUP_ID

logger = logging.getLogger(__name__)

KAFKA_TIMEOUT_MS: int = -1

class TransactionConsumer(Thread):
    """
    Потребитель Kafka, который читает транзакции из топика raw_transactions 
    и передает их в RuleEngine для обработки.
    """
    def __init__(self, rule_engine: Any, alert_producer: AlertProducer):    
        super().__init__()

        self.daemon = True
        self.running = True
        self.rule_engine = rule_engine
        self.alert_producer = alert_producer
        self.consumer: Optional[KafkaConsumer] = None

        bootstrap_servers = KAFKA_BOOTSTRAP_SERVERS.split(',') if isinstance(KAFKA_BOOTSTRAP_SERVERS, str) else KAFKA_BOOTSTRAP_SERVERS

        try:
            logger.info("Пауза 5 секунд, чтобы убедиться в готовности координатора Kafka.")
            time.sleep(5)

            self.consumer = KafkaConsumer(
                KAFKA_RAW_TRANSACTIONS_TOPIC,
                bootstrap_servers=bootstrap_servers,
                group_id=KAFKA_GROUP_ID,
                auto_offset_reset='earliest',
                enable_auto_commit=True,
                session_timeout_ms=10000,
                heartbeat_interval_ms=3000,
                value_deserializer=lambda v: json.loads(v.decode('utf-8')) if v is not None else None,
                consumer_timeout_ms=KAFKA_TIMEOUT_MS
            )
            logger.info(f"Kafka Consumer инициализирован. Топик: '{KAFKA_RAW_TRANSACTIONS_TOPIC}'. Серверы: {KAFKA_BOOTSTRAP_SERVERS}")
        except Exception as e:
            logger.error(f"Ошибка при инициализации KafkaConsumer: {e}", exc_info=True)
            self.running = False

    def run(self):
        """Основной цикл опроса Kafka."""
        if not self.running or not self.consumer:
            logger.error("Consumer не запущен из-за ошибки инициализации.")
            return

        logger.info(f"Consumer успешно подписан на топик '{KAFKA_RAW_TRANSACTIONS_TOPIC}'.")

        try:
            while self.running:
                messages = self.consumer.poll(timeout_ms=1000)

                if not messages:
                    continue

                for topic_partition, consumer_records in messages.items():
                    for msg in consumer_records:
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

    def _process_message(self, transaction_dict: dict):
        """Десериализация (уже выполнена), валидация, оценка правил и отправка оповещений."""
        
        tx_id = transaction_dict.get('correlation_id', 'UNKNOWN')
        result_label = 'APPROVED'

        with TRANSACTION_DURATION_HISTOGRAM.time():
            try:
                validated_data = TransactionData.model_validate(transaction_dict)
                transaction_data = validated_data.model_dump()
                alert_logs = self.rule_engine.process_transaction(transaction_data)

                if alert_logs:
                    result_label = 'FRAUD'
                    logger.warning(f"Обнаружено {len(alert_logs)} алертов для TX ID: {tx_id}")
                    for alert in alert_logs:
                        alert_json_string = json.dumps(alert, default=str)

                        self.alert_producer.send_alert(
                            alert_json_string=alert_json_string,
                            key=tx_id
                        )
                else:
                    logger.info(f"Транзакция ID {tx_id} обработана, алертов нет.")
                
            except json.JSONDecodeError:
                result_label = 'REJECTED'
                logger.error(f"Ошибка десериализации JSON для сообщения TX ID {tx_id}: {transaction_dict}...") 
            except ValidationError as e:
                result_label = 'REJECTED'
                logger.error(f"Ошибка валидации Pydantic для транзакции TX ID {tx_id}: {e.errors()}")
            except Exception as e:
                result_label = 'REJECTED'
                logger.error(f"Непредвиденная ошибка при обработке транзакции ID {tx_id} в RuleEngine: {e}", exc_info=True)

        TRANSACTIONS_TOTAL.labels(result=result_label).inc()

    def stop(self):
        """Останавливает цикл опроса."""
        self.running = False
        logger.info("Получен сигнал на остановку Kafka Consumer.")

