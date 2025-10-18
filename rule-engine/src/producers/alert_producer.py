# rule-engine/src/producers/alert_producer.py

import os
import logging
import json
from kafka import KafkaProducer, errors

logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_ALERT_TOPIC = "fraud_alerts"

class AlertProducer:
    """
    Класс-производитель Kafka для отправки оповещений о мошенничестве (AlertLog)
    в отдельный топик для дальнейшей обработки (например, UI, дашборды).
    """
    def __init__(self):
        try:
            self.producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(','),
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=str.encode,
                api_version=(0, 10, 1)
            )
            logger.info(f"AlertProducer инициализирован для топика '{KAFKA_ALERT_TOPIC}'.")
        except Exception as e:
            logger.critical(f"Критическая ошибка при инициализации AlertProducer: {e}", exc_info=True)
            self.producer = None

    def send_alert(self, alert_json_string: str, key: str = "default_key") -> bool:
        """
        Отправляет готовое JSON-сообщение об оповещении в топик 'fraud_alerts'.

        :param alert_json_string: JSON-строка, содержащая данные AlertLog.
        :param key: Ключ сообщения (например, ID транзакции) для партиционирования.
        :return: True в случае успешной отправки, иначе False.
        """
        if not self.producer:
            logger.error("Невозможно отправить алерт: Producer не инициализирован.")
            return False

        try:
            alert_data = json.loads(alert_json_string)

            future = self.producer.send(
                topic=KAFKA_ALERT_TOPIC,
                value=alert_data,
                key=key
            )
            future.get(timeout=1)

            logger.info(f"Алерт ID {alert_data.get('id', 'N/A')} успешно отправлен.")
            return True

        except errors.KafkaTimeoutError:
            logger.warning("Ошибка таймаута при отправке алерта.")
            return False
        except Exception as e:
            logger.error(f"Ошибка при отправке алерта: {e}", exc_info=True)
            return False

    def close(self):
        """Очистка ресурсов."""
        if self.producer:
            self.producer.flush()
            self.producer.close()
            logger.info("AlertProducer закрыт.")
