# rule-engine/src/producers/alert_producer.py

import json
import logging
from kafka import KafkaProducer, errors
from ..config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_ALERTS_TOPIC

logger = logging.getLogger(__name__)

class AlertProducer:
    """
    Класс-производитель Kafka для отправки оповещений о мошенничестве (AlertLog)
    в отдельный топик (fraud_alerts) для дальнейшей обработки (например, UI, дашборды).
    """
    def __init__(self):
        try:
            bootstrap_servers = KAFKA_BOOTSTRAP_SERVERS.split(',') if isinstance(KAFKA_BOOTSTRAP_SERVERS, str) else KAFKA_BOOTSTRAP_SERVERS

#            self.producer = KafkaProducer(
#                bootstrap_servers=bootstrap_servers,
#                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
#                key_serializer=str.encode,
#                api_version=(0, 10, 1)
#            )
            self.producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                value_serializer=lambda v: v.encode('utf-8'), 
                key_serializer=str.encode,
                acks='1',
                retries=3,
                api_version=(0, 10, 1)
            )
            logger.info(f"AlertProducer инициализирован для топика '{KAFKA_ALERTS_TOPIC}'.")
        except Exception as e:
            logger.critical(f"Критическая ошибка при инициализации AlertProducer: {e}", exc_info=True)
            self_producer = None
            self.is_initialized = False

    def send_alert(self, alert_json_string: str, key: str) -> bool:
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
#            alert_data = json.loads(alert_json_string)
#            future = self.producer.send(
#               topic=KAFKA_ALERTS_TOPIC,
#                value=alert_data,
#                key=key
#            )
            future = self.producer.send(
                topic=KAFKA_ALERTS_TOPIC,
                value=alert_json_string,
                key=key
            )
#            future.get(timeout=1)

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
            self.producer.flush(timeout=5)
            self.producer.close()
            logger.info("AlertProducer закрыт.")
