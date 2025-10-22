# rule-engine/src/producers/alert_producer.py

import json
import logging
from typing import Optional
from kafka import KafkaProducer, errors
from ..services.alert_dispatcher import AlertDispatcher
from ..config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_ALERTS_TOPIC

logger = logging.getLogger(__name__)

class AlertProducer:
    """
    Класс-производитель Kafka для отправки оповещений о мошенничестве (AlertLog)
    в отдельный топик (fraud_alerts) для дальнейшей обработки (например, UI, дашборды).

    Также вызывает AlertDispatcher для немедленной отправки уведомлений.
    """
    def __init__(self, alert_dispatcher: Optional[AlertDispatcher] = None):
        self.dispatcher = alert_dispatcher
        self.producer: Optional[KafkaProducer] = None
        self.is_initialized = True
        try:
            bootstrap_servers = KAFKA_BOOTSTRAP_SERVERS.split(',') if isinstance(KAFKA_BOOTSTRAP_SERVERS, str) else KAFKA_BOOTSTRAP_SERVERS

            self.producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                value_serializer=lambda v: v.encode('utf-8'), 
                key_serializer=str.encode,
                acks=1,
                retries=3,
                api_version=(0, 10, 1)
            )
            logger.info(f"AlertProducer инициализирован для топика '{KAFKA_ALERTS_TOPIC}'.")
        except Exception as e:
            logger.critical(f"Критическая ошибка при инициализации AlertProducer: {e}", exc_info=True)
            self.producer = None
            self.is_initialized = False

        if self.dispatcher:
            logger.info("AlertProducer успешно интегрирован с AlertDispatcher для мгновенных уведомлений.")

    def send_alert(self, alert_json_string: str, key: str) -> bool:
        """
        Отправляет готовое JSON-сообщение об оповещении в топик Kafka и вызывает диспетчер.

        :param alert_json_string: JSON-строка, содержащая данные AlertLog.
        :param key: Ключ сообщения (например, ID транзакции) для партиционирования.
        :return: True в случае успешной отправки, иначе False.
        """
        if not self.producer:
            logger.error("Невозможно отправить алерт: Producer не инициализирован.")
            return False
        alert_data = {}
        try:
            alert_data = json.loads(alert_json_string)
        except json.JSONDecodeError:
            logger.warning("Не удалось декодировать alert_json_string. Отправка в Kafka продолжается, диспетчер пропущен.")
            pass

        if self.dispatcher and alert_data:
            self.dispatcher.dispatch(alert_data)

        try:
            future = self.producer.send(
                topic=KAFKA_ALERTS_TOPIC,
                value=alert_json_string,
                key=key
            )
            logger.info(f"Алерт ID {alert_data.get('id', 'N/A')} успешно отправлен.")
            return True
        except errors.KafkaTimeoutError:
            logger.warning("Ошибка таймаута при отправке алерта ID {alert_data.get('id', 'N/A')}.")
            return False
        except Exception as e:
            logger.error(f"Ошибка при отправке алерта ID {alert_data.get('id', 'N/A')}: {e}", exc_info=True)
            return False

    def close(self):
        """Очистка ресурсов."""
        if self.producer:
            self.producer.flush(timeout=5)
            self.producer.close()
            logger.info("AlertProducer закрыт.")
