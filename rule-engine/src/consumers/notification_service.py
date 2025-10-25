# rule-engine/src/consumers/notification_service.py

import time
import json
import logging
from typing import Dict, Any
from kafka import KafkaConsumer
from ..services.alert_dispatcher import AlertDispatcher
from ..config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_ALERTS_TOPIC, KAFKA_GROUP_ID

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger("NotificationService")

class NotificationService:
    """
    Воркер, который читает топик с алертами и отправляет уведомления
    с использованием AlertDispatcher.
    """
    def __init__(self):
        self.consumer = KafkaConsumer(
            KAFKA_ALERTS_TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            group_id=f"{KAFKA_GROUP_ID}-notifications",
            auto_offset_reset='latest',
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )
        self.dispatcher = AlertDispatcher() 
        self._running = True
        logger.info(f"Notification Service инициализирован. Топик: {KAFKA_ALERTS_TOPIC}")

    def _send_notification(self, alert: Dict[str, Any]):
        """
        Использует AlertDispatcher для маршрутизации и отправки 
        реального уведомления (email/SMS/Webhook).
        """
        correlation_id = alert.get('correlation_id', 'N/A')
        is_dispatched = self.dispatcher.dispatch(alert)

        if is_dispatched:
             logger.info(
                f"УВЕДОМЛЕНИЕ ОТПРАВЛЕНО: TX ID {correlation_id}. "
                f"Отправлено через настроенные каналы."
            )
        else:
             logger.warning(
                f"УВЕДОМЛЕНИЕ НЕ ОТПРАВЛЕНО: TX ID {correlation_id}. "
                f"Проверьте конфигурацию (Telegram/Email)."
            )

    def run(self):
        """Основной цикл обработки сообщений."""
        logger.info("Notification Service: Запуск цикла потребления.")
        try:
            for message in self.consumer:
                if not self._running:
                    break

                alert_data = message.value

                try:
                    logger.info(f"Получен алерт для TX ID {alert_data.get('correlation_id')}")
                    self._send_notification(alert_data) 

                except Exception as e:
                    logger.error(f"Ошибка обработки алерта: {e}", exc_info=True)

        except KeyboardInterrupt:
            logger.info("Notification Service: Остановка по прерыванию.")
        finally:
            self.consumer.close()
            logger.info("Notification Service: Kafka Consumer закрыт.")

    def stop(self):
        self._running = False

if __name__ == "__main__":
    service = NotificationService()
    try:
        service.run()
    except Exception as e:
        logger.critical(f"Критическая ошибка в Notification Service: {e}")

