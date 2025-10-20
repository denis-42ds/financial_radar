# rule-engine/src/consumers/notification_service.py

import time
import json
import logging
from typing import Dict, Any
from kafka import KafkaConsumer
from ..config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_ALERTS_TOPIC, KAFKA_GROUP_ID

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger("NotificationService")

class NotificationService:
    """
    Воркер, который читает топик с алертами и имитирует отправку уведомлений.
    """
    def __init__(self):
        self.consumer = KafkaConsumer(
            KAFKA_ALERTS_TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            group_id=f"{KAFKA_GROUP_ID}-notifications",
            auto_offset_reset='latest',
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )
        self._running = True
        logger.info(f"Notification Service инициализирован. Топик: {KAFKA_ALERTS_TOPIC}")

    def _send_notification(self, alert: Dict[str, Any]):
        """Имитация отправки реального уведомления (email/SMS/Webhook)."""

        # Здесь была бы реальная логика вызова внешнего API

        target_user = alert.get('user_id', 'Unknown User')
        priority = alert.get('priority', 'MEDIUM')
        rule_name = alert.get('rule_name', 'Unnamed Rule')

        logger.warning(
            f"!!! УВЕДОМЛЕНИЕ ОТПРАВЛЕНО !!! "
            f"[Приоритет: {priority}] "
            f"Пользователь: {target_user}. "
            f"Сработала: {rule_name}. "
            f"ID Алерта: {alert.get('alert_id', 'N/A')}"
        )
        # Имитация задержки отправки
        time.sleep(0.01)

    def run(self):
        """Основной цикл обработки сообщений."""
        logger.info("Notification Service: Запуск цикла потребления.")
        try:
            for message in self.consumer:
                if not self._running:
                    break

                alert_data = message.value

                try:
                    logger.info(f"Получен алерт ID {alert_data.get('alert_id')}")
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
