# rule-engine/src/bulk_ingest.py

import json
import uuid
import time
import random
import logging
from kafka import KafkaProducer
from kafka.errors import KafkaError
from config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_RAW_TRANSACTIONS_TOPIC

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

POOL_SIZE = 250
RECIPIENT_ID_POOL = [5001 + i for i in range(POOL_SIZE)]
SENDER_ID_POOL = [1001 + i for i in range(POOL_SIZE)]

class BulkTransactionGenerator:
    """Генерирует и отправляет большое количество транзакций в Kafka."""

    def __init__(self, num_transactions: int = 2000):
        self.num_transactions = num_transactions
        if not KAFKA_BOOTSTRAP_SERVERS:
            logger.error("Переменная KAFKA_BOOTSTRAP_SERVERS не определена!")
            self.bootstrap_servers = []
        else:
            self.bootstrap_servers = KAFKA_BOOTSTRAP_SERVERS.split(',')
            
        self.topic = KAFKA_RAW_TRANSACTIONS_TOPIC
        self.producer = None

    def initialize_producer(self):
        """Инициализирует Kafka Producer."""
        if not self.bootstrap_servers:
            logger.critical("Невозможно инициализировать Producer: нет адресов Kafka.")
            return False

        try:
            self.producer = KafkaProducer(
                bootstrap_servers=self.bootstrap_servers,
                value_serializer=lambda v: json.dumps(v, default=str).encode('utf-8'), 
                acks='all',
                retries=5,
                linger_ms=50
            )
            logger.info(f"Kafka Producer для массовой загрузки инициализирован. Серверы: {self.bootstrap_servers}")
            return True
        except Exception as e:
            logger.error(f"Ошибка инициализации Kafka Producer: {e}")
            return False

    def generate_and_send(self):
        """Основной цикл генерации и отправки транзакций."""
        if not self.initialize_producer():
            return

        transactions_sent = 0
        base_timestamp_ms = int((time.time() - 3600) * 1000)  

        for i in range(1, self.num_transactions + 1):
            current_time_ms = base_timestamp_ms + i * 50
            sender_id = random.choice(SENDER_ID_POOL)
            recipient_id = random.choice(RECIPIENT_ID_POOL)
            amount = round(random.uniform(5.00, 200.00), 2)
            device_risk_score = round(random.uniform(0.1, 0.4), 2)
            location_ip = f"192.168.0.{random.randint(10, 250)}"

            # === СЦЕНАРИИ ТЕСТИРОВАНИЯ ПРАВИЛ ===

            # 1. ТЕСТ: Threshold Rule (High Amount)
            if i % 100 == 0:
                amount = round(random.uniform(5000.01, 15000.00), 2)
                sender_id = 1010
                recipient_id = 5010
                device_risk_score = 0.5 
                logger.info(f"--- СЦЕНАРИЙ 1: Threshold Rule (Сумма > 5000) для Sender {sender_id} ---")

            # 2. ТЕСТ: Pattern Rule (Multiple Small Transfers)
            elif i % 300 == 0:
                logger.info(f"--- СЦЕНАРИЙ 2: Pattern Rule (5 TX < 100$ за 1 мин) для Sender 1002 ---")
                pattern_sender_id = 1002
                pattern_recipient_id = 5002
                for j in range(5): 
                    pattern_tx_id = str(uuid.uuid4())
                    pattern_amount = random.uniform(10.00, 90.00)
                    pattern_time_ms = current_time_ms + (j * 1000) 
                    self._send_single_tx(pattern_tx_id, pattern_sender_id, pattern_recipient_id, pattern_amount, pattern_time_ms, 
                                         device_risk_score=0.2, location_ip="172.16.0.1")

                transactions_sent += 5
                continue

            # 3. ТЕСТ: ML Rule (Suspicious Profile)
            elif i % 500 == 0:
                amount = 1200.00
                device_risk_score = 0.97
                sender_id = 2000
                recipient_id = 5020
                logger.info(f"--- СЦЕНАРИЙ 3: ML Rule (Score > 0.9) для Sender {sender_id} ---")

            # 4. ТЕСТ: Composite Rule (AND: High Amount + High ML Score)
            elif i % 700 == 0:
                sender_id = 3000
                recipient_id = 5030
                amount = 950.00
                device_risk_score = 0.99
                location_ip = "203.0.113.10"
                logger.info(f"--- СЦЕНАРИЙ 4: Composite Rule (Threshold AND ML) для Sender {sender_id} ---")

            self._send_single_tx(str(uuid.uuid4()), sender_id, recipient_id, amount, current_time_ms, 
                                 device_risk_score=device_risk_score, location_ip=location_ip)
            transactions_sent += 1

            time.sleep(0.001)

        self.producer.flush()
        logger.info(f"Завершено. Всего отправлено {transactions_sent} транзакций.")

    def _send_single_tx(self, correlation_id, sender_id, recipient_id, amount, tx_time_ms, device_risk_score, location_ip):
        """
        Вспомогательная функция для отправки одной TX.
        Ключ 'transaction_time' теперь отправляется как целое число (seconds)
        для избежания ошибки парсинга.
        Ключ 'device_risk_score' перемещен в 'metadata' для обхода возможной
        строгой валидации схемы на стороне Rule Engine.
        """
        transaction_time_s = int(tx_time_ms / 1000)
        transaction_time_s_str = str(transaction_time_s)
        transaction_data = {
            "correlation_id": correlation_id,
            "sender_id": sender_id,
            "recipient_id": recipient_id,
            "amount": amount,
            "currency": "USD",
            "transaction_time": transaction_time_s_str,
            "location_ip": location_ip,
            "metadata": {
                "source": "web_api",
                "device_risk_score": device_risk_score
            }
        }

        try:
            self.producer.send(
                self.topic,
                value=transaction_data,
                key=str(sender_id).encode('utf-8')
            )
            logger.debug(f"TX {correlation_id} (Sender {sender_id} -> Recipient {recipient_id}, Amount {amount}) отправлена.")
        except KafkaError as e:
            logger.error(f"Ошибка при отправке транзакции {correlation_id} в Kafka: {e}")
        except Exception as e:
            logger.error(f"Непредвиденная ошибка при отправке TX {correlation_id}: {e}")

    def close(self):
        if self.producer:
            self.producer.close()
            logger.info("Kafka Producer закрыт.")

if __name__ == "__main__":
    generator = BulkTransactionGenerator(num_transactions=2000)
    try:
        generator.generate_and_send()
    except KeyboardInterrupt:
        logger.warning("Процесс загрузки прерван пользователем.")
    except Exception as e:
        logger.critical(f"Критическая ошибка в главном цикле: {e}", exc_info=True)
    finally:
        generator.close()

