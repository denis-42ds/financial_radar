# Переменные
COMPOSE_FILE = docker-compose.yml
PROJECT_NAME = financial-radar

# Основные команды
up:
	docker compose -f $(COMPOSE_FILE) up -d --build

down:
	docker compose -f $(COMPOSE_FILE) down -v

build:
	docker compose -f $(COMPOSE_FILE) build rule-engine

logs:
	docker compose -f $(COMPOSE_FILE) logs -f

restart:
	docker compose -f $(COMPOSE_FILE) restart rule-engine

stop:
	docker compose -f $(COMPOSE_FILE) stop

# Команда для тестирования: отправка тестовой транзакции в Kafka
# Требуется установленный Kafka-CLI или Python-скрипт в вашей локальной среде.
# Для MVP мы используем команду, которая будет выполнена внутри Kafka-UI контейнера.
# NOTE: Этот пример использует простой 'docker exec'. В реальном проекте лучше использовать отдельный скрипт/контейнер.
# Замените 'raw_transactions' на имя вашего топика, если оно другое.
produce-test:
	@echo "--- Отправка тестовой транзакции в топик raw_transactions ---"
	docker exec -i kafka /bin/kafka-console-producer --broker-list kafka:29092 --topic raw_transactions <<EOF
{"correlation_id": "tx-test-high-$$RANDOM", "sender_id": 1001, "recipient_id": 2001, "amount": 9999.99, "currency": "USD", "timestamp": $$(date +%s)}
EOF
	@echo "--- Тестовая транзакция отправлена. Проверьте логи rule-engine. ---"

.PHONY: up down build logs restart stop produce-test
