COMPOSE_FILE = docker-compose.yml
PROJECT_NAME = financial-radar

.PHONY: up down build logs restart stop produce-test test test-engine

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

test: build
	@echo "--- Запуск юнит- и интеграционных тестов (Pytest) ---"
	docker compose -f $(COMPOSE_FILE) run --rm rule-engine pytest

test-engine: build
	@echo "--- Запуск тестов RuleEngine (Pytest) с покрытием ---"
	docker compose -f $(COMPOSE_FILE) run --rm rule-engine pytest --cov=src --cov-report=term-missing

# Команда для тестирования: отправка тестовой транзакции в Kafka
# Используем kafka-console-producer внутри контейнера kafka
produce-test:
	@echo "--- Отправка тестовой транзакции в топик raw_transactions ---"
	docker exec -i kafka /bin/bash -c "echo '{\"correlation_id\": \"tx-test-high-$$(date +%s%N)\", \"sender_id\": 1001, \"recipient_id\": 2001, \"amount\": 9999.99, \"currency\": \"USD\", \"timestamp\": $$(date +%s)}' | /bin/kafka-console-producer --broker-list kafka:29092 --topic raw_transactions"
	@echo "--- Тестовая транзакция отправлена. Проверьте логи radar-rule-engine. ---"

