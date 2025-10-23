COMPOSE_FILE = docker-compose.yml
PROJECT_NAME = financial-radar
KAFKA_TOPIC = raw_transactions
KAFKA_BROKERS = kafka:29092

.PHONY: up down build logs restart stop test test-engine produce-high-value produce-low-value produce-pattern-test bulk-ingest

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

produce-high-value:
	@echo "--- Отправка тестовой транзакции с ВЫСОКОЙ СУММОЙ (10000.00 USD) для ThresholdRule ---"
	docker exec -i kafka /bin/bash -c "echo '{\"correlation_id\": \"tx-high-$$(date +%s%N)\", \"sender_id\": 1001, \"recipient_id\": 2001, \"amount\": 10000.00, \"currency\": \"USD\", \"transaction_time\": \"$$(date +%s)\"}' | /usr/bin/kafka-console-producer --broker-list $(KAFKA_BROKERS) --topic $(KAFKA_TOPIC)"
	@echo "--- Транзакция отправлена. Проверьте логи rule-engine. ---"

produce-low-value:
	@echo "--- Отправка ОДНОЙ тестовой транзакции с НИЗКОЙ СУММОЙ (10.00 USD) ---"
	docker exec -i kafka /bin/bash -c "echo '{\"correlation_id\": \"tx-low-$$(date +%s%N)\", \"sender_id\": 1002, \"recipient_id\": 2002, \"amount\": 10.00, \"currency\": \"USD\", \"transaction_time\": \"$$(date +%s)\"}' | /usr/bin/kafka-console-producer --broker-list $(KAFKA_BROKERS) --topic $(KAFKA_TOPIC)"
	@echo "--- Транзакция отправлена. Используйте 'make produce-pattern-test' для автоматизации 5-ти транзакций. ---"

produce-pattern-test:
	@echo "--- Автоматическая отправка 5-ти транзакций НИЗКОЙ СУММЫ для PatternRule (Sender 1002) ---"
	docker exec -i kafka /bin/bash -c ' \
		SENDER_ID="1002"; \
		TX_AMOUNT="10.00"; \
		for i in {1..5}; do \
			TX_TIME=$$(date +%s); \
			CORR_ID="tx-pattern-$$i-$$(date +%s%N)"; \
			echo "{\"correlation_id\": \"$${CORR_ID}\", \"sender_id\": $${SENDER_ID}, \"recipient_id\": 2002, \"amount\": $${TX_AMOUNT}, \"currency\": \"USD\", \"transaction_time\": \"$${TX_TIME}\"}" | /usr/bin/kafka-console-producer --broker-list $(KAFKA_BROKERS) --topic $(KAFKA_TOPIC); \
			echo "Отправлена транзакция #$$i: $${CORR_ID}"; \
			sleep 0.5; \
		done; \
	'
	@echo "--- 5 транзакций Pattern Rule отправлено. Проверьте логи rule-engine. ---"

bulk-ingest:
	@echo "--- Запуск массовой загрузки тестовых транзакций для 4-х сценариев правил ---"
	docker exec radar-rule-engine /usr/local/bin/python /app/src/bulk_ingest.py
	@echo "--- Массовая загрузка завершена. Проверьте логи rule-engine и notification-worker. ---"
