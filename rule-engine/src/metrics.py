# rule-engine/src/metrics.py

from prometheus_client import Counter, Gauge, Summary

# 1. Индикатор работоспособности сервиса
SERVICE_UP = Gauge(
    'rule_engine_service_up',
    'Shows if the Rule Engine service is running'
)

# 2. Счетчик обработанных транзакций
TX_PROCESSED_COUNTER = Counter(
    'transaction_processed_total',
    'Total number of transactions processed from Kafka',
    ['final_status'] # Labels: ACCEPTED, REJECTED
)

# 3. Счетчик сгенерированных алертов
ALERTS_GENERATED_COUNTER = Counter(
    'alerts_generated_total',
    'Total number of alerts generated and persisted',
    ['rule_name', 'alert_status'] # Labels: rule_name, OPEN/CLOSED
)

# 4. Gauge для активных правил по типу
ACTIVE_RULES_GAUGE = Gauge(
    'active_rules_count',
    'Current number of active rules loaded by the engine',
    ['rule_type'] # Labels: Simple, Contextual, Pattern, ML
)

# 5. Summary для задержки обработки транзакций
TX_PROCESSING_TIME = Summary(
    'transaction_processing_duration_seconds',
    'Time spent processing a single transaction (Kafka -> Engine -> DB)'
)
