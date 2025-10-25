# rule-engine/src/metrics.py

from prometheus_client import Counter, Gauge, Histogram

# --- 1. Индикатор работоспособности сервиса
SERVICE_UP = Gauge(
    'rule_engine_service_up',
    'Shows if the Rule Engine service is running'
)

# --- 2. Гистограмма для времени обработки транзакций ---
# Эта метрика нужна для расчета перцентилей (p99, p95).
TRANSACTION_DURATION_HISTOGRAM = Histogram(
    'transaction_processing_duration_seconds',
    'Время, затраченное Rule Engine на полную обработку одной транзакции (Kafka -> Engine -> Alerting), в секундах.',
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, float('inf'))
)

# --- 3. Счетчик обработанных транзакций по результату ---
TRANSACTIONS_TOTAL = Counter(
    'transactions_total',
    'Общее количество обработанных транзакций, сгруппированное по результату (approved, rejected, fraud).',
    ['result'] # Labels: APPROVED, FRAUD, REJECTED
)

# --- 4. Счетчик сгенерированных алертов
ALERTS_GENERATED_COUNTER = Counter(
    'alerts_generated_total',
    'Total number of alerts generated and persisted',
    ['rule_name', 'alert_status'] # Labels: rule_name, OPEN/CLOSED
)

# --- 5. Gauge для активных правил по типу
ACTIVE_RULES_GAUGE = Gauge(
    'active_rules_count',
    'Current number of active rules loaded by the engine',
    ['rule_type'] # Labels: Simple, Contextual, Pattern, ML
)

# --- 6. Счетчик для ошибок правил
RULE_EVALUATION_ERRORS_COUNTER = Counter(
    'rule_evaluation_errors_total',
    'Общее количество ошибок, возникших при выполнении правил.',
)

# --- 7. Индикатор горячей перезагрузки правил
LAST_RULE_RELOAD_TIME = Gauge(
    'last_rule_reload_timestamp',
    'Временная метка последней успешной горячей перезагрузки правил.',
)

