# rule-engine/src/config.py

import os

# --- Kafka Configuration ---
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_RAW_TRANSACTIONS_TOPIC = os.getenv("KAFKA_RAW_TRANSACTIONS_TOPIC", "raw_transactions")
KAFKA_ALERTS_TOPIC = os.getenv("KAFKA_ALERTS_TOPIC", "fraud_alerts")
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "rule-engine-group")

# --- Database Configuration (PostgreSQL) ---
DB_USER = os.getenv("DB_USER", "postgres")
DB_PASSWORD = os.getenv("DB_PASSWORD", "postgres")
DB_HOST = os.getenv("DB_HOST", "db")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "rule_engine_db")
DATABASE_URL = f"postgresql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"

# --- Redis Configuration ---
REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
RULES_CACHE_KEY = "active_rules_cache"

# --- ML Configuration ---
ML_MODEL_PATH = os.path.abspath(os.getenv("ML_MODEL_PATH", "resources/models/model.pkl"))

# --- Rule Engine Configuration ---
RULE_CACHE_TIMEOUT_SECONDS = int(os.getenv("RULE_CACHE_TIMEOUT_SECONDS", "30"))

EMAIL_ENABLED = os.environ.get("EMAIL_ENABLED", "False").lower() in ('true', '1', 't')
EMAIL_SMTP_SERVER = os.environ.get("EMAIL_SMTP_SERVER", "smtp.yandex.ru")
EMAIL_SMTP_PORT = int(os.environ.get("EMAIL_SMTP_PORT", 465))
EMAIL_SENDER = os.environ.get("EMAIL_SENDER", "fraud-alerts@yandex.ru")
EMAIL_RECIPIENT = os.environ.get("EMAIL_RECIPIENT", "security-team@example.com")
EMAIL_PASSWORD = os.environ.get("EMAIL_PASSWORD")

TELEGRAM_ENABLED = os.environ.get("TELEGRAM_ENABLED", "False").lower() in ('true', '1', 't')
TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN")
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID")
