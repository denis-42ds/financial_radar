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

# --- ML Configuration ---
ML_MODEL_PATH = os.path.abspath(os.getenv("ML_MODEL_PATH", "resources/models/model.pkl"))

# --- Rule Engine Configuration ---
RULE_CACHE_TIMEOUT_SECONDS = int(os.getenv("RULE_CACHE_TIMEOUT_SECONDS", "30"))
