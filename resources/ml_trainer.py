import os
import pickle
import logging
import numpy as np
from sklearn.metrics import classification_report
from sklearn.linear_model import LogisticRegression
from sklearn.model_selection import train_test_split

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

MODEL_PATH = "models/model.pkl"

def create_dummy_dataset(num_samples: int = 1000) -> tuple[np.ndarray, np.ndarray]:
    """
    Генерирует фиктивный датасет с 4 признаками, которые наша MLRule ожидает:
    1. Amount (Сумма)
    2. Device_Risk_Score (Оценка риска устройства - сильный предиктор)
    3. Sender_ID (ID отправителя)
    4. Recipient_ID (ID получателя)
    """
    logger.info(f"Генерация фиктивного датасета ({num_samples} записей) с 4 фичами...")

    # Признак 1: Amount (Сумма от 100 до 5000)
    X1 = np.random.uniform(100, 5000, num_samples)
    
    # Признак 2: Device_Risk_Score (Оценка от 0.1 до 0.99)
    X2 = np.random.uniform(0.1, 0.99, num_samples)
    
    # Признаки 3 и 4: Sender/Recipient ID
    X3 = np.random.randint(1000, 3000, num_samples)
    X4 = np.random.randint(5000, 7000, num_samples)
    
    X = np.column_stack([X1, X2, X3, X4])

    probability_of_fraud = 0.05 + (X[:, 1] ** 3) * 0.9
    probability_of_fraud = np.clip(probability_of_fraud, 0.01, 0.99)
    y = (np.random.rand(num_samples) < probability_of_fraud).astype(int)

    logger.info(f"Сгенерировано {np.sum(y)} мошеннических и {num_samples - np.sum(y)} немошеннических записей.")
    logger.info("Порядок признаков: [Amount, Device_Risk_Score, Sender_ID, Recipient_ID]")
    return X, y

def train_and_save_model(X: np.ndarray, y: np.ndarray):
    """Тренирует модель логистической регрессии и сохраняет ее."""
    X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.3, random_state=42, stratify=y)

    logger.info("Начало обучения Logistic Regression...")
    model = LogisticRegression(solver='liblinear', class_weight='balanced', random_state=42)
    model.fit(X_train, y_train)
    logger.info("Обучение завершено.")

    y_pred = model.predict(X_test)
    logger.info("\n--- Оценка на тестовой выборке ---")
    logger.info(classification_report(y_test, y_pred))

    os.makedirs(os.path.dirname(MODEL_PATH), exist_ok=True)
    with open(MODEL_PATH, 'wb') as f:
        pickle.dump(model, f)

    logger.info(f"Модель успешно сохранена по пути: {MODEL_PATH}")

if __name__ == "__main__":
    X, y = create_dummy_dataset()
    train_and_save_model(X, y)

