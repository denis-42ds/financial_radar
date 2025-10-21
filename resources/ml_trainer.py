# resources/ml_trainer.py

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
    """Генерирует фиктивный датасет с 4 признаками и бинарным целевым классом."""
    logger.info(f"Генерация фиктивного датасета ({num_samples} записей)...")

    X = np.random.rand(num_samples, 4) * 100
    probability_of_fraud = 0.1 + (X[:, 0] * 0.001) + (X[:, 3] * 0.005)
    probability_of_fraud = np.clip(probability_of_fraud, 0.01, 0.9)
    y = (np.random.rand(num_samples) < probability_of_fraud).astype(int)

    logger.info(f"Сгенерировано {np.sum(y)} мошеннических и {num_samples - np.sum(y)} немошеннических записей.")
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

