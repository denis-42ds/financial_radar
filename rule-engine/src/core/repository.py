# rule-engine/src/core/repository.py

import time
import logging
import threading
from sqlalchemy.sql import select
from typing import List, Dict, Type
from ..models.db_models import FlexibleRule
from ..services.db_service import session_scope
from .rules import Rule, ThresholdRule, PatternRule, MLRule, CompositeRule

logger = logging.getLogger(__name__)

# Словарь для маппинга 'тип правила' -> 'класс правила'
RULE_TYPE_MAPPING: Dict[str, Type[Rule]] = {
    'THRESHOLD': ThresholdRule,
    'PATTERN': PatternRule,
    'ML_MODEL': MLRule,
    'COMPOSITE': CompositeRule, 
}

class RuleRepository:
    """
    Отвечает за загрузку правил из БД и управление их кэшем.
    Поддерживает атомарное горячее обновление.
    """
    def __init__(self, reload_interval_seconds: int = 30):
        self._rules_cache: List[Rule] = []
        self._last_loaded_at: float = 0.0
        self._reload_interval = reload_interval_seconds

        # Блокировка для обеспечения атомарности обновления кэша
        self._lock = threading.Lock()

        # Первая загрузка при старте
        self.reload_rules_from_db(force=True)

        # Запуск фонового потока для периодической перезагрузки
        self._start_reloader_thread()

    def _start_reloader_thread(self):
        """Запускает фоновый поток для периодической проверки обновлений правил."""
        thread = threading.Thread(target=self._reloader_loop, daemon=True)
        thread.start()
        logger.info(f"Фоновый поток Hot Reload запущен (интервал: {self._reload_interval} сек).")

    def _reloader_loop(self):
        """Цикл проверки и перезагрузки."""
        while True:
            time.sleep(self._reload_interval)
            self.reload_rules_from_db()

    def reload_rules_from_db(self, force: bool = False):
        """
        Загружает правила из БД, если они были изменены,
        и атомарно обновляет кэш.
        """
        with session_scope() as session:
            # 1. Проверяем, есть ли более новые правила, чем в кэше
            if not force:
                max_updated = session.execute(
                    select(FlexibleRule.updated_at).order_by(FlexibleRule.updated_at.desc()).limit(1)
                ).scalar_one_or_none()

                # Если нет новых обновлений, выходим
                if max_updated and max_updated.timestamp() <= self._last_loaded_at:
                    logger.debug("Кэш правил актуален.")
                    return

            # 2. Получаем все активные правила
            db_rules = session.scalars(
                select(FlexibleRule)
                .filter(FlexibleRule.status == 'ACTIVE')
                .order_by(FlexibleRule.priority.asc())
            ).all()

            new_rules_cache: List[Rule] = []

            # 3. Создаем объекты Rule из моделей БД
            for db_rule in db_rules:
                RuleClass = RULE_TYPE_MAPPING.get(db_rule.type)
                if RuleClass:
                    try:
                        # Используем данные из БД для создания объекта Rule
                        rule_instance = RuleClass(
                            id=db_rule.id,
                            name=db_rule.name,
                            type=db_rule.type,
                            params=db_rule.params,
                            priority=db_rule.priority,
                            status=db_rule.status,
                            score=db_rule.score
                        )
                        new_rules_cache.append(rule_instance)
                    except Exception as e:
                        logger.error(f"Ошибка при создании объекта правила '{db_rule.name}': {e}", exc_info=True)
                else:
                    logger.warning(f"Неизвестный тип правила: {db_rule.type}. Пропуск.")

            # 4. Атомарное обновление кэша
            with self._lock:
                self._rules_cache = new_rules_cache
                self._last_loaded_at = time.time()
                logger.info(f"Кэш правил успешно обновлен. Загружено {len(self._rules_cache)} активных правил.")

    def get_active_rules(self) -> List[Rule]:
        """Возвращает текущий список активных правил."""
        # Возвращаем список под блокировкой, чтобы гарантировать целостность
        with self._lock:
            return self._rules_cache

    def get_active_rules_by_type(self) -> Dict[str, int]:
        """
        Подсчитывает количество активных правил, сгруппированных по их типу.
        Требуется для обновления метрик.
        """
        counts: Dict[str, int] = {}
        # Защита доступа к кэшу в многопоточной среде
        with self._lock:
            for rule in self._rules_cache:
                # Накопление счета по типу правила
                counts[rule.type] = counts.get(rule.type, 0) + 1
        return counts
