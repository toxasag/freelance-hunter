import json
import logging
from datetime import datetime, timezone
from typing import List, Dict, Any, Optional
from sqlalchemy import select
from database.connection import get_db_session
from database.models import SystemSetting

logger = logging.getLogger(__name__)


async def get_niche_corrections(limit: int = 50) -> List[Dict[str, Any]]:
    """Возвращает историю ручных исправлений рубрик фаундером для обучения."""
    async with get_db_session() as session:
        stmt = select(SystemSetting).where(SystemSetting.key == "market_niche_corrections")
        res = await session.execute(stmt)
        setting = res.scalars().first()
        if not setting or not setting.value:
            return []
        try:
            items = json.loads(setting.value)
            if isinstance(items, list):
                return items[:limit]
            return []
        except Exception:
            return []


async def save_niche_correction(
    order_id: int,
    old_niche: Optional[str],
    new_niche: str,
    comment: Optional[str],
    post_text: str,
    is_rejection: bool = False
) -> Dict[str, Any]:
    """
    Сохраняет исправление рубрики или отбраковку фаундером:
    - Запоминает текст поста, старую и новую рубрику (или факт отбраковки), и комментарий почему.
    - Используется как база Few-Shot обучения для AI-моделей.
    """
    async with get_db_session() as session:
        stmt = select(SystemSetting).where(SystemSetting.key == "market_niche_corrections")
        res = await session.execute(stmt)
        setting = res.scalars().first()

        current_list = []
        if setting and setting.value:
            try:
                current_list = json.loads(setting.value)
                if not isinstance(current_list, list):
                    current_list = []
            except Exception:
                current_list = []

        entry = {
            "id": f"corr_{order_id}_{int(datetime.now(timezone.utc).timestamp())}",
            "order_id": order_id,
            "old_niche": old_niche or "Не определена",
            "new_niche": new_niche,
            "is_rejection": is_rejection,
            "comment": (comment or "").strip(),
            "post_text": " ".join((post_text or "").split())[:350],
            "created_at": datetime.now(timezone.utc).isoformat()
        }

        # Добавляем в начало списка
        current_list.insert(0, entry)
        # Ограничиваем историю 300 записями
        current_list = current_list[:300]

        if setting:
            setting.value = json.dumps(current_list, ensure_ascii=False)
            setting.updated_at = datetime.now(timezone.utc)
        else:
            setting = SystemSetting(
                key="market_niche_corrections",
                value=json.dumps(current_list, ensure_ascii=False)
            )
            session.add(setting)

        await session.commit()
        logger.info(f"🧠 Сохранено обучающее исправление рубрики (Заказ #{order_id}): «{old_niche}» -> «{new_niche}» | Комментарий: {comment}")
        return entry


async def get_few_shot_niche_examples(limit: int = 25) -> str:
    """
    Формирует текстовый блок примеров ручных исправлений фаундером
    для подстановки в системный промпт AI-верификатора и классификатора.
    """
    corrections = await get_niche_corrections(limit=limit)
    if not corrections:
        return ""

    lines = ["РУЧНЫЕ ПРИМЕРЫ ИСПРАВЛЕНИЙ И ОТБРАКОВКИ ФАУНДЕРОМ (строго учитывай эти прецеденты при проверке заказа и определении market_niche):"]
    for idx, c in enumerate(corrections, 1):
        txt = c.get("post_text", "").replace("\n", " ")
        new_n = c.get("new_niche", "")
        old_n = c.get("old_niche", "")
        cmt = c.get("comment", "")
        is_rej = c.get("is_rejection", False) or new_n == "ОТБРАКОВАНО (НЕЦЕЛЕВОЕ)"
        if is_rej:
            cmt_part = f" | Причина отбраковки эксперта: «{cmt}»" if cmt else ""
            lines.append(f"{idx}. Текст: «{txt}» -> ОТБРАКОВАТЬ (is_real_client_order: false, ошибочно попало в «{old_n}»{cmt_part})")
        else:
            cmt_part = f" | Заметка эксперта: «{cmt}»" if cmt else ""
            lines.append(f"{idx}. Текст: «{txt}» -> Правильная рубрика: «{new_n}» (было ошибочно: «{old_n}»{cmt_part})")

    return "\n" + "\n".join(lines) + "\n"
