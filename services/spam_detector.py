import re
import json
import logging
from datetime import datetime, timezone
from typing import Tuple, Optional, List, Dict, Any
from sqlalchemy import select, or_
from database.connection import get_db_session
from database.models import SystemSetting, Order

logger = logging.getLogger(__name__)

# Регулярные выражения для поиска ссылок на Telegram-ботов
BOT_LINK_PATTERNS = [
    re.compile(r"t\.me\/([a-zA-Z0-9_]*bot)(?:\?[a-zA-Z0-9_=&-]+)?", re.IGNORECASE),
    re.compile(r"@([a-zA-Z0-9_]*bot)\b", re.IGNORECASE),
    re.compile(r"tg:\/\/resolve\?domain=([a-zA-Z0-9_]*bot)", re.IGNORECASE),
    re.compile(r"\b([a-zA-Z0-9_]{3,32}_bot)\b", re.IGNORECASE),
]

# Ключевые фразы, сигнализирующие о спам-воронке и боте-прокладке
BOT_SPAM_PHRASES = [
    "переходи в бота", "переходите в бота", "заходи в бота", "заходите в бота",
    "перейти в бота", "перейдите в бота",
    "все заявки в боте", "все заказы в боте", "заявки публикуем в боте",
    "заказы в нашем боте", "наш бот", "нашего бота", "подписывайся на бота",
    "подпишись на бота", "подписаться на бота", "подпишитесь на бота",
    "биржа в боте", "вся работа в боте", "бот с заказами",
    "пройдите в бота", "откликайтесь в боте", "жми старт", "команда /start",
    "бот для фрилансеров", "бот распределяет", "бот выдает заказы",
    "заявки тут:", "все проекты тут:", "канал с заказами t.me/",
    "вход через бота", "ссылка на бота", "бот по ссылке",
    "вакансия здесь размещена", "вакансия размещена:", "вакансия размещена в",
    "ссылка на вакансию в боте", "key:", "ключ доступа:", "код приглашения"
]


def check_for_bot_spam(text: str) -> Tuple[bool, str, Optional[str]]:
    """
    Проверяет, содержит ли входящий ответ заказчика ссылку на спам-бота
    или попытку увести в спам-воронку/бота-прокладку.
    Возвращает: (is_bot_spam, reason, detected_bot_target)
    """
    if not text:
        return False, "", None

    text_lower = text.lower()

    # 1. Поиск прямых ссылок или юзернеймов ботов
    for pattern in BOT_LINK_PATTERNS:
        match = pattern.search(text)
        if match:
            bot_name = match.group(1) if match.groups() else match.group(0)
            return True, f"Обнаружена ссылка на Telegram-бота: @{bot_name.lstrip('@')}", f"@{bot_name.lstrip('@')}"

    # 2. Поиск фраз-триггеров спам-воронок
    for phrase in BOT_SPAM_PHRASES:
        if phrase in text_lower:
            return True, f"Обнаружена спам-фраза прокладки: «{phrase}»", None

    return False, "", None


async def get_spammer_blacklist() -> List[Dict[str, Any]]:
    """Возвращает текущий черный список спамеров."""
    async with get_db_session() as session:
        stmt = select(SystemSetting).where(SystemSetting.key == "spammer_blacklist")
        res = await session.execute(stmt)
        setting = res.scalars().first()
        if setting and setting.value:
            try:
                data = json.loads(setting.value)
                if isinstance(data, list):
                    return data
            except Exception:
                pass
        return []


async def is_author_blacklisted(username: Optional[str], author_id: Optional[int]) -> bool:
    """
    Проверяет, находится ли автор (по username или id) в черном списке спамеров.
    С таких авторов навсегда прекращается сбор и обработка заказов.
    """
    blacklist = await get_spammer_blacklist()
    if not blacklist:
        return False

    clean_uname = username.strip().lstrip("@").lower() if username else None
    aid_str = str(author_id) if author_id else None

    for item in blacklist:
        b_uname = (item.get("username") or "").strip().lstrip("@").lower()
        b_id = str(item.get("author_id")) if item.get("author_id") else None

        if clean_uname and b_uname and clean_uname == b_uname:
            return True
        if aid_str and b_id and aid_str == b_id:
            return True

    return False


async def add_author_to_blacklist(
    username: Optional[str],
    author_id: Optional[int],
    reason: str,
    comment: Optional[str] = None,
    order_id: Optional[int] = None
) -> Dict[str, Any]:
    """Добавляет автора/заказчика в черный список спамеров."""
    clean_uname = username.strip().lstrip("@") if username else None

    async with get_db_session() as session:
        stmt = select(SystemSetting).where(SystemSetting.key == "spammer_blacklist")
        res = await session.execute(stmt)
        setting = res.scalars().first()

        current_list = []
        if setting and setting.value:
            try:
                current_list = json.loads(setting.value)
            except Exception:
                current_list = []

        # Проверяем, нет ли уже в списке
        exists = any(
            (clean_uname and (item.get("username") or "").lower() == clean_uname.lower()) or
            (author_id and str(item.get("author_id")) == str(author_id))
            for item in current_list
        )

        entry = {
            "username": clean_uname,
            "author_id": author_id,
            "reason": reason,
            "comment": comment or "",
            "order_id": order_id,
            "blocked_at": datetime.now(timezone.utc).isoformat()
        }

        if not exists:
            current_list.append(entry)

        if setting:
            setting.value = json.dumps(current_list, ensure_ascii=False)
            setting.updated_at = datetime.now(timezone.utc)
        else:
            setting = SystemSetting(
                key="spammer_blacklist",
                value=json.dumps(current_list, ensure_ascii=False)
            )
            session.add(setting)

        # Автоматически переводим ВСЕ посты этого автора в SCAM_PROCLADKA / SPAM
        conds = []
        if clean_uname:
            conds.extend([
                Order.author_username.ilike(clean_uname),
                Order.author_username.ilike(f"@{clean_uname}"),
                Order.lead_contact.ilike(clean_uname),
                Order.lead_contact.ilike(f"@{clean_uname}")
            ])
        if author_id:
            conds.append(Order.author_id == author_id)

        if conds:
            stmt_orders = select(Order).where(
                or_(*conds),
                Order.status != "SCAM_PROCLADKA"
            )
            res_orders = await session.execute(stmt_orders)
            orders_to_spam = res_orders.scalars().all()
            now_dt = datetime.now(timezone.utc)
            for o in orders_to_spam:
                o.status = "SCAM_PROCLADKA"
                o.lead_status = "SPAM"
                o.client_replied = False
                o.decision_at = now_dt
                o.score_reason = f"Автор внесен в черный список спамеров: {reason}"
            if orders_to_spam:
                logger.info(f"🚫 Автоматически перемещено {len(orders_to_spam)} заказов автора @{clean_uname or author_id} в спам")

        await session.commit()
        logger.info(f"🚫 Автор @{clean_uname or author_id} внесен в черный список спамеров: {reason}")
        return entry


async def remove_author_from_blacklist(identifier: str) -> bool:
    """Удаляет автора из черного списка по username или id."""
    clean_id = identifier.strip().lstrip("@").lower()

    async with get_db_session() as session:
        stmt = select(SystemSetting).where(SystemSetting.key == "spammer_blacklist")
        res = await session.execute(stmt)
        setting = res.scalars().first()
        if not setting or not setting.value:
            return False

        try:
            current_list = json.loads(setting.value)
        except Exception:
            return False

        new_list = [
            item for item in current_list
            if (item.get("username") or "").lower() != clean_id and str(item.get("author_id")) != clean_id
        ]

        if len(new_list) != len(current_list):
            setting.value = json.dumps(new_list, ensure_ascii=False)
            setting.updated_at = datetime.now(timezone.utc)
            await session.commit()
            logger.info(f"Снят бан со спамера {identifier}")
            return True

        return False


# =========================================================================
# ОЧЕРЕДЬ ПРОВЕРКИ ПОДОЗРИТЕЛЬНЫХ БОТ-ОТВЕТОВ (FOUNDER SPAM REVIEWS)
# =========================================================================

async def get_spam_reviews(status: Optional[str] = "pending") -> List[Dict[str, Any]]:
    """Возвращает список подозрительных бот-ответов для фаундер-ревью."""
    async with get_db_session() as session:
        stmt = select(SystemSetting).where(SystemSetting.key == "spam_reviews")
        res = await session.execute(stmt)
        setting = res.scalars().first()
        if not setting or not setting.value:
            return []

        try:
            all_reviews = json.loads(setting.value)
            if not isinstance(all_reviews, list):
                return []
            if status:
                return [r for r in all_reviews if r.get("status") == status]
            return all_reviews
        except Exception:
            return []


async def add_spam_review(
    order_id: int,
    author_username: Optional[str],
    author_id: Optional[int],
    reply_text: str,
    reason: str,
    detected_bot: Optional[str] = None,
    source_channel: Optional[str] = None
) -> Dict[str, Any]:
    """Добавляет подозрительный бот-ответ в очередь на фаундер-ревью."""
    async with get_db_session() as session:
        stmt = select(SystemSetting).where(SystemSetting.key == "spam_reviews")
        res = await session.execute(stmt)
        setting = res.scalars().first()

        reviews = []
        if setting and setting.value:
            try:
                reviews = json.loads(setting.value)
            except Exception:
                reviews = []

        # Проверяем, нет ли уже ожидающего ревью по этому заказу
        existing = next((r for r in reviews if r.get("order_id") == order_id and r.get("status") == "pending"), None)
        if existing:
            return existing

        review_entry = {
            "id": f"rev_{order_id}_{int(datetime.now(timezone.utc).timestamp())}",
            "order_id": order_id,
            "author_username": (author_username or "").strip().lstrip("@"),
            "author_id": author_id,
            "source_channel": source_channel or "",
            "reply_text": reply_text,
            "reason": reason,
            "detected_bot": detected_bot,
            "status": "pending",  # pending, confirmed_spam, rejected_spam
            "created_at": datetime.now(timezone.utc).isoformat(),
            "reviewed_at": None,
            "founder_comment": None
        }

        reviews.insert(0, review_entry)
        # Ограничиваем историю ревью последними 200 записями
        reviews = reviews[:200]

        if setting:
            setting.value = json.dumps(reviews, ensure_ascii=False)
            setting.updated_at = datetime.now(timezone.utc)
        else:
            setting = SystemSetting(
                key="spam_reviews",
                value=json.dumps(reviews, ensure_ascii=False)
            )
            session.add(setting)

        await session.commit()
        logger.warning(f"⚠️ Подозрительный бот-ответ добавлен на проверку (Заказ #{order_id}): {reason}")
        return review_entry


async def confirm_spam_review(order_id: int, comment: Optional[str] = None) -> Dict[str, Any]:
    """
    Фаундер подтверждает, что ответ является спамом / ботом-прокладкой:
    - Автор вносится в Spammer Blacklist (навсегда игнорируется).
    - Заказ помечается статусом SCAM_PROCLADKA, lead_status = SPAM, client_replied = False.
    - Статус ревью меняется на confirmed_spam.
    """
    target_review = None
    author_uname = None
    author_id = None
    reply_text = ""
    detected_bot = None
    reason = "Подтвержден спам-бот / прокладка фаундером"

    async with get_db_session() as session:
        # 1. Обновляем статус заказа
        stmt_o = select(Order).where(Order.id == order_id)
        res_o = await session.execute(stmt_o)
        order = res_o.scalars().first()
        if order:
            order.status = "SCAM_PROCLADKA"
            order.lead_status = "SPAM"
            order.client_replied = False
            order.decision_at = datetime.now(timezone.utc)
            order.score_reason = f"Спам-бот / прокладка (Подтверждено): {comment or ''}".strip()
            author_uname = order.author_username or order.lead_contact
            author_id = order.author_id
            reply_text = order.replied_message_text or ""

        # 2. Обновляем запись в spam_reviews
        stmt_s = select(SystemSetting).where(SystemSetting.key == "spam_reviews")
        res_s = await session.execute(stmt_s)
        setting = res_s.scalars().first()
        if setting and setting.value:
            try:
                reviews = json.loads(setting.value)
                for r in reviews:
                    if r.get("order_id") == order_id:
                        r["status"] = "confirmed_spam"
                        r["reviewed_at"] = datetime.now(timezone.utc).isoformat()
                        r["founder_comment"] = comment or ""
                        target_review = r
                        if not author_uname:
                            author_uname = r.get("author_username")
                        if not author_id:
                            author_id = r.get("author_id")
                        if r.get("reason"):
                            reason = r.get("reason")
                        if r.get("detected_bot"):
                            detected_bot = r.get("detected_bot")
                setting.value = json.dumps(reviews, ensure_ascii=False)
                setting.updated_at = datetime.now(timezone.utc)
            except Exception as e:
                logger.error(f"Ошибка обновления spam_reviews: {e}")

        await session.commit()

    # 3. Вносим автора в Spammer Blacklist
    if author_uname or author_id:
        await add_author_to_blacklist(
            username=author_uname,
            author_id=author_id,
            reason=reason,
            comment=comment or "Подтверждено через проверку бот-ответов",
            order_id=order_id
        )

    # 4. Если в ответе или ревью был бот, заносим и бота в черный список
    if not detected_bot and reply_text:
        _, _, detected_bot = check_for_bot_spam(reply_text)

    if detected_bot and detected_bot != author_uname:
        await add_author_to_blacklist(
            username=detected_bot,
            author_id=None,
            reason=f"Telegram-бот прокладка из заказа #{order_id}",
            comment=f"Бот из ответа автора @{author_uname or 'unknown'}",
            order_id=order_id
        )

    return {
        "success": True,
        "order_id": order_id,
        "author_username": author_uname,
        "detected_bot": detected_bot,
        "status": "confirmed_spam",
        "comment": comment
    }


async def reject_spam_review(order_id: int, comment: Optional[str] = None) -> Dict[str, Any]:
    """
    Фаундер отклоняет подозрение в спаме (ложная тревога):
    - Автор НЕ вносится в черный список.
    - Заказ восстанавливается в статус REPLIED (клиент ответил).
    - Статус ревью меняется на rejected_spam.
    """
    async with get_db_session() as session:
        # 1. Восстанавливаем заказ в статус REPLIED
        stmt_o = select(Order).where(Order.id == order_id)
        res_o = await session.execute(stmt_o)
        order = res_o.scalars().first()
        if order:
            order.status = "REPLIED"
            order.client_replied = True
            if comment:
                base = order.score_reason or ""
                order.score_reason = f"{base} [Проверено фаундером: {comment}]".strip()

        # 2. Обновляем статус в spam_reviews
        stmt_s = select(SystemSetting).where(SystemSetting.key == "spam_reviews")
        res_s = await session.execute(stmt_s)
        setting = res_s.scalars().first()
        if setting and setting.value:
            try:
                reviews = json.loads(setting.value)
                for r in reviews:
                    if r.get("order_id") == order_id:
                        r["status"] = "rejected_spam"
                        r["reviewed_at"] = datetime.now(timezone.utc).isoformat()
                        r["founder_comment"] = comment or ""
                setting.value = json.dumps(reviews, ensure_ascii=False)
                setting.updated_at = datetime.now(timezone.utc)
            except Exception as e:
                logger.error(f"Ошибка обновления spam_reviews: {e}")

        await session.commit()

    return {
        "success": True,
        "order_id": order_id,
        "status": "rejected_spam",
        "comment": comment
    }
