import io
import csv
import json
import random
import logging
from datetime import datetime, timezone
from typing import Optional, List, Dict, Any
from fastapi import APIRouter, HTTPException, Query, Body, Response, File, UploadFile, Form
from sqlalchemy import select, func, desc, delete, update, or_, and_, case, cast, String
from database.connection import get_db_session
from database.models import Order, TelegramAccount, ChannelStat, AccountDialog, DiscoveredChannel, ForwardDiscoveryRule, SystemSetting
from services.approval_notifier import notifier
from services.order_pipeline import process_incoming_message
from services.ai_service import ai_service
from services.scoring import classify_market_niche, extract_order_contact

logger = logging.getLogger(__name__)

api_router = APIRouter(prefix="/api")

ALL_AVAILABLE_NICHES = [
    "Разработка ботов",
    "Программирование & Кодинг",
    "Разработка сайтов & Web-дизайн",
    "Маркетолог",
    "Лидогенераторы",
    "SEO продвижение",
    "Контекстная реклама & Директ",
    "Таргетированная реклама",
    "Закупщик рекламы",
    "Авитологи",
    "SMM & Ведение каналов",
    "Копирайтинг & Сценарии",
    "Инфографика & Карточки WB/Ozon",
    "Менеджеры маркетплейсов",
    "Графический дизайн & Логотипы",
    "Дизайн превью & Баннеры",
    "Видеомонтаж & Reels",
    "Продюсеры онлайн-школ и запусков",
    "Project Manager в IT и агентства",
    "Ассистенты & Операторы чата"
]


async def get_active_target_niches(session) -> List[str]:
    """Возвращает список целевых ниш фаундера из системных настроек."""
    stmt = select(SystemSetting).where(SystemSetting.key == "target_niches")
    res = await session.execute(stmt)
    setting = res.scalars().first()
    if setting and setting.value:
        try:
            val = json.loads(setting.value)
            if isinstance(val, list) and val:
                valid_niches = [n for n in val if n in ALL_AVAILABLE_NICHES]
                if valid_niches:
                    return valid_niches
        except Exception:
            pass
    return list(ALL_AVAILABLE_NICHES)


def get_deduplicated_orders_subquery():
    """Возвращает скалярный подзапрос с уникальными максимальными id заказов (дедупликация, в т.ч. по контакту + началу текста)."""
    return (
        select(func.max(Order.id).label("max_id"))
        .group_by(
            case(
                (Order.lead_contact.isnot(None) & (Order.lead_contact != ""), func.lower(func.ltrim(Order.lead_contact, "@")) + ":" + func.substr(Order.clean_text, 1, 80)),
                (Order.content_hash.isnot(None) & (Order.content_hash != ""), Order.content_hash),
                (Order.author_username.isnot(None) & (Order.author_username != ""), func.lower(func.ltrim(Order.author_username, "@")) + ":" + func.substr(Order.clean_text, 1, 80)),
                else_=cast(Order.id, String)
            )
        )
        .scalar_subquery()
    )


@api_router.get("/orders/pipeline-stats")
async def get_orders_pipeline_stats():
    """Возвращает счетчики заказов по 6 этапам воронки с учетом выбранных целевых ниш и дедупликации."""
    async with get_db_session() as session:
        target_niches = await get_active_target_niches(session)
        subq_dedup = get_deduplicated_orders_subquery()
        base_cond = Order.id.in_(subq_dedup)

        # Условие: заказчику уже отправлен отклик (мы ему уже написали)
        is_sent_cond = or_(
            Order.status == "SENT",
            Order.sent_at.isnot(None),
            Order.lead_status == "CONTACTED"
        )

        # Всего (Новые - весь уникальный поток)
        total_res = await session.execute(select(func.count(Order.id)).where(base_cond))
        total_count = total_res.scalar() or 0

        # 1. Ответ (клиент ответил)
        res_replied = await session.execute(
            select(func.count(Order.id)).where(
                base_cond,
                Order.market_niche.in_(target_niches),
                or_(
                    Order.client_replied == True,
                    Order.lead_status.in_(["ANSWERED", "REPLIED", "MEETING_BOOKED", "DIALOG"])
                ),
                Order.lead_status != "SPAM",
                Order.status != "REJECTED"
            )
        )
        count_replied = res_replied.scalar() or 0

        # 2. Откликнулись (отправлен питч в ЛС)
        res_sent = await session.execute(
            select(func.count(Order.id)).where(
                base_cond,
                Order.market_niche.in_(target_niches),
                is_sent_cond,
                ~Order.status.in_(["SCAM_PROCLADKA", "REJECTED"]),
                Order.client_replied != True,
                ~Order.lead_status.in_(["ANSWERED", "REPLIED", "MEETING_BOOKED", "DIALOG", "SPAM"])
            )
        )
        count_sent = res_sent.scalar() or 0

        # 3. Спам (биржи-прокладки, нецелевой спам, отклонено)
        res_spam = await session.execute(
            select(func.count(Order.id)).where(
                base_cond,
                Order.status.in_(["SCAM_PROCLADKA", "REJECTED"])
            )
        )
        count_spam = res_spam.scalar() or 0

        # 4. Отобраны (СТРОГО выбранные целевые ниши фаундера, без тех кому уже написали)
        res_qualified = await session.execute(
            select(func.count(Order.id)).where(
                base_cond,
                Order.market_niche.in_(target_niches),
                or_(
                    Order.status.in_(["APPROVED", "QUALIFIED"]),
                    and_(
                        Order.score >= 65,
                        Order.lead_contact.isnot(None)
                    )
                ),
                ~Order.status.in_(["SENT", "SCAM_PROCLADKA", "REJECTED", "NEEDS_REVIEW", "BORDERLINE", "OUTREACH_FAILED"]),
                ~is_sent_cond,
                Order.client_replied != True,
                ~Order.lead_status.in_(["ANSWERED", "REPLIED", "MEETING_BOOKED", "DIALOG", "SPAM", "CONTACTED"])
            )
        )
        count_qualified = res_qualified.scalar() or 0

        # 5. Проверить (сомнительные заказы целевых ниш: пограничный скоринг < 65, нет контакта или статус проверки)
        res_review = await session.execute(
            select(func.count(Order.id)).where(
                base_cond,
                or_(
                    Order.market_niche.in_(target_niches),
                    Order.market_niche.is_(None),
                    Order.market_niche == "Не определена"
                ),
                or_(
                    Order.status.in_(["NEEDS_REVIEW", "BORDERLINE", "OUTREACH_FAILED", "PENDING_APPROVAL"]),
                    Order.score < 65,
                    Order.lead_contact.is_(None)
                ),
                ~Order.status.in_(["SENT", "SCAM_PROCLADKA", "REJECTED", "APPROVED", "QUALIFIED"]),
                ~is_sent_cond,
                Order.client_replied != True,
                ~Order.lead_status.in_(["ANSWERED", "REPLIED", "MEETING_BOOKED", "DIALOG", "SPAM", "CONTACTED"])
            )
        )
        count_review = res_review.scalar() or 0

        return {
            "new": total_count,
            "qualified": count_qualified,
            "review": count_review,
            "sent": count_sent,
            "replied": count_replied,
            "spam": count_spam
        }



@api_router.get("/orders")
async def get_orders(
    stage: Optional[str] = None,
    status: Optional[str] = None,
    niche: Optional[str] = None,
    search: Optional[str] = None,
    limit: int = 50,
    offset: int = 0
):
    """
    Возвращает список заказов с фильтрацией по 6 этапам воронки:
    - new: все найденные заказы
    - qualified: отобраны (высокий скоринг + ниша + контакт)
    - review: проверить (сомнения, неизвестная ниша или чек)
    - sent: отправлен отклик в ЛС
    - replied: заказчик вышел на связь
    - spam: спам и каналы-прокладки
    Всегда гарантирует дедупликацию повторяющихся офферов одного заказчика.
    """
    async with get_db_session() as session:
        subq_dedup = get_deduplicated_orders_subquery()
        stmt = select(Order).where(Order.id.in_(subq_dedup)).order_by(Order.detected_at.desc())

        target_niches = await get_active_target_niches(session)

        # Условие: заказчику уже отправлен отклик (мы ему уже написали)
        is_sent_cond = or_(
            Order.status == "SENT",
            Order.sent_at.isnot(None),
            Order.lead_status == "CONTACTED"
        )

        # Фильтр по этапу воронки
        if stage == "replied":
            replied_filter = [
                or_(
                    Order.client_replied == True,
                    Order.lead_status.in_(["ANSWERED", "REPLIED", "MEETING_BOOKED", "DIALOG"])
                ),
                Order.lead_status != "SPAM",
                Order.status != "REJECTED"
            ]
            if niche and niche != "all":
                replied_filter.append(Order.market_niche == niche)
            else:
                replied_filter.append(Order.market_niche.in_(target_niches))
            stmt = stmt.where(*replied_filter)
        elif stage == "sent":
            sent_filter = [
                is_sent_cond,
                ~Order.status.in_(["SCAM_PROCLADKA", "REJECTED"]),
                Order.client_replied != True,
                ~Order.lead_status.in_(["ANSWERED", "REPLIED", "MEETING_BOOKED", "DIALOG", "SPAM"])
            ]
            if niche and niche != "all":
                sent_filter.append(Order.market_niche == niche)
            else:
                sent_filter.append(Order.market_niche.in_(target_niches))
            stmt = stmt.where(*sent_filter)
        elif stage == "spam":
            stmt = stmt.where(
                Order.status.in_(["SCAM_PROCLADKA", "REJECTED"])
            )
        elif stage == "qualified":
            if niche and niche != "all":
                stmt = stmt.where(
                    or_(
                        Order.status.in_(["APPROVED", "QUALIFIED"]),
                        and_(
                            Order.score >= 65,
                            Order.lead_contact.isnot(None)
                        )
                    ),
                    Order.market_niche == niche,
                    ~Order.status.in_(["SENT", "SCAM_PROCLADKA", "REJECTED", "NEEDS_REVIEW", "BORDERLINE", "OUTREACH_FAILED"]),
                    ~is_sent_cond,
                    Order.client_replied != True,
                    ~Order.lead_status.in_(["ANSWERED", "REPLIED", "MEETING_BOOKED", "DIALOG", "SPAM", "CONTACTED"])
                )
            else:
                stmt = stmt.where(
                    Order.market_niche.in_(target_niches),
                    or_(
                        Order.status.in_(["APPROVED", "QUALIFIED"]),
                        and_(
                            Order.score >= 65,
                            Order.lead_contact.isnot(None)
                        )
                    ),
                    ~Order.status.in_(["SENT", "SCAM_PROCLADKA", "REJECTED", "NEEDS_REVIEW", "BORDERLINE", "OUTREACH_FAILED"]),
                    ~is_sent_cond,
                    Order.client_replied != True,
                    ~Order.lead_status.in_(["ANSWERED", "REPLIED", "MEETING_BOOKED", "DIALOG", "SPAM", "CONTACTED"])
                )
        elif stage == "review":
            review_conds = or_(
                Order.status.in_(["NEEDS_REVIEW", "BORDERLINE", "OUTREACH_FAILED", "PENDING_APPROVAL"]),
                Order.score < 65,
                Order.lead_contact.is_(None)
            )
            if niche and niche != "all":
                stmt = stmt.where(
                    review_conds,
                    Order.market_niche == niche,
                    ~Order.status.in_(["SENT", "SCAM_PROCLADKA", "REJECTED", "APPROVED", "QUALIFIED"]),
                    ~is_sent_cond,
                    Order.client_replied != True,
                    ~Order.lead_status.in_(["ANSWERED", "REPLIED", "MEETING_BOOKED", "DIALOG", "SPAM", "CONTACTED"])
                )
            else:
                stmt = stmt.where(
                    or_(
                        Order.market_niche.in_(target_niches),
                        Order.market_niche.is_(None),
                        Order.market_niche == "Не определена"
                    ),
                    review_conds,
                    ~Order.status.in_(["SENT", "SCAM_PROCLADKA", "REJECTED", "APPROVED", "QUALIFIED"]),
                    ~is_sent_cond,
                    Order.client_replied != True,
                    ~Order.lead_status.in_(["ANSWERED", "REPLIED", "MEETING_BOOKED", "DIALOG", "SPAM", "CONTACTED"])
                )
        elif stage == "new":
            # Весь поток входящих
            pass
        elif status:
            stmt = stmt.where(Order.status == status)

        # Фильтр по нише для остальных стадий (new, spam)
        if niche and niche != "all" and stage not in ["qualified", "review", "sent", "replied"]:
            stmt = stmt.where(Order.market_niche == niche)

        # Поиск по тексту, контакту или номеру ID
        if search and search.strip():
            raw_s = search.strip().lstrip("#")
            q = f"%{search.strip()}%"
            conds = [
                Order.clean_text.ilike(q),
                Order.author_username.ilike(q),
                Order.lead_contact.ilike(q),
                Order.source_channel.ilike(q)
            ]
            if raw_s.isdigit():
                conds.append(Order.id == int(raw_s))
            stmt = stmt.where(or_(*conds))

        stmt = stmt.offset(offset).limit(limit)
        res = await session.execute(stmt)
        orders = res.scalars().all()
        return [o.to_dict() for o in orders]


@api_router.post("/orders/{order_id}/stage")
async def update_order_stage(
    order_id: int,
    payload: Dict[str, Any] = Body(default={})
):
    """
    Перемещение заказа между этапами воронки (Отобраны, Проверить, Спам, Новые, Ответ).
    """
    target_stage = payload.get("target_stage")
    niche = payload.get("market_niche")
    contact = payload.get("lead_contact")

    async with get_db_session() as session:
        stmt = select(Order).where(Order.id == order_id)
        res = await session.execute(stmt)
        order = res.scalars().first()
        if not order:
            raise HTTPException(status_code=404, detail="Заказ не найден")

        if niche:
            order.market_niche = niche
        if contact:
            order.lead_contact = contact

        now = datetime.now(timezone.utc)
        if target_stage == "qualified":
            order.status = "APPROVED"
            order.decision_at = now
        elif target_stage == "review":
            order.status = "NEEDS_REVIEW"
            order.decision_at = now
        elif target_stage == "spam":
            reject_comment = (payload.get("comment") or payload.get("reason") or "").strip()
            blacklist_author = payload.get("blacklist_author", True)
            train_ai = payload.get("train_ai", bool(reject_comment))
            old_niche = order.market_niche
            raw_text_for_ai = order.raw_text or ""

            order.status = "REJECTED"
            order.lead_status = "SPAM"
            order.client_replied = False
            order.decision_at = now
            order.score_reason = reject_comment or "Отклонено пользователем вручную"

            if train_ai:
                try:
                    from services.niche_learning import save_niche_correction
                    await save_niche_correction(
                        order_id=order.id,
                        old_niche=old_niche,
                        new_niche="ОТБРАКОВАНО (НЕЦЕЛЕВОЕ)",
                        comment=reject_comment or "Нерелевантное объявление",
                        post_text=raw_text_for_ai,
                        is_rejection=True
                    )
                except Exception as e_learn:
                    logger.warning(f"Ошибка сохранения обучающего примера отбраковки: {e_learn}")

            if blacklist_author and (order.author_username or order.lead_contact or order.author_id):
                try:
                    from services.spam_detector import add_author_to_blacklist, confirm_spam_review
                    uname = order.author_username or order.lead_contact
                    await add_author_to_blacklist(
                        username=uname,
                        author_id=order.author_id,
                        reason=order.score_reason,
                        order_id=order.id
                    )
                    await confirm_spam_review(order.id, comment=order.score_reason)
                except Exception as e:
                    logger.warning(f"Ошибка автодобавления в blacklist: {e}")
        elif target_stage == "new":
            order.status = "NEW"
            order.client_replied = False
        elif target_stage == "sent":
            order.status = "SENT"
            order.lead_status = "CONTACTED"
            order.sent_at = now
            if payload.get("pitch"):
                order.sent_pitch = payload.get("pitch")
            elif not order.sent_pitch and order.proposed_pitch:
                order.sent_pitch = order.proposed_pitch

            # Синхронизируем все дубликаты и другие посты того же автора
            partner_conds = []
            if order.author_username:
                partner_conds.append(Order.author_username == order.author_username)
            if order.lead_contact:
                partner_conds.append(Order.lead_contact == order.lead_contact)
            if order.author_id and order.author_id > 0:
                partner_conds.append(Order.author_id == order.author_id)
            if partner_conds:
                stmt_other = select(Order).where(
                    or_(*partner_conds),
                    Order.id != order.id,
                    ~Order.status.in_(["SENT", "REPLIED", "SCAM_PROCLADKA", "REJECTED"])
                )
                other_orders = (await session.execute(stmt_other)).scalars().all()
                for o_other in other_orders:
                    o_other.status = "SENT"
                    o_other.lead_status = "CONTACTED"
                    o_other.sent_at = now
                    if not o_other.sent_pitch:
                        o_other.sent_pitch = order.sent_pitch or o_other.proposed_pitch
        elif target_stage == "replied":
            order.client_replied = True
            order.lead_status = "ANSWERED"
            order.replied_at = now
            if payload.get("reply_text"):
                order.replied_message_text = payload.get("reply_text")

        await session.commit()
        order_dict = order.to_dict()

    await notifier.broadcast_ws("ORDER_STAGE_CHANGED", order_dict)
    return {"success": True, "order": order_dict}


@api_router.post("/orders/{order_id}/simulate-reply")
async def simulate_order_reply(
    order_id: int,
    payload: Dict[str, Any] = Body(default={})
):
    """
    Симулирует реальный ответ заказчика в ЛС для живой проверки колонки «Ответ» и просмотра диалога.
    """
    reply_text = payload.get(
        "reply_text",
        "Здравствуйте! Увидел ваш отклик, интересное предложение. Какая стоимость и сроки реализации?"
    )

    async with get_db_session() as session:
        stmt = select(Order).where(Order.id == order_id)
        res = await session.execute(stmt)
        order = res.scalars().first()
        if not order:
            raise HTTPException(status_code=404, detail="Заказ не найден")

        order.client_replied = True
        order.lead_status = "ANSWERED"
        order.replied_at = datetime.now(timezone.utc)
        order.replied_message_text = reply_text
        if not order.sent_pitch:
            order.sent_pitch = order.proposed_pitch or "Привет! Готов быстро и надежно реализовать твой проект на Python."
        if order.status not in ["SENT", "APPROVED"]:
            order.status = "SENT"

        await session.commit()
        order_dict = order.to_dict()

    await notifier.broadcast_ws("ORDER_REPLIED", order_dict)
    return {"success": True, "order": order_dict}


@api_router.get("/orders/{order_id}/dialog")
async def get_order_dialog(order_id: int):
    """
    Возвращает полную историю и контекст диалога с заказчиком для модального окна.
    """
    async with get_db_session() as session:
        stmt = select(Order).where(Order.id == order_id)
        res = await session.execute(stmt)
        order = res.scalars().first()
        if not order:
            raise HTTPException(status_code=404, detail="Заказ не найден")

        contact = order.lead_contact or (f"@{order.author_username}" if order.author_username else None)
        if not contact and order.author_id and order.author_id > 0:
            contact = f"id:{order.author_id}"

        tg_url = None
        if contact:
            if contact.startswith("id:"):
                tg_url = f"tg://user?id={contact[3:]}"
            else:
                tg_url = f"https://t.me/{contact.lstrip('@')}"
        elif order.post_url:
            tg_url = order.post_url

        # Ищем информацию об отправлявшем аккаунте
        sender_phone = None
        if order.assigned_account_id:
            res_acc = await session.execute(
                select(TelegramAccount).where(TelegramAccount.id == order.assigned_account_id)
            )
            acc = res_acc.scalars().first()
            if acc:
                sender_phone = acc.phone or acc.username

        return {
            "order_id": order.id,
            "source_channel": order.source_channel,
            "donor_channel_title": order.donor_channel_title,
            "market_niche": order.market_niche or classify_market_niche(order.clean_text),
            "clean_text": order.clean_text,
            "budget_raw": order.budget_raw or "Договорная",
            "score": order.score,
            "lead_contact": contact,
            "telegram_url": tg_url,
            "sent_pitch": order.sent_pitch or order.proposed_pitch,
            "sent_at": order.sent_at.isoformat() if order.sent_at else None,
            "client_replied": order.client_replied,
            "replied_at": order.replied_at.isoformat() if order.replied_at else None,
            "replied_message_text": order.replied_message_text or "Заказчик пока не ответил. Ожидаем ответное сообщение...",
            "lead_status": order.lead_status or "NEW",
            "sender_account": sender_phone or "Пул аутрич-аккаунтов"
        }


@api_router.post("/orders/{order_id}/lead-status")
async def update_lead_status(
    order_id: int,
    payload: Dict[str, Any] = Body(default={})
):
    """
    Обновляет статус лида в воронке (ANSWERED, MEETING_BOOKED, WON, LOST, SPAM).
    """
    new_status = payload.get("lead_status", "ANSWERED")
    async with get_db_session() as session:
        stmt = select(Order).where(Order.id == order_id)
        res = await session.execute(stmt)
        order = res.scalars().first()
        if not order:
            raise HTTPException(status_code=404, detail="Заказ не найден")

        order.lead_status = new_status
        if new_status == "SPAM":
            order.status = "SCAM_PROCLADKA"
            order.client_replied = False
            order.decision_at = datetime.now(timezone.utc)
            order.score_reason = "Спам-бот в ответе (отклонено фаундером)"
            
        await session.commit()
        order_dict = order.to_dict()

    if new_status == "SPAM":
        try:
            from services.spam_detector import confirm_spam_review
            await confirm_spam_review(order_id, comment="Помечен как спам из карточки лида")
        except Exception as e:
            logger.warning(f"Ошибка подтверждения спам-ревью: {e}")

    await notifier.broadcast_ws("LEAD_STATUS_UPDATED", order_dict)
    await notifier.broadcast_ws("ORDER_STAGE_CHANGED", order_dict)
    return {"success": True, "lead_status": new_status, "order": order_dict}


@api_router.post("/orders/{order_id}/mark-spam-bot")
async def mark_order_spam_bot_endpoint(
    order_id: int,
    payload: Dict[str, Any] = Body(default={})
):
    """
    Помечает заказ/диалог как спам / бота-прокладку:
    - Статус заказа становится SCAM_PROCLADKA, lead_status = 'SPAM', client_replied = False.
    - Автор и найденный Telegram-бот заносятся в Spammer Blacklist.
    - ВСЕ остальные посты/заказы этого автора в БД сразу перемещаются в спам.
    - Заказ исключается из вкладки «Диалоги» («Ответ») и перемещается в «Спам».
    - Оповещение по WebSocket.
    """
    from services.spam_detector import confirm_spam_review, add_author_to_blacklist, check_for_bot_spam
    comment = payload.get("reason") or payload.get("comment") or "Спам-бот в ответе"

    author_username = None
    lead_contact = None
    author_id = None
    reply_text = ""
    clean_text_val = ""

    async with get_db_session() as session:
        stmt = select(Order).where(Order.id == order_id)
        res = await session.execute(stmt)
        order = res.scalars().first()
        if not order:
            raise HTTPException(status_code=404, detail="Заказ не найден")

        now = datetime.now(timezone.utc)
        order.status = "SCAM_PROCLADKA"
        order.lead_status = "SPAM"
        order.client_replied = False
        order.decision_at = now
        order.score_reason = f"Спам-бот в ответе: {comment}"

        author_username = order.author_username
        lead_contact = order.lead_contact
        author_id = order.author_id
        reply_text = order.replied_message_text or ""
        clean_text_val = order.clean_text or ""

        await session.commit()
        order_dict = order.to_dict()

    # 1. Вносим автора в Spammer Blacklist
    blocked_entities = []
    if author_username:
        clean_u = author_username.strip().lstrip("@")
        await add_author_to_blacklist(
            username=clean_u,
            author_id=author_id,
            reason=f"Спам-диалог #{order_id}: {comment}",
            comment=reply_text[:150] or "Спам-бот в ответе",
            order_id=order_id
        )
        blocked_entities.append(f"@{clean_u}")

    if lead_contact:
        clean_c = lead_contact.strip().lstrip("@")
        if not author_username or clean_c.lower() != author_username.strip().lstrip("@").lower():
            await add_author_to_blacklist(
                username=clean_c,
                author_id=author_id,
                reason=f"Спам-диалог #{order_id}: {comment}",
                comment=reply_text[:150] or "Спам-бот в ответе",
                order_id=order_id
            )
            blocked_entities.append(f"@{clean_c}")

    # 2. Проверяем текст на наличие Telegram-ботов (@..._bot) и вносим их в blacklist
    _, _, detected_bot = check_for_bot_spam(f"{reply_text}\n{clean_text_val}")
    if detected_bot:
        clean_bot = detected_bot.strip().lstrip("@")
        if clean_bot.lower() not in [e.lstrip("@").lower() for e in blocked_entities]:
            await add_author_to_blacklist(
                username=clean_bot,
                author_id=None,
                reason=f"Telegram-бот прокладка из диалога #{order_id}",
                comment=f"Бот из ответа автора @{author_username or lead_contact or 'unknown'}",
                order_id=order_id
            )
            blocked_entities.append(f"@{clean_bot}")
        try:
            from services.deduplication import KNOWN_BOT_USERNAMES
            KNOWN_BOT_USERNAMES.add(clean_bot.lower())
        except Exception as e:
            logger.warning(f"Ошибка добавления бота в KNOWN_BOT_USERNAMES: {e}")

    # 3. Массово переводим ВСЕ остальные посты/заказы этого автора в SCAM_PROCLADKA
    other_conditions = []
    if author_username:
        cu = author_username.strip().lstrip("@")
        other_conditions.extend([
            Order.author_username.ilike(cu),
            Order.author_username.ilike(f"@{cu}"),
            Order.lead_contact.ilike(cu),
            Order.lead_contact.ilike(f"@{cu}")
        ])
    if lead_contact:
        cc = lead_contact.strip().lstrip("@")
        other_conditions.extend([
            Order.author_username.ilike(cc),
            Order.author_username.ilike(f"@{cc}"),
            Order.lead_contact.ilike(cc),
            Order.lead_contact.ilike(f"@{cc}")
        ])
    if author_id:
        other_conditions.append(Order.author_id == author_id)

    updated_other_count = 0
    if other_conditions:
        async with get_db_session() as session:
            stmt_other = select(Order).where(
                or_(*other_conditions),
                Order.id != order_id
            )
            res_other = await session.execute(stmt_other)
            other_orders = res_other.scalars().all()
            now_dt = datetime.now(timezone.utc)
            for other_o in other_orders:
                other_o.status = "SCAM_PROCLADKA"
                other_o.lead_status = "SPAM"
                other_o.client_replied = False
                other_o.decision_at = now_dt
                other_o.score_reason = f"Автор @{author_username or lead_contact or 'спамер'} внесен в черный список спамеров"
            if other_orders:
                updated_other_count = len(other_orders)
                await session.commit()
                logger.info(f"🚫 Автоматически перемещено в спам {updated_other_count} других постов автора @{author_username or lead_contact}")

    # 4. Подтверждаем ревью, если было
    try:
        review_result = await confirm_spam_review(order_id, comment=comment)
    except Exception as e:
        logger.error(f"Ошибка вызова confirm_spam_review: {e}")
        review_result = {"success": True, "error": str(e)}

    await notifier.broadcast_ws("ORDER_STAGE_CHANGED", order_dict)
    await notifier.broadcast_ws("SPAM_BOT_CONFIRMED", {
        "order_id": order_id,
        "author": author_username or lead_contact,
        "blocked_entities": blocked_entities,
        "updated_other_orders": updated_other_count
    })

    return {
        "success": True,
        "order_id": order_id,
        "author": author_username or lead_contact,
        "blocked_entities": blocked_entities,
        "updated_other_orders": updated_other_count,
        "message": f"Диалог #{order_id} отправлен в спам, автор {', '.join(blocked_entities)} заблокирован навсегда (обновлено {updated_other_count} связанных заказов)",
        "result": review_result,
        "order": order_dict
    }


@api_router.post("/orders/{order_id}/approve")
async def approve_order(
    order_id: int,
    payload: Dict[str, Any] = Body(default={})
):
    """Одобрение заказа фаундером и запуск отклика через аутрич-аккаунт."""
    custom_pitch = payload.get("pitch")
    res = await notifier.approve_order(order_id, custom_pitch=custom_pitch)
    if not res.get("success"):
        raise HTTPException(status_code=400, detail=res.get("error"))
    return res


@api_router.post("/orders/{order_id}/reject")
async def reject_order(order_id: int):
    """Отклонение заказа фаундером."""
    res = await notifier.reject_order(order_id)
    if not res.get("success"):
        raise HTTPException(status_code=400, detail=res.get("error"))
    return res


@api_router.get("/reports/funnel")
async def get_funnel_report():
    """Сквозная аналитика: конверсионная воронка и соблюдение SLA 5 минут."""
    async with get_db_session() as session:
        # Всего постов
        res_total = await session.execute(select(func.count(Order.id)))
        total_detected = res_total.scalar() or 0

        # Спам-прокладки
        res_scam = await session.execute(select(func.count(Order.id)).where(Order.status == "SCAM_PROCLADKA"))
        scam_count = res_scam.scalar() or 0

        # На утверждении
        res_pending = await session.execute(select(func.count(Order.id)).where(Order.status == "PENDING_APPROVAL"))
        pending_count = res_pending.scalar() or 0

        # Одобрено / отправлено
        res_sent = await session.execute(select(func.count(Order.id)).where(Order.status == "SENT"))
        sent_count = res_sent.scalar() or 0

        # Просрочено по SLA 5 минут
        res_expired = await session.execute(select(func.count(Order.id)).where(Order.status == "EXPIRED"))
        expired_count = res_expired.scalar() or 0

        # Отклонено
        res_rejected = await session.execute(select(func.count(Order.id)).where(Order.status == "REJECTED"))
        rejected_count = res_rejected.scalar() or 0

        # Ответы заказчиков (лиды)
        res_replied = await session.execute(select(func.count(Order.id)).where(Order.client_replied == True))
        replied_count = res_replied.scalar() or 0

        # Метрики скорости отклика (SLA)
        res_avg_time = await session.execute(
            select(func.avg(Order.response_time_seconds)).where(Order.response_time_seconds.isnot(None))
        )
        avg_response_time = round(res_avg_time.scalar() or 0.0, 1)

        # Процент в рамках SLA <= 300 секунд
        res_sla_ok = await session.execute(
            select(func.count(Order.id)).where(Order.response_time_seconds <= 300.0)
        )
        sla_ok_count = res_sla_ok.scalar() or 0
        sla_compliance_rate = round((sla_ok_count / max(1, sent_count)) * 100, 1) if sent_count > 0 else 100.0

        # Самый быстрый отклик
        res_fastest = await session.execute(
            select(func.min(Order.response_time_seconds)).where(
                Order.response_time_seconds.isnot(None),
                Order.response_time_seconds > 0
            )
        )
        fastest_response_seconds = round(res_fastest.scalar() or 0.0, 1)

        return {
            "funnel": {
                "detected": total_detected,
                "passed_filters": total_detected - scam_count,
                "pending_approval": pending_count,
                "sent_outreach": sent_count,
                "replied_leads": replied_count,
                "rejected": rejected_count,
                "sla_expired": expired_count
            },
            "sla_metrics": {
                "target_seconds": 300,
                "avg_response_seconds": avg_response_time,
                "sla_compliance_percentage": sla_compliance_rate,
                "fastest_response_seconds": fastest_response_seconds
            }
        }


@api_router.get("/reports/channels")
async def get_channels_report():
    """Статистика каналов-источников: качество лидов и спам-рейт."""
    async with get_db_session() as session:
        from sqlalchemy import text
        # Актуализируем число конверсий (ответов) из реальных заказов
        await session.execute(text("""
            UPDATE channel_stats
            SET replies_converted = (
                SELECT COUNT(*)
                FROM orders
                WHERE (orders.source_channel = channel_stats.channel_name 
                    OR orders.source_channel = '@' || channel_stats.channel_name)
                  AND orders.client_replied = 1
            )
        """))
        await session.commit()

        stmt = select(ChannelStat).order_by(
            ChannelStat.replies_converted.desc(),
            ChannelStat.high_score_orders.desc(),
            ChannelStat.total_posts.desc()
        ).limit(20)
        res = await session.execute(stmt)
        channels = res.scalars().all()
        return [c.to_dict() for c in channels]


@api_router.get("/reports/outreach")
async def get_outreach_report(period: Optional[str] = "today"):
    """
    Детальная продуктовая аналитика аутрича и рассылок:
    - Сводка (KPI): всего отправлено, сегодня по МСК, ответов получено, конверсия % в диалог.
    - Почасовая динамика за сегодня (24 часа, UTC+3 МСК).
    - Разбивка по аккаунтам рассылки: отправлено сегодня, всего за период, ответов, конверсия.
    - Лента последних 30 откликов со статусом доставки и ответов.
    """
    from datetime import timedelta
    from config import settings

    async with get_db_session() as session:
        target_niches = await get_active_target_niches(session)
        now_utc = datetime.now(timezone.utc)
        now_msk = now_utc + timedelta(hours=3)
        today_start_msk = now_msk.replace(hour=0, minute=0, second=0, microsecond=0)
        today_start_utc = today_start_msk - timedelta(hours=3)

        is_sent_cond = or_(
            Order.status == "SENT",
            Order.sent_at.isnot(None),
            Order.lead_status == "CONTACTED"
        )
        base_niche_cond = Order.market_niche.in_(target_niches) if target_niches else True

        # 1. Сводные метрики
        res_total_sent = await session.execute(
            select(func.count(Order.id)).where(
                base_niche_cond,
                is_sent_cond,
                ~Order.status.in_(["SCAM_PROCLADKA", "REJECTED"])
            )
        )
        total_sent = res_total_sent.scalar() or 0

        res_today_sent = await session.execute(
            select(func.count(Order.id)).where(
                base_niche_cond,
                is_sent_cond,
                Order.sent_at >= today_start_utc.replace(tzinfo=None),
                ~Order.status.in_(["SCAM_PROCLADKA", "REJECTED"])
            )
        )
        sent_today = res_today_sent.scalar() or 0

        res_total_replied = await session.execute(
            select(func.count(Order.id)).where(
                base_niche_cond,
                or_(
                    Order.client_replied == True,
                    Order.lead_status.in_(["ANSWERED", "REPLIED", "MEETING_BOOKED", "DIALOG"])
                ),
                Order.lead_status != "SPAM",
                Order.status != "REJECTED"
            )
        )
        total_replied = res_total_replied.scalar() or 0

        res_today_replied = await session.execute(
            select(func.count(Order.id)).where(
                base_niche_cond,
                or_(
                    Order.client_replied == True,
                    Order.lead_status.in_(["ANSWERED", "REPLIED", "MEETING_BOOKED", "DIALOG"])
                ),
                Order.replied_at >= today_start_utc.replace(tzinfo=None),
                Order.lead_status != "SPAM",
                Order.status != "REJECTED"
            )
        )
        replied_today = res_today_replied.scalar() or 0

        conversion_rate = round((total_replied / max(1, total_sent)) * 100, 1) if total_sent > 0 else 0.0

        # Аккаунты аутрича
        from services.outreach_pool import outreach_manager
        await outreach_manager.reset_daily_limits_if_needed(session)
        res_accs = await session.execute(select(TelegramAccount).order_by(TelegramAccount.id.asc()))
        all_accounts = res_accs.scalars().all()
        outreach_accs = [a for a in all_accounts if a.role == "OUTREACH"]
        active_outreach_count = sum(1 for a in outreach_accs if a.status == "ACTIVE")
        daily_limit_sum = sum(settings.outreach_daily_limit for _ in outreach_accs)
        sent_today_sum = sum((a.messages_sent_today or 0) for a in outreach_accs)

        # 2. Почасовая динамика за сегодня (по МСК = UTC+3)
        res_sent_orders_today = await session.execute(
            select(Order.sent_at).where(
                base_niche_cond,
                is_sent_cond,
                Order.sent_at >= today_start_utc.replace(tzinfo=None),
                ~Order.status.in_(["SCAM_PROCLADKA", "REJECTED"])
            )
        )
        sent_dts = res_sent_orders_today.scalars().all()

        res_replied_orders_today = await session.execute(
            select(Order.replied_at).where(
                base_niche_cond,
                Order.client_replied == True,
                Order.replied_at >= today_start_utc.replace(tzinfo=None),
                Order.lead_status != "SPAM",
                Order.status != "REJECTED"
            )
        )
        replied_dts = res_replied_orders_today.scalars().all()

        hourly_sent = {h: 0 for h in range(24)}
        for dt in sent_dts:
            if dt:
                dt_msk = dt + timedelta(hours=3)
                hourly_sent[dt_msk.hour] = hourly_sent.get(dt_msk.hour, 0) + 1

        hourly_replied = {h: 0 for h in range(24)}
        for dt in replied_dts:
            if dt:
                dt_msk = dt + timedelta(hours=3)
                hourly_replied[dt_msk.hour] = hourly_replied.get(dt_msk.hour, 0) + 1

        hourly_data = [
            {
                "hour": f"{h:02d}:00",
                "sent": hourly_sent[h],
                "replied": hourly_replied[h]
            }
            for h in range(24)
        ]

        # 3. Разбивка по аккаунтам
        by_account = []
        for acc in outreach_accs:
            res_acc_sent = await session.execute(
                select(func.count(Order.id)).where(
                    base_niche_cond,
                    Order.assigned_account_id == acc.id,
                    is_sent_cond,
                    ~Order.status.in_(["SCAM_PROCLADKA", "REJECTED"])
                )
            )
            acc_sent_total = res_acc_sent.scalar() or 0

            res_acc_replied = await session.execute(
                select(func.count(Order.id)).where(
                    base_niche_cond,
                    Order.assigned_account_id == acc.id,
                    or_(Order.client_replied == True, Order.lead_status.in_(["ANSWERED", "REPLIED", "MEETING_BOOKED", "DIALOG"])),
                    Order.lead_status != "SPAM",
                    Order.status != "REJECTED"
                )
            )
            acc_replied_total = res_acc_replied.scalar() or 0
            acc_conv = round((acc_replied_total / max(1, acc_sent_total)) * 100, 1) if acc_sent_total > 0 else 0.0

            by_account.append({
                "account_id": acc.id,
                "phone": acc.phone,
                "username": acc.username,
                "role": acc.role,
                "status": acc.status,
                "sent_today": acc.messages_sent_today or 0,
                "daily_limit": settings.outreach_daily_limit,
                "total_sent": acc_sent_total,
                "replies_count": acc_replied_total,
                "conversion_rate": acc_conv
            })

        # Исторические заказы до коммита d8ced8b (assigned_account_id IS NULL)
        res_unassigned = await session.execute(
            select(func.count(Order.id)).where(
                base_niche_cond,
                Order.assigned_account_id.is_(None),
                is_sent_cond,
                ~Order.status.in_(["SCAM_PROCLADKA", "REJECTED"])
            )
        )
        unassigned_count = res_unassigned.scalar() or 0
        if unassigned_count > 0:
            by_account.append({
                "account_id": 0,
                "phone": "Пул OUTREACH (архив)",
                "username": "archive_pool",
                "role": "OUTREACH",
                "status": "ACTIVE",
                "sent_today": 0,
                "daily_limit": 0,
                "total_sent": unassigned_count,
                "replies_count": 0,
                "conversion_rate": 0.0
            })

        # 4. Лента последних 30 откликов
        res_feed = await session.execute(
            select(Order).where(
                base_niche_cond,
                is_sent_cond,
                ~Order.status.in_(["SCAM_PROCLADKA", "REJECTED"])
            ).order_by(Order.sent_at.desc().nullslast(), Order.id.desc()).limit(30)
        )
        feed_orders = res_feed.scalars().all()
        recent_feed = []
        for o in feed_orders:
            sent_msk_str = None
            if o.sent_at:
                dt_msk = o.sent_at + timedelta(hours=3)
                sent_msk_str = dt_msk.strftime("%d.%m %H:%M")
            recent_feed.append({
                "id": o.id,
                "market_niche": o.market_niche or "Не определена",
                "author_username": o.author_username,
                "lead_contact": o.lead_contact,
                "assigned_account_id": o.assigned_account_id,
                "assigned_account_name": o.assigned_account_name or "Пул OUTREACH",
                "sent_at_msk": sent_msk_str,
                "sent_pitch": o.sent_pitch,
                "client_replied": bool(o.client_replied),
                "lead_status": o.lead_status or "CONTACTED",
                "outreach_error": o.outreach_error
            })

        return {
            "summary": {
                "total_sent": total_sent,
                "sent_today": sent_today,
                "total_replied": total_replied,
                "replied_today": replied_today,
                "conversion_rate": conversion_rate,
                "active_outreach_accounts": active_outreach_count,
                "daily_limit_sum": daily_limit_sum,
                "sent_today_sum": sent_today_sum
            },
            "hourly_today": hourly_data,
            "by_account": by_account,
            "recent_feed": recent_feed
        }


@api_router.get("/accounts")
async def get_accounts():
    """Состояние пула Telegram-аккаунтов."""
    async with get_db_session() as session:
        from services.outreach_pool import outreach_manager
        await outreach_manager.reset_daily_limits_if_needed(session)
        stmt = select(TelegramAccount).order_by(TelegramAccount.id.asc())
        res = await session.execute(stmt)
        accounts = res.scalars().all()
        return [a.to_dict() for a in accounts]


@api_router.post("/accounts/{account_id}/role")
async def update_account_role(account_id: int, payload: Dict[str, Any] = Body(...)):
    """
    Изменяет роль аккаунта:
    - HARVESTER (сборщик вакансий: только чтение/мониторинг, отправка неконтактам заблокирована)
    - SCOUT (разведчик каналов: поиск пересылок из ботов и чатов)
    - OUTREACH (отправка откликов заказчикам с лимитом <= 10 сообщений/день)
    """
    new_role = payload.get("role", "HARVESTER").upper()
    if new_role not in ["HARVESTER", "SCOUT", "OUTREACH"]:
        raise HTTPException(status_code=400, detail="Недопустимая роль. Допустимы: HARVESTER, SCOUT, OUTREACH")

    async with get_db_session() as session:
        stmt = select(TelegramAccount).where(TelegramAccount.id == account_id)
        res = await session.execute(stmt)
        account = res.scalars().first()
        if not account:
            raise HTTPException(status_code=404, detail="Аккаунт не найден")

        account.role = new_role
        await session.commit()
        acc_dict = account.to_dict()

    if new_role == "OUTREACH":
        try:
            import asyncio
            from services.profile_branding import get_branding_template, apply_branding_to_account
            tpl = await get_branding_template()
            if tpl.get("auto_apply_on_add", True):
                asyncio.create_task(apply_branding_to_account(account_id))
        except Exception as e:
            pass

    return acc_dict


@api_router.delete("/accounts/{account_id}")
async def delete_account(account_id: int):
    """Полное удаление аккаунта и связанных диалогов из системы."""
    async with get_db_session() as session:
        stmt = select(TelegramAccount).where(TelegramAccount.id == account_id)
        res = await session.execute(stmt)
        account = res.scalars().first()
        if not account:
            raise HTTPException(status_code=404, detail="Аккаунт не найден")

        phone_num = account.phone
        username = account.username
        # Удаляем привязанные диалоги
        await session.execute(delete(AccountDialog).where(AccountDialog.account_id == account_id))
        # Удаляем аккаунт
        await session.delete(account)
        await session.commit()
        return {"success": True, "message": f"Аккаунт {username or phone_num} успешно удален"}


@api_router.post("/accounts/{account_id}/toggle")
async def toggle_account_status(account_id: int):
    """Включение или отключение активности аккаунта (ACTIVE <-> DISABLED)."""
    async with get_db_session() as session:
        stmt = select(TelegramAccount).where(TelegramAccount.id == account_id)
        res = await session.execute(stmt)
        account = res.scalars().first()
        if not account:
            raise HTTPException(status_code=404, detail="Аккаунт не найден")

        account.status = "DISABLED" if account.status == "ACTIVE" else "ACTIVE"
        await session.commit()
        return account.to_dict()


@api_router.post("/accounts/cleanup-tests")
async def cleanup_test_accounts():
    """Удаляет все автогенерированные тестовые аккаунты, сохраняя боевые."""
    async with get_db_session() as session:
        stmt = select(TelegramAccount).where(
            (TelegramAccount.phone.like("+7999%")) |
            (TelegramAccount.username.in_(["test_harvester", "qr_authenticated_user"])) |
            (TelegramAccount.username.like("outreach_%"))
        )
        res = await session.execute(stmt)
        test_accs = res.scalars().all()
        count = len(test_accs)
        for acc in test_accs:
            await session.execute(delete(AccountDialog).where(AccountDialog.account_id == acc.id))
            await session.delete(acc)
        await session.commit()
        return {"success": True, "deleted_count": count, "message": f"Удалено {count} тестовых аккаунтов"}



@api_router.post("/simulate")
async def simulate_incoming_order(payload: Dict[str, Any] = Body(default={})):
    """
    Симулятор входящего поста для живой проверки конвейера и таймера SLA.
    """
    scenario = payload.get("scenario", "underpriced")
    
    if scenario == "underpriced":
        text = "Срочно! Нужно разработать аналог Telegram за 5000 рублей на Python. Пишите в ЛС."
        channel = "@freelance_feed"
        user = "alex_innovator"
    elif scenario == "telethon_scraping":
        text = "Ищем спеца по Telethon. Нужен быстрый парсер каналов с ротацией аккаунтов и антибаном. Бюджет 45 000 руб."
        channel = "@python_jobs_ru"
        user = "denis_founder"
    elif scenario == "scam":
        text = "Все новые заказы переехали в закрытый канал! Для отклика перейдите в бота @scam_bot?start=ref99"
        channel = "@free_orders_trash"
        user = "bot_spammer"
    else:
        text = payload.get("text", "Нужен Telegram бот для приема заявок. Бюджет 20к руб.")
        channel = payload.get("channel", "@tg_work")
        user = payload.get("user", "client_unknown")

    order = await process_incoming_message(
        source_channel=channel,
        raw_text=text,
        author_username=user,
        author_id=random.randint(10000000, 99999999)
    )
    return order


# ==========================================
# ЭНДПОИНТЫ АВТОРИЗАЦИИ АККАУНТОВ (TELETHON)
# ==========================================

from services.telegram_auth import (
    telegram_auth,
    save_api_credentials_to_env,
    reset_api_credentials_in_env
)
from config import settings
from services.channel_manager import channel_manager
from database.models import ForwardDiscoveryRule, DiscoveredChannel, AccountDialog


@api_router.post("/auth/phone/start")
async def start_phone_auth(payload: Dict[str, Any] = Body(...)):
    """Запрос кода на номер телефона."""
    phone = payload.get("phone")
    proxy = payload.get("proxy")
    api_id = payload.get("api_id")
    api_hash = payload.get("api_hash")
    if not phone:
        raise HTTPException(status_code=400, detail="Укажите номер телефона")
    res = await telegram_auth.start_phone_login(
        phone=phone,
        proxy=proxy,
        api_id=int(api_id) if api_id else None,
        api_hash=api_hash
    )
    return res


@api_router.post("/auth/phone/complete")
async def complete_phone_auth(payload: Dict[str, Any] = Body(...)):
    """Ввод кода из SMS/Telegram и/или пароля 2FA."""
    auth_id = payload.get("auth_id")
    code = payload.get("code")
    password = payload.get("password")
    if not auth_id or not code:
        raise HTTPException(status_code=400, detail="Укажите auth_id и проверочный код")
    res = await telegram_auth.complete_phone_login(auth_id=auth_id, code=code, password=password)
    return res


@api_router.post("/auth/phone/resend")
async def resend_phone_auth(payload: Dict[str, Any] = Body(...)):
    """Повторная отправка кода или переключение на SMS через MTProto ResendCodeRequest."""
    auth_id = payload.get("auth_id")
    if not auth_id:
        raise HTTPException(status_code=400, detail="Укажите auth_id")
    res = await telegram_auth.resend_phone_code(auth_id=auth_id)
    return res


@api_router.post("/auth/qr/start")
async def start_qr_auth(payload: Dict[str, Any] = Body(default={})):
    """Старт авторизации по QR-коду."""
    proxy = payload.get("proxy")
    api_id = payload.get("api_id")
    api_hash = payload.get("api_hash")
    res = await telegram_auth.start_qr_login(
        proxy=proxy,
        api_id=int(api_id) if api_id else None,
        api_hash=api_hash
    )
    return res


@api_router.post("/auth/qr/status")
async def check_qr_auth(payload: Dict[str, Any] = Body(...)):
    """Проверка статуса сканирования QR-кода мобильным приложением Telegram."""
    auth_id = payload.get("auth_id")
    password = payload.get("password")
    if not auth_id:
        raise HTTPException(status_code=400, detail="Укажите auth_id")
    res = await telegram_auth.check_qr_status(auth_id=auth_id, password=password)
    return res


# ==========================================
# ЭНДПОИНТЫ ДИАЛОГОВ И ИСТОЧНИКОВ СБОРА
# ==========================================

@api_router.get("/accounts/{account_id}/dialogs")
async def get_account_dialogs(account_id: int):
    """Возвращает все каналы, боты и чаты для указанного аккаунта."""
    dialogs = await channel_manager.sync_dialogs(account_id)
    return dialogs


@api_router.post("/dialogs/{dialog_id}/toggle-monitor")
async def toggle_dialog_monitoring(dialog_id: int, payload: Dict[str, Any] = Body(...)):
    """Включает/выключает сбор заказов из конкретного канала/чата."""
    is_monitored = payload.get("is_monitored", True)
    dialog = await channel_manager.toggle_dialog_monitoring(dialog_id, is_monitored)
    if not dialog:
        raise HTTPException(status_code=404, detail="Диалог не найден")
    return dialog


@api_router.post("/accounts/{account_id}/dialogs/toggle-all")
async def toggle_all_account_dialogs(account_id: int, payload: Dict[str, Any] = Body(default={})):
    """Включает или выключает сбор для всех каналов и групп указанного аккаунта."""
    is_monitored = payload.get("is_monitored", True)
    updated_count = await channel_manager.toggle_all_dialogs(account_id=account_id, is_monitored=is_monitored)
    return {
        "success": True,
        "account_id": account_id,
        "is_monitored": is_monitored,
        "updated_count": updated_count,
        "message": f"{'Включен' if is_monitored else 'Выключен'} сбор для {updated_count} каналов."
    }


@api_router.post("/channels/toggle-all")
async def toggle_all_channels(payload: Dict[str, Any] = Body(default={})):
    """Включает или выключает сбор для всех каналов и групп по всем сборщикам."""
    is_monitored = payload.get("is_monitored", True)
    updated_count = await channel_manager.toggle_all_dialogs(account_id=None, is_monitored=is_monitored)
    return {
        "success": True,
        "is_monitored": is_monitored,
        "updated_count": updated_count,
        "message": f"{'Включен' if is_monitored else 'Выключен'} сбор для всех {updated_count} каналов."
    }


@api_router.get("/reports/channels/low-yield")
async def get_low_yield_channels_report(days_threshold: float = 3.0, min_posts: int = 15):
    """Список неэффективных каналов: 0 заявок за 3+ суток при наличии постов или спама."""
    candidates = await channel_manager.get_low_yield_channels(days_threshold=days_threshold, min_posts=min_posts)
    total_wasted = sum(c.get("total_posts", 0) for c in candidates)
    return {
        "channels": candidates,
        "total_count": len(candidates),
        "total_wasted_posts": total_wasted,
        "slots_to_free": len(candidates),
        "days_threshold": days_threshold
    }


@api_router.post("/channels/{dialog_id}/unsubscribe")
async def unsubscribe_channel_endpoint(dialog_id: int, payload: Dict[str, Any] = Body(default={})):
    """Отписка от конкретного неэффективного канала."""
    reason = payload.get("reason", "Низкая эффективность: 0 лидов за 3+ суток")
    res = await channel_manager.unsubscribe_dialog(dialog_id=dialog_id, reason=reason)
    if not res.get("success"):
        raise HTTPException(status_code=400, detail=res.get("error", "Ошибка отписки"))
    return res


@api_router.post("/channels/prune-low-yield")
async def prune_low_yield_channels_endpoint(payload: Dict[str, Any] = Body(default={})):
    """Массовая отписка от неэффективных каналов (0 лидов за 3+ суток)."""
    dialog_ids = payload.get("dialog_ids")
    max_channels = payload.get("max_channels", 20)
    days_threshold = payload.get("days_threshold", 3.0)
    res = await channel_manager.prune_low_yield_batch(
        dialog_ids=dialog_ids,
        max_channels=int(max_channels),
        days_threshold=float(days_threshold)
    )
    return res


# ==========================================
# ЭНДПОИНТЫ ФОРВАРДОВ И АВТО-ПОДПИСОК
# ==========================================

@api_router.get("/forwards/discovered")
async def get_discovered_channels():
    """Список каналов, обнаруженных через пересланные сообщения (исключая контакты)."""
    async with get_db_session() as session:
        stmt = select(DiscoveredChannel).where(
            (DiscoveredChannel.entity_type != "USER") | (DiscoveredChannel.entity_type == None)
        ).order_by(DiscoveredChannel.discovered_at.desc())
        res = await session.execute(stmt)
        channels = res.scalars().all()
        return [c.to_dict() for c in channels]


@api_router.get("/forwards/export")
async def export_discovered_channels(format: str = Query("csv")):
    """Экспорт всех обнаруженных каналов-доноров в CSV или JSON."""
    async with get_db_session() as session:
        stmt = select(DiscoveredChannel).where(
            (DiscoveredChannel.entity_type != "USER") | (DiscoveredChannel.entity_type == None)
        ).order_by(DiscoveredChannel.id.asc())
        res = await session.execute(stmt)
        channels = res.scalars().all()

        if format == "json":
            return [c.to_dict() for c in channels]

        output = io.StringIO()
        writer = csv.writer(output)
        writer.writerow(["ID", "Title", "Username", "Link", "Found_In_Dialog", "Status", "Discovered_At"])
        for c in channels:
            writer.writerow([
                c.id,
                c.channel_title or "",
                f"@{c.channel_username}" if c.channel_username else "",
                c.invite_link or (f"https://t.me/{c.channel_username}" if c.channel_username else ""),
                c.found_in_dialog_title or "",
                c.status or "",
                c.discovered_at.isoformat() if c.discovered_at else ""
            ])

        csv_content = output.getvalue()
        return Response(
            content=csv_content,
            media_type="text/csv; charset=utf-8",
            headers={"Content-Disposition": "attachment; filename=discovered_sources.csv"}
        )


@api_router.post("/forwards/subscribe")
async def subscribe_to_discovered(payload: Dict[str, Any] = Body(...)):
    """Подписать выбранный аккаунт на обнаруженный канал."""
    discovered_id = payload.get("discovered_id")
    target_account_id = payload.get("target_account_id")
    if not discovered_id or not target_account_id:
        raise HTTPException(status_code=400, detail="Укажите discovered_id и target_account_id")
    
    success, message = await channel_manager.subscribe_account_to_channel(
        discovered_id=discovered_id,
        target_account_id=target_account_id
    )
    if not success:
        raise HTTPException(status_code=400, detail=message)
    return {"success": True, "message": message}


@api_router.post("/forwards/{channel_id}/approve")
async def approve_discovered_channel(channel_id: int, payload: Dict[str, Any] = Body(default={})):
    """Одобрение канала: перевод в статус APPROVED (в очередь планировщика) с выбором аккаунта."""
    target_account_id = payload.get("target_account_id")
    async with get_db_session() as session:
        stmt = select(DiscoveredChannel).where(DiscoveredChannel.id == channel_id)
        res = await session.execute(stmt)
        channel = res.scalars().first()
        if not channel:
            raise HTTPException(status_code=404, detail="Канал не найден")

        channel.status = "APPROVED"
        if target_account_id:
            channel.assigned_subscriber_account_id = int(target_account_id)
        await session.commit()
        return channel.to_dict()


@api_router.post("/forwards/{channel_id}/reject")
async def reject_discovered_channel(channel_id: int):
    """Отклонение канала (пометка как нецелевой / спам)."""
    async with get_db_session() as session:
        stmt = select(DiscoveredChannel).where(DiscoveredChannel.id == channel_id)
        res = await session.execute(stmt)
        channel = res.scalars().first()
        if not channel:
            raise HTTPException(status_code=404, detail="Канал не найден")

        channel.status = "REJECTED"
        await session.commit()
        return channel.to_dict()


@api_router.delete("/forwards/{channel_id}")
async def delete_discovered_channel(channel_id: int):
    """Удаление канала из списка обнаруженных."""
    async with get_db_session() as session:
        stmt = select(DiscoveredChannel).where(DiscoveredChannel.id == channel_id)
        res = await session.execute(stmt)
        channel = res.scalars().first()
        if not channel:
            raise HTTPException(status_code=404, detail="Канал не найден")

        await session.delete(channel)
        await session.commit()
        return {"success": True, "message": "Канал удален из базы"}


@api_router.post("/forwards/approve-all")
async def approve_all_discovered(payload: Dict[str, Any] = Body(default={})):
    """Массовое одобрение всех найденных каналов в статус APPROVED (с поддержкой Golubin)."""
    target_account_id = payload.get("target_account_id")
    only_golubin = payload.get("only_golubin", False)
    async with get_db_session() as session:
        stmt = select(DiscoveredChannel).where(
            DiscoveredChannel.status == "DISCOVERED",
            (DiscoveredChannel.entity_type != "USER") | (DiscoveredChannel.entity_type == None)
        )
        if only_golubin:
            stmt = stmt.where(DiscoveredChannel.found_in_dialog_title.ilike("%Golubin%"))
        res = await session.execute(stmt)
        channels = res.scalars().all()
        count = len(channels)
        for c in channels:
            c.status = "APPROVED"
            if target_account_id:
                c.assigned_subscriber_account_id = int(target_account_id)
        await session.commit()
        return {"success": True, "approved_count": count, "message": f"Одобрено {count} каналов для авто-подписки"}


@api_router.get("/forwards/sources")
async def get_discovered_sources():
    """Список уникальных источников (диалогов/ботов), где обнаружены каналы, с количеством."""
    async with get_db_session() as session:
        stmt = select(
            DiscoveredChannel.found_in_dialog_title,
            func.count(DiscoveredChannel.id)
        ).group_by(DiscoveredChannel.found_in_dialog_title).order_by(desc(func.count(DiscoveredChannel.id)))
        res = await session.execute(stmt)
        sources = [{"source": row[0], "count": row[1]} for row in res.all() if row[0]]
        return sources


@api_router.post("/forwards/enrich")
async def enrich_discovered_channels(payload: Dict[str, Any] = Body(default={})):
    """Обогащает пакет каналов (описание, заголовок, аватар, тип: USER / CHANNEL / BOT)."""
    import asyncio
    import re
    import httpx

    limit = int(payload.get("limit", 60))
    async with get_db_session() as session:
        stmt = select(DiscoveredChannel).where(
            DiscoveredChannel.description.is_(None),
            DiscoveredChannel.channel_username.is_not(None)
        ).order_by(DiscoveredChannel.id.asc()).limit(limit)
        res = await session.execute(stmt)
        channels = res.scalars().all()
        if not channels:
            return {"success": True, "enriched_count": 0, "message": "Все доступные каналы уже имеют описания"}

        sem = asyncio.Semaphore(15)

        async def fetch_tg_meta(client, ch):
            uname = ch.channel_username
            url = f"https://t.me/{uname}"
            async with sem:
                try:
                    r = await client.get(url, timeout=3.5)
                    html = r.text
                    title_m = re.search(r'<meta property="og:title" content="([^"]+)"', html)
                    desc_m = re.search(r'<meta property="og:description" content="([^"]+)"', html)
                    is_user = "Send Message" in html
                    is_bot = "Start Bot" in html or "monthly users" in html
                    is_channel = "subscribers" in html or "members" in html
                    entity_type = "USER" if is_user else ("BOT" if is_bot else ("CHANNEL" if is_channel else "UNKNOWN"))

                    title = title_m.group(1).replace("Telegram: Contact ", "").replace("Telegram: Channel ", "") if title_m else None
                    desc = desc_m.group(1) if desc_m else None
                    avatar = f"https://t.me/i/userpic/320/{uname}.jpg"
                    return (ch, title, desc, entity_type, avatar)
                except Exception:
                    return (ch, None, None, "CHANNEL", None)

        async with httpx.AsyncClient(headers={"User-Agent": "Mozilla/5.0"}, follow_redirects=True) as http_client:
            tasks = [fetch_tg_meta(http_client, ch) for ch in channels]
            results = await asyncio.gather(*tasks)

        enriched_count = 0
        for ch, title, desc, etype, av in results:
            if title and (not ch.channel_title or ch.channel_title.startswith("Канал @")):
                ch.channel_title = title
            if desc:
                ch.description = desc
            if etype and etype != "UNKNOWN":
                ch.entity_type = etype
            if av and not ch.avatar_url:
                ch.avatar_url = av
            enriched_count += 1

        await session.commit()
        return {
            "success": True,
            "enriched_count": enriched_count,
            "message": f"Обогащено {enriched_count} источников (описания, аватары, типы)"
        }


@api_router.post("/forwards/cleanup-failed")
async def cleanup_failed_discovered():
    """Удаляет из очереди каналы со статусом FAILED или UNAVAILABLE (несуществующие в TG)."""
    async with get_db_session() as session:
        stmt = delete(DiscoveredChannel).where(DiscoveredChannel.status.in_(["FAILED", "UNAVAILABLE"]))
        res = await session.execute(stmt)
        deleted_count = res.rowcount
        await session.commit()
        return {
            "success": True,
            "deleted_count": deleted_count,
            "message": f"Удалено {deleted_count} недоступных каналов из очереди"
        }


@api_router.post("/forwards/scan-golubin")
async def scan_golubin_forwards(payload: Dict[str, Any] = Body(default={})):
    """
    Глубокое сканирование всех 8 ботов Golubin (* | Golubin)
    и извлечение АБСОЛЮТНО ВСЕХ первоисточников (каналов, чатов, ботов),
    откуда были пересланы сообщения. Исключает личные контакты.
    """
    import re
    from telethon import TelegramClient
    from telethon.sessions import StringSession
    from config import settings
    from database.models import decrypt_session

    limit_per_bot = int(payload.get("limit", 500))

    async with get_db_session() as session:
        # Ищем активный аккаунт для сканирования (сначала SCOUT, затем любой ACTIVE, иначе аккаунт #2 если доступен)
        stmt_acc = select(TelegramAccount).where(TelegramAccount.status == "ACTIVE")
        res_acc = await session.execute(stmt_acc)
        active_accs = res_acc.scalars().all()
        acc = next((a for a in active_accs if a.role == "SCOUT"), None) or (active_accs[0] if active_accs else None)
        if not acc:
            acc = await session.get(TelegramAccount, 2)
        if not acc:
            raise HTTPException(status_code=400, detail="Нет доступных аккаунтов для сканирования")

        raw_sess = decrypt_session(acc.encrypted_session)
        api_id = acc.api_id or settings.telegram_api_id
        api_hash = acc.api_hash or settings.telegram_api_hash

        client = TelegramClient(StringSession(raw_sess), api_id, api_hash)
        await client.connect()
        try:
            dialogs = await client.get_dialogs(limit=100)
            golubin_bots = [
                d for d in dialogs 
                if "golubin" in (d.name or "").lower() or 
                   (d.entity and getattr(d.entity, "username", "") and "golubin" in (getattr(d.entity, "username", "") or "").lower())
            ]

            fwd_regex = re.compile(r'\[Переслано из ([^\]]+)\]\(((?:https?:\/\/)?(?:t\.me|telegram\.me)\/[^\)]+)\)', re.IGNORECASE)
            total_added = 0
            scanned_bots = []

            for bot_dialog in golubin_bots:
                bot_title = bot_dialog.name
                scanned_bots.append(bot_title)
                msgs = await client.get_messages(bot_dialog.entity, limit=limit_per_bot)

                for m in msgs:
                    if not m.text:
                        continue
                    for match in fwd_regex.finditer(m.text):
                        fwd_title = match.group(1).strip()
                        url = match.group(2).strip()

                        uname = None
                        inv = None
                        peer_id = None

                        if "/c/" in url:
                            c_match = re.search(r"t\.me\/c\/(\d+)", url)
                            if c_match:
                                peer_id = int(f"-100{c_match.group(1)}")
                                inv = url
                        elif "/+" in url or "/joinchat/" in url:
                            inv = url
                        else:
                            u_match = re.search(r"t\.me\/([a-zA-Z0-9_]{4,32})", url)
                            if u_match:
                                uname = u_match.group(1).lower()

                        if not uname and not inv:
                            continue

                        stmt = select(DiscoveredChannel)
                        if uname:
                            stmt = stmt.where(DiscoveredChannel.channel_username == uname)
                        else:
                            stmt = stmt.where(DiscoveredChannel.invite_link == inv)

                        res = await session.execute(stmt)
                        existing = res.scalars().first()

                        etype = "BOT" if (uname and uname.endswith("bot")) else ("GROUP" if peer_id or "/c/" in (inv or "") else "CHANNEL")
                        av = f"https://t.me/i/userpic/320/{uname}.jpg" if uname else None

                        if not existing:
                            ch = DiscoveredChannel(
                                channel_title=fwd_title,
                                channel_username=uname,
                                channel_peer_id=peer_id,
                                invite_link=inv,
                                found_in_account_id=2,
                                found_in_dialog_title=bot_title,
                                assigned_subscriber_account_id=1,
                                status="APPROVED",
                                entity_type=etype,
                                avatar_url=av
                            )
                            session.add(ch)
                            total_added += 1
                        else:
                            if "Golubin" not in (existing.found_in_dialog_title or ""):
                                existing.found_in_dialog_title = bot_title
                            if not existing.avatar_url and av:
                                existing.avatar_url = av
                            if existing.entity_type == "USER":
                                existing.entity_type = etype

            await session.commit()
            return {
                "success": True,
                "added_count": total_added,
                "bots_scanned": len(scanned_bots),
                "message": f"Просканировано {len(scanned_bots)} ботов Golubin, добавлено {total_added} новых источников для подписки"
            }
        finally:
            await client.disconnect()


@api_router.get("/forwards/rules")
async def get_forward_rules():
    """Список правил: какой аккаунт подписывается на форварды."""
    async with get_db_session() as session:
        stmt = select(ForwardDiscoveryRule)
        res = await session.execute(stmt)
        rules = res.scalars().all()
        return [r.to_dict() for r in rules]


@api_router.post("/forwards/rules")
async def save_forward_rule(payload: Dict[str, Any] = Body(...)):
    """Установка правила авто-подписки."""
    target_account_id = payload.get("target_account_id")
    auto_subscribe = payload.get("auto_subscribe", True)
    if not target_account_id:
        raise HTTPException(status_code=400, detail="Укажите target_account_id")

    async with get_db_session() as session:
        stmt = select(ForwardDiscoveryRule)
        res = await session.execute(stmt)
        rule = res.scalars().first()
        if not rule:
            rule = ForwardDiscoveryRule(
                target_account_id=target_account_id,
                auto_subscribe=auto_subscribe,
                is_active=True
            )
            session.add(rule)
        else:
            rule.target_account_id = target_account_id
            rule.auto_subscribe = auto_subscribe
            rule.is_active = True
        await session.commit()
        return rule.to_dict()


@api_router.post("/forwards/simulate")
async def simulate_forward_event(payload: Dict[str, Any] = Body(default={})):
    """Симуляция получения пересланного сообщения для проверки авто-подписки."""
    source_acc_id = payload.get("source_account_id", 1)
    found_in_dialog = payload.get("dialog_title", "Агрегатор Фриланса Бот")
    fwd_channel = payload.get("fwd_channel", "freelance_secret_channel")
    text = payload.get("text", f"Переслано из @{fwd_channel}: Срочный заказ на разработку Telegram бота")

    res = await channel_manager.detect_and_handle_forward(
        found_in_account_id=source_acc_id,
        found_in_dialog_title=found_in_dialog,
        message_text=text,
        fwd_channel_username=fwd_channel,
        fwd_channel_title=fwd_channel
    )
    if isinstance(res, list) and len(res) > 0:
        return res[0]
    return res or {"message": "Канал уже в базе или не обнаружен"}


@api_router.post("/forwards/scan")
async def scan_scout_forwards(payload: Dict[str, Any] = Body(default={})):
    """
    Запуск сканирования пересылок на выбранном источнике.
    Пользователь явно указывает:
    - account_id: аккаунт для сканирования
    - dialog_id: конкретный канал, бот или чат (или None/0 для всех)
    - target_account_id: какой именно аккаунт должен подписаться
    - auto_subscribe: подписывать ли сразу
    - limit: лимит сообщений для проверки
    """
    account_id = payload.get("account_id")
    dialog_id_raw = payload.get("dialog_id")
    dialog_id = int(dialog_id_raw) if dialog_id_raw and str(dialog_id_raw) not in ["", "all", "0"] else None
    target_account_id_raw = payload.get("target_account_id")
    target_account_id = int(target_account_id_raw) if target_account_id_raw and str(target_account_id_raw) not in ["", "0"] else None
    auto_subscribe = bool(payload.get("auto_subscribe", False))
    limit = int(payload.get("limit", 50))

    if not account_id:
        async with get_db_session() as session:
            stmt = select(TelegramAccount).where(TelegramAccount.role == "SCOUT").order_by(TelegramAccount.id.asc())
            res = await session.execute(stmt)
            scout_acc = res.scalars().first()
            if not scout_acc:
                stmt_all = select(TelegramAccount).order_by(TelegramAccount.id.asc())
                res_all = await session.execute(stmt_all)
                scout_acc = res_all.scalars().first()
            if not scout_acc:
                raise HTTPException(status_code=400, detail="Нет доступных аккаунтов для сканирования")
            account_id = scout_acc.id

    res = await channel_manager.scan_scout_dialogs(
        account_id=int(account_id),
        dialog_id=dialog_id,
        limit=limit,
        target_account_id=target_account_id,
        auto_subscribe=auto_subscribe
    )
    return res


@api_router.post("/forwards/subscribe-all")
async def subscribe_all_discovered(payload: Dict[str, Any] = Body(...)):
    """
    Массовая подписка выбранного пользователем аккаунта на обнаруженные каналы.
    Поддерживает:
    - only_golubin: bool (только каналы из ботов Golubin)
    - channel_ids: List[int] (выбранные пользователем ID каналов)
    - target_account_id: int (какой аккаунт подписать)
    """
    target_account_id = payload.get("target_account_id")
    if not target_account_id:
        raise HTTPException(status_code=400, detail="Укажите target_account_id (какой аккаунт подписать)")

    only_golubin = payload.get("only_golubin", False)
    channel_ids = payload.get("channel_ids")

    async with get_db_session() as session:
        stmt = select(DiscoveredChannel).where(
            DiscoveredChannel.status != "SUBSCRIBED",
            (DiscoveredChannel.entity_type != "USER") | (DiscoveredChannel.entity_type == None)
        )
        if only_golubin:
            stmt = stmt.where(DiscoveredChannel.found_in_dialog_title.ilike("%Golubin%"))
        if channel_ids and isinstance(channel_ids, list) and len(channel_ids) > 0:
            stmt = stmt.where(DiscoveredChannel.id.in_([int(cid) for cid in channel_ids]))

        res = await session.execute(stmt)
        channels = res.scalars().all()

        if not channels:
            return {"success": True, "message": "Нет подходящих неподписанных каналов", "subscribed": 0, "failed": 0}

    subscribed_count = 0
    failed_count = 0
    errors = []

    for c in channels:
        success, msg = await channel_manager.subscribe_account_to_channel(
            discovered_id=c.id,
            target_account_id=int(target_account_id)
        )
        if success:
            subscribed_count += 1
        else:
            failed_count += 1
            errors.append(f"{c.channel_title or c.channel_username}: {msg}")

    return {
        "success": True,
        "subscribed": subscribed_count,
        "failed": failed_count,
        "errors": errors,
        "message": f"Подписано каналов: {subscribed_count}, ошибок: {failed_count}"
    }



# ==========================================
# НАСТРОЙКИ TELEGRAM API (API_ID / API_HASH)
# ==========================================

@api_router.get("/settings/telegram")
async def get_telegram_settings():
    """Возвращает текущие настройки Telegram API."""
    is_custom = bool(settings.telegram_api_id and settings.telegram_api_id != 2040)
    api_hash_val = settings.telegram_api_hash or ""
    masked_hash = f"{api_hash_val[:4]}••••••••••••••••••••••••{api_hash_val[-4:]}" if len(api_hash_val) >= 8 else api_hash_val

    return {
        "api_id": settings.telegram_api_id,
        "api_hash": api_hash_val,
        "api_hash_masked": masked_hash,
        "is_custom": is_custom,
        "status": "CUSTOM" if is_custom else "DEFAULT",
        "description": "Пользовательские ключи (my.telegram.org)" if is_custom else "Системные ключи по умолчанию (Telegram Desktop 2040)"
    }


@api_router.post("/settings/telegram")
async def save_telegram_settings(payload: Dict[str, Any] = Body(...)):
    """Сохраняет пользовательские API ID и API Hash в .env и конфигурацию."""
    api_id_raw = payload.get("api_id")
    api_hash = (payload.get("api_hash") or "").strip()

    if not api_id_raw or not api_hash:
        raise HTTPException(status_code=400, detail="Укажите оба поля: API ID и API Hash")

    try:
        api_id = int(str(api_id_raw).strip())
    except ValueError:
        raise HTTPException(status_code=400, detail="API ID должен быть целым числом")

    if len(api_hash) < 16:
        raise HTTPException(status_code=400, detail="API Hash должен быть не менее 16 символов")

    save_api_credentials_to_env(api_id, api_hash)
    return {
        "success": True,
        "message": "Ключи Telegram API успешно сохранены в .env и активированы!",
        "api_id": settings.telegram_api_id,
        "is_custom": True
    }


@api_router.post("/settings/telegram/reset")
async def reset_telegram_settings():
    """Сбрасывает ключи Telegram API к системным значениям по умолчанию."""
    reset_api_credentials_in_env()
    return {
        "success": True,
        "message": "Ключи сброшены к системным значениям по умолчанию (Telegram Desktop 2040)",
        "api_id": settings.telegram_api_id,
        "is_custom": False
    }


@api_router.post("/settings/telegram/test")
async def test_telegram_settings(payload: Dict[str, Any] = Body(default={})):
    """Тестирует валидность пары API ID / API Hash через MTProto."""
    api_id_raw = payload.get("api_id") or settings.telegram_api_id
    api_hash = (payload.get("api_hash") or settings.telegram_api_hash or "").strip()

    if not api_id_raw or not api_hash:
        return {"success": False, "error": "API ID и API Hash не указаны"}

    try:
        api_id = int(str(api_id_raw).strip())
    except ValueError:
        return {"success": False, "error": "API ID должен быть целым числом"}

    from telethon import TelegramClient
    from telethon.sessions import StringSession
    from telethon.errors import ApiIdInvalidError, ApiIdPublishedFloodError
    from services.telegram_auth import CLIENT_DEVICE_PARAMS

    client = TelegramClient(StringSession(), api_id, api_hash, **CLIENT_DEVICE_PARAMS)
    try:
        await client.connect()
        try:
            await client.qr_login()
            return {
                "success": True,
                "message": f"Ключи валидны! Соединение с дата-центром Telegram MTProto DC #{client.session.dc_id} успешно проверено."
            }
        except (ApiIdInvalidError, ApiIdPublishedFloodError):
            return {
                "success": False,
                "error": "Telegram отклонил ключи: The api_id/api_hash combination is invalid. Проверьте данные на my.telegram.org"
            }
        except Exception as e:
            if "ApiId" in type(e).__name__:
                return {"success": False, "error": f"Ошибка ключей Telegram: {e}"}
            return {
                "success": True,
                "message": f"MTProto подключение к DC #{client.session.dc_id} установлено."
            }
    except Exception as e:
        return {"success": False, "error": f"Ошибка связи с серверами Telegram: {str(e)}"}
    finally:
        await client.disconnect()


# ==========================================
# НАСТРОЙКИ AI-ПРОВАЙДЕРОВ (GEMINI / OPENAI)
# ==========================================

@api_router.get("/settings/ai")
async def get_ai_settings():
    """Возвращает информацию о подключенных ключах ИИ и fallback-механике."""
    return ai_service.get_status()


@api_router.get("/settings/ai/models")
async def get_available_ai_models():
    """Возвращает список проверенных и доступных моделей от текущего OpenAI-совместимого провайдера."""
    return await ai_service.fetch_available_openai_models()


@api_router.post("/settings/ai")
async def save_ai_settings(payload: Dict[str, Any] = Body(...)):
    """Сохраняет настройки Gemini, OpenAI-совместимых провайдеров и режим работы."""
    gemini_keys = payload.get("gemini_keys")
    gemini_model = payload.get("gemini_model")
    openai_base_url = payload.get("openai_base_url", "https://api.openai.com/v1")
    openai_api_key = payload.get("openai_api_key", "")
    openai_model = payload.get("openai_model", "gpt-4o-mini")
    ai_provider = payload.get("ai_provider", "auto")
    generate_pitches = payload.get("generate_pitches")

    ai_service.save_settings_to_env(
        gemini_keys_raw=gemini_keys,
        gemini_model=gemini_model,
        openai_base_url=openai_base_url,
        openai_api_key=openai_api_key,
        openai_model=openai_model,
        ai_provider=ai_provider,
        generate_pitches=generate_pitches
    )

    return {
        "success": True,
        "message": "Настройки ИИ успешно сохранены в .env и активированы!",
        "status": ai_service.get_status()
    }


@api_router.post("/settings/ai/test")
async def test_ai_settings(payload: Dict[str, Any] = Body(default={})):
    """Тестирует подключение к выбранному ИИ-провайдеру."""
    provider = payload.get("provider", "gemini")
    gemini_keys = payload.get("gemini_keys")
    gemini_model = payload.get("gemini_model")
    openai_base_url = payload.get("openai_base_url")
    openai_api_key = payload.get("openai_api_key")
    openai_model = payload.get("openai_model")

    return await ai_service.test_connection(
        provider=provider,
        gemini_keys_raw=gemini_keys,
        gemini_model=gemini_model,
        openai_base_url=openai_base_url,
        openai_api_key=openai_api_key,
        openai_model=openai_model
    )


# ==========================================
# БЕЗОПАСНЫЙ СБОР СООБЩЕНИЙ (АНТИБАН ТЕЛЕГРАМ)
# ==========================================

@api_router.post("/accounts/{account_id}/harvest")
async def trigger_safe_harvest(account_id: int):
    """
    Запускает безопасный сбор сообщений:
    - Первое подключение: строго до 50 сообщений и не старше 1 часа.
    - Последующие: только непрочитанные.
    - Помечает прочитанными в Telegram MTProto.
    """
    res = await channel_manager.harvest_account_messages(account_id)
    return res


# ==========================================
# ЭНДПОИНТЫ ПАРСИНГА GOLUBIN И МИГРАЦИИ ИСТОЧНИКОВ
# ==========================================

from services.golubin_parser import golubin_parser


@api_router.get("/golubin/classify")
async def get_golubin_classification(account_id: int = 2):
    """Сегментация отмеченных источников на Golubin (Группа А) и остальные (Группа Б)."""
    return await golubin_parser.classify_sources(account_id=account_id)


@api_router.post("/golubin/parse")
async def trigger_golubin_parse(payload: Dict[str, Any] = Body(default={})):
    """Парсинг сообщений и первоисточников пересылок из каналов Golubin."""
    account_id = payload.get("account_id", 2)
    dialog_id = payload.get("dialog_id")
    limit = payload.get("limit", 100)
    sample_run = payload.get("sample_run", False)

    return await golubin_parser.parse_golubin_channel(
        account_id=account_id,
        dialog_id=dialog_id,
        limit_per_channel=limit,
        sample_run=sample_run
    )


@api_router.post("/golubin/migrate")
async def trigger_golubin_migration(payload: Dict[str, Any] = Body(default={})):
    """Перенос источников Группы Б с remont_toua на Genadich24037."""
    execute = payload.get("execute", False)
    return await golubin_parser.migrate_group_b_to_genadich(execute=execute)


@api_router.post("/golubin/subscribe-batch")
async def trigger_golubin_subscribe_batch(payload: Dict[str, Any] = Body(default={})):
    """Безопасная пакетная подписка Genadich24037 на обнаруженные каналы-доноры."""
    limit = payload.get("limit", 5)
    delay = float(payload.get("delay", 4.0))
    return await golubin_parser.subscribe_batch_to_genadich(limit=limit, delay_seconds=delay)


@api_router.post("/golubin/read-all")
async def trigger_golubin_read_all():
    """
    Полное считывание всех сообщений из ботов/каналов Golubin (Группа А):
    отправка Telegram Read Acknowledge, сброс unread_count=0, извлечение доноров и заказов.
    """
    from scripts.read_all_golubin import read_and_process_all_golubin_messages
    res = await read_and_process_all_golubin_messages()
    return res or {"success": True, "message": "Чтение завершено"}


# ==========================================
# ЭНДПОИНТЫ ПЛАНИРОВЩИКА АВТО-ПОДПИСОК
# ==========================================

from services.subscription_scheduler import subscription_scheduler


@api_router.get("/scheduler/status")
async def get_scheduler_status():
    """Возвращает статус фонового планировщика подписок и лимиты аккаунтов."""
    return await subscription_scheduler.get_status()


@api_router.post("/scheduler/toggle")
async def toggle_scheduler(payload: Dict[str, Any] = Body(default={})):
    """Включение / выключение фонового планировщика авто-подписок."""
    is_active = payload.get("is_active")
    if is_active is None:
        subscription_scheduler.is_active = not subscription_scheduler.is_active
    else:
        subscription_scheduler.is_active = bool(is_active)
    return await subscription_scheduler.get_status()


@api_router.post("/scheduler/set-interval")
async def set_scheduler_interval(payload: Dict[str, Any] = Body(...)):
    """Изменение интервала авто-подписки (в секундах)."""
    interval = payload.get("interval_seconds")
    if not interval or int(interval) < 10:
        raise HTTPException(status_code=400, detail="Интервал должен быть не менее 10 секунд")
    subscription_scheduler.interval_seconds = int(interval)
    return await subscription_scheduler.get_status()


@api_router.post("/scheduler/trigger-now")
async def trigger_scheduler_step_now():
    """Принудительный запуск одного шага авто-подписки прямо сейчас."""
    return await subscription_scheduler.step_auto_subscribe()


# ==========================================
# ЭНДПОИНТЫ АУДИТА ИСТОЧНИКОВ И САНИТАРНОЙ ОЧИСТКИ
# ==========================================

from services.source_auditor import source_auditor


@api_router.post("/audit/prune")
async def api_audit_prune_sources(payload: Dict[str, Any] = Body(default={})):
    """Проверка активности источников (TTL 30 дней) и отписка от мертвых каналов."""
    account_id = payload.get("account_id", 1)
    days_threshold = payload.get("days_threshold", 30)
    dry_run = payload.get("dry_run", True)
    limit = payload.get("limit", 50)
    return await source_auditor.audit_and_prune_sources(
        account_id=int(account_id),
        days_threshold=int(days_threshold),
        dry_run=bool(dry_run),
        max_channels=int(limit)
    )


@api_router.post("/audit/similar")
async def api_discover_similar_channels(payload: Dict[str, Any] = Body(default={})):
    """Дискавери похожих каналов через Telegram Recommendations API."""
    account_id = payload.get("account_id", 1)
    source_channels = payload.get("source_channels")
    dry_run = payload.get("dry_run", True)
    auto_subscribe = payload.get("auto_subscribe", False)
    limit = payload.get("limit", 30)
    return await source_auditor.discover_similar_channels(
        account_id=int(account_id),
        source_channels=source_channels,
        dry_run=bool(dry_run),
        auto_subscribe=bool(auto_subscribe),
        limit_recommendations=int(limit)
    )


@api_router.post("/audit/clean-spam")
async def api_clean_spam_dialogs(payload: Dict[str, Any] = Body(default={})):
    """Очистка входящих спам-диалогов и блокировка спамеров."""
    account_id = payload.get("account_id", 1)
    dry_run = payload.get("dry_run", True)
    ban_spammers = payload.get("ban_spammers", True)
    limit = payload.get("limit", 50)
    return await source_auditor.clean_spam_dialogs(
        account_id=int(account_id),
        dry_run=bool(dry_run),
        ban_spammers=bool(ban_spammers),
        max_dialogs_to_scan=int(limit)
    )


# --- Управление нишами воронки, черным списком и рекомендациями Telegram ---

@api_router.get("/settings/niches")
async def get_target_niches_endpoint():
    """Возвращает список всех доступных ниш и текущих активных ниш фаундера."""
    async with get_db_session() as session:
        active = await get_active_target_niches(session)
        return {
            "available_niches": ALL_AVAILABLE_NICHES,
            "target_niches": active
        }


@api_router.post("/settings/niches")
async def save_target_niches_endpoint(payload: Dict[str, Any] = Body(...)):
    """Сохраняет мультиселект целевых ниш для воронки заказов."""
    selected = payload.get("niches", [])
    if not isinstance(selected, list):
        raise HTTPException(status_code=400, detail="Поле niches должно быть массивом строк")

    cleaned = [n for n in selected if n in ALL_AVAILABLE_NICHES]
    if not cleaned:
        cleaned = list(ALL_AVAILABLE_NICHES)

    async with get_db_session() as session:
        stmt = select(SystemSetting).where(SystemSetting.key == "target_niches")
        res = await session.execute(stmt)
        setting = res.scalars().first()
        if setting:
            setting.value = json.dumps(cleaned, ensure_ascii=False)
            setting.updated_at = datetime.now(timezone.utc)
        else:
            setting = SystemSetting(
                key="target_niches",
                value=json.dumps(cleaned, ensure_ascii=False)
            )
            session.add(setting)
        await session.commit()

    await notifier.broadcast_ws("NICHES_UPDATED", {"target_niches": cleaned})
    return {"status": "ok", "success": True, "target_niches": cleaned}


@api_router.post("/channels/blacklist")
async def blacklist_channel_endpoint(payload: Dict[str, Any] = Body(...)):
    """
    Автоматически отписывает все аккаунты от спам-источника,
    помечает его в базе (is_blacklisted=True) и навсегда блокирует повторную подписку.
    """
    from services.channel_manager import channel_manager
    channel_name = payload.get("channel_name") or payload.get("username") or payload.get("channel")
    reason = payload.get("reason", "Обнаружен спам / скам-рефералки")
    if not channel_name:
        raise HTTPException(status_code=400, detail="Укажите channel_name для добавления в черный список")

    result = await channel_manager.unsubscribe_and_blacklist_channel(channel_name, reason)
    return result


@api_router.post("/channels/discover-recommendations")
async def discover_channel_recommendations_endpoint(payload: Dict[str, Any] = Body(default={})):
    """
    Запускает сбор нативных рекомендаций Telegram (GetChannelRecommendationsRequest)
    с обязательной проверкой релевантности (бизнес-чаты, IT, нетворкинг) и отсечением развлекательного мусора.
    """
    from services.channel_manager import channel_manager
    account_id = payload.get("account_id")
    max_probe = payload.get("max_channels_to_probe", 5)
    res = await channel_manager.fetch_recommended_sources(account_id=account_id, max_channels_to_probe=max_probe)
    return res


@api_router.post("/orders/reset")
@api_router.post("/orders/reset-and-collect")
@api_router.post("/orders/reset-and-harvest")
async def reset_orders_endpoint(payload: Dict[str, Any] = Body(default={})):
    """
    Выполняет сброс (очистку) заказов и опциональный сбор свежих постов за сегодня (00:00:00 UTC).
    Параметры:
      - mode: 'unanswered_only' (по умолчанию) или 'all'
      - date_from: 'today' (по умолчанию) или ISO дата / '24h'
      - collect_after_reset: bool (по умолчанию True)
      - max_posts_per_dialog: int (по умолчанию 10)
    """
    from services.channel_manager import channel_manager
    mode = payload.get("mode", "unanswered_only")
    date_from = payload.get("date_from", "today")
    collect_after_reset = payload.get("collect_after_reset", True)
    if isinstance(collect_after_reset, str):
        collect_after_reset = collect_after_reset.lower() in ("true", "1", "yes")
    max_posts = int(payload.get("max_posts_per_dialog", 10))

    res = await channel_manager.reset_and_harvest_fresh_today(
        mode=mode,
        date_from=date_from,
        collect_after_reset=collect_after_reset,
        max_posts_per_dialog=max_posts,
        run_in_background=True
    )
    return res


# =========================================================================
# ЭНДПОИНТЫ УПРАВЛЕНИЯ АУТРИЧЕМ, ШАБЛОНАМИ И АНТИ-СПАМ СИСТЕМОЙ
# =========================================================================

@api_router.get("/settings/outreach")
async def get_outreach_config_endpoint():
    """Возвращает текущие настройки режима отправки откликов (Draft vs Full Auto)."""
    from services.outreach_pool import outreach_manager
    cfg = await outreach_manager.get_outreach_settings()
    return cfg


@api_router.post("/settings/outreach")
async def save_outreach_config_endpoint(payload: Dict[str, Any] = Body(...)):
    """Сохраняет настройки режима отправки откликов."""
    from services.outreach_pool import outreach_manager
    updated = await outreach_manager.save_outreach_settings(payload)
    return {"success": True, "settings": updated}


@api_router.get("/settings/outreach/profile-template")
async def get_profile_template_endpoint():
    """Возвращает шаблон оформления профилей OUTREACH аккаунтов."""
    from services.profile_branding import get_branding_template
    return await get_branding_template()


@api_router.post("/settings/outreach/profile-template")
async def save_profile_template_endpoint(payload: Dict[str, Any] = Body(...)):
    """Сохраняет шаблон оформления профилей OUTREACH аккаунтов."""
    from services.profile_branding import save_branding_template
    saved = await save_branding_template(payload)
    return {"success": True, "template": saved}


@api_router.post("/settings/outreach/avatar")
async def upload_outreach_avatar_endpoint(file: UploadFile = File(...)):
    """Загружает файл аватарки для единого оформления OUTREACH аккаунтов."""
    from services.profile_branding import save_avatar_image
    content = await file.read()
    if len(content) > 10 * 1024 * 1024:
        raise HTTPException(status_code=400, detail="Файл аватара слишком большой (максимум 10 МБ)")
    avatar_url = save_avatar_image(content)
    return {"success": True, "avatar_url": avatar_url}


@api_router.post("/settings/outreach/stories/upload")
async def upload_outreach_story_endpoint(file: UploadFile = File(...), caption: str = Form(default="")):
    """
    Загружает файл видео (или фото) сторис для единого оформления OUTREACH аккаунтов.
    Поддерживает добавление нескольких видео-сторис.
    """
    import os
    from services.profile_branding import save_video_story_file, get_branding_template, save_branding_template

    ext = os.path.splitext(file.filename or "")[1].lower()
    if ext not in [".mp4", ".mov", ".webm", ".m4v", ".avi", ".mkv", ".jpg", ".jpeg", ".png", ".webp"]:
        raise HTTPException(status_code=400, detail="Поддерживаются видеофайлы (MP4, MOV, WEBM) или изображения до 100 МБ")

    content = await file.read()
    if len(content) > 100 * 1024 * 1024:
        raise HTTPException(status_code=400, detail="Файл видео слишком большой (максимум 100 МБ)")

    story_item = save_video_story_file(content, file.filename or "story.mp4", caption=caption)

    # Добавляем в сохраненный шаблон
    tpl = await get_branding_template()
    stories = tpl.get("video_stories", [])
    stories.append(story_item)
    tpl["video_stories"] = stories
    saved = await save_branding_template(tpl)

    return {
        "success": True,
        "story": story_item,
        "video_stories": saved.get("video_stories", []),
        "message": f"Видео сторис «{file.filename}» успешно загружено"
    }


@api_router.delete("/settings/outreach/stories/{story_id}")
async def delete_outreach_story_endpoint(story_id: str):
    """Удаляет конкретную видео-сторис из шаблона оформления OUTREACH."""
    from services.profile_branding import delete_video_story_file, get_branding_template, save_branding_template

    delete_video_story_file(story_id)

    tpl = await get_branding_template()
    stories = [s for s in tpl.get("video_stories", []) if s.get("id") != story_id]
    tpl["video_stories"] = stories
    saved = await save_branding_template(tpl)

    return {
        "success": True,
        "video_stories": saved.get("video_stories", []),
        "message": "Видео сторис удалено"
    }


@api_router.put("/settings/outreach/stories/{story_id}/caption")
async def update_story_caption_endpoint(story_id: str, payload: Dict[str, Any] = Body(...)):
    """Обновляет подпись к видео-сторис."""
    from services.profile_branding import get_branding_template, save_branding_template

    new_caption = payload.get("caption", "").strip()
    tpl = await get_branding_template()
    for s in tpl.get("video_stories", []):
        if s.get("id") == story_id:
            s["caption"] = new_caption
            break
    saved = await save_branding_template(tpl)
    return {"success": True, "video_stories": saved.get("video_stories", [])}


@api_router.post("/accounts/apply-outreach-template")
async def apply_outreach_template_endpoint(payload: Dict[str, Any] = Body(default={})):
    """
    Применяет сохраненный профильный шаблон (имя, био, аватарка)
    к одному или ко всем активным OUTREACH аккаунтам.
    """
    from services.profile_branding import apply_branding_to_all_outreach, apply_branding_to_account
    target_acc_id = payload.get("account_id")
    if target_acc_id:
        return await apply_branding_to_account(int(target_acc_id))
    return await apply_branding_to_all_outreach()


@api_router.post("/orders/batch-outreach")
async def batch_send_outreach_endpoint(payload: Dict[str, Any] = Body(default={})):
    """Массовая отправка сформированных черновиков откликов фаундером."""
    from services.outreach_pool import outreach_manager
    order_ids = payload.get("order_ids")
    return await outreach_manager.batch_send_drafts(order_ids=order_ids)


@api_router.get("/spam/reviews")
async def get_spam_reviews_endpoint(status: Optional[str] = "pending"):
    """Возвращает очередь подозрительных бот-ответов для фаундер-ревью."""
    from services.spam_detector import get_spam_reviews
    reviews = await get_spam_reviews(status=status)
    return {"reviews": reviews, "total": len(reviews)}


@api_router.post("/spam/reviews/{order_id}/confirm")
async def confirm_spam_review_endpoint(order_id: int, payload: Dict[str, Any] = Body(default={})):
    """
    Фаундер подтверждает, что ответ является спамом / ботом-прокладкой:
    - Автор вносится в Spammer Blacklist (навсегда игнорируется).
    - Заказ помечается статусом SCAM_PROCLADKA.
    """
    from services.spam_detector import confirm_spam_review
    comment = payload.get("comment", "")
    return await confirm_spam_review(order_id, comment=comment)


@api_router.post("/spam/reviews/{order_id}/reject")
async def reject_spam_review_endpoint(order_id: int, payload: Dict[str, Any] = Body(default={})):
    """
    Фаундер отклоняет подозрение в спаме:
    - Автор НЕ блокируется.
    - Заказ восстанавливается в статус REPLIED.
    """
    from services.spam_detector import reject_spam_review
    comment = payload.get("comment", "")
    return await reject_spam_review(order_id, comment=comment)


@api_router.get("/spam/blacklist")
async def get_spammer_blacklist_endpoint():
    """Возвращает список авторов в черном списке спамеров."""
    from services.spam_detector import get_spammer_blacklist
    blacklist = await get_spammer_blacklist()
    return {"blacklist": blacklist, "total": len(blacklist)}


@api_router.delete("/spam/blacklist/{identifier}")
async def delete_spammer_from_blacklist_endpoint(identifier: str):
    """Снимает бан со спамера по юзернейму или ID."""
    from services.spam_detector import remove_author_from_blacklist
    success = await remove_author_from_blacklist(identifier)
    return {"success": success, "identifier": identifier}


@api_router.post("/outreach/check-replies")
async def check_outreach_replies_endpoint():
    """Ручной запуск сканирования входящих сообщений на OUTREACH аккаунтах."""
    from services.outreach_pool import outreach_manager
    res = await outreach_manager.check_outreach_replies()
    return {"success": True, "result": res}


@api_router.post("/orders/{order_id}/change-niche")
async def change_order_niche_endpoint(order_id: int, payload: Dict[str, Any] = Body(...)):
    """
    Смена рубрики заказа фаундером с фиксацией комментария для обучения ИИ.
    """
    new_niche = payload.get("new_niche")
    if not new_niche:
        raise HTTPException(status_code=400, detail="Не указана новая рубрика")
    comment = payload.get("comment", "")
    regenerate_pitch = payload.get("regenerate_pitch", True)

    async with get_db_session() as session:
        stmt = select(Order).where(Order.id == order_id)
        res = await session.execute(stmt)
        order = res.scalars().first()
        if not order:
            raise HTTPException(status_code=404, detail="Заказ не найден")

        old_niche = order.market_niche
        order.market_niche = new_niche
        target_niches = await get_active_target_niches(session)
        if new_niche not in target_niches:
            if order.status in ["APPROVED", "PENDING_APPROVAL", "QUALIFIED"]:
                order.status = "NEW"
        if comment:
            base_reason = order.score_reason or ""
            order.score_reason = f"{base_reason} [Рубрика изменена: {new_niche} ({comment})]".strip()

        if regenerate_pitch and order.status not in ["SENT", "REPLIED"] and not order.client_replied:
            from services.outreach_pool import outreach_manager
            from services.pitch_generator import build_outreach_pitch
            outreach_cfg = await outreach_manager.get_outreach_settings()
            order.proposed_pitch = build_outreach_pitch(
                raw_text=order.raw_text,
                source_channel=order.source_channel,
                template=outreach_cfg.get("template"),
                max_quote_len=outreach_cfg.get("max_quote_len", 250),
                market_niche=new_niche,
            )

        await session.commit()
        order_dict = order.to_dict()

    # Сохраняем прецедент в базу Few-Shot обучения
    try:
        from services.niche_learning import save_niche_correction
        await save_niche_correction(
            order_id=order_id,
            old_niche=old_niche,
            new_niche=new_niche,
            comment=comment,
            post_text=order_dict.get("raw_text", "")
        )
    except Exception as e_learn:
        pass

    await notifier.broadcast_ws("ORDER_STAGE_CHANGED", order_dict)
    return {"success": True, "order": order_dict, "message": f"Рубрика изменена на «{new_niche}». Прецедент сохранен для обучения ИИ."}


@api_router.post("/orders/{order_id}/save-pitch")
async def save_order_pitch_endpoint(order_id: int, payload: Dict[str, Any] = Body(...)):
    """Сохраняет отредактированный черновик отклика по заказу."""
    pitch = payload.get("pitch", "")
    async with get_db_session() as session:
        stmt = select(Order).where(Order.id == order_id)
        res = await session.execute(stmt)
        order = res.scalars().first()
        if not order:
            raise HTTPException(status_code=404, detail="Заказ не найден")

        order.proposed_pitch = pitch
        await session.commit()
        order_dict = order.to_dict()

    return {"success": True, "pitch": pitch, "order_id": order_id}


@api_router.post("/orders/{order_id}/regenerate-pitch")
async def regenerate_order_pitch_endpoint(order_id: int):
    """Принудительно перегенерирует черновик отклика по актуальному шаблону."""
    from services.outreach_pool import outreach_manager
    from services.pitch_generator import build_outreach_pitch

    async with get_db_session() as session:
        stmt = select(Order).where(Order.id == order_id)
        res = await session.execute(stmt)
        order = res.scalars().first()
        if not order:
            raise HTTPException(status_code=404, detail="Заказ не найден")

        outreach_cfg = await outreach_manager.get_outreach_settings()
        new_pitch = build_outreach_pitch(
            raw_text=order.raw_text,
            source_channel=order.source_channel,
            template=outreach_cfg.get("template"),
            max_quote_len=outreach_cfg.get("max_quote_len", 250),
            market_niche=order.market_niche,
        )
        order.proposed_pitch = new_pitch
        await session.commit()
        order_dict = order.to_dict()

    await notifier.broadcast_ws("ORDER_STAGE_CHANGED", order_dict)
    return {"success": True, "pitch": new_pitch, "order": order_dict}


@api_router.get("/orders/niche-corrections")
async def get_niche_corrections_api_endpoint(limit: int = 50):
    """Возвращает историю ручных исправлений рубрик."""
    from services.niche_learning import get_niche_corrections
    corrections = await get_niche_corrections(limit=limit)
    return {"corrections": corrections, "total": len(corrections)}


@api_router.post("/orders/backfill-pitches")
async def backfill_order_pitches_endpoint():
    """
    Заполняет черновики откликов для всех целевых заказов,
    у которых черновик ранее отсутствовал.
    """
    from services.outreach_pool import outreach_manager
    from services.pitch_generator import build_outreach_pitch
    outreach_cfg = await outreach_manager.get_outreach_settings()

    async with get_db_session() as session:
        target_niches = await get_active_target_niches(session)
        stmt = select(Order).where(
            (Order.proposed_pitch == None) | (Order.proposed_pitch == ""),
            Order.status.in_(["APPROVED", "QUALIFIED", "PENDING_APPROVAL"]),
            Order.market_niche.in_(target_niches)
        )
        orders = (await session.execute(stmt)).scalars().all()
        count = 0
        for o in orders:
            o.proposed_pitch = build_outreach_pitch(
                raw_text=o.raw_text,
                source_channel=o.source_channel,
                template=outreach_cfg.get("template"),
                max_quote_len=outreach_cfg.get("max_quote_len", 250),
                market_niche=o.market_niche,
            )
            count += 1
        await session.commit()

    return {"success": True, "backfilled_count": count, "message": f"Черновики сформированы для {count} заказов."}








