import json
import asyncio
from datetime import datetime, timezone
from typing import Dict, Any, Optional
from sqlalchemy import select, or_
from database.connection import get_db_session
from database.models import Order, ChannelStat
from services.deduplication import compute_content_hash
from services.ai_service import ai_service, is_foreign_text
from services.approval_notifier import notifier
from services.scoring import extract_order_contact

# Глобальный блокировщик и реестр сообщений в обработке для предотвращения race condition
_pipeline_lock = asyncio.Lock()
_in_flight_hashes: set = set()


async def process_incoming_message(
    source_channel: str,
    raw_text: str,
    source_message_id: Optional[int] = None,
    author_username: Optional[str] = None,
    author_id: Optional[int] = None
) -> Dict[str, Any]:
    """
    Единый конвейер обработки входящего поста из Telegram:
    - Защита от race condition и параллельного дублирования постов
    - Скоринг привлекательности (0-100) (с ИИ или по правилам)
    - Выделение неадекватных лоукост-заказов («аналог ТГ за 5к»)
    - Кросс-канальная дедупликация (исключает одинаковые посты от одного автора в разных каналах)
    - Сохранение в БД с гарантией уникальности
    - Мгновенное оповещение фаундера (SLA 5 минут)
    """
    extracted_contact = extract_order_contact(author_username, raw_text, source_channel=source_channel)
    content_hash = compute_content_hash(raw_text, contact=extracted_contact)

    # 1. Быстрая проверка в БД перед блокировкой
    async with get_db_session() as session:
        if content_hash:
            dup_stmt = select(Order).where(Order.content_hash == content_hash)
            existing = (await session.execute(dup_stmt)).scalars().first()
            if existing:
                return existing.to_dict()

        if source_channel and source_message_id:
            msg_stmt = select(Order).where(
                Order.source_channel == source_channel,
                Order.source_message_id == source_message_id
            )
            existing_msg = (await session.execute(msg_stmt)).scalars().first()
            if existing_msg:
                return existing_msg.to_dict()

    # 2. Регистрация в реестре активной обработки (защита от race condition)
    if content_hash:
        async with _pipeline_lock:
            while content_hash in _in_flight_hashes:
                # Параллельная задача прямо сейчас обрабатывает этот оффер
                await asyncio.sleep(0.08)
                async with get_db_session() as session:
                    dup_stmt = select(Order).where(Order.content_hash == content_hash)
                    existing = (await session.execute(dup_stmt)).scalars().first()
                    if existing:
                        return existing.to_dict()
            _in_flight_hashes.add(content_hash)

    try:
        # 3. Проверяем необходимость перевода на русский язык
        translated_text = None
        if is_foreign_text(raw_text):
            try:
                translated_text = await ai_service.translate_to_russian(raw_text)
            except Exception:
                pass

        # Скоринг проводим с учетом русского перевода
        eval_text = f"{raw_text}\n{translated_text}" if translated_text else raw_text
        eval_result = await ai_service.analyze_and_pitch(eval_text, source_channel=source_channel)
        if eval_result.get("status") == "CHAT_CHATTER":
            return {"status": "ignored", "reason": "CHAT_CHATTER"}

        # 4. Транзакционное сохранение с двойной проверкой (Double-Checked Locking)
        async with get_db_session() as session:
            if content_hash:
                dup_stmt = select(Order).where(Order.content_hash == content_hash)
                existing = (await session.execute(dup_stmt)).scalars().first()
                if existing:
                    return existing.to_dict()

            if source_channel and source_message_id:
                msg_stmt = select(Order).where(
                    Order.source_channel == source_channel,
                    Order.source_message_id == source_message_id
                )
                existing_msg = (await session.execute(msg_stmt)).scalars().first()
                if existing_msg:
                    return existing_msg.to_dict()

            # Сохраняем заказ в БД
            order = Order(
                source_channel=source_channel,
                source_message_id=source_message_id,
                author_username=author_username,
                author_id=author_id,
                lead_contact=extracted_contact,
                content_hash=content_hash,
                market_niche=eval_result.get("market_niche"),
                raw_text=raw_text,
                clean_text=eval_result["clean_text"],
                translated_text=translated_text,
                budget_raw=eval_result["budget_raw"],
                budget_rub=eval_result["budget_rub"],
                score=eval_result["score"],
                score_reason=eval_result["score_reason"],
                score_breakdown_json=json.dumps({
                    "is_underpriced": eval_result["is_underpriced"],
                    "requires_approval": eval_result["requires_approval"]
                }, ensure_ascii=False),
                status=eval_result["status"],
                proposed_pitch=eval_result["proposed_pitch"],
                detected_at=datetime.now(timezone.utc)
            )
            session.add(order)
            
            # Обновляем статистику канала
            stmt_ch = select(ChannelStat).where(ChannelStat.channel_name == source_channel)
            res_ch = await session.execute(stmt_ch)
            channel = res_ch.scalars().first()
            if not channel:
                channel = ChannelStat(
                    channel_name=source_channel,
                    total_posts=0,
                    high_score_orders=0,
                    spam_detected=0,
                    replies_converted=0
                )
                session.add(channel)
                
            channel.total_posts = (channel.total_posts or 0) + 1
            channel.last_post_at = datetime.now(timezone.utc)
            if eval_result["status"] == "SCAM_PROCLADKA":
                channel.spam_detected = (channel.spam_detected or 0) + 1
                channel.is_blacklisted = True
                channel.blacklist_reason = eval_result.get("score_reason") or "Спам / скам-прокладка"
            elif eval_result["score"] >= 75:
                channel.high_score_orders = (channel.high_score_orders or 0) + 1

            try:
                await session.commit()
                order_dict = order.to_dict()
            except Exception:
                await session.rollback()
                # При параллельном конфликте (IntegrityError) возвращаем уже закоммиченный заказ
                if content_hash:
                    dup_stmt = select(Order).where(Order.content_hash == content_hash)
                    existing = (await session.execute(dup_stmt)).scalars().first()
                    if existing:
                        return existing.to_dict()
                raise

    finally:
        if content_hash:
            async with _pipeline_lock:
                _in_flight_hashes.discard(content_hash)

    # Если обнаружен спам или скам-прокладка — автоматическая отписка со всех аккаунтов и блокировка
    if eval_result["status"] == "SCAM_PROCLADKA":
        try:
            from services.channel_manager import channel_manager
            await channel_manager.unsubscribe_and_blacklist_channel(
                channel_name_or_username=source_channel,
                reason=eval_result.get("score_reason") or "Спам / скам-прокладка"
            )
        except Exception as e:
            print(f"Ошибка авто-отписки от спам-канала {source_channel}: {e}")

    # Уведомляем фаундера о новом заказе
    if eval_result.get("requires_approval") or eval_result.get("status") == "APPROVED":
        await notifier.notify_founder(order_dict["id"])

    return order_dict

    # Если обнаружен спам или скам-прокладка — автоматическая отписка со всех аккаунтов и блокировка
    if eval_result["status"] == "SCAM_PROCLADKA":
        try:
            from services.channel_manager import channel_manager
            await channel_manager.unsubscribe_and_blacklist_channel(
                channel_name_or_username=source_channel,
                reason=eval_result.get("score_reason") or "Спам / скам-прокладка"
            )
        except Exception as e:
            print(f"Ошибка авто-отписки от спам-канала {source_channel}: {e}")

    # Уведомляем фаундера о новом заказе
    if eval_result.get("requires_approval") or eval_result.get("status") == "APPROVED":
        await notifier.notify_founder(order_dict["id"])

    return order_dict
