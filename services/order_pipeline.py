import re
import json
import asyncio
from datetime import datetime, timezone, timedelta
from typing import Dict, Any, Optional
from sqlalchemy import select, or_, and_, func
from database.connection import get_db_session
from database.models import Order, ChannelStat, SystemSetting
from services.deduplication import compute_content_hash
from services.ai_service import ai_service, is_foreign_text
from services.approval_notifier import notifier
from services.scoring import extract_order_contact
from services.spam_detector import is_author_blacklisted, check_for_bot_spam
from services.outreach_pool import outreach_manager
from services.pitch_generator import build_outreach_pitch

# Глобальный блокировщик и реестр сообщений в обработке для предотвращения race condition
_pipeline_lock = asyncio.Lock()
_in_flight_hashes: set = set()

# Окно дедупликации повторных постов (24 часа). Посты спустя >24ч считаются повторным актуальным поиском заказчика.
DEDUP_WINDOW_HOURS = 24


def _normalize_contact_handle(val: Optional[str]) -> str:
    """Нормализует контакт/юзернейм для сравнения авторов без учета регистра и @."""
    if not val:
        return ""
    return val.strip().lstrip("@").lower()


def _merge_source_channels(existing_channels: Optional[str], new_channel: Optional[str]) -> str:
    """Объединяет несколько источников объявления в одну строку через запятую без дублей."""
    items = []
    for raw in (existing_channels or "", new_channel or ""):
        for part in raw.split(","):
            ch = part.strip()
            if not ch:
                continue
            if not ch.startswith("@") and not ch.startswith("http") and not ch.startswith("t.me") and " " not in ch:
                ch = f"@{ch}"
            if ch.lower() not in [x.lower() for x in items]:
                items.append(ch)
    return ", ".join(items)


async def _find_recent_author_order(
    session,
    contact: Optional[str],
    author_username: Optional[str],
    now: datetime
) -> Optional[Order]:
    """Ищет подходящий (не отбракованный) заказ от того же автора/контакта за последние 24 часа."""
    handles = [h for h in {_normalize_contact_handle(contact), _normalize_contact_handle(author_username)} if h]
    if not handles:
        return None

    cutoff = (now - timedelta(hours=DEDUP_WINDOW_HOURS)).replace(tzinfo=None)
    conds = []
    for h in handles:
        conds.append(func.lower(func.ltrim(Order.lead_contact, "@")) == h)
        conds.append(func.lower(func.ltrim(Order.author_username, "@")) == h)

    stmt = (
        select(Order)
        .where(
            Order.detected_at >= cutoff,
            ~Order.status.in_(["SCAM_PROCLADKA", "REJECTED"]),
            or_(*conds)
        )
        .order_by(Order.id.desc())
        .limit(1)
    )
    return (await session.execute(stmt)).scalars().first()


async def _merge_duplicate_order_sources(
    session,
    existing: Order,
    source_channel: Optional[str]
) -> bool:
    """Склеивает новый источник с существующим заказом того же автора и обновляет черновик отклика."""
    merged = _merge_source_channels(existing.source_channel, source_channel)
    if merged == (existing.source_channel or ""):
        return False

    existing.source_channel = merged
    if existing.status not in ["SENT", "REPLIED"] and existing.sent_at is None and not existing.client_replied:
        outreach_cfg = await outreach_manager.get_outreach_settings()
        existing.proposed_pitch = build_outreach_pitch(
            raw_text=existing.raw_text,
            source_channel=merged,
            template=outreach_cfg.get("template"),
            max_quote_len=outreach_cfg.get("max_quote_len", 250)
        )
    if "[Склеено из нескольких групп]" not in (existing.score_reason or ""):
        base = existing.score_reason or ""
        existing.score_reason = f"{base} [Склеено из нескольких групп]".strip()
    await session.commit()
    return True


def _reactivate_existing_order(
    existing: Order,
    now: datetime,
    source_channel: str,
    source_message_id: Optional[int],
    author_username: Optional[str],
    raw_text: str,
    eval_result: Optional[Dict[str, Any]] = None
) -> None:
    """
    Реактивирует существующий заказ при повторной публикации заказчиком спустя >24 часов:
    - Обновляет дату детекта на текущую (заказ перемещается на самый верх воронки).
    - Привязывает ссылку к новому посту в Telegram.
    - Перезапускает таймер SLA 5 минут.
    - Добавляет пометку о повторном поиске заказчика.
    """
    existing_dt = existing.detected_at
    if existing_dt and existing_dt.tzinfo is None:
        existing_dt = existing_dt.replace(tzinfo=timezone.utc)
    time_diff = (now - existing_dt).total_seconds() if existing_dt else 999999
    days_ago = max(1, int(time_diff // 86400))

    existing.detected_at = now
    existing.source_channel = source_channel
    if source_message_id:
        existing.source_message_id = source_message_id
    if author_username:
        existing.author_username = author_username
    existing.raw_text = raw_text

    # Если заказ еще не дошел до стадии отправленного питча или ответа
    if existing.status in ["APPROVED", "PENDING_APPROVAL", "EXPIRED", "NEEDS_REVIEW", "NEW", "BORDERLINE"]:
        if eval_result:
            existing.status = eval_result.get("status", "NEW")
            existing.score = eval_result.get("score", existing.score)
            base_reason = eval_result.get("score_reason") or existing.score_reason or ""
            existing.score_reason = f"{base_reason} [Повторный поиск спустя {days_ago} дн.]".strip()
            if eval_result.get("market_niche"):
                existing.market_niche = eval_result.get("market_niche")
        else:
            base_reason = existing.score_reason or ""
            existing.score_reason = f"{base_reason} [Повторный поиск спустя {days_ago} дн.]".strip()
        existing.decision_at = None
        existing.response_time_seconds = None
    elif existing.status in ["SENT", "REPLIED"] or existing.client_replied:
        base_reason = existing.score_reason or ""
        existing.score_reason = f"{base_reason} [Клиент повторил публикацию спустя {days_ago} дн.]".strip()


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
    - Скользящее временное окно дедупликации (DEDUP_WINDOW_HOURS = 24)
    - Реактивация повторных заказов спустя >24 часов (поднятие в топ, перезапуск SLA)
    - Скоринг привлекательности (0-100) (с ИИ или по правилам)
    - Выделение неадекватных лоукост-заказов («аналог ТГ за 5к»)
    - Сохранение в БД с гарантией уникальности
    - Мгновенное оповещение фаундера (SLA 5 минут)
    """
    now = datetime.now(timezone.utc)
    extracted_contact = extract_order_contact(author_username, raw_text, source_channel=source_channel, author_id=author_id)
    content_hash = compute_content_hash(raw_text, contact=extracted_contact)

    # 0. Строгий фильтр: проверка черного списка спамеров (Spammer Blacklist)
    is_blacklisted = await is_author_blacklisted(author_username, author_id)
    if not is_blacklisted and extracted_contact:
        is_blacklisted = await is_author_blacklisted(extracted_contact, None)
    if not is_blacklisted and raw_text:
        is_b_spam, _, b_target = check_for_bot_spam(raw_text)
        if is_b_spam and b_target:
            is_blacklisted = await is_author_blacklisted(b_target, None)
            if is_blacklisted:
                author_username = b_target

    if is_blacklisted:
        spammer_name = author_username or extracted_contact or "спамер"
        clean_uname = spammer_name.strip().lstrip("@")
        logger.info(f"🚫 Пост от заблокированного автора @{clean_uname} отсеян напрямую в спам")
        async with get_db_session() as session:
            existing = None
            if content_hash:
                dup_stmt = select(Order).where(Order.content_hash == content_hash)
                existing = (await session.execute(dup_stmt)).scalars().first()
            if not existing and source_channel and source_message_id:
                msg_stmt = select(Order).where(
                    Order.source_channel == source_channel,
                    Order.source_message_id == source_message_id
                )
                existing = (await session.execute(msg_stmt)).scalars().first()
            if existing:
                return existing.to_dict()

            order = Order(
                source_channel=source_channel,
                source_message_id=source_message_id,
                author_username=author_username,
                author_id=author_id,
                raw_text=raw_text,
                clean_text=clean_text(raw_text),
                budget_raw="0",
                budget_rub=0.0,
                score=0,
                score_reason=f"Автор @{clean_uname} находится в черном списке спамеров",
                status="SCAM_PROCLADKA",
                lead_status="SPAM",
                market_niche="Не определена",
                lead_contact=extracted_contact,
                post_url=format_post_url(source_channel, source_message_id),
                content_hash=content_hash,
                detected_at=now,
                decision_at=now,
                client_replied=False
            )
            session.add(order)
            try:
                await session.commit()
                return order.to_dict()
            except Exception:
                await session.rollback()
                return {"status": "SCAM_PROCLADKA", "reason": "AUTHOR_BLACKLISTED"}

    # 1. Быстрая проверка в БД перед блокировкой
    async with get_db_session() as session:
        existing = None
        if content_hash:
            dup_stmt = select(Order).where(Order.content_hash == content_hash)
            existing = (await session.execute(dup_stmt)).scalars().first()

        if not existing and source_channel and source_message_id:
            msg_stmt = select(Order).where(
                Order.source_channel == source_channel,
                Order.source_message_id == source_message_id
            )
            existing = (await session.execute(msg_stmt)).scalars().first()

        if existing:
            existing_dt = existing.detected_at
            if existing_dt and existing_dt.tzinfo is None:
                existing_dt = existing_dt.replace(tzinfo=timezone.utc)
            time_diff = (now - existing_dt).total_seconds() if existing_dt else 999999

            # Если заказ пришел менее 24 часов назад — склеиваем источник и не создаем дубль
            if time_diff < DEDUP_WINDOW_HOURS * 3600:
                await _merge_duplicate_order_sources(session, existing, source_channel)
                return existing.to_dict()

            # Прошло >= 24 часов (например, 2-3 дня): заказчик повторно ищет исполнителя!
            # Переводим на полный цикл скоринга и реактивации ниже
        else:
            # Склейка разных по хэшу объявлений от одного и того же автора за последние 24 часа
            recent_author_order = await _find_recent_author_order(session, extracted_contact, author_username, now)
            if recent_author_order:
                await _merge_duplicate_order_sources(session, recent_author_order, source_channel)
                return recent_author_order.to_dict()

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
                        existing_dt = existing.detected_at
                        if existing_dt and existing_dt.tzinfo is None:
                            existing_dt = existing_dt.replace(tzinfo=timezone.utc)
                        time_diff = (now - existing_dt).total_seconds() if existing_dt else 999999
                        if time_diff < DEDUP_WINDOW_HOURS * 3600:
                            return existing.to_dict()
            _in_flight_hashes.add(content_hash)

    try:
        # 3. Сначала zero-cost эвристический пре-фильтр (не тратим AI-квоту на перевод спама и аренды жилья!)
        eval_result = await ai_service.analyze_and_pitch(raw_text, source_channel=source_channel)

        translated_text = None
        eval_text = raw_text
        if eval_result.get("status") not in ["SCAM_PROCLADKA", "REJECTED"] and is_foreign_text(raw_text):
            # Иностранный CHAT_CHATTER переводим только если есть признаки IT/digital-найма (иначе это флуд/спам)
            has_foreign_order_hint = bool(re.search(
                r"\b(looking for|need a|hiring|freelance|developer|bot|python|website|landing|design|seo|marketing|ads|smm)\b",
                raw_text,
                re.IGNORECASE
            ))
            if eval_result.get("status") != "CHAT_CHATTER" or has_foreign_order_hint:
                try:
                    translated_text = await ai_service.translate_to_russian(raw_text)
                except Exception:
                    pass
                if translated_text:
                    eval_text = f"{raw_text}\n{translated_text}"
                    eval_result = await ai_service.analyze_and_pitch(eval_text, source_channel=source_channel)

        if eval_result.get("status") == "CHAT_CHATTER":
            return {"status": "ignored", "reason": "CHAT_CHATTER"}

        # Проверяем, входит ли хотя бы одна из обнаруженных ниш в выбранные целевые ниши фаундера
        niche = eval_result.get("market_niche")
        matched_niches = eval_result.get("matched_niches") or ([niche] if niche else [])
        active_niches = None
        is_niche_active = True
        async with get_db_session() as session:
            stmt_n = select(SystemSetting).where(SystemSetting.key == "target_niches")
            setting_n = (await session.execute(stmt_n)).scalars().first()
            if setting_n and setting_n.value:
                try:
                    parsed_niches = json.loads(setting_n.value)
                    if isinstance(parsed_niches, list) and parsed_niches:
                        active_niches = parsed_niches
                        matching_active = [n for n in matched_niches if n in active_niches]
                        is_niche_active = bool(matching_active)
                        if matching_active:
                            eval_result["market_niche"] = matching_active[0]
                except Exception:
                    pass

        # Если ни одна из рубрик не входит в целевые ниши фаундера — заказ не одобряется и не идет в отобраны
        if not is_niche_active and eval_result.get("status") not in ["SCAM_PROCLADKA", "REJECTED"]:
            eval_result["status"] = "NEW"
            eval_result["requires_approval"] = False

        # ИИ-верификация запускается всегда как самый последний шаг ПОСЛЕ этапа фильтра целевых ниш
        if is_niche_active and eval_result.get("status") not in ["SCAM_PROCLADKA", "REJECTED", "CHAT_CHATTER"]:
            eval_result = await ai_service.verify_order_with_ai(
                eval_text,
                eval_result,
                active_niches=active_niches
            )
            ai_enabled = ai_service.active_provider != "heuristic" and bool(ai_service.gemini_pool.keys or ai_service.openai_api_key)
            if ai_enabled and not eval_result.get("ai_used"):
                # При сбое ИИ не пускаем заказ в «Отобраны» — ставим в очередь повторной ИИ-проверки
                base_reason = eval_result.get("score_reason") or ""
                if "[Требует повторной ИИ-проверки]" not in base_reason:
                    eval_result["score_reason"] = f"[Требует повторной ИИ-проверки] {base_reason}".strip()
                eval_result["status"] = "NEEDS_REVIEW"
                eval_result["requires_approval"] = False
            else:
                verified_niche = eval_result.get("market_niche")
                if active_niches and eval_result.get("status") not in ["SCAM_PROCLADKA", "REJECTED"]:
                    if not verified_niche or verified_niche not in active_niches:
                        is_niche_active = False
                        eval_result["status"] = "NEW"
                        eval_result["requires_approval"] = False

        # Гарантируем формирование персонализированного отклика строго по шаблону аутрича
        outreach_cfg = await outreach_manager.get_outreach_settings()
        if not eval_result.get("proposed_pitch") or eval_result.get("proposed_pitch") == "Привет! Готов быстро и надежно реализовать твой проект на Python.":
            eval_result["proposed_pitch"] = build_outreach_pitch(
                raw_text=raw_text,
                source_channel=source_channel,
                template=outreach_cfg.get("template"),
                max_quote_len=outreach_cfg.get("max_quote_len", 250),
                market_niche=eval_result.get("market_niche"),
                custom_offer=eval_result.get("demo_offer"),
            )

        # 4. Транзакционное сохранение или реактивация существующего заказа
        is_reactivation = False
        async with get_db_session() as session:
            existing = None
            if content_hash:
                dup_stmt = select(Order).where(Order.content_hash == content_hash)
                existing = (await session.execute(dup_stmt)).scalars().first()

            if not existing and source_channel and source_message_id:
                msg_stmt = select(Order).where(
                    Order.source_channel == source_channel,
                    Order.source_message_id == source_message_id
                )
                existing = (await session.execute(msg_stmt)).scalars().first()

            if existing:
                existing_dt = existing.detected_at
                if existing_dt and existing_dt.tzinfo is None:
                    existing_dt = existing_dt.replace(tzinfo=timezone.utc)
                time_diff = (now - existing_dt).total_seconds() if existing_dt else 999999

                # Если сообщение пришло внутри 24-часового окна — склеиваем источник и возвращаем оригинал
                if time_diff < DEDUP_WINDOW_HOURS * 3600:
                    await _merge_duplicate_order_sources(session, existing, source_channel)
                    return existing.to_dict()

                # Спустя >= 24 часов (2-3+ дня): реактивируем заказ!
                is_reactivation = True
                _reactivate_existing_order(
                    existing=existing,
                    now=now,
                    source_channel=source_channel,
                    source_message_id=source_message_id,
                    author_username=author_username,
                    raw_text=raw_text,
                    eval_result=eval_result
                )
                await session.commit()
                order_dict = existing.to_dict()
            else:
                # Новый уникальный заказ — создаем запись в БД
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
                    detected_at=now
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
                channel.last_post_at = now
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

    # Уведомляем фаундера о новом или повторно активированном заказе (только по целевым нишам)
    if (eval_result.get("requires_approval") or eval_result.get("status") == "APPROVED" or is_reactivation) and is_niche_active:
        await notifier.notify_founder(order_dict["id"])
        await notifier.broadcast_ws("NEW_PENDING_ORDER" if not is_reactivation else "ORDER_STAGE_CHANGED", order_dict)

    # 5. Авто-отправка отклика при включенном режиме «Полный автомат» (Full Auto) — СТРОГО только целевые ниши и не NEEDS_REVIEW
    if is_niche_active and outreach_cfg.get("mode") == "full_auto" and eval_result.get("status") not in ["SCAM_PROCLADKA", "REJECTED", "CHAT_CHATTER", "NEEDS_REVIEW"]:
        min_score = outreach_cfg.get("min_auto_score", 75)
        if eval_result.get("score", 0) >= min_score and extracted_contact:
            # Запускаем авто-отправку отклика через пул аутрич-аккаунтов
            asyncio.create_task(notifier.approve_order(order_dict["id"], custom_pitch=eval_result.get("proposed_pitch")))

    return order_dict


async def retry_failed_ai_verifications(batch_limit: int = 10) -> int:
    """
    Повторно проверяет заказы, которые при сбое ИИ попали в NEEDS_REVIEW
    с пометкой [Требует повторной ИИ-проверки].
    """
    if ai_service.active_provider == "heuristic" or (not ai_service.gemini_pool.keys and not ai_service.openai_api_key):
        return 0

    processed_count = 0
    notify_ids = []
    auto_send_ids = []

    async with get_db_session() as session:
        stmt_n = select(SystemSetting).where(SystemSetting.key == "target_niches")
        setting_n = (await session.execute(stmt_n)).scalars().first()
        active_niches = None
        if setting_n and setting_n.value:
            try:
                parsed_n = json.loads(setting_n.value)
                if isinstance(parsed_n, list) and parsed_n:
                    active_niches = parsed_n
            except Exception:
                pass

        stmt = (
            select(Order)
            .where(
                Order.status == "NEEDS_REVIEW",
                Order.score_reason.like("%[Требует повторной ИИ-проверки]%")
            )
            .order_by(Order.detected_at.desc())
            .limit(batch_limit)
        )
        orders = (await session.execute(stmt)).scalars().all()
        if not orders:
            return 0

        outreach_cfg = await outreach_manager.get_outreach_settings()
        is_full_auto = outreach_cfg.get("mode") == "full_auto"
        min_auto_score = outreach_cfg.get("min_auto_score", 75)

        for order in orders:
            eval_text = f"{order.raw_text}\n{order.translated_text}" if order.translated_text else order.raw_text
            h_res = {
                "score": order.score,
                "status": "APPROVED" if order.score >= 80 else "PENDING_APPROVAL",
                "market_niche": order.market_niche,
                "score_reason": order.score_reason,
            }
            res = await ai_service.verify_order_with_ai(eval_text, h_res, active_niches=active_niches)
            if not res.get("ai_used"):
                continue

            processed_count += 1
            if res.get("status") == "REJECTED":
                order.status = "REJECTED"
                order.score = 10
                order.score_reason = res.get("score_reason")
            else:
                verified_niche = res.get("market_niche")
                if verified_niche:
                    order.market_niche = verified_niche
                order.score_reason = res.get("score_reason")

                if active_niches and order.market_niche not in active_niches:
                    order.status = "NEW"
                else:
                    if res.get("demo_offer") or not order.proposed_pitch or "Готов обсудить задачу и реализовать проект." in (order.proposed_pitch or ""):
                        order.proposed_pitch = build_outreach_pitch(
                            raw_text=order.raw_text,
                            source_channel=order.source_channel,
                            template=outreach_cfg.get("template"),
                            max_quote_len=outreach_cfg.get("max_quote_len", 250),
                            market_niche=order.market_niche,
                            custom_offer=res.get("demo_offer"),
                        )
                    is_underpriced = False
                    if order.score_breakdown_json:
                        try:
                            is_underpriced = bool(json.loads(order.score_breakdown_json).get("is_underpriced"))
                        except Exception:
                            pass
                    requires_approval = (20 <= order.score < 80) or is_underpriced
                    order.status = "PENDING_APPROVAL" if requires_approval else ("APPROVED" if order.score >= 80 else "REJECTED")
                    if order.status in ("APPROVED", "PENDING_APPROVAL"):
                        notify_ids.append(order.id)
                        if is_full_auto and order.score >= min_auto_score and order.lead_contact:
                            auto_send_ids.append((order.id, order.proposed_pitch))

        await session.commit()

    for oid in notify_ids:
        try:
            await notifier.notify_founder(oid)
        except Exception:
            pass

    for oid, pitch in auto_send_ids:
        asyncio.create_task(notifier.approve_order(oid, custom_pitch=pitch))

    return processed_count
