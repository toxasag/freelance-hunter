import os
import json
import asyncio
import logging
from datetime import datetime, timezone, timedelta
from typing import Optional, Tuple, Dict, Any, List
from sqlalchemy import select, or_

from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.errors import (
    FloodWaitError,
    UserPrivacyRestrictedError,
    PeerFloodError,
    UserDeactivatedError,
    UserDeactivatedBanError,
    RpcCallFailError
)

from config import settings
from database.connection import get_db_session
from database.models import TelegramAccount, SystemSetting, Order, decrypt_session
from services.telegram_auth import CLIENT_DEVICE_PARAMS
from services.pitch_generator import DEFAULT_OUTREACH_TEMPLATE, build_outreach_pitch
from services.spam_detector import check_for_bot_spam, add_spam_review

logger = logging.getLogger(__name__)

DEFAULT_OUTREACH_CONFIG = {
    "mode": "draft",  # "draft" (только черновики) или "full_auto" (авто-отправка)
    "min_auto_score": 75,
    "template": DEFAULT_OUTREACH_TEMPLATE,
    "max_quote_len": 250,
    "auto_branding_enabled": True
}


async def get_outreach_settings() -> Dict[str, Any]:
    """Возвращает настройки режима отправки откликов (Draft vs Full Auto)."""
    async with get_db_session() as session:
        stmt = select(SystemSetting).where(SystemSetting.key == "outreach_settings")
        res = await session.execute(stmt)
        setting = res.scalars().first()
        if setting and setting.value:
            try:
                data = json.loads(setting.value)
                cfg = dict(DEFAULT_OUTREACH_CONFIG)
                cfg.update(data)
                return cfg
            except Exception:
                pass
    return dict(DEFAULT_OUTREACH_CONFIG)


async def save_outreach_settings(data: Dict[str, Any]) -> Dict[str, Any]:
    """Сохраняет настройки режима аутрича."""
    current = await get_outreach_settings()
    if "mode" in data:
        mode = str(data["mode"]).lower()
        if mode in ["draft", "full_auto"]:
            current["mode"] = mode
    if "min_auto_score" in data:
        try:
            current["min_auto_score"] = max(0, min(100, int(data["min_auto_score"])))
        except (ValueError, TypeError):
            pass
    if "template" in data and data["template"]:
        current["template"] = str(data["template"]).strip()
    if "max_quote_len" in data:
        try:
            current["max_quote_len"] = max(50, min(1000, int(data["max_quote_len"])))
        except (ValueError, TypeError):
            pass
    if "auto_branding_enabled" in data:
        current["auto_branding_enabled"] = bool(data["auto_branding_enabled"])

    async with get_db_session() as session:
        stmt = select(SystemSetting).where(SystemSetting.key == "outreach_settings")
        res = await session.execute(stmt)
        setting = res.scalars().first()
        if setting:
            setting.value = json.dumps(current, ensure_ascii=False)
            setting.updated_at = datetime.now(timezone.utc)
        else:
            setting = SystemSetting(
                key="outreach_settings",
                value=json.dumps(current, ensure_ascii=False)
            )
            session.add(setting)
        await session.commit()

    logger.info(f"💾 Настройки аутрича обновлены: mode={current['mode']}, min_score={current['min_auto_score']}")
    return current


class OutreachPoolManager:
    """
    Менеджер пула 10-20 аккаунтов Telegram:
    - LRU-ротация по времени последнего использования.
    - Строгое соблюдение лимита <= 10 сообщений не-контактам в сутки.
    - Отправка только через выделенный OUTREACH пул (сборщики HARVESTER/SCOUT защищены от банов).
    - Обработка ошибок MTProto (FloodWait, UserPrivacyRestricted, PeerFlood).
    - Мониторинг входящих ответов и детекция бот-спама.
    """

    async def get_outreach_settings(self) -> Dict[str, Any]:
        return await get_outreach_settings()

    async def save_outreach_settings(self, data: Dict[str, Any]) -> Dict[str, Any]:
        return await save_outreach_settings(data)

    @staticmethod
    async def reset_daily_limits_if_needed(session=None) -> int:
        """
        Сбрасывает счетчики messages_sent_today = 0 для всех аккаунтов,
        у которых последняя отправка была до начала текущих суток (по МСК, UTC+3)
        или вовсе отсутствует.
        """
        now_utc = datetime.now(timezone.utc)
        now_msk = now_utc + timedelta(hours=3)
        today_start_msk = now_msk.replace(hour=0, minute=0, second=0, microsecond=0)
        today_start_utc = (today_start_msk - timedelta(hours=3)).replace(tzinfo=None)

        async def _do_reset(s):
            stmt = select(TelegramAccount).where(
                TelegramAccount.messages_sent_today > 0,
                or_(
                    TelegramAccount.last_sent_at.is_(None),
                    TelegramAccount.last_sent_at < today_start_utc
                )
            )
            res = await s.execute(stmt)
            accounts_to_reset = res.scalars().all()
            if accounts_to_reset:
                for acc in accounts_to_reset:
                    acc.messages_sent_today = 0
                await s.commit()
                logger.info(f"🔄 Сброшен суточный лимит отправок для {len(accounts_to_reset)} аккаунтов (новый день {today_start_msk.date()})")
                return len(accounts_to_reset)
            return 0

        if session:
            return await _do_reset(session)
        else:
            async with get_db_session() as s:
                return await _do_reset(s)

    async def get_best_available_account(self) -> Optional[TelegramAccount]:
        """Возвращает наименее загруженный доступный аккаунт для отправки (только роль OUTREACH)."""
        async with get_db_session() as session:
            await self.reset_daily_limits_if_needed(session)
            stmt = (
                select(TelegramAccount)
                .where(
                    TelegramAccount.role == "OUTREACH",
                    TelegramAccount.status == "ACTIVE",
                    TelegramAccount.messages_sent_today < settings.outreach_daily_limit
                )
                .order_by(TelegramAccount.last_used_at.asc().nullsfirst())
            )
            result = await session.execute(stmt)
            account = result.scalars().first()
            if account and account.can_send():
                return account

            return None

    async def send_pitch(
        self,
        order_id: int,
        target_username: str,
        pitch_text: str,
        target_user_id: Optional[int] = None
    ) -> Tuple[bool, str, Optional[int], Optional[str]]:
        """
        Отправляет отклик заказчику через выделенный аутрич-пул (роль OUTREACH).
        Аккаунты сборщиков (HARVESTER/SCOUT) защищены от банов и никогда не используются для рассылки.
        """
        clean_username = (target_username or "").strip().lstrip("@")
        if not clean_username and not target_user_id:
            return False, "Не указан контакт заказчика (ни юзернейма, ни ID)", None, None

        # 1. Поиск доступного аккаунта в OUTREACH пуле
        account_id = None
        raw_session = None
        api_id = None
        api_hash = None
        acc_phone = None
        acc_uname = None
        sent_today = 0

        async with get_db_session() as session:
            await self.reset_daily_limits_if_needed(session)
            stmt = select(TelegramAccount).where(
                TelegramAccount.role == "OUTREACH",
                TelegramAccount.status == "ACTIVE",
                TelegramAccount.messages_sent_today < settings.outreach_daily_limit
            ).order_by(TelegramAccount.last_used_at.asc().nullsfirst())
            
            result = await session.execute(stmt)
            account = result.scalars().first()

            if not account or not account.can_send():
                return (
                    False,
                    "Отправка заблокирована: нет доступных аутрич-аккаунтов (роль OUTREACH). Добавьте аккаунты или переключите их роль на OUTREACH в пуле аккаунтов.",
                    None,
                    None
                )

            account_id = account.id
            raw_session = decrypt_session(account.encrypted_session) if account.encrypted_session else ""
            api_id = account.api_id or settings.telegram_api_id
            api_hash = account.api_hash or settings.telegram_api_hash
            acc_phone = account.phone
            acc_uname = account.username
            sent_today = account.messages_sent_today or 0

        if not raw_session:
            return False, f"Ошибка сессии аккаунта #{account_id}: пустая или поврежденная сессия", account_id, None

        acc_display = f"{acc_phone or ''} (@{acc_uname or ''})".strip()

        # 2. Отправка реального сообщения через Telethon под замком
        from services.channel_manager import get_account_lock
        async with get_account_lock(account_id):
            client = TelegramClient(StringSession(raw_session), api_id, api_hash, **CLIENT_DEVICE_PARAMS)
            await client.connect()
            try:
                # Определение целевого пользователя
                target_entity = None
                if clean_username:
                    try:
                        target_entity = await client.get_input_entity(clean_username)
                    except Exception:
                        target_entity = clean_username
                elif target_user_id:
                    try:
                        target_entity = await client.get_input_entity(int(target_user_id))
                    except Exception:
                        target_entity = int(target_user_id)

                # Реальная отправка сообщения
                await client.send_message(target_entity, pitch_text)
                logger.info(f"🚀 Успешно отправлен питч по заказу #{order_id} -> {clean_username or target_user_id} через {acc_display}")

                # 3. Фиксация в БД
                now = datetime.now(timezone.utc)
                now_msk = now + timedelta(hours=3)
                today_start_msk = now_msk.replace(hour=0, minute=0, second=0, microsecond=0)
                today_start_utc = (today_start_msk - timedelta(hours=3)).replace(tzinfo=None)

                async with get_db_session() as session:
                    stmt_acc = select(TelegramAccount).where(TelegramAccount.id == account_id)
                    acc_obj = (await session.execute(stmt_acc)).scalars().first()
                    if acc_obj:
                        if acc_obj.last_sent_at and acc_obj.last_sent_at.replace(tzinfo=None) < today_start_utc:
                            acc_obj.messages_sent_today = 1
                        else:
                            acc_obj.messages_sent_today = (acc_obj.messages_sent_today or 0) + 1
                        acc_obj.last_sent_at = now
                        acc_obj.last_used_at = now
                        sent_today = acc_obj.messages_sent_today
                    await session.commit()

                success_msg = f"Отправлено через {acc_display} (Лимит: {sent_today}/{settings.outreach_daily_limit})"
                return True, success_msg, account_id, acc_display

            except UserPrivacyRestrictedError:
                err_msg = f"Заказчик @{clean_username or target_user_id} ограничил входящие сообщения в настройках приватности"
                logger.warning(f"🔒 {err_msg}")
                return False, err_msg, account_id, acc_display

            except PeerFloodError:
                # Временное ограничение Telegram на спам неконтактам
                err_msg = f"PeerFloodError: аккаунт {acc_display} временно ограничен Telegram на отправку неконтактам. Ротируйте аккаунт."
                logger.warning(f"⚠️ {err_msg}")
                async with get_db_session() as session:
                    stmt_acc = select(TelegramAccount).where(TelegramAccount.id == account_id)
                    acc_obj = (await session.execute(stmt_acc)).scalars().first()
                    if acc_obj:
                        acc_obj.messages_sent_today = settings.outreach_daily_limit  # исчерпываем квоту на сегодня
                        acc_obj.last_sent_at = datetime.now(timezone.utc)
                    await session.commit()
                return False, err_msg, account_id, acc_display

            except FloodWaitError as fe:
                err_msg = f"FloodWaitError: Telegram требует паузу {fe.seconds}с на аккаунте {acc_display}"
                logger.warning(f"⏳ {err_msg}")
                return False, err_msg, account_id, acc_display

            except (UserDeactivatedError, UserDeactivatedBanError):
                err_msg = f"Аккаунт {acc_display} деактивирован или заблокирован Telegram"
                logger.error(f"❌ {err_msg}")
                async with get_db_session() as session:
                    stmt_acc = select(TelegramAccount).where(TelegramAccount.id == account_id)
                    acc_obj = (await session.execute(stmt_acc)).scalars().first()
                    if acc_obj:
                        acc_obj.status = "DISABLED"
                    await session.commit()
                return False, err_msg, account_id, acc_display

            except RpcCallFailError as re:
                err_msg = f"Telegram RPC ошибка при отправке: {re}"
                logger.warning(f"RPC Fail: {err_msg}")
                return False, err_msg, account_id, acc_display

            except Exception as e:
                err_msg = f"Ошибка отправки через Telegram: {e}"
                logger.error(f"❌ Ошибка отправки питча #{order_id}: {e}")
                return False, err_msg, account_id, acc_display

            finally:
                await client.disconnect()

    async def check_outreach_replies(self) -> Dict[str, Any]:
        """
        Проверяет входящие сообщения в диалогах всех активных OUTREACH аккаунтов:
        - Если заказчик ответил на наш отклик — фиксирует ответ (status=REPLIED, client_replied=True).
        - Запускает жесткую проверку check_for_bot_spam:
          если заказчик шлет ссылку на бота или спам-воронку («переходи в бота», «все заявки в боте»),
          заказ сразу отправляется в очередь Founder Review, а автор готовится к бану.
        - СТРОГОЕ ПРАВИЛО: аккаунты OUTREACH НИКОГДА сами не ведут переписку, только детектят ответы!
        """
        async with get_db_session() as session:
            stmt = select(TelegramAccount).where(
                TelegramAccount.role == "OUTREACH",
                TelegramAccount.status == "ACTIVE"
            )
            res = await session.execute(stmt)
            outreach_accounts = res.scalars().all()
            acc_data = [
                (a.id, a.phone, a.username, decrypt_session(a.encrypted_session) if a.encrypted_session else "", a.api_id or settings.telegram_api_id, a.api_hash or settings.telegram_api_hash)
                for a in outreach_accounts
            ]

        total_checked_dialogs = 0
        new_replies_count = 0
        spam_bots_detected = 0

        from services.approval_notifier import notifier

        for acc_id, phone, uname, raw_session, api_id, api_hash in acc_data:
            if not raw_session:
                continue

            try:
                from services.channel_manager import get_account_lock
                async with get_account_lock(acc_id):
                    client = TelegramClient(StringSession(raw_session), api_id, api_hash, **CLIENT_DEVICE_PARAMS)
                    await client.connect()
                    try:
                        # Читаем последние 25 личных диалогов
                        dialogs = await client.get_dialogs(limit=25)
                        for d in dialogs:
                            if not d.is_user or getattr(d.entity, "bot", False):
                                continue

                            total_checked_dialogs += 1
                            # Проверяем последнее сообщение
                            last_msg = d.message
                            if not last_msg:
                                continue

                            partner_uname = (getattr(d.entity, "username", None) or "").strip().lstrip("@")
                            partner_id = getattr(d.entity, "id", None)
                            msg_text = last_msg.message or ""

                            # Если последнее сообщение исходящее — значит мы уже написали этому заказчику!
                            # Автоматически переносим все посты этого автора из Отобраны в Откликнулись (SENT)
                            if last_msg.out:
                                async with get_db_session() as session:
                                    out_conds = []
                                    if partner_uname:
                                        out_conds.append(Order.author_username.ilike(f"%{partner_uname}%"))
                                        out_conds.append(Order.lead_contact.ilike(f"%{partner_uname}%"))
                                    if partner_id:
                                        out_conds.append(Order.author_id == partner_id)

                                    if out_conds:
                                        stmt_out = select(Order).where(
                                            or_(*out_conds),
                                            ~Order.status.in_(["SENT", "REPLIED", "SCAM_PROCLADKA", "REJECTED"])
                                        )
                                        unmarked = (await session.execute(stmt_out)).scalars().all()
                                        for un_o in unmarked:
                                            un_o.status = "SENT"
                                            un_o.lead_status = "CONTACTED"
                                            un_o.sent_at = getattr(last_msg, "date", datetime.now(timezone.utc))
                                            un_o.assigned_account_id = acc_id
                                            un_o.assigned_account_name = f"{phone or ''} (@{uname or ''})".strip()
                                            if not un_o.sent_pitch and msg_text:
                                                un_o.sent_pitch = msg_text
                                        if unmarked:
                                            await session.commit()
                                            logger.info(f"📬 Переведено {len(unmarked)} постов автора {partner_uname or partner_id} в «Откликнулись» по исходящему диалогу")
                                continue

                            # Ищем заказ в БД по автору или назначенному аккаунту
                            async with get_db_session() as session:
                                conditions = []
                                if partner_uname:
                                    conditions.append(Order.author_username.ilike(f"%{partner_uname}%"))
                                    conditions.append(Order.lead_contact.ilike(f"%{partner_uname}%"))
                                if partner_id:
                                    conditions.append(Order.author_id == partner_id)

                                if not conditions:
                                    continue

                                stmt_o = select(Order).where(
                                    Order.assigned_account_id == acc_id,
                                    or_(*conditions)
                                ).order_by(Order.detected_at.desc())

                                res_o = await session.execute(stmt_o)
                                order = res_o.scalars().first()

                                # Если не нашли строго по assigned_account_id, ищем любой отправленный заказ этому автору
                                if not order:
                                    stmt_o2 = select(Order).where(
                                        Order.status.in_(["SENT", "APPROVED", "PENDING_APPROVAL"]),
                                        or_(*conditions)
                                    ).order_by(Order.detected_at.desc())
                                    order = (await session.execute(stmt_o2)).scalars().first()

                                if not order:
                                    continue

                                # Если ответ уже был обработан ранее с этим текстом
                                if order.client_replied and order.replied_message_text == msg_text:
                                    continue

                                now = datetime.now(timezone.utc)
                                order.client_replied = True
                                order.replied_at = now
                                order.replied_message_text = msg_text
                                new_replies_count += 1

                                # Проверяем на спам-бота / прокладку
                                is_bot_spam, spam_reason, detected_bot = check_for_bot_spam(msg_text)
                                if is_bot_spam:
                                    spam_bots_detected += 1
                                    order.status = "SCAM_PROCLADKA"
                                    order.score_reason = f"Спам-бот в ответе: {spam_reason}"
                                    await session.commit()

                                    # Добавляем в очередь Founder Review
                                    review = await add_spam_review(
                                        order_id=order.id,
                                        author_username=partner_uname or order.author_username,
                                        author_id=partner_id or order.author_id,
                                        reply_text=msg_text,
                                        reason=spam_reason,
                                        detected_bot=detected_bot,
                                        source_channel=order.source_channel
                                    )

                                    # Оповещаем фаундера по WebSocket
                                    await notifier.broadcast_ws("SPAM_BOT_DETECTED", {
                                        "order_id": order.id,
                                        "review": review,
                                        "order": order.to_dict()
                                    })
                                else:
                                    order.status = "REPLIED"
                                    await session.commit()

                                    # Оповещаем фаундера о реальном ответе заказчика
                                    await notifier.broadcast_ws("ORDER_CLIENT_REPLIED", order.to_dict())

                    finally:
                        await client.disconnect()

            except Exception as e:
                logger.warning(f"Ошибка проверки ответов для OUTREACH аккаунта #{acc_id}: {e}")

        return {
            "total_checked_dialogs": total_checked_dialogs,
            "new_replies": new_replies_count,
            "spam_bots_detected": spam_bots_detected
        }

    async def batch_send_drafts(self, order_ids: Optional[List[int]] = None) -> Dict[str, Any]:
        """
        Массовая отправка сформированных черновиков откликов:
        - Фаундер нажимает «Отправить все черновики»
        - Система берет заказы со статусом APPROVED / PENDING_APPROVAL / EXPIRED и отправляет через OUTREACH пул
        - Соблюдает безопасную паузу 2-3 секунды между отправками
        """
        from services.approval_notifier import notifier
        from database.models import SystemSetting

        async with get_db_session() as session:
            await self.reset_daily_limits_if_needed(session)
            # Получаем целевые ниши фаундера
            stmt_n = select(SystemSetting).where(SystemSetting.key == "target_niches")
            setting_n = (await session.execute(stmt_n)).scalars().first()
            active_niches = []
            if setting_n and setting_n.value:
                try:
                    active_niches = json.loads(setting_n.value)
                except Exception:
                    pass

            if order_ids:
                stmt = select(Order).where(
                    Order.id.in_(order_ids),
                    Order.sent_at.is_(None),
                    Order.status != "SENT",
                    Order.proposed_pitch.isnot(None),
                    Order.proposed_pitch != ""
                )
            else:
                filters = [
                    Order.status.in_(["PENDING_APPROVAL", "APPROVED", "EXPIRED"]),
                    Order.sent_at.is_(None),
                    Order.lead_contact.isnot(None),
                    Order.client_replied != True,
                    ~Order.lead_status.in_(["ANSWERED", "REPLIED", "MEETING_BOOKED", "DIALOG", "SPAM", "CONTACTED"]),
                    Order.proposed_pitch.isnot(None),
                    Order.proposed_pitch != ""
                ]
                if isinstance(active_niches, list) and active_niches:
                    filters.append(Order.market_niche.in_(active_niches))

                stmt = select(Order).where(*filters)

            stmt = stmt.order_by(Order.score.desc())
            res = await session.execute(stmt)
            orders = res.scalars().all()
            targets = [(o.id, o.proposed_pitch) for o in orders]

        if not targets:
            return {"success": True, "total": 0, "sent": 0, "message": "Нет черновиков для отправки"}

        if getattr(self, "_batch_running", False):
            return {"success": False, "total": len(targets), "sent": 0, "message": "Массовая отправка уже выполняется в фоне"}

        async def _run_batch():
            self._batch_running = True
            sent_count = 0
            failed_count = 0
            results = []
            try:
                for oid, pitch in targets:
                    res_item = await notifier.approve_order(oid, custom_pitch=pitch)
                    results.append(res_item)
                    if res_item.get("success"):
                        sent_count += 1
                    else:
                        failed_count += 1
                    await asyncio.sleep(2)
            finally:
                self._batch_running = False
            return sent_count, failed_count, results

        if len(targets) > 5:
            asyncio.create_task(_run_batch())
            return {
                "success": True,
                "started": True,
                "total": len(targets),
                "sent": 0,
                "message": f"Запущена отправка {len(targets)} откликов в фоне (с паузой 2с). Список обновится автоматически."
            }

        sent_count, failed_count, results = await _run_batch()
        return {
            "success": sent_count > 0,
            "total": len(targets),
            "sent": sent_count,
            "failed": failed_count,
            "results": results,
            "message": f"Успешно отправлено {sent_count} из {len(targets)} откликов."
        }


outreach_manager = OutreachPoolManager()
