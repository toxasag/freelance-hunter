import asyncio
import json
from datetime import datetime, timezone, timedelta
from typing import Optional, List, Dict, Any, Set
import httpx
from sqlalchemy import select, update, or_, func
from config import settings
from database.connection import get_db_session
from database.models import Order, OutreachLog
from services.outreach_pool import outreach_manager


class ApprovalNotifier:
    """
    Управляет алертами фаундеру, воронкой ручного утверждения и жестким SLA 5 минут.
    """

    def __init__(self):
        self.active_websockets: Set[Any] = set()
        self._bg_task: Optional[asyncio.Task] = None
        self._in_flight_approve_ids: Set[int] = set()

    def register_ws(self, ws: Any):
        self.active_websockets.add(ws)

    def unregister_ws(self, ws: Any):
        self.active_websockets.discard(ws)

    async def broadcast_ws(self, event_type: str, data: Dict[str, Any]):
        """Шлет событие всем подключенным веб-клиентам в реальном времени."""
        payload = json.dumps({"event": event_type, "data": data})
        to_remove = set()
        for ws in self.active_websockets:
            try:
                await ws.send_text(payload)
            except Exception:
                to_remove.add(ws)
        self.active_websockets.difference_update(to_remove)

    async def notify_founder(self, order_id: int):
        """
        Отправляет мгновенное уведомление фаундеру в Telegram и в веб-панель.
        """
        async with get_db_session() as session:
            stmt = select(Order).where(Order.id == order_id)
            res = await session.execute(stmt)
            order = res.scalars().first()
            if not order:
                return

            # 1. Отправка в веб-интерфейс по WebSocket
            await self.broadcast_ws("NEW_PENDING_ORDER", order.to_dict())

            # 2. Если настроен реальный Telegram Admin Bot — шлем пуш в Telegram
            if settings.admin_bot_token and settings.admin_telegram_id:
                await self._send_telegram_bot_message(order)

    async def _send_telegram_bot_message(self, order: Order):
        """Отправляет карточку заказа с инлайн-кнопками в Telegram-бот фаундера."""
        text = (
            f"🔔 *НОВЫЙ ЗАКАЗ НА УТВЕРЖДЕНИЕ*\n\n"
            f"📍 *Канал:* `{order.source_channel}`\n"
            f"👤 *Заказчик:* @{order.author_username or 'id_unknown'}\n"
            f"💰 *Бюджет:* {order.budget_raw or 'Не указан'}\n"
            f"⭐️ *Скоринг:* `{order.score}/100` ({order.score_reason})\n"
            f"⏳ *Окно SLA:* 5 минут (300 сек)\n\n"
            f"📝 *Текст:* {order.clean_text[:250]}...\n\n"
            f"💬 *Предложенный отклик:*\n_{order.proposed_pitch}_\n"
        )
        reply_markup = {
            "inline_keyboard": [
                [
                    {"text": "🚀 Одобрить и отправить", "callback_data": f"approve_{order.id}"},
                    {"text": "❌ В топку", "callback_data": f"reject_{order.id}"}
                ]
            ]
        }
        url = f"https://api.telegram.org/bot{settings.admin_bot_token}/sendMessage"
        try:
            async with httpx.AsyncClient(timeout=5.0) as client:
                await client.post(url, json={
                    "chat_id": settings.admin_telegram_id,
                    "text": text,
                    "parse_mode": "Markdown",
                    "reply_markup": reply_markup
                })
        except Exception as e:
            # Логируем, если сеть недоступна
            pass

    async def approve_order(self, order_id: int, custom_pitch: Optional[str] = None) -> Dict[str, Any]:
        """
        Фаундер одобряет заказ: рассчитывается SLA-отклик и запускается отправка.
        """
        if order_id in self._in_flight_approve_ids:
            return {"success": False, "error": f"Заказ #{order_id} уже отправляется прямо сейчас"}

        self._in_flight_approve_ids.add(order_id)
        try:
            return await self._approve_order_impl(order_id, custom_pitch=custom_pitch)
        finally:
            self._in_flight_approve_ids.discard(order_id)

    async def _approve_order_impl(self, order_id: int, custom_pitch: Optional[str] = None) -> Dict[str, Any]:
        async with get_db_session() as session:
            stmt = select(Order).where(Order.id == order_id)
            res = await session.execute(stmt)
            order = res.scalars().first()
            if not order:
                return {"success": False, "error": "Заказ не найден"}

            if order.status == "SENT" or order.sent_at is not None or order.lead_status == "CONTACTED":
                return {
                    "success": False,
                    "error": f"Отклик по заказу #{order_id} уже был отправлен ранее.",
                    "order": order.to_dict()
                }

            # Защита: блокируем отправку откликов по рубрикам, отключенным в целевых нишах
            from database.models import SystemSetting
            stmt_n = select(SystemSetting).where(SystemSetting.key == "target_niches")
            res_n = await session.execute(stmt_n)
            setting_n = res_n.scalars().first()
            active_niches = []
            if setting_n and setting_n.value:
                try:
                    active_niches = json.loads(setting_n.value)
                except Exception:
                    pass

            if isinstance(active_niches, list) and active_niches:
                if not order.market_niche or order.market_niche not in active_niches:
                    return {
                        "success": False,
                        "error": f"Отправка заблокирована: рубрика «{order.market_niche or 'Не определена'}» отключена в настройках целевых ниш фаундера.",
                        "order": order.to_dict()
                    }

            now = datetime.now(timezone.utc)

            # Защита от повторной отправки одному и тому же автору за последние 24 часа
            handles = {
                h.strip().lstrip("@").lower()
                for h in (order.lead_contact, order.author_username)
                if h and not h.strip().startswith("id:")
            }
            if handles:
                cutoff_24h = (now - timedelta(hours=24)).replace(tzinfo=None)
                handle_conds = []
                for h in handles:
                    handle_conds.append(func.lower(func.ltrim(Order.lead_contact, "@")) == h)
                    handle_conds.append(func.lower(func.ltrim(Order.author_username, "@")) == h)
                dup_sent_stmt = select(Order.id).where(
                    Order.id != order.id,
                    or_(Order.status == "SENT", Order.sent_at >= cutoff_24h, Order.lead_status == "CONTACTED"),
                    or_(Order.sent_at >= cutoff_24h, Order.detected_at >= cutoff_24h),
                    or_(*handle_conds)
                ).limit(1)
                already_sent_id = (await session.execute(dup_sent_stmt)).scalars().first()
                if already_sent_id:
                    return {
                        "success": False,
                        "error": f"Отправка отменена: этому автору уже отправлен отклик за последние 24 часа (заказ #{already_sent_id}).",
                        "order": order.to_dict()
                    }

            order.decision_at = now
            order.status = "APPROVED"
            
            pitch_to_send = custom_pitch or order.proposed_pitch or "Привет! Готов обсудить твой проект."

            # Отправка через аутрич-пул
            target_username = order.author_username or ""
            if not target_username and order.lead_contact and not order.lead_contact.startswith("id:"):
                target_username = order.lead_contact

            target_contact = target_username or order.lead_contact or (str(order.author_id) if order.author_id else "")
            target_uid = order.author_id if (order.author_id and order.author_id > 0) else None
            success, message, acc_id, acc_name = await outreach_manager.send_pitch(
                order_id=order.id,
                target_username=target_username,
                pitch_text=pitch_to_send,
                target_user_id=target_uid
            )

            if success:
                order.status = "SENT"
                order.lead_status = "CONTACTED"
                order.sent_at = now
                order.sent_pitch = pitch_to_send
                order.outreach_error = None
                order.assigned_account_id = acc_id
                order.assigned_account_name = acc_name
                detected_tz = order.detected_at.replace(tzinfo=timezone.utc) if order.detected_at else now
                order.response_time_seconds = round((now - detected_tz).total_seconds(), 1)

                # Запись успешной отправки в лог
                outreach_log = OutreachLog(
                    order_id=order.id,
                    account_id=acc_id,
                    account_name=acc_name,
                    target_contact=target_contact,
                    market_niche=order.market_niche,
                    pitch_text=pitch_to_send,
                    status="SUCCESS",
                    error_message=None,
                    sent_at=now
                )
                session.add(outreach_log)

                # Синхронизируем остальные посты того же автора СТРОГО только по целевым нишам
                partner_conds = []
                if order.author_username:
                    partner_conds.append(Order.author_username == order.author_username)
                if order.lead_contact:
                    partner_conds.append(Order.lead_contact == order.lead_contact)
                if order.author_id and order.author_id > 0:
                    partner_conds.append(Order.author_id == order.author_id)
                if partner_conds:
                    sync_filter = [
                        or_(*partner_conds),
                        Order.id != order.id,
                        ~Order.status.in_(["SENT", "REPLIED", "SCAM_PROCLADKA", "REJECTED"])
                    ]
                    if isinstance(active_niches, list) and active_niches:
                        sync_filter.append(Order.market_niche.in_(active_niches))

                    stmt_other = select(Order).where(*sync_filter)
                    other_orders = (await session.execute(stmt_other)).scalars().all()
                    for o_other in other_orders:
                        o_other.status = "SENT"
                        o_other.lead_status = "CONTACTED"
                        o_other.sent_at = now
                        o_other.assigned_account_id = acc_id
                        o_other.assigned_account_name = acc_name
                        o_other.outreach_error = None
                        if not o_other.sent_pitch:
                            o_other.sent_pitch = pitch_to_send

                await session.commit()
                order_data = order.to_dict()
                await self.broadcast_ws("ORDER_APPROVED", order_data)
                return {"success": True, "order": order_data, "outreach_message": message}
            else:
                if order.status == "APPROVED":
                    order.status = "PENDING_APPROVAL"
                order.sent_pitch = None
                order.outreach_error = message

                # Категоризируем статус ошибки для аудита
                err_status = "ERROR"
                msg_lower = (message or "").lower()
                if "ограничил входящие сообщения" in msg_lower or "privacy" in msg_lower:
                    err_status = "PRIVACY_RESTRICTED"
                elif "peerflood" in msg_lower:
                    err_status = "PEER_FLOOD"
                elif "floodwait" in msg_lower:
                    err_status = "FLOOD_WAIT"

                outreach_log = OutreachLog(
                    order_id=order.id,
                    account_id=acc_id,
                    account_name=acc_name,
                    target_contact=target_contact,
                    market_niche=order.market_niche,
                    pitch_text=pitch_to_send,
                    status=err_status,
                    error_message=message,
                    sent_at=now
                )
                session.add(outreach_log)

                await session.commit()
                return {"success": False, "error": message, "order": order.to_dict()}

    async def reject_order(self, order_id: int, reason: str = "Отклонено фаундером") -> Dict[str, Any]:
        """Фаундер отклоняет заказ."""
        async with get_db_session() as session:
            stmt = select(Order).where(Order.id == order_id)
            res = await session.execute(stmt)
            order = res.scalars().first()
            if not order:
                return {"success": False, "error": "Заказ не найден"}

            order.decision_at = datetime.now(timezone.utc)
            order.status = "REJECTED"
            await session.commit()
            
            order_data = order.to_dict()
            await self.broadcast_ws("ORDER_REJECTED", order_data)
            return {"success": True, "order": order_data}

    async def start_sla_monitor(self):
        """Фоновый цикл проверки истечения 5-минутного SLA."""
        while True:
            try:
                await asyncio.sleep(5)
                async with get_db_session() as session:
                    now = datetime.now(timezone.utc)
                    stmt = select(Order).where(Order.status == "PENDING_APPROVAL")
                    res = await session.execute(stmt)
                    pending_orders = res.scalars().all()
                    
                    for order in pending_orders:
                        detected_tz = order.detected_at.replace(tzinfo=timezone.utc) if order.detected_at else now
                        elapsed = (now - detected_tz).total_seconds()
                        if elapsed > settings.sla_seconds:
                            order.status = "EXPIRED"
                            await session.commit()
                            await self.broadcast_ws("ORDER_EXPIRED", order.to_dict())
            except asyncio.CancelledError:
                break
            except Exception:
                await asyncio.sleep(5)


notifier = ApprovalNotifier()
