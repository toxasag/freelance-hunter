import asyncio
import logging
from datetime import datetime, timezone, timedelta
from typing import Dict, Any, List, Optional
from sqlalchemy import select, func, update
from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.tl.functions.channels import JoinChannelRequest
from telethon.tl.functions.messages import ImportChatInviteRequest
from telethon.tl.types import Channel, Chat, User
from telethon.errors import (
    FloodWaitError,
    UserAlreadyParticipantError,
    ChannelsTooMuchError
)

from config import settings
from database.connection import get_db_session
from database.models import (
    TelegramAccount, AccountDialog, DiscoveredChannel, decrypt_session
)
from services.approval_notifier import notifier
from services.telegram_auth import CLIENT_DEVICE_PARAMS

logger = logging.getLogger(__name__)

# Максимальный безопасный лимит диалогов/каналов на обычный аккаунт Telegram (жесткий лимит 500)
TELEGRAM_MAX_DIALOGS_LIMIT = 500
TELEGRAM_SAFE_THRESHOLD = 480


class SubscriptionScheduler:
    """
    Фоновый планировщик постепенной авто-подписки на обнаруженные каналы-доноры:
    1. Берет каналы из таблицы discovered_channels (DISCOVERED, PENDING_SUBSCRIBE).
    2. Распределяет подписки по доступным аккаунтам-харвестерам.
    3. Отслеживает лимиты аккаунтов (500 каналов Telegram).
    4. Если лимит исчерпан — запрашивает подключение новых аккаунтов через WebSocket и UI.
    """

    def __init__(self):
        self.is_active: bool = True
        self.interval_seconds: int = 180  # 1 канал раз в 3 минуты (безопасный темп без FloodWait)
        self._task: Optional[asyncio.Task] = None
        self.needs_more_accounts: bool = False
        self.warning_message: Optional[str] = None
        self.last_subscribed_channel: Optional[str] = None
        self.last_subscription_time: Optional[datetime] = None
        self.subscribed_today_count: int = 0
        self._today_date = datetime.now(timezone.utc).date()

    def start(self) -> asyncio.Task:
        """Запуск фонового цикла планировщика."""
        if not self._task or self._task.done():
            self._task = asyncio.create_task(self._run_loop())
            logger.info("🚀 SubscriptionScheduler успешно запущен")
        return self._task

    def stop(self):
        """Остановка фонового цикла."""
        if self._task and not self._task.done():
            self._task.cancel()
            logger.info("🛑 SubscriptionScheduler остановлен")

    async def get_accounts_capacity(self) -> List[Dict[str, Any]]:
        """
        Возвращает загруженность и остаток слотов по всем активным аккаунтам.
        """
        async with get_db_session() as session:
            stmt = select(TelegramAccount).where(
                TelegramAccount.status == "ACTIVE",
                TelegramAccount.role.in_(["HARVESTER", "OUTREACH"])
            )
            res = await session.execute(stmt)
            accounts = res.scalars().all()

            capacity_list = []
            for acc in accounts:
                # Считаем текущее количество диалогов аккаунта
                stmt_d = select(func.count(AccountDialog.id)).where(AccountDialog.account_id == acc.id)
                res_d = await session.execute(stmt_d)
                dialogs_count = res_d.scalar() or 0

                is_limit_reached = dialogs_count >= TELEGRAM_SAFE_THRESHOLD
                free_slots = max(0, TELEGRAM_MAX_DIALOGS_LIMIT - dialogs_count)

                capacity_list.append({
                    "account_id": acc.id,
                    "phone": acc.phone,
                    "username": acc.username,
                    "role": acc.role,
                    "current_dialogs": dialogs_count,
                    "max_limit": TELEGRAM_MAX_DIALOGS_LIMIT,
                    "safe_threshold": TELEGRAM_SAFE_THRESHOLD,
                    "free_slots": free_slots,
                    "is_limit_reached": is_limit_reached,
                    "status": "LIMIT_REACHED" if is_limit_reached else "AVAILABLE"
                })

            return capacity_list

    async def get_status(self) -> Dict[str, Any]:
        """Возвращает текущий статус авто-подписчика для UI."""
        # Сброс суточного счетчика
        curr_date = datetime.now(timezone.utc).date()
        if curr_date != self._today_date:
            self._today_date = curr_date
            self.subscribed_today_count = 0

        async with get_db_session() as session:
            # Очередь не подписанных каналов
            stmt_pending = select(func.count(DiscoveredChannel.id)).where(
                DiscoveredChannel.status.in_(["DISCOVERED", "PENDING_SUBSCRIBE"])
            )
            pending_count = (await session.execute(stmt_pending)).scalar() or 0

            # Всего подписано
            stmt_sub = select(func.count(DiscoveredChannel.id)).where(
                DiscoveredChannel.status == "SUBSCRIBED"
            )
            total_subscribed = (await session.execute(stmt_sub)).scalar() or 0

        accounts_capacity = await self.get_accounts_capacity()
        available_slots_total = sum(a["free_slots"] for a in accounts_capacity if not a["is_limit_reached"])
        
        has_available_account = any(not a["is_limit_reached"] for a in accounts_capacity)
        if pending_count > 0 and not has_available_account:
            self.needs_more_accounts = True
            self.warning_message = (
                f"Все аккаунты достигли лимита каналов Telegram ({TELEGRAM_MAX_DIALOGS_LIMIT}). "
                f"В очереди еще {pending_count} каналов. Подключите дополнительный Telegram-аккаунт!"
            )
        elif has_available_account:
            self.needs_more_accounts = False
            self.warning_message = None

        return {
            "is_active": self.is_active,
            "interval_seconds": self.interval_seconds,
            "pending_channels_count": pending_count,
            "total_subscribed_count": total_subscribed,
            "subscribed_today_count": self.subscribed_today_count,
            "last_subscribed_channel": self.last_subscribed_channel,
            "last_subscription_time": self.last_subscription_time.isoformat() if self.last_subscription_time else None,
            "needs_more_accounts": self.needs_more_accounts,
            "warning_message": self.warning_message,
            "available_slots_total": available_slots_total,
            "accounts": accounts_capacity
        }

    async def _pick_best_account(self) -> Optional[TelegramAccount]:
        """
        Выбирает наиболее свободный рабочий аккаунт для следующей подписки.
        """
        async with get_db_session() as session:
            stmt = select(TelegramAccount).where(
                TelegramAccount.status == "ACTIVE",
                TelegramAccount.role.in_(["HARVESTER", "OUTREACH"])
            )
            res = await session.execute(stmt)
            accounts = res.scalars().all()

            best_account = None
            min_dialogs = 999999

            for acc in accounts:
                stmt_d = select(func.count(AccountDialog.id)).where(AccountDialog.account_id == acc.id)
                res_d = await session.execute(stmt_d)
                count = res_d.scalar() or 0

                # Проверяем, не наступил ли лимит
                if count < TELEGRAM_SAFE_THRESHOLD:
                    if count < min_dialogs:
                        min_dialogs = count
                        best_account = acc

            return best_account

    async def step_auto_subscribe(self) -> Dict[str, Any]:
        """
        Выполняет один шаг автоматической подписки на очередной канал из базы.
        """
        if not self.is_active:
            return {"status": "paused", "message": "Авто-подписка выключена"}

        # 1. Проверяем наличие подходящего аккаунта
        account = await self._pick_best_account()
        if not account:
            self.needs_more_accounts = True
            self.warning_message = (
                f"Лимит подписок исчерпан на всех аккаунтах (достигнут лимит {TELEGRAM_MAX_DIALOGS_LIMIT} каналов). "
                "Подключите еще один аккаунт для продолжения сбора."
            )
            # Оповещаем через WebSocket
            await notifier.broadcast_ws("ACCOUNTS_CAPACITY_LIMIT", {
                "needs_more_accounts": True,
                "warning_message": self.warning_message
            })
            return {"status": "limit_reached", "message": self.warning_message}

        # 2. Выбираем следующий канал из очереди (приоритет: одобренные фаундером APPROVED, PENDING_SUBSCRIBE, затем DISCOVERED, без контактов USER и не в блэклисте)
        async with get_db_session() as session:
            stmt_ch = select(DiscoveredChannel).where(
                DiscoveredChannel.status.in_(["APPROVED", "PENDING_SUBSCRIBE"]),
                DiscoveredChannel.is_blacklisted != True,
                (DiscoveredChannel.entity_type != "USER") | (DiscoveredChannel.entity_type == None)
            ).order_by(DiscoveredChannel.id.asc()).limit(1)
            res_ch = await session.execute(stmt_ch)
            channel = res_ch.scalars().first()

            if not channel:
                stmt_ch2 = select(DiscoveredChannel).where(
                    DiscoveredChannel.status == "DISCOVERED",
                    DiscoveredChannel.is_blacklisted != True,
                    (DiscoveredChannel.entity_type != "USER") | (DiscoveredChannel.entity_type == None)
                ).order_by(DiscoveredChannel.id.asc()).limit(1)
                res_ch2 = await session.execute(stmt_ch2)
                channel = res_ch2.scalars().first()

            if not channel:
                # Если очередь пуста, запускаем нативный сбор рекомендаций Telegram
                try:
                    from services.channel_manager import channel_manager
                    rec_res = await channel_manager.fetch_recommended_sources(account.id, max_channels_to_probe=3)
                    if rec_res.get("found_count", 0) > 0:
                        stmt_ch_new = select(DiscoveredChannel).where(
                            DiscoveredChannel.status == "DISCOVERED",
                            DiscoveredChannel.is_blacklisted != True,
                            (DiscoveredChannel.entity_type != "USER") | (DiscoveredChannel.entity_type == None)
                        ).order_by(DiscoveredChannel.id.asc()).limit(1)
                        channel = (await session.execute(stmt_ch_new)).scalars().first()
                except Exception as e:
                    logger.warning(f"Рекомендации Telegram в планировщике: {e}")

            if not channel:
                # Возвращаем в работу отложенные из-за временного FloodWait каналы
                stmt_fw = select(DiscoveredChannel).where(
                    DiscoveredChannel.status == "FLOOD_WAIT",
                    DiscoveredChannel.is_blacklisted != True,
                    (DiscoveredChannel.entity_type != "USER") | (DiscoveredChannel.entity_type == None)
                ).order_by(DiscoveredChannel.id.asc()).limit(1)
                channel = (await session.execute(stmt_fw)).scalars().first()

            if not channel:
                return {"status": "idle", "message": "Очередь каналов для подписки пуста"}

            channel_id = channel.id
            target = channel.channel_username or channel.invite_link
            title = channel.channel_title or target

        if not target:
            async with get_db_session() as session:
                stmt_u = update(DiscoveredChannel).where(DiscoveredChannel.id == channel_id).values(status="FAILED", error_message="Пустой адрес канала")
                await session.execute(stmt_u)
                await session.commit()
            return {"status": "skipped", "message": "Пустой адрес канала"}

        # Проверка на черный список перед подпиской
        async with get_db_session() as session:
            from database.models import ChannelStat
            clean_target_u = target.strip().lstrip("@").lower()
            bl_stmt = select(ChannelStat).where(
                (ChannelStat.channel_name == target) |
                (ChannelStat.channel_name == f"@{clean_target_u}") |
                (ChannelStat.channel_name == clean_target_u),
                ChannelStat.is_blacklisted == True
            )
            is_bl = (await session.execute(bl_stmt)).scalars().first()
            if is_bl:
                stmt_u = update(DiscoveredChannel).where(DiscoveredChannel.id == channel_id).values(
                    status="BLOCKED_SPAM",
                    is_blacklisted=True,
                    error_message=f"В черном списке: {is_bl.blacklist_reason or 'Спам'}"
                )
                await session.execute(stmt_u)
                await session.commit()
                return {"status": "skipped", "message": f"Канал {title} занесен в черный список и пропущен"}

        # 3. Выполняем подписку через Telethon
        raw_session = decrypt_session(account.encrypted_session)
        if not raw_session:
            return {"status": "error", "message": f"Сессия аккаунта #{account.id} пуста"}

        chosen_api_id = account.api_id or settings.telegram_api_id
        chosen_api_hash = account.api_hash or settings.telegram_api_hash

        from services.channel_manager import get_account_lock

        success = False
        status_code = "SUBSCRIBED"
        err_msg = None

        async with get_account_lock(account.id):
            client = TelegramClient(StringSession(raw_session), chosen_api_id, chosen_api_hash, **CLIENT_DEVICE_PARAMS)
            await client.connect()
            try:
                clean_target = target.strip().lstrip("@")
                if clean_target.startswith("+") or "joinchat" in clean_target:
                    hash_code = clean_target.replace("https://t.me/+", "").replace("https://t.me/joinchat/", "").lstrip("+")
                    await client(ImportChatInviteRequest(hash_code))
                    success = True
                else:
                    clean_uname = clean_target.replace("https://t.me/", "").replace("t.me/", "")
                    entity = await client.get_entity(clean_uname)
                    if isinstance(entity, User):
                        status_code = "SKIPPED"
                        err_msg = f"@{clean_uname} является личным контактом заказчика, а не каналом"
                        success = False
                    else:
                        await client(JoinChannelRequest(entity))
                        success = True
            except UserAlreadyParticipantError:
                success = True
                err_msg = "Уже состоит в канале"
            except ChannelsTooMuchError:
                # Превышен глобальный лимит каналов на аккаунте
                self.needs_more_accounts = True
                self.warning_message = f"Аккаунт {account.username or account.phone} достиг лимита 500 каналов Telegram! Подключите новый аккаунт."
                await notifier.broadcast_ws("ACCOUNTS_CAPACITY_LIMIT", {
                    "needs_more_accounts": True,
                    "warning_message": self.warning_message,
                    "account_id": account.id
                })
                return {"status": "limit_reached", "message": self.warning_message}
            except FloodWaitError as e:
                err_msg = f"FloodWait: необходимо подождать {e.seconds} сек."
                status_code = "FLOOD_WAIT"
            except Exception as e:
                err_str = str(e)
                if "successfully requested to join" in err_str.lower():
                    success = True
                    err_msg = "Заявка на вступление успешно отправлена"
                else:
                    err_msg = f"Ошибка: {e}"
                    status_code = "FAILED"
            finally:
                await client.disconnect()

        # 4. Обновляем статус в БД
        async with get_db_session() as session:
            stmt_update = select(DiscoveredChannel).where(DiscoveredChannel.id == channel_id)
            res_obj = await session.execute(stmt_update)
            disc_record = res_obj.scalars().first()

            if disc_record:
                disc_record.status = status_code if not success and status_code != "SUBSCRIBED" else "SUBSCRIBED"
                disc_record.error_message = err_msg
                disc_record.assigned_subscriber_account_id = account.id
                if success:
                    disc_record.subscribed_at = datetime.now(timezone.utc)
                    self.last_subscribed_channel = title
                    self.last_subscription_time = datetime.now(timezone.utc)
                    self.subscribed_today_count += 1

                    # Добавляем в мониторинг диалогов аккаунта
                    clean_name = channel.channel_username.lstrip("@") if channel.channel_username else None
                    stmt_dialog = select(AccountDialog).where(
                        AccountDialog.account_id == account.id,
                        ((AccountDialog.username == clean_name) | (AccountDialog.title == title))
                    )
                    dialog_res = await session.execute(stmt_dialog)
                    existing_dialog = dialog_res.scalars().first()

                    if existing_dialog:
                        existing_dialog.is_monitored = True
                    else:
                        new_dialog = AccountDialog(
                            account_id=account.id,
                            peer_id=channel.channel_peer_id or 1009999,
                            title=title,
                            username=clean_name,
                            dialog_type="CHANNEL",
                            is_monitored=True,
                            description=f"Автоматически подключен планировщиком (найден в {channel.found_in_dialog_title})"
                        )
                        session.add(new_dialog)

            await session.commit()

        # Оповещаем фронтенд через WebSocket
        await notifier.broadcast_ws("SCHEDULER_TICK", {
            "channel": title,
            "account": account.username or account.phone,
            "success": success,
            "status": disc_record.status if disc_record else "UNKNOWN",
            "message": err_msg or "Успешно подписан",
            "today_count": self.subscribed_today_count
        })

        return {
            "status": "success" if success else status_code.lower(),
            "channel": title,
            "account": account.username or account.phone,
            "message": err_msg or "Успешно подписан"
        }

    async def _run_loop(self):
        """Бесконечный фоновый цикл планировщика с задержками."""
        logger.info(f"SubscriptionScheduler запущен. Интервал: {self.interval_seconds} сек.")
        # Первая пауза после старта сервера, чтобы дать всем службам подняться
        await asyncio.sleep(15)

        while True:
            try:
                if self.is_active:
                    await self.step_auto_subscribe()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Ошибка в цикле SubscriptionScheduler: {e}")

            try:
                await asyncio.sleep(self.interval_seconds)
            except asyncio.CancelledError:
                break


subscription_scheduler = SubscriptionScheduler()
