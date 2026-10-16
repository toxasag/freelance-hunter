import os
import re
from datetime import datetime, timezone, timedelta
from typing import List, Dict, Any, Optional, Tuple
from sqlalchemy import select, update
from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.tl.functions.channels import JoinChannelRequest, GetFullChannelRequest
from telethon.tl.functions.users import GetFullUserRequest
from telethon.tl.functions.messages import ImportChatInviteRequest
from config import settings
from database.connection import get_db_session
from database.models import (
    TelegramAccount, AccountDialog, ForwardDiscoveryRule, DiscoveredChannel, decrypt_session
)
from services.approval_notifier import notifier
from services.telegram_auth import CLIENT_DEVICE_PARAMS



class ChannelManager:
    """
    Управляет диалогами аккаунтов, выбором источников сбора
    и авто-подпиской на каналы из пересланных сообщений (форвардов).
    """

    async def sync_dialogs(self, account_id: int) -> List[Dict[str, Any]]:
        """
        Синхронизирует список каналов, групп и ботов для указанного аккаунта.
        """
        async with get_db_session() as session:
            stmt = select(TelegramAccount).where(TelegramAccount.id == account_id)
            res = await session.execute(stmt)
            account = res.scalars().first()
            if not account:
                return []

            # Проверяем, тестовая ли сессия
            raw_session = ""
            try:
                raw_session = decrypt_session(account.encrypted_session)
            except Exception:
                raw_session = ""

            is_mock = (
                "dummy" in raw_session
                or "mock" in raw_session
                or (account.phone and account.phone.startswith(("+7999777", "+7999000", "+7999111")))
            )

            if is_mock or not raw_session:
                pass
            else:
                # Реальный вызов Telethon с аккаунтными API ID и Hash
                chosen_api_id = account.api_id or settings.telegram_api_id
                chosen_api_hash = account.api_hash or settings.telegram_api_hash
                try:
                    client = TelegramClient(StringSession(raw_session), chosen_api_id, chosen_api_hash, **CLIENT_DEVICE_PARAMS)
                    await client.connect()
                    try:
                        dialogs = await client.get_dialogs(limit=150)
                        os.makedirs("web/static/avatars", exist_ok=True)

                        for i, d in enumerate(dialogs):
                            dtype = "CHANNEL" if d.is_channel else ("GROUP" if d.is_group else ("BOT" if getattr(d.entity, "bot", False) else "USER"))
                            username = getattr(d.entity, "username", None)
                            abs_id = abs(d.id)
                            avatar_file = f"web/static/avatars/{abs_id}.jpg"
                            avatar_url = f"/static/avatars/{abs_id}.jpg"

                            photo_path = None
                            if os.path.exists(avatar_file):
                                photo_path = avatar_url
                            else:
                                try:
                                    downloaded = await client.download_profile_photo(d.entity, file=avatar_file)
                                    if downloaded:
                                        photo_path = avatar_url
                                except Exception:
                                    pass

                            stmt_d = select(AccountDialog).where(
                                AccountDialog.account_id == account_id,
                                AccountDialog.peer_id == d.id
                            )
                            res_d = await session.execute(stmt_d)
                            dialog = res_d.scalars().first()

                            description = dialog.description if dialog and dialog.description else None
                            if not description and (i < 25 or (dialog and dialog.is_monitored)):
                                try:
                                    if d.is_channel:
                                        full = await client(GetFullChannelRequest(channel=d.entity))
                                        description = full.full_chat.about
                                    elif getattr(d.entity, "bot", False) or not d.is_group:
                                        full = await client(GetFullUserRequest(id=d.entity))
                                        description = full.full_user.about
                                except Exception:
                                    pass

                            if not description and d.message and d.message.text:
                                description = d.message.text[:140].strip()

                            if not dialog:
                                dialog = AccountDialog(
                                    account_id=account_id,
                                    peer_id=d.id,
                                    title=d.name or f"Chat {d.id}",
                                    username=username,
                                    dialog_type=dtype,
                                    is_monitored=False,
                                    unread_count=d.unread_count,
                                    last_message_text=d.message.message if d.message else None,
                                    photo_path=photo_path,
                                    description=description
                                )
                                session.add(dialog)
                            else:
                                dialog.title = d.name or dialog.title
                                dialog.username = username or dialog.username
                                dialog.unread_count = d.unread_count
                                if photo_path:
                                    dialog.photo_path = photo_path
                                if description:
                                    dialog.description = description
                                if d.message:
                                    dialog.last_message_text = d.message.message
                        await session.commit()
                    finally:
                        await client.disconnect()
                except Exception as e:
                    print(f"Telethon sync error for account {account_id}: {e}")

            # Возвращаем обновленный список
            stmt_all = select(AccountDialog).where(AccountDialog.account_id == account_id).order_by(AccountDialog.is_monitored.desc(), AccountDialog.title.asc())
            res_all = await session.execute(stmt_all)
            return [d.to_dict() for d in res_all.scalars().all()]

    async def toggle_dialog_monitoring(self, dialog_id: int, is_monitored: bool) -> Optional[Dict[str, Any]]:
        """Включает или выключает сбор заказов из конкретного канала/чата."""
        async with get_db_session() as session:
            stmt = select(AccountDialog).where(AccountDialog.id == dialog_id)
            res = await session.execute(stmt)
            dialog = res.scalars().first()
            if not dialog:
                return None
            dialog.is_monitored = is_monitored
            dialog.updated_at = datetime.now(timezone.utc)
            await session.commit()
            return dialog.to_dict()

    async def harvest_account_messages(self, account_id: int, dialog_id: Optional[int] = None) -> Dict[str, Any]:
        """
        Безопасный сбор сообщений (антибан + защита от FloodWait):
        1. При первом сборе: строго до 50 сообщений и не старше 1 часа.
        2. При последующих сборах: только новые сообщения (min_id=last_read_message_id).
        3. Пометка обработанных сообщений прочитанными (send_read_acknowledge).
        """
        from services.order_pipeline import process_incoming_message

        async with get_db_session() as session:
            stmt = select(TelegramAccount).where(TelegramAccount.id == account_id)
            res = await session.execute(stmt)
            account = res.scalars().first()
            if not account:
                return {"status": "error", "success": False, "error": "Аккаунт не найден", "dialogs_checked": 0, "total_harvested": 0, "processed": 0}

            stmt_d = select(AccountDialog).where(
                AccountDialog.account_id == account_id,
                AccountDialog.is_monitored == True
            )
            if dialog_id:
                stmt_d = stmt_d.where(AccountDialog.id == dialog_id)
            res_d = await session.execute(stmt_d)
            dialogs = res_d.scalars().all()

            if not dialogs:
                return {"status": "ok", "success": True, "message": "Нет активных источников для сбора", "dialogs_checked": 0, "total_harvested": 0, "processed": 0}

            raw_session = ""
            try:
                raw_session = decrypt_session(account.encrypted_session)
            except Exception:
                raw_session = ""

            is_mock = (
                "dummy" in raw_session
                or "mock" in raw_session
                or not raw_session
                or (account.phone and account.phone.startswith(("+7999", "+user_")))
            )

            total_processed = 0
            cutoff_1h = datetime.now(timezone.utc) - timedelta(hours=1)

            if is_mock:
                for d in dialogs:
                    is_first = not d.last_read_message_id or d.last_read_message_id == 0
                    if is_first:
                        sample_orders = [
                            f"Срочно нужен скрипт на Python для выгрузки каталога. Бюджет 15 000 руб. Писать @client_fast",
                            f"Разработка Telegram бота с кнопками и БД PostgreSQL. Бюджет 40 000 руб. @pm_startup"
                        ]
                        for i, sample in enumerate(sample_orders, start=1):
                            await process_incoming_message(
                                source_channel=f"@{d.username}" if d.username else d.title,
                                raw_text=sample,
                                source_message_id=1000 + i,
                                author_username=f"client_{i}"
                            )
                            total_processed += 1
                        d.last_read_message_id = 1002
                    else:
                        d.last_read_message_id = (d.last_read_message_id or 1000) + 1
                    d.unread_count = 0
                    d.last_harvested_at = datetime.now(timezone.utc)
                await session.commit()
                return {
                    "status": "ok",
                    "success": True,
                    "dialogs_checked": len(dialogs),
                    "total_harvested": total_processed,
                    "processed": total_processed,
                    "mode": "test_mock",
                    "message": f"Обработано {total_processed} свежих сообщений (< 1 часа). Сообщения помечены прочитанными."
                }

            chosen_api_id = account.api_id or settings.telegram_api_id
            chosen_api_hash = account.api_hash or settings.telegram_api_hash
            client = TelegramClient(StringSession(raw_session), chosen_api_id, chosen_api_hash, **CLIENT_DEVICE_PARAMS)

            await client.connect()
            try:
                for d in dialogs:
                    is_first = not d.last_read_message_id or d.last_read_message_id == 0
                    peer = d.username or d.peer_id

                    try:
                        if is_first:
                            # Первое подключение: строго до 50 сообщений и не старше 1 часа
                            messages = await client.get_messages(peer, limit=50)
                            valid_msgs = []
                            for msg in messages:
                                if not msg.text:
                                    continue
                                msg_dt = msg.date
                                if msg_dt and msg_dt.tzinfo is None:
                                    msg_dt = msg_dt.replace(tzinfo=timezone.utc)
                                if msg_dt and msg_dt < cutoff_1h:
                                    break
                                valid_msgs.append(msg)
                        else:
                            # Последующий сбор: только новые (min_id)
                            min_id = d.last_read_message_id or 0
                            messages = await client.get_messages(peer, min_id=min_id, limit=50)
                            valid_msgs = [m for m in messages if m.text]

                        if valid_msgs:
                            max_msg_id = max(m.id for m in valid_msgs)
                            channel_tag = f"@{d.username}" if d.username else d.title

                            for msg in valid_msgs:
                                author_uname = getattr(msg.sender, "username", None) if msg.sender else None
                                author_id = msg.sender_id

                                await process_incoming_message(
                                    source_channel=channel_tag,
                                    raw_text=msg.text,
                                    source_message_id=msg.id,
                                    author_username=author_uname,
                                    author_id=author_id
                                )

                                if msg.fwd_from:
                                    fwd_u = getattr(msg.fwd_from.from_id, "channel_id", None) if hasattr(msg.fwd_from, "from_id") else None
                                    fwd_title = msg.fwd_from.from_name or None
                                    await self.detect_and_handle_forward(
                                        found_in_account_id=account_id,
                                        found_in_dialog_title=d.title,
                                        message_text=msg.text,
                                        fwd_channel_username=None,
                                        fwd_channel_title=fwd_title,
                                        fwd_peer_id=fwd_u
                                    )

                                total_processed += 1

                            try:
                                await client.send_read_acknowledge(peer, max_id=max_msg_id)
                            except Exception:
                                pass

                            d.last_read_message_id = max_msg_id
                            d.unread_count = 0
                            d.last_harvested_at = datetime.now(timezone.utc)
                    except Exception:
                        continue

                await session.commit()
                return {
                    "status": "ok",
                    "success": True,
                    "dialogs_checked": len(dialogs),
                    "total_harvested": total_processed,
                    "processed": total_processed,
                    "mode": "telethon",
                    "message": f"Собрано {total_processed} новых сообщений. Сообщения помечены прочитанными."
                }
            finally:
                await client.disconnect()

    async def detect_and_handle_forward(
        self,
        found_in_account_id: int,
        found_in_dialog_title: str,
        message_text: str,
        fwd_channel_username: Optional[str] = None,
        fwd_channel_title: Optional[str] = None,
        fwd_peer_id: Optional[int] = None
    ) -> Optional[Dict[str, Any]]:
        """
        Проверяет пересланные сообщения:
        1. Если сообщение переслано из другого канала — выявляет источник.
        2. Ищет активное правило подписки (какой аккаунт должен подписаться).
        3. Выполняет подписку либо ставит в очередь обнаруженных каналов.
        """
        # Если явный юзернейм не передан, попробуем извлечь из текста (@channel или t.me/channel)
        if not fwd_channel_username:
            m = re.search(r"(?:t\.me\/|@)([a-zA-Z0-9_]{4,32})", message_text)
            if m:
                extracted = m.group(1).lower()
                # Исключаем служебных ботов
                if not extracted.endswith("bot"):
                    fwd_channel_username = extracted

        if not fwd_channel_username and not fwd_peer_id:
            return None

        async with get_db_session() as session:
            # Проверяем, не находили ли мы уже этот канал
            stmt = select(DiscoveredChannel).where(
                DiscoveredChannel.channel_username == fwd_channel_username
            )
            res = await session.execute(stmt)
            existing = res.scalars().first()
            if existing:
                return existing.to_dict()

            # Ищем правило: какой аккаунт должен подписаться
            rule_stmt = select(ForwardDiscoveryRule).where(ForwardDiscoveryRule.is_active == True)
            res_rules = await session.execute(rule_stmt)
            rule = res_rules.scalars().first()
            
            target_account_id = rule.target_account_id if rule else None
            auto_sub = rule.auto_subscribe if rule else True

            # Создаем запись об обнаруженном канале
            discovered = DiscoveredChannel(
                channel_title=fwd_channel_title or f"Канал @{fwd_channel_username}",
                channel_username=fwd_channel_username,
                channel_peer_id=fwd_peer_id,
                found_in_account_id=found_in_account_id,
                found_in_dialog_title=found_in_dialog_title,
                assigned_subscriber_account_id=target_account_id,
                status="DISCOVERED"
            )
            session.add(discovered)
            await session.commit()
            discovered_dict = discovered.to_dict()

            # Оповещаем веб-интерфейс
            await notifier.broadcast_ws("NEW_DISCOVERED_CHANNEL", discovered_dict)

            # Если включена автоподписка и назначен целевой аккаунт — подписываемся
            if auto_sub and target_account_id:
                await self.subscribe_account_to_channel(discovered.id, target_account_id)

            return discovered_dict

    async def subscribe_account_to_channel(
        self,
        discovered_id: int,
        target_account_id: int
    ) -> Tuple[bool, str]:
        """
        Подписывает выбранный аккаунт на обнаруженный канал.
        """
        async with get_db_session() as session:
            stmt_disc = select(DiscoveredChannel).where(DiscoveredChannel.id == discovered_id)
            res_disc = await session.execute(stmt_disc)
            discovered = res_disc.scalars().first()
            if not discovered:
                return False, "Обнаруженный канал не найден"

            stmt_acc = select(TelegramAccount).where(TelegramAccount.id == target_account_id)
            res_acc = await session.execute(stmt_acc)
            account = res_acc.scalars().first()
            if not account:
                return False, "Целевой аккаунт для подписки не найден"

            raw_session = decrypt_session(account.encrypted_session)
            is_mock_acc = (
                "dummy" in raw_session
                or "mock" in raw_session
                or not raw_session
                or (account.phone and account.phone.startswith(("+7999", "+user_")))
            )

            # В реальном Telethon:
            if not is_mock_acc and (account.api_id or (settings.telegram_api_id and settings.telegram_api_id != 2040)):
                chosen_api_id = account.api_id or settings.telegram_api_id
                chosen_api_hash = account.api_hash or settings.telegram_api_hash
                client = TelegramClient(StringSession(raw_session), chosen_api_id, chosen_api_hash, **CLIENT_DEVICE_PARAMS)
                await client.connect()
                try:
                    await client(JoinChannelRequest(discovered.channel_username))
                except Exception as e:
                    discovered.status = "FAILED"
                    discovered.error_message = str(e)
                    await session.commit()
                    return False, f"Ошибка подписки через Telethon: {e}"
                finally:
                    await client.disconnect()

            # Успешная фиксация подписки
            discovered.status = "SUBSCRIBED"
            discovered.assigned_subscriber_account_id = target_account_id
            discovered.subscribed_at = datetime.now(timezone.utc)
            discovered.error_message = None
            
            # Добавляем этот канал в список диалогов целевого аккаунта
            new_dialog = AccountDialog(
                account_id=target_account_id,
                peer_id=discovered.channel_peer_id or 1009999,
                title=discovered.channel_title or f"@{discovered.channel_username}",
                username=discovered.channel_username,
                dialog_type="CHANNEL",
                is_monitored=True
            )
            session.add(new_dialog)
            await session.commit()

            await notifier.broadcast_ws("CHANNEL_SUBSCRIBED", discovered.to_dict())
            return True, f"Аккаунт {account.phone or account.username} успешно подписался на @{discovered.channel_username}!"


channel_manager = ChannelManager()
