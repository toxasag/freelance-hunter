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


def extract_channel_links(text: str, msg_obj: Any = None) -> List[Dict[str, Any]]:
    """
    Извлекает из текста сообщения и кнопок только целевые каналы, чаты и боты:
    - Форварды Golubin: [Переслано из Название](t.me/...)
    - Инвайт-ссылки: t.me/+hash или t.me/joinchat/hash
    - Ссылки на публичные каналы/чаты: t.me/channel_name
    - Исключает личные контакты заказчиков (@username после слов "писать", "контакт", "лс", "связь")
    """
    found = []
    seen = set()

    if text:
        # 1. Форварды Golubin: [Переслано из Название](t.me/...)
        for m in re.finditer(r'\[Переслано из ([^\]]+)\]\(((?:https?:\/\/)?(?:t\.me|telegram\.me)\/[^\)]+)\)', text, re.IGNORECASE):
            fwd_title = m.group(1).strip()
            url = m.group(2).strip()
            uname = None
            inv = None
            if "/+" in url or "/joinchat/" in url or "/c/" in url:
                inv = url
            else:
                u_m = re.search(r'(?:t\.me|telegram\.me)\/([a-zA-Z0-9_]{4,32})', url)
                if u_m:
                    uname = u_m.group(1).lower()

            key = uname or inv
            if key and key not in seen:
                seen.add(key)
                found.append({
                    "username": uname,
                    "invite_link": inv,
                    "channel_title": fwd_title
                })

        # 2. Приватные инвайт-ссылки: t.me/+... или t.me/joinchat/...
        for m in re.finditer(r"(?:https?:\/\/)?(?:t\.me|telegram\.me)\/(\+[a-zA-Z0-9_-]{10,32}|joinchat\/[a-zA-Z0-9_-]{10,32})", text):
            raw = m.group(1)
            clean_hash = raw.replace("joinchat/", "").lstrip("+")
            if clean_hash not in seen:
                seen.add(clean_hash)
                found.append({
                    "username": None,
                    "invite_link": f"https://t.me/+{clean_hash}",
                    "channel_title": f"Приватный канал (+{clean_hash[:6]}...)"
                })

        # 3. Публичные каналы и чаты (явные ссылки t.me/channel_name)
        for m in re.finditer(r"(?:https?:\/\/)?(?:t\.me|telegram\.me)\/([a-zA-Z0-9_]{4,32})", text):
            raw_u = m.group(1)
            if not raw_u:
                continue
            uname = raw_u.lower()
            if (
                uname not in seen
                and uname not in {"joinchat", "share", "addstickers", "c", "s", "proxy", "socks", "login", "auth", "telegram", "durov"}
            ):
                seen.add(uname)
                found.append({
                    "username": uname,
                    "invite_link": None,
                    "channel_title": f"Канал @{uname}"
                })

    # 3. Кнопки (inline buttons)
    if msg_obj and getattr(msg_obj, "buttons", None):
        try:
            for row in msg_obj.buttons:
                for btn in row:
                    url = getattr(btn, "url", None)
                    if url and ("t.me" in url or "telegram.me" in url):
                        m_inv = re.search(r"(?:t\.me|telegram\.me)\/(\+[a-zA-Z0-9_-]{10,32}|joinchat\/[a-zA-Z0-9_-]{10,32})", url)
                        if m_inv:
                            clean_hash = m_inv.group(1).replace("joinchat/", "").lstrip("+")
                            if clean_hash not in seen:
                                seen.add(clean_hash)
                                btn_text = getattr(btn, "text", "") or f"Приватный канал (+{clean_hash[:6]}...)"
                                found.append({
                                    "username": None,
                                    "invite_link": f"https://t.me/+{clean_hash}",
                                    "channel_title": btn_text
                                })
                        else:
                            m_un = re.search(r"(?:t\.me|telegram\.me)\/([a-zA-Z0-9_]{4,32})", url)
                            if m_un:
                                uname = m_un.group(1).lower()
                                if (
                                    uname not in seen
                                    and not uname.endswith("bot")
                                    and uname not in {"joinchat", "share", "addstickers", "c", "s", "proxy", "socks", "login", "auth", "telegram"}
                                ):
                                    seen.add(uname)
                                    btn_text = getattr(btn, "text", "") or f"Канал @{uname}"
                                    found.append({
                                        "username": uname,
                                        "invite_link": None,
                                        "channel_title": btn_text
                                    })
        except Exception:
            pass

    return found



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
        fwd_peer_id: Optional[int] = None,
        invite_link: Optional[str] = None,
        msg_obj: Any = None,
        target_account_id: Optional[int] = None,
        auto_subscribe: Optional[bool] = None
    ) -> List[Dict[str, Any]]:
        """
        Проверяет пересланные сообщения:
        1. Если сообщение переслано из другого канала (MTProto fwd_from) — выявляет источник.
        2. Сканирует текст и кнопки на ссылки каналов и инвайт-ссылки.
        3. Назначает целевой аккаунт для подписки (указанный пользователем или из правила).
        4. Выполняет подписку либо ставит в очередь обнаруженных каналов.
        """
        candidates = []
        if fwd_channel_username or fwd_peer_id or invite_link:
            candidates.append({
                "username": fwd_channel_username,
                "invite_link": invite_link,
                "channel_title": fwd_channel_title or (f"Канал @{fwd_channel_username}" if fwd_channel_username else "Канал"),
                "peer_id": fwd_peer_id
            })

        # Дополняем кандидатами из текста и кнопок
        for item in extract_channel_links(message_text, msg_obj):
            if not any(
                (c["username"] and c["username"] == item["username"]) or
                (c["invite_link"] and c["invite_link"] == item["invite_link"])
                for c in candidates
            ):
                candidates.append({
                    "username": item["username"],
                    "invite_link": item["invite_link"],
                    "channel_title": item["channel_title"],
                    "peer_id": None
                })

        if not candidates:
            return []

        discovered_results = []
        async with get_db_session() as session:
            # Если целевой аккаунт или автоподписка не переданы явно, берем из сохраненного правила
            if target_account_id is None:
                rule_stmt = select(ForwardDiscoveryRule).where(ForwardDiscoveryRule.is_active == True)
                res_rules = await session.execute(rule_stmt)
                rule = res_rules.scalars().first()
                target_account_id = rule.target_account_id if rule else None
                if auto_subscribe is None:
                    auto_sub = rule.auto_subscribe if rule else False
                else:
                    auto_sub = auto_subscribe
            else:
                auto_sub = auto_subscribe if auto_subscribe is not None else False

            # Если всё ещё не задан — берем первый активный аккаунт
            if not target_account_id:
                harvester_stmt = select(TelegramAccount).where(
                    TelegramAccount.role == "HARVESTER",
                    TelegramAccount.status == "ACTIVE"
                ).order_by(TelegramAccount.id.asc())
                h_res = await session.execute(harvester_stmt)
                h_acc = h_res.scalars().first()
                if not h_acc:
                    h_res_any = await session.execute(
                        select(TelegramAccount).where(TelegramAccount.status == "ACTIVE").order_by(TelegramAccount.id.asc())
                    )
                    h_acc = h_res_any.scalars().first()
                if h_acc:
                    target_account_id = h_acc.id

            for cand in candidates:
                uname = cand["username"]
                inv = cand["invite_link"]

                # Проверяем дубликат в базе
                stmt = select(DiscoveredChannel)
                if uname:
                    stmt = stmt.where(DiscoveredChannel.channel_username == uname)
                elif inv:
                    stmt = stmt.where(DiscoveredChannel.invite_link == inv)
                else:
                    continue

                res = await session.execute(stmt)
                existing = res.scalars().first()
                if existing:
                    discovered_results.append(existing.to_dict())
                    continue

                discovered = DiscoveredChannel(
                    channel_title=cand["channel_title"],
                    channel_username=uname,
                    channel_peer_id=cand["peer_id"],
                    invite_link=inv,
                    found_in_account_id=found_in_account_id,
                    found_in_dialog_title=found_in_dialog_title,
                    assigned_subscriber_account_id=target_account_id,
                    status="DISCOVERED"
                )
                session.add(discovered)
                await session.flush()
                d_dict = discovered.to_dict()
                discovered_results.append(d_dict)

                await notifier.broadcast_ws("NEW_DISCOVERED_CHANNEL", d_dict)

                # Если включена автоподписка и определен целевой аккаунт
                if auto_sub and target_account_id:
                    await session.commit()
                    await self.subscribe_account_to_channel(discovered.id, target_account_id)

            await session.commit()

        return discovered_results

    async def subscribe_account_to_channel(
        self,
        discovered_id: int,
        target_account_id: int
    ) -> Tuple[bool, str]:
        """
        Подписывает выбранный аккаунт (например, Genadich24037) на обнаруженный канал:
        - Публичный канал: JoinChannelRequest(username)
        - Приватная инвайт-ссылка: ImportChatInviteRequest(hash)
        - Обрабатывает UserAlreadyParticipantError
        - Автоматически включает мониторинг канала в источниках целевого аккаунта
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

            # Реальный вызов Telethon
            if not is_mock_acc and (account.api_id or (settings.telegram_api_id and settings.telegram_api_id != 2040)):
                chosen_api_id = account.api_id or settings.telegram_api_id
                chosen_api_hash = account.api_hash or settings.telegram_api_hash
                client = TelegramClient(StringSession(raw_session), chosen_api_id, chosen_api_hash, **CLIENT_DEVICE_PARAMS)
                await client.connect()
                try:
                    if discovered.invite_link or (discovered.channel_username and str(discovered.channel_username).startswith("+")):
                        raw_link = discovered.invite_link or discovered.channel_username
                        hash_code = raw_link.replace("https://t.me/+", "").replace("https://t.me/joinchat/", "").replace("t.me/+", "").replace("t.me/joinchat/", "").lstrip("+")
                        await client(ImportChatInviteRequest(hash_code))
                    elif discovered.channel_username:
                        clean_uname = discovered.channel_username.lstrip("@").replace("https://t.me/", "").replace("t.me/", "")
                        from telethon.tl.types import Channel, Chat, User
                        entity = await client.get_entity(clean_uname)
                        if isinstance(entity, User):
                            discovered.status = "SKIPPED"
                            discovered.error_message = f"@{clean_uname} является личным контактом, а не каналом"
                            await session.commit()
                            return False, f"@{clean_uname} является личным контактом, а не каналом"
                        await client(JoinChannelRequest(entity))
                except Exception as e:
                    err_str = str(e)
                    # Если уже подписан (UserAlreadyParticipantError) или отправлена заявка, считаем успешным!
                    if "UserAlreadyParticipantError" in err_str or "already a participant" in err_str.lower() or "successfully requested to join" in err_str.lower():
                        pass
                    elif "No user has" in err_str or "UsernameNotOccupiedError" in err_str or "Cannot find any entity" in err_str:
                        discovered.status = "UNAVAILABLE"
                        discovered.error_message = "Канал не существует или удален из Telegram"
                        await session.commit()
                        return False, f"Канал не найден или удален из Telegram"
                    elif "UsernameInvalidError" in err_str:
                        discovered.status = "UNAVAILABLE"
                        discovered.error_message = "Некорректный адрес канала"
                        await session.commit()
                        return False, "Некорректный адрес канала"
                    else:
                        discovered.status = "FAILED"
                        discovered.error_message = err_str
                        await session.commit()
                        return False, f"Ошибка подписки через Telethon: {e}"
                finally:
                    await client.disconnect()

            # Успешная фиксация подписки
            discovered.status = "SUBSCRIBED"
            discovered.assigned_subscriber_account_id = target_account_id
            discovered.subscribed_at = datetime.now(timezone.utc)
            discovered.error_message = None

            # Добавляем или активируем диалог в списке источников целевого аккаунта
            clean_name = discovered.channel_username.lstrip("@") if discovered.channel_username else None
            stmt_d = select(AccountDialog).where(
                AccountDialog.account_id == target_account_id,
                ((AccountDialog.username == clean_name) | (AccountDialog.title == discovered.channel_title))
            )
            res_d = await session.execute(stmt_d)
            existing_dialog = res_d.scalars().first()

            if existing_dialog:
                existing_dialog.is_monitored = True
            else:
                new_dialog = AccountDialog(
                    account_id=target_account_id,
                    peer_id=discovered.channel_peer_id or 1009999,
                    title=discovered.channel_title or (f"@{clean_name}" if clean_name else "Канал из пересылки"),
                    username=clean_name,
                    dialog_type="CHANNEL",
                    is_monitored=True,
                    description=f"Автоматически подключен из пересылок (найден в аккаунте #{discovered.found_in_account_id})"
                )
                session.add(new_dialog)

            await session.commit()
            d_dict = discovered.to_dict()
            await notifier.broadcast_ws("CHANNEL_SUBSCRIBED", d_dict)
            return True, f"Аккаунт {account.phone or account.username} успешно подписался на {discovered.channel_title}!"

    async def scan_scout_dialogs(
        self,
        account_id: int,
        dialog_id: Optional[int] = None,
        limit: int = 50,
        target_account_id: Optional[int] = None,
        auto_subscribe: Optional[bool] = None
    ) -> Dict[str, Any]:
        """
        Сканирование аккаунта (боты, каналы и чаты с пересылками):
        1. Считывает последние сообщения из указанного источника (или всех диалогов).
        2. Извлекает исходные каналы пересланных постов (fwd_from MTProto) и ссылок.
        3. Сохраняет найденные каналы и назначает выбранный пользователем целевой аккаунт.
        """
        async with get_db_session() as session:
            stmt = select(TelegramAccount).where(TelegramAccount.id == account_id)
            res = await session.execute(stmt)
            account = res.scalars().first()
            if not account:
                return {"status": "error", "error": "Аккаунт не найден", "found_count": 0, "subscribed_count": 0}

            stmt_d = select(AccountDialog).where(AccountDialog.account_id == account_id)
            if dialog_id:
                stmt_d = stmt_d.where(AccountDialog.id == dialog_id)
            else:
                stmt_d = stmt_d.where(AccountDialog.dialog_type.in_(["BOT", "CHANNEL", "GROUP"]))

            res_d = await session.execute(stmt_d)
            dialogs = res_d.scalars().all()
            if not dialogs:
                return {"status": "ok", "message": "Нет диалогов для сканирования", "found_count": 0, "subscribed_count": 0, "items": []}

            raw_session = decrypt_session(account.encrypted_session)
            is_mock = (
                "dummy" in raw_session
                or "mock" in raw_session
                or not raw_session
                or (account.phone and account.phone.startswith(("+7999", "+user_")))
            )

            total_msgs = 0
            all_discovered = []

            if is_mock:
                sample_channels = [
                    {"username": "python_jobs_ru", "title": "Python Jobs & Заказы", "source": dialogs[0].title},
                    {"username": "tg_freelance_feed", "title": "Freelance TG Feed", "source": dialogs[0].title}
                ]
                for sc in sample_channels:
                    res_items = await self.detect_and_handle_forward(
                        found_in_account_id=account_id,
                        found_in_dialog_title=sc["source"],
                        message_text=f"Переслано из @{sc['username']}: нужен парсер на Telethon",
                        fwd_channel_username=sc["username"],
                        fwd_channel_title=sc["title"],
                        target_account_id=target_account_id,
                        auto_subscribe=auto_subscribe
                    )
                    all_discovered.extend(res_items)
                return {
                    "status": "ok",
                    "success": True,
                    "mode": "test_mock",
                    "dialogs_scanned": len(dialogs),
                    "messages_scanned": 10,
                    "found_count": len(all_discovered),
                    "items": all_discovered
                }

            chosen_api_id = account.api_id or settings.telegram_api_id
            chosen_api_hash = account.api_hash or settings.telegram_api_hash
            client = TelegramClient(StringSession(raw_session), chosen_api_id, chosen_api_hash, **CLIENT_DEVICE_PARAMS)

            await client.connect()
            try:
                for d in dialogs:
                    peer = d.username or d.peer_id
                    try:
                        messages = await client.get_messages(peer, limit=limit)
                        for msg in messages:
                            if not msg or not msg.text:
                                continue
                            total_msgs += 1

                            fwd_u = None
                            fwd_title = None
                            fwd_username = None

                            if msg.fwd_from:
                                fwd_title = msg.fwd_from.from_name or None
                                if hasattr(msg.fwd_from, "from_id") and msg.fwd_from.from_id:
                                    fwd_u = getattr(msg.fwd_from.from_id, "channel_id", None)
                                    try:
                                        fwd_ent = await client.get_entity(msg.fwd_from.from_id)
                                        if fwd_ent:
                                            fwd_username = getattr(fwd_ent, "username", None)
                                            fwd_title = getattr(fwd_ent, "title", None) or fwd_title
                                    except Exception:
                                        pass

                            disc = await self.detect_and_handle_forward(
                                found_in_account_id=account_id,
                                found_in_dialog_title=d.title,
                                message_text=msg.text,
                                fwd_channel_username=fwd_username,
                                fwd_channel_title=fwd_title,
                                fwd_peer_id=fwd_u,
                                msg_obj=msg,
                                target_account_id=target_account_id,
                                auto_subscribe=auto_subscribe
                            )
                            all_discovered.extend(disc)
                    except Exception:
                        continue
            finally:
                await client.disconnect()

            return {
                "status": "ok",
                "success": True,
                "dialogs_scanned": len(dialogs),
                "messages_scanned": total_msgs,
                "found_count": len(all_discovered),
                "items": all_discovered
            }


channel_manager = ChannelManager()

