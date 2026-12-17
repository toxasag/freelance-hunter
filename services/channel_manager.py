import os
import re
import asyncio
import logging
from datetime import datetime, timezone, timedelta
from typing import List, Dict, Any, Optional, Tuple
from sqlalchemy import select, update, delete, or_, and_, text, func
from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.tl.functions.channels import JoinChannelRequest, GetFullChannelRequest, LeaveChannelRequest, GetChannelRecommendationsRequest
from telethon.tl.functions.users import GetFullUserRequest
from telethon.tl.functions.messages import ImportChatInviteRequest
from telethon.tl.types import Channel, Chat, User
from telethon.errors import FloodWaitError, RpcCallFailError
from config import settings
from database.connection import get_db_session
from database.models import (
    TelegramAccount, AccountDialog, ForwardDiscoveryRule, DiscoveredChannel, ChannelStat, SystemSetting, Order, decrypt_session
)
from services.approval_notifier import notifier
from services.telegram_auth import CLIENT_DEVICE_PARAMS

logger = logging.getLogger(__name__)

# Блокировка сессий Telegram по ID аккаунта для исключения конкурентных запросов и повреждения сессии
_account_locks: Dict[int, asyncio.Lock] = {}


def get_account_lock(account_id: int) -> asyncio.Lock:
    if account_id not in _account_locks:
        _account_locks[account_id] = asyncio.Lock()
    return _account_locks[account_id]

# Ключевые слова для фильтрации каналов и рекомендаций (бизнес, IT, вакансии против развлекательного мусора)
RELEVANT_POSITIVE_KEYWORDS = [
    "заказ", "заказы", "ваканси", "работа", "фриланс", "freelance", "job", "jobs", "work", "проект", "подработк",
    "разработк", "программирован", "программист", "developer", "backend", "frontend", "fullstack",
    "python", "питон", "пайтон", "парсер", "парсинг", "scraping", "бот", "боты", "aiogram", "telethon",
    "it ", " it", "it-", "айти", "веб", "сайт", "лендинг", "mobile", "ios", "android", "flutter",
    "бизнес", "предпринимател", "нетворкинг", "networking", "b2b", "стартап", "селлер", "маркетплейс",
    "wildberries", "ozon", "wb", "ecommerce", "дизайн", "ui/ux", "трафик", "digital",
    "чат", "chat", "сообществ", "клуб", "club", "агентств", "студи", "услуг"
]

SPAM_NEGATIVE_KEYWORDS = [
    "18+", "porn", "порно", "секс", "интим", "сливы", "знакомств", "dating", "эротик", "webcam", "онлифанс", "onlyfans",
    "казино", "casino", "слоты", "slots", "вулкан", "вавада", "vavada", "1win", "1xbet", "ставка", "ставки",
    "букмекер", "melbet", "рулетк", "азарт",
    "сигналы", "памп", "pump", "crypto pump", "быстрый заработок", "кнопка бабло", "раскрутка депозита", "схема заработка",
    "мемы", "memes", "юмор", "приколы", "анекдот", "гороскоп", "астролог", "музыка", "треки", "песни", "фильмы", "сериалы", "кино"
]


def is_source_relevant_for_orders(
    title: str,
    username: Optional[str] = None,
    description: Optional[str] = None
) -> Tuple[bool, str]:
    """
    Проверяет релевантность источника для поиска коммерческих заказов:
    - Отсекает спам, адалт 18+, казино, крипто-скам, мемы, музыку.
    - Одобряет каналы с вакансиями, заказами, IT, разработкой, бизнесом и предпринимательством.
    """
    full_text = f"{title or ''} {username or ''} {description or ''}".lower()

    for neg in SPAM_NEGATIVE_KEYWORDS:
        if neg in full_text:
            return False, f"Отсеян нецелевой/спам контент: '{neg}'"

    for pos in RELEVANT_POSITIVE_KEYWORDS:
        if pos in full_text:
            return True, f"Релевантная тематика: '{pos}'"

    return False, "Тематика не связана с заказами или бизнесом"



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
                                is_mon_default = (dtype in ["CHANNEL", "GROUP", "SUPERGROUP"] and account.role in ["HARVESTER", "SCOUT"])
                                dialog = AccountDialog(
                                    account_id=account_id,
                                    peer_id=d.id,
                                    title=d.name or f"Chat {d.id}",
                                    username=username,
                                    dialog_type=dtype,
                                    is_monitored=is_mon_default,
                                    unread_count=d.unread_count,
                                    last_message_text=d.message.message if d.message else None,
                                    photo_path=photo_path,
                                    description=description
                                )
                                session.add(dialog)
                            else:
                                dialog.title = d.name or dialog.title
                                dialog.username = username or dialog.username
                                if (not dialog.peer_id or dialog.peer_id == 1009999) and d.id:
                                    dialog.peer_id = d.id
                                dialog.unread_count = d.unread_count
                                if photo_path:
                                    dialog.photo_path = photo_path
                                if description:
                                    dialog.description = description
                                if d.message:
                                    dialog.last_message_text = d.message.message
                                # Автоматически включаем мониторинг для живых каналов/групп на HARVESTER/SCOUT
                                if (
                                    dtype in ["CHANNEL", "GROUP", "SUPERGROUP"]
                                    and account.role in ["HARVESTER", "SCOUT"]
                                    and not dialog.is_monitored
                                    and not (dialog.description and (
                                        dialog.description.startswith("Отписан")
                                        or dialog.description.startswith("Заблокирован")
                                    ))
                                ):
                                    dialog.is_monitored = True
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

            stmt_d = (
                select(AccountDialog)
                .where(
                    AccountDialog.account_id == account_id,
                    AccountDialog.is_monitored == True
                )
                .order_by(AccountDialog.last_harvested_at.asc().nullsfirst(), AccountDialog.id.asc())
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

            async with get_account_lock(account_id):
                client = TelegramClient(StringSession(raw_session), chosen_api_id, chosen_api_hash, **CLIENT_DEVICE_PARAMS)

                await client.connect()
                try:
                    if not await client.is_user_authorized():
                        logger.warning(f"🔒 Аккаунт #{account_id} ({account.phone}) не авторизован — требуется повторный вход")
                        return {
                            "status": "error",
                            "success": False,
                            "error": f"Аккаунт {account.phone} не авторизован (сессия слетела)",
                            "dialogs_checked": 0,
                            "total_harvested": 0,
                            "processed": 0
                        }
                    # Прогреваем кэш сущностей диалогов (чтобы знать access_hash для каналов без юзернейма)
                    try:
                        await client.get_dialogs(limit=100)
                    except Exception:
                        pass

                    for idx, d in enumerate(dialogs, 1):
                        # Пропускаем фиктивные диалоги только если у них нет ни реального peer_id, ни username
                        if not d.username and (not d.peer_id or d.peer_id == 1009999 or abs(d.peer_id) < 10000):
                            continue

                        peer = f"@{d.username.lstrip('@')}" if d.username else d.peer_id
                        is_first = not d.last_read_message_id or d.last_read_message_id == 0

                        try:
                            if is_first:
                                # Первое подключение: строго до 50 сообщений и не старше 1 часа
                                messages = await client.get_messages(peer, limit=50)
                                valid_msgs = []
                                for msg in messages:
                                    if not msg or not msg.text:
                                        continue
                                    msg_dt = msg.date
                                    if msg_dt and msg_dt.tzinfo is None:
                                        msg_dt = msg_dt.replace(tzinfo=timezone.utc)
                                    if msg_dt and msg_dt < cutoff_1h:
                                        break
                                    valid_msgs.append(msg)

                                # Если сообщений нет в окне 1ч, но диалог не пуст — фиксируем оффсет,
                                # чтобы не перечитывать старые посты на каждом тике
                                if not valid_msgs and messages:
                                    d.last_read_message_id = messages[0].id
                                    d.last_harvested_at = datetime.now(timezone.utc)
                            else:
                                # Последующий сбор: только новые (min_id)
                                min_id = d.last_read_message_id or 0
                                messages = await client.get_messages(peer, min_id=min_id, limit=50)
                                valid_msgs = [m for m in messages if m and m.text]

                            if valid_msgs:
                                max_msg_id = max(m.id for m in valid_msgs)
                                channel_tag = f"@{d.username.lstrip('@')}" if d.username else d.title

                                for msg in valid_msgs:
                                    author_uname = getattr(msg.sender, "username", None) if msg.sender else None
                                    author_id = getattr(msg, "sender_id", None)

                                    await process_incoming_message(
                                        source_channel=channel_tag,
                                        raw_text=msg.text,
                                        source_message_id=msg.id,
                                        author_username=author_uname,
                                        author_id=author_id
                                    )

                                    if msg.fwd_from:
                                        fwd_u = getattr(msg.fwd_from.from_id, "channel_id", None) if hasattr(msg.fwd_from, "from_id") else None
                                        fwd_title = getattr(msg.fwd_from, "from_name", None)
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

                            # Регулярный коммит в БД, чтобы прогресс не терялся
                            if valid_msgs or (idx % 10 == 0):
                                await session.commit()

                            # Щадящая задержка между запросами к Telegram для защиты от бана и RpcCallFailError
                            await asyncio.sleep(0.3)

                        except FloodWaitError as fe:
                            logger.warning(f"FloodWait для аккаунта {account_id} на диалоге {d.title}: {fe.seconds}с")
                            d.last_harvested_at = datetime.now(timezone.utc)
                            await session.commit()
                            if fe.seconds > 300:
                                # Длительный FloodWait действует на весь аккаунт — прерываем проход, чтобы не спамить RPC
                                break
                            if fe.seconds > 60:
                                continue
                            await asyncio.sleep(min(fe.seconds, 15))
                            continue
                        except RpcCallFailError as re:
                            logger.warning(f"Telegram RPC ошибка на диалоге {d.title}: {re}")
                            await asyncio.sleep(2)
                            continue
                        except Exception as e:
                            logger.debug(f"Ошибка сбора для {d.title}: {e}")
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

            if discovered.is_blacklisted:
                return False, f"Канал занесен в черный список ({discovered.error_message or 'Спам / скам'}) и заблокирован для подписки"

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

    async def unsubscribe_and_blacklist_channel(
        self,
        channel_name_or_username: str,
        reason: str = "Обнаружен спам / скам-рефералки"
    ) -> Dict[str, Any]:
        """
        Полная блокировка и авто-отписка от спам-источника со всех аккаунтов:
        1. Находит или создает ChannelStat с флагом is_blacklisted=True.
        2. Помечает DiscoveredChannel как is_blacklisted=True, status='BLOCKED_SPAM'.
        3. Во всех аккаунтах отключает мониторинг AccountDialog (is_monitored=False).
        4. В реальных аккаунтах Telethon выходит из канала (LeaveChannelRequest / delete_dialog).
        5. Навсегда блокирует повторную подписку планировщиком.
        """
        raw_target = (channel_name_or_username or "").strip()
        clean_username = raw_target.lstrip("@").replace("https://t.me/", "").replace("t.me/", "").strip().lower()

        unsubscribed_accounts = []

        async with get_db_session() as session:
            # 1. Помечаем в ChannelStat
            stmt_cs = select(ChannelStat).where(
                or_(
                    ChannelStat.channel_name == raw_target,
                    ChannelStat.channel_name == f"@{clean_username}",
                    ChannelStat.channel_name.ilike(f"%{clean_username}%")
                )
            )
            cs_res = await session.execute(stmt_cs)
            cstat = cs_res.scalars().first()
            if cstat:
                cstat.is_blacklisted = True
                cstat.blacklist_reason = reason
            else:
                cstat = ChannelStat(
                    channel_name=f"@{clean_username}" if clean_username else raw_target,
                    total_posts=1,
                    high_score_orders=0,
                    spam_detected=1,
                    replies_converted=0,
                    is_blacklisted=True,
                    blacklist_reason=reason
                )
                session.add(cstat)

            # 2. Помечаем в DiscoveredChannel
            stmt_dc = select(DiscoveredChannel).where(
                or_(
                    DiscoveredChannel.channel_username == clean_username,
                    DiscoveredChannel.channel_title == raw_target,
                    DiscoveredChannel.invite_link == raw_target
                )
            )
            dc_res = await session.execute(stmt_dc)
            for dc in dc_res.scalars().all():
                dc.is_blacklisted = True
                dc.status = "BLOCKED_SPAM"
                dc.error_message = f"Заблокирован в блэклисте: {reason}"

            # 3. Деактивируем мониторинг в диалогах всех аккаунтов
            stmt_d = select(AccountDialog).where(
                or_(
                    AccountDialog.username == clean_username,
                    AccountDialog.title == raw_target
                )
            )
            dialogs_to_leave = (await session.execute(stmt_d)).scalars().all()
            for d in dialogs_to_leave:
                d.is_monitored = False

            # 4. Собираем активные аккаунты для реальной отписки
            acc_ids = list(set([d.account_id for d in dialogs_to_leave]))
            if not acc_ids:
                all_accs_stmt = select(TelegramAccount).where(TelegramAccount.status == "ACTIVE")
                all_accs = (await session.execute(all_accs_stmt)).scalars().all()
            else:
                all_accs_stmt = select(TelegramAccount).where(TelegramAccount.id.in_(acc_ids))
                all_accs = (await session.execute(all_accs_stmt)).scalars().all()

            await session.commit()

        # 5. Реальная отписка через Telethon со всех задействованных аккаунтов
        for acc in all_accs:
            raw_session = decrypt_session(acc.encrypted_session) if acc.encrypted_session else ""
            if not raw_session or "dummy" in raw_session or "mock" in raw_session:
                unsubscribed_accounts.append({
                    "account_id": acc.id,
                    "phone": acc.phone,
                    "status": "mock_unsubscribed"
                })
                continue

            chosen_api_id = acc.api_id or settings.telegram_api_id
            chosen_api_hash = acc.api_hash or settings.telegram_api_hash
            client = TelegramClient(StringSession(raw_session), chosen_api_id, chosen_api_hash, **CLIENT_DEVICE_PARAMS)
            try:
                await client.connect()
                try:
                    entity_to_leave = None
                    if clean_username:
                        try:
                            entity_to_leave = await client.get_entity(clean_username)
                        except Exception:
                            pass
                    if not entity_to_leave:
                        async for dlg in client.iter_dialogs(limit=100):
                            if (dlg.name and dlg.name == raw_target) or (getattr(dlg.entity, "username", None) == clean_username):
                                entity_to_leave = dlg.entity
                                break

                    if entity_to_leave:
                        try:
                            await client(LeaveChannelRequest(entity_to_leave))
                        except Exception:
                            await client.delete_dialog(entity_to_leave)
                        unsubscribed_accounts.append({
                            "account_id": acc.id,
                            "phone": acc.phone,
                            "status": "success_left"
                        })
                    else:
                        unsubscribed_accounts.append({
                            "account_id": acc.id,
                            "phone": acc.phone,
                            "status": "not_in_dialogs"
                        })
                finally:
                    await client.disconnect()
            except Exception as e:
                unsubscribed_accounts.append({
                    "account_id": acc.id,
                    "phone": acc.phone,
                    "status": f"telethon_error: {e}"
                })

        logger.info(f"🚫 Канал {raw_target} занесен в черный список и отписан: {reason}")
        await notifier.broadcast_ws("CHANNEL_BLACKLISTED", {
            "target": raw_target,
            "reason": reason,
            "unsubscribed_accounts": unsubscribed_accounts
        })
        return {
            "success": True,
            "target": raw_target,
            "reason": reason,
            "unsubscribed_accounts": unsubscribed_accounts
        }

    async def toggle_all_dialogs(
        self,
        account_id: Optional[int] = None,
        is_monitored: bool = True
    ) -> int:
        """Включает или выключает сбор для всех каналов и групп."""
        async with get_db_session() as session:
            stmt = update(AccountDialog).where(
                AccountDialog.dialog_type.in_(["CHANNEL", "GROUP", "SUPERGROUP"])
            )
            if account_id:
                stmt = stmt.where(AccountDialog.account_id == account_id)
            else:
                harvester_subq = select(TelegramAccount.id).where(
                    TelegramAccount.role.in_(["HARVESTER", "SCOUT"])
                )
                stmt = stmt.where(AccountDialog.account_id.in_(harvester_subq))

            stmt = stmt.values(is_monitored=is_monitored)
            res = await session.execute(stmt)
            await session.commit()
            logger.info(f"⚡ Переключен статус сбора (is_monitored={is_monitored}) для {res.rowcount} каналов (аккаунт: {account_id or 'все'})")
            return res.rowcount

    async def get_low_yield_channels(
        self,
        days_threshold: float = 3.0,
        min_posts: int = 15
    ) -> List[Dict[str, Any]]:
        """
        Возвращает список каналов с низкой эффективностью:
        - В мониторинге >= days_threshold суток (или >= 50 постов)
        - 0 качественных заявок (high_score_orders == 0)
        - Или высокий спам-рейт (>= 5 спам-постов при 0 заявок)
        """
        async with get_db_session() as session:
            sql = text("""
                SELECT 
                    d.id as dialog_id,
                    d.account_id,
                    ta.phone as account_phone,
                    ta.username as account_username,
                    d.title,
                    d.username,
                    d.dialog_type,
                    COALESCE(cs.total_posts, 0) as total_posts,
                    COALESCE(cs.high_score_orders, 0) as high_score_orders,
                    COALESCE(cs.spam_detected, 0) as spam_detected,
                    COALESCE(cs.replies_converted, 0) as replies_converted,
                    d.updated_at,
                    d.last_harvested_at,
                    ROUND((julianday('now') - julianday(COALESCE(cs.last_post_at, d.updated_at))), 1) as days_since_last_post,
                    ROUND((julianday('now') - julianday(d.updated_at)), 1) as days_in_system
                FROM account_dialogs d
                JOIN telegram_accounts ta ON ta.id = d.account_id
                LEFT JOIN channel_stats cs ON (
                    (d.username IS NOT NULL AND (cs.channel_name = '@' || d.username OR cs.channel_name = d.username))
                    OR (d.username IS NULL AND cs.channel_name = d.title)
                )
                WHERE d.dialog_type IN ('CHANNEL', 'GROUP')
                  AND ta.role IN ('HARVESTER', 'SCOUT')
                  AND d.is_monitored = 1
                  AND (
                      (COALESCE(cs.high_score_orders, 0) = 0 AND COALESCE(cs.total_posts, 0) >= :min_posts AND ROUND((julianday('now') - julianday(d.updated_at)), 1) >= :days_threshold)
                      OR (COALESCE(cs.spam_detected, 0) >= 5 AND COALESCE(cs.high_score_orders, 0) == 0)
                      OR (COALESCE(cs.total_posts, 0) >= 50 AND COALESCE(cs.high_score_orders, 0) == 0)
                  )
                ORDER BY COALESCE(cs.total_posts, 0) DESC
            """)
            res = await session.execute(sql, {"min_posts": min_posts, "days_threshold": days_threshold})
            rows = res.fetchall()

            candidates = []
            for r in rows:
                candidates.append({
                    "dialog_id": r.dialog_id,
                    "account_id": r.account_id,
                    "account_display": f"{r.account_phone or ''} (@{r.account_username or ''})".strip(),
                    "title": r.title,
                    "username": r.username,
                    "dialog_type": r.dialog_type,
                    "total_posts": r.total_posts,
                    "high_score_orders": r.high_score_orders,
                    "spam_detected": r.spam_detected,
                    "replies_converted": r.replies_converted,
                    "days_in_system": r.days_in_system or 0,
                    "days_since_last_post": r.days_since_last_post or 0,
                    "last_harvested_at": r.last_harvested_at.isoformat() if hasattr(r.last_harvested_at, "isoformat") else (str(r.last_harvested_at) if r.last_harvested_at else None),
                    "reason": f"0 заявок за {r.days_in_system or 0} дн. ({r.total_posts} постов)" if r.total_posts > 0 else f"Нет активности {r.days_in_system or 0} дн."
                })
            return candidates

    async def unsubscribe_dialog(
        self,
        dialog_id: int,
        reason: str = "Низкая эффективность: 0 лидов за 3+ суток"
    ) -> Dict[str, Any]:
        """
        Отписывает конкретный диалог от Telegram-аккаунта:
        - Вызывает Telethon LeaveChannelRequest (или delete_dialog).
        - Помечает AccountDialog: is_monitored = False.
        - Помечает ChannelStat: is_blacklisted = True.
        - Помечает DiscoveredChannel: status = 'PRUNED_LOW_YIELD', is_blacklisted = True.
        """
        async with get_db_session() as session:
            stmt = select(AccountDialog).where(AccountDialog.id == dialog_id)
            dialog = (await session.execute(stmt)).scalars().first()
            if not dialog:
                return {"success": False, "error": f"Диалог #{dialog_id} не найден"}

            account_id = dialog.account_id
            peer_id = dialog.peer_id
            clean_username = dialog.username.lstrip("@").strip() if dialog.username else None
            channel_title = dialog.title

            stmt_acc = select(TelegramAccount).where(TelegramAccount.id == account_id)
            acc = (await session.execute(stmt_acc)).scalars().first()
            if not acc:
                return {"success": False, "error": f"Аккаунт #{account_id} не найден"}

            raw_session = decrypt_session(acc.encrypted_session) if acc.encrypted_session else ""
            is_mock = not raw_session or "dummy" in raw_session or "mock" in raw_session

            # 1. Помечаем в БД
            dialog.is_monitored = False
            dialog.description = f"Отписан: {reason}"

            # ChannelStat
            stmt_cs = select(ChannelStat).where(
                or_(
                    ChannelStat.channel_name == channel_title,
                    ChannelStat.channel_name == f"@{clean_username}" if clean_username else False,
                    ChannelStat.channel_name == clean_username if clean_username else False
                )
            )
            cs = (await session.execute(stmt_cs)).scalars().first()
            if cs:
                cs.is_blacklisted = True
                cs.blacklist_reason = reason

            # DiscoveredChannel
            if clean_username:
                stmt_dc = select(DiscoveredChannel).where(
                    or_(
                        DiscoveredChannel.channel_username == clean_username,
                        DiscoveredChannel.channel_title == channel_title
                    )
                )
                dcs = (await session.execute(stmt_dc)).scalars().all()
                for dc in dcs:
                    dc.is_blacklisted = True
                    dc.status = "PRUNED_LOW_YIELD"
                    dc.error_message = reason

            await session.commit()

        # 2. Выход из канала в Telegram под замком аккаунта
        leave_status = "ok"
        if not is_mock:
            chosen_api_id = acc.api_id or settings.telegram_api_id
            chosen_api_hash = acc.api_hash or settings.telegram_api_hash
            async with get_account_lock(account_id):
                client = TelegramClient(StringSession(raw_session), chosen_api_id, chosen_api_hash, **CLIENT_DEVICE_PARAMS)
                await client.connect()
                try:
                    entity_to_leave = None
                    if clean_username:
                        try:
                            entity_to_leave = await client.get_input_entity(clean_username)
                        except Exception:
                            pass
                    if not entity_to_leave and peer_id:
                        try:
                            entity_to_leave = await client.get_input_entity(peer_id)
                        except Exception:
                            pass
                    if not entity_to_leave:
                        async for dlg in client.iter_dialogs(limit=80):
                            if (dlg.name and dlg.name == channel_title) or (getattr(dlg.entity, "username", None) == clean_username):
                                entity_to_leave = dlg.entity
                                break

                    if entity_to_leave:
                        try:
                            await client(LeaveChannelRequest(entity_to_leave))
                        except Exception:
                            await client.delete_dialog(entity_to_leave)
                        leave_status = "left_telegram"
                    else:
                        leave_status = "entity_not_found"
                except Exception as e:
                    leave_status = f"telethon_error: {e}"
                finally:
                    await client.disconnect()

        logger.info(f"🗑 Отписан от канала {channel_title} (@{clean_username or ''}) на аккаунте #{account_id}: {leave_status}")
        await notifier.broadcast_ws("CHANNEL_UNSUBSCRIBED", {
            "dialog_id": dialog_id,
            "channel_title": channel_title,
            "username": clean_username,
            "account_id": account_id,
            "reason": reason
        })
        return {
            "success": True,
            "dialog_id": dialog_id,
            "channel_title": channel_title,
            "username": clean_username,
            "leave_status": leave_status,
            "message": f"Успешно отписан от {channel_title}"
        }

    async def prune_low_yield_batch(
        self,
        dialog_ids: Optional[List[int]] = None,
        max_channels: int = 15,
        days_threshold: float = 3.0
    ) -> Dict[str, Any]:
        """
        Пакетная отписка от неэффективных каналов с защитными паузами против FloodWait.
        """
        if not dialog_ids:
            candidates = await self.get_low_yield_channels(days_threshold=days_threshold)
            dialog_ids = [c["dialog_id"] for c in candidates[:max_channels]]

        if not dialog_ids:
            return {"success": True, "total": 0, "pruned": 0, "message": "Нет каналов для отписки"}

        results = []
        pruned_count = 0
        for did in dialog_ids[:max_channels]:
            try:
                res = await self.unsubscribe_dialog(did)
                results.append(res)
                if res.get("success"):
                    pruned_count += 1
            except Exception as e:
                results.append({"dialog_id": did, "success": False, "error": str(e)})
            await asyncio.sleep(4)  # Пауза между отписками против FloodWait

        return {
            "success": pruned_count > 0,
            "total": len(dialog_ids[:max_channels]),
            "pruned": pruned_count,
            "results": results,
            "message": f"Успешно отписано от {pruned_count} неэффективных каналов."
        }

    async def auto_prune_low_yield_step(
        self,
        days_threshold: float = 3.0,
        max_per_step: int = 3
    ) -> int:
        """
        Фоновый шаг авто-отписки от каналов без заявок за 3+ дней.
        За один вызов отписывает 2-3 канала, чтобы плавно разгружать пул без пиковых нагрузок.
        """
        candidates = await self.get_low_yield_channels(days_threshold=days_threshold)
        if not candidates:
            return 0

        to_prune = candidates[:max_per_step]
        pruned = 0
        for c in to_prune:
            try:
                res = await self.unsubscribe_dialog(
                    c["dialog_id"],
                    reason=f"Авто-чистка: 0 заявок за {c['days_in_system']} дн. ({c['total_posts']} постов)"
                )
                if res.get("success"):
                    pruned += 1
            except Exception as e:
                logger.warning(f"Ошибка авто-отписки от диалога {c['dialog_id']}: {e}")
            await asyncio.sleep(5)
        return pruned

    async def fetch_recommended_sources(
        self,
        account_id: Optional[int] = None,
        max_channels_to_probe: int = 10
    ) -> Dict[str, Any]:
        """
        Сбор нативных рекомендаций Telegram (GetChannelRecommendationsRequest):
        1. Опрашивает существующие качественные каналы аккаунта.
        2. Фильтрует найденные каналы через is_source_relevant_for_orders (бизнес/вакансии/разработка).
        3. Исключает развлекательный спам (мемы, музыка, 18+, казино) и каналы из блэклиста.
        4. Сохраняет одобренные каналы в discovered_channels (origin='RECOMMENDED_TELEGRAM').
        """
        async with get_db_session() as session:
            # Получаем аккаунт
            if account_id:
                stmt_acc = select(TelegramAccount).where(TelegramAccount.id == account_id)
            else:
                stmt_acc = select(TelegramAccount).where(
                    TelegramAccount.status == "ACTIVE",
                    TelegramAccount.role.in_(["HARVESTER", "OUTREACH"])
                ).order_by(TelegramAccount.id.asc())
            acc = (await session.execute(stmt_acc)).scalars().first()
            if not acc:
                return {"status": "error", "error": "Нет активных аккаунтов для сбора рекомендаций", "found_count": 0, "channels": []}

            raw_session = decrypt_session(acc.encrypted_session) if acc.encrypted_session else ""
            is_mock = not raw_session or "dummy" in raw_session or "mock" in raw_session or (acc.phone and acc.phone.startswith(("+7999", "+user_")))

            if is_mock:
                sample_recs = [
                    {"username": "python_freelance_orders", "title": "Python Freelance & Заказы", "desc": "Биржа заказов на Python, парсинг и ботов"},
                    {"username": "biz_networking_tg", "title": "Предприниматели & Нетворкинг", "desc": "Бизнес-клуб селлеров и стартапов, поиск разработчиков"}
                ]
                added = []
                for s in sample_recs:
                    stmt_bl = select(ChannelStat).where(
                        ChannelStat.channel_name == f"@{s['username']}",
                        ChannelStat.is_blacklisted == True
                    )
                    if (await session.execute(stmt_bl)).scalars().first():
                        continue

                    stmt_ex = select(DiscoveredChannel).where(DiscoveredChannel.channel_username == s["username"])
                    if not (await session.execute(stmt_ex)).scalars().first():
                        dc = DiscoveredChannel(
                            channel_title=s["title"],
                            channel_username=s["username"],
                            description=s["desc"],
                            entity_type="CHANNEL",
                            found_in_account_id=acc.id,
                            found_in_dialog_title="Рекомендации Telegram (Симуляция)",
                            origin="RECOMMENDED_TELEGRAM",
                            status="DISCOVERED"
                        )
                        session.add(dc)
                        await session.flush()
                        d_dict = dc.to_dict()
                        added.append(d_dict)
                        await notifier.broadcast_ws("NEW_DISCOVERED_CHANNEL", d_dict)
                await session.commit()
                return {"status": "ok", "success": True, "mode": "mock", "found_count": len(added), "channels": added}

            chosen_api_id = acc.api_id or settings.telegram_api_id
            chosen_api_hash = acc.api_hash or settings.telegram_api_hash
            added_channels = []

            async with get_account_lock(acc.id):
                client = TelegramClient(StringSession(raw_session), chosen_api_id, chosen_api_hash, **CLIENT_DEVICE_PARAMS)
                await client.connect()
                try:
                    try:
                        await client.get_dialogs(limit=60)
                    except Exception:
                        pass

                    stmt_d = select(AccountDialog).where(
                        AccountDialog.account_id == acc.id,
                        AccountDialog.dialog_type == "CHANNEL",
                        AccountDialog.is_monitored == True
                    ).order_by(func.random()).limit(max_channels_to_probe)
                    seed_dialogs = (await session.execute(stmt_d)).scalars().all()

                    probed_peers = [sd.username or sd.peer_id for sd in seed_dialogs]
                    if not probed_peers:
                        probed_peers.append(None)

                    bl_res = await session.execute(select(ChannelStat.channel_name).where(ChannelStat.is_blacklisted == True))
                    blacklist_set = set([str(r[0]).lstrip("@").lower() for r in bl_res.all() if r[0]])

                    for peer in probed_peers:
                        try:
                            input_channel = None
                            if peer:
                                try:
                                    input_channel = await client.get_input_entity(peer)
                                except Exception:
                                    continue

                            recs = await client(GetChannelRecommendationsRequest(channel=input_channel))
                            chats = getattr(recs, "chats", [])

                            for ch in chats:
                                uname = getattr(ch, "username", None)
                                clean_u = uname.lower() if uname else None
                                ch_title = getattr(ch, "title", None) or (f"@{clean_u}" if clean_u else f"Канал {ch.id}")

                                if clean_u and clean_u in blacklist_set:
                                    continue

                                is_rel, reason = is_source_relevant_for_orders(title=ch_title, username=clean_u)
                                if not is_rel:
                                    continue

                                stmt_chk = select(DiscoveredChannel)
                                if clean_u:
                                    stmt_chk = stmt_chk.where(DiscoveredChannel.channel_username == clean_u)
                                else:
                                    stmt_chk = stmt_chk.where(DiscoveredChannel.channel_title == ch_title)

                                existing = (await session.execute(stmt_chk)).scalars().first()
                                if existing:
                                    continue

                                new_disc = DiscoveredChannel(
                                    channel_title=ch_title,
                                    channel_username=clean_u,
                                    channel_peer_id=getattr(ch, "id", None),
                                    found_in_account_id=acc.id,
                                    found_in_dialog_title=f"Рекомендации к {peer or 'ленте'}",
                                    origin="RECOMMENDED_TELEGRAM",
                                    entity_type="CHANNEL",
                                    status="DISCOVERED"
                                )
                                session.add(new_disc)
                                await session.flush()
                                d_dict = new_disc.to_dict()
                                added_channels.append(d_dict)
                                await notifier.broadcast_ws("NEW_DISCOVERED_CHANNEL", d_dict)

                        except Exception as e:
                            logger.warning(f"Ошибка получения рекомендаций для {peer}: {e}")
                            continue

                    await session.commit()
                    return {
                        "status": "ok",
                        "success": True,
                        "account_id": acc.id,
                        "found_count": len(added_channels),
                        "channels": added_channels
                    }
                finally:
                    await client.disconnect()

    async def _harvest_fresh_from_date(
        self,
        cutoff_date: datetime,
        max_posts_per_dialog: int = 10
    ) -> int:
        """
        Фоновый сбор свежих постов начиная с cutoff_date (00:00:00 UTC сегодня)
        из всех активных мониторимых диалогов подключенных аккаунтов.
        """
        from services.order_pipeline import process_incoming_message

        total_collected = 0
        dialogs_count = 0
        logger.info(f"🚀 Запуск фонового сбора постов начиная с {cutoff_date.isoformat()} (лимит {max_posts_per_dialog} на диалог)...")

        async with get_db_session() as session:
            stmt_acc = select(TelegramAccount).where(TelegramAccount.status == "ACTIVE")
            accounts = (await session.execute(stmt_acc)).scalars().all()

        for acc in accounts:
            async with get_db_session() as session:
                stmt_d = select(AccountDialog).where(
                    AccountDialog.account_id == acc.id,
                    AccountDialog.is_monitored == True
                )
                dialogs = (await session.execute(stmt_d)).scalars().all()
                if not dialogs:
                    continue

                dialogs_count += len(dialogs)
                raw_session = decrypt_session(acc.encrypted_session) if acc.encrypted_session else ""
                is_mock = not raw_session or "dummy" in raw_session or "mock" in raw_session or (acc.phone and acc.phone.startswith(("+7999", "+user_")))

                if is_mock:
                    sample_orders = [
                        ("Разработка Telegram бота с приемом платежей и интеграцией CRM. Бюджет 45 000 руб. Писать @alex_fintech", 101, "alex_fintech"),
                        ("Срочно нужен парсер маркетплейсов на Python (OZON, WB). Бюджет 25 000 руб. Контакт @dmitry_wb", 102, "dmitry_wb"),
                        ("Доработка веб-интерфейса на React + FastAPI. Бюджет 35 000 руб. Писать в ЛС @sergey_lead", 103, "sergey_lead")
                    ]
                    for text, msg_id, author in sample_orders:
                        await process_incoming_message(
                            source_channel=dialogs[0].title or "@freelance_orders",
                            raw_text=text,
                            source_message_id=msg_id,
                            author_username=author
                        )
                        total_collected += 1
                    continue

                chosen_api_id = acc.api_id or settings.telegram_api_id
                chosen_api_hash = acc.api_hash or settings.telegram_api_hash

                async with get_account_lock(acc.id):
                    client = TelegramClient(StringSession(raw_session), chosen_api_id, chosen_api_hash, **CLIENT_DEVICE_PARAMS)

                    await client.connect()
                    try:
                        try:
                            await client.get_dialogs(limit=100)
                        except Exception:
                            pass

                        for idx, d in enumerate(dialogs, 1):
                            # Пропускаем фиктивные и неподтвержденные диалоги без реального peer_id
                            if not d.peer_id or d.peer_id == 1009999 or abs(d.peer_id) < 10000:
                                continue

                            peer = f"@{d.username.lstrip('@')}" if d.username else d.peer_id
                            try:
                                messages = await client.get_messages(peer, limit=max_posts_per_dialog)
                                valid_msgs = []
                                for m in messages:
                                    if not m or not m.text:
                                        continue
                                    m_date = m.date
                                    if m_date and m_date.tzinfo is None:
                                        m_date = m_date.replace(tzinfo=timezone.utc)
                                    if m_date and m_date >= cutoff_date:
                                        valid_msgs.append(m)

                                if valid_msgs:
                                    max_id = max(m.id for m in valid_msgs)
                                    channel_tag = f"@{d.username.lstrip('@')}" if d.username else d.title

                                    for msg in valid_msgs:
                                        author_uname = getattr(msg.sender, "username", None) if msg.sender else None
                                        author_id = getattr(msg, "sender_id", None)

                                        await process_incoming_message(
                                            source_channel=channel_tag,
                                            raw_text=msg.text,
                                            source_message_id=msg.id,
                                            author_username=author_uname,
                                            author_id=author_id
                                        )
                                        total_collected += 1

                                    try:
                                        await client.send_read_acknowledge(peer, max_id=max_id)
                                    except Exception:
                                        pass

                                    d.last_read_message_id = max_id
                                    d.unread_count = 0
                                    d.last_harvested_at = datetime.now(timezone.utc)
                                elif messages:
                                    # Фиксируем смещение на самом свежем посте
                                    d.last_read_message_id = messages[0].id
                                    d.last_harvested_at = datetime.now(timezone.utc)

                                # Регулярный коммит в БД
                                if valid_msgs or (idx % 10 == 0):
                                    await session.commit()

                                # Плавная задержка
                                await asyncio.sleep(0.3)

                            except FloodWaitError as fe:
                                logger.warning(f"FloodWait для аккаунта {acc.id} на {d.title}: {fe.seconds}с")
                                d.last_harvested_at = datetime.now(timezone.utc)
                                await session.commit()
                                if fe.seconds > 60:
                                    continue
                                await asyncio.sleep(min(fe.seconds, 15))
                                continue
                            except RpcCallFailError as re:
                                logger.warning(f"Telegram RPC ошибка на диалоге {d.title}: {re}")
                                await asyncio.sleep(2)
                                continue
                            except Exception as e:
                                logger.debug(f"Ошибка сбора для {d.title}: {e}")
                                continue

                        await session.commit()
                    except Exception as e:
                        logger.error(f"Ошибка сбора постов для аккаунта {acc.phone or acc.id}: {e}")
                    finally:
                        await client.disconnect()

        logger.info(f"✅ Фоновый сбор завершен: собрано {total_collected} свежих постов из {dialogs_count} диалогов.")
        try:
            await notifier.broadcast_ws("HARVEST_COMPLETED", {
                "total_fresh_collected": total_collected,
                "dialogs_scanned": dialogs_count
            })
        except Exception:
            pass
        return total_collected

    async def reset_and_harvest_fresh_today(
        self,
        mode: str = "unanswered_only",
        date_from: Optional[str] = "today",
        collect_after_reset: bool = True,
        max_posts_per_dialog: int = 10,
        run_in_background: bool = True
    ) -> Dict[str, Any]:
        """
        Транзакционно очищает старые заказы в SQLite:
        - mode == 'unanswered_only': удаляет невостребованные/необработанные заказы (PENDING_APPROVAL,
          REJECTED, EXPIRED, SCAM_PROCLADKA, и APPROVED без отправки), сохраняя историю заказов,
          по которым были отклики (SENT, REPLIED) или ответы клиентов.
        - mode == 'all': полная очистка таблицы orders.
        - Сбрасывает оффсеты чтения last_read_message_id = 0 и unread_count = 0 для всех активных мониторимых диалогов.
        - СТРОГО сохраняет telegram_accounts, сессии, discovered_channels, channel_stats и настройки!
        - Если collect_after_reset=True: запускает сбор свежих постов за сегодня (с 00:00 UTC).
        """
        now_utc = datetime.now(timezone.utc)
        if date_from == "today" or not date_from:
            cutoff_date = now_utc.replace(hour=0, minute=0, second=0, microsecond=0)
        elif date_from == "24h":
            cutoff_date = now_utc - timedelta(hours=24)
        else:
            try:
                cutoff_date = datetime.fromisoformat(str(date_from).replace("Z", "+00:00"))
                if cutoff_date.tzinfo is None:
                    cutoff_date = cutoff_date.replace(tzinfo=timezone.utc)
            except Exception:
                cutoff_date = now_utc.replace(hour=0, minute=0, second=0, microsecond=0)

        deleted_orders_count = 0
        dialogs_reset_count = 0

        async with get_db_session() as session:
            if mode == "all":
                del_stmt = delete(Order)
            else:
                del_stmt = delete(Order).where(
                    ~Order.status.in_(["SENT", "REPLIED"]),
                    Order.client_replied.isnot(True),
                    Order.sent_pitch.is_(None),
                    Order.sent_at.is_(None),
                    ~Order.lead_status.in_(["ANSWERED", "REPLIED", "MEETING_BOOKED", "DIALOG", "CONTACTED"])
                )
            del_res = await session.execute(del_stmt)
            deleted_orders_count = del_res.rowcount or 0

            # Сбрасываем last_read_message_id = 0 для всех мониторимых диалогов
            stmt_reset_d = update(AccountDialog).where(
                AccountDialog.is_monitored == True
            ).values(
                last_read_message_id=0,
                unread_count=0
            )
            res_d = await session.execute(stmt_reset_d)
            dialogs_reset_count = res_d.rowcount or 0

            await session.commit()

        # Оповещаем WebSocket клиентов о сбросе
        try:
            await notifier.broadcast_ws("ORDERS_RESET", {
                "mode": mode,
                "orders_deleted": deleted_orders_count,
                "dialogs_reset": dialogs_reset_count,
                "date_from": cutoff_date.isoformat()
            })
        except Exception as e:
            logger.warning(f"Не удалось отправить WS ORDERS_RESET: {e}")

        collection_status = "skipped"
        if collect_after_reset:
            collection_status = "started"
            if run_in_background:
                asyncio.create_task(
                    self._harvest_fresh_from_date(cutoff_date, max_posts_per_dialog)
                )
            else:
                await self._harvest_fresh_from_date(cutoff_date, max_posts_per_dialog)

        mode_desc = "все" if mode == "all" else "необработанные"
        msg = f"Очищено {deleted_orders_count} заказов ({mode_desc}). Сброшено {dialogs_reset_count} диалогов."
        if collect_after_reset:
            msg += f" Запущен сбор свежих постов за сегодня (с {cutoff_date.strftime('%H:%M UTC')})."

        logger.info(f"🧹 Сброс выполнен: {msg}")
        return {
            "status": "ok",
            "success": True,
            "mode": mode,
            "orders_deleted": deleted_orders_count,
            "orders_cleared": deleted_orders_count,
            "dialogs_reset": dialogs_reset_count,
            "collection_status": collection_status,
            "date_from": cutoff_date.isoformat(),
            "message": msg
        }



channel_manager = ChannelManager()

