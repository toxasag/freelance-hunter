import re
import random
import asyncio
from datetime import datetime, timezone
from typing import Dict, Any, List, Optional, Tuple
from sqlalchemy import select, update
from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.tl.functions.channels import JoinChannelRequest
from telethon.tl.functions.messages import ImportChatInviteRequest
from telethon.errors import (
    FloodWaitError,
    UserAlreadyParticipantError,
    ChannelPrivateError,
    InviteHashExpiredError,
    InviteHashInvalidError
)

from config import settings
from database.connection import get_db_session
from database.models import (
    TelegramAccount, AccountDialog, Order, DiscoveredChannel, decrypt_session
)
from services.deduplication import compute_content_hash
from services.scoring import evaluate_order, extract_order_contact
from services.ai_service import ai_service
from services.telegram_auth import CLIENT_DEVICE_PARAMS


# Регулярные выражения для извлечения пересылок и контактов из постов Golubin
FWD_MARKDOWN_REGEX = re.compile(
    r'\[Переслано из (.*?)\]\(((?:https?:\/\/)?(?:t\.me|telegram\.me)\/[^\)]+)\)',
    re.IGNORECASE
)
AUTHOR_EMOJI_REGEX = re.compile(
    r'😎\s*@?([a-zA-Z0-9_]{4,32})',
    re.IGNORECASE
)
CONTACT_PATTERNS = [
    re.compile(r'(?:писать|контакт|лс|связь|отклик|резюме|тг|tg)[\s:]+@([a-zA-Z0-9_]{4,32})', re.IGNORECASE),
    re.compile(r'@([a-zA-Z0-9_]{4,32})', re.IGNORECASE)
]


class GolubinParserService:
    """
    Сервис сегментации источников, парсинга пересылок каналов Golubin
    и безопасной миграции источников на аккаунт-сборщик Genadich24037.
    """

    async def classify_sources(self, account_id: int = 2) -> Dict[str, Any]:
        """
        Классифицирует отмеченные источники аккаунта на:
        - Группа А: Каналы/боты Golubin (* | Golubin)
        - Группа Б: Все остальные отмеченные источники вакансий
        """
        pattern = re.compile(r'\|\s*golubin', re.IGNORECASE)

        async with get_db_session() as session:
            stmt = select(AccountDialog).where(
                AccountDialog.account_id == account_id,
                AccountDialog.is_monitored == True
            )
            res = await session.execute(stmt)
            dialogs = res.scalars().all()

            group_a = []
            group_b = []

            for d in dialogs:
                is_golubin = bool(pattern.search(d.title)) or bool(
                    d.username and 'golubin' in d.username.lower()
                )
                d_dict = d.to_dict()
                if is_golubin:
                    group_a.append(d_dict)
                else:
                    group_b.append(d_dict)

            return {
                "account_id": account_id,
                "total_monitored": len(dialogs),
                "group_a_count": len(group_a),
                "group_b_count": len(group_b),
                "group_a": group_a,
                "group_b": group_b
            }

    def extract_forward_and_author(self, text: str, msg_obj: Any = None) -> Dict[str, Any]:
        """
        Парсит метаданные сообщения:
        - Название канала-донора и ссылку (из маркдауна `[Переслано из ...](http://t.me/...)` или MTProto `fwd_from`)
        - Контакт автора заказа (`😎 @...` или эвристика)
        - Очищенный текст без служебных хвостов Голубина
        """
        donor_title: Optional[str] = None
        donor_username: Optional[str] = None
        donor_url: Optional[str] = None
        donor_peer_id: Optional[int] = None
        donor_msg_id: Optional[int] = None
        invite_link: Optional[str] = None
        author_username: Optional[str] = None

        if not text:
            return {
                "donor_title": None,
                "donor_username": None,
                "donor_url": None,
                "donor_peer_id": None,
                "donor_msg_id": None,
                "invite_link": None,
                "author_username": None,
                "clean_text": ""
            }

        # 1. Поиск блока [Переслано из Название](t.me/...)
        fwd_match = FWD_MARKDOWN_REGEX.search(text)
        if fwd_match:
            donor_title = fwd_match.group(1).strip()
            donor_url = fwd_match.group(2).strip()

            # Разбор URL донора
            # Формат 1: t.me/c/1234567890/555 (приватная супергруппа)
            c_match = re.search(r'(?:t\.me|telegram\.me)\/c\/(\d+)(?:\/(\d+))?', donor_url)
            if c_match:
                donor_peer_id = int(f"-100{c_match.group(1)}")
                if c_match.group(2):
                    donor_msg_id = int(c_match.group(2))
            else:
                # Формат 2: t.me/+hash или t.me/joinchat/hash (инвайт-ссылка)
                inv_match = re.search(r'(?:t\.me|telegram\.me)\/(\+[a-zA-Z0-9_-]+|joinchat\/[a-zA-Z0-9_-]+)', donor_url)
                if inv_match:
                    clean_hash = inv_match.group(1).replace("joinchat/", "").lstrip("+")
                    invite_link = f"https://t.me/+{clean_hash}"
                else:
                    # Формат 3: t.me/username/123 (публичный канал)
                    pub_match = re.search(r'(?:t\.me|telegram\.me)\/([a-zA-Z0-9_]{4,32})(?:\/(\d+))?', donor_url)
                    if pub_match and pub_match.group(1).lower() not in {'c', 'joinchat', 's'}:
                        donor_username = pub_match.group(1)
                        if pub_match.group(2):
                            donor_msg_id = int(pub_match.group(2))

        # 2. Фолбэк на нативный MTProto forward (fwd_from)
        if msg_obj and getattr(msg_obj, "fwd_from", None):
            fwd = msg_obj.fwd_from
            if not donor_title and getattr(fwd, "from_name", None):
                donor_title = fwd.from_name
            if getattr(fwd, "channel_post", None) and not donor_msg_id:
                donor_msg_id = fwd.channel_post
            if hasattr(fwd, "from_id") and fwd.from_id:
                ch_id = getattr(fwd.from_id, "channel_id", None)
                if ch_id and not donor_peer_id:
                    donor_peer_id = int(f"-100{ch_id}")

        # 3. Извлечение автора / контакта заказчика
        auth_match = AUTHOR_EMOJI_REGEX.search(text)
        if auth_match:
            cand_author = auth_match.group(1)
            # Исключаем служебных ботов самого Голубина
            if not cand_author.lower().startswith("golubin_") and not cand_author.isdigit():
                author_username = cand_author

        if not author_username:
            for pat in CONTACT_PATTERNS:
                m = pat.search(text)
                if m:
                    cand = m.group(1)
                    if not cand.lower().startswith("golubin_") and not cand.isdigit():
                        author_username = cand
                        break

        # 4. Очистка текста от служебных меток Голубина
        clean_text = FWD_MARKDOWN_REGEX.sub("", text)
        clean_text = AUTHOR_EMOJI_REGEX.sub("", clean_text)
        clean_text = re.sub(r'\[\*\*https?:\/\/finder\.work[^\*]*\*\*\]\([^\)]+\)', '', clean_text)
        clean_text = re.sub(r'\n{3,}', '\n\n', clean_text).strip()

        return {
            "donor_title": donor_title,
            "donor_username": donor_username,
            "donor_url": donor_url,
            "donor_peer_id": donor_peer_id,
            "donor_msg_id": donor_msg_id,
            "invite_link": invite_link,
            "author_username": author_username,
            "clean_text": clean_text
        }

    async def parse_golubin_channel(
        self,
        account_id: int = 2,
        dialog_id: Optional[int] = None,
        limit_per_channel: int = 100,
        sample_run: bool = False
    ) -> Dict[str, Any]:
        """
        Парсит сообщения из каналов Голубина:
        1. Считывает историю постов через активную сессию Telethon.
        2. Извлекает первоисточники (каналы-доноры) и контакты заказчиков.
        3. Сохраняет каналы-доноры в discovered_channels с дедупликацией.
        4. Сохраняет заказы в orders со скорингом.
        """
        async with get_db_session() as session:
            stmt_acc = select(TelegramAccount).where(TelegramAccount.id == account_id)
            res_acc = await session.execute(stmt_acc)
            account = res_acc.scalars().first()
            if not account:
                return {"success": False, "error": f"Аккаунт #{account_id} не найден"}

            raw_session = decrypt_session(account.encrypted_session)
            if not raw_session:
                return {"success": False, "error": "Отсутствует активная сессия Telethon"}

            # Находим целевые диалоги Голубина
            stmt_d = select(AccountDialog).where(
                AccountDialog.account_id == account_id,
                AccountDialog.is_monitored == True
            )
            if dialog_id:
                stmt_d = stmt_d.where(AccountDialog.id == dialog_id)

            res_d = await session.execute(stmt_d)
            all_dialogs = res_d.scalars().all()

            pattern = re.compile(r'\|\s*golubin', re.IGNORECASE)
            target_dialogs = [
                d for d in all_dialogs
                if pattern.search(d.title) or (d.username and 'golubin' in d.username.lower())
            ]

            if not target_dialogs:
                return {"success": False, "error": "Не найдено отмеченных каналов Golubin"}

            if sample_run:
                target_dialogs = target_dialogs[:1]

        # Подключаем Telethon
        chosen_api_id = account.api_id or settings.telegram_api_id
        chosen_api_hash = account.api_hash or settings.telegram_api_hash
        client = TelegramClient(StringSession(raw_session), chosen_api_id, chosen_api_hash, **CLIENT_DEVICE_PARAMS)

        total_posts_read = 0
        total_orders_saved = 0
        total_donors_discovered = 0
        discovered_donors_map: Dict[str, Dict[str, Any]] = {}
        parsed_table_rows: List[Dict[str, Any]] = []

        await client.connect()
        try:
            for dialog in target_dialogs:
                peer = dialog.username or dialog.peer_id
                messages = await client.get_messages(peer, limit=limit_per_channel)

                for msg in messages:
                    if not msg or not msg.text:
                        continue

                    total_posts_read += 1
                    meta = self.extract_forward_and_author(msg.text, msg_obj=msg)

                    d_title = meta["donor_title"]
                    d_username = meta["donor_username"]
                    d_url = meta["donor_url"]
                    author = meta["author_username"]

                    # Формируем строку для отчета
                    fwd_display = ""
                    if d_username:
                        fwd_display = f"@{d_username}"
                    elif d_title:
                        fwd_display = d_title
                    elif d_url:
                        fwd_display = d_url
                    else:
                        fwd_display = "Прямой пост"

                    parsed_table_rows.append({
                        "msg_id": msg.id,
                        "date": msg.date.strftime("%Y-%m-%d %H:%M") if msg.date else "—",
                        "golubin_channel": dialog.title,
                        "donor_source": fwd_display,
                        "donor_username": d_username,
                        "donor_title": d_title,
                        "author": f"@{author}" if author else "—",
                        "text_snippet": (meta["clean_text"] or msg.text)[:90].replace('\n', ' ')
                    })

                    # Сохраняем канал-донор в базу с дедупликацией
                    if d_username or meta["invite_link"] or d_title:
                        donor_key = d_username or meta["invite_link"] or d_title
                        if donor_key not in discovered_donors_map:
                            discovered_donors_map[donor_key] = {
                                "title": d_title or (f"@{d_username}" if d_username else "Канал-донор"),
                                "username": d_username,
                                "peer_id": meta["donor_peer_id"],
                                "invite_link": meta["invite_link"],
                                "url": d_url,
                                "found_in": dialog.title
                            }

                    # Сохраняем заказ в БД с надежной дедупликацией и точным контактом
                    async with get_db_session() as session:
                        source_tag = f"@{d_username}" if d_username else (d_title or f"@{dialog.username}")
                        raw_msg_text = msg.text or meta.get("clean_text") or ""
                        smart_contact = extract_order_contact(author, raw_msg_text, source_channel=source_tag)
                        c_hash = compute_content_hash(raw_msg_text, contact=smart_contact)

                        # Кросс-канальная дедупликация: исключаем одинаковые посты от одного автора
                        if c_hash:
                            dup_stmt = select(Order).where(
                                ((Order.source_channel == source_tag) & (Order.source_message_id == msg.id))
                                | (Order.content_hash == c_hash)
                            )
                        else:
                            dup_stmt = select(Order).where(
                                Order.source_channel == source_tag,
                                Order.source_message_id == msg.id
                            )

                        dup_res = await session.execute(dup_stmt)
                        existing_order = dup_res.scalars().first()

                        if not existing_order:
                            eval_res = await ai_service.analyze_and_pitch(meta["clean_text"], source_channel=source_tag)
                            new_order = Order(
                                source_channel=source_tag,
                                source_message_id=msg.id,
                                author_username=author,
                                raw_text=msg.text,
                                clean_text=meta["clean_text"] or msg.text,
                                content_hash=c_hash,
                                budget_raw=eval_res["budget_raw"],
                                budget_rub=eval_res["budget_rub"],
                                score=eval_res["score"],
                                score_reason=eval_res["score_reason"],
                                status=eval_res["status"],
                                proposed_pitch=eval_res["proposed_pitch"],
                                assigned_account_id=1,  # Genadich24037
                                lead_status="NEW",
                                lead_contact=smart_contact,
                                donor_channel_title=d_title,
                                donor_channel_username=d_username,
                                donor_post_url=d_url,
                                detected_at=msg.date.replace(tzinfo=timezone.utc) if msg.date else datetime.now(timezone.utc)
                            )
                            session.add(new_order)
                            await session.commit()
                            total_orders_saved += 1

            # Сохраняем обнаруженные каналы-доноры в discovered_channels
            async with get_db_session() as session:
                for k, dinfo in discovered_donors_map.items():
                    stmt_c = select(DiscoveredChannel)
                    if dinfo["username"]:
                        stmt_c = stmt_c.where(DiscoveredChannel.channel_username == dinfo["username"])
                    elif dinfo["invite_link"]:
                        stmt_c = stmt_c.where(DiscoveredChannel.invite_link == dinfo["invite_link"])
                    else:
                        stmt_c = stmt_c.where(DiscoveredChannel.channel_title == dinfo["title"])

                    res_c = await session.execute(stmt_c)
                    existing_disc = res_c.scalars().first()

                    if not existing_disc:
                        new_disc = DiscoveredChannel(
                            channel_title=dinfo["title"],
                            channel_username=dinfo["username"],
                            channel_peer_id=dinfo["peer_id"],
                            invite_link=dinfo["invite_link"],
                            found_in_account_id=account_id,
                            found_in_dialog_title=dinfo["found_in"],
                            assigned_subscriber_account_id=1,  # Назначаем на Genadich24037
                            status="DISCOVERED"
                        )
                        session.add(new_disc)
                        total_donors_discovered += 1

                await session.commit()

        finally:
            await client.disconnect()

        return {
            "success": True,
            "dialogs_count": len(target_dialogs),
            "total_posts_read": total_posts_read,
            "total_orders_saved": total_orders_saved,
            "unique_donors_found": len(discovered_donors_map),
            "new_donors_saved": total_donors_discovered,
            "donors_list": list(discovered_donors_map.values()),
            "table_rows": parsed_table_rows
        }

    async def migrate_group_b_to_genadich(self, execute: bool = False) -> Dict[str, Any]:
        """
        Переносит все остальные отмеченные источники (Группа Б)
        с remont_toua (ID: 2) на Genadich24037 (ID: 1):
        1. Снимает флаг мониторинга с remont_toua.
        2. Привязывает/активирует мониторинг на Genadich24037.
        3. Добавляет источники в очередь на подписку для Genadich24037.
        """
        classification = await self.classify_sources(account_id=2)
        group_b = classification["group_b"]

        if not execute:
            return {
                "dry_run": True,
                "sources_to_migrate_count": len(group_b),
                "sources": group_b
            }

        transferred = []
        already_monitored = []

        async with get_db_session() as session:
            for item in group_b:
                dialog_id = item["id"]
                peer_id = item["peer_id"]
                title = item["title"]
                username = item["username"]
                dtype = item["dialog_type"]

                # 1. Снимаем мониторинг с remont_toua (ID: 2)
                stmt_remont = select(AccountDialog).where(AccountDialog.id == dialog_id)
                res_remont = await session.execute(stmt_remont)
                d_remont = res_remont.scalars().first()
                if d_remont:
                    d_remont.is_monitored = False

                # 2. Проверяем наличие диалога у Genadich24037 (ID: 1)
                stmt_gen = select(AccountDialog).where(
                    AccountDialog.account_id == 1,
                    ((AccountDialog.peer_id == peer_id) | 
                     (AccountDialog.username == username if username else False))
                )
                res_gen = await session.execute(stmt_gen)
                d_gen = res_gen.scalars().first()

                if d_gen:
                    d_gen.is_monitored = True
                    already_monitored.append({"title": title, "username": username, "status": "monitored_activated"})
                else:
                    new_dialog = AccountDialog(
                        account_id=1,
                        peer_id=peer_id,
                        title=title,
                        username=username,
                        dialog_type=dtype,
                        is_monitored=True,
                        description="Перенесен с remont_toua (источник вакансий)"
                    )
                    session.add(new_dialog)
                    transferred.append({"title": title, "username": username, "status": "created_and_monitored"})

                # 3. Фиксируем в discovered_channels для очереди авто-подписки
                if username or item.get("invite_link"):
                    stmt_c = select(DiscoveredChannel).where(
                        (DiscoveredChannel.channel_username == username if username else False) |
                        (DiscoveredChannel.channel_title == title)
                    )
                    res_c = await session.execute(stmt_c)
                    existing_disc = res_c.scalars().first()
                    if not existing_disc:
                        disc_item = DiscoveredChannel(
                            channel_title=title,
                            channel_username=username,
                            channel_peer_id=peer_id,
                            found_in_account_id=2,
                            found_in_dialog_title=title,
                            assigned_subscriber_account_id=1,
                            status="PENDING_SUBSCRIBE"
                        )
                        session.add(disc_item)

            await session.commit()

        return {
            "success": True,
            "dry_run": False,
            "total_migrated": len(group_b),
            "transferred_new_count": len(transferred),
            "already_existing_count": len(already_monitored),
            "transferred": transferred,
            "already_monitored": already_monitored
        }

    async def run_safe_subscribe_step(
        self,
        account_id: int = 1,
        channel_username_or_link: str = None
    ) -> Tuple[bool, str]:
        """
        Безопасная подписка аккаунта с защитой от FloodWait и фильтрацией личных пользователей.
        """
        async with get_db_session() as session:
            stmt_acc = select(TelegramAccount).where(TelegramAccount.id == account_id)
            res_acc = await session.execute(stmt_acc)
            account = res_acc.scalars().first()
            if not account:
                return False, f"Аккаунт #{account_id} не найден"

            raw_session = decrypt_session(account.encrypted_session)
            if not raw_session:
                return False, "Сессия Telethon пуста"

        chosen_api_id = account.api_id or settings.telegram_api_id
        chosen_api_hash = account.api_hash or settings.telegram_api_hash
        client = TelegramClient(StringSession(raw_session), chosen_api_id, chosen_api_hash, **CLIENT_DEVICE_PARAMS)

        await client.connect()
        try:
            from telethon.tl.types import Channel, Chat, User
            target = channel_username_or_link.strip().lstrip("@")
            if target.startswith("+") or "joinchat" in target:
                hash_code = target.replace("https://t.me/+", "").replace("https://t.me/joinchat/", "").lstrip("+")
                await client(ImportChatInviteRequest(hash_code))
            else:
                clean_uname = target.replace("https://t.me/", "").replace("t.me/", "")
                entity = await client.get_entity(clean_uname)
                if isinstance(entity, User):
                    return False, f"@{clean_uname} является контактом пользователя, а не каналом"
                await client(JoinChannelRequest(entity))
            return True, f"Успешно подписан на @{target}"
        except UserAlreadyParticipantError:
            return True, f"Уже состоит в канале @{channel_username_or_link}"
        except FloodWaitError as e:
            return False, f"FloodWait: необходимо подождать {e.seconds} сек."
        except Exception as e:
            err_str = str(e)
            if "successfully requested to join" in err_str.lower():
                return True, f"Заявка на вступление в @{channel_username_or_link} успешно отправлена"
            return False, f"Ошибка подписки: {e}"
        finally:
            await client.disconnect()

    async def subscribe_batch_to_genadich(
        self,
        limit: int = 10,
        delay_seconds: float = 4.0
    ) -> Dict[str, Any]:
        """
        Пакетная безопасная подписка Genadich24037 на обнаруженные каналы
        с задержками и проверкой лимитов Telegram.
        """
        async with get_db_session() as session:
            stmt = select(DiscoveredChannel).where(
                DiscoveredChannel.status.in_(["DISCOVERED", "PENDING_SUBSCRIBE"])
            ).limit(limit)
            res = await session.execute(stmt)
            channels = res.scalars().all()

        results = []
        subscribed_count = 0
        skipped_count = 0
        failed_count = 0

        for ch in channels:
            target = ch.channel_username or ch.invite_link
            if not target:
                continue

            success, msg = await self.run_safe_subscribe_step(account_id=1, channel_username_or_link=target)
            
            async with get_db_session() as session:
                stmt_u = select(DiscoveredChannel).where(DiscoveredChannel.id == ch.id)
                disc_obj = (await session.execute(stmt_u)).scalars().first()
                if disc_obj:
                    if success:
                        disc_obj.status = "SUBSCRIBED"
                        disc_obj.subscribed_at = datetime.now(timezone.utc)
                        disc_obj.assigned_subscriber_account_id = 1
                        disc_obj.error_message = None
                        subscribed_count += 1
                    elif "является контактом" in msg:
                        disc_obj.status = "SKIPPED"
                        disc_obj.error_message = msg
                        skipped_count += 1
                    else:
                        disc_obj.status = "FAILED"
                        disc_obj.error_message = msg
                        failed_count += 1
                await session.commit()

            results.append({"channel": ch.channel_title or target, "success": success, "message": msg})
            if "FloodWait" in msg:
                break
            await asyncio.sleep(delay_seconds)

        return {
            "total_processed": len(results),
            "subscribed": subscribed_count,
            "skipped": skipped_count,
            "failed": failed_count,
            "results": results
        }


golubin_parser = GolubinParserService()

