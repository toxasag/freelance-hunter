import asyncio
import logging
import re
from datetime import datetime, timezone, timedelta
from typing import Dict, Any, List, Optional, Tuple

from sqlalchemy import select, update
from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.tl.functions.channels import (
    GetChannelRecommendationsRequest,
    LeaveChannelRequest,
    JoinChannelRequest
)
from telethon.tl.functions.messages import (
    DeleteHistoryRequest,
    ImportChatInviteRequest
)
from telethon.tl.functions.contacts import BlockRequest
from telethon.tl.types import Channel, Chat, User
from telethon.errors import (
    FloodWaitError,
    UserAlreadyParticipantError,
    ChannelPrivateError,
    ChatAdminRequiredError
)

from config import settings
from database.connection import get_db_session
from database.models import (
    TelegramAccount, AccountDialog, DiscoveredChannel, decrypt_session
)
from services.approval_notifier import notifier
from services.telegram_auth import CLIENT_DEVICE_PARAMS

logger = logging.getLogger(__name__)

# Спам-сигнатуры для анализа входящих личных диалогов и случайных групп
SPAM_KEYWORDS = [
    r'крипт[а-я]', r'биткоин', r'crypto', r'сигнал[ыа-я]*', r'арбитраж',
    r'слив[ыа-я]*', r'инвестици', r'пассивн[ыа-я]* доход', r'1000\$', r'казино',
    r'вывод средств', r'раскрутк[а-я]', r'p2p', r'ставки', r'1win', r'1xbet',
    r'заработок без вложений', r'взлом', r'онлайн заработок от \d+', r'дроп',
    r'ноткоин', r'hamster', r'blum', r'накрутк[а-я]', r'порно', r'знакомств[а-я]',
    r'интим', r'проститутки', r'виагра', r'купить базу'
]
SPAM_REGEX = re.compile('|'.join(SPAM_KEYWORDS), re.IGNORECASE)

# Ключевые слова релевантности для Similar Channels Discovery
RELEVANT_KEYWORDS = [
    r'ваканси', r'работа', r'фриланс', r'freelance', r'job', r'remote',
    r'удаленк[а-я]', r'разработк[а-я]', r'программист', r'python', r'backend',
    r'frontend', r'дизайн', r'маркетинг', r'боты', r'чат-бот', r'seo',
    r'заказ[ыа-я]*', r'подработк[а-я]', r'it', r'tech', r'developer', r'hr'
]
RELEVANT_REGEX = re.compile('|'.join(RELEVANT_KEYWORDS), re.IGNORECASE)


class SourceAuditorService:
    """
    Модуль глубокого аудита источников, дискавери похожих каналов и очистки спама:
    1. Pruning: проверка активности (TTL 30 дней) и отписка от мертвых каналов.
    2. Similar Channels Discovery: поиск похожих каналов через MTProto Recommendations.
    3. Spam Dialogue Cleaner: удаление спам-чатов и блокировка спамеров на парсинг-аккаунтах.
    """

    async def _get_telethon_client(self, account_id: int) -> Tuple[Optional[TelegramClient], Optional[TelegramAccount]]:
        async with get_db_session() as session:
            stmt = select(TelegramAccount).where(TelegramAccount.id == account_id)
            res = await session.execute(stmt)
            account = res.scalars().first()
            if not account:
                return None, None

            raw_session = decrypt_session(account.encrypted_session)
            if not raw_session:
                return None, account

        chosen_api_id = account.api_id or settings.telegram_api_id
        chosen_api_hash = account.api_hash or settings.telegram_api_hash
        client = TelegramClient(StringSession(raw_session), chosen_api_id, chosen_api_hash, **CLIENT_DEVICE_PARAMS)
        await client.connect()
        return client, account

    # =========================================================================
    # 1. ПРОВЕРКА АКТИВНОСТИ И ОТПИСКА (PRUNING)
    # =========================================================================

    async def check_source_liveness(
        self,
        client: TelegramClient,
        peer: Any,
        days_threshold: int = 30
    ) -> Dict[str, Any]:
        """
        Проверяет активность источника по дате последнего сообщения.
        Возвращает: is_alive, days_inactive, last_post_date, reason.
        """
        now = datetime.now(timezone.utc)
        try:
            messages = await client.get_messages(peer, limit=1)
            if not messages or not messages[0]:
                return {
                    "is_alive": False,
                    "days_inactive": 999,
                    "last_post_date": None,
                    "reason": "Канал пуст (нет сообщений)"
                }

            last_msg = messages[0]
            dt = last_msg.date
            if dt and dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)

            days_ago = (now - dt).days if dt else 999
            is_alive = days_ago <= days_threshold

            return {
                "is_alive": is_alive,
                "days_inactive": days_ago,
                "last_post_date": dt.strftime("%Y-%m-%d %H:%M") if dt else None,
                "reason": f"Активен ({days_ago} дн. назад)" if is_alive else f"Мертв ({days_ago} дн. без постов, порог {days_threshold} дн.)"
            }
        except ChannelPrivateError:
            return {
                "is_alive": False,
                "days_inactive": 999,
                "last_post_date": None,
                "reason": "Канал стал приватным или аккаунт забанен в нем"
            }
        except Exception as e:
            return {
                "is_alive": True,  # При временных сбоях сети не отписываемся агрессивно
                "days_inactive": 0,
                "last_post_date": None,
                "reason": f"Ошибка проверки ({e})"
            }

    async def audit_and_prune_sources(
        self,
        account_id: int = 1,
        days_threshold: int = 30,
        dry_run: bool = True,
        max_channels: int = 50
    ) -> Dict[str, Any]:
        """
        Аудит активности каналов парсинг-аккаунта:
        - Выявляет мертвые каналы (> days_threshold дней без постов).
        - В dry-run: логирует кандидатов на отписку.
        - В live-mode: мягко обновляет статус в БД и вызывает LeaveChannelRequest с паузой 5-10 сек.
        """
        client, account = await self._get_telethon_client(account_id)
        if not client:
            return {"success": False, "error": f"Не удалось подключить сессию аккаунта #{account_id}"}

        results = []
        dead_count = 0
        alive_count = 0
        pruned_count = 0

        try:
            async with get_db_session() as session:
                # Берем мониторимые каналы и группы данного аккаунта
                stmt = select(AccountDialog).where(
                    AccountDialog.account_id == account_id,
                    AccountDialog.is_monitored == True,
                    AccountDialog.dialog_type.in_(["CHANNEL", "GROUP"])
                ).limit(max_channels)
                dialogs = (await session.execute(stmt)).scalars().all()

            for d in dialogs:
                peer = d.username or d.peer_id
                liveness = await self.check_source_liveness(client, peer, days_threshold=days_threshold)
                
                channel_info = {
                    "dialog_id": d.id,
                    "title": d.title,
                    "username": d.username,
                    "is_alive": liveness["is_alive"],
                    "days_inactive": liveness["days_inactive"],
                    "last_post_date": liveness["last_post_date"],
                    "reason": liveness["reason"],
                    "action_taken": "NONE"
                }

                if liveness["is_alive"]:
                    alive_count += 1
                    channel_info["action_taken"] = "KEEP_ACTIVE"
                else:
                    dead_count += 1
                    if dry_run:
                        channel_info["action_taken"] = "DRY_RUN_CANDIDATE_FOR_PRUNE"
                        logger.info(f"[DRY-RUN] Канал @{d.username or d.title}: {liveness['reason']} -> кандидат на отписку")
                    else:
                        # Реальная отписка
                        try:
                            clean_uname = d.username or d.peer_id
                            entity = await client.get_entity(clean_uname)
                            await client(LeaveChannelRequest(entity))
                            channel_info["action_taken"] = "PRUNED_SUCCESS"
                            pruned_count += 1

                            # Обновляем БД
                            async with get_db_session() as session:
                                stmt_u = update(AccountDialog).where(AccountDialog.id == d.id).values(
                                    is_monitored=False,
                                    description=f"Отписан автоматически: {liveness['reason']}"
                                )
                                await session.execute(stmt_u)
                                await session.commit()

                            logger.info(f"✅ Успешно отписан от мертвого канала: @{d.username or d.title}")
                            await asyncio.sleep(6.0)  # Безопасный Anti-flood sleep
                        except FloodWaitError as e:
                            channel_info["action_taken"] = f"FLOOD_WAIT_{e.seconds}s"
                            logger.warning(f"FloodWait при отписке: {e.seconds} сек.")
                            break
                        except Exception as e:
                            channel_info["action_taken"] = f"ERROR_{e}"
                            logger.error(f"Ошибка отписки от {d.title}: {e}")

                results.append(channel_info)

        finally:
            await client.disconnect()

        return {
            "success": True,
            "dry_run": dry_run,
            "account_id": account_id,
            "total_checked": len(results),
            "alive_count": alive_count,
            "dead_count": dead_count,
            "pruned_count": pruned_count,
            "days_threshold": days_threshold,
            "channels": results
        }

    # =========================================================================
    # 2. ДИСКАВЕРИ ПОХОЖИХ КАНАЛОВ (SIMILAR CHANNELS API)
    # =========================================================================

    async def fetch_similar_channels(
        self,
        client: TelegramClient,
        channel_username_or_peer: Any
    ) -> List[Dict[str, Any]]:
        """
        Вызывает официальный метод MTProto GetChannelRecommendationsRequest.
        Возвращает метаданные похожих каналов (title, username, description, participants_count).
        """
        try:
            entity = await client.get_entity(channel_username_or_peer)
            res = await client(GetChannelRecommendationsRequest(channel=entity))
            found = []
            for c in getattr(res, "chats", []):
                # Нас интересуют только каналы с юзернеймом или публичным доступом
                title = getattr(c, "title", "")
                username = getattr(c, "username", None)
                participants_count = getattr(c, "participants_count", None)

                # Проверка релевантности по ключевым словам
                is_relevant = bool(RELEVANT_REGEX.search(title or ""))
                if not is_relevant and username:
                    is_relevant = bool(RELEVANT_REGEX.search(username))

                found.append({
                    "peer_id": c.id,
                    "title": title,
                    "username": username,
                    "participants_count": participants_count,
                    "is_relevant": is_relevant,
                    "source_channel": getattr(entity, "title", str(channel_username_or_peer))
                })
            return found
        except Exception as e:
            logger.debug(f"Рекомендации для {channel_username_or_peer} недоступны: {e}")
            return []

    async def discover_similar_channels(
        self,
        account_id: int = 1,
        source_channels: Optional[List[str]] = None,
        dry_run: bool = True,
        auto_subscribe: bool = False,
        limit_recommendations: int = 30
    ) -> Dict[str, Any]:
        """
        Запускает автодискавери похожих каналов для ключевых источников:
        1. Опрашивает Telegram Recommendations API.
        2. Скорит релевантность канала теме фриланс/бизнес вакансий.
        3. Дедуплицирует против уже существующих в БД.
        4. Сохраняет в discovered_channels (и подписывается, если auto_subscribe=True и не dry_run).
        """
        client, account = await self._get_telethon_client(account_id)
        if not client:
            return {"success": False, "error": f"Сессия #{account_id} недоступна"}

        # Если целевые каналы не заданы явно, берем топ мониторимых каналов аккаунта
        targets = source_channels or []
        if not targets:
            async with get_db_session() as session:
                stmt = select(AccountDialog).where(
                    AccountDialog.account_id == account_id,
                    AccountDialog.dialog_type == "CHANNEL",
                    AccountDialog.username.isnot(None)
                ).limit(6)
                rows = (await session.execute(stmt)).scalars().all()
                targets = [r.username for r in rows if r.username]

            if not targets:
                targets = ["myjobit", "phpworkjob", "tproger"]

        discovered_list = []
        new_added_count = 0
        already_known_count = 0

        try:
            for target_ch in targets:
                recs = await self.fetch_similar_channels(client, target_ch)
                for rec in recs:
                    uname = rec["username"]
                    if not uname:
                        continue

                    # Проверяем наличие в базе
                    async with get_db_session() as session:
                        stmt_dup = select(DiscoveredChannel).where(
                            DiscoveredChannel.channel_username == uname
                        )
                        existing = (await session.execute(stmt_dup)).scalars().first()

                    if existing:
                        already_known_count += 1
                        rec["status"] = "ALREADY_KNOWN"
                    else:
                        if dry_run:
                            rec["status"] = "DRY_RUN_CANDIDATE_FOR_SAVE"
                            new_added_count += 1
                            logger.info(f"[DRY-RUN] Найден похожий канал @{uname} ({rec['title']}) [Релевантен: {rec['is_relevant']}]")
                        else:
                            # Сохраняем в discovered_channels
                            async with get_db_session() as session:
                                new_disc = DiscoveredChannel(
                                    channel_title=rec["title"],
                                    channel_username=uname,
                                    channel_peer_id=rec["peer_id"],
                                    found_in_account_id=account_id,
                                    found_in_dialog_title=f"Telegram Recommendations: {rec['source_channel']}",
                                    assigned_subscriber_account_id=account_id,
                                    status="DISCOVERED" if not auto_subscribe else "PENDING_SUBSCRIBE"
                                )
                                session.add(new_disc)
                                await session.commit()
                            new_added_count += 1
                            rec["status"] = "SAVED_TO_DB"

                            # Если запрошена авто-подписка
                            if auto_subscribe and rec["is_relevant"]:
                                try:
                                    ch_ent = await client.get_entity(uname)
                                    await client(JoinChannelRequest(ch_ent))
                                    rec["status"] = "SUBSCRIBED"
                                    await asyncio.sleep(5.0)
                                except Exception as e:
                                    rec["status"] = f"SUB_ERROR_{e}"

                    discovered_list.append(rec)
                    if len(discovered_list) >= limit_recommendations:
                        break
                if len(discovered_list) >= limit_recommendations:
                    break

        finally:
            await client.disconnect()

        return {
            "success": True,
            "dry_run": dry_run,
            "sources_analyzed": targets,
            "total_found": len(discovered_list),
            "new_added": new_added_count,
            "already_known": already_known_count,
            "items": discovered_list
        }

    # =========================================================================
    # 3. ИИ-ОЧИСТКА ВХОДЯЩИХ СПАМ-ЧАТОВ НА ПАРСИНГ-АККАУНТАХ
    # =========================================================================

    def is_spam_dialog(self, dialog_name: str, message_text: str) -> Tuple[bool, str]:
        """
        Эвристический + regex анализатор спама в диалогах парсинг-аккаунта.
        Парсинг-аккаунты изолированы от переписки с клиентами:
        любые входящие сообщения от незнакомцев о крипте, казино, схемах и инвайты — 100% спам.
        """
        combined = f"{dialog_name} {message_text}".strip()
        match = SPAM_REGEX.search(combined)
        if match:
            return True, f"Спам-сигнатура: «{match.group(0)}»"

        # Любые ссылки на сторонние боты или каналы без контекста вакансий
        if ("t.me/" in message_text or "http" in message_text) and not RELEVANT_REGEX.search(message_text):
            return True, "Несанкционированная ссылка без упоминания вакансий"

        return False, "Не определен как спам"

    async def clean_spam_dialogs(
        self,
        account_id: int = 1,
        dry_run: bool = True,
        ban_spammers: bool = True,
        max_dialogs_to_scan: int = 50
    ) -> Dict[str, Any]:
        """
        Очищает входящие спам-диалоги на парсинг-аккаунте:
        - Сканирует личные диалоги (Users) и случайные группы.
        - Игнорирует официальный служебный чат Telegram (ID 777000).
        - В dry-run: рапортует кандидатов на удаление и бан.
        - В live-mode: банит спамеров (BlockRequest) и удаляет историю (DeleteHistoryRequest).
        """
        client, account = await self._get_telethon_client(account_id)
        if not client:
            return {"success": False, "error": f"Сессия #{account_id} недоступна"}

        scanned = []
        spam_detected_count = 0
        cleaned_count = 0
        banned_count = 0

        try:
            me = await client.get_me()
            my_id = me.id
            dialogs = await client.get_dialogs(limit=max_dialogs_to_scan)

            for d in dialogs:
                # 1. Пропускаем официальный Telegram и самого себя (Избранное)
                if d.id == 777000 or d.id == my_id:
                    continue

                # 2. Пропускаем целевые мониторимые каналы
                if d.is_channel and not d.is_group:
                    continue

                # 3. Анализируем только личные диалоги и небольшие группы/чаты
                msg_text = d.message.message if d.message and d.message.message else ""
                is_spam, reason = self.is_spam_dialog(d.name or "", msg_text)

                item_info = {
                    "dialog_id": d.id,
                    "name": d.name,
                    "username": getattr(d.entity, "username", None),
                    "is_user": d.is_user,
                    "is_group": d.is_group,
                    "is_spam": is_spam,
                    "reason": reason,
                    "snippet": msg_text[:80].replace("\n", " "),
                    "action_taken": "NONE"
                }

                if is_spam:
                    spam_detected_count += 1
                    if dry_run:
                        item_info["action_taken"] = "DRY_RUN_CANDIDATE_FOR_CLEAN"
                        logger.info(f"[DRY-RUN] Спам-диалог ID {d.id} ({d.name}): {reason} -> кандидат на удаление и бан")
                    else:
                        # Реальная очистка
                        try:
                            # Бан спамера при необходимости
                            if ban_spammers and d.is_user and d.entity:
                                await client(BlockRequest(id=d.entity))
                                banned_count += 1

                            # Удаление диалога и истории
                            if d.is_user:
                                await client(DeleteHistoryRequest(peer=d.entity, max_id=0, just_clear=False, revoke=True))
                            elif d.is_group:
                                await client(LeaveChannelRequest(d.entity))

                            cleaned_count += 1
                            item_info["action_taken"] = "DELETED_AND_BANNED" if ban_spammers else "DELETED"
                            logger.info(f"🗑 Очищен спам-диалог: {d.name} (ID: {d.id})")
                            await asyncio.sleep(2.0)
                        except Exception as e:
                            item_info["action_taken"] = f"ERROR_{e}"
                            logger.error(f"Ошибка удаления спам-диалога {d.id}: {e}")

                scanned.append(item_info)

        finally:
            await client.disconnect()

        return {
            "success": True,
            "dry_run": dry_run,
            "account_id": account_id,
            "dialogs_scanned": len(scanned),
            "spam_detected": spam_detected_count,
            "cleaned_count": cleaned_count,
            "banned_count": banned_count,
            "items": [s for s in scanned if s["is_spam"]]
        }


source_auditor = SourceAuditorService()
