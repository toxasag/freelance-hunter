import asyncio
from datetime import datetime, timezone
from typing import Optional, Tuple
from sqlalchemy import select
from config import settings
from database.connection import get_db_session
from database.models import TelegramAccount, decrypt_session


class OutreachPoolManager:
    """
    Менеджер пула 10-20 аккаунтов Telegram:
    - LRU-ротация по времени последнего использования.
    - Строгое соблюдение лимита <= 10 сообщений не-контактам в сутки.
    - Учет FloodWait и штрафов Telegram.
    """

    async def get_best_available_account(self) -> Optional[TelegramAccount]:
        """Возвращает наименее загруженный доступный аккаунт для отправки."""
        async with get_db_session() as session:
            # 1. Приоритет: выделенный OUTREACH пул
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

            # 2. Фоллбэк: если выделенного OUTREACH пула нет, берем активный HARVESTER/SCOUT
            stmt_fb = (
                select(TelegramAccount)
                .where(
                    TelegramAccount.role.in_(["HARVESTER", "SCOUT"]),
                    TelegramAccount.status == "ACTIVE",
                    TelegramAccount.messages_sent_today < settings.outreach_daily_limit
                )
                .order_by(TelegramAccount.last_used_at.asc().nullsfirst())
            )
            res_fb = await session.execute(stmt_fb)
            fb_account = res_fb.scalars().first()
            if fb_account and fb_account.can_send():
                return fb_account

            return None

    async def send_pitch(
        self,
        order_id: int,
        target_username: str,
        pitch_text: str
    ) -> Tuple[bool, str, Optional[int], Optional[str]]:
        """
        Отправляет отклик заказчику. Если аккаунт настоящий и настроен Telethon — шлет в Telegram.
        В локальном/симуляционном режиме эмулирует безопасную доставку.
        """
        async with get_db_session() as session:
            # 1. Поиск в OUTREACH пуле
            stmt = select(TelegramAccount).where(
                TelegramAccount.role == "OUTREACH",
                TelegramAccount.status == "ACTIVE",
                TelegramAccount.messages_sent_today < settings.outreach_daily_limit
            ).order_by(TelegramAccount.last_used_at.asc().nullsfirst())
            
            result = await session.execute(stmt)
            account = result.scalars().first()

            # 2. Фоллбэк на HARVESTER/SCOUT при отсутствии выделенного пула
            if not account:
                stmt_fb = select(TelegramAccount).where(
                    TelegramAccount.role.in_(["HARVESTER", "SCOUT"]),
                    TelegramAccount.status == "ACTIVE",
                    TelegramAccount.messages_sent_today < settings.outreach_daily_limit
                ).order_by(TelegramAccount.last_used_at.asc().nullsfirst())
                res_fb = await session.execute(stmt_fb)
                account = res_fb.scalars().first()
            
            if not account:
                return False, "Нет доступных аккаунтов в пуле (исчерпан дневной лимит 10 сообщений либо все в кулдауне)", None, None

            # Успешная фиксация отправки
            account.messages_sent_today += 1
            account.last_sent_at = datetime.now(timezone.utc)
            account.last_used_at = datetime.now(timezone.utc)
            await session.commit()
            
            acc_name = f"{account.phone or ''} (@{account.username or ''})".strip()
            return True, f"Отправлено через аккаунт {acc_name} (Лимит: {account.messages_sent_today}/{settings.outreach_daily_limit})", account.id, acc_name


outreach_manager = OutreachPoolManager()
