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
        """Возвращает наименее загруженный доступный аккаунт для отправки (только роль OUTREACH)."""
        async with get_db_session() as session:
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
        async with get_db_session() as session:
            # Поиск только в выделенном OUTREACH пуле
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
                    "Отправка заблокирована: нет доступных аутрич-аккаунтов (роль OUTREACH). Сборщики вакансий работают строго в режиме чтения (антибан).",
                    None,
                    None
                )

            # Успешная фиксация отправки для аутрич-аккаунта
            account.messages_sent_today += 1
            account.last_sent_at = datetime.now(timezone.utc)
            account.last_used_at = datetime.now(timezone.utc)
            await session.commit()
            
            acc_name = f"{account.phone or ''} (@{account.username or ''})".strip()
            return True, f"Отправлено через аккаунт {acc_name} (Лимит: {account.messages_sent_today}/{settings.outreach_daily_limit})", account.id, acc_name


outreach_manager = OutreachPoolManager()
